#!/usr/bin/env python3
"""Local preview of the dashboard: the static frontend from a checkout, with /api
either proxied to production or run from the checkout's own api/*.py.

  python3 scripts/preview_server.py                    # this checkout, port 8795, API = production
  python3 scripts/preview_server.py --api local        # run this checkout's api/*.py (read-only)
  python3 scripts/preview_server.py --dir <worktree> --port 8796

--api prod (default): GETs to /api/... go to production (PROD_URL, or --target).
  Use it for frontend work: production data, no keys, nothing written.
--api local: /api/<name> runs api/<name>.py from --dir in this process, so backend
  changes show before a deploy. It reads Supabase with the publishable/anon key only:
  the secret keys are blanked before lib.supabase loads, so a write is refused by RLS,
  and /api/cron is never run. Each request re-imports api/<name>.py, so its edits
  show on reload; restart the server after editing lib/.

Paths outside /api fall back to index.html, as vercel.json's rewrite does; /_vercel/ (Web
Analytics) gets an empty 204.
Responses carry Cache-Control: no-store so an edited file shows on reload.
Standard library only; local only (scripts/ is in .vercelignore).
"""
import argparse
import importlib.util
import os
import sys
import urllib.error
import urllib.request
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

PROD_URL = "https://mcx-vercel.vercel.app"
BLOCKED_LOCAL = {"cron"}            # writers: never run from a preview
VERCEL_PREFIX = "/_vercel/"         # platform paths (insights script): no local equivalent
PROXY_TIMEOUT = 60                  # seconds; above the functions' own maxDuration
HOP_HEADERS = {"connection", "keep-alive", "transfer-encoding", "content-encoding",
               "content-length", "server", "date"}


def api_name(path):
    """'/api/commodities?view=vix' -> 'commodities'; None if not an /api path."""
    p = urlsplit(path).path
    if not (p == "/api" or p.startswith("/api/")):
        return None
    name = p[len("/api/"):].strip("/")
    return name.split("/")[0] if name else ""


def static_target(root, path):
    """The file a non-API GET serves: the file itself if it exists under root,
    else index.html (the SPA rewrite). Never a path outside root."""
    rel = urlsplit(path).path.lstrip("/")
    candidate = (root / rel).resolve()
    if rel and candidate.is_file() and root in candidate.parents:
        return "/" + rel
    return "/index.html"


def make_handler(root, mode, target):
    root = Path(root).resolve()

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *a, **kw):
            super().__init__(*a, directory=str(root), **kw)

        def end_headers(self):
            if not api_name(self.path):
                self.send_header("Cache-Control", "no-store")
            super().end_headers()

        def log_message(self, fmt, *args):
            sys.stderr.write("%s %s\n" % (self.log_date_time_string(), fmt % args))

        # ── static ──
        def _static(self, head=False):
            self.path = static_target(root, self.path)
            return super().do_HEAD() if head else super().do_GET()

        # ── api ──
        def _api(self, method):
            name = api_name(self.path)
            if mode == "prod":
                return self._proxy(method)
            if name in BLOCKED_LOCAL:
                return self._error(403, f"/api/{name} is not run from a local preview")
            mod_path = root / "api" / f"{name}.py"
            if not name or not mod_path.is_file():
                return self._error(404, f"no api/{name}.py in {root}")
            spec = importlib.util.spec_from_file_location(f"preview_api_{name}", mod_path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            fn = getattr(mod.handler, f"do_{method}", None)
            if fn is None:
                return self._error(405, f"/api/{name} has no {method}")
            # The Vercel handler is a BaseHTTPRequestHandler subclass: run its method
            # on this request, as Vercel would on its own instance.
            self.__class__ = type("PreviewApi", (mod.handler,), {"log_message": Handler.log_message})
            fn(self)

        def _proxy(self, method):
            if method not in ("GET", "HEAD", "OPTIONS"):
                return self._error(405, "the production proxy only forwards GET")
            req = urllib.request.Request(target.rstrip("/") + self.path, method=method,
                                         headers={"Accept": self.headers.get("Accept", "*/*"),
                                                  "User-Agent": "mcx-preview-server"})
            try:
                resp = urllib.request.urlopen(req, timeout=PROXY_TIMEOUT)
                status, headers, body = resp.status, resp.headers, resp.read()
            except urllib.error.HTTPError as e:
                status, headers, body = e.code, e.headers, e.read()
            except (urllib.error.URLError, TimeoutError) as e:
                return self._error(502, f"proxy to {target} failed: {e}")
            self.send_response(status)
            for k, v in headers.items():
                if k.lower() not in HOP_HEADERS:
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if method != "HEAD":
                self.wfile.write(body)

        def _error(self, code, msg):
            body = ('{"success": false, "error": %s}' % __import__("json").dumps(msg)).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if urlsplit(self.path).path.startswith(VERCEL_PREFIX):
                # Vercel serves these itself (Web Analytics); answer empty, not index.html
                self.send_response(204)
                self.end_headers()
                return None
            return self._api("GET") if api_name(self.path) is not None else self._static()

        def do_HEAD(self):
            return self._api("HEAD") if api_name(self.path) is not None else self._static(head=True)

        def do_OPTIONS(self):
            return self._api("OPTIONS") if api_name(self.path) is not None else self._error(405, "")

        def do_POST(self):
            return self._api("POST") if api_name(self.path) is not None else self._error(405, "")

    return Handler


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dir", default=str(Path(__file__).resolve().parents[1]),
                    help="checkout to serve (default: this script's checkout)")
    ap.add_argument("--port", type=int, default=8795)
    ap.add_argument("--api", choices=("prod", "local"), default="prod")
    ap.add_argument("--target", default=PROD_URL, help="base URL for --api prod")
    a = ap.parse_args(argv)
    root = Path(a.dir).resolve()
    if not (root / "index.html").is_file():
        sys.exit(f"no index.html in {root}")
    if a.api == "local":
        # Read-only: blank the write keys before lib.supabase reads .env.local
        # (it only setdefaults), and import api/ + lib/ from the served checkout.
        for k in ("SUPABASE_SECRET_KEY", "SUPABASE_SERVICE_KEY", "CRON_SECRET"):
            os.environ[k] = ""
        sys.path.insert(0, str(root))
    srv = ThreadingHTTPServer(("127.0.0.1", a.port), make_handler(root, a.api, a.target))
    where = a.target if a.api == "prod" else f"{root}/api (read-only)"
    print(f"Serving {root} on http://127.0.0.1:{a.port}  /api -> {where}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
