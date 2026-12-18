#!/usr/bin/env python3
"""Offline tests for scripts/preview_server.py. No network: a fake checkout in a temp
folder (index.html, a static file, api/echo.py) and a fake "production" server on
localhost.

Checks: SPA fallback to index.html, no escape from the served folder, local API mode
runs api/<name>.py and refuses /api/cron and a missing module, production mode passes
status and body through, and local mode blanks the Supabase write keys.
Run:  python3 scripts/test_preview_server.py"""
import json
import os
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import preview_server as ps  # noqa: E402

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


def serve(handler_cls):
    srv = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def get(url):
    try:
        r = urllib.request.urlopen(url, timeout=10)
        return r.status, r.read().decode(), r.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(), e.headers


# ── pure helpers ──
check("api_name: plain", ps.api_name("/api/commodities?view=vix") == "commodities")
check("api_name: non-api", ps.api_name("/revenue/drivers") is None)
check("api_name: /apix is not api", ps.api_name("/apix/foo") is None)

tmp = Path(tempfile.mkdtemp()).resolve()
(tmp / "index.html").write_text("<html>INDEX</html>")
(tmp / "assets").mkdir()
(tmp / "assets" / "app.js").write_text("console.log('APP')")
(tmp / "api").mkdir()
(tmp / "api" / "echo.py").write_text(
    "import json\n"
    "from http.server import BaseHTTPRequestHandler\n"
    "class handler(BaseHTTPRequestHandler):\n"
    "    def do_GET(self):\n"
    "        b = json.dumps({'success': True, 'path': self.path}).encode()\n"
    "        self.send_response(200)\n"
    "        self.send_header('Content-Type', 'application/json')\n"
    "        self.send_header('Content-Length', str(len(b)))\n"
    "        self.end_headers()\n"
    "        self.wfile.write(b)\n")
(tmp / "api" / "cron.py").write_text("raise SystemExit('cron must never be imported')\n")
outside = tmp.parent / (tmp.name + "-secret.txt")
outside.write_text("SECRET")

check("static_target: existing file", ps.static_target(tmp, "/assets/app.js?v=1") == "/assets/app.js")
check("static_target: route falls back", ps.static_target(tmp, "/revenue/drivers") == "/index.html")
check("static_target: no traversal", ps.static_target(tmp, f"/../{outside.name}") == "/index.html")

# ── local API mode ──
srv, base = serve(ps.make_handler(tmp, "local", ps.PROD_URL))
s, body, h = get(base + "/revenue/commodities")
check("local: route serves index.html", s == 200 and "INDEX" in body, f"{s} {body[:40]}")
check("local: static no-store", h.get("Cache-Control") == "no-store", h.get("Cache-Control"))
s, body, _ = get(base + "/_vercel/insights/script.js")
check("local: /_vercel/ answers empty, not index.html", s == 204 and body == "", f"{s} {body[:30]}")
s, body, _ = get(base + "/assets/app.js")
check("local: static file", s == 200 and "APP" in body, f"{s}")
s, body, _ = get(base + "/api/echo?x=1")
check("local: api runs the checkout's handler",
      s == 200 and json.loads(body) == {"success": True, "path": "/api/echo?x=1"}, f"{s} {body}")
s, body, _ = get(base + "/api/cron?job=valuation")
check("local: /api/cron refused", s == 403 and "not run" in body, f"{s} {body}")
s, body, _ = get(base + "/api/nope")
check("local: missing module 404", s == 404, f"{s}")
srv.shutdown()


# ── production proxy mode, against a fake production ──
class FakeProd(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        code = 500 if "fail" in self.path else 200
        b = json.dumps({"from": "prod", "path": self.path}).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "s-maxage=60")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)


prod, prod_url = serve(FakeProd)
srv, base = serve(ps.make_handler(tmp, "prod", prod_url))
s, body, h = get(base + "/api/commodities?view=vix")
check("prod: proxied body", s == 200 and json.loads(body) == {"from": "prod", "path": "/api/commodities?view=vix"}, f"{s} {body}")
check("prod: upstream headers kept", h.get("Cache-Control") == "s-maxage=60", h.get("Cache-Control"))
s, body, _ = get(base + "/api/fail")
check("prod: upstream error status passed through", s == 500 and "prod" in body, f"{s}")
s, body, _ = get(base + "/today")
check("prod: routes still served locally", s == 200 and "INDEX" in body, f"{s}")
srv.shutdown()
prod.shutdown()

# ── local mode blanks the write keys (run main() far enough to set them) ──
saved = {k: os.environ.get(k) for k in ("SUPABASE_SECRET_KEY", "SUPABASE_SERVICE_KEY", "CRON_SECRET")}
os.environ["SUPABASE_SECRET_KEY"] = "sb_secret_x"
orig_server = ps.ThreadingHTTPServer


class NoServe:
    def __init__(self, *a):
        pass

    def serve_forever(self):
        raise KeyboardInterrupt


ps.ThreadingHTTPServer = NoServe
try:
    ps.main(["--dir", str(tmp), "--api", "local", "--port", "0"])
    check("local: write keys blanked", all(os.environ.get(k) == "" for k in saved),
          {k: os.environ.get(k) for k in saved})
finally:
    ps.ThreadingHTTPServer = orig_server
    for k, v in saved.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v

outside.unlink()
print(f"\n{'ALL PASS' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
