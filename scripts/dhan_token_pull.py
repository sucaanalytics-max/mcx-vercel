#!/usr/bin/env python3
"""Copy the day's Dhan token from Supabase into this checkout's .env.local (relay Mac, launchd com.mcx.dhan-token).

Dhan tokens last 24 h. JVB's Mac is the only place that mints one (PIN + TOTP; a second minter would revoke it), and
after each mint OctoTusk's scripts/dhan/handoff.py upserts it into the one-row table public.dhan_token_handoff
(RLS on, no policies: only the secret / service-role key can read it). This job reads that row with
SUPABASE_SECRET_KEY / SUPABASE_SERVICE_KEY and, when it is a live token for the same Dhan client that expires later
than the one already here, rewrites the DHAN_ACCESS_TOKEN line of .env.local (owner-only, every other line kept).
The Dhan client in lib/ falls back to it when there is no ~/.dhan/credentials.json (keep it that way on the relay
Mac: with that file it would mint), and tlab reads it too (~/tradingone/.env: TLAB_DHAN_TOKEN_FILE).

It never mints, never calls Dhan, and never prints the token or a key: status lines only.

  scripts/mcx_uv.sh python scripts/dhan_token_pull.py      # exit 0 updated / already current, 1 failed
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from lib import supabase as sb  # noqa: E402

IST = ZoneInfo("Asia/Kolkata")
ENV_FILE = ROOT / ".env.local"
TABLE = "dhan_token_handoff"
MIN_LEFT_S = 15 * 60  # a token with less than this left is not worth copying


def claims(token) -> dict | None:
    """The JWT payload, decoded locally (no signature check, no Dhan call), or None."""
    if not isinstance(token, str) or token.count(".") != 2:
        return None
    try:
        part = token.split(".")[1]
        out = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
        return out if isinstance(out, dict) else None
    except Exception:
        return None


def expiry(token) -> int | None:
    exp = (claims(token) or {}).get("exp")
    return int(exp) if isinstance(exp, (int, float)) and not isinstance(exp, bool) else None


def when(ts: int) -> str:
    return f"{datetime.fromtimestamp(ts, IST):%a %d %b %H:%M} IST"


def read_env(path: Path) -> dict:
    """KEY=value pairs of a dotenv file (quotes stripped); {} when it is missing."""
    out = {}
    try:
        lines = path.read_text().splitlines()
    except FileNotFoundError:
        return out
    for line in lines:
        line = line.strip()
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def write_token(path: Path, token: str) -> None:
    """Replace (or add) the DHAN_ACCESS_TOKEN line; keep every other line. Atomic, owner-only from the first byte."""
    try:
        lines = path.read_text().splitlines()
    except FileNotFoundError:
        lines = []
    new, done = [], False
    for line in lines:
        key = line.strip()
        key = key[len("export "):].strip() if key.startswith("export ") else key
        if key.split("=", 1)[0].strip() == "DHAN_ACCESS_TOKEN" and "=" in key and not key.startswith("#"):
            if not done:
                new.append(f"DHAN_ACCESS_TOKEN={token}")
                done = True
            continue  # a duplicate line would shadow the new token for some readers: drop it
        new.append(line)
    if not done:
        new.append(f"DHAN_ACCESS_TOKEN={token}")
    real = path.resolve()
    fd, tmp = tempfile.mkstemp(dir=real.parent, prefix=".env.", suffix=".tmp.local")  # 0600; .env*.local is gitignored
    try:
        with os.fdopen(fd, "w") as f:
            f.write("\n".join(new) + "\n")
        os.chmod(tmp, 0o600)
        os.replace(tmp, real)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def fetch_row(timeout: int = 15) -> dict | None:
    """The hand-over row, read with the secret key (the publishable key sees nothing: RLS, no policies)."""
    key = sb.SUPABASE_SERVICE_KEY
    if not key:
        raise RuntimeError("no SUPABASE_SECRET_KEY / SUPABASE_SERVICE_KEY in .env.local")
    rows = sb.get_rows(TABLE, "?id=eq.1&select=client_id,access_token,expires_at", timeout=timeout, key=key)
    return rows[0] if isinstance(rows, list) and rows else None


def notify(msg: str) -> None:
    """A macOS notification with a fixed text (never a token). Silent where osascript does not exist."""
    try:
        subprocess.run(["/usr/bin/osascript", "-e", f'display notification "{msg}" with title "MCX Dhan token"'],
                       timeout=10, capture_output=True)
    except Exception:
        pass


def run(now: float, env_file: Path = ENV_FILE, fetch=fetch_row) -> tuple[int, str]:
    """(exit code, status line). Exit 0 when .env.local holds a usable token afterwards, else 1."""
    env = read_env(env_file)
    have = env.get("DHAN_ACCESS_TOKEN")
    have_exp = expiry(have)
    try:
        row = fetch()
    except urllib.error.HTTPError as e:
        return 1, f"failed: Supabase answered {e.code}"
    except Exception as e:  # the class only: a message could carry a URL or a body
        return 1, f"failed: {type(e).__name__} reading the hand-over row"
    if not row or not isinstance(row.get("access_token"), str):
        return 1, "failed: no token in the hand-over table yet"
    token = row["access_token"]
    exp, cid = expiry(token), str((claims(token) or {}).get("dhanClientId", ""))
    if exp is None:
        return 1, "failed: the handed-over token is unreadable"
    if not cid or cid != str(row.get("client_id", "")):
        return 1, "failed: the handed-over token does not match its client id"
    expected = env.get("DHAN_CLIENT_ID")
    if expected and expected != cid:
        return 1, "failed: the handed-over token is for another Dhan client than DHAN_CLIENT_ID"
    if exp - now < MIN_LEFT_S:
        return 1, f"failed: the handed-over token expires {when(exp)}; has JVB's Mac minted today?"
    if have_exp is not None and have_exp >= exp:
        return 0, f"already current: the token here expires {when(have_exp)}"
    write_token(env_file, token)
    return 0, f"updated .env.local: token expires {when(exp)}"


def main() -> int:
    try:
        code, line = run(time.time())
    except Exception as e:  # .env.local unreadable / unwritable: the class only
        code, line = 1, f"failed: {type(e).__name__} reading or writing .env.local"
    print(f"{datetime.now(IST):%Y-%m-%d %H:%M:%S} {line}", flush=True)
    if code:
        notify("Could not refresh the Dhan token from Supabase. See ~/Library/Logs/mcx/dhan_token.log")
    return code


if __name__ == "__main__":
    sys.exit(main())
