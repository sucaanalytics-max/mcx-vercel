#!/usr/bin/env python3
"""
scripts/dhan_token_pull.py: the relay Mac copies the day's Dhan token from the
Supabase hand-over row into .env.local. Offline: a fake fetch, a temp
.env.local. It must take only a live token for the same Dhan client that
expires later than the one already there, keep every other line, write the
file owner-only, and never print the token. The plist runs it with the shared
interpreter on weekdays, logging outside Dropbox.
"""
import base64, json, os, plistlib, stat, sys, tempfile, urllib.error
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, ROOT)
import dhan_token_pull as dtp  # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


NOW = 1796700000  # 8 Dec 2026 ~09:10 IST
CID = "1000000001"


def jwt(exp, cid=CID, tag="x"):
    b = lambda o: base64.urlsafe_b64encode(json.dumps(o).encode()).decode().rstrip("=")
    return f"{b({'alg': 'HS512'})}.{b({'exp': exp, 'iat': exp - 86400, 'dhanClientId': cid, 't': tag})}.c2ln"


OLD = jwt(NOW - 3600, tag="old")
NEW = jwt(NOW + 23 * 3600, tag="new")


def env_with(text):
    d = Path(tempfile.mkdtemp())
    f = d / ".env.local"
    f.write_text(text)
    os.chmod(f, 0o644)
    return f


def row(token, cid=CID):
    return lambda: {"client_id": cid, "access_token": token, "expires_at": "x"}


print("[1] taking the hand-over token")
f = env_with(f"SUPABASE_SECRET_KEY=sb_secret_KEY\n# note\nexport DHAN_CLIENT_ID={CID}\nDHAN_ACCESS_TOKEN={OLD}\nOTHER='q'\n")
code, line = dtp.run(NOW, f, row(NEW))
text = f.read_text()
check("an expired token here is replaced", code == 0 and f"DHAN_ACCESS_TOKEN={NEW}" in text and OLD not in text, line)
check("every other line is kept", "SUPABASE_SECRET_KEY=sb_secret_KEY\n# note\nexport DHAN_CLIENT_ID=" in text
      and "OTHER='q'" in text)
check(".env.local is owner-only afterwards", stat.S_IMODE(f.stat().st_mode) == 0o600)
check("the status line names the expiry, not the token", NEW not in line and "expires" in line, line)
check("no temp file left behind", [p.name for p in f.parent.iterdir()] == [".env.local"])
check("a temp file would be gitignored (.env*.local)", 'prefix=".env.", suffix=".tmp.local"' in open(dtp.__file__).read())

code, line = dtp.run(NOW, f, row(NEW))
check("the same token again: already current, nothing rewritten", code == 0 and line.startswith("already current"), line)
later_here = jwt(NOW + 30 * 3600, tag="later")
f2 = env_with(f"DHAN_ACCESS_TOKEN={later_here}\n")
code, line = dtp.run(NOW, f2, row(NEW))
check("a token here that outlives the handed-over one is kept", code == 0 and later_here in f2.read_text(), line)

f3 = env_with("SUPABASE_SECRET_KEY=x\n")
code, line = dtp.run(NOW, f3, row(NEW))
check("no DHAN_ACCESS_TOKEN line yet: one is added", code == 0 and f3.read_text().endswith(f"DHAN_ACCESS_TOKEN={NEW}\n"))
f4 = env_with(f"DHAN_ACCESS_TOKEN={OLD}\nX=1\nDHAN_ACCESS_TOKEN=\"{OLD}\"\n")
dtp.run(NOW, f4, row(NEW))
check("duplicate DHAN_ACCESS_TOKEN lines collapse to the new one", f4.read_text() == f"DHAN_ACCESS_TOKEN={NEW}\nX=1\n")

print("\n[2] refusing")
cases = [
    ("an expiring token (< 15 min left)", row(jwt(NOW + 600))),
    ("a token for another client than its row", row(jwt(NOW + 9 * 3600, cid="2000000002"))),
    ("an unreadable token", row("not-a-jwt")),
    ("an empty table", lambda: None),
]
for name, fetch in cases:
    g = env_with(f"DHAN_ACCESS_TOKEN={OLD}\n")
    code, line = dtp.run(NOW, g, fetch)
    check(f"{name}: exit 1, .env.local untouched", code == 1 and g.read_text() == f"DHAN_ACCESS_TOKEN={OLD}\n", line)
g = env_with(f"DHAN_CLIENT_ID=3000000003\nDHAN_ACCESS_TOKEN={OLD}\n")
code, line = dtp.run(NOW, g, row(NEW))
check("a token for another client than DHAN_CLIENT_ID: refused", code == 1 and OLD in g.read_text(), line)


def boom_http():
    raise urllib.error.HTTPError("https://x/rest?apikey=SECRET_IN_URL", 401, "BODY_SENTINEL", {}, None)


def boom_other():
    raise OSError("SECRET_IN_MESSAGE")


for name, fetch in (("Supabase 401", boom_http), ("a network error", boom_other)):
    g = env_with(f"DHAN_ACCESS_TOKEN={OLD}\n")
    code, line = dtp.run(NOW, g, fetch)
    check(f"{name}: exit 1, no URL / body / message in the line",
          code == 1 and not any(s in line for s in ("SECRET", "BODY_SENTINEL")) and OLD in g.read_text(), line)

print("\n[3] source and plist")
src = open(os.path.join(ROOT, "scripts", "dhan_token_pull.py")).read()
imports = [l.strip() for l in src.splitlines() if l.strip().startswith(("import ", "from "))]
check("never mints or calls Dhan: no Dhan client import, no Dhan host",
      not any("dhan" in l for l in imports) and "auth.dhan.co" not in src and "api.dhan.co" not in src, str(imports))
check("reads the row with the secret key, not the publishable one",
      "key=key)" in src and "key = sb.SUPABASE_SERVICE_KEY" in src)
prints = [l.strip() for l in src.splitlines() if "print(" in l]
check("the only print is the status line", prints == ['print(f"{datetime.now(IST):%Y-%m-%d %H:%M:%S} {line}", flush=True)'],
      str(prints))
p = plistlib.load(open(os.path.join(ROOT, "scripts", "launchd", "com.mcx.dhan-token.plist"), "rb"))
args = " ".join(p["ProgramArguments"])
check("plist: the shared interpreter runs the script", "mcx_python.sh" in args and "scripts/dhan_token_pull.py" in args)
slots = p["StartCalendarInterval"]
check("plist: weekdays only, from 08:20 to 22:20, after the mint on JVB's Mac (08:05)",
      {s["Weekday"] for s in slots} == {1, 2, 3, 4, 5} and min(s["Hour"] for s in slots) == 8
      and max(s["Hour"] for s in slots) == 22 and all(s["Minute"] == 20 for s in slots))
check("plist: no RunAtLoad / KeepAlive", not p.get("RunAtLoad") and "KeepAlive" not in p)

print()
if FAILED:
    print(f"FAILED: {len(FAILED)}"); sys.exit(1)
print("all passed")
