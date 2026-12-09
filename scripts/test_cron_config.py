#!/usr/bin/env python3
"""Offline checks on vercel.json crons vs api/cron.py's dispatch table: jobs that can never
work from Vercel (margins, oi_participants) are neither scheduled nor routable there (they run
locally via scripts/run_cron.py), and every scheduled job exists.
No network. Run:  python3 scripts/test_cron_config.py"""
import ast
import json
import os
import re
import sys
from urllib.parse import parse_qs, urlparse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
failed = 0


def check(name, got, want):
    global failed
    ok = got == want
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": got {got!r}, want {want!r}"))
    if not ok:
        failed += 1


crons = json.load(open(os.path.join(ROOT, "vercel.json")))["crons"]
jobs = [parse_qs(urlparse(c["path"]).query).get("job", [""])[0] for c in crons]

tree = ast.parse(open(os.path.join(ROOT, "api", "cron.py")).read())
table = set()
for node in ast.walk(tree):
    if isinstance(node, ast.Dict) and node.keys and all(isinstance(k, ast.Constant) and isinstance(k.value, str) for k in node.keys):
        keys = {k.value for k in node.keys}
        if "valuation" in keys and "models" in keys:
            table = keys
check("dispatch table found", "valuation" in table, True)
check("oi_participants not routable on Vercel", "oi_participants" in table, False)
check("margins not routable on Vercel", "margins" in table, False)
check("no oi_participants cron", "oi_participants" in jobs, False)
check("no margins cron", "margins" in jobs, False)
check("every cron job is in the dispatch table", sorted(j for j in jobs if j not in table), [])
check("crons still scheduled", len(jobs) > 0, True)

# The momentum job needs day t's MCX revenue, which exists only after the evening session
# (23:30 IST, 23:55 in US winter). Run it between 00:00 and 09:00 IST (18:30-03:30 UTC),
# so day t is scored the next morning, before the 09:00 freshness check.
mom = [c["schedule"] for c, j in zip(crons, jobs) if j == "momentum"]
check("momentum cron scheduled once", len(mom), 1)
if mom:
    minute, hour = (int(x) for x in mom[0].split()[:2])
    utc_min = hour * 60 + minute
    check("momentum cron runs after the evening revenue (00:00-09:00 IST)",
          utc_min >= 18 * 60 + 30 or utc_min < 3 * 60 + 30, True)

# The two fallback crons run after daily_verify (07:00 IST = 01:30 UTC) and before the
# 09:00 IST freshness check: 01:30-03:30 UTC. (Hobby plan crons fire within their hour.)
def utc_hours(job):
    return [int(c["schedule"].split()[1]) for c, j in zip(crons, jobs) if j == job]
for job in ("momentum", "commodity_signals"):
    hrs = utc_hours(job)    # fires anywhere in [hour:00, hour:59] UTC
    check(f"{job} fallback runs after 07:00 IST, before 09:00 IST",
          len(hrs) == 1 and hrs[0] * 60 >= 90 and hrs[0] * 60 + 59 < 210, True)

# lib/cron_guard: a fallback stands down only when its table reaches the latest date
# every input has; a failed or empty read means run.
sys.path.insert(0, ROOT)
from lib import cron_guard as cg


def fake(dates):
    def read(table, params=""):
        d = dates[table]
        if isinstance(d, Exception):
            raise d
        return [{"trading_date": d}] if d else []
    return read


M = {"mcx_momentum_signals": "2026-12-08", "mcx_daily_revenue": "2026-12-08", "mcx_share_price": "2026-12-08"}
check("momentum current: stand down", cg.stand_down("momentum", read=fake(M))[0], True)
check("momentum: new revenue + close: run",
      cg.stand_down("momentum", read=fake({**M, "mcx_daily_revenue": "2026-12-09",
                                           "mcx_share_price": "2026-12-09"}))[0], False)
check("momentum: new revenue, close not yet in: stand down (nothing to pair it with)",
      cg.stand_down("momentum", read=fake({**M, "mcx_daily_revenue": "2026-12-09"}))[0], True)
check("momentum: empty table: run", cg.stand_down("momentum", read=fake({**M, "mcx_momentum_signals": None}))[0], False)
check("momentum: read fails: run",
      cg.stand_down("momentum", read=fake({**M, "mcx_share_price": OSError("timeout")}))[0], False)
C = {"mcx_commodity_signals": "2026-12-05", "mcx_commodity_daily": "2026-12-08"}
check("commodity_signals behind: run", cg.stand_down("commodity_signals", read=fake(C))[0], False)
check("commodity_signals current: stand down",
      cg.stand_down("commodity_signals", read=fake({**C, "mcx_commodity_signals": "2026-12-08"}))[0], True)
real = cg.stand_down
cg.stand_down = lambda job, read=None: (True, {})
try:
    check("backfill never stands down", cg.check_or_none("momentum", "backfill", {}), None)
    check("force=1 never stands down", cg.check_or_none("momentum", "recent", {"force": ["1"]}), None)
    check("recent stands down when current", (cg.check_or_none("momentum", "recent", {}) or {}).get("skipped"), True)
finally:
    cg.stand_down = real
src = {j: open(os.path.join(ROOT, "lib", f"cron_{j}.py")).read() for j in ("momentum", "commodity_signals")}
for j, text in src.items():
    check(f"cron_{j} handler checks the stand-down before computing",
          text.find(f'check_or_none("{j}"') != -1
          and text.find(f'check_or_none("{j}"') < text.rfind(f"compute_{j}(mode=mode)"), True)
sys.exit(1 if failed else 0)
