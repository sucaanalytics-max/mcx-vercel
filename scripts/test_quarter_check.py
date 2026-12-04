#!/usr/bin/env python3
"""Offline tests for lib/quarter_check.py: a reported quarter's stored F&O revenue must be 80-97%
of MCX's reported revenue from operations. No network.
Run:  python3 scripts/test_quarter_check.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib.quarter_check import quarter_coverage, COVERAGE_BAND

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


Q2 = {"quarter": "Q2 FY25", "start": "2024-07-01", "end": "2024-09-30", "revenue_cr": 286}


def rows(n, fut, opt, start_day=1, month=7):
    return [{"trading_date": f"2024-{month:02d}-{start_day + i:02d}", "fut_rev_cr": fut, "opt_rev_cr": opt}
            for i in range(n)]


check("band is 80-97%", COVERAGE_BAND == (0.80, 0.97))

# Q2 FY25 as stored before the 4 Dec 2026 fix: Jul-Aug 261.0 + Sep 97.2 = 358.2 = 125%
before = rows(20, 5.47, 0.6, month=7) + rows(23, 5.0, 0.6, month=8) + rows(21, 1.22, 3.41, month=9)
r = quarter_coverage(before, [Q2])[0]
check("the old Q2 FY25 (125%) fails", not r["ok"] and r["ratio"] > 1.2, str(r))

# after: Jul-Aug 143.8 + Sep 97.2 = 241.0 = 84%
after = rows(20, 3.02, 0.33, month=7) + rows(23, 2.75, 0.33, month=8) + rows(21, 1.22, 3.41, month=9)
r = quarter_coverage(after, [Q2])[0]
check("the corrected Q2 FY25 (~84%) passes", r["ok"] and 0.80 <= r["ratio"] <= 0.97, str(r))
check("days counted inside the quarter only", r["days"] == 64, str(r))

r = quarter_coverage(after + rows(5, 9.0, 9.0, month=10), [Q2])[0]
check("rows outside the quarter are ignored", r["days"] == 64, str(r))

r = quarter_coverage(rows(30, 3.0, 0.3, month=7), [Q2])[0]
check("a half-missing quarter fails low", not r["ok"] and r["ratio"] < 0.80, str(r))

r = quarter_coverage([], [Q2])[0]
check("a quarter with no rows fails with ratio None", r["ok"] is False and r["ratio"] is None and r["days"] == 0, str(r))

r = quarter_coverage([{"trading_date": "2024-07-01T00:00:00", "fut_rev_cr": None, "opt_rev_cr": "2.5"}],
                     [dict(Q2, revenue_cr=2.6)])[0]
check("null legs count as 0, string numbers and timestamps parse", r["days"] == 1 and r["fo_cr"] == 2.5, str(r))

r = quarter_coverage(rows(1, 1.0, 0.0), [dict(Q2, revenue_cr=1.0 / 0.97)])[0]
check("upper edge 97% is inside", r["ok"], str(r))

# daily_verify's report step: one line per quarter, a failed read is one SKIPPED line, never raises
import importlib.util
spec = importlib.util.spec_from_file_location(
    "daily_verify", os.path.join(os.path.dirname(os.path.abspath(__file__)), "daily_verify.py"))
dv = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dv)
lines = dv.quarter_coverage_report(read=lambda: after, actuals=[Q2])
check("report: one OK line for a good quarter", len(lines) == 1 and lines[0].endswith("OK") and "Q2 FY25" in lines[0], str(lines))
lines = dv.quarter_coverage_report(read=lambda: before, actuals=[Q2])
check("report: flags a quarter outside the band", len(lines) == 1 and "!! outside 80%-97%" in lines[0], str(lines))


def boom():
    raise OSError("network down")


lines = dv.quarter_coverage_report(read=boom, actuals=[Q2])
check("report: a failed read is one SKIPPED line", lines == ["quarter coverage SKIPPED: OSError"], str(lines))
from api.quarterly import QUARTERLY_ACTUALS
check("QUARTERLY_ACTUALS has the fields the check reads",
      all({"quarter", "start", "end", "revenue_cr"} <= set(q) for q in QUARTERLY_ACTUALS))

print(f"\n{'OK' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
