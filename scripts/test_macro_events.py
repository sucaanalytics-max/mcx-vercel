#!/usr/bin/env python3
"""
The macro dates in lib/mcx_config._MACRO_EVENTS_BY_YEAR (2026 and 2027) and the day
types they give. Pure. Run: scripts/run_tests.sh
"""
import os, sys
from datetime import date, datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib.calendar as cal
import lib.mcx_config as m

FAILED = []


def check(name, got, want):
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"  (got {got}, want {want})"))
    if not ok:
        FAILED.append(name)


def kind(d):
    return m.get_day_type(datetime.strptime(d, "%Y-%m-%d"))


# US jobs reports: 12 a year, less two MCX holidays in 2026 (3 Apr, 2 Oct)
for year, n_nfp in ((2026, 10), (2027, 12)):
    print(f"\n[{year}]")
    events = m._MACRO_EVENTS_BY_YEAR[year]
    dates = [d for ds in events.values() for d in ds]
    check("every date is an MCX trading day of the year",
          [d for d in dates if d[:4] != str(year) or not cal.is_trading_day(date.fromisoformat(d))], [])
    check("lists are in order, without repeats", [k for k, ds in events.items() if ds != sorted(set(ds))], [])
    check("eight Fed meetings, and the US jobs reports", (len(events["fomc"]), len(events["nfp"])), (8, n_nfp))
    high = {d for k in ("fomc", "rbi", "budget", "gdp") for d in events[k]}
    check("Fed, RBI, Budget and GDP days are HIGH", [d for d in sorted(high) if kind(d) != "HIGH"], [])
    other = {d for k in ("natgas", "cpi", "nfp") for d in events[k]} - high
    check("NatGas expiry, CPI and US jobs days are MEDIUM, or keep BULLION_EXPIRY's uplift",
          [(d, kind(d)) for d in sorted(other)
           if kind(d) != ("BULLION_EXPIRY" if d in cal.BULLION_OPTIONS_EXPIRIES else "MEDIUM")], [])

print("\n[particular days]")
check("NatGas expiries that are silver options expiries stay BULLION_EXPIRY",
      [kind(d) for d in ("2026-12-28", "2027-01-25", "2027-03-25")], ["BULLION_EXPIRY"] * 3)
check("the 2026 dates corrected on 23 Dec 2026 (Fed, RBI x3, GDP)",
      [kind(d) for d in ("2026-04-29", "2026-04-08", "2026-08-05", "2026-10-07", "2026-06-05")], ["HIGH"] * 5)
check("and the wrong ones no longer HIGH",
      [kind(d) for d in ("2026-05-06", "2026-04-09", "2026-08-07", "2026-10-09", "2026-05-29")],
      ["LOW", "LOW", "MEDIUM", "LOW", "LOW"])

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
