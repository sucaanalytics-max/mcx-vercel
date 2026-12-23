#!/usr/bin/env python3
"""
The 2027 macro dates in lib/mcx_config._MACRO_EVENTS_BY_YEAR and the day types
they give. Pure. Run: scripts/run_tests.sh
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


events = m._MACRO_EVENTS_BY_YEAR[2027]
dates = [d for ds in events.values() for d in ds]
check("every date is a 2027 MCX trading day",
      [d for d in dates if d[:4] != "2027" or not cal.is_trading_day(date.fromisoformat(d))], [])
check("lists are in order, without repeats", [k for k, ds in events.items() if ds != sorted(set(ds))], [])
check("eight Fed meetings, twelve US jobs reports", (len(events["fomc"]), len(events["nfp"])), (8, 12))

check("Fed, RBI, Budget and GDP days are HIGH",
      [d for k in ("fomc", "rbi", "budget", "gdp") for d in events[k] if kind(d) != "HIGH"], [])
check("NatGas expiry, CPI and US jobs days are MEDIUM, but 5 Feb (also RBI) is HIGH",
      [(d, kind(d)) for k in ("natgas", "cpi", "nfp") for d in events[k] if kind(d) != "MEDIUM"], [("2027-02-05", "HIGH")])
check("NatGas expiries that are silver options expiries keep BULLION_EXPIRY",
      [kind(d) for d in ("2027-01-25", "2027-03-25")], ["BULLION_EXPIRY"] * 2)
check("no MEDIUM date takes a bullion expiry's uplift away",
      [d for k in ("natgas", "cpi", "nfp") for d in events[k] if d in cal.BULLION_OPTIONS_EXPIRIES], [])

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
