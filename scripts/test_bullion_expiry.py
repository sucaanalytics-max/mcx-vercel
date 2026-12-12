#!/usr/bin/env python3
"""
Gold / silver options expiry (Dec 2026): a GOLD or SILVER options expiry that would
otherwise be LOW is the BULLION_EXPIRY day type (multiplier 1.10, from the
point-in-time replay in research/bullion_expiry_replay.py). The dates are MCX's
own (lib.calendar.GOLD_OPTIONS_EXPIRIES / SILVER_OPTIONS_EXPIRIES, from the
Bhavcopy). Every other day keeps its type.
No network.
"""
import os, sys
from datetime import date, datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib import mcx_config as m   # noqa: E402
from lib import calendar as cal   # noqa: E402
from lib import home_view as hv   # noqa: E402

FAILED = []
B = "BULLION_EXPIRY"


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


def dt(s):
    return datetime.strptime(s, "%Y-%m-%d")


print("[1] the lists")
for name, exps, monthly_from, lo, hi in [("gold", cal.GOLD_OPTIONS_EXPIRIES, (2024, 12), 23, 31),
                                         ("silver", cal.SILVER_OPTIONS_EXPIRIES, (2025, 6), 19, 28)]:
    check(f"{name}: sorted, no duplicates", list(exps) == sorted(set(exps)))
    months = [(int(d[:4]), int(d[5:7])) for d in exps]
    check(f"{name}: one date per month", len(set(months)) == len(months))
    check(f"{name}: no weekend dates", all(dt(d).weekday() < 5 for d in exps),
          [d for d in exps if dt(d).weekday() >= 5])
    covered = [d for d in exps if int(d[:4]) in cal.MCX_CALENDAR_YEARS]
    check(f"{name}: every date in a loaded MCX calendar year is a trading day",
          all(cal.is_trading_day(date.fromisoformat(d)) for d in covered),
          [d for d in covered if not cal.is_trading_day(date.fromisoformat(d))])
    later = [(y, mo) for y, mo in months if (y, mo) >= monthly_from]
    want = [(y, mo) for y in range(monthly_from[0], 2028) for mo in range(1, 13)
            if monthly_from <= (y, mo) <= later[-1]]
    check(f"{name}: monthly from {monthly_from[0]}-{monthly_from[1]:02d} without a gap", later == want)
    check(f"{name}: monthly expiries fall late in the month ({lo}th-{hi}st)",
          all(lo <= int(d[8:]) <= hi for d in exps if (int(d[:4]), int(d[5:7])) >= monthly_from),
          [d for d in exps if not lo <= int(d[8:]) <= hi])
check("listed through Aug 2027 (MCX lists about nine months ahead)",
      cal.GOLD_OPTIONS_EXPIRIES[-1] >= "2027-08-31" and cal.SILVER_OPTIONS_EXPIRIES[-1] >= "2027-08-27")
check("the 9 Dec 2026 Bhavcopy's next dates", cal.GOLD_OPTIONS_EXPIRIES[cal.GOLD_OPTIONS_EXPIRIES.index("2026-12-31") + 1] == "2027-01-29"
      and "2026-12-28" in cal.SILVER_OPTIONS_EXPIRIES)
check("BULLION_OPTIONS_EXPIRIES is both lists", cal.BULLION_OPTIONS_EXPIRIES
      == set(cal.GOLD_OPTIONS_EXPIRIES) | set(cal.SILVER_OPTIONS_EXPIRIES))

print("\n[2] day types")
for d, want in [("2026-10-27", B), ("2026-10-30", B), ("2026-11-27", B),   # silver, gold, both
                ("2026-12-28", B), ("2026-12-31", B), ("2027-01-25", B), ("2027-01-29", B),
                # a day already typed keeps it: FOMC / GDP days stay HIGH, NatGas / CPI / NFP MEDIUM
                ("2026-08-31", "HIGH"), ("2026-07-29", "HIGH"), ("2026-09-25", "MEDIUM"), ("2026-04-30", "MEDIUM"),
                # around them nothing changes
                ("2026-10-26", "LOW"), ("2026-10-29", "LOW"), ("2026-12-29", "LOW"), ("2026-12-30", "LOW")]:
    check(f"{d} is {want}", m.get_day_type(dt(d)) == want, m.get_day_type(dt(d)))
n_low = sum(m.get_day_type(dt(d)) == B for d in cal.BULLION_OPTIONS_EXPIRIES if "2026-02" <= d <= "2026-11-30")
check("Feb-Nov 2026: 13 of the 19 expiry dates are BULLION_EXPIRY (3 HIGH, 3 MEDIUM)",
      n_low == 13, n_low)

print("\n[3] the multiplier and what uses it")
check("1.10, as the replay chose", m.DAY_MULTIPLIER[B] == 1.10)
check("prior and curve scaled, fading to 1 at the close",
      abs(m._multiplier_from_curve(0.5, 0.25, B) - 4.0 * (1 + 0.10 * 0.5)) < 1e-9
      and abs(m._multiplier_from_curve(1.0, 1.0, B) - 1.0) < 1e-9)
desc = m.DAY_DESCRIPTION.get(B, "")
check("described, and the Today note's first sentence has no stray '.'",
      desc and "." not in desc.split(". ")[0] and "(n=10)" in desc, desc)
check("uncertainty as wide as HIGH (its errors run larger than LOW's)",
      m.calc_uncertainty(0.3, B) == m.calc_uncertainty(0.3, "HIGH") > m.calc_uncertainty(0.3, "LOW"))
check("the Today page flags it (how past days of the type fared)", B in hv.FLAG_DAY_TYPES)
low = m._multiplier_from_curve(0.4, 0.3, "LOW")
check("projects above LOW on the same volume, before the close", m._multiplier_from_curve(0.4, 0.3, B) > low)

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
