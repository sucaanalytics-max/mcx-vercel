#!/usr/bin/env python3
"""
CRUDEOIL futures expiry (Dec 2026): the day types around it (EXPIRY on the
date, AFTER_OPT_EXPIRY the session before, HIGH two before) come from MCX's own dates in
lib.calendar.CRUDE_FUTURES_EXPIRIES, not "the 19th or the trading day before",
which missed 24 of 70 months. A month not listed falls back to the rule and is
reported on stderr once it is within CRUDE_EXPIRY_WARN_DAYS.
No network.
"""
import contextlib, io, os, sys
from datetime import date, datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib import mcx_config as m   # noqa: E402
from lib import calendar as cal   # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


def dt(s):
    return datetime.strptime(s, "%Y-%m-%d")


print("[1] the list")
exps = cal.CRUDE_FUTURES_EXPIRIES
check("70 dates, sorted, no duplicates", len(exps) == 70 and list(exps) == sorted(set(exps)), len(exps))
months = [(int(d[:4]), int(d[5:7])) for d in exps]
check("one date per contract month", len(set(months)) == len(months))
check("each falls in its contract month, between the 16th and the 21st",
      all(16 <= int(d[8:]) <= 21 for d in exps), [d for d in exps if not 16 <= int(d[8:]) <= 21])
check("no weekend dates", all(dt(d).weekday() < 5 for d in exps), [d for d in exps if dt(d).weekday() >= 5])
covered = [d for d in exps if int(d[:4]) in cal.MCX_CALENDAR_YEARS]
check("every date in a loaded MCX calendar year is a trading day",
      all(cal.is_trading_day(date.fromisoformat(d)) for d in covered),
      [d for d in covered if not cal.is_trading_day(date.fromisoformat(d))])
check("monthly from Dec 2021 to Jun 2027 without a gap",
      [(y, mo) for y, mo in months if (y, mo) <= (2027, 6)]
      == [(2021, 12)] + [(y, mo) for y in range(2022, 2028) for mo in range(1, 13) if (y, mo) <= (2027, 6)])
check("crude_futures_expiry looks a month up", cal.crude_futures_expiry(2026, 7) == "2026-07-20"
      and cal.crude_futures_expiry(2027, 7) is None)

print("\n[2] the dates the rule got wrong")
for y, mo, want, rule in [(2022, 3, "2022-03-21", "2022-03-18"), (2023, 6, "2023-06-16", "2023-06-19"),
                          (2026, 1, "2026-01-16", "2026-01-19"), (2026, 7, "2026-07-20", "2026-07-17"),
                          (2026, 9, "2026-09-21", "2026-09-18")]:
    got = m._get_mcx_crude_expiry(y, mo).strftime("%Y-%m-%d")
    old = m._crude_expiry_rule(y, mo).strftime("%Y-%m-%d")
    check(f"{y}-{mo:02d}: MCX's {want} (the rule said {rule})", (got, old) == (want, rule), (got, old))
n_wrong = sum(m._crude_expiry_rule(y, mo).strftime("%Y-%m-%d") != d
              for (y, mo), d in zip(months, exps) if (y, mo) >= (2022, 1))
check("the rule misses 24 of the 70 months", n_wrong == 24, n_wrong)

print("\n[3] day types follow MCX's date")
A = "AFTER_OPT_EXPIRY"
for d, want in [("2026-01-14", "HIGH"), ("2026-01-15", A), ("2026-01-16", "EXPIRY"),
                ("2026-07-15", "LOW"), ("2026-07-16", "HIGH"), ("2026-07-17", A), ("2026-07-20", "EXPIRY"),
                ("2026-09-17", "HIGH"), ("2026-09-18", A), ("2026-09-21", "EXPIRY"),
                ("2026-12-16", "HIGH"), ("2026-12-17", A), ("2026-12-18", "EXPIRY"),
                ("2027-06-17", "HIGH"), ("2027-06-18", "US_HOLIDAY"), ("2027-06-21", "EXPIRY"),
                # precedence: an FOMC day stays HIGH; NatGas / CPI / NFP stay MEDIUM
                ("2026-03-18", "HIGH"), ("2026-06-17", "HIGH"), ("2026-12-14", "MEDIUM"), ("2026-12-24", "MEDIUM")]:
    check(f"{d} is {want}", m.get_day_type(dt(d)) == want, m.get_day_type(dt(d)))
check("the session after the options expiry is its own type, at 0.92 like EXPIRY",
      m.DAY_MULTIPLIER[A] == 0.92 and A in m.DAY_DESCRIPTION and m.calc_uncertainty(0.5, A) == m.calc_uncertainty(0.5, "MEDIUM"))
check("HIGH is two MCX sessions before the futures expiry = PR #113's options expiry (16 Dec 2026)",
      m._get_trading_day_before(m._get_mcx_crude_expiry(2026, 12), 2).strftime("%Y-%m-%d") == "2026-12-16")

print("\n[4] a month not listed: the rule, and a warning once it is near")
m.CRUDE_EXPIRY_FALLBACKS.discard((2027, 7))
err = io.StringIO()
with contextlib.redirect_stderr(err):
    far = m._get_mcx_crude_expiry(2027, 7, today=date(2026, 12, 9))
check("Jul 2027 (not listed) uses the rule: Mon 19 Jul", far.strftime("%Y-%m-%d") == "2027-07-19", far)
check("no warning 222 days ahead", err.getvalue() == "", err.getvalue())
check("the fallback is recorded", (2027, 7) in m.CRUDE_EXPIRY_FALLBACKS)
m.CRUDE_EXPIRY_FALLBACKS.discard((2027, 7))
err = io.StringIO()
with contextlib.redirect_stderr(err):
    m._get_mcx_crude_expiry(2027, 7, today=date(2027, 5, 1))
    m._get_mcx_crude_expiry(2027, 7, today=date(2027, 5, 1))
check("a warning within CRUDE_EXPIRY_WARN_DAYS, once per month per process",
      err.getvalue().count("CRUDEOIL futures expiry for 2027-07") == 1, err.getvalue())
err = io.StringIO()
with contextlib.redirect_stderr(err):
    m._get_mcx_crude_expiry(2027, 6, today=date(2027, 6, 1))
check("a listed month never warns", err.getvalue() == "", err.getvalue())

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
