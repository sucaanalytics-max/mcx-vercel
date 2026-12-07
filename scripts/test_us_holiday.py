#!/usr/bin/env python3
"""
US market holidays (Dec 2026): the NYSE calendar in lib.calendar, the
US_HOLIDAY day type, and its projection (reshaped curve + 0.70x prior).
No network: the curve fitter and the prior are stubbed.
"""
import os, sys
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib import mcx_config as m   # noqa: E402
from lib.calendar import us_market_holidays, is_us_market_holiday   # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


print("[1] NYSE holidays, from the rules")
check("2026 (Independence Day on Sat -> Fri 3 Jul)", sorted(us_market_holidays(2026)) == [
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19",
    "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25"], sorted(us_market_holidays(2026)))
check("2025", sorted(us_market_holidays(2025)) == [
    "2025-01-01", "2025-01-20", "2025-02-17", "2025-04-18", "2025-05-26", "2025-06-19",
    "2025-07-04", "2025-09-01", "2025-11-27", "2025-12-25"], sorted(us_market_holidays(2025)))
h27 = us_market_holidays(2027)
check("2027: Juneteenth Sat -> Fri 18 Jun, July 4 Sun -> Mon 5 Jul, Christmas Sat -> Fri 24 Dec",
      {"2027-06-18", "2027-07-05", "2027-12-24", "2027-03-26", "2027-11-25"} <= set(h27), sorted(h27))
check("2028: New Year's Day on a Saturday is not kept (no 31 Dec 2027)",
      "2027-12-31" not in h27 and not any(d.startswith("2028-01-0") for d in us_market_holidays(2028)))
check("2023: New Year's Day on a Sunday -> Mon 2 Jan", "2023-01-02" in us_market_holidays(2023))
check("2021: no Juneteenth before 2022", "Juneteenth" not in us_market_holidays(2021).values())
check("is_us_market_holiday takes str / date / datetime",
      is_us_market_holiday("2026-11-26") and is_us_market_holiday(datetime(2026, 11, 26, 20, 5))
      and not is_us_market_holiday("2026-11-27"))

print("\n[2] day type")
dt = lambda s: m.get_day_type(datetime.strptime(s, "%Y-%m-%d"))
check("Thanksgiving 26 Nov 2026 -> US_HOLIDAY", dt("2026-11-26") == "US_HOLIDAY", dt("2026-11-26"))
check("US holiday wins over CrudeOil expiry (19 Jun 2026 was EXPIRY)", dt("2026-06-19") == "US_HOLIDAY",
      dt("2026-06-19"))
check("1 Jan 2026 (MCX evening closed) keeps its usual type", dt("2026-01-01") != "US_HOLIDAY", dt("2026-01-01"))
check("Black Friday is an ordinary day", dt("2026-11-27") != "US_HOLIDAY", dt("2026-11-27"))
check("multiplier, description and uncertainty know the type",
      m.DAY_MULTIPLIER["US_HOLIDAY"] == 0.70 and "US market holiday" in m.DAY_DESCRIPTION["US_HOLIDAY"]
      and m.calc_uncertainty(0.5, "US_HOLIDAY") > m.calc_uncertainty(0.5, "LOW"))

print("\n[3] holiday curve")
wts = [0.06, 0.10, 0.07, 0.10, 0.18, 0.34, 0.15]
hc = m.us_holiday_curve(wts, "2026-07-03")
f = m.US_HOLIDAY_EVENING_FACTOR
check("sums to 1", abs(sum(hc) - 1) < 1e-12, sum(hc))
check("evening buckets at the factor relative to the morning",
      abs((hc[5] / hc[1]) / (wts[5] / wts[1]) - f) < 1e-12 and abs((hc[2] / hc[0]) / (wts[2] / wts[0]) - 1) < 1e-12)
check("None -> the static curve, reshaped",
      m.us_holiday_curve(None, "2026-07-03") == m.us_holiday_curve([w for _, _, w in m.intraday_buckets("2026-07-03")], "2026-07-03"))
check("curve multiplier is not scaled again on a US holiday",
      m._multiplier_from_curve(0.5, 0.25, "US_HOLIDAY") == 4.0)

print("\n[4] projection")
orig_fit, orig_prior = m._compute_adaptive_weights, m.eod_prior
try:
    m._compute_adaptive_weights = lambda vol_fn=None, close_min=None: list(wts)
    m.eod_prior = lambda trading_date=None: None
    for c in (m._adaptive_cache, m._adaptive_split_cache):
        c.clear()
    day, e = "2026-07-03", 480                    # 17:00, all of the morning traded
    lo = m.project_full_day(1000.0, 100.0, e, "LOW", trading_date=day)
    us = m.project_full_day(1000.0, 100.0, e, "US_HOLIDAY", trading_date=day)
    morning = sum(wts[:4])
    want = 1000.0 * (morning + f * (1 - morning)) / morning
    check("at 17:00 the rest of the day is projected at the evening factor",
          abs(us[0] - want) < 1e-6 and us[0] < lo[0], (us[0], want, lo[0]))
    check("an ordinary day keeps the fitted curve", abs(lo[0] - 1000.0 / morning) < 1e-6, lo[0])
    check("at the close nothing changes", m.project_full_day(1000.0, 100.0, 870, "US_HOLIDAY", trading_date=day)
          == m.project_full_day(1000.0, 100.0, 870, "LOW", trading_date=day))
    m.eod_prior = lambda trading_date=None: (5000.0, 500.0)
    early_us = m.project_full_day(50.0, 5.0, 30, "US_HOLIDAY", trading_date=day)[0]
    early_lo = m.project_full_day(50.0, 5.0, 30, "LOW", trading_date=day)[0]
    check("early in the day the prior is taken at 0.70x", early_us < early_lo, (early_us, early_lo))
finally:
    m._compute_adaptive_weights, m.eod_prior = orig_fit, orig_prior
    for c in (m._adaptive_cache, m._adaptive_split_cache):
        c.clear()

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
