#!/usr/bin/env python3
"""
US market holidays (Dec 2026): the NYSE calendar in lib.calendar, the
US_HOLIDAY day type, its live projection (reshaped curve + 0.70x prior) and
the quarter projection (remaining US holidays at 0.70 of a day, completed
ones out of the run-rate), and US holidays left out of what the live
projection learns from (its adaptive curve and trailing prior).
No network: the curve fitter, the prior and Supabase reads are stubbed.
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
    m._compute_adaptive_weights = lambda vol_fn=None, close_min=None, average="mean": list(wts)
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

print("\n[5] quarter projection")
from lib import calendar as cal   # noqa: E402
import api.quarterly as q          # noqa: E402
check("one weight: DAY_MULTIPLIER is US_HOLIDAY_REVENUE_WEIGHT",
      m.DAY_MULTIPLIER["US_HOLIDAY"] == cal.US_HOLIDAY_REVENUE_WEIGHT == 0.70)
check("session_weight: Thanksgiving 0.70, Black Friday 1.0, 1 Jan (evening closed) 0.15, Christmas 0",
      [cal.session_weight(d) for d in ("2026-11-26", "2026-11-27", "2026-01-01", "2026-12-25")]
      == [0.70, 1.0, 0.15, 0.0])
cal.MCX_MORNING_CLOSE.add("2026-09-07")            # a made-up evening-only Labor Day
try:
    check("an evening-only US holiday takes both weights (0.80 x 0.70)",
          cal.session_weight("2026-09-07") == 0.56 and m.get_day_type(datetime(2026, 9, 7)) == "US_HOLIDAY",
          cal.session_weight("2026-09-07"))
finally:
    cal.MCX_MORNING_CLOSE.discard("2026-09-07")
check("run-rate days: not Thanksgiving, not a part day, yes an ordinary day",
      [q._rate_day(d) for d in ("2026-11-26", "2026-11-24", "2026-11-25")] == [False, False, True])


def quarter(now, rows):
    def fake_read(table, params, **kw):
        if "trading_date=lt." in params:
            return []
        lo = params.split("trading_date=gte.")[1].split("&")[0]
        hi = params.split("trading_date=lte.")[1].split("&")[0]
        return sorted((r for r in rows if lo <= r["trading_date"] <= hi), key=lambda r: r["trading_date"])
    q.supabase_read, q.supabase_read_all = fake_read, lambda *a, **k: []
    return q.generate_quarterly(now=now)["current_quarter"]


def q3_rows(through, holiday_rev):
    """Q3 FY27 sessions to `through` at Rs 10 Cr, part days 8, Thanksgiving `holiday_rev`."""
    out, d = [], datetime(2026, 10, 1).date()
    while d.isoformat() <= through:
        if cal.session_shape(d)["type"] != cal.SESSION_CLOSED:
            iso = d.isoformat()
            rev = holiday_rev if iso == "2026-11-26" else 10.0 if cal.session_weight(d) == 1.0 else 8.0
            out.append({"trading_date": iso, "total_rev_cr": rev, "source": "mcx_relay_eod"})
        d = d.fromordinal(d.toordinal() + 1)
    return out


orig_read, orig_read_all = q.supabase_read, q.supabase_read_all
try:
    rows = q3_rows("2026-11-27", 7.0)
    cq = quarter(datetime(2026, 11, 30, 10, 0), rows)
    check("a completed US holiday stays out of the averages (both 10.0, not 9.9x)",
          cq["revenue_daily_avg_cr"] == 10.0 and cq["revenue_ma10_cr"] == 10.0,
          (cq["revenue_daily_avg_cr"], cq["revenue_ma10_cr"]))
    check("...but its revenue is counted", cq["revenue_actual_cr"] == round(sum(r["total_rev_cr"] for r in rows), 2),
          cq["revenue_actual_cr"])
    cq = quarter(datetime(2026, 11, 20, 10, 0), q3_rows("2026-11-19", 7.0))
    _, _, _, _, w = q._classify_days(datetime(2026, 10, 1).date(), datetime(2026, 12, 31).date(),
                                     datetime(2026, 11, 20, 10, 0), q3_rows("2026-11-19", 7.0))
    rem = [d for d in (datetime(2026, 11, 20).date().fromordinal(datetime(2026, 11, 20).toordinal() + i)
                       for i in range(42)) if cal.session_shape(d)["type"] != cal.SESSION_CLOSED]
    want_w = sum(1.0 for d in rem) - 0.20 - 0.30      # 24 Nov at 0.80, 26 Nov at 0.70
    check("a remaining US holiday counts 0.70 of a day", abs(w - want_w) < 1e-9, (w, want_w))
    check("...in the projection", abs(cq["revenue_projected_cr"] - round(cq["revenue_actual_cr"] + 10.0 * w, 2)) < 0.011,
          (cq["revenue_projected_cr"], cq["revenue_actual_cr"], w))
finally:
    q.supabase_read, q.supabase_read_all = orig_read, orig_read_all

print("\n[6] the live curve and prior learn from ordinary sessions only")
check("is_ordinary_session: Thanksgiving no, 25 Nov yes, 24 Nov (morning closed) no, 1 Jan (evening closed) no",
      [cal.is_ordinary_session(d) for d in ("2026-11-26", "2026-11-25", "2026-11-24", "2026-01-01")]
      == [False, True, False, False])


def day_snaps(d, evening_rate=1.0):
    """Cumulative snapshots every 15 min: 1 Cr a minute, the evening at evening_rate."""
    total, ev = cal.session_total(d), cal.EVENING_SESSION_START - cal.SESSION_START
    return [{"trading_date": d, "elapsed_min": e, "fut_notl_cr": min(e, ev) + evening_rate * max(0, e - ev),
             "opt_prem_cr": 0.0} for e in list(range(15, total, 15)) + [total]]


ordinary = [d for d in (datetime(2026, 11, 16).date().fromordinal(datetime(2026, 11, 16).toordinal() + i).isoformat()
                        for i in range(16)) if cal.is_ordinary_session(d)]
saved = m._adaptive_snapshots, m.now_ist, m.supabase_read_all
try:
    m.now_ist = lambda: datetime(2026, 12, 2, 10, 0)
    close = m.session_end("2026-11-26")
    base = sum((day_snaps(d) for d in ordinary), [])
    m._adaptive_snapshots = lambda start, today: base + day_snaps("2026-11-26", evening_rate=0.3)
    with_holiday = m._compute_adaptive_weights(close_min=close)
    m._adaptive_snapshots = lambda start, today: base
    without = m._compute_adaptive_weights(close_min=close)
    check(f"the adaptive curve leaves Thanksgiving's thin evening out ({len(ordinary)} ordinary days)",
          with_holiday is not None and with_holiday == without, (with_holiday, without))
    rows = [{"trading_date": d, "fut_notl_cr": 100.0, "opt_prem_cr": 10.0, "source": "mcx_relay_eod"} for d in ordinary]
    rows.append({"trading_date": "2026-11-26", "fut_notl_cr": 60.0, "opt_prem_cr": 6.0, "source": "mcx_relay_eod"})
    m.supabase_read_all = lambda *a, **k: rows
    m._eod_history_cache.clear()
    check("the trailing prior leaves Thanksgiving out (100 / 10, not pulled down)",
          m.eod_prior("2026-12-02") == (100.0, 10.0), m.eod_prior("2026-12-02"))
finally:
    m._adaptive_snapshots, m.now_ist, m.supabase_read_all = saved
    m._eod_history_cache.clear()
    for c in (m._adaptive_cache, m._adaptive_split_cache):
        c.clear()

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
