#!/usr/bin/env python3
"""Offline tests for Model C's 5-day smoothing in lib/cron_models.py (SMOOTH_DAYS).
compute_signals runs end to end on synthetic data with Supabase stubbed. No network.
Run:  python3 scripts/test_cron_models_smoothing.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np
import pandas as pd
from lib import cron_models as cm

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


def z60(x):
    """Reference: the cron's _zscore in pandas (trailing 60 incl. today, >= 30 values, population SD)."""
    m, s = x.rolling(60, min_periods=30).mean(), x.rolling(60, min_periods=30).std(ddof=0)
    return ((x - m) / s.where(s > 0)).round(3)


def run(rev, turn, dates=None):
    """compute_signals('backfill') on synthetic rows; returns the upserted rows by date."""
    n = len(rev)
    dates = dates or [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2023-01-02", periods=n)]
    tables = {
        "mcx_valuation": [{"trading_date": d, "close_price": 2500.0 + i, "fair_value_base": 2400.0} for i, d in enumerate(dates)],
        # source: actual rows, so lib/revenue_pit leaves these pre-Sep-2024 dates as they are
        "mcx_daily_revenue": [{"trading_date": d, "total_rev_cr": r, "fut_notl_cr": None if t is None else t * 0.8,
                               "opt_prem_cr": None if t is None else t * 0.2, "source": "excel_daily_data"}
                              for d, r, t in zip(dates, rev, turn)],
        "mcx_share_price": [{"trading_date": d, "close": 2500.0 + i, "high": 2520.0 + i, "low": 2480.0 + i, "volume": 1e6}
                            for i, d in enumerate(dates)],
    }
    out = {}
    cm.fetch_all = lambda table, select, **kw: tables[table]
    # This file tests the smoothing alone. Synthetic 2023-24 dates would otherwise hit the
    # point-in-time revenue rescaling (#87, test_revenue_pit.py) and the 2024 calendar's part
    # days (#88, test_part_day_signals.py), which have their own tests.
    cm.pit_rows = lambda rows, log=None: rows
    cm.fair_value_scale = lambda stored, pit: {}
    cm.is_full_session = lambda d: True
    cm.upsert_batches = lambda table, rows, **kw: out.update({r["trading_date"]: r for r in rows}) or []
    res = cm.compute_signals("backfill")
    assert res["success"], res
    return dates, out


rng = np.random.default_rng(11)
N = 200
rev = list(np.round(15 + np.cumsum(rng.normal(0, 0.3, N)) + rng.normal(0, 3, N), 4))
turn = list(np.round(80000 + np.cumsum(rng.normal(0, 800, N)) + rng.normal(0, 9000, N), 2))

# 1. _trailing_mean is pandas rolling(5).mean(), None in -> None out
xs = [1.0, 2.0, 3.0, 4.0, 5.0, None, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0]
ref = pd.Series(xs, dtype=float).rolling(5).mean()
got = cm._trailing_mean(xs)
check("trailing mean = pandas rolling(5).mean()",
      all((g is None and np.isnan(r)) or (g is not None and abs(g - r) < 1e-12) for g, r in zip(got, ref)), list(zip(got, ref)))
check("SMOOTH_DAYS is 5", cm.SMOOTH_DAYS == 5, cm.SMOOTH_DAYS)

# 2. _zscore on a None value returns None (it used to raise once the window had 30 values)
vals = [float(v) for v in range(40)] + [None]
check("_zscore(None today) -> None", cm._zscore(vals, 40, 60) is None)

# 3. End to end: stored z-scores are the 60-day z of the 5-day means; composite keeps 3/7 + 4/7
dates, out = run(rev, turn)
rz_ref = z60(pd.Series(rev).rolling(5).mean())
tz_ref = z60(pd.Series(turn).rolling(5).mean())
diffs = [abs(out[d]["mf_revenue_z"] - rz_ref[i]) for i, d in enumerate(dates) if out[d]["mf_revenue_z"] is not None]
check("mf_revenue_z = z60(5-day mean revenue)", len(diffs) > 100 and max(diffs) < 1e-9, (len(diffs), max(diffs, default=None)))
diffs = [abs(out[d]["mf_turnover_z"] - tz_ref[i]) for i, d in enumerate(dates) if out[d]["mf_turnover_z"] is not None]
check("mf_turnover_z = z60(5-day mean turnover)", len(diffs) > 100 and max(diffs) < 1e-9, max(diffs, default=None))
d = dates[-1]
check("composite = 3/7 revenue z + 4/7 turnover z",
      abs(out[d]["mf_composite_z"] - round(out[d]["mf_revenue_z"] * 3 / 7 + out[d]["mf_turnover_z"] * 4 / 7, 3)) < 1e-9, out[d])
check("first z needs 5 days + 30 means (index 33)",
      out[dates[32]]["mf_revenue_z"] is None and out[dates[33]]["mf_revenue_z"] is not None)

# 4. One outlier day moves the smoothed z less than a single-day z. Not 1/5 as much: the 5-day
#    mean's own SD is smaller too (about 1/sqrt(5) on pure noise), so the dilution is partly undone.
spike = list(rev); spike[150] = rev[150] * 2.5
_, base = run(rev, turn)
_, hit = run(spike, turn)
jump_smooth = abs(hit[dates[150]]["mf_revenue_z"] - base[dates[150]]["mf_revenue_z"])
jump_raw = abs(z60(pd.Series(spike))[150] - z60(pd.Series(rev))[150])
check("single-day spike: smoothed z jump < raw z jump", jump_smooth < jump_raw, (jump_smooth, jump_raw))

# 5. On trendless day-to-day noise a single-day signal changes state most days; the 5-day one
#    (lag-1 autocorrelation 0.8 on white noise) at most about half as often. A strict busy/quiet
#    alternation is NOT damped: an odd-length mean of a 2-day cycle still alternates.
M = 400
noise_r = list(15 + rng.normal(0, 3, M))
noise_t = list(80000 + rng.normal(0, 9000, M))
nd, o = run(noise_r, noise_t)
sm = [o[dd]["mf_signal"] for dd in nd[40:]]
raw = list(pd.cut(z60(pd.Series(noise_r))[40:] * 3 / 7 + z60(pd.Series(noise_t))[40:] * 4 / 7,
                  [-np.inf, -1.5, -0.5, 0.5, 1.5, np.inf]))
changes = lambda s: sum(a != b for a, b in zip(s, s[1:]))
check("white noise: smoothed signal changes state at most 0.6x as often as raw",
      changes(sm) <= 0.6 * changes(raw), (changes(sm), changes(raw)))

# 6. A missing revenue day blanks five smoothed values and does not crash
gap = list(rev); gap[120] = None
gap_t = list(turn); gap_t[120] = None
_, g = run(gap, gap_t)
blank = [g[dates[i]]["mf_revenue_z"] is None for i in range(118, 127)]
check("missing day -> rev z None for that day and the next four only",
      blank == [False, False, True, True, True, True, True, False, False], blank)

print(f"\n{'ALL PASS' if not failed else str(failed) + ' FAILED'}")
sys.exit(1 if failed else 0)
