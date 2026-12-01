#!/usr/bin/env python3
"""Offline tests: part-day and special sessions stay out of the signal z-scores.
Model C (lib/cron_models.py) and the commodity signals (lib/cron_commodity_signals.py)
run end to end on synthetic data with Supabase stubbed. No network.
Run:  python3 scripts/test_part_day_signals.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np
import pandas as pd
from lib import cron_models as cm
from lib import cron_commodity_signals as cs
from lib.calendar import is_full_session

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


# 1. is_full_session
for d, want, why in [("2026-11-25", True, "ordinary Wednesday"),
                     ("2026-11-24", False, "morning closed (Guru Nanak Jayanti)"),
                     ("2026-01-01", False, "evening closed (New Year)"),
                     ("2025-10-21", False, "Muhurat on a weekday (special session)"),
                     ("2026-02-01", False, "Budget-day Sunday session"),
                     ("2026-12-25", False, "full holiday")]:
    check(f"is_full_session({d}) is {want}: {why}", is_full_session(d) is want)

# Weekdays 1 Sep 2025 - 27 Feb 2026: holds Muhurat 21 Oct 2025, 1 Jan 2026 (evening closed)
# and, as a weekend row, Budget day 1 Feb 2026. NSE trades on all three, so Model C sees them.
dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2025-09-01", "2026-02-27")]
LEAKS = ["2025-10-21", "2026-01-01", "2026-02-01"]
dates = sorted(d for d in dates + ["2026-02-01"] if is_full_session(d) or d in LEAKS)   # no rows on full holidays
part = [d for d in dates if not is_full_session(d)]
check("synthetic range holds the three Model C leak days", part == LEAKS, part)
rng = np.random.default_rng(7)
N = len(dates)
rev = list(np.round(15 + rng.normal(0, 3, N), 4))
turn = list(np.round(80000 + rng.normal(0, 9000, N), 2))
for d in part:                       # a part day prints a fraction of a normal day
    rev[dates.index(d)] *= 0.12
    turn[dates.index(d)] *= 0.12


def run_models(rev, turn):
    tables = {
        "mcx_valuation": [{"trading_date": d, "close_price": 2500.0, "fair_value_base": 2400.0} for d in dates],
        "mcx_daily_revenue": [{"trading_date": d, "total_rev_cr": r, "fut_notl_cr": t * 0.8, "opt_prem_cr": t * 0.2}
                              for d, r, t in zip(dates, rev, turn)],
        "mcx_share_price": [{"trading_date": d, "close": 2500.0, "high": 2520.0, "low": 2480.0, "volume": 1e6} for d in dates],
    }
    out = {}
    cm.fetch_all = lambda table, select, **kw: tables[table]
    cm.upsert_batches = lambda table, rows, **kw: out.update({r["trading_date"]: r for r in rows}) or []
    assert cm.compute_signals("backfill")["success"]
    return out


def z60(x):
    m, s = x.rolling(60, min_periods=30).mean(), x.rolling(60, min_periods=30).std(ddof=0)
    return ((x - m) / s.where(s > 0)).round(3)


# 2. Model C: z of the 5-day mean over full sessions only; a part day carries the last full z
out = run_models(rev, turn)
full_i = [i for i, d in enumerate(dates) if d not in part]
ref = pd.Series(z60(pd.Series([rev[i] for i in full_i]).rolling(5).mean()).values, index=[dates[i] for i in full_i])
diffs = [abs(out[d]["mf_revenue_z"] - ref[d]) for d in ref.index if out[d]["mf_revenue_z"] is not None]
check("Model C: mf_revenue_z = z60(5-day mean) on full sessions", len(diffs) > 60 and max(diffs) < 1e-9,
      (len(diffs), max(diffs, default=None)))
for d in part:
    prev = dates[dates.index(d) - 1]
    check(f"Model C: {d} carries {prev}'s z-scores",
          (out[d]["mf_revenue_z"], out[d]["mf_turnover_z"]) == (out[prev]["mf_revenue_z"], out[prev]["mf_turnover_z"]),
          (out[d]["mf_revenue_z"], out[prev]["mf_revenue_z"]))

# 3. Model C: what a part day prints changes nothing (it is not in any mean or window)
rev2, turn2 = list(rev), list(turn)
for d in part:
    rev2[dates.index(d)] *= 9
    turn2[dates.index(d)] *= 9
out2 = run_models(rev2, turn2)
same = all(out[d][k] == out2[d][k] for d in dates for k in ("mf_revenue_z", "mf_turnover_z", "mf_composite_z", "mf_signal"))
check("Model C: part-day revenue and turnover do not move any z-score", same)


# 4. Commodity signals: part-day rows get no z-scores and stay out of everyone else's window
def run_commodity(turn_by_date):
    rows = [{"trading_date": d, "commodity": "COPPER", "commodity_head": "BASE METALS", "instrument_type": "FUTCOM",
             "contracts": 100, "volume_lots": int(t / 10), "turnover_cr": t, "premium_turnover_cr": 0,
             "open_interest": 5000, "oi_value_cr": 900.0} for d, t in turn_by_date.items()]
    out = {}
    cs.fetch_all = lambda table, select, **kw: rows
    cs.upsert_batches = lambda table, rows, **kw: out.update({r["trading_date"]: r for r in rows}) or []
    assert cs.compute_commodity_signals("backfill")["success"]
    return out


ctd = dict(zip(dates, (float(t) for t in turn)))
c1 = run_commodity(ctd)
for d in part:
    r = c1[d]
    check(f"commodity: {d} has no z-scores (NO_DATA) but keeps its turnover",
          r["turnover_zscore"] is None and r["volume_zscore"] is None and r["composite_z"] is None
          and r["commodity_signal"] == "NO_DATA" and r["total_turnover_cr"] == round(ctd[d], 2), r)
ref = pd.Series(z60(pd.Series([ctd[dates[i]] for i in full_i])).values, index=[dates[i] for i in full_i])
diffs = [abs(c1[d]["turnover_zscore"] - ref[d]) for d in ref.index if c1[d]["turnover_zscore"] is not None]
check("commodity: turnover_zscore = z60 over full sessions", len(diffs) > 60 and max(diffs) < 1e-9,
      (len(diffs), max(diffs, default=None)))
ctd2 = {d: (t * 9 if d in part else t) for d, t in ctd.items()}
c2 = run_commodity(ctd2)
same = all(c1[d][k] == c2[d][k] for d in dates if d not in part
           for k in ("turnover_zscore", "volume_zscore", "composite_z", "commodity_signal"))
check("commodity: part-day turnover does not move any full day's z-score", same)

print(f"\n{'ALL PASS' if not failed else str(failed) + ' FAILED'}")
sys.exit(1 if failed else 0)
