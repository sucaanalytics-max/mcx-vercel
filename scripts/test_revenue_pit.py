#!/usr/bin/env python3
"""Offline tests for lib/revenue_pit.py (point-in-time revenue for the Jan 2022 - Aug 2024
backfill) and its use in lib/cron_models + lib/cron_momentum. No network.
Run:  python3 scripts/test_revenue_pit.py"""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib import revenue_pit as rp

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


def close(a, b, tol=1e-9):
    return a is not None and b is not None and abs(a - b) <= tol


def backfill_rev(fut_notl, opt_notl, k):
    """How the backfill built a row: 2 * k * (fut + 0.016 * opt) / 1e7 + 0.95."""
    return 2 * k * (fut_notl + 0.016 * opt_notl) / 1e7 + rp.NONTX_CR


K = rp.K_BY_QUARTER

# 1. The k table covers every backfill quarter, Jan-Mar 2022 to Jul-Sep 2024
starts, d = [], date(2022, 1, 1)
while d < date(2024, 9, 1):
    starts.append(d.isoformat())
    d = date(d.year + (d.month + 2) // 12, (d.month + 2) % 12 + 1, 1)
check("k table has exactly the 11 backfill quarters", sorted(K) == starts, f"{sorted(K)} vs {starts}")
check("every k is positive", all(k > 0 for k in K.values()))

# 2. A quarter's k is known 45 days after it ends (on that day), the first quarter's before any
cases = [
    ("2022-02-15", K["2022-01-01"]),   # nothing public yet: the first quarter's own k
    ("2022-05-14", K["2022-01-01"]),
    ("2022-05-15", K["2022-01-01"]),   # Jan-Mar 2022 public on 15 May 2022
    ("2022-08-13", K["2022-01-01"]),
    ("2022-08-14", K["2022-04-01"]),   # Apr-Jun 2022 public on 14 Aug 2022
    ("2023-02-10", K["2022-07-01"]),   # Oct-Dec 2022 not public until 14 Feb 2023
    ("2023-02-14", K["2022-10-01"]),
    ("2024-07-03", K["2024-01-01"]),   # Apr-Jun 2024 not public until 14 Aug 2024
    ("2024-08-14", K["2024-04-01"]),
]
for iso, want in cases:
    check(f"k_known({iso})", rp.k_known(iso) == want, f"{rp.k_known(iso)} != {want}")

# 3. A backfill row is rebuilt with the known k instead of its own quarter's k
for iso, fut, opt in [("2023-02-10", 30000.0, 12000.0), ("2024-07-03", 55000.0, 400000.0), ("2022-09-30", 25000.0, 0.0)]:
    own = K[rp._quarter_start(iso)]
    stored = backfill_rev(fut, opt, own)
    want = backfill_rev(fut, opt, rp.k_known(iso))
    got = rp.pit_total_rev(iso, stored, rp.SCALED_SOURCE)
    check(f"PIT row {iso} = notional x known k", close(got, want), f"{got} != {want}")
    check(f"PIT row {iso} without a source column too", close(rp.pit_total_rev(iso, stored), want))

# 4. Rows the transform must leave alone
check("Jan-Mar 2022 before any results: unchanged", close(rp.pit_total_rev("2022-03-01", 3.21, rp.SCALED_SOURCE), 3.21))
check("1 Sep 2024 on (actual series): unchanged", rp.pit_total_rev("2024-09-02", 7.5, "excel_daily_data") == 7.5)
check("after SCALED_END even if labelled backfill: unchanged", rp.pit_total_rev("2025-01-02", 7.5, rp.SCALED_SOURCE) == 7.5)
check("a pre-Sep-2024 row from another source: unchanged", rp.pit_total_rev("2024-07-03", 7.5, "relay_eod") == 7.5)
check("before the backfill starts: unchanged", rp.pit_total_rev("2021-12-31", 2.0) == 2.0)
check("None passes through", rp.pit_total_rev("2023-02-10", None) is None)

rows = [{"trading_date": "2024-07-03", "total_rev_cr": 10.95, "source": rp.SCALED_SOURCE, "fut_notl_cr": 1.0},
        {"trading_date": "2024-07-04", "total_rev_cr": None},
        {"trading_date": "2024-10-01", "total_rev_cr": 9.0, "source": "relay_eod"}]
out = rp.pit_rows(rows)
check("pit_rows rescales and keeps the other columns",
      close(out[0]["total_rev_cr"], round(10.0 / K["2024-07-01"] * K["2024-01-01"] + 0.95, 4)) and out[0]["fut_notl_cr"] == 1.0)
check("pit_rows leaves None and later rows alone", out[1]["total_rev_cr"] is None and out[2]["total_rev_cr"] == 9.0)
check("pit_rows does not modify its input", rows[0]["total_rev_cr"] == 10.95)
log = []
rp.pit_rows(rows + [{"trading_date": "2023-03-01", "total_rev_cr": 5.0, "source": "renamed_backfill"}], log)
check("pit_rows logs the rescaled count and warns on an unknown pre-Sep-2024 source",
      log[0].endswith("1 backfill rows rescaled") and len(log) == 2 and "WARNING: 1 rows" in log[1], str(log))


# 5. The signal crons read revenue through pit_rows (with the source column)
import lib.cron_models as cm
import lib.cron_momentum as cmo

check("cron_models uses revenue_pit.pit_rows", cm.pit_rows is rp.pit_rows)
check("cron_momentum uses revenue_pit.pit_rows", cmo.pit_rows is rp.pit_rows)


def run_with(mod, fn, tables):
    selects, captured = {}, {}
    real_fetch, real_upsert = mod.fetch_all, mod.upsert_batches
    try:
        mod.fetch_all = lambda t, sel, *a, **k: selects.setdefault(t, sel) and [dict(r) for r in tables.get(t, [])]
        mod.upsert_batches = lambda t, rows, **k: captured.setdefault(t, rows) and []
        fn("backfill")
    finally:
        mod.fetch_all, mod.upsert_batches = real_fetch, real_upsert
    return selects, captured


# 60 trading days in Jun-Aug 2024 (backfill, k changes on 14 Aug) with flat notional
days, d = [], date(2024, 6, 3)
while len(days) < 60:
    if d.weekday() < 5:
        days.append(d.isoformat())
    d += timedelta(days=1)
rev_rows = [{"trading_date": x, "total_rev_cr": backfill_rev(40000.0, 300000.0, K[rp._quarter_start(x)]),
             "fut_notl_cr": 40000.0, "opt_prem_cr": 50.0, "source": rp.SCALED_SOURCE} for x in days]
px_rows = [{"trading_date": x, "close": 1000.0 + i, "high": 1010.0 + i, "low": 990.0 + i, "volume": 1e5}
           for i, x in enumerate(days)]

sel, cap = run_with(cmo, cmo.compute_momentum, {"mcx_daily_revenue": rev_rows, "mcx_share_price": px_rows})
check("cron_momentum selects source", "source" in sel.get("mcx_daily_revenue", ""), str(sel))
mom = {r["trading_date"]: r for r in cap.get("mcx_momentum_signals", [])}
want = {x: round(rp.pit_total_rev(x, r["total_rev_cr"]), 4) for x, r in zip(days, rev_rows)}
check("cron_momentum stores point-in-time revenue",
      mom and all(close(r["fno_rev_cr"], want[x], 1e-3) for x, r in mom.items()),
      str([(x, r["fno_rev_cr"], want[x]) for x, r in list(mom.items())[:3]]))
# with flat notional the PIT series is flat until 14 Aug 2024, so the 10/45 ratio is exactly 1 there
check("cron_momentum: no jump at the 1 Jul quarter boundary (flat notional)",
      all(close(r["ratio_10d_45d"], 1.0, 1e-3) for x, r in mom.items() if x < "2024-08-14"),
      str([(x, r["ratio_10d_45d"]) for x, r in mom.items()][:5]))

# Model C: futures-only rows with varying notional. Until 14 Aug 2024 the point-in-time revenue is
# a fixed affine function of the notional (one known k), so its z-score equals the turnover
# z-score on every day; the stored series' k steps 603 -> 579 on 1 Jul and breaks that.
import math
notl = [40000.0 * (1 + 0.15 * math.sin(i / 3.0)) for i in range(len(days))]
fut_rows = [{"trading_date": x, "total_rev_cr": backfill_rev(n, 0.0, K[rp._quarter_start(x)]),
             "fut_notl_cr": n, "opt_prem_cr": 0.0, "source": rp.SCALED_SOURCE} for x, n in zip(days, notl)]
val_rows = [{"trading_date": x, "close_price": 1000.0 + i, "fair_value_base": 1100.0} for i, x in enumerate(days)]
tables = {"mcx_daily_revenue": fut_rows, "mcx_share_price": px_rows, "mcx_valuation": val_rows}
sel, cap = run_with(cm, cm.compute_signals, tables)
check("cron_models selects source", "source" in sel.get("mcx_daily_revenue", ""), str(sel))
sig = [r for r in cap.get("mcx_model_signals", []) if r["trading_date"] < "2024-08-14" and r["mf_revenue_z"] is not None]
check("cron_models: revenue z = turnover z while one k is known (no quarter jump)",
      len(sig) >= 10 and all(close(r["mf_revenue_z"], r["mf_turnover_z"], 0.002) for r in sig),
      str([(r["trading_date"], r["mf_revenue_z"], r["mf_turnover_z"]) for r in sig][-3:]))
real_pit = cm.pit_rows
try:
    cm.pit_rows = lambda rows, log=None: rows          # the stored series, as before this change
    _, cap = run_with(cm, cm.compute_signals, tables)
finally:
    cm.pit_rows = real_pit
leak = [r for r in cap.get("mcx_model_signals", []) if "2024-07-01" <= r["trading_date"] < "2024-08-14"
        and r["mf_revenue_z"] is not None]
check("control: on the stored series revenue z departs from turnover z after 1 Jul",
      leak and max(abs(r["mf_revenue_z"] - r["mf_turnover_z"]) for r in leak) > 0.1,
      str([(r["trading_date"], r["mf_revenue_z"], r["mf_turnover_z"]) for r in leak][:3]))

# 6. Model B: fair value rescaled to the EPS on point-in-time revenue (mcx_valuation untouched)
import lib.cron_valuation as cv
check("VALUATION_MA_WINDOW = cron_valuation.MA_WINDOW", rp.VALUATION_MA_WINDOW == cv.MA_WINDOW)
check("cron_models uses revenue_pit.fair_value_scale", cm.fair_value_scale is rp.fair_value_scale)
# 120 days from Jun 2024 into Nov 2024: backfill rows to 30 Aug, then actual rows
days2, d = [], date(2024, 6, 3)
while len(days2) < 120:
    if d.weekday() < 5:
        days2.append(d.isoformat())
    d += timedelta(days=1)
stored2 = [{"trading_date": x, "total_rev_cr": backfill_rev(30000.0 + 50 * i, 0.0, K[rp._quarter_start(x)])
            if x < rp.SCALED_END else 6.0 + 0.01 * i,
            "source": rp.SCALED_SOURCE if x < rp.SCALED_END else "excel_daily_data"} for i, x in enumerate(days2)]
pit2 = rp.pit_rows(stored2)
scale = rp.fair_value_scale(stored2, pit2)
px2 = [{"trading_date": x, "close": 1000.0} for x in days2]
eb = {v["trading_date"]: v["eps"] for v in cv.compute_valuations(stored2, px2, pe_mean=40, pe_sd=5)[0]}
ea = {v["trading_date"]: v["eps"] for v in cv.compute_valuations(pit2, px2, pe_mean=40, pe_sd=5)[0]}
check("fair_value_scale = cron_valuation EPS ratio (PIT / stored) on every date",
      all(close(scale.get(x, 1.0), ea[x] / eb[x], 2e-3) for x in eb), str([(x, scale.get(x), ea[x] / eb[x]) for x in list(eb)[:2]]))
check("fair_value_scale is absent once the 45-day window holds no backfill row",
      scale and all(x not in scale for x in days2[days2.index(min(x for x in days2 if x >= rp.SCALED_END)) + 44:]),
      str(max(scale) if scale else None))
check("fair_value_scale moves fair value in Jul 2024 (k 579 stored vs 652 known)",
      any(v > 1.02 for x, v in scale.items() if "2024-08-01" <= x < "2024-08-14"),
      str({x: round(v, 4) for x, v in scale.items() if "2024-08-01" <= x < "2024-08-14"}))

val2 = [{"trading_date": x, "close_price": 1000.0, "fair_value_base": 1100.0} for x in days2]
rev2 = [dict(r, fut_notl_cr=30000.0, opt_prem_cr=0.0) for r in stored2]
_, cap = run_with(cm, cm.compute_signals, {"mcx_daily_revenue": rev2, "mcx_share_price": [dict(p, high=1001.0, low=999.0, volume=1e5) for p in px2],
                                           "mcx_valuation": val2})
sig2 = {r["trading_date"]: r for r in cap.get("mcx_model_signals", [])}
check("cron_models: Model B uses the rescaled fair value",
      sig2 and all(close(r["fair_value_base"], round(1100.0 * scale.get(x, 1.0), 2), 0.011) for x, r in sig2.items()),
      str([(x, r["fair_value_base"], scale.get(x)) for x, r in list(sig2.items())[40:43]]))
check("cron_models: fair value stored as is after the backfill window",
      all(r["fair_value_base"] == 1100.0 for x, r in sig2.items() if x not in scale))

print(f"\n{'OK' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
