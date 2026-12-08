#!/usr/bin/env python3
"""Offline tests for the ADR band tracker: lib/strategy_bands.py and /api/models?view=bands.
No network.
Run:  python3 scripts/test_strategy_bands.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np
import pandas as pd
from lib import strategy_bands as sb
from lib import supabase as sbase

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


# 1. The line on day t is a plain OLS on the days before t (reference: numpy polyfit, row by row)
rng = np.random.default_rng(7)
ridx = pd.bdate_range("2022-01-03", periods=400)
rev = pd.Series(np.exp(np.cumsum(rng.normal(0.002, 0.15, 400))) * 3, index=ridx)
a45 = rev.rolling(45).mean()
eps = np.zeros(400)
for i in range(1, 400):
    eps[i] = 0.95 * eps[i - 1] + rng.normal(0, 20)
close = pd.Series(200 + 90 * a45.bfill().values + eps, index=ridx)
pidx = ridx.delete([50, 51, 200])                                   # price missing on 3 revenue days (ffill)
px_rows = [(d.strftime("%Y-%m-%d"), float(close[d])) for d in pidx]
rows = sb.compute([(d.strftime("%Y-%m-%d"), float(v)) for d, v in rev.items()], px_rows)
ref_close = close.reindex(pidx).reindex(ridx, method="ffill")
pairs = pd.DataFrame({"x": a45, "y": ref_close}).dropna()
ref_z = {}
for i in range(sb.MIN_OBS, len(pairs)):
    prior = pairs.iloc[:i]
    b, a = np.polyfit(prior.x, prior.y, 1)
    s = np.sqrt(((prior.y - (a + b * prior.x)) ** 2).sum() / (len(prior) - 2))
    ref_z[pairs.index[i].strftime("%Y-%m-%d")] = (pairs.y.iloc[i] - (a + b * pairs.x.iloc[i])) / s
check("rows cover every fitted day", len(rows) == len(ref_z), (len(rows), len(ref_z)))
check("z equals the reference OLS on prior days", all(abs(r["z"] - ref_z[r["date"]]) < 1e-3 for r in rows))
ratio_ref = rev.rolling(10).mean() / a45
check("10/45 ratio equals the reference", all(abs(r["ratio"] - ratio_ref[pd.Timestamp(r["date"])]) < 1e-4 for r in rows))
check("bands are line ± 1/2 SD", all(abs(r["hi2"] - r["line"] - 2 * r["sd"]) < 0.2 and abs(r["line"] - r["lo1"] - r["sd"]) < 0.2 for r in rows))

# 2. Look-ahead guard: changing later prices never changes earlier rows
px2 = [(d, p * (3 if d >= "2023-01-01" else 1)) for d, p in px_rows]
rows2 = sb.compute([(d.strftime("%Y-%m-%d"), float(v)) for d, v in rev.items()], px2)
early = [(r, r2) for r, r2 in zip(rows, rows2) if r["date"] < "2023-01-01"]
check("rows before a price change are unchanged", early and all(abs(r["z"] - r2["z"]) < 1e-12 for r, r2 in early))

# 2b. Ratio method: z on ln(actual / predicted) against its prior-day mean and SD (reference: numpy, row by row)
rev_in = [(d.strftime("%Y-%m-%d"), float(v)) for d, v in rev.items()]
rrows = sb.compute(rev_in, px_rows, method="ratio")
ref_m, ref_rv = {}, {}
for i in range(sb.MIN_OBS, len(pairs)):
    prior = pairs.iloc[:i]
    b, a = np.polyfit(prior.x, prior.y, 1)
    lr = np.log(prior.y / (a + b * prior.x))
    x, y = pairs.x.iloc[i], pairs.y.iloc[i]
    d = pairs.index[i].strftime("%Y-%m-%d")
    ref_m[d] = ((np.log(y / (a + b * x)) - lr.mean()) / lr.std(ddof=1), (a + b * x) * np.exp(lr.mean()), lr.std(ddof=1))
    q = np.log(prior.y / prior.x)
    ref_rv[d] = (np.log(y / x) - q.mean()) / q.std(ddof=1)
check("ratio: covers the same days as the rupee method", [r["date"] for r in rrows] == [r["date"] for r in rows])
check("ratio: z equals the reference on prior days", all(abs(r["z"] - ref_m[r["date"]][0]) < 1e-3 for r in rrows))
check("ratio: centre is line × exp(mean log ratio)", all(abs(r["line"] - ref_m[r["date"]][1]) < 0.1 for r in rrows))
check("ratio: bands are centre × exp(±1, ±2 SD)",
      all(abs(r["hi2"] - ref_m[r["date"]][1] * np.exp(2 * ref_m[r["date"]][2])) < 0.2
          and abs(r["lo1"] - ref_m[r["date"]][1] * np.exp(-ref_m[r["date"]][2])) < 0.2 for r in rrows))
check("ratio: bands widen with the price (upper gap > lower gap)", all(r["hi1"] - r["line"] > r["line"] - r["lo1"] for r in rrows))
check("ratio: no rupee SD, method recorded", all(r["sd"] is None and r["method"] == "ratio" for r in rrows))
check("ratio view: z equals the reference ln(price / ADR45) on prior days",
      all(abs(r["rv_z"] - ref_rv[r["date"]]) < 1e-3 for r in rrows) and all("rv_z" in r for r in rows))
check("line_at: rupee uses the line, ratio the centre",
      abs(sb.line_at(rows[-1], rows[-1]["adr45"]) - rows[-1]["line"]) < 1 and abs(sb.line_at(rrows[-1], rrows[-1]["adr45"]) - rrows[-1]["line"]) < 1)
rrows2 = sb.compute(rev_in, px2, method="ratio")
early_r = [(r, r2) for r, r2 in zip(rrows, rrows2) if r["date"] < "2023-01-01"]
check("ratio: rows before a price change are unchanged", early_r and all(abs(r["z"] - r2["z"]) < 1e-12 and r["rv_z"] == r2["rv_z"] for r, r2 in early_r))
try:
    sb.compute(rev_in, px_rows, method="log")
    check("unknown method is refused", False)
except ValueError:
    check("unknown method is refused", True)

# 3. States, as-of closes and flags
check("states", [sb.state(-1.2, 1.05), sb.state(1.3, 0.97), sb.state(-2.4, 0.9), sb.state(2.1, 1.1), sb.state(0.3, 1.0)]
      == ["TURNING UP", "TURNING DOWN", "AT LOWER", "AT UPPER", "IN BAND"])
check("closes are as-of (last price on or before the day)", sb.align_close(["2022-03-15", "2022-01-01"], [("2022-03-14", 5.0)]) == [5.0, None])
check("close dates name the day the as-of close is from",
      sb.align_close_dates(["2022-03-15", "2022-03-14", "2022-01-01"], [("2022-03-14", 5.0)]) == ["2022-03-14", "2022-03-14", None])
check("each row carries its close date (an NSE holiday carries the day before's)",
      all(r["close_date"] is not None and r["close_date"] <= r["date"] for r in rows)
      and {r["date"]: r["close_date"] for r in rows}.get(rows[-1]["date"]) == max(d for d, _ in px_rows if d <= rows[-1]["date"]))
seq = [("IN BAND", 0), ("TURNING UP", -1.2), ("TURNING UP", -1.5), ("IN BAND", -0.5), ("TURNING UP", -1.1), ("AT LOWER", -2.2), ("IN BAND", 0)]
fl = sb.flags([{"date": f"d{i}", "state": st, "z": z} for i, (st, z) in enumerate(seq)])
check("flags: latest episode start, sessions ago, count",
      (fl["turning_up"]["date"], fl["turning_up"]["sessions_ago"], fl["turning_up"]["episodes"],
       fl["lower_band"]["sessions_ago"], fl["upper_band"]) == ("d4", 2, 2, 1, None), fl)

# 3b. Recent flag episodes: starts only, newest first, last n, scored after h rows
ep_rows = [{"date": f"2026-01-{i + 1:02d}", "state": st, "z": z, "close": 100.0 + i}
           for i, (st, z) in enumerate([("IN BAND", 0), ("TURNING UP", -1.2), ("TURNING UP", -1.3), ("IN BAND", 0),
                                         ("AT UPPER", 2.1), ("AT UPPER", 2.2), ("IN BAND", 0.5), ("TURNING UP", -1.1)])]
ep = sb.episodes(ep_rows, n=5, h=3)
check("episodes: starts only, newest first", [(e["flag"], e["date"]) for e in ep]
      == [("turning_up", "2026-01-08"), ("upper_band", "2026-01-05"), ("turning_up", "2026-01-02")], ep)
check("episodes: change over h rows, close to close", abs(ep[2]["ret"] - (104.0 / 101.0 - 1)) < 1e-4, ep[2])
check("episodes: open until h rows have passed", ep[0]["ret"] is None and abs(ep[1]["ret"] - (107.0 / 104.0 - 1)) < 1e-4, ep[:2])
check("episodes: last n only", len(sb.episodes(ep_rows, n=2, h=3)) == 2)

# 4. The BSE / Angel One key in .env.local is actually loaded (the loader takes only allow-listed names)
check(".env.local loader takes the NSE-BSE URL and key",
      {"NSEBSE_SUPABASE_URL", "NSEBSE_SUPABASE_KEY"} <= set(sbase._PROJECT_ENV_KEYS))

# 5. Angel One on the tracker: four segments summed per day, days missing one dropped, latest run used
import api.models as am
calls = []
RUN = "f1c823bf-3515-4daf-b2a5-eee6f92c4bad"


def fake_read(table, params="", **kw):
    calls.append((table, params))
    if table == "sb_runs":
        return [{"run_id": RUN}]
    if table == "sb_daily_revenue":
        seg = params.split("segment=eq.")[1].split("&")[0]
        out = [{"trade_date": "2026-01-02", "segment": seg, "revenue_cr": 1.0},
               {"trade_date": "2026-01-05", "segment": seg, "revenue_cr": 2.0}]
        return out if seg != "mtf_net" else out[:1]                 # mtf missing on the 5th
    return [{"trade_date": "2026-01-02", "close": 300.0}]


orig = (sbase.nsebse_read_all, sbase.NSEBSE_SUPABASE_KEY)
sbase.nsebse_read_all, sbase.NSEBSE_SUPABASE_KEY = fake_read, "test-key"
try:
    rev_rows, price_rows, why = am._angel_band_inputs()
finally:
    sbase.nsebse_read_all, sbase.NSEBSE_SUPABASE_KEY = orig
check("Angel One: four segments summed, incomplete day dropped", (rev_rows, why) == ([("2026-01-02", 4.0)], None), rev_rows)
check("Angel One: reads the latest run only", all(f"run_id=eq.{RUN}" in p for t, p in calls if t == "sb_daily_revenue"))
check("Angel One: price read starts at the first revenue day", any("trade_date=gte.2026-01-02" in p for t, p in calls if t == "sb_share_prices"))

# 5b. Motilal Oswal: the same loader with its own broker, three segments and ticker
calls[:] = []
sbase.nsebse_read_all, sbase.NSEBSE_SUPABASE_KEY = fake_read, "test-key"
try:
    mo_rows, mo_px, mo_why = am._mosl_band_inputs()
finally:
    sbase.nsebse_read_all, sbase.NSEBSE_SUPABASE_KEY = orig
check("Motilal Oswal: fo + cash + comm summed, both days complete", (mo_rows, mo_why) == ([("2026-01-02", 3.0), ("2026-01-05", 6.0)], None), mo_rows)
check("Motilal Oswal: its own broker run", any("broker_id=eq.MOSL" in p for t, p in calls if t == "sb_runs"), calls)
check("Motilal Oswal: no MTF segment requested", not any("segment=eq.mtf" in p for t, p in calls), calls)
check("Motilal Oswal: its own price ticker", any("ticker=eq.MOTILALOFS.NS" in p for t, p in calls if t == "sb_share_prices"), calls)
check("bands: Motilal Oswal is listed with ₹ bands", any(n == "Motilal Oswal" for n, *_ in am.BAND_STOCKS)
      and am.BAND_METHOD.get("Motilal Oswal", "rupee") == "rupee")

# 5c. A line that slopes down is flagged: no bands on the page
ok_fit, note = am._fit_check({"b": 215.5})
bad_fit, bad_note = am._fit_check({"b": -62.8})
check("fit check: a positive slope fits", (ok_fit, note) == (True, None))
check("fit check: a negative slope doesn't, with a note", bad_fit is False and "slope \u221262.8" in bad_note and "no bands" in bad_note, bad_note)
check("fit check: the note uses a real minus sign, not a hyphen", "-" not in bad_note.split("slope ")[1].split(" ")[0], bad_note)
check("fit check: a zero or missing slope doesn't", am._fit_check({"b": 0.0})[0] is False and am._fit_check({})[0] is False)

# 6. A run id that isn't a UUID never reaches a query filter
RUN, calls[:] = "x&segment=eq.fo", []
sbase.nsebse_read_all, sbase.NSEBSE_SUPABASE_KEY = fake_read, "test-key"
try:
    bad = am._angel_band_inputs()
finally:
    sbase.nsebse_read_all, sbase.NSEBSE_SUPABASE_KEY = orig
check("Angel One: non-UUID run id is refused", bad[0] is None and "not a UUID" in bad[2], bad)
check("Angel One: no revenue query made with it", not any(t == "sb_daily_revenue" for t, _ in calls), calls)

# 7. MCX on the tracker reads only the live series (no look-ahead backfill before Sep 2024)
mcx_calls = []
def fake_mcx_read(table, params="", **kw):
    mcx_calls.append((table, params))
    return []
orig_read = am.supabase_read_all
am.supabase_read_all = fake_mcx_read
try:
    am._mcx_band_inputs()
finally:
    am.supabase_read_all = orig_read
check("MCX: revenue and price reads start at the clean date",
      len(mcx_calls) == 2 and all(f"trading_date=gte.{am.MCX_CLEAN_FROM}" in p for _, p in mcx_calls), mcx_calls)
check("MCX: clean date is after the Aug 2024 backfill", am.MCX_CLEAN_FROM >= "2024-09-01")

# 7b. Muhurat sessions stay out even though their day_type is an ordinary one (as in the stored rows)
def fake_mcx_rows(table, params="", **kw):
    if table == "mcx_daily_revenue":
        return [{"trading_date": "2025-10-20", "total_rev_cr": 9.0, "day_type": "HIGH", "source": "mcx_historical"},
                {"trading_date": "2025-10-21", "total_rev_cr": 1.2612, "day_type": "MEDIUM", "source": "mcx_historical"},
                {"trading_date": "2025-10-23", "total_rev_cr": 8.0, "day_type": "LOW", "source": "mcx_historical"}]
    return [{"trading_date": "2025-10-20", "close": 1800.0}]
am.supabase_read_all = fake_mcx_rows
try:
    mrev, _ = am._mcx_band_inputs()
finally:
    am.supabase_read_all = orig_read
check("MCX: the 21 Oct 2025 Muhurat is dropped (day_type MEDIUM)", [d for d, _ in mrev] == ["2025-10-20", "2025-10-23"], mrev)

# 8. Band method per stock: ratio bands for MCX only (BSE and Angel One were not in the follow-up study)
check("band methods: MCX ratio, the rest rupee",
      am.BAND_METHOD.get("MCX") == "ratio" and all(am.BAND_METHOD.get(n, "rupee") == "rupee" for n, _, _ in am.BAND_STOCKS if n != "MCX"))

# 9. The page quotes VERDICT. The revenue trend lagged buy-and-hold (30 Nov 2026 backtest) and fails the
#    stress test on point-in-time revenue (20 Nov correction), so it must not read as a pass
trend = next(r for r in sb.VERDICT["rules"] if r["rule"] == "Revenue trend (10d > 45d), long only")
check("verdict: revenue trend is Not proven, against buy-and-hold, Sharpe flagged as vs cash",
      trend["verdict"] == "Not proven" and "+137% against +212%" in trend["detail"].split(";")[0]
      and "against cash" in trend["detail"] and "Passes" not in trend["verdict"], trend)
check("verdict: dates (tested 21 Nov, revised 30 Nov) and a note for the drawer",
      (sb.VERDICT["tested"], sb.VERDICT["as_of"], bool(sb.VERDICT.get("note"))) == ("2026-11-21", "2026-11-30", True))

print(f"\n{'ALL PASS' if not failed else str(failed) + ' FAILED'}")
sys.exit(1 if failed else 0)
