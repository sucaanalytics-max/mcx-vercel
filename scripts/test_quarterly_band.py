#!/usr/bin/env python3
"""Offline tests for the Quarter P&L run-rate backtest and its measured ranges
(api/quarterly.py: _runrate_backtest, _band_at, _range, _pct). No network.
Run:  python3 scripts/test_quarterly_band.py"""
import importlib.util
import os
import sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
spec = importlib.util.spec_from_file_location("quarterly_band", os.path.join(ROOT, "api", "quarterly.py"))
q = importlib.util.module_from_spec(spec)
spec.loader.exec_module(q)
from lib.calendar import session_weight  # noqa: E402

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


def close(a, b, tol=1e-6):
    return a is not None and b is not None and abs(a - b) <= tol


# ── Percentiles, interpolation, ranges ───────────────────────────────────────
check("percentile is linear between order statistics",
      close(q._pct([5, 1, 4, 2, 3], 0.1), 1.4) and close(q._pct([1, 2, 3, 4, 5], 0.9), 4.6) and q._pct([7], 0.9) == 7)


def pts(*rows):
    """rows: (completion, n, q10, q90) for one series 'x'."""
    return {"points": [{"completion": c, "x": {"n": n, "q10": lo, "q90": hi}} for c, n, lo, hi in rows]}


rb = pts((0.0, 6, -0.30, 0.10), (0.5, 6, -0.10, 0.06), (1.0, 6, -0.02, 0.02))
check("band at a measured point", q._band_at(rb, "x", 0.5) == (-0.10, 0.06))
lo, hi = q._band_at(rb, "x", 0.25)
check("band is linear between points", close(lo, -0.20) and close(hi, 0.08), (lo, hi))
check("band held flat beyond the last point", q._band_at(rb, "x", 1.2) == (-0.02, 0.02))
rb2 = pts((0.0, 6, -0.30, 0.10), (0.5, 3, -0.10, 0.06), (1.0, 6, -0.02, 0.02))
lo, hi = q._band_at(rb2, "x", 0.5)
check("a point with too few quarters is skipped", close(lo, -0.16) and close(hi, 0.06), (lo, hi))
check("no usable point: no band", q._band_at(pts((0.5, 2, -0.1, 0.1)), "x", 0.5) is None and q._band_at(None, "x", 0.5) is None)
check("range = projection ÷ (1 + q90) to ÷ (1 + q10)", q._range(100, (-0.1, 0.25)) == (80.0, 111.1))

# ── Run-rate backtest on synthetic quarters ──────────────────────────────────
# Eight quarters, Q3 FY25 - Q2 FY27. Each session books rate × session_weight, so a full-day
# run-rate projects the rest of the quarter exactly; the rate steps up every quarter.
BOUNDS = [("2024-10-01", "2024-12-31", 3), ("2025-01-01", "2025-03-31", 4), ("2025-04-01", "2025-06-30", 1),
          ("2025-07-01", "2025-09-30", 2), ("2025-10-01", "2025-12-31", 3), ("2026-01-01", "2026-03-31", 4),
          ("2026-04-01", "2026-06-30", 1), ("2026-07-01", "2026-09-30", 2)]
RATES = [4, 4.5, 5.5, 5.5, 9, 12, 10, 11]


def quarter_rows(start, end, rate):
    out, d = [], date.fromisoformat(start)
    while d <= date.fromisoformat(end):
        if q._is_trading_day(d) and session_weight(d) > 0:
            v = rate * session_weight(d)
            out.append({"trading_date": d.isoformat(), "total_rev_cr": v, "current_total_rev_cr": v,
                        "source": "mcx_relay_eod"})
        d += timedelta(days=1)
    return out


ACTS, ROWS = [], []
for i, ((s, e, qn), rate) in enumerate(zip(BOUNDS, RATES)):
    rs = quarter_rows(s, e, rate)
    ROWS += rs
    fo = sum(r["total_rev_cr"] for r in rs)
    rev = round(fo * 1.10, 1)
    exp = round(40 + 0.2 * rev, 1)
    ACTS.append({"quarter": f"S{i}", "label": "", "fy": "FY", "q_num": qn, "start": s, "end": e,
                 "revenue_cr": rev, "expenses_cr": exp, "pat_cr": round(5 + 0.78 * (rev - exp), 1)})

bt = q._runrate_backtest(ROWS, ACTS)
by = {(r["quarter"], r["point"]): r for r in bt["rows"]}
check("quarters are tested once two earlier ones are reported (S0, S1 never)",
      bt["quarters"] == [a["quarter"] for a in ACTS[2:]], bt["quarters"])
check("... point by point: S2 (Apr-Jun) waits for S1's Q4 results (60-day deadline, 30 May)",
      ("S2", 0.5) not in by and ("S2", 0.75) in by and ("S3", 0.0) in by)
mid = [by[(a["quarter"], 0.5)]["err"]["fo_revenue"] for a in ACTS[3:]]
check("a steady run-rate projects the quarter exactly (F&O error 0 at 50%)", all(abs(e) < 1e-4 for e in mid), mid)
e0 = by[("S4", 0.0)]["err"]["fo_revenue"]
check("before the first session the projection runs on the previous quarter's rate", close(e0, 5.5 / 9 - 1, 1e-3), e0)
check("share known = (reported − F&O) / F&O of a reported quarter", close(by[("S4", 0.5)]["share_used"], 0.10, 1e-3),
      by[("S4", 0.5)]["share_used"])
r = by[("S5", 0.25)]
check("results are used only once out: 25% into S5 (late Jan) S4 (Oct-Dec) is not yet reported",
      r["known_through"] == "S3" and r["share_from"] == "S3", (r["as_of"], r["known_through"]))
r = by[("S5", 0.75)]
check("... and 75% in (March) it is, by SEBI's 45-day deadline", r["known_through"] == "S4", (r["as_of"], r["known_through"]))
check("the error is projection ÷ outcome − 1",
      close(by[("S6", 0.5)]["err"]["pat"], by[("S6", 0.5)]["pat_projected_cr"] / ACTS[6]["pat_cr"] - 1, 2e-4))

# A "reported" date overrides the deadline
late = [dict(a) for a in ACTS]
late[6]["reported"] = "2026-09-25"
r = {(x["quarter"], x["point"]): x for x in q._runrate_backtest(ROWS, late)["rows"]}[("S7", 0.75)]
check("a quarter is used only from its reported date", r["known_through"] == "S5", (r["as_of"], r["known_through"]))

# No look-ahead: a huge first print late in S7 moves only the points after it
spike_day = [x for x in ROWS if x["trading_date"].startswith("2026-09")][-3]["trading_date"]
spiked = [dict(x, total_rev_cr=x["total_rev_cr"] * 50) if x["trading_date"] == spike_day else x for x in ROWS]
by2 = {(x["quarter"], x["point"]): x for x in q._runrate_backtest(spiked, ACTS)["rows"]}
same = all(by2[("S7", p)]["fo_projected_cr"] == by[("S7", p)]["fo_projected_cr"] for p in (0.0, 0.25, 0.5, 0.75))
check("a later first print never reaches an earlier projection", same)
check("the outcome is the stored value, not the first print",
      by2[("S7", 1.0)]["fo_outcome_cr"] == by[("S7", 1.0)]["fo_outcome_cr"]
      and by2[("S7", 1.0)]["fo_projected_cr"] > by[("S7", 1.0)]["fo_projected_cr"])

# Modelled daily rows (before lib.revenue_pit.SCALED_END) are not tested and give no share
mod = [{"quarter": "M0", "label": "", "fy": "FY", "q_num": 2, "start": "2024-07-01", "end": "2024-09-30",
        "revenue_cr": 300, "expenses_cr": 100, "pat_cr": 160}] + ACTS
mod_rows = quarter_rows("2024-07-01", "2024-09-30", 4.4) + ROWS
check("a quarter of modelled daily rows is left out", "M0" not in q._runrate_backtest(mod_rows, mod)["quarters"])
check("... and has no non-F&O share", q._fo_by_quarter(mod_rows, mod)["M0"]["share"] is None
      and q._fo_by_quarter(mod_rows, mod)["S0"]["share"] is not None)

pt = {p["completion"]: p for p in bt["points"]}
check("percentiles over the quarters at each point", pt[0.5]["fo_revenue"]["n"] == 5 and pt[1.0]["fo_revenue"]["n"] == 6,
      {c: p["fo_revenue"]["n"] for c, p in pt.items()})

# ── generate_quarterly: ranges from the backtest, or flagged when it is missing ──
q.QUARTERLY_ACTUALS = ACTS
cur = quarter_rows("2026-10-01", "2026-11-13", 12)
q.supabase_read = lambda table, params, **kw: [] if "lt." in params else cur
q.supabase_read_all = lambda table, params, **kw: ROWS
res = q.generate_quarterly(today=date(2026, 11, 16))
cq, nf, band = res["current_quarter"], res["non_fo"], res["current_quarter"]["band"]
b = q._band_at(res["runrate_backtest"], "revenue", band["completion"])
check("ranges come from the measured errors", band["calibrated"] and not res["errors"]
      and (nf["revenue_low_cr"], nf["revenue_high_cr"]) == q._range(nf["revenue_projected_cr"], b), res["errors"])
bp = q._band_at(res["runrate_backtest"], "pat_fo", band["completion"])
check("F&O-only PAT range uses its own errors", (cq["pat_low_cr"], cq["pat_high_cr"]) == q._range(cq["pat_projected_cr"], bp))


def offline(*a, **k):
    raise RuntimeError("offline")


q.supabase_read_all = offline
res = q.generate_quarterly(today=date(2026, 11, 16))
check("without the backtest the old range is used and flagged",
      not res["current_quarter"]["band"]["calibrated"]
      and any("run-rate backtest unavailable" in e for e in res["errors"]), res["errors"])

print(f"\n{failed} FAILED" if failed else "\nAll quarterly band tests passed.")
sys.exit(1 if failed else 0)
