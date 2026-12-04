"""Does each reported quarter's daily F&O revenue add up to a believable share of what MCX reported?

mcx_daily_revenue holds F&O transaction revenue (fut_rev_cr + opt_rev_cr). MCX's reported revenue
from operations (QUARTERLY_ACTUALS in api/quarterly.py) adds clearing, data and other fees, so a
quarter's daily sum sits below it: 84-93% for every quarter from Q4 FY24 to Q2 FY27 (checked
4 Dec 2026). A quarter outside COVERAGE_BAND means stored rows are missing, doubled or mis-scaled:
until 4 Dec 2026 the Jul-Aug 2024 backfill rows carried all of Q2 FY25 and that quarter read 125%.

Pure: no network. scripts/daily_verify.py runs it each morning (report only).
"""
from __future__ import annotations

COVERAGE_BAND = (0.80, 0.97)


def quarter_coverage(rows, actuals, band=COVERAGE_BAND):
    """One dict per reported quarter: quarter, days, fo_cr, reported_cr, ratio, ok.

    rows: mcx_daily_revenue dicts with trading_date (ISO), fut_rev_cr, opt_rev_cr.
    actuals: QUARTERLY_ACTUALS-shaped dicts with quarter, start, end, revenue_cr.
    A quarter with no stored day is reported with ratio None and ok False."""
    lo, hi = band
    out = []
    for q in actuals:
        days, fo = 0, 0.0
        for r in rows:
            d = str(r.get("trading_date", ""))[:10]
            if q["start"] <= d <= q["end"]:
                days += 1
                fo += float(r.get("fut_rev_cr") or 0) + float(r.get("opt_rev_cr") or 0)
        rep = float(q["revenue_cr"])
        ratio = fo / rep if days and rep > 0 else None
        out.append({"quarter": q["quarter"], "days": days, "fo_cr": round(fo, 2),
                    "reported_cr": rep, "ratio": None if ratio is None else round(ratio, 4),
                    "ok": ratio is not None and lo <= ratio <= hi})
    return out
