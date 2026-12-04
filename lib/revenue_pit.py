"""Point-in-time MCX revenue for signal history (no look-ahead).

The stored mcx_daily_revenue rows for 3 Jan 2022 - 30 Aug 2024 (source mcx_historical_backfill)
are modelled, not reported: each is

    total_rev_cr = 2 * k_q * (fut_notl_cr + 0.016 * opt_notl_cr) / 1e7 + 0.95

with k_q (Rs per crore of futures notional) set per FY quarter so the quarter sums to MCX's
reported revenue. Those results were public only about 45 days after each quarter ended, so a
rolling z-score or moving average over the stored rows uses revenue nobody knew on the day.

pit_total_rev() re-scales such a row with the k of the latest quarter whose results were public
on its date (before the first one was public, the first quarter's own k):

    pit = (stored - 0.95) / k_own * k_known + 0.95

Rows from 1 Sep 2024 on (relay EOD / Excel actuals) and rows from any other source are returned
unchanged. Use it only where history feeds a signal (lib/cron_models, lib/cron_momentum); the
pages that show revenue keep the stored series, which is the better estimate of what happened.

K_BY_QUARTER is read off the stored rows themselves (fut_rev_cr * 1e7 / 2 / fut_notl_cr, constant
within each quarter to 4 decimals), so it carries nothing that is not already in the table.

Jul-Sep 2024 is the one quarter the backfill only half covers (September is actual). The backfill
put the whole quarter's reported total on July and August (k 1050.34, the quarter at 125% of
reported revenue). On 4 Dec 2026 those 43 rows were rescaled so that July-August plus the actual
September rows sum to the quarter's target on the backfill's basis: k 578.76 (old rows in
mcx_daily_revenue_revisions).
scripts/test_revenue_pit.py checks the maths; re-derive the table if the backfill is ever rerun.
"""
from __future__ import annotations
from bisect import bisect_right
from datetime import date, timedelta

SCALED_SOURCE = "mcx_historical_backfill"
SCALED_END = "2024-09-01"          # from this date the stored series is actual
RESULTS_LAG_DAYS = 45              # a quarter's results are public ~45 days after it ends
NONTX_CR = 0.95                    # the backfill's flat non-transaction revenue a day

# k_q by the first day of the calendar quarter (Jan-Mar 2022 = FY22 Q4 ... Jul-Sep 2024 = FY25 Q2).
K_BY_QUARTER = {
    "2022-01-01": 359.8096, "2022-04-01": 423.5324, "2022-07-01": 512.5261, "2022-10-01": 389.3080,
    "2023-01-01": 407.3808, "2023-04-01": 445.3514, "2023-07-01": 559.4004, "2023-10-01": 616.5269,
    "2024-01-01": 652.3811, "2024-04-01": 603.4412, "2024-07-01": 578.7608,
}


def _quarter_start(iso):
    y, m = int(iso[:4]), int(iso[5:7])
    return f"{y:04d}-{(m - 1) // 3 * 3 + 1:02d}-01"


def _quarter_end(start_iso):
    y, m = int(start_iso[:4]), int(start_iso[5:7]) + 3
    if m > 12:
        y, m = y + 1, m - 12
    return date(y, m, 1) - timedelta(days=1)


# (date the quarter's results became public, k), ascending
_KNOWN = sorted((( _quarter_end(q) + timedelta(days=RESULTS_LAG_DAYS)).isoformat(), k)
                for q, k in K_BY_QUARTER.items())
_KNOWN_DATES = [d for d, _ in _KNOWN]


def k_known(iso):
    """k of the latest quarter whose results were public on `iso` (first quarter's k before any)."""
    i = bisect_right(_KNOWN_DATES, iso) - 1
    return _KNOWN[i][1] if i >= 0 else _KNOWN[0][1]


def pit_total_rev(iso, total_rev_cr, source=None):
    """The revenue a signal could have used on `iso`. `source` None means "not read": the date
    alone decides (every stored row before SCALED_END is the backfill)."""
    if total_rev_cr is None or iso >= SCALED_END:
        return total_rev_cr
    if source is not None and source != SCALED_SOURCE:
        return total_rev_cr
    own = K_BY_QUARTER.get(_quarter_start(iso))
    if own is None:
        return total_rev_cr
    return (float(total_rev_cr) - NONTX_CR) / own * k_known(iso) + NONTX_CR


def pit_rows(rows, log=None):
    """Copies of mcx_daily_revenue rows (dicts with trading_date, total_rev_cr and, if selected,
    source) with total_rev_cr made point-in-time; rows without revenue pass through.
    With `log` (a list), appends how many rows were rescaled and flags backfill-period rows that
    were not (a changed source label would otherwise turn the rescaling off silently)."""
    out, rescaled, skipped, first = [], 0, 0, min(K_BY_QUARTER)
    for r in rows:
        v = r.get("total_rev_cr")
        if v is None:
            out.append(r)
            continue
        new = pit_total_rev(r["trading_date"], float(v), r.get("source"))
        if first <= r["trading_date"] < SCALED_END:
            if r.get("source") is None or r.get("source") == SCALED_SOURCE:
                rescaled += 1
            else:
                skipped += 1
        out.append({**r, "total_rev_cr": round(new, 4)})
    if log is not None:
        log.append(f"Point-in-time revenue: {rescaled} backfill rows rescaled")
        if skipped:
            log.append(f"WARNING: {skipped} rows before {SCALED_END} have a source other than "
                       f"{SCALED_SOURCE} and were left as stored (check lib/revenue_pit.py)")
    return out


VALUATION_MA_WINDOW = 45           # lib/cron_valuation.MA_WINDOW (the test keeps them equal)


def _ma45_by_date(rows, special_sessions):
    """lib/cron_valuation's 45-day MA of revenue, by date (same rows kept, same window)."""
    revs = [(r["trading_date"], float(r["total_rev_cr"])) for r in rows
            if r.get("total_rev_cr") is not None and r["trading_date"] not in special_sessions]
    revs.sort()
    out, s = {}, 0.0
    for i, (d, v) in enumerate(revs):
        s += v
        if i >= VALUATION_MA_WINDOW:
            s -= revs[i - VALUATION_MA_WINDOW][1]
        if i >= VALUATION_MA_WINDOW - 1:
            out[d] = s / VALUATION_MA_WINDOW
    return out


def fair_value_scale(stored_rows, pit_rows_):
    """{date: EPS on point-in-time revenue / EPS on stored revenue} for the dates where they differ.

    mcx_valuation's fair values are EPS x P/E with EPS from the 45-day MA of the stored revenue
    (lib/cron_valuation). Multiplying a row's fair value by this ratio gives the fair value the
    same P/E would have put on the revenue known that day. Both MAs are recomputed here from the
    same rows, so the ratio is exactly 1 (and the date absent) once the window holds no backfill
    row. Used by lib/cron_models for Model B only; mcx_valuation and the Fair Value page keep the
    stored series."""
    from lib.mcx_config import TRADING_DAYS, NON_FO_REV_ANNUAL_CR
    try:
        from lib.mcx_config import MCX_SPECIAL_SESSIONS
    except ImportError:
        MCX_SPECIAL_SESSIONS = {}
    stored = _ma45_by_date(stored_rows, MCX_SPECIAL_SESSIONS)
    pit = _ma45_by_date(pit_rows_, MCX_SPECIAL_SESSIONS)
    out = {}
    for d, ma in stored.items():
        den = ma * TRADING_DAYS + NON_FO_REV_ANNUAL_CR
        num = pit.get(d, ma) * TRADING_DAYS + NON_FO_REV_ANNUAL_CR
        if den > 0 and abs(num / den - 1) > 1e-9:
            out[d] = num / den
    return out
