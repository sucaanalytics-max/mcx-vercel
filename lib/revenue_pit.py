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
    "2024-01-01": 652.3811, "2024-04-01": 603.4412, "2024-07-01": 1050.3377,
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
