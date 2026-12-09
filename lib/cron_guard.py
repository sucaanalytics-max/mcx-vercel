"""
Stand-down check for the fallback Vercel crons (momentum, commodity_signals).

daily_verify recomputes every signal table at 07:00 IST on the relay Mac. The
Vercel crons for momentum and commodity_signals stay as fallbacks for a morning
when that run fails or the Mac is down, and stand down when there is nothing
new to compute: the signal table's latest date already reaches the latest date
its inputs allow. One row per table is read (newest first, limit 1), instead of
the whole input tables the recompute reads.

Only the HTTP cron path checks this. scripts/run_cron.py and daily_verify call
the compute functions directly and always recompute; ?force=1 on the cron URL
(with the secret) does too, and mode=backfill never stands down.
"""
from lib.supabase import get_rows

# job -> (signal table, [(input table, PostgREST filter), ...]). The filters
# match what each job counts as an input row: momentum pairs a day's revenue
# with that day's close; commodity_signals skips no-trade rows (turnover 0).
INPUTS = {
    "momentum": ("mcx_momentum_signals", [
        ("mcx_daily_revenue", "&total_rev_cr=not.is.null"),
        ("mcx_share_price", "&close=gt.0"),
    ]),
    "commodity_signals": ("mcx_commodity_signals", [
        ("mcx_commodity_daily", "&turnover_cr=gt.0"),
    ]),
}


def latest_date(table, filters="", read=get_rows):
    """The newest trading_date in `table` (with `filters`), or None."""
    rows = read(table, f"?select=trading_date&order=trading_date.desc&limit=1{filters}")
    return rows[0]["trading_date"] if rows else None


def stand_down(job, read=get_rows):
    """(True, detail) when `job`'s table already has a row for the latest date
    its inputs allow, so a recompute would rewrite the same rows; else
    (False, detail). Any failed or empty read means run: a fallback that
    wrongly stands down is worse than one that recomputes."""
    table, inputs = INPUTS[job]
    try:
        have = latest_date(table, read=read)
        latest_in = {t: latest_date(t, f, read=read) for t, f in inputs}
    except Exception as e:
        return False, {"check_failed": str(e)[:120]}
    detail = {"signals_through": have, "inputs_through": latest_in}
    if not have or not all(latest_in.values()):
        return False, detail
    # A signal row needs every input on its date, so the newest computable date
    # is at most the earliest of the inputs' latest dates.
    return have >= min(latest_in.values()), detail


def check_or_none(job, mode, qs):
    """For a cron handler: the JSON body to send instead of recomputing, or
    None to go ahead. Stands down only for mode recent / latest without force."""
    if mode == "backfill" or qs.get("force", ["0"])[0] not in ("", "0", "false"):
        return None
    done, detail = stand_down(job)
    if not done:
        return None
    return {"success": True, "skipped": True, "job": job, "mode": mode,
            "reason": "already current: the 07:00 daily_verify run (or an earlier run) "
                      "wrote the latest date its inputs allow",
            **detail}
