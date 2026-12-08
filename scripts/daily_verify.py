#!/usr/bin/env python3
"""
MCX Daily Verification & Backfill — runs at 07:00 IST
Checks previous trading day's data integrity and backfills gaps.

Designed for launchd (macOS) or Task Scheduler (Windows).

Each morning it also reconciles recent relay EOD rows with MCX's historical
detailed report and replaces any that differ by more than 1% (see
reconcile_decision).

Usage:
  python3 scripts/daily_verify.py           # verify last 3 trading days
  python3 scripts/daily_verify.py --days 7  # verify last 7 trading days
"""
import sys, os, json, urllib.request, urllib.error
from datetime import datetime, timedelta, timezone

# Force UTF-8 on Windows
if sys.platform == "win32":
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lib.mcx_config import (
    SUPABASE_URL, SUPABASE_ANON_KEY,
    FUTURES_RATE, OPTIONS_RATE,
    now_ist, is_trading_day, get_day_type, session_total, supabase_upsert, supabase_read,
    supabase_read_all,
)
try:
    from lib.mcx_config import has_session, MCX_SPECIAL_SESSIONS
except ImportError:                             # older lib: no special sessions
    has_session, MCX_SPECIAL_SESSIONS = is_trading_day, {}

# ── Relay EOD reconciliation ─────────────────────────────────────────────────
# A relay EOD row is the market-watch cumulative taken just after the close;
# MCX's historical detailed report is the exchange's own full-day figure. On
# summer days they agree to within 1% (101 relay days, Mar–Sep 2026: median
# -0.01%, worst -0.83%). A bigger gap means the stored row is short or stale,
# e.g. a 23:30 capture on a 23:55 winter day, where the last 25 minutes carry
# ~4% of the day. Such rows are replaced with the historical figure.
RECONCILE_TOLERANCE_PCT = 1.0
# Only rows written by these sources are replaced automatically. The historical
# source is included so a row replaced from a not-yet-final report corrects
# itself on a later morning. Imported Excel rows are left for a human.
REPLACEABLE_SOURCES = {"mcx_relay_eod", "mcx_historical"}
REVIEW_THRESHOLD_PCT = 5.0   # flag, don't replace, other sources beyond this
# data_source on a replacement row. The mcx_daily_revenue_guard trigger lets
# exactly this (with source 'mcx_historical') replace a relay EOD row; every
# other non-relay write over a relay row is still refused.
RECONCILED_DATA_SOURCE = "mcx_historical_reconciled"
DEFAULT_DAYS = 3             # T-1's options leg is often unsettled at 07:00
# Older rows from a replaceable source are checked again every morning until a
# check settles them ("ok"), however long MCX takes to finalise the report. Up
# to 8 Dec 2026 a row was checked on DEFAULT_DAYS mornings only, so a short
# relay row whose report was still partial on all three was never compared.
RECHECK_DAYS = 30            # calendar days back
# Dates whose last check said "ok", so later runs skip them. Local to the Mac
# that runs this (gitignored); losing it only means one run re-checks 30 days.
RECONCILE_STATE = os.environ.get("MCX_RECONCILE_STATE") or os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".claude", "state", "reconcile-state.json")
# relay_heartbeat row this run writes its outcome to (the relay's own row is
# MCX_RELAY_ID, "default"); /api/refresh?health=1 ignores it for relay health.
RUN_STATUS_ID = "daily_verify"


def load_settled(path=None):
    """{date: note} of dates already settled; {} when the file is missing or bad."""
    try:
        with open(path or RECONCILE_STATE) as f:
            return dict(json.load(f).get("settled") or {})
    except (OSError, ValueError, AttributeError):
        return {}


def save_settled(settled, today_iso, path=None):
    """Write the settled dates, dropping those older than RECHECK_DAYS + 15."""
    path = path or RECONCILE_STATE
    cutoff = (datetime.strptime(today_iso, "%Y-%m-%d") - timedelta(days=RECHECK_DAYS + 15)).strftime("%Y-%m-%d")
    keep = {d: v for d, v in settled.items() if d >= cutoff}
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"settled": keep}, f, indent=1, sort_keys=True)
    os.replace(tmp, path)


def recheck_candidates(t, verified, settled, read=None):
    """Older stored rows to reconcile this morning: trading dates within
    RECHECK_DAYS of t, not among the dates verify_date already covers, from a
    replaceable source (relay EOD, historical, or a reconciled replacement,
    which may itself have come from a report that was not final), and not yet
    settled. Oldest first. A failed read raises."""
    since = (t - timedelta(days=RECHECK_DAYS)).strftime("%Y-%m-%d")
    rows = (read or (lambda: supabase_read_all(
        "mcx_daily_revenue",
        f"?trading_date=gte.{since}&select=trading_date,total_rev_cr,fut_rev_cr,opt_rev_cr,"
        f"fut_notl_cr,opt_prem_cr,source,data_source&order=trading_date.asc",
        max_rows=200)))() or []
    today = t.strftime("%Y-%m-%d")
    return [r for r in rows
            if r["trading_date"] < today and r["trading_date"] not in verified
            and r["trading_date"] not in settled and r.get("source") in REPLACEABLE_SOURCES]


def write_run_status(status, summary, t=None, upsert=None):
    """One relay_heartbeat row (relay_id 'daily_verify') with this run's outcome:
    status 'ok' / 'issues' / 'failed', last_error the first problems. Returns an
    error string, or None. Never raises: a failed write is printed and the
    run's exit code still reports the run."""
    t = t or now_ist()
    row = {"relay_id": RUN_STATUS_ID, "heartbeat_at": t.strftime("%Y-%m-%dT%H:%M:%S+05:30"),
           "trading_date": t.strftime("%Y-%m-%d"), "status": status,
           "last_error": (summary or None) and summary[:200]}
    try:
        (upsert or supabase_upsert)("relay_heartbeat", row, on_conflict="relay_id")
        return None
    except Exception as e:                     # noqa: BLE001 - report only
        return f"{type(e).__name__}: {str(e)[:150]}"


def reconcile_decision(stored, hist, tolerance_pct=RECONCILE_TOLERANCE_PCT):
    """Compare a stored mcx_daily_revenue row with MCX's historical report.

    Returns (action, delta_pct, reason). action is one of:
      "unsettled" — the report isn't final yet (a leg missing or far below
                    what's stored); check again tomorrow
      "ok"        — within tolerance
      "replace"   — outside tolerance and the row may be replaced
      "review"    — well outside tolerance but from a source we don't replace
    delta_pct is (historical - stored) / historical × 100, or None.
    """
    total = hist.get("total_rev_cr") or 0
    # A ~1-hour special session books well under Rs 1 Cr some years (2024: 0.4964).
    special = stored.get("trading_date") in MCX_SPECIAL_SESSIONS
    in_range = (0 < total <= 50.0) if special else (1.0 <= total <= 50.0)
    if (hist.get("opt_rev_cr") or 0) <= 0 or not in_range:
        return "unsettled", None, "options leg missing or total out of range"
    # MCX publishes T-1's report in pieces. A leg under half of what the relay
    # saw is a partial report, not a correction.
    for leg in ("fut_notl_cr", "opt_prem_cr"):
        if (stored.get(leg) or 0) > 0 and (hist.get(leg) or 0) < 0.5 * stored[leg]:
            return "unsettled", None, f"{leg} below half of stored"

    delta_pct = (total - stored["total_rev_cr"]) / total * 100
    if abs(delta_pct) <= tolerance_pct:
        return "ok", delta_pct, ""
    if stored.get("source") in REPLACEABLE_SOURCES:
        return "replace", delta_pct, ""
    if abs(delta_pct) > REVIEW_THRESHOLD_PCT:
        return "review", delta_pct, ""
    return "ok", delta_pct, "outside tolerance but source not replaceable"


def historical_record(date_iso, hist):
    """mcx_daily_revenue row built from a historical-report dict."""
    from datetime import datetime as dt
    return {
        "trading_date": date_iso,
        "day_type": get_day_type(dt.strptime(date_iso, "%Y-%m-%d")),
        "source": "mcx_historical",
        "data_source": "mcx_historical_detailed",
        "is_actual": True,
        **hist,
    }


def replace_with_historical(date_iso, hist):
    """Overwrite the stored row with the historical figure. Returns an error
    string, or None on success. Confirms the write took: an UPDATE that RLS or
    the mcx_daily_revenue_guard trigger (scripts/sql/guard_mcx_daily_revenue.sql)
    skips comes back as success with zero rows. The guard admits this write
    only because of its RECONCILED_DATA_SOURCE marker."""
    record = {**historical_record(date_iso, hist), "data_source": RECONCILED_DATA_SOURCE}
    try:
        written = supabase_upsert("mcx_daily_revenue", record, on_conflict="trading_date")
    except Exception as e:
        return str(e)[:200]
    if not written or abs((written[0].get("total_rev_cr") or 0) - record["total_rev_cr"]) > 1e-4:
        return ("upsert changed no row: refused by RLS, or by an mcx_daily_revenue_guard "
                "trigger older than this code (re-run scripts/sql/guard_mcx_daily_revenue.sql)")
    return None


# ── Helpers ──────────────────────────────────────────────────────────────────

_hist_unavailable = None   # set when the MCX historical client can't load


def fetch_mcx_historical(date_iso):
    """Fetch from MCX Historical API (reuse relay logic)."""
    global _hist_unavailable
    try:
        from scripts.mcx_relay import fetch_mcx_historical as _fetch
    except Exception as e:
        # Typically curl_cffi missing because launchd ran /usr/bin/python3.
        # Remember why, so the run reports it instead of silently skipping
        # every cross-check.
        _hist_unavailable = f"{type(e).__name__}: {e}"
        return None
    try:
        return _fetch(date_iso)
    except Exception:
        return None


def get_daily_revenue(date_iso):
    """Read daily revenue record from Supabase: the row, or None if there is
    none. A failed read raises. On 18 Nov 2026 a timed-out read returned None
    here, so a stored day was reported MISSING and re-inserted (409)."""
    rows = supabase_read(
        "mcx_daily_revenue",
        f"?trading_date=eq.{date_iso}&limit=1"
    )
    return rows[0] if rows else None


def get_snapshot_summary(date_iso):
    """Get first/last snapshot + count for a date."""
    try:
        snaps = supabase_read(
            "mcx_snapshots",
            f"?trading_date=eq.{date_iso}&select=captured_at,total_rev_cr,elapsed_min,session_closed,confidence&order=captured_at.asc"
        )
        if not snaps:
            return None
        last = snaps[-1]
        first = snaps[0]
        return {
            "count": len(snaps),
            "first_at": first["captured_at"],
            "last_at": last["captured_at"],
            "last_rev": last["total_rev_cr"],
            "last_elapsed": last["elapsed_min"],
            "session_closed": last["session_closed"],
            "confidence": last["confidence"],
        }
    except Exception:
        return None


def backfill_from_historical(date_iso):
    """Write a missing mcx_daily_revenue row from MCX's historical report.
    Returns (record, None) on success, else (None, why it wasn't written)."""
    hist = fetch_mcx_historical(date_iso)
    if not hist:
        if _hist_unavailable:
            return None, f"MCX historical client unavailable ({_hist_unavailable})"
        return None, "MCX historical report unavailable"
    rev = hist["total_rev_cr"]
    # A ~1-hour special session books well under Rs 0.5 Cr some years (2024: 0.4964).
    too_low = rev <= 0 if date_iso in MCX_SPECIAL_SESSIONS else rev < 0.5
    if too_low or rev > 50.0:
        return None, f"historical figure {rev:.4f} Cr outside the plausible range, not written"

    record = historical_record(date_iso, hist)
    try:
        # Merge on the unique trading_date, not the surrogate id (see supabase_upsert).
        supabase_upsert("mcx_daily_revenue", record, on_conflict="trading_date")
    except Exception as e:
        return None, f"upsert failed: {str(e)[:200]}"
    return record, None


_PY_HAS_DEPS = {}


def _py_has_deps(py, probe=None):
    """True if `py` can import the helpers' third-party packages."""
    if py not in _PY_HAS_DEPS:
        import subprocess
        probe = probe or subprocess.run
        try:
            _PY_HAS_DEPS[py] = probe([py, "-c", "import curl_cffi, pandas"],
                                     capture_output=True, timeout=30).returncode == 0
        except Exception:
            _PY_HAS_DEPS[py] = False
    return _PY_HAS_DEPS[py]


def _homebrew_python():
    """Interpreter for the scripts/*.py helpers: the first candidate that can
    actually import curl_cffi, not merely the first that exists.

    On 10 Nov 2026 a Homebrew upgrade repointed /opt/homebrew/bin/python3 to a
    fresh 3.15 with no packages. "First that exists" sent every helper there;
    bhav_refresh died on import and the run still printed "Backfilled commodity
    data". launchd plists may also pin /usr/bin/python3 (3.9, no packages)."""
    import shutil
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    candidate_pys = [
        os.environ.get("MCX_PYTHON"),
        sys.executable,
        os.path.join(root, ".venv", "bin", "python"),
        "/opt/homebrew/bin/python3.14",
        "/opt/homebrew/opt/python@3.14/bin/python3.14",
        shutil.which("python3.14"),
        "/opt/homebrew/bin/python3",
        shutil.which("python3"),
    ]
    seen = []
    for p in candidate_pys:
        if p and p not in seen and os.path.exists(p):
            seen.append(p)
            if _py_has_deps(p):
                return p
    return sys.executable


def _run_script_rc(script_name, args, timeout=60):
    """Run a scripts/*.py helper; returns (exit code or None, output tail)."""
    try:
        import subprocess
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        result = subprocess.run(
            [_homebrew_python(), os.path.join(project_dir, "scripts", script_name), *args],
            capture_output=True, text=True, timeout=timeout, cwd=project_dir,
        )
        return result.returncode, (result.stderr.strip() or result.stdout.strip())[-300:]
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"


def _run_script(script_name, args, timeout=60):
    """Run a scripts/*.py helper under the homebrew interpreter."""
    rc, tail = _run_script_rc(script_name, args, timeout)
    if rc == 0:
        return True
    print(f"  {script_name} {'failed' if rc is None else 'error'}: {tail[-200:]}")
    return False


def commodity_oi_command(uv=None, py=None):
    """argv for the nightly OI refresh from MCX's Bhavcopy. It needs curl_cffi,
    which the helper interpreter may lack, so it runs through scripts/mcx_uv.sh
    (pyproject.toml + uv.lock, `local` extra) when uv exists, else under the
    helper interpreter. uv: path to uv, "" to force the fallback, None to look."""
    import shutil
    script = os.path.join("scripts", "backfill_commodity_oi.py")
    if uv is None:
        uv = next((p for p in (shutil.which("uv"), "/opt/homebrew/bin/uv",
                               os.path.expanduser("~/.local/bin/uv")) if p and os.path.exists(p)), "")
    if uv:
        return ["bash", os.path.join("scripts", "mcx_uv.sh"), "python", "-I", script, "--nightly"]
    return [py or _homebrew_python(), script, "--nightly"]


def run_commodity_oi_backfill(run=None, timeout=600):
    """Run backfill_commodity_oi --nightly. Returns (ok, output tail)."""
    import subprocess
    run = run or subprocess.run
    project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    try:
        r = run(commodity_oi_command(), capture_output=True, text=True,
                timeout=timeout, cwd=project_dir)
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"
    return r.returncode == 0, (r.stderr.strip() or r.stdout.strip())[-300:]


def commodity_coverage(date_iso):
    """(rows, contracts) of the REAL per-commodity breakdown stored for a date.
    turnover_cr > 0 skips the Dhan OI-only stub rows (see bhav_refresh
    get_commodity_dates). Raises on a read error."""
    rows = supabase_read(
        "mcx_commodity_daily",
        f"?trading_date=eq.{date_iso}&turnover_cr=gt.0&select=contracts"
    ) or []
    return len(rows), sum(r.get("contracts") or 0 for r in rows)


# bhav_refresh --commodity exit codes
_BHAV_NOT_READY = 3


def run_bhav_refresh(date_iso):
    """Run bhav_refresh for the per-commodity breakdown only. Returns
    (exit code or None, output tail)."""
    return _run_script_rc("bhav_refresh.py", ["--commodity", date_iso], timeout=120)


def check_commodity_breakdown(date_iso, result):
    """Step 3: the date must end with a real breakdown in mcx_commodity_daily.
    A backfill is reported only once the rows are actually there; anything
    else is an ISSUE, so the run exits non-zero."""
    try:
        n, _ = commodity_coverage(date_iso)
    except Exception as e:
        result["issues"].append(f"mcx_commodity_daily read failed: {str(e)[:120]}")
        return
    if n:
        return
    rc, tail = run_bhav_refresh(date_iso)
    try:
        n, contracts = commodity_coverage(date_iso)
    except Exception as e:
        result["issues"].append(f"mcx_commodity_daily re-read failed after backfill: {str(e)[:120]}")
        return
    if n:
        result["actions"].append(f"Backfilled commodity data: {n} rows, {contracts:,} contracts")
        return
    last = (tail or "").strip().splitlines()[-1:] or ["no output"]
    why = ("MCX report not complete yet" if rc == _BHAV_NOT_READY
           else "bhav_refresh did not finish" if rc is None
           else f"bhav_refresh exit {rc}")
    result["issues"].append(f"No commodity breakdown in mcx_commodity_daily ({why}: {last[0][:160]})")


# ── Calendar coverage ────────────────────────────────────────────────────────

def calendar_check(status_fn=None):
    """Step 0: the MCX holiday calendar must cover the running year. When it
    doesn't, every holiday is treated as a trading day, so the dates this run
    verifies (and every projection) are wrong: report it and make the run exit
    non-zero (STALE). DUE (next year missing within the lead window) only warns.
    Returns False only for STALE."""
    from lib.mcx_config import calendar_status
    st = (status_fn or calendar_status)()
    if st["status"] == "STALE":
        print(f"\n[!!] CALENDAR STALE: {st['message']}")
        return False
    if st["status"] == "DUE":
        print(f"\n[..] CALENDAR DUE: {st['message']}")
    return True


# ── Main Verification ────────────────────────────────────────────────────────

def dates_to_verify(t, days):
    """The last `days` trading days before t, newest first, plus any special
    session (weekend Muhurat) among them, so it gets a row too. Scans up to 30
    calendar days back."""
    out = []
    for i in range(1, days + 30):
        d = (t - timedelta(days=i)).date()
        if not has_session(d):
            continue
        out.append(d.strftime("%Y-%m-%d"))
        days -= is_trading_day(d)           # a special session doesn't use up the N days
        if days <= 0:
            break
    return out


def reconcile_row(date_iso, rev, result):
    """Compare a stored row with MCX's historical report (see
    reconcile_decision) and replace it when it is out by more than the
    tolerance. Adds to result's issues / actions, sets result["reconcile"] to
    the action ("unsettled", "ok", "replace", "review") or None when there was
    no report, and returns it."""
    # Reconcile with MCX's historical report (see reconcile_decision).
    # The report lags ~1 trading day on the OPTIONS leg: for T-1 it often
    # returns futures only, which is incomplete, not a divergence. Such
    # days are skipped and checked again on later mornings until settled
    # (DEFAULT_DAYS, then recheck_candidates up to RECHECK_DAYS back).
    result["reconcile"] = None
    hist = fetch_mcx_historical(date_iso)
    if hist:
        action, delta_pct, why = reconcile_decision(rev, hist)
        result["reconcile"] = action
        if action == "unsettled":
            result["actions"].append(
                f"Historical not yet settled (got {hist['total_rev_cr']:.2f} Cr, "
                f"opt={hist.get('opt_rev_cr') or 0:.2f}; {why}) — cross-check skipped"
            )
        elif action == "replace":
            err = replace_with_historical(date_iso, hist)
            if err:
                result["issues"].append(
                    f"Stored {rev['source']} {rev['total_rev_cr']:.4f} differs from historical "
                    f"{hist['total_rev_cr']:.4f} ({delta_pct:+.2f}%) but replace failed: {err}")
            else:
                result["revenue"] = hist["total_rev_cr"]
                result["source"] = "mcx_historical"
                result["actions"].append(
                    f"Replaced {rev['source']} {rev['total_rev_cr']:.4f} with historical "
                    f"{hist['total_rev_cr']:.4f} Cr ({delta_pct:+.2f}%)")
        elif action == "review":
            result["issues"].append(
                f"Historical API divergence vs stored ({rev['source']}): "
                f"{hist['total_rev_cr']:.4f} vs {rev['total_rev_cr']:.4f} ({delta_pct:+.1f}%) — review"
            )
    elif _hist_unavailable:
        result["issues"].append(f"MCX historical client unavailable ({_hist_unavailable}) "
                                f"— cross-check skipped; run under the homebrew python")
    else:
        # Even T-1 has at least its futures leg by 07:00, so no report at all
        # means the fetch failed. Say so: a silent skip hides a short row.
        result["issues"].append("MCX historical report unavailable — cross-check skipped")
    return result["reconcile"]


def verify_date(date_iso):
    """Verify a single trading date. Returns dict with status."""
    result = {"date": date_iso, "issues": [], "actions": []}
    # A special session (Muhurat) is ~1 hour with no relay: low revenue and no
    # snapshots are expected there, not faults.
    special = date_iso in MCX_SPECIAL_SESSIONS

    # 1. Check daily revenue record. A failed read is not a missing row: say
    # so and leave the row alone rather than backfill over a day that exists.
    read_error = None
    try:
        rev = get_daily_revenue(date_iso)
    except Exception as e:
        rev, read_error = None, f"{type(e).__name__}: {str(e)[:150]}"
    if read_error:
        result["issues"].append(
            f"mcx_daily_revenue read failed ({read_error}) — row not checked, no backfill attempted")
    elif rev:
        result["revenue"] = rev["total_rev_cr"]
        result["source"] = rev["source"]

        # Math check
        fut_r = rev.get("fut_rev_cr", 0)
        opt_r = rev.get("opt_rev_cr", 0)
        if abs((fut_r + opt_r) - rev["total_rev_cr"]) > 0.01:
            result["issues"].append(f"Math mismatch: {fut_r}+{opt_r} != {rev['total_rev_cr']}")

        # Range check
        if rev["total_rev_cr"] < 2.0 and not special:
            result["issues"].append(f"Revenue unusually low: {rev['total_rev_cr']:.4f}")
        elif rev["total_rev_cr"] > 30.0:
            result["issues"].append(f"Revenue unusually high: {rev['total_rev_cr']:.4f}")

        reconcile_row(date_iso, rev, result)
    else:
        result["issues"].append("MISSING from mcx_daily_revenue")
        # Try to backfill
        rec, why = backfill_from_historical(date_iso)
        if rec:
            result["revenue"] = rec["total_rev_cr"]
            result["source"] = "mcx_historical"
            result["actions"].append(f"Backfilled: {rec['total_rev_cr']:.4f} Cr")
        else:
            result["issues"].append(f"Backfill not written: {why}")

    # 2. Check relay snapshots
    snap = get_snapshot_summary(date_iso)
    if snap:
        result["snapshots"] = snap["count"]
        result["relay_last_elapsed"] = snap["last_elapsed"]
        result["relay_closed"] = snap["session_closed"]

        if snap["count"] < 10:
            result["issues"].append(f"Low snapshot count: {snap['count']}")
        if snap["last_elapsed"] < 800 and not snap["session_closed"]:
            result["issues"].append(
                f"Relay died early: {snap['last_elapsed']}/{session_total(date_iso)} min")
    elif not special:
        result["snapshots"] = 0
        result["issues"].append("No relay snapshots")

    # 3. Ensure the per-commodity breakdown exists (and say so if it doesn't)
    check_commodity_breakdown(date_iso, result)

    result["status"] = "OK" if not result["issues"] else "ISSUES"
    return result


def quarter_coverage_report(read=None, actuals=None):
    """Lines for the quarter coverage step; never raises (a failed read is one line)."""
    from lib.quarter_check import quarter_coverage, COVERAGE_BAND
    try:
        if actuals is None:
            from api.quarterly import QUARTERLY_ACTUALS as actuals
        rows = (read or (lambda: supabase_read_all(
            "mcx_daily_revenue", "?select=trading_date,fut_rev_cr,opt_rev_cr&order=trading_date.asc",
            max_rows=20000)))()
    except Exception as e:                      # noqa: BLE001 - report only
        return [f"quarter coverage SKIPPED: {type(e).__name__}"]
    lo, hi = COVERAGE_BAND
    out = []
    for q in quarter_coverage(rows or [], actuals):
        pct = "no rows" if q["ratio"] is None else f"{q['ratio'] * 100:.1f}%"
        tag = "OK" if q["ok"] else f"!! outside {lo:.0%}-{hi:.0%}"
        out.append(f"{q['quarter']}: {q['fo_cr']:.1f} of {q['reported_cr']:.0f} Cr = {pct} "
                   f"({q['days']} days)  {tag}")
    return out


def main():
    """Run the checks, then record the outcome in relay_heartbeat
    (RUN_STATUS_ID): 'ok', 'issues' (with the first problems) or 'failed'
    when the run itself crashed. Exit code: 0 only when every date is OK."""
    problems = []
    try:
        rc = _main_body(problems)
    except Exception as e:
        err = write_run_status("failed", f"{type(e).__name__}: {e}")
        if err:
            print(f"Run status not written: {err}")
        raise
    err = write_run_status("ok" if not problems else "issues", "; ".join(problems))
    print(f"Run status: {'ok' if not problems else 'issues'}"
          + (f" (not written: {err})" if err else " (relay_heartbeat daily_verify)"))
    return rc


RECHECK_UNSETTLED_ISSUE_DAYS = 7   # an older report still partial after this is an issue


def _main_body(problems):
    """main() without the status write. Appends one short line per problem
    (a date with issues, a failed soft step, a quarter outside the band)."""
    days = DEFAULT_DAYS
    for i, arg in enumerate(sys.argv):
        if arg == "--days" and i + 1 < len(sys.argv):
            try:
                days = int(sys.argv[i + 1])
            except ValueError:
                pass

    t = now_ist()
    print(f"MCX Daily Verification — {t.strftime('%Y-%m-%d %H:%M IST')}")
    print(f"Checking last {days} trading day(s)")
    print("=" * 70)

    all_ok = calendar_check()
    if not all_ok:
        problems.append("calendar STALE")
    settled = load_settled()
    verified = dates_to_verify(t, days)
    for date_iso in verified:
        result = verify_date(date_iso)
        if result.get("reconcile") == "ok":
            settled[date_iso] = f"ok {t.strftime('%Y-%m-%d')}"

        status_icon = "OK" if result["status"] == "OK" else "!!"
        rev_str = f"{result.get('revenue', 0):.4f} Cr" if result.get("revenue") else "NO DATA"
        snap_str = f"{result.get('snapshots', 0)} snaps"
        source = result.get("source", "?")

        print(f"\n[{status_icon}] {date_iso}  {rev_str}  ({source})  {snap_str}")

        if result["issues"]:
            for issue in result["issues"]:
                print(f"    ISSUE: {issue}")
        if result["actions"]:
            for action in result["actions"]:
                print(f"    FIXED: {action}")

        if result["status"] != "OK":
            all_ok = False
            problems.append(f"{date_iso}: {result['issues'][0][:80]}")

    # 1b. Older rows not yet settled: reconcile until a check says "ok".
    print(f"\nRe-check of older unsettled rows (last {RECHECK_DAYS} days)...")
    try:
        older = recheck_candidates(t, set(verified), settled)
    except Exception as e:
        older = []
        all_ok = False
        problems.append(f"recheck read failed: {type(e).__name__}")
        print(f"  ISSUE: mcx_daily_revenue read failed ({type(e).__name__}: {str(e)[:120]})")
    if not older:
        print("  none")
    for rev in older:
        d = rev["trading_date"]
        result = {"date": d, "issues": [], "actions": []}
        action = reconcile_row(d, rev, result)
        age = (t.date() - datetime.strptime(d, "%Y-%m-%d").date()).days
        if action == "unsettled" and age > RECHECK_UNSETTLED_ISSUE_DAYS:
            result["issues"].append(f"historical report still not settled after {age} days")
        if action == "ok":
            settled[d] = f"ok {t.strftime('%Y-%m-%d')}"
        tag = "OK" if not result["issues"] else "!!"
        print(f"  [{tag}] {d}  {rev['total_rev_cr']:.4f} Cr ({rev.get('source')})  {action or 'no report'}")
        for issue in result["issues"]:
            print(f"    ISSUE: {issue}")
        for a in result["actions"]:
            print(f"    FIXED: {a}")
        if result["issues"]:
            all_ok = False
            problems.append(f"{d}: {result['issues'][0][:80]}")
    try:
        save_settled(settled, t.strftime("%Y-%m-%d"))
    except OSError as e:
        print(f"  reconcile state not saved ({e}); the next run re-checks those dates")

    # 4. iCOMDEX index levels (BULLDEX & siblings) — trailing-week self-heal.
    # Data publishes T+1, so the 07:00 run picks up yesterday. Soft-fail:
    # the freshness scanner alerts if mcx_icomdex_daily actually goes stale.
    print("\niCOMDEX index refresh (trailing week)...")
    if _run_script("icomdex_refresh.py", [], timeout=120):
        print("  icomdex_refresh OK")
    else:
        problems.append("icomdex_refresh failed")
        print("  icomdex_refresh FAILED (non-fatal; freshness scanner will flag if stale)")

    # 5. Commodity prices (WTI/NatGas/USDINR via yfinance) — nothing else
    # schedules this, so it only stays fresh through this run. 07:00 IST is
    # past the US close (~02:30 IST), so each morning picks up the completed
    # session. Soft-fail like iCOMDEX.
    print("\nCommodity price refresh (yfinance)...")
    if _run_script("commodity_price_refresh.py", [], timeout=120):
        print("  commodity_price_refresh OK")
    else:
        problems.append("commodity_price_refresh failed")
        print("  commodity_price_refresh FAILED (non-fatal; freshness scanner will flag if stale)")

    # 5b. Margins. The Vercel cron for this could never work: it downloads a
    # Sharekhan XLS that never completes from datacenter IPs (60s timeout ->
    # HTTP 500 nightly, and zero rows ever written in its 20:xx UTC window).
    # It has been removed from vercel.json; the relay covers same-day margins
    # from Sharekhan but that file is intermittently stale, which is why gaps
    # kept needing hand-backfilling. Fill them here from the MCXCCL API, which
    # works locally. Soft-fail like the blocks above.
    print("\nMargin refresh (MCXCCL backfill, trailing 3 days)...")
    if _run_script("margin_refresh.py", ["--backfill", "3"], timeout=180):
        print("  margin_refresh OK")
    else:
        problems.append("margin_refresh failed")
        print("  margin_refresh FAILED (non-fatal; freshness scanner will flag if stale)")

    # 5c. OI participants. The Vercel cron for this could never succeed: it
    # fires at 16:00 UTC (21:30 IST) and requests the SAME day's file, which MCX
    # normally publishes the next day, so it almost never finds data; and its
    # retry budget (3 attempts x 30s timeout + 2 x 3s sleep ~ 96s) exceeds the
    # 60s maxDuration, which is the "Task timed out after 60 seconds" Vercel
    # logged. Removed from vercel.json. The relay already fills this table
    # locally; refresh the trailing 5 calendar days here too (covers a weekend +
    # T+1). Existing dates are skipped and writes are merge-duplicates upserts,
    # so re-runs are idempotent. Soft-fail like the blocks above.
    print("\nOI participants refresh (backfill, trailing 5 days)...")
    if _run_script("backfill_oi_participants.py", ["--recent", "5"], timeout=180):
        print("  backfill_oi_participants OK")
    else:
        problems.append("backfill_oi_participants failed")
        print("  backfill_oi_participants FAILED (non-fatal; freshness scanner will flag if stale)")

    # 5d. Commodity futures open interest. MCX's historical report has no OI;
    # bhav_refresh now takes it from MCX's Bhavcopy when it writes a breakdown
    # (fill_futures_oi), and this re-reads the trailing 30 days of Bhavcopy so a
    # late-published day is filled before the signal recompute in step 6
    # (16 Nov 2026 sat at OI = 0/42 rows). MCX source, no login: the Dhan
    # source it replaced needed a token that another machine's mint revokes.
    # Soft-fail like the blocks above.
    print("\nCommodity OI refresh (MCX Bhavcopy, trailing 30 days)...")
    ok, tail = run_commodity_oi_backfill()
    if ok:
        print("  backfill_commodity_oi OK")
    else:
        problems.append("backfill_commodity_oi failed")
        print(f"  backfill_commodity_oi FAILED (non-fatal; commodity_signals will skip the "
              f"missing OI): {tail[-200:]}")

    # 5e. Per-contract futures EOD files for a separate local project
    # (lib/contract_eod.py): one CSV per session from MCX's Bhavcopy, every
    # FUTCOM contract with the official close. Writes whichever of the last 10
    # sessions has no file yet, so a report published late or a missed morning
    # heals on a later run. Files only, no Supabase. Soft-fail like the blocks above.
    print("\nContract EOD files (MCX Bhavcopy, missing days among the last 10 sessions)...")
    if _run_script("backfill_contract_eod.py", ["--recent", "10"], timeout=300):
        print("  backfill_contract_eod OK")
    else:
        problems.append("backfill_contract_eod failed")
        print("  backfill_contract_eod FAILED (non-fatal; the next run retries the missing days)")

    # 6. Derived signal tables (models / momentum / commodity_signals).
    # The Vercel crons that own these fire at 14:00-14:20 UTC (19:30-19:50 IST),
    # before the session closes (23:30 / 23:55 IST) and its EOD revenue lands —
    # so those runs can only ever see the PREVIOUS session and the tables sit
    # one day behind until this run. By 07:00 IST every input is present
    # (revenue 23:30 IST, commodity_daily backfilled above), so recomputing
    # here closes that window. Order matters: models/momentum depend on
    # valuation, commodity_signals on the bhav backfill and the OI backfill
    # above.
    # Idempotent upserts, soft-fail like the blocks above.
    # valuation first: models reads mcx_valuation.fair_value_base, and this run
    # is what writes the newest session's valuation row. Until 16 Nov 2026 an
    # old Vercel deployment (20:01 / 20:27 / 20:46 UTC weekdays, legacy anon
    # key) also overwrote recent valuation, model and commodity signal rows
    # with the pre-29-Sep constants (252 days, Rs 527 Cr non-F&O); its writes
    # are refused since 17 Nov (anon is read-only), but recomputing the last
    # 30 days here keeps them on the current constants either way.
    # models runs in full ("backfill"): its rows hold each day's fair value and
    # 60-day z-scores, so a recent-only run leaves every older row on whatever
    # fair values it last saw. After the Nov 2026 valuation backfill, 1,127 rows
    # kept the old basis and the Model ensemble page's 60-day gap average
    # disagreed with its own z-score. A full run is ~1,200 idempotent upserts.
    # 5f. Reported-quarter coverage (lib/quarter_check.py): each reported quarter's stored F&O
    # revenue should be 80-97% of MCX's reported revenue from operations. Outside that, rows are
    # missing, doubled or mis-scaled (Q2 FY25 read 125% until the 4 Dec 2026 fix). Report only.
    print("\nReported-quarter coverage (stored F&O revenue / reported revenue, band 80-97%)...")
    for line in quarter_coverage_report():
        print(f"  {line}")
        if "!! outside" in line or "SKIPPED" in line:
            problems.append(f"quarter coverage {line.split(':')[0]}")

    print("\nDerived signal refresh (valuation / models / momentum / commodity_signals)...")
    for _job in ("valuation", "models", "momentum", "commodity_signals"):
        if _run_script("run_cron.py", [_job, "backfill" if _job == "models" else "recent"], timeout=180):
            print(f"  {_job} OK")
        else:
            problems.append(f"{_job} failed")
            print(f"  {_job} FAILED (non-fatal; freshness scanner will flag if stale)")

    print("\n" + "=" * 70)
    if all_ok:
        print("All checks passed.")
    else:
        print("Issues found — see above.")

    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
