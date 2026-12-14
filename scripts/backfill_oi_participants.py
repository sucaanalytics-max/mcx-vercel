#!/usr/bin/env python3
"""
Backfill MCX's "Disclosure of Open Interest and Turnover for various categories
of market participants" from its daily XLSX files into two tables:

  mcx_oi_participants          participant counts by category (PART A)
  mcx_oi_participants_detail   open interest (PART A) and turnover (PART B) by
                               category (lib.cron_oi_participants.parse_participant_detail)

A day is done when both tables hold it (--counts-only: the counts alone).

Trading days come from lib.calendar (sessions with any trading, weekdays only).
Until Dec 2026 this script kept its own 2024-25 holiday list, which wrongly
included 15 days MCX traded (evening-only sessions such as Holi and Diwali, and
NSE-only holidays), so those days could never be backfilled.

Usage (relay Mac: MCX refuses cloud IPs):
  python3 scripts/backfill_oi_participants.py --from 2024-09-02 --to 2026-04-10
  python3 scripts/backfill_oi_participants.py --from 2024-09-02   # defaults --to today
  python3 scripts/backfill_oi_participants.py --recent 30         # last 30 calendar days
  python3 scripts/backfill_oi_participants.py --retry-failed      # retry previously failed
  python3 scripts/backfill_oi_participants.py --dates 2025-03-14,2026-06-23
  python3 scripts/backfill_oi_participants.py --check-reference ref.csv
      # writes nothing: parses each date in ref.csv and compares the detail with
      # it (columns report_date, commodity, instrument and any of vcp_oi_long_kg,
      # vcp_oi_short_kg, total_oi_kg, vcp_turnover_crore, total_turnover_crore,
      # i.e. the 12 Dec 2026 handover's sources/recovery/reference_bullion.csv)

A date MCX has not published (no document) is recorded as not_published, apart
from failures, and does not fail the run.

Requires: curl_cffi, pandas, openpyxl
"""
import sys, os, csv, json, time, argparse
from datetime import date, datetime, timedelta
from curl_cffi import requests as cfreq  # noqa: F401  (fail fast without curl_cffi; sessions: lib.curl_session)

# Add parent to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lib.cron_oi_participants import (  # noqa: E402
    _parse_participants, sb_upsert, parse_participant_detail, upsert_participant_detail, DETAIL_TABLE,
)
from lib.calendar import session_weight  # noqa: E402
from lib.mcx_config import now_ist  # noqa: E402
from lib.supabase import supabase_read_all  # noqa: E402
from lib.curl_session import new_session  # noqa: E402

# Sitefinity document API — discovered from archive page JS
SITEFINITY_API = (
    "https://www.mcxindia.com/api/default/documents"
    "?$filter=FolderId eq f409d346-57fb-64e3-bdfd-ff00007acb35"
    " and PublicationDate gt {from_date}T18:30:01Z"
    " and PublicationDate lt {to_date}T18:30:01Z"
    "&$orderby=Ordinal asc"
)

RATE_LIMIT = 3  # seconds between downloads
# v2 (Dec 2026): the old file's "completed" dates hold counts only, so reusing it
# would skip them forever now that a day also needs its detail rows.
PROGRESS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".oi_backfill_progress.v2.json")

# reference CSV column -> (measure, detail column)
REFERENCE_FIELDS = {
    "vcp_oi_long_kg": ("oi", "vcp_long"), "vcp_oi_long": ("oi", "vcp_long"),
    "vcp_oi_short_kg": ("oi", "vcp_short"), "vcp_oi_short": ("oi", "vcp_short"),
    "total_oi_kg": ("oi", "total"), "total_oi": ("oi", "total"),
    "vcp_turnover_crore": ("turnover", "vcp"), "total_turnover_crore": ("turnover", "total"),
}


def is_trading_day(d):
    """A weekday on which MCX trades at all (part-day sessions included).
    Weekend special sessions are left out: MCX has not published this report
    for them (8 Nov 2026)."""
    return d.weekday() < 5 and session_weight(d) > 0


def _dates_in(table):
    rows = supabase_read_all(table, "?select=report_date&order=report_date.desc",
                             max_rows=None, timeout=15)
    return {r["report_date"] for r in rows}


def get_existing_dates(counts_only=False):
    """Dates already complete: in the counts table and, unless counts_only, in
    the detail table too."""
    try:
        done = _dates_in("mcx_oi_participants")
        if not counts_only:
            done &= _dates_in(DETAIL_TABLE)
        return done
    except Exception as e:
        print(f"  Warning: could not fetch existing dates: {e}")
        return set()


def discover_url(session, target_date):
    """Find the XLSX download URL for a date.

    Primary: MCX serves these as static, date-parameterized files at a flat
    path (2026-07 change; day is zero-padded). Reuse the same _build_url the
    live cron uses so both paths stay in sync. Fallback: the legacy Sitefinity
    document API (kept in case MCX reverts)."""
    from lib.cron_oi_participants import _build_url
    direct = _build_url(target_date)
    try:
        r = session.get(direct, timeout=20)
        if r.status_code == 200 and r.content[:4] == b"PK\x03\x04":
            return direct
    except Exception:
        pass

    # Fallback: legacy Sitefinity document API
    from_date = (target_date - timedelta(days=1)).strftime("%Y-%m-%d")
    to_date = target_date.strftime("%Y-%m-%d")
    api_url = SITEFINITY_API.format(from_date=from_date, to_date=to_date)
    try:
        resp = session.get(api_url, timeout=15)
        if resp.status_code != 200:
            return None
        items = resp.json().get("value", [])
        return items[0].get("Url") if items else None
    except Exception:
        return None


def load_progress():
    try:
        with open(PROGRESS_FILE, "r") as f:
            p = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        p = {}
    for k in ("completed", "failed", "skipped", "not_published"):
        p.setdefault(k, [])
    return p


def save_progress(progress):
    with open(PROGRESS_FILE, "w") as f:
        json.dump(progress, f, indent=2)


def _session():
    print("  Warming up session...")
    try:
        return new_session("https://www.mcxindia.com/", timeout=30)
    except Exception as e:
        print(f"  Warning: session warmup failed: {e}")
        return new_session(None)


def fetch_xlsx(session, d):
    """The day's workbook bytes, or (None, reason)."""
    url = discover_url(session, d)
    if not url:
        return None, "not_published"
    resp = session.get(url, timeout=30)
    if resp.status_code != 200 or resp.content[:2] != b"PK":
        return None, f"download failed (status={resp.status_code}, is_xlsx={resp.content[:2] == b'PK'})"
    return resp.content, None


def store_day(xlsx, counts_only=False):
    """Upsert counts and detail from one workbook. Returns (report_date, problems)."""
    problems = []
    report_date, rows = _parse_participants(xlsx)
    if not rows:
        return report_date, ["no count rows parsed"]
    stats = {}
    errors = sb_upsert("mcx_oi_participants", rows, stats=stats)
    if errors:
        problems.append(f"counts upsert: {errors[0]}")
    msg = f"counts {len(rows)} ({stats.get('skipped', 0)} already stored)"
    if not counts_only:
        try:
            ddate, drows, warnings = parse_participant_detail(xlsx)
            if ddate != report_date:
                raise ValueError(f"detail date {ddate} != counts date {report_date}")
            for w in warnings[:3]:
                print(f"\n      warning: {w}", end="")
            derr = upsert_participant_detail(drows)
            if derr:
                problems.append(f"detail upsert: {derr[0]}")
            msg += f", detail {len(drows)}"
        except Exception as e:
            problems.append(f"detail parse: {e}")
    print(msg, end=" ")
    return report_date, problems


def backfill(days, counts_only=False, force=False):
    """Download and upsert the given trading days. Returns the number of hard
    failures (write, network or parse errors; not unpublished days)."""
    print("MCX OI Participants Backfill" + (" (counts only)" if counts_only else " (counts + detail)"))
    if days:
        print(f"  Dates: {days[0]} to {days[-1]} ({len(days)} trading days)")
    existing = set() if force else get_existing_dates(counts_only)
    print(f"  Already complete in Supabase: {len(existing)} dates")

    progress = load_progress()
    completed_set = set() if force else set(progress["completed"])
    session = _session()
    success = failed = hard_failed = skipped = unpublished = 0

    for d in days:
        ds = d.strftime("%Y-%m-%d")
        if ds in existing or ds in completed_set:
            skipped += 1
            continue
        print(f"  [{ds}] ", end="", flush=True)
        try:
            xlsx, why = fetch_xlsx(session, d)
            if xlsx is None:
                print(why)
                if why == "not_published":
                    progress["not_published"].append(ds)
                    unpublished += 1
                else:
                    progress["failed"].append(ds)
                    failed += 1
            else:
                report_date, problems = store_day(xlsx, counts_only)
                if problems:
                    print(f"PROBLEM: {'; '.join(problems)}")
                    progress["failed"].append(ds)
                    failed += 1
                    hard_failed += 1
                else:
                    print(f"OK (date: {report_date})")
                    progress["completed"].append(ds)
                    completed_set.add(ds)
                    success += 1
        except Exception as e:
            print(f"Error: {e}")
            progress["failed"].append(ds)
            failed += 1
            hard_failed += 1
        save_progress(progress)
        time.sleep(RATE_LIMIT)

    print("\nBackfill complete:")
    print(f"  Trading days: {len(days)}")
    print(f"  Successful: {success}")
    print(f"  Skipped (already complete): {skipped}")
    print(f"  Not published by MCX: {unpublished}")
    print(f"  Failed: {failed}")
    if failed:
        print(f"  Failed dates saved to: {PROGRESS_FILE}; re-run with --retry-failed")
    # Only write/network/parse errors are failures. "No document" / not-yet-published
    # is MCX's T+1 publication lag and must not turn every morning run red.
    return hard_failed


def check_reference(path, only=None):
    """Parse each reference date and compare the detail with the reference
    values. Writes nothing. Returns the number of mismatches + errors."""
    with open(path, newline="", encoding="utf-8") as f:
        ref = list(csv.DictReader(f))
    fields = [c for c in REFERENCE_FIELDS if ref and c in ref[0]]
    if not fields:
        raise SystemExit(f"{path}: none of {sorted(REFERENCE_FIELDS)} in its columns")
    by_date = {}
    for r in ref:
        by_date.setdefault(r["report_date"], []).append(r)
    dates = sorted(d for d in by_date if not only or d in only)
    session = _session()
    checks = bad = 0
    norm = lambda s: str(s).upper().replace(" ", "")  # noqa: E731  (CRUDE OIL vs CRUDEOIL)
    for ds in dates:
        print(f"  [{ds}] ", end="", flush=True)
        xlsx, why = fetch_xlsx(session, date.fromisoformat(ds))
        if xlsx is None:
            print(why)
            bad += 1
            continue
        try:
            _, drows, warnings = parse_participant_detail(xlsx)
        except Exception as e:
            print(f"parse error: {e}")
            bad += 1
            continue
        got = {(norm(r["commodity"]), r["instrument"], r["measure"]): r for r in drows}
        miss = []
        for r in by_date[ds]:
            for c in fields:
                if r.get(c) in (None, ""):
                    continue
                measure, col = REFERENCE_FIELDS[c]
                row = got.get((norm(r["commodity"]), r["instrument"], measure))
                v = None if row is None else row[col]
                checks += 1
                if v is None or abs(v - float(r[c])) > 1e-6:
                    miss.append(f"{r['commodity']} {r['instrument']} {c}: parsed {v}, reference {r[c]}")
        bad += len(miss)
        print("OK" if not miss else "MISMATCH\n      " + "\n      ".join(miss[:8]))
        for w in warnings[:3]:
            print(f"      warning: {w}")
        time.sleep(RATE_LIMIT)
    print(f"\n{checks} values compared over {len(dates)} dates, {bad} mismatches or errors")
    return bad


def trading_days(start, end):
    out, d = [], start
    while d <= end:
        if is_trading_day(d):
            out.append(d)
        d += timedelta(days=1)
    return out


def main():
    parser = argparse.ArgumentParser(description="Backfill MCX OI Participant data")
    parser.add_argument("--from", dest="from_date", help="Start date (YYYY-MM-DD)", default="2024-09-02")
    parser.add_argument("--to", dest="to_date", help="End date (YYYY-MM-DD)", default=None)
    parser.add_argument("--recent", type=int, help="Backfill last N calendar days", default=None)
    parser.add_argument("--retry-failed", action="store_true", help="Retry previously failed dates")
    parser.add_argument("--dates", help="Comma-separated dates to (re)fetch, ignoring the progress file")
    parser.add_argument("--counts-only", action="store_true",
                        help="Only the participant counts (skip OI / turnover by category)")
    parser.add_argument("--check-reference", metavar="CSV",
                        help="Compare parsed detail with a reference CSV; writes nothing")
    args = parser.parse_args()

    if args.check_reference:
        only = set(args.dates.split(",")) if args.dates else None
        return 1 if check_reference(args.check_reference, only) else 0

    if args.dates:
        days = sorted({date.fromisoformat(s.strip()) for s in args.dates.split(",") if s.strip()})
        off = [d for d in days if not is_trading_day(d)]
        if off:
            print(f"  Note: not a weekday MCX session per lib.calendar: {', '.join(map(str, off))}")
        return 1 if backfill(days, args.counts_only, force=True) else 0

    if args.retry_failed:
        progress = load_progress()
        if not progress["failed"]:
            print("No failed dates to retry.")
            return
        days = sorted({date.fromisoformat(s) for s in progress["failed"]})
        print(f"Retrying {len(days)} failed dates...")
        progress["failed"] = []
        save_progress(progress)
        return 1 if backfill(days, args.counts_only) else 0

    if args.recent:
        end = now_ist().date()
        start = end - timedelta(days=args.recent)
    else:
        start = datetime.strptime(args.from_date, "%Y-%m-%d").date()
        end = datetime.strptime(args.to_date, "%Y-%m-%d").date() if args.to_date else now_ist().date()

    return 1 if backfill(trading_days(start, end), args.counts_only) else 0


if __name__ == "__main__":
    sys.exit(main() or 0)
