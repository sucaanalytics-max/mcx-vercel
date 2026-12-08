"""
lib/cron_margins — Daily MCX margin snapshot collection

Downloads Sharekhan's MCX SPAN margin file (XLS), parses it,
and upserts to mcx_margin_daily in Supabase.

Schedule: 19:55 IST weekdays (after market close).
Source: https://www.sharekhan.com/MediaGalary/Commodity/McxSpan.xls
"""
from http.server import BaseHTTPRequestHandler
import json, urllib.request, urllib.error, os, time
from io import BytesIO
from datetime import timedelta
from urllib.parse import urlparse, parse_qs

from lib.mcx_config import (
    now_ist, is_trading_day, make_cors_headers,
)

CRON_SECRET = os.environ.get("CRON_SECRET", "")
SHAREKHAN_URL = "https://www.sharekhan.com/MediaGalary/Commodity/McxSpan.xls"
MAX_RETRIES = 2
RETRY_DELAY = 3  # seconds

# Column mapping from XLS → database
# XLS columns (0-indexed):
#  0=Date, 1=FileID, 2=Instrument, 3=Symbol, 4=Expiry,
#  5=InitialMargin%, 6=TenderMargin%, 7=TotalMargin%,
#  8=AdditionalLong%, 9=AdditionalShort%,
# 10=SpecialLong%, 11=SpecialShort%,
# 12=ELMLong%, 13=ELMShort%, 14=DeliveryMargin%


def _download_xls(log=None):
    """Download the Sharekhan MCX SPAN XLS file with retry."""
    last_err = None
    for attempt in range(1, MAX_RETRIES + 2):  # 1 initial + MAX_RETRIES
        try:
            req = urllib.request.Request(SHAREKHAN_URL, headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            })
            with urllib.request.urlopen(req, timeout=20) as resp:
                return resp.read()
        except Exception as e:
            last_err = e
            if attempt <= MAX_RETRIES:
                if log is not None:
                    log.append(f"Download attempt {attempt} failed: {e}, retrying in {RETRY_DELAY}s...")
                time.sleep(RETRY_DELAY)
    raise last_err


def _to_iso(val):
    """Normalize an XLS date cell (datetime OR string) to ISO YYYY-MM-DD.
    Sharekhan's date/expiry cells sometimes arrive as DD-MM-YYYY strings, which
    Postgres rejects with a 400 ('date/time field value out of range'). Returns
    None for blank/NaN."""
    if val is None:
        return None
    if hasattr(val, "strftime"):
        return val.strftime("%Y-%m-%d")
    s = str(val).strip()
    if not s or s.lower() == "nan":
        return None
    from datetime import datetime as _dt
    for fmt in ("%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d", "%Y/%m/%d", "%d-%b-%Y", "%d-%b-%y"):
        try:
            return _dt.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return s[:10]  # last resort: already ISO-like


def _fix_snapshot_date(iso):
    """Guard against day/month-swapped snapshot dates.

    xlrd/pandas parses an ambiguous cell like '06-07-2026' (Sharekhan means
    DD-MM = 6 July) MONTH-FIRST into datetime(2026,6,7), which _to_iso then
    faithfully renders as 2026-06-07 — a Sunday. A SPAN snapshot can never be
    a weekend or a future date, so if the parsed date is implausible and the
    day/month swap yields a valid past weekday, use the swap. (Root cause of
    the phantom 2026-06-07 rows written on 2026-07-06.)"""
    if not iso:
        return iso
    from datetime import datetime as _dt
    try:
        d = _dt.strptime(iso, "%Y-%m-%d").date()
    except ValueError:
        return iso
    today = now_ist().date()
    if d.weekday() < 5 and d <= today:
        return iso  # plausible as-is
    if d.day <= 12 and d.month != d.day:
        try:
            swapped = d.replace(month=d.day, day=d.month)
        except ValueError:
            return iso
        if swapped.weekday() < 5 and swapped <= today:
            return swapped.strftime("%Y-%m-%d")
    return iso


def _parse_xls(data):
    """Parse XLS bytes into list of margin row dicts."""
    import pandas as pd

    df = pd.read_excel(BytesIO(data), engine="xlrd")

    # Normalize column names
    cols = df.columns.tolist()
    if len(cols) < 15:
        raise ValueError(f"Expected 15+ columns, got {len(cols)}: {cols}")

    rows = []
    for _, r in df.iterrows():
        # Extract date from first column (normalize DD-MM-YYYY → ISO,
        # then day/month-swap guard for ambiguous cells).
        snapshot_date = _fix_snapshot_date(_to_iso(r.iloc[0]))

        symbol = str(r.iloc[3]).strip()
        instrument = str(r.iloc[2]).strip()
        expiry = _to_iso(r.iloc[4])

        def _num(val):
            try:
                v = float(val)
                return round(v, 2) if v == v else None  # NaN check
            except (ValueError, TypeError):
                return None

        rows.append({
            "snapshot_date": snapshot_date,
            "symbol": symbol,
            "instrument": instrument,
            "expiry": expiry,
            "initial_margin_pct": _num(r.iloc[5]),
            "tender_margin_pct": _num(r.iloc[6]),
            "total_margin_pct": _num(r.iloc[7]),
            "additional_long_pct": _num(r.iloc[8]),
            "additional_short_pct": _num(r.iloc[9]),
            "special_long_pct": _num(r.iloc[10]),
            "special_short_pct": _num(r.iloc[11]),
            "elm_long_pct": _num(r.iloc[12]),
            "elm_short_pct": _num(r.iloc[13]),
            "delivery_margin_pct": _num(r.iloc[14]),
            "source": "sharekhan_span",
        })

    return rows


# The table's unique key (a unique index; expiry is nullable, and NULLs never
# collide, so a row without an expiry would be stored again on every run).
MARGIN_KEY = "snapshot_date,symbol,instrument,expiry"
# A date with fewer rows than this is treated as partly written and scraped
# again (2026: 142-177 rows a date from either source).
MIN_MARGIN_ROWS = 100


def sb_upsert(table, rows, stats=None):
    """Insert margin rows, keeping rows already stored; returns a list of
    error strings.

    Upserts on the unique key with ignore-duplicates, row by row: rows already
    stored keep their values (first write wins, as before) and new rows in the
    same batch are still written. Counted in stats['written'] / ['skipped'].
    Rows with no expiry are dropped (stats['no_expiry']): the key cannot match
    them, so they would be duplicated. Any 409 or other HTTP error is an error."""
    from lib.supabase import upsert_batches
    if stats is None:
        stats = {}
    keep = [r for r in rows if r.get("expiry")]
    if len(keep) < len(rows):
        stats["no_expiry"] = stats.get("no_expiry", 0) + len(rows) - len(keep)
    if not keep:
        return []
    return upsert_batches(table, keep, on_conflict=MARGIN_KEY, stats=stats,
                          resolution="ignore-duplicates")


def sharekhan_published_date(timeout=10):
    """IST date Sharekhan published McxSpan.xls, from the HTTP Last-Modified
    header; None when it cannot be read. The XLS "Date" column is an
    effective-from date, not the publication date, so this is the snapshot
    date; when it is unknown the file is not stored (dating it today would
    mark the date as done for the MCXCCL backfill)."""
    from email.utils import parsedate_to_datetime
    from datetime import timezone
    try:
        req = urllib.request.Request(SHAREKHAN_URL, method="HEAD",
                                     headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            lm = r.headers.get("Last-Modified")
        if not lm:
            return None
        ist = timezone(timedelta(hours=5, minutes=30))
        return parsedate_to_datetime(lm).astimezone(ist).strftime("%Y-%m-%d")
    except Exception:
        return None


def get_margin_date_counts(since=None):
    """{snapshot_date: row count} in mcx_margin_daily on or after `since`
    (YYYY-MM-DD; default: 60 days back). None on a read error."""
    from lib.mcx_config import supabase_read_all
    if since is None:
        since = (now_ist().date() - timedelta(days=60)).strftime("%Y-%m-%d")
    try:
        rows = supabase_read_all(
            "mcx_margin_daily",
            f"?select=snapshot_date&snapshot_date=gte.{since}&order=snapshot_date.desc,id.desc",
            max_rows=200000)
    except Exception:
        return None
    counts = {}
    for r in rows:
        counts[r["snapshot_date"]] = counts.get(r["snapshot_date"], 0) + 1
    return counts


def get_existing_margin_dates(since=None, complete_only=False):
    """Distinct snapshot_dates in mcx_margin_daily on or after `since` (YYYY-MM-DD;
    default: 60 days back). complete_only: only dates with at least
    MIN_MARGIN_ROWS rows, so a partly written date counts as missing.

    Pages through the rows: a single limit=500 read covered only ~3 dates at
    ~176 rows a day, so --gaps / --backfill N>3 reported false gaps and
    re-scraped. Returns None on a read error (callers treat that as "unknown",
    not as "every date is missing")."""
    counts = get_margin_date_counts(since)
    if counts is None:
        return None
    return {d for d, n in counts.items() if not complete_only or n >= MIN_MARGIN_ROWS}


def detect_gaps(lookback_days=7):
    """Trading days in the last N days with no margin data, or fewer than
    MIN_MARGIN_ROWS rows."""
    today = now_ist().date()
    existing = get_existing_margin_dates(
        since=(today - timedelta(days=lookback_days)).strftime("%Y-%m-%d"),
        complete_only=True) or set()
    missing = []
    for i in range(1, lookback_days + 1):  # skip today (may not be captured yet)
        d = today - timedelta(days=i)
        ds = d.strftime("%Y-%m-%d")
        if is_trading_day(d) and ds not in existing:
            missing.append(ds)
    return sorted(missing)


def refresh_margins():
    """Download, parse, and upsert margin data. Returns summary dict."""
    log = []

    # Download XLS
    log.append("Downloading Sharekhan MCX SPAN file...")
    try:
        data = _download_xls(log=log)
        log.append(f"Downloaded {len(data)} bytes")
    except Exception as e:
        return {"success": False, "error": f"Download failed: {e}", "log": log}

    # Parse
    try:
        rows = _parse_xls(data)
        log.append(f"Parsed {len(rows)} margin rows")
    except Exception as e:
        return {"success": False, "error": f"Parse failed: {e}", "log": log}

    if not rows:
        return {"success": False, "error": "No rows parsed", "log": log}

    # Date the rows by publication (Last-Modified), as the relay does; when
    # that cannot be read, store nothing rather than guess.
    snapshot_date = sharekhan_published_date()
    if snapshot_date is None:
        return {"success": False, "log": log,
                "error": "Sharekhan Last-Modified unavailable; publication date unknown, nothing stored"}
    for r in rows:
        r["snapshot_date"] = snapshot_date
    log.append(f"Snapshot date: {snapshot_date} (published)")

    # Stale-data check: warn if the file was not published today
    today_str = now_ist().strftime("%Y-%m-%d")
    if snapshot_date != today_str:
        log.append(f"⚠ STALE: file published {snapshot_date} ≠ today {today_str} — Sharekhan may not have updated yet")

    # Upsert
    stats = {}
    errors = sb_upsert("mcx_margin_daily", rows, stats=stats)
    if errors:
        log.extend([f"Error: {e}" for e in errors])
    log.append(f"Written {stats.get('written', 0)}, already stored {stats.get('skipped', 0)}"
               + (f", no expiry {stats['no_expiry']}" if stats.get("no_expiry") else ""))

    # Summary
    symbols = sorted(set(r["symbol"] for r in rows))
    avg_total_margin = sum(r["total_margin_pct"] or 0 for r in rows) / len(rows)

    # Gap detection
    gaps = detect_gaps(lookback_days=7)
    if gaps:
        log.append(f"Gaps detected: {', '.join(gaps)}")
        log.append("Backfill via: python3 scripts/margin_refresh.py --backfill 7")

    is_stale = snapshot_date != today_str
    result = {
        "success": len(errors) == 0,
        "stale": is_stale,
        "snapshot_date": snapshot_date,
        "rows_upserted": stats.get("written", 0),
        "rows_already_stored": stats.get("skipped", 0),
        "symbols": symbols,
        "avg_total_margin_pct": round(avg_total_margin, 2),
        "log": log,
        "errors": errors,
    }
    if gaps:
        result["gaps"] = gaps
    return result


class handler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        pass

    def _cors(self):
        origin = self.headers.get("Origin", "")
        hdrs = make_cors_headers(origin)
        for k, v in hdrs.items():
            self.send_header(k, v)

    def send_json(self, data, status=200):
        body = json.dumps(data, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._cors()
        self.end_headers()
        self.wfile.write(body)

    def _check_auth(self):
        """Verify cron secret — Vercel sends via Authorization header or query param.
        Fail closed first: with CRON_SECRET unset, an empty "Bearer " token
        would otherwise equal it."""
        import hmac
        if not CRON_SECRET:
            return False
        # Vercel cron sends: Authorization: Bearer <CRON_SECRET>
        auth_header = self.headers.get("Authorization", "")
        if auth_header.startswith("Bearer ") and hmac.compare_digest(auth_header[7:], CRON_SECRET):
            return True
        # Manual trigger via ?secret=...
        qs = parse_qs(urlparse(self.path).query)
        return hmac.compare_digest(qs.get("secret", [""])[0], CRON_SECRET)

    def do_GET(self):
        if not self._check_auth():
            self.send_json({"success": False, "error": "Unauthorized"}, 401)
            return

        try:
            result = refresh_margins()
            result["as_of"] = now_ist().strftime("%Y-%m-%d %H:%M IST")
            self.send_json(result, 200 if result.get("success") else 500)
        except Exception as e:
            self.send_json({"success": False, "error": str(e)[:200]}, 500)
