"""
lib/cron_oi_participants — Daily MCX OI Participant Category Collection

Downloads MCX's "Disclosure of Open Interest and Turnover" XLSX,
parses Part A ("Number of participants in each category") into
mcx_oi_participants and, since Dec 2026, open interest (Part A) and turnover
(Part B) by category into mcx_oi_participants_detail (parse_participant_detail).

Schedule: none on Vercel. The old 16:00 UTC (21:30 IST) cron requested the SAME day's
file, which MCX publishes T+1, so it almost never found data, and its retries
(3 x 30s timeout + 2 x 3s sleep ~ 96s) exceeded the 60s maxDuration ('Task timed
out after 60 seconds'). The table is filled locally by scripts/mcx_relay.py
(refresh_oi_participants_local) and scripts/backfill_oi_participants.py, run from
scripts/daily_verify.py.
Source: https://www.mcxindia.com/docs/default-source/market-operations/
        trading-survelliance/reports/disclosure-of-open-interest-and-
        turnover-for-various-categories-of-market-participants/
"""
from http.server import BaseHTTPRequestHandler
import json, urllib.request, urllib.error, os, re, time
from io import BytesIO
from datetime import datetime
from urllib.parse import urlparse, parse_qs

from lib.mcx_config import (
    now_ist, make_cors_headers,
)

CRON_SECRET = os.environ.get("CRON_SECRET", "")
MAX_RETRIES = 2
RETRY_DELAY = 3

# NOTE (2026-07): MCX moved this report. Old path
#   /docs/default-source/market-operations/trading-survelliance/reports/
#     disclosure-of-open-interest-and-turnover-for-various-categories-of-market-participants/
# now 404s. New path is flat, and the day component is ZERO-PADDED
# (e.g. july-03-2026, not july-3-2026).
BASE_URL = (
    "https://www.mcxindia.com/docs/default-source/"
    "disclosure-of-open-interest-and-turnover"
)

# Column mapping from XLSX data rows (0-indexed)
#  0=Commodity, 1=Instrument, 2=TotalParticipation, 3=Unit,
#  4=FPO_Long, 5=FPO_Short, 6=VCP_Long, 7=VCP_Short,
#  8=Prop_Long, 9=Prop_Short, 10=DFI_Long, 11=DFI_Short,
# 12=Foreign_Long, 13=Foreign_Short, 14=Others_Long, 15=Others_Short


def _build_url(dt):
    """Construct download URL from date. Format: april-10-2026 (day zero-padded)."""
    month = dt.strftime("%B").lower()   # e.g. "april"
    day = dt.strftime("%d")             # e.g. "10" — ZERO-PADDED (MCX 2026-07 change)
    year = dt.year                      # e.g. 2026
    filename = f"open_interest_and_turnover_for_various_categories_{month}-{day}-{year}.xlsx"
    return f"{BASE_URL}/{filename}"


def _download_oi_xlsx(dt=None, log=None):
    """Download the OI participants XLSX from MCX with retry."""
    if dt is None:
        dt = now_ist().date()
    url = _build_url(dt)
    if log is not None:
        log.append(f"Downloading: {url}")

    last_err = None
    for attempt in range(1, MAX_RETRIES + 2):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Accept": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet,*/*",
                "Referer": "https://www.mcxindia.com/",
            })
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.read()
        except Exception as e:
            last_err = e
            if attempt <= MAX_RETRIES:
                if log is not None:
                    log.append(f"Download attempt {attempt} failed: {e}, retrying in {RETRY_DELAY}s...")
                time.sleep(RETRY_DELAY)
    raise last_err


def _parse_value(val):
    """Parse a cell value: int, '<10' -> -1 (sentinel), empty/None -> 0."""
    if val is None:
        return 0
    s = str(val).strip()
    if s in ("", "nan", "NaN"):
        return 0
    if "<10" in s:
        return -1
    try:
        return int(float(s))
    except (ValueError, TypeError):
        return 0


def _find_title_row(df):
    """Dynamically find the 'Number of participants' title row."""
    for i in range(0, len(df)):
        cell = str(df.iloc[i, 0]) if df.iloc[i, 0] is not None else ""
        if "number of participants" in cell.lower():
            return i
    return None


def _parse_participants(xlsx_bytes):
    """Parse PART A participant count table.
    Returns (report_date_str, list_of_row_dicts)."""
    import pandas as pd

    df = pd.read_excel(BytesIO(xlsx_bytes), sheet_name="PART A", header=None, engine="openpyxl")

    # Find title row dynamically
    title_idx = _find_title_row(df)
    if title_idx is None:
        raise ValueError("Could not find 'Number of participants in each category' title row")

    # Extract date from title
    title_text = str(df.iloc[title_idx, 0])
    date_match = re.search(r'as on (.+?)$', title_text, re.IGNORECASE)
    if not date_match:
        raise ValueError(f"Could not extract date from title: {title_text}")

    date_str = date_match.group(1).strip()
    report_date = datetime.strptime(date_str, "%B %d, %Y").strftime("%Y-%m-%d")

    # Data rows start 3 rows after title (title, header, sub-header, data)
    data_start = title_idx + 3
    rows = []

    for i in range(data_start, len(df)):
        commodity = df.iloc[i, 0]
        if commodity is None or str(commodity).strip() in ("", "nan"):
            break  # End of data

        instrument = str(df.iloc[i, 1]).strip()
        if instrument not in ("Futures", "Options"):
            continue  # Skip unrecognized instruments (e.g. OPTIDX) but keep parsing

        rows.append({
            "report_date": report_date,
            "commodity": str(commodity).strip(),
            "instrument": instrument,
            "total_participation": _parse_value(df.iloc[i, 2]),
            "unit": str(df.iloc[i, 3]).strip() if df.iloc[i, 3] is not None else None,
            "fpo_long": _parse_value(df.iloc[i, 4]),
            "fpo_short": _parse_value(df.iloc[i, 5]),
            "vcp_long": _parse_value(df.iloc[i, 6]),
            "vcp_short": _parse_value(df.iloc[i, 7]),
            "prop_long": _parse_value(df.iloc[i, 8]),
            "prop_short": _parse_value(df.iloc[i, 9]),
            "dfi_long": _parse_value(df.iloc[i, 10]),
            "dfi_short": _parse_value(df.iloc[i, 11]),
            "foreign_long": _parse_value(df.iloc[i, 12]),
            "foreign_short": _parse_value(df.iloc[i, 13]),
            "others_long": _parse_value(df.iloc[i, 14]),
            "others_short": _parse_value(df.iloc[i, 15]),
            "source": "mcx_xlsx",
        })

    return report_date, rows


# ── Detail: open interest (PART A) and turnover (PART B) by category ─────────
# mcx_oi_participants_detail (scripts/sql/create_oi_participants_detail.sql).
# Layout as read from 24 original workbooks (6 Nov - 9 Dec 2026) by the 12 Dec
# 2026 research handover's extract_mcx.py, whose 768 numeric checks passed:
#   PART A: each commodity/instrument appears in four tables, in this order:
#           open interest, change in OI, % share of OI, number of participants.
#           Same 16 columns as the count table above (VCP long/short at 6/7).
#   PART B: each appears in two tables: turnover, then % share of turnover.
#           Total at column 2 and VCP at column 4; the other categories are
#           found by their header text, never by position alone.
# Any departure raises ValueError, so a changed layout stops the detail parse
# loudly; callers keep the counts (PART A, above) whatever happens here.

DETAIL_TABLE = "mcx_oi_participants_detail"
DETAIL_CATEGORIES = ("fpo", "vcp", "prop", "dfi", "foreign", "others")
DETAIL_COLUMNS = (
    ["total"]
    + [f"{c}_{s}" for c in DETAIL_CATEGORIES for s in ("long", "short")]
    + list(DETAIL_CATEGORIES)
)
_PART_A_COLS = {4: "fpo_long", 5: "fpo_short", 6: "vcp_long", 7: "vcp_short",
                8: "prop_long", 9: "prop_short", 10: "dfi_long", 11: "dfi_short",
                12: "foreign_long", 13: "foreign_short", 14: "others_long", 15: "others_short"}
_PCT_TOLERANCE = 0.05   # percentage points; MCX rounds shares to 2 decimals


def _detail_cell(v):
    """(value, censored) for one data cell. Blank, '-' or None is missing (None),
    never 0; '<10' and similar suppressed values are (None, True)."""
    if v is None:
        return None, False
    if isinstance(v, (int, float)):
        return (None, False) if v != v else (float(v), False)     # NaN -> missing
    s = str(v).replace(",", "").strip()
    if s in ("", "-", "--", "nan", "NaN", "NA", "N.A."):
        return None, False
    if s.startswith("<"):
        return None, True
    try:
        return float(s), False
    except ValueError:
        raise ValueError(f"unexpected value {v!r} in a data cell")


def _category_of(header_text):
    h = str(header_text or "").lower()
    if not h.strip():
        return None
    if "fpo" in h or "farmer" in h:
        return "fpo"
    if "vcp" in h or "hedger" in h or "value chain" in h:
        return "vcp"
    if "prop" in h:
        return "prop"
    if "dfi" in h or "domestic financial" in h or "domestic institution" in h:
        return "dfi"
    if "foreign" in h:
        return "foreign"
    if "other" in h:
        return "others"
    return None


def _sheet_rows(wb, name):
    return [list(r) + [None] * max(0, 16 - len(r)) for r in wb[name].values]


def _sheet_date(rows, sheet):
    for r in rows[:6]:
        text = str(r[0] or "")
        if "as on" in text.lower():
            ds = re.split(r"as on", text, flags=re.IGNORECASE)[-1].strip()
            return datetime.strptime(ds, "%B %d, %Y").strftime("%Y-%m-%d")
    raise ValueError(f"{sheet}: no 'as on <date>' title in the first rows")


def _key_rows(rows):
    """Data rows grouped by (commodity, instrument), in sheet order."""
    out = {}
    for r in rows:
        com, ins = r[0], str(r[1] or "").strip()
        if com is None or ins not in ("Futures", "Options"):
            continue
        out.setdefault((str(com).strip(), ins), []).append(r)
    return out


def _empty_detail(report_date, commodity, instrument, measure, unit, sha):
    row = {"report_date": report_date, "commodity": commodity, "instrument": instrument,
           "measure": measure, "unit": unit, "censored": [], "source": "mcx_xlsx",
           "source_sha256": sha}
    row.update({c: None for c in DETAIL_COLUMNS})
    return row


def _parse_part_a_oi(rows, report_date, sha, warnings):
    hdr = rows[2] if len(rows) > 2 else []
    if "vcp" not in str(hdr[6] or "").lower() and "hedger" not in str(hdr[6] or "").lower():
        raise ValueError(f"PART A: column 6 of the header row is {hdr[6]!r}, expected VCP")
    out = []
    for (com, ins), group in _key_rows(rows).items():
        if len(group) != 4:
            warnings.append(f"PART A {com} {ins}: {len(group)} tables, expected 4; OI skipped")
            continue
        oi, _change, pct, cnt = group
        if str(oi[3] or "").strip() != str(cnt[3] or "").strip():
            raise ValueError(f"PART A {com} {ins}: unit {oi[3]!r} in the OI table, {cnt[3]!r} in the counts")
        row = _empty_detail(report_date, com, ins, "oi", str(oi[3] or "").strip() or None, sha)
        row["total"], cen = _detail_cell(oi[2])
        if cen:
            row["censored"].append("total")
        for idx, col in _PART_A_COLS.items():
            v, cen = _detail_cell(oi[idx])
            row[col] = v
            if cen:
                row["censored"].append(col)
            p, _ = _detail_cell(pct[idx])
            if v is not None and row["total"] and p is not None:
                if abs(100 * v / row["total"] - p) > _PCT_TOLERANCE:
                    raise ValueError(f"PART A {com} {ins} {col}: {v} of {row['total']} is not the "
                                     f"published {p}% (columns moved?)")
        out.append(row)
    return out


def _part_b_layout(rows):
    """Column -> detail column name, from PART B's header (and sub-header) row."""
    hdr_i = next((i for i, r in enumerate(rows[:10])
                  if sum(_category_of(c) is not None for c in r) >= 3), None)
    if hdr_i is None:
        raise ValueError("PART B: no header row naming the participant categories")
    hdr, sub = rows[hdr_i], rows[hdr_i + 1] if hdr_i + 1 < len(rows) else []
    sides = {j: ("long" if any(w in str(c).lower() for w in ("long", "buy")) else
                 "short" if any(w in str(c).lower() for w in ("short", "sell")) else None)
             for j, c in enumerate(sub)}
    layout, current = {}, None
    for j, c in enumerate(hdr):
        cat = _category_of(c)
        if cat:
            current = cat
        elif c not in (None, "") or j < 3:
            current = None
        if current and j >= 3:
            side = sides.get(j)
            layout[j] = f"{current}_{side}" if side else current
            if not side:
                current = None      # an undirected category spans one column
    vcp_cols = [j for j, col in layout.items() if col.startswith("vcp")]
    if not vcp_cols or min(vcp_cols) != 4:
        raise ValueError(f"PART B: VCP found at columns {vcp_cols}, expected column 4")
    scale = 0.01 if any("lakh" in str(r[0] or "").lower() for r in rows[:hdr_i + 1]) else 1.0
    return layout, scale


def _parse_part_b_turnover(rows, report_date, sha, warnings):
    layout, scale = _part_b_layout(rows)
    out = []
    for (com, ins), group in _key_rows(rows).items():
        if len(group) != 2:
            warnings.append(f"PART B {com} {ins}: {len(group)} tables, expected 2; turnover skipped")
            continue
        val, pct = group
        row = _empty_detail(report_date, com, ins, "turnover", "INR crore", sha)
        t, cen = _detail_cell(val[2])
        row["total"] = None if t is None else t * scale
        if cen:
            row["censored"].append("total")
        for j, col in layout.items():
            v, cen = _detail_cell(val[j])
            row[col] = None if v is None else v * scale
            if cen:
                row["censored"].append(col)
            p, _ = _detail_cell(pct[j])
            if row[col] is not None and row["total"] and p is not None \
                    and abs(100 * row[col] / row["total"] - p) > _PCT_TOLERANCE:
                warnings.append(f"PART B {com} {ins} {col}: share {100 * row[col] / row['total']:.2f}% "
                                f"vs published {p}%")
        out.append(row)
    return out


def parse_participant_detail(xlsx_bytes):
    """Parse open interest (PART A) and turnover (PART B) by category.

    Returns (report_date, rows, warnings): rows for mcx_oi_participants_detail.
    Raises ValueError when the workbook's layout is not the one described above."""
    import hashlib
    import openpyxl

    sha = hashlib.sha256(xlsx_bytes).hexdigest()
    wb = openpyxl.load_workbook(BytesIO(xlsx_bytes), read_only=True, data_only=True)
    try:
        a, b = _sheet_rows(wb, "PART A"), _sheet_rows(wb, "PART B")
    finally:
        wb.close()
    report_date = _sheet_date(a, "PART A")
    if _sheet_date(b, "PART B") != report_date:
        raise ValueError("PART A and PART B carry different dates")
    warnings = []
    rows = _parse_part_a_oi(a, report_date, sha, warnings)
    rows += _parse_part_b_turnover(b, report_date, sha, warnings)
    return report_date, rows, warnings


def upsert_participant_detail(rows, stats=None):
    """Merge rows into mcx_oi_participants_detail on its primary key (a re-run
    refreshes a day MCX has revised). Returns a list of error strings."""
    from lib.supabase import upsert_batches
    return upsert_batches(DETAIL_TABLE, rows, stats=stats,
                          on_conflict="report_date,commodity,instrument,measure")


def sb_upsert(table, rows, stats=None):
    """Upsert rows in batches; returns a list of error strings.

    A 409 means the batch hit the table's unique key on rows already stored
    (there is no on_conflict, so merge-duplicates cannot update them). Those
    rows are kept as they are, not written: counted in stats['skipped'] when a
    stats dict is passed, so callers stop reporting them as upserted."""
    from lib.supabase import upsert_batches
    return upsert_batches(table, rows, stats=stats, on_409="skip")

def refresh_oi_participants(dt=None):
    """Download, parse, and upsert OI participant data. Returns summary dict."""
    log = []

    if dt is None:
        dt = now_ist().date()

    log.append(f"Refreshing OI participants for {dt}...")

    # Download XLSX
    try:
        data = _download_oi_xlsx(dt, log=log)
        log.append(f"Downloaded {len(data)} bytes")
    except Exception as e:
        return {"success": False, "error": f"Download failed: {e}", "log": log}

    # Parse
    try:
        report_date, rows = _parse_participants(data)
        log.append(f"Parsed {len(rows)} participant rows for {report_date}")
    except Exception as e:
        return {"success": False, "error": f"Parse failed: {e}", "log": log}

    if not rows:
        return {"success": False, "error": "No rows parsed", "log": log}

    # Upsert
    errors = sb_upsert("mcx_oi_participants", rows)
    if errors:
        log.extend([f"Error: {e}" for e in errors])

    commodities = sorted(set(r["commodity"] for r in rows))
    return {
        "success": len(errors) == 0,
        "report_date": report_date,
        "rows_upserted": len(rows),
        "commodities": commodities,
        "log": log,
        "errors": errors,
    }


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
            result = refresh_oi_participants()
            result["as_of"] = now_ist().strftime("%Y-%m-%d %H:%M IST")
            self.send_json(result, 200 if result.get("success") else 500)
        except Exception as e:
            self.send_json({"success": False, "error": str(e)[:200]}, 500)
