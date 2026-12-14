#!/usr/bin/env python3
"""
OI and turnover by participant category (lib.cron_oi_participants.
parse_participant_detail -> mcx_oi_participants_detail), on synthetic workbooks
laid out like MCX's disclosure (PART A: OI, change, % share, counts; PART B:
turnover, % share). Also: the counts parser still reads the same workbook, and
the backfill's trading days come from lib.calendar (its old hand-kept list
skipped 15 days MCX traded). Pure: no network, no Supabase.
"""
import io, os, sys
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import openpyxl  # noqa: E402
from lib.cron_oi_participants import (  # noqa: E402
    parse_participant_detail, _parse_participants, DETAIL_COLUMNS,
)

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


CATS = ["FPOs/Farmers", "VCPs/Hedgers", "Proprietary Traders",
        "Domestic Financial Institutional Investors", "Foreign Participants", "Others"]
TITLE_DATE = "December 10, 2026"
# (commodity, instrument, unit, total OI, 12 directional OI values)
OI = [
    ("GOLD", "Futures", "KGS", 24319.38,
     [0, 0, 3474.63, 8092.31, 1200.0, 900.0, "<10", 50.0, 0, 0, 19644.75, 15277.07]),
    ("GOLD", "Options", "KGS", 20868.5,
     [0, 0, 959.1, 2152.0, 300.0, 250.0, 40.0, None, 0, 0, 19569.4, 18466.5]),
    ("CRUDE OIL", "Options", "BBL", 23206110.0,
     [0, 0, 57220.0, 44300.0, 1000.0, 1000.0, 0, 0, 0, 0, 23147890.0, 23160810.0]),
]
# (commodity, instrument, total turnover, six category values)
TURN = [
    ("GOLD", "Futures", 44094.55, [0, 2321.28, 5000.0, 100.0, 0, 36673.27]),
    ("GOLD", "Options", 494632.34, [0, 3687.14, 20000.0, "<10", 0, 470945.2]),
    ("CRUDE OIL", "Options", 533116.76, [0, 1435.22, 9000.0, 0, 0, 522681.54]),
]


def _pct(v, total):
    return None if not isinstance(v, (int, float)) else round(100 * v / total, 2)


def part_a(ws, shift=False):
    ws.append(["PART A"])
    for title, kind in (("Category-wise Open Interest", "oi"), ("Change in Open Interest", "chg"),
                        ("Category-wise share in Open Interest (%)", "pct"),
                        ("Number of participants in each category", "cnt")):
        ws.append([f"{title} as on {TITLE_DATE}"])
        hdr = ["Commodity", "Instrument", "Total", "Unit"]
        for c in CATS:
            hdr += [c, None]
        ws.append(hdr)
        ws.append([None] * 4 + ["Long", "Short"] * 6)
        for com, ins, unit, tot, vals in OI:
            if kind == "oi":
                body = vals
            elif kind == "chg":
                body = [0] * 12
            elif kind == "pct":
                body = [_pct(v, tot) for v in vals]
            else:
                body = [3, 4, 627, 176, 100, 73, 17, "<10", 0, 0, 40242, 7610]
            if shift and kind == "oi":
                body = body[1:] + [0]           # a column moved: the % check must catch it
            ws.append([com, ins, tot if kind != "cnt" else 45367, unit] + body)
        ws.append([])


def part_b(ws, lakh=False):
    """PART B as read from the originals: total at column 2, one column per
    category from column 3 (VCP at 4), no long/short split."""
    ws.append(["PART B"])
    k = 100 if lakh else 1
    unit = "(Rs. in lakh)" if lakh else "(Rs. in crore)"
    for title, kind in (("Category-wise Turnover " + unit, "val"), ("Category-wise share in Turnover (%)", "pct")):
        ws.append([f"{title} as on {TITLE_DATE}"])
        ws.append(["Commodity", "Instrument", "Total"] + CATS)
        for com, ins, tot, vals in TURN:
            if kind == "pct":
                ws.append([com, ins, 100.0] + [_pct(v, tot) for v in vals])
            else:
                ws.append([com, ins, tot * k] + [v * k if isinstance(v, (int, float)) else v for v in vals])
        ws.append([])


def workbook(**kw):
    wb = openpyxl.Workbook()
    a = wb.active
    a.title = "PART A"
    part_a(a, shift=kw.get("shift", False))
    part_b(wb.create_sheet("PART B"), lakh=kw.get("lakh", False))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def by_key(rows):
    return {(r["commodity"], r["instrument"], r["measure"]): r for r in rows}


print("Detail parse, ordinary layout")
d, rows, warnings = parse_participant_detail(workbook())
k = by_key(rows)
check("report date", d == "2026-12-10", d)
check("one oi and one turnover row per commodity/instrument", len(rows) == 6, len(rows))
check("no warnings", warnings == [], warnings)
g = k["GOLD", "Futures", "oi"]
check("OI total and unit", g["total"] == 24319.38 and g["unit"] == "KGS")
check("VCP OI long/short", g["vcp_long"] == 3474.63 and g["vcp_short"] == 8092.31)
check("'<10' is NULL and listed as censored", g["dfi_long"] is None and g["censored"] == ["dfi_long"])
check("a published zero stays 0", g["fpo_long"] == 0.0)
o = k["GOLD", "Options", "oi"]
check("a blank cell is NULL, never 0", o["dfi_short"] is None and "dfi_short" not in o["censored"])
t = k["GOLD", "Futures", "turnover"]
check("turnover total and VCP (crore)", t["total"] == 44094.55 and t["vcp"] == 2321.28 and t["unit"] == "INR crore")
check("undirected turnover leaves *_long/_short NULL", t["vcp_long"] is None and t["vcp_short"] is None)
check("turnover '<10' censored", k["GOLD", "Options", "turnover"]["dfi"] is None
      and k["GOLD", "Options", "turnover"]["censored"] == ["dfi"])
check("commodity name kept as MCX writes it", ("CRUDE OIL", "Options", "oi") in k)
check("every row carries every detail column", all(set(DETAIL_COLUMNS) <= set(r) for r in rows))
check("workbook hash recorded", len(g["source_sha256"]) == 64)

print("Counts parser on the same workbook")
cd, crows = _parse_participants(workbook())
check("counts still parse", cd == "2026-12-10" and len(crows) == 3, (cd, len(crows)))
check("count values from the last PART A table", crows[0]["vcp_long"] == 627 and crows[0]["total_participation"] == 45367)

print("Turnover in lakh is converted to crore")
_, rows, _ = parse_participant_detail(workbook(lakh=True))
t = by_key(rows)["GOLD", "Futures", "turnover"]
check("lakh / 100", abs(t["total"] - 44094.55) < 1e-6 and abs(t["vcp"] - 2321.28) < 1e-6, (t["total"], t["vcp"]))

print("A moved column is caught, not stored")
try:
    parse_participant_detail(workbook(shift=True))
    check("shifted PART A raises", False, "no error")
except ValueError as e:
    check("shifted PART A raises", "published" in str(e), str(e))

print("Backfill trading days come from lib.calendar")
import backfill_oi_participants as bf  # noqa: E402
was_skipped = ["2024-09-16", "2024-10-31", "2024-11-15", "2025-02-26", "2025-03-14", "2025-03-31",
               "2025-04-10", "2025-04-14", "2025-05-01", "2025-05-12", "2025-08-27", "2025-10-20",
               "2025-10-22", "2025-11-05", "2025-11-26"]
check("the 15 traded days the old list skipped are trading days",
      all(bf.is_trading_day(date.fromisoformat(s)) for s in was_skipped),
      [s for s in was_skipped if not bf.is_trading_day(date.fromisoformat(s))])
check("full closures are not", not bf.is_trading_day(date(2025, 12, 25)))
check("weekend special sessions are not", not bf.is_trading_day(date(2026, 11, 8)))
check("Muhurat-only day is not", not bf.is_trading_day(date(2025, 10, 21)))

if FAILED:
    print(f"\n{len(FAILED)} FAILED: {FAILED}")
    sys.exit(1)
print("\nAll OI participant detail checks passed.")
