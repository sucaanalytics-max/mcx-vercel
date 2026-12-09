#!/usr/bin/env python3
"""lib/margin_dashboard: reads the whole history, picks one row per date and
contract, and returns every margin change. No network: supabase_read_all is
stubbed."""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import lib.margin_dashboard as md

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("  PASS " if ok else "  FAIL ") + name + ("" if ok else f"  [{detail}]"))
    if not ok:
        failed += 1


def row(d, sym, total, expiry=None, inst="FUTCOM"):
    return {"snapshot_date": d, "symbol": sym, "instrument": inst, "expiry": expiry,
            "total_margin_pct": total, "initial_margin_pct": total}


def run(rows):
    calls = []

    def fake(table, params="", **kw):
        calls.append((table, params, kw))
        return list(rows)

    real = md.supabase_read_all
    md.supabase_read_all = fake
    try:
        return md.generate_margin_dashboard(), calls
    finally:
        md.supabase_read_all = real


print("[1] the read: whole table, minis left out server-side, a total order")
out, calls = run([row("2026-12-08", "GOLD", 10.0, "2027-02-05")])
table, params, kw = calls[0]
check("reads mcx_margin_daily", table == "mcx_margin_daily", table)
check("no row cap (max_rows=None)", "max_rows" in kw and kw["max_rows"] is None, str(kw))
check("every mini variant is excluded in the query",
      all(s in params.split("symbol=not.in.(")[1].split(")")[0].split(",") for s in md.MARGIN_COMMODITY_MAP),
      params)
check("order: newest date, nearest expiry, then id",
      "order=snapshot_date.desc,expiry.asc.nullslast,id.asc" in params, params)

print("[2] one row per date and contract: the first in read order")
rows = [  # read order, as PostgREST returns it for the order above
    row("2026-12-08", "GOLD", 10.0, "2027-02-05"),
    row("2026-12-08", "GOLD", 12.0, "2027-04-05"),
    row("2025-06-02", "GOLD", 6.40),            # no expiry: first by id
    row("2025-06-02", "GOLD", 6.88),
]
out, _ = run(rows)
h = out["margin_history"]
check("dates run oldest to newest", h["dates"] == ["2025-06-02", "2026-12-08"], str(h["dates"]))
check("nearest expiry wins on a dated day; first stored on a day without expiries",
      h["GOLD"] == [6.40, 10.0], str(h["GOLD"]))

print("[3] every change is returned (the old [:1000] cut the list)")
d0, rows = date(2021, 1, 4), []
for i in range(2000):
    day = (d0 + timedelta(days=i)).isoformat()
    if date.fromisoformat(day).weekday() < 5:
        rows.append(row(day, "SILVER", 10.0 + (i % 2)))
rows.reverse()                                  # newest first, as read
out, _ = run(rows)
n_days = len(out["margin_history"]["dates"])
check("one change per day-over-day move, none dropped",
      len(out["margin_changes"]) == n_days - 1 and n_days - 1 > 1000,
      f"{len(out['margin_changes'])} changes over {n_days} dates")
check("newest change first", out["margin_changes"][0]["date"] == out["margin_history"]["dates"][-1])

print()
if failed:
    print(f"{failed} check(s) failed")
    sys.exit(1)
print("All margin dashboard checks passed.")
