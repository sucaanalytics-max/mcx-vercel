#!/usr/bin/env python3
"""
bhav_refresh.upsert_rows warns when mcx_daily_revenue does not hold what was
sent. The DB guard (scripts/sql/guard_mcx_daily_revenue.sql) skips an
overwrite of a relay EOD row without an error: the upsert succeeds and that
row is just missing from the reply. upsert_rows must say so per date, read the
stored row back, and never raise for it. Pure: Supabase is stubbed.
"""
import contextlib, io, os, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import scripts.bhav_refresh as br   # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


def hist_row(d, total):
    return {"trading_date": d, "day_type": "NORMAL", "source": "mcx_historical",
            "data_source": "mcx_historical_detailed", "is_actual": True,
            "fut_notl_cr": 61201.07, "opt_prem_cr": 17406.46, "fut_rev_cr": 2.5704,
            "opt_rev_cr": 14.5518, "nontx_rev_cr": 0.0, "total_rev_cr": total,
            "active_futures": 25, "active_options": 10}


def run(sent, reply, stored=None, read_fails=False):
    """upsert_rows with supabase_upsert returning `reply` and supabase_read
    returning `stored`. Returns (result, printed text, read calls)."""
    reads = []

    def fake_read(table, params="", **k):
        reads.append((table, params))
        if read_fails:
            raise RuntimeError("HTTP 503")
        return stored or []
    saved = br.supabase_upsert, br.supabase_read
    br.supabase_upsert = lambda table, rows, **k: reply
    br.supabase_read = fake_read
    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            result = br.upsert_rows(sent)
    finally:
        br.supabase_upsert, br.supabase_read = saved
    return result, buf.getvalue(), reads


A, B = hist_row("2026-11-17", 17.1222), hist_row("2026-11-18", 16.5)

print("[1] everything stored as sent: no warning, no read-back")
# The reply echoes the row plus columns we did not send (id, updated_at).
res, out, reads = run([A, B], [{**A, "id": 1, "updated_at": "x"}, {**B, "id": 2}])
check("returns the reply", len(res) == 2)
check("no warning", "⚠" not in out, out)
check("no read-back", reads == [])

print("[2] the guard skipped one date: warning + stored row shown")
relay = {"trading_date": "2026-11-18", "source": "mcx_relay_eod", "data_source": None,
         "total_rev_cr": 16.9}
res, out, reads = run([A, B], [A], stored=[relay])
check("upsert_rows did not raise and returned the reply", res == [A])
check("warning names the skipped date", "⚠ 2026-11-18" in out, out)
check("no warning for the stored date", "2026-11-17" not in out, out)
check("stored source shown", "mcx_relay_eod" in out and "16.9" in out, out)
check("read back only the skipped date",
      len(reads) == 1 and "trading_date=in.(2026-11-18)" in reads[0][1], str(reads))

print("[3] a stored value differs from what was sent")
res, out, _ = run([A], [{**A, "total_rev_cr": 15.0, "source": "mcx_relay_eod"}],
                  stored=[{**A, "total_rev_cr": 15.0, "source": "mcx_relay_eod"}])
check("warning names the date", "⚠ 2026-11-17" in out, out)
check("warning names the differing columns",
      "total_rev_cr sent 17.1222, stored 15.0" in out and "source sent 'mcx_historical'" in out, out)

print("[4] tiny float noise is not a difference; a changed flag is")
check("1e-9 noise ignored", br.stored_mismatches([A], [{**A, "total_rev_cr": 17.1222 + 1e-9}]) == {})
check("is_actual True vs False flagged",
      "is_actual" in br.stored_mismatches([A], [{**A, "is_actual": False}]).get("2026-11-17", ""))

print("[5] read-back fails: still warns, never raises")
res, out, _ = run([A, B], [A], read_fails=True)
check("warns about the date", "⚠ 2026-11-18" in out, out)
check("reports the failed read-back", "read-back of 2026-11-18 failed" in out, out)

print("[6] refresh() prints the count actually stored")
saved = (br.get_existing_dates, br.get_commodity_dates, br.fetch_and_compute,
         br.supabase_upsert, br.supabase_read)
br.get_existing_dates = lambda: {}
br.get_commodity_dates = lambda since: set()
br.fetch_and_compute = lambda d, present=None: hist_row(d, 17.0)
br.supabase_upsert = lambda table, rows, **k: []
br.supabase_read = lambda table, params="", **k: [relay]
buf = io.StringIO()
try:
    with contextlib.redirect_stdout(buf):
        br.refresh(force_dates=["2026-11-18"])
finally:
    (br.get_existing_dates, br.get_commodity_dates, br.fetch_and_compute,
     br.supabase_upsert, br.supabase_read) = saved
out = buf.getvalue()
check("summary says 0 of 1", "0 of 1 rows upserted" in out, out)

print()
if FAILED:
    print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
    sys.exit(1)
print("All tests passed.")
