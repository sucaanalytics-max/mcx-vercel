#!/usr/bin/env python3
"""
Interior-gap and daily_verify run-status checks in lib/freshness (8 Dec 2026).

Until then the scan read only max(date) per table, so a day missing inside
the window, or a partly written day, never showed: OI participants sat at 3
missing days in the last 60 (9 Oct, 19 Oct, 3 Nov 2026) and margins lost
whole batches unseen.

  1. check_gaps: missing trading days, partly written days (min_rows), the
     window (exp - days .. min_ok), the row filter, expected_from.
  2. scan(): a fresh table with a gap is GAPS and alerts; STALE wins over
     GAPS (the gap line goes to gaps_message); a failed gap read is ERROR.
  3. check_run_status: OK / STALE / EMPTY / ISSUES / FAILED / ERROR.

Pure: Supabase reads are faked.
"""
import os, sys
from datetime import date, datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib.freshness as lf

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


EXP = date(2026, 12, 7)          # a Monday


def _reader(tables, seen):
    def read(table, q):
        seen.append((table, q))
        return [{k: d} for k, d in tables[table]]
    return read


def test_check_gaps():
    print("\n[1] check_gaps")
    days = ["2026-12-01", "2026-12-02", "2026-12-04", "2026-12-07"]   # 3 Dec missing
    rows = [("report_date", d) for d in days for _ in range(18)]
    rows = [r for r in rows if not (r[1] == "2026-12-02")] + [("report_date", "2026-12-02")] * 4
    seen = []
    g = lf.check_gaps("mcx_oi_participants", "report_date", {"days": 8, "min_rows": 10},
                      EXP, "2026-12-07", read=_reader({"mcx_oi_participants": rows}, seen))
    check("missing trading day found, weekends not", g["missing"] == ["2026-11-30", "2026-12-03"], str(g))
    check("partly written day found", g["partial"] == [{"date": "2026-12-02", "rows": 4}], str(g))
    check("query bounded to the window", "report_date=gte.2026-11-29" in seen[0][1]
          and "report_date=lte.2026-12-07" in seen[0][1], seen[0][1])
    check("message names both", "2 missing" in g["message"] and "partly written" in g["message"], g["message"])

    seen = []
    lf.check_gaps("mcx_commodity_daily", "trading_date", {"days": 8, "filter": "turnover_cr=gt.0"},
                  EXP, "2026-12-04", read=_reader({"mcx_commodity_daily": []}, seen))
    check("row filter in the query; window ends at min_ok",
          "turnover_cr=gt.0" in seen[0][1] and "lte.2026-12-04" in seen[0][1], seen[0][1])

    seen = []
    tables = {"mcx_model_signals": [("trading_date", "2026-12-01"), ("trading_date", "2026-12-04")],
              "mcx_share_price": [("trading_date", d) for d in ("2026-12-01", "2026-12-04")]}
    g = lf.check_gaps("mcx_model_signals", "trading_date", {"days": 8, "expected_from": "mcx_share_price"},
                      EXP, "2026-12-04", read=_reader(tables, seen))
    check("expected_from: only days the share price has", g["missing"] == [] and not g["message"], str(g))


def _scan_with(latest, gap=None, gap_raises=False, run=None):
    saved = (lf.DOMAINS, lf.max_date, lf.check_gaps, lf.expected_trading_day, lf.check_run_status)
    lf.DOMAINS = [{"domain": "oi", "table": "mcx_oi_participants", "date_col": "report_date",
                   "grace_days": 1, "gaps": {"days": 60, "min_rows": 10}},
                  {"domain": "daily_verify", "table": "relay_heartbeat", "cadence": "run_status",
                   "max_age_hours": 30}]
    lf.max_date = lambda t, c: latest
    def gaps(*a, **k):
        if gap_raises:
            raise RuntimeError("HTTP 503")
        return gap
    lf.check_gaps = gaps
    lf.expected_trading_day = lambda ref=None: EXP
    lf.check_run_status = lambda *a, **k: run or {"status": "OK"}
    try:
        return lf.scan()
    finally:
        lf.DOMAINS, lf.max_date, lf.check_gaps, lf.expected_trading_day, lf.check_run_status = saved


def test_scan():
    print("\n[2] scan() statuses")
    gap = {"missing": ["2026-11-03"], "partial": [], "message": "1 missing day(s) since 2026-10-08: 2026-11-03"}
    r = _scan_with("2026-12-07", gap)
    oi = r["domains"][0]
    check("fresh table with a gap: GAPS, alerting", oi["status"] == "GAPS" and "oi" in r["stale_domains"], str(oi))
    check("gap message is the alert line",
          any("2026-11-03" in x for x in lf.freshness_reasons(lf.compact(r))), str(lf.freshness_reasons(lf.compact(r))))
    r = _scan_with("2026-12-07", {"missing": [], "partial": [], "message": ""})
    check("no gaps: OK", r["domains"][0]["status"] == "OK" and r["overall"] == "OK", str(r["domains"][0]))
    r = _scan_with("2026-11-20", gap)
    oi = r["domains"][0]
    check("stale tail wins over gaps; gap line kept apart",
          oi["status"] == "STALE" and "message" not in oi and "2026-11-03" in oi.get("gaps_message", ""), str(oi))
    r = _scan_with("2026-12-07", gap_raises=True)
    check("failed gap read: ERROR, alerting", r["domains"][0]["status"] == "ERROR" and "oi" in r["stale_domains"],
          str(r["domains"][0]))
    r = _scan_with("2026-12-07", {"missing": [], "partial": [], "message": ""},
                   run={"status": "ISSUES", "message": "margin_refresh failed"})
    dv = r["domains"][1]
    check("daily_verify issues alert with their text",
          dv["status"] == "ISSUES" and "daily_verify" in r["stale_domains"]
          and any("margin_refresh failed" in x for x in lf.freshness_reasons(lf.compact(r))), str(dv))


def test_run_status():
    print("\n[3] check_run_status")
    now = datetime(2026, 12, 8, 4, 0, tzinfo=timezone.utc)          # 09:30 IST
    row = lambda **k: (lambda t, q: [dict({"heartbeat_at": "2026-12-08T07:05:00+05:30", "status": "ok",
                                           "last_error": None}, **k)])
    check("fresh ok run: OK", lf.check_run_status(read=row(), now_utc=now)["status"] == "OK")
    r = lf.check_run_status(read=row(heartbeat_at="2026-12-07T01:00:00+05:30"), now_utc=now)
    check("older than 30 h: STALE", r["status"] == "STALE", str(r))
    check("no row: EMPTY", lf.check_run_status(read=lambda t, q: [], now_utc=now)["status"] == "EMPTY")
    r = lf.check_run_status(read=row(status="issues", last_error="2026-12-05: MCX historical report unavailable"),
                            now_utc=now)
    check("issues: ISSUES with last_error", r["status"] == "ISSUES" and "2026-12-05" in r["message"], str(r))
    r = lf.check_run_status(read=row(status="failed", last_error="RuntimeError: boom"), now_utc=now)
    check("failed: FAILED", r["status"] == "FAILED", str(r))
    def boom(t, q): raise OSError("timeout")
    check("read error: ERROR", lf.check_run_status(read=boom, now_utc=now)["status"] == "ERROR")
    seen = []
    lf.check_run_status(read=lambda t, q: seen.append(q) or [], now_utc=now)
    check("reads only the daily_verify row", "relay_id=eq.daily_verify" in seen[0], seen[0])


if __name__ == "__main__":
    print("=" * 72)
    print("freshness: interior gaps + daily_verify run status")
    print("=" * 72)
    test_check_gaps()
    test_scan()
    test_run_status()
    print("\n" + "=" * 72)
    if FAILED:
        print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
        sys.exit(1)
    print("All tests passed.")
