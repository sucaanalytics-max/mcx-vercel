#!/usr/bin/env python3
"""
Regression tests for daily_verify's commodity check (step 3) and interpreter
choice, after the 10 Nov 2026 failure:
  - A Homebrew upgrade repointed /opt/homebrew/bin/python3 to a fresh 3.15
    with no packages. _homebrew_python() returned the first interpreter that
    EXISTED, so bhav_refresh died on `import curl_cffi`...
  - ...and step 3 still recorded "Backfilled commodity data" (it never looked
    at run_bhav_refresh's result, and wrapped the check in `except: pass`).
    The run printed "All checks passed" with 9 Nov missing from
    mcx_commodity_daily.

And step 1 (the revenue row), after the 18 Nov 2026 run: it read 16 Nov
during a dark wake, the read timed out, and get_daily_revenue's `except`
turned that into "no row". The backfill then inserted without on_conflict,
hit the unique trading_date (409, the row was there all along), and the run
reported "MISSING ... Historical API also unavailable" for a stored day.

And the 8 Dec 2026 review: a row was reconciled on DEFAULT_DAYS mornings only,
so a short relay row whose report stayed partial for three mornings was never
compared; and nothing outside the log recorded how a run went. Older rows are
now re-checked until a check settles them, and each run writes a
relay_heartbeat row (relay_id 'daily_verify').

Offline: Supabase, MCX and subprocesses are faked.
Run:  python3 scripts/test_daily_verify.py
"""
import sys, os, subprocess

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import scripts.daily_verify as dv

FAILED = []

# "Offline" is enforced, not only promised: daily_verify's helpers run their
# jobs (backfill_commodity_oi, bhav_refresh, run_cron, ...) as subprocesses
# that call MCX and write Supabase. A test that reaches a real one is recorded
# here and fails the run. Until 23 Nov 2026 test_main_exits_nonzero ran the
# real nightly OI backfill (30 days of Bhavcopy requests plus an upsert into
# mcx_commodity_daily) on every run_tests.sh, the pre-push gate included.
SPAWNED = []


def _no_real_subprocess(cmd, *a, **k):
    SPAWNED.append(cmd)
    raise RuntimeError(f"test reached a real subprocess: {cmd}")


subprocess.run = _no_real_subprocess


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  — {detail}" if detail else ""))
    if not cond:
        FAILED.append(name)


GOOD_REV = {"trading_date": "2026-11-09", "total_rev_cr": 11.933, "fut_rev_cr": 2.0302,
            "opt_rev_cr": 9.9027, "fut_notl_cr": 48339, "opt_prem_cr": 11845, "source": "mcx_relay_eod"}
GOOD_SNAP = {"count": 59, "last_elapsed": 870, "session_closed": True,
             "first_at": "", "last_at": "", "last_rev": 11.93, "confidence": "CERTAIN"}


def _verify(commodity_reads, bhav_result, read_error=None):
    """verify_date('2026-11-09') with everything but step 3 green.
    commodity_reads: successive supabase_read results for mcx_commodity_daily."""
    reads, bhav_calls = list(commodity_reads), []
    saved = (dv.get_daily_revenue, dv.fetch_mcx_historical, dv.get_snapshot_summary,
             dv.supabase_read, dv._run_script_rc)
    dv.get_daily_revenue = lambda d: dict(GOOD_REV)
    dv.fetch_mcx_historical = lambda d: {"total_rev_cr": 11.93, "opt_rev_cr": 9.9,
                                         "fut_notl_cr": 48339, "opt_prem_cr": 11845}
    dv.get_snapshot_summary = lambda d: dict(GOOD_SNAP)

    def fake_read(table, params="", **k):
        assert table == "mcx_commodity_daily", table
        if read_error:
            raise read_error
        return reads.pop(0)
    dv.supabase_read = fake_read
    dv._run_script_rc = lambda name, args, timeout=60: (bhav_calls.append((name, args)), bhav_result)[1]
    try:
        return dv.verify_date("2026-11-09"), bhav_calls
    finally:
        (dv.get_daily_revenue, dv.fetch_mcx_historical, dv.get_snapshot_summary,
         dv.supabase_read, dv._run_script_rc) = saved


ROWS = [{"contracts": 442068}] * 42


def test_failed_backfill_is_an_issue():
    print("\n[1] A failed commodity backfill is an ISSUE, never 'Backfilled'")
    cases = [
        ("bhav_refresh crashed (ModuleNotFoundError)", (1, "ModuleNotFoundError: No module named 'curl_cffi'"), "exit 1"),
        ("report not complete yet", (3, "  2026-11-09: incomplete — options premium missing"), "not complete"),
        ("bhav_refresh timed out", (None, "TimeoutExpired: timed out after 120 seconds"), "did not finish"),
        ("exit 0 but no rows landed", (0, "  2026-11-09: written"), "exit 0"),
    ]
    for name, bhav, want in cases:
        r, calls = _verify([[], []], bhav)
        check(f"{name}: status ISSUES", r["status"] == "ISSUES", str(r["issues"]))
        check(f"{name}: no 'Backfilled' action",
              not any("Backfilled" in a for a in r["actions"]), str(r["actions"]))
        check(f"{name}: issue says why", any(want in i for i in r["issues"]), str(r["issues"]))
        check(f"{name}: ran bhav_refresh --commodity <date>",
              calls == [("bhav_refresh.py", ["--commodity", "2026-11-09"])], str(calls))


def test_backfill_reported_only_when_rows_exist():
    print("\n[2] Backfill is reported once the rows exist")
    r, _ = _verify([[], ROWS], (0, "written"))
    check("status OK", r["status"] == "OK", str(r["issues"]))
    check("action names rows and contracts",
          any("42 rows" in a and "18,566,856" in a for a in r["actions"]), str(r["actions"]))
    r, calls = _verify([ROWS], (1, "should not run"))
    check("already present: no backfill, no action", r["status"] == "OK" and not calls and not r["actions"],
          f"{r['actions']} {calls}")


def test_read_error_is_an_issue():
    print("\n[3] A Supabase read error is an ISSUE, not swallowed")
    r, _ = _verify([], (0, ""), read_error=RuntimeError("HTTP 503"))
    check("status ISSUES", r["status"] == "ISSUES" and any("read failed" in i for i in r["issues"]),
          str(r["issues"]))


def test_presence_ignores_oi_stubs():
    print("\n[4] Presence check counts only real breakdown rows (turnover_cr > 0)")
    seen = []
    saved = dv.supabase_read
    dv.supabase_read = lambda table, params="", **k: (seen.append(params), [])[1]
    try:
        dv.commodity_coverage("2026-11-09")
    finally:
        dv.supabase_read = saved
    check("query filters turnover_cr=gt.0", seen and "turnover_cr=gt.0" in seen[0], str(seen))


_MAIN_STUBS = ("dates_to_verify", "verify_date", "_run_script", "run_commodity_oi_backfill",
               "recheck_candidates", "write_run_status", "load_settled", "save_settled",
               "fetch_mcx_historical", "replace_with_historical", "quarter_coverage_report")


def _run_main(verify=None, older=(), hist=None, crash=False):
    """dv.main() with every outside call faked. Returns (rc, statuses, saved settled)."""
    saved = {k: getattr(dv, k) for k in _MAIN_STUBS}
    statuses, saved_state = [], {}
    dv.dates_to_verify = lambda t, days: ["2026-11-09"]
    if crash:
        def boom(d): raise RuntimeError("boom")
        dv.verify_date = boom
    else:
        dv.verify_date = verify or (lambda d: {"date": d, "status": "OK", "revenue": 11.93,
                                               "source": "mcx_relay_eod", "snapshots": 59,
                                               "actions": [], "issues": [], "reconcile": "ok"})
    dv._run_script = lambda *a, **k: True
    dv.run_commodity_oi_backfill = lambda *a, **k: (True, "")
    dv.recheck_candidates = lambda t, verified, settled: [dict(r) for r in older]
    dv.write_run_status = lambda status, summary, **k: statuses.append((status, summary))
    dv.load_settled = lambda path=None: {}
    dv.save_settled = lambda settled, today, path=None: saved_state.update(settled)
    dv.fetch_mcx_historical = lambda d: dict(hist) if hist else None
    dv.replace_with_historical = lambda d, h: None
    dv.quarter_coverage_report = lambda **k: ["Q2 FY27: 900.0 of 1000 Cr = 90.0% (60 days)  OK"]
    try:
        try:
            rc = dv.main()
        except RuntimeError:
            rc = "raised"
    finally:
        for k, v in saved.items():
            setattr(dv, k, v)
    return rc, statuses, saved_state


def test_main_exits_nonzero():
    print("\n[5] main() exits non-zero when a day still has no commodity rows")
    rc, statuses, _ = _run_main(verify=lambda d: {
        "date": d, "status": "ISSUES", "revenue": 11.93, "source": "mcx_relay_eod",
        "snapshots": 59, "actions": [], "reconcile": "ok",
        "issues": ["No commodity breakdown in mcx_commodity_daily (bhav_refresh exit 1: ...)"]})
    check("exit code 1", rc == 1, f"rc={rc}")
    check("run status 'issues' names the date",
          statuses and statuses[-1][0] == "issues" and "2026-11-09" in statuses[-1][1], str(statuses))


def test_interpreter_needs_packages():
    print("\n[6] Helper interpreter = first that can import curl_cffi, not first that exists")
    dv._PY_HAS_DEPS.clear()
    saved_exists, saved_has = dv.os.path.exists, dv._py_has_deps
    saved_exe = dv.sys.executable
    bare = "/opt/homebrew/bin/python3"          # the fresh 3.15, no packages
    good = "/opt/homebrew/bin/python3.14"
    dv.sys.executable = "/usr/bin/python3"      # launchd's 3.9, no packages
    dv.os.path.exists = lambda p: p in (bare, good, "/usr/bin/python3")
    dv._py_has_deps = lambda p, probe=None: p == good
    try:
        got = dv._homebrew_python()
    finally:
        dv.os.path.exists, dv._py_has_deps, dv.sys.executable = saved_exists, saved_has, saved_exe
    check("skips the package-less interpreters", got == good, got)

    calls = []
    probe = lambda cmd, **k: (calls.append(cmd), type("R", (), {"returncode": 1})())[1]
    dv._PY_HAS_DEPS.clear()
    check("probe failure -> no deps", dv._py_has_deps("/x/python", probe=probe) is False)
    check("probe imports curl_cffi", calls and "curl_cffi" in calls[0][-1], str(calls))
    dv._PY_HAS_DEPS.clear()


HIST = {"total_rev_cr": 15.9058, "fut_rev_cr": 2.1, "opt_rev_cr": 13.8058,
        "fut_notl_cr": 50000, "opt_prem_cr": 33000}


def _verify_revenue(revenue_read, backfill):
    """verify_date('2026-11-16') with only step 1 (the revenue row) under test.
    revenue_read: a row, None (no row), or an Exception the read raises.
    backfill: what backfill_from_historical returns, as (record, why)."""
    calls = []
    saved = (dv.get_daily_revenue, dv.backfill_from_historical, dv.fetch_mcx_historical,
             dv.get_snapshot_summary, dv.check_commodity_breakdown)

    def read(d):
        if isinstance(revenue_read, Exception):
            raise revenue_read
        return revenue_read
    dv.get_daily_revenue = read
    dv.backfill_from_historical = lambda d: (calls.append(d), backfill)[1]
    dv.fetch_mcx_historical = lambda d: dict(HIST)
    dv.get_snapshot_summary = lambda d: dict(GOOD_SNAP)
    dv.check_commodity_breakdown = lambda d, result: None
    try:
        return dv.verify_date("2026-11-16"), calls
    finally:
        (dv.get_daily_revenue, dv.backfill_from_historical, dv.fetch_mcx_historical,
         dv.get_snapshot_summary, dv.check_commodity_breakdown) = saved


def test_revenue_read_failure_is_not_missing():
    print("\n[7] A failed revenue read is reported as a read failure, not a missing row")
    saved = dv.supabase_read
    dv.supabase_read = lambda *a, **k: (_ for _ in ()).throw(TimeoutError("The read operation timed out"))
    try:
        try:
            dv.get_daily_revenue("2026-11-16")
            raised = False
        except TimeoutError:
            raised = True
    finally:
        dv.supabase_read = saved
    check("get_daily_revenue raises on a failed read (doesn't return None)", raised)

    r, calls = _verify_revenue(TimeoutError("The read operation timed out"), (None, "should not run"))
    check("status ISSUES", r["status"] == "ISSUES", str(r["issues"]))
    check("issue says the read failed, with the error",
          any("read failed" in i and "timed out" in i for i in r["issues"]), str(r["issues"]))
    check("not reported as MISSING", not any("MISSING" in i for i in r["issues"]), str(r["issues"]))
    check("no backfill attempted", calls == [], str(calls))


def test_missing_row_backfill_outcomes():
    print("\n[8] A really missing row: backfill result is reported as it happened")
    rec = {"trading_date": "2026-11-16", "total_rev_cr": 15.9058}
    r, calls = _verify_revenue(None, (rec, None))
    check("backfilled: action names the figure",
          any("Backfilled" in a and "15.9058" in a for a in r["actions"]), str(r["actions"]))
    check("backfilled: called once for the date", calls == ["2026-11-16"], str(calls))

    why = "upsert failed: Supabase upsert 409: duplicate key"
    r, _ = _verify_revenue(None, (None, why))
    check("upsert failure: issue carries the reason", any(why in i for i in r["issues"]), str(r["issues"]))
    check("upsert failure: not blamed on the historical API",
          not any("Historical API also unavailable" in i for i in r["issues"]), str(r["issues"]))


def test_backfill_upsert_merges_on_trading_date():
    print("\n[9] backfill_from_historical upserts on trading_date and reports why it didn't write")
    seen = []
    saved = (dv.fetch_mcx_historical, dv.supabase_upsert)
    dv.fetch_mcx_historical = lambda d: dict(HIST)
    try:
        dv.supabase_upsert = lambda table, rec, **k: (seen.append((table, k)), [rec])[1]
        rec, why = dv.backfill_from_historical("2026-11-16")
        check("writes and returns the record", rec is not None and why is None, f"{rec} {why}")
        check("on_conflict=trading_date", seen == [("mcx_daily_revenue", {"on_conflict": "trading_date"})],
              str(seen))

        def conflict(table, rec, **k):
            raise Exception('Supabase upsert 409: {"code":"23505"}')
        dv.supabase_upsert = conflict
        rec, why = dv.backfill_from_historical("2026-11-16")
        check("upsert error -> (None, 'upsert failed: ...')",
              rec is None and why and why.startswith("upsert failed") and "409" in why, f"{rec} {why}")

        dv.fetch_mcx_historical = lambda d: None
        rec, why = dv.backfill_from_historical("2026-11-16")
        check("no report -> (None, reason names the report)",
              rec is None and why and "historical report" in why, f"{rec} {why}")
    finally:
        dv.fetch_mcx_historical, dv.supabase_upsert = saved


OLD_ROW = {"trading_date": "2026-11-20", "total_rev_cr": 10.0, "fut_rev_cr": 2.0, "opt_rev_cr": 8.0,
           "fut_notl_cr": 50000, "opt_prem_cr": 30000, "source": "mcx_relay_eod",
           "data_source": "mcx_relay_eod"}


def test_recheck_candidates():
    print("\n[10] older rows are re-checked until settled")
    from datetime import datetime
    t = datetime(2026, 12, 8, 7, 0)
    rows = [dict(OLD_ROW, trading_date="2026-11-20"),
            dict(OLD_ROW, trading_date="2026-11-21"),                       # settled
            dict(OLD_ROW, trading_date="2026-12-05"),                       # verified today
            dict(OLD_ROW, trading_date="2026-11-24", source="excel_import"),  # not replaceable
            dict(OLD_ROW, trading_date="2026-11-25", source="mcx_historical",
                 data_source="mcx_historical_reconciled"),                  # replaced, not yet confirmed
            dict(OLD_ROW, trading_date="2026-12-08")]                       # today
    got = [r["trading_date"] for r in dv.recheck_candidates(
        t, {"2026-12-05"}, {"2026-11-21": "ok"}, read=lambda: rows)]
    check("unsettled replaceable rows only, oldest first", got == ["2026-11-20", "2026-11-25"], str(got))

    rc, statuses, settled = _run_main(older=[OLD_ROW], hist=dict(OLD_ROW))
    check("matching report settles the date", "2026-11-20" in settled and "2026-11-09" in settled,
          str(settled))
    check("all OK: exit 0, status ok", rc == 0 and statuses == [("ok", "")], f"rc={rc} {statuses}")

    partial = dict(OLD_ROW, opt_rev_cr=0, total_rev_cr=2.0)
    rc, statuses, settled = _run_main(older=[OLD_ROW], hist=partial)
    check("report still partial after 18 days: issue, not settled",
          rc == 1 and "2026-11-20" not in settled and statuses[-1][0] == "issues"
          and "not settled" in statuses[-1][1], f"rc={rc} {statuses} {settled}")

    short = dict(OLD_ROW, total_rev_cr=9.0, fut_rev_cr=1.8, opt_rev_cr=7.2)
    rc, statuses, settled = _run_main(older=[short], hist=dict(OLD_ROW))
    check("short row replaced, settled only by a later 'ok'",
          rc == 0 and "2026-11-20" not in settled, f"rc={rc} {settled}")


def test_settled_state_file():
    print("\n[11] settled-dates file")
    import tempfile
    d = tempfile.mkdtemp()
    path = os.path.join(d, "sub", "state.json")
    check("missing file -> {}", dv.load_settled(path) == {})
    dv.save_settled({"2026-12-01": "ok", "2026-09-01": "ok"}, "2026-12-08", path)
    check("round trip drops dates older than RECHECK_DAYS + 15",
          dv.load_settled(path) == {"2026-12-01": "ok"}, str(dv.load_settled(path)))
    with open(path, "w") as f:
        f.write("{not json")
    check("corrupt file -> {}", dv.load_settled(path) == {})


def test_run_status_row():
    print("\n[12] run status in relay_heartbeat")
    from datetime import datetime
    seen = []
    err = dv.write_run_status("issues", "x" * 300, t=datetime(2026, 12, 8, 7, 5),
                              upsert=lambda table, row, **k: seen.append((table, row, k)))
    table, row, k = seen[0]
    check("relay_heartbeat, relay_id daily_verify, merges on relay_id",
          table == "relay_heartbeat" and row["relay_id"] == "daily_verify"
          and k == {"on_conflict": "relay_id"}, str(seen))
    check("status, date and a 200-char summary",
          row["status"] == "issues" and row["trading_date"] == "2026-12-08"
          and len(row["last_error"]) == 200 and err is None, str(row))
    dv.write_run_status("ok", "", upsert=lambda table, row, **k: seen.append((table, row, k)))
    check("ok run clears last_error", seen[-1][1]["last_error"] is None, str(seen[-1][1]))
    def fail(*a, **k): raise Exception("Supabase upsert 401")
    check("failed write returns the error, does not raise",
          "401" in (dv.write_run_status("ok", "", upsert=fail) or ""))

    rc, statuses, _ = _run_main(crash=True)
    check("a crashed run writes 'failed' and still raises",
          rc == "raised" and statuses and statuses[-1][0] == "failed" and "boom" in statuses[-1][1],
          f"rc={rc} {statuses}")

    src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            "api", "refresh.py")).read()
    check("/api/refresh?health=1 skips the daily_verify row", "relay_id=neq.daily_verify" in src)


if __name__ == "__main__":
    print("=" * 72)
    print("daily_verify tests")
    print("=" * 72)
    test_failed_backfill_is_an_issue()
    test_backfill_reported_only_when_rows_exist()
    test_read_error_is_an_issue()
    test_presence_ignores_oi_stubs()
    test_main_exits_nonzero()
    test_interpreter_needs_packages()
    test_revenue_read_failure_is_not_missing()
    test_missing_row_backfill_outcomes()
    test_backfill_upsert_merges_on_trading_date()
    test_recheck_candidates()
    test_settled_state_file()
    test_run_status_row()
    print("\n[guard] no test reached a real subprocess")
    check("no real subprocess (MCX / Supabase jobs) was started", not SPAWNED, str(SPAWNED)[:300])
    print("\n" + "=" * 72)
    if FAILED:
        print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
        sys.exit(1)
    print("All tests passed.")
