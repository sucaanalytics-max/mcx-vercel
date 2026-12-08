#!/usr/bin/env python3
"""
Regression tests for the Phase 1 hardening fixes (audit 2026-11-17).

  1. /api/refresh?health=1 reports the snapshot's real age on a UTC host (Vercel);
     it used to add 330 min, so the relay always looked dead in market hours.
  2. CORS echoes only this project's previews / localhost, not evil.vercel.app.
  3. int_param clamps and falls back instead of raising on ?days=abc.
  4. cache_header never lets a {success: false} body be cached.
  5. run_cron.py exits non-zero when the job reports success: false.
  6. close_session still runs margins / OI / commodity when the EOD write raises,
     and sends no eod_done heartbeat for a session whose revenue was not written.
  7. Margins sb_upsert inserts on the unique key with ignore-duplicates: rows
     already stored are kept, new rows in the same batch are still written
     (a 409 used to drop the whole batch), rows without expiry are dropped,
     and an unexpected 409 is an error.
  8. A relay heartbeat without an error clears last_error (a fixed 409 stayed
     on /api/refresh?health=1 for good).
  9. The relay stores no Sharekhan margins when Last-Modified cannot be read
     (they used to be dated today), and dates them by Last-Modified in IST.
 10. The MCXCCL backfill scrapes a date again when it has fewer than
     MIN_MARGIN_ROWS rows, not only when it has none.

Pure: Supabase, network and subprocess calls are stubbed.
"""
import os, sys, time, json, subprocess
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


def test_health_age_on_utc_host():
    print("\n[1] health age is real minutes on a UTC host")
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"
    time.tzset()
    try:
        import importlib
        import api.refresh as refresh
        importlib.reload(refresh)
        cap = (datetime.now(timezone.utc) - timedelta(minutes=4)).isoformat()
        snap = {"captured_at": cap, "trading_date": "2026-11-17", "total_rev_cr": 20.0, "elapsed_min": 70}

        def fake_read(table, params="", timeout=10):
            return [snap] if table == "mcx_snapshots" else []
        refresh.supabase_read = fake_read
        sent = {}
        h = refresh.handler.__new__(refresh.handler)
        h.send_json = lambda data, status=200, cache=None: sent.update(data=data, status=status)
        h._health_check()
        age = sent["data"]["last_snapshot"]["age_min"]
        check("age is ~4 min, not ~334", 3.5 <= age <= 5.0, str(age))
    finally:
        if old_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = old_tz
        time.tzset()


def test_cors():
    print("\n[2] CORS origin matching")
    from lib.mcx_config import make_cors_headers, ALLOWED_ORIGINS
    allow = lambda o: make_cors_headers(o)["Access-Control-Allow-Origin"]
    prod = ALLOWED_ORIGINS[0]
    check("production origin echoed", allow(prod) == prod)
    for good in ("https://mcx-vercel-git-fix-abc-team.vercel.app", "http://localhost:8765",
                 "http://127.0.0.1:3000"):
        check(f"echoes {good}", allow(good) == good, allow(good))
    for bad in ("https://evil.vercel.app", "https://evil-localhost.com",
                "https://mcx-vercel.vercel.app.evil.com", "http://mcx-vercel-x.vercel.app",
                "javascript:alert(1)", "https://localhost.evil.com"):
        check(f"rejects {bad}", allow(bad) == prod, allow(bad))


def test_int_param():
    print("\n[3] int_param")
    from lib.mcx_config import int_param
    check("default when missing", int_param({}, "days", 30, 5, 90) == 30)
    check("garbage falls back", int_param({"days": ["abc"]}, "days", 30, 5, 90) == 30)
    check("clamped high", int_param({"days": ["252"]}, "days", 30, 5, 90) == 90)
    check("clamped low", int_param({"days": ["-3"]}, "days", 30, 5, 90) == 5)
    check("passes valid", int_param({"days": ["60"]}, "days", 30, 5, 90) == 60)


def test_cache_header():
    print("\n[4] cache_header")
    from lib.mcx_config import cache_header
    ok = "public, max-age=60"
    check("success payload keeps cache", cache_header({"success": True}, ok) == ok)
    check("payload without success key keeps cache", cache_header({"rows": []}, ok) == ok)
    check("success:false is no-store", cache_header({"success": False}, ok) == "no-store")


def test_run_cron_exit_code():
    print("\n[5] run_cron.py exit code")
    import run_cron
    real = run_cron._run
    try:
        for result, want in (({"success": False, "error": "x"}, 1), ({"success": True}, 0)):
            run_cron._run = lambda job, mode, r=result: r
            sys.argv = ["run_cron.py", "models", "recent"]
            try:
                run_cron.main()
                code = 0
            except SystemExit as e:
                code = e.code or 0
            check(f"success={result['success']} -> exit {want}", code == want, str(code))
    finally:
        run_cron._run = real


def test_close_session_survives_eod_failure():
    print("\n[6] close_session when the EOD write raises")
    import mcx_relay as relay
    events = []
    names = ("capture_eod", "refresh_margins_local", "refresh_oi_participants_local",
             "send_heartbeat", "capture_commodity_breakdown")
    saved = {n: getattr(relay, n) for n in names}

    def boom(d):
        raise Exception("Supabase upsert 409: duplicate key value violates unique constraint")
    relay.capture_eod = boom
    relay.refresh_margins_local = lambda: events.append("margins")
    relay.refresh_oi_participants_local = lambda: events.append("oi")
    relay.send_heartbeat = lambda status, **k: events.append(f"hb:{status}")
    relay.capture_commodity_breakdown = lambda d, **k: events.append("commodity")
    try:
        relay.close_session("2026-11-10")
        raised = None
    except BaseException as e:
        raised = e
    finally:
        for n, fn in saved.items():
            setattr(relay, n, fn)
    check("does not raise", raised is None, repr(raised))
    check("margins, OI and commodity still run",
          all(x in events for x in ("margins", "oi", "commodity")), str(events))
    check("reports the error, no eod_done", "hb:error" in events and "hb:eod_done" not in events, str(events))


def test_sb_upsert_counts_409():
    print("\n[7] margins sb_upsert keeps stored rows and writes new ones")
    import urllib.error, io
    import lib.cron_margins as cm
    import lib.supabase as sb
    seen = []

    class _Resp:
        def __init__(self, body): self.body = body
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return self.body

    def fake_urlopen(req, timeout=15):
        seen.append(req)
        chunk = json.loads(req.data)
        if len(seen) == 1:      # 30 of the first 50 rows already stored
            return _Resp(json.dumps([{"snapshot_date": "x"}] * 20).encode())
        return _Resp(json.dumps([{"snapshot_date": "x"}] * len(chunk)).encode())
    rows = [{"snapshot_date": "2026-12-08", "symbol": f"S{i}", "instrument": "FUTCOM",
             "expiry": "2026-12-31"} for i in range(80)]
    rows += [{"snapshot_date": "2026-12-08", "symbol": "NOEXP", "instrument": "FUTCOM", "expiry": None}]
    real = sb.urllib.request.urlopen
    sb.urllib.request.urlopen = fake_urlopen
    try:
        stats = {}
        errs = cm.sb_upsert("mcx_margin_daily", rows, stats=stats)
    finally:
        sb.urllib.request.urlopen = real
    h = {k.lower(): v for k, v in seen[0].header_items()}
    check("no errors reported", errs == [], str(errs))
    check("upserts on the unique key", "on_conflict=snapshot_date,symbol,instrument,expiry" in seen[0].full_url,
          seen[0].full_url)
    check("ignore-duplicates, inserted rows returned",
          "resolution=ignore-duplicates" in h.get("prefer", "") and "return=representation" in h.get("prefer", ""),
          str(h))
    check("written counts only inserted rows", stats.get("written") == 50, str(stats))
    check("rows already stored counted as skipped", stats.get("skipped") == 30, str(stats))
    check("row without expiry dropped, not sent",
          stats.get("no_expiry") == 1 and all(r["symbol"] != "NOEXP" for q in seen for r in json.loads(q.data)),
          str(stats))

    def conflict(req, timeout=15):
        raise urllib.error.HTTPError(req.full_url, 409, "Conflict", {}, io.BytesIO(b"dup"))
    sb.urllib.request.urlopen = conflict
    try:
        errs = cm.sb_upsert("mcx_margin_daily", rows[:10], stats={})
    finally:
        sb.urllib.request.urlopen = real
    check("an unexpected 409 is an error, not skipped", len(errs) == 1 and "409" in errs[0], str(errs))


def test_heartbeat_clears_last_error():
    print("\n[8] a heartbeat without an error clears last_error")
    import importlib
    import scripts.mcx_relay as relay
    relay = importlib.reload(relay)
    sent = []
    real = relay._hard_call
    relay._hard_call = lambda fn, table, row, **k: sent.append(dict(row))
    try:
        relay.send_heartbeat("error", error="Supabase upsert 409: duplicate key")
        relay.send_heartbeat("running", last_rev=12.3, elapsed=300)
        relay.send_heartbeat("eod_done")
    finally:
        relay._hard_call = real
    check("error heartbeat carries the error", sent[0].get("last_error") == "Supabase upsert 409: duplicate key", str(sent[0]))
    check("next running heartbeat clears it", "last_error" in sent[1] and sent[1]["last_error"] is None, str(sent[1]))
    check("eod_done clears it too", sent[2].get("last_error", "missing") is None, str(sent[2]))


def test_relay_margins_need_publication_date():
    print("\n[9] relay stores no margins without a publication date")
    import importlib
    import scripts.mcx_relay as relay
    import lib.cron_margins as cm
    relay = importlib.reload(relay)
    written = []
    real = (relay.sharekhan_published_date, relay._download_xls, relay._parse_xls, relay.margin_upsert)
    relay._download_xls = lambda log=None: b"xls"
    relay._parse_xls = lambda data: [{"snapshot_date": "2026-01-01", "symbol": "GOLD", "expiry": "2026-12-31"}]
    relay.margin_upsert = lambda table, rows, stats=None: written.append([dict(r) for r in rows]) or []
    try:
        relay.sharekhan_published_date = lambda: None
        relay.refresh_margins_local()
        check("Last-Modified unavailable: nothing written", written == [], str(written))
        relay.sharekhan_published_date = lambda: "2026-12-07"
        relay.refresh_margins_local()
        check("rows dated by publication date",
              written and written[0][0]["snapshot_date"] == "2026-12-07", str(written))
    finally:
        (relay.sharekhan_published_date, relay._download_xls, relay._parse_xls, relay.margin_upsert) = real

    class _Hdr:
        def __init__(self, lm): self.headers = {"Last-Modified": lm} if lm else {}
        def __enter__(self): return self
        def __exit__(self, *a): return False
    real_open = cm.urllib.request.urlopen
    try:
        cm.urllib.request.urlopen = lambda req, timeout=10: _Hdr("Mon, 07 Dec 2026 20:00:00 GMT")
        check("Last-Modified converted to the IST date",
              cm.sharekhan_published_date() == "2026-12-08", cm.sharekhan_published_date())
        cm.urllib.request.urlopen = lambda req, timeout=10: _Hdr(None)
        check("no Last-Modified header: None", cm.sharekhan_published_date() is None)
        def boom(req, timeout=10): raise OSError("HEAD failed")
        cm.urllib.request.urlopen = boom
        check("HEAD failure: None", cm.sharekhan_published_date() is None)
    finally:
        cm.urllib.request.urlopen = real_open


def test_backfill_rescrapes_partial_dates():
    print("\n[10] MCXCCL backfill scrapes partly written dates again")
    import lib.cron_margins as cm
    import scripts.margin_refresh as mr
    real = cm.get_margin_date_counts
    cm.get_margin_date_counts = lambda since=None: {"2026-12-04": 170, "2026-12-07": 40}
    try:
        complete = cm.get_existing_margin_dates(complete_only=True)
        anyrows = cm.get_existing_margin_dates()
    finally:
        cm.get_margin_date_counts = real
    check("partial date is not complete", complete == {"2026-12-04"}, str(complete))
    check("without complete_only every stored date counts", anyrows == {"2026-12-04", "2026-12-07"}, str(anyrows))

    asked = []
    real_get = mr.get_existing_margin_dates
    mr.get_existing_margin_dates = lambda since=None, complete_only=False: (
        asked.append(complete_only) or ({"2026-12-04"} if complete_only else {"2026-12-04", "2026-12-07"}))
    import types
    fake = types.ModuleType("scripts.mcxccl_scraper")
    scraped = []
    fake.make_session = lambda: object()
    fake.scrape_date = lambda session, d: (scraped.append(d.isoformat()) or ([], 0))
    real_mod = sys.modules.get("scripts.mcxccl_scraper")
    sys.modules["scripts.mcxccl_scraper"] = fake
    real_sleep = time.sleep
    time.sleep = lambda s: None
    try:
        mr.backfill_mcxccl(["2026-12-04", "2026-12-07"])
    finally:
        time.sleep = real_sleep
        mr.get_existing_margin_dates = real_get
        if real_mod is not None:
            sys.modules["scripts.mcxccl_scraper"] = real_mod
        else:
            del sys.modules["scripts.mcxccl_scraper"]
    check("backfill asks for complete dates", asked == [True], str(asked))
    check("only the partial date is scraped", scraped == ["2026-12-07"], str(scraped))


if __name__ == "__main__":
    print("=" * 72)
    print("hardening regression tests")
    print("=" * 72)
    test_health_age_on_utc_host()
    test_cors()
    test_int_param()
    test_cache_header()
    test_run_cron_exit_code()
    test_close_session_survives_eod_failure()
    test_sb_upsert_counts_409()
    test_heartbeat_clears_last_error()
    test_relay_margins_need_publication_date()
    test_backfill_rescrapes_partial_dates()
    print("\n" + "=" * 72)
    if FAILED:
        print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
        sys.exit(1)
    print("All tests passed.")
