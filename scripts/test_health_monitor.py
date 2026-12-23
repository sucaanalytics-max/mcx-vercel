#!/usr/bin/env python3
"""
The off-machine health monitor (8 Dec 2026, review P0 item 3):

  1. lib.freshness.relay_verdict: while MCX trades, a stale snapshot, a
     heartbeat error status, a last_error or a missing heartbeat is unhealthy;
     the first 30 min of a session (09:00, or 17:00 on a morning-closed day)
     do not judge snapshot age; outside market hours only the calendar counts.
  2. /api/refresh?health=1 returns `healthy` + `reasons` (old fields kept),
     &full=1 adds the compact freshness summary and folds stale domains in;
     the response is never cached.
  3. lib.freshness.DOMAINS matches .claude/state/freshness-manifest.json on
     every field the scan reads (Vercel cannot read .claude/).
  4. scripts/health_monitor.py: one retry, opens / updates / closes a single
     health-alert issue, and a check clears only the kinds it judged; it also
     alerts when Supabase stops starting the workflow (kind `trigger`).

Pure: Supabase, the clock, HTTP and gh are stubbed.
"""
import io, json, os, sys
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import lib.freshness as lf          # noqa: E402
import health_monitor as hm         # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


OK_CAL = {"status": "OK", "message": None}
GOOD_HB = {"status": "running", "last_error": None, "heartbeat_at": "2026-12-08T07:00:36+00:00"}
NOW_UTC = datetime(2026, 12, 8, 7, 10, tzinfo=timezone.utc)   # 12:40 IST


def test_relay_verdict():
    print("\n[1] relay_verdict")
    noon = datetime(2026, 12, 8, 12, 40)    # Tuesday, MCX open
    mo, ok, r = lf.relay_verdict(noon, 5.0, GOOD_HB, OK_CAL, NOW_UTC)
    check("fresh snapshot + running heartbeat: healthy", mo and ok and r == [], str(r))

    mo, ok, r = lf.relay_verdict(noon, 45.0, GOOD_HB, OK_CAL, NOW_UTC)
    check("45-min-old snapshot: unhealthy", not ok and len(r) == 1 and "45 min old" in r[0], str(r))
    mo, ok, r = lf.relay_verdict(noon, 30.0, GOOD_HB, OK_CAL, NOW_UTC)
    check("exactly 30 min: unhealthy (limit is < 30)", not ok, str(r))
    mo, ok, r = lf.relay_verdict(noon, None, GOOD_HB, OK_CAL, NOW_UTC)
    check("no snapshot: unhealthy", not ok and "no snapshot" in r[0], str(r))

    hb = dict(GOOD_HB, status="error", last_error="system sleep: slept 42 min")
    mo, ok, r = lf.relay_verdict(noon, 5.0, hb, OK_CAL, NOW_UTC)
    check("heartbeat error + last_error: two reasons", not ok and len(r) == 2, str(r))
    check("status reason says how long ago", "'error'" in r[0] and "9.4 min ago" in r[0], str(r))
    check("last_error reason carries the text", "system sleep" in r[1], str(r))

    hb = dict(GOOD_HB, last_error="eod 2026-12-07: 409")
    mo, ok, r = lf.relay_verdict(noon, 5.0, hb, OK_CAL, NOW_UTC)
    check("last_error alone (status running): unhealthy", not ok and r[0].startswith("relay: last_error"), str(r))

    mo, ok, r = lf.relay_verdict(noon, 5.0, None, OK_CAL, NOW_UTC)
    check("no heartbeat row: unhealthy", not ok and "no heartbeat" in r[0], str(r))

    for k in ("eod_done", "stopped"):
        mo, ok, r = lf.relay_verdict(noon, 5.0, dict(GOOD_HB, status=k), OK_CAL, NOW_UTC)
        check(f"heartbeat '{k}' is not an error status", ok, str(r))

    # The first 30 min of a session: last night's snapshot is hours old.
    mo, ok, r = lf.relay_verdict(datetime(2026, 12, 8, 9, 10), 580.0, GOOD_HB, OK_CAL, NOW_UTC)
    check("09:10: snapshot age not judged yet", mo and ok, str(r))
    mo, ok, r = lf.relay_verdict(datetime(2026, 12, 8, 9, 30), 600.0, GOOD_HB, OK_CAL, NOW_UTC)
    check("09:30: judged again", not ok, str(r))
    # 10 Nov 2026: morning closed, evening session from 17:00.
    mo, ok, r = lf.relay_verdict(datetime(2026, 11, 10, 17, 10), 1000.0, GOOD_HB, OK_CAL, NOW_UTC)
    check("morning-closed day 17:10: grace from its own 17:00 start", mo and ok, str(r))
    mo, ok, r = lf.relay_verdict(datetime(2026, 11, 10, 12, 0), 1000.0, None, OK_CAL, NOW_UTC)
    check("morning-closed day 12:00: market closed, healthy", not mo and ok, str(r))

    # Outside market hours nothing about the relay counts.
    sat = datetime(2026, 12, 12, 12, 0)
    hb = dict(GOOD_HB, status="error", last_error="crash")
    mo, ok, r = lf.relay_verdict(sat, 2000.0, hb, OK_CAL, NOW_UTC)
    check("Saturday: relay errors ignored", not mo and ok and r == [], str(r))
    mo, ok, r = lf.relay_verdict(datetime(2026, 12, 8, 23, 56), 2.0, hb, OK_CAL, NOW_UTC)
    check("23:56 in US winter (close 23:55): closed", not mo and ok, str(r))
    mo, ok, r = lf.relay_verdict(datetime(2026, 12, 8, 23, 50), 2.0, hb, OK_CAL, NOW_UTC)
    check("23:50 in US winter: still open, errors count", mo and not ok, str(r))

    stale = {"status": "STALE", "message": "2027 holiday calendar not loaded"}
    mo, ok, r = lf.relay_verdict(sat, None, None, stale, NOW_UTC)
    check("STALE calendar: unhealthy at any hour", not ok and r == ["calendar: 2027 holiday calendar not loaded"], str(r))
    mo, ok, r = lf.relay_verdict(sat, None, None, {"status": "DUE", "message": "x"}, NOW_UTC)
    check("DUE calendar: still healthy (the full check reports it)", ok, str(r))

    check("age_minutes: offset stamp", lf.age_minutes("2026-12-08T07:00:36+00:00", NOW_UTC) == 9.4)
    check("age_minutes: IST stamp", lf.age_minutes("2026-12-08T12:30:00+05:30", NOW_UTC) == 10.0)
    check("age_minutes: naive stamp read as IST", lf.age_minutes("2026-12-08T12:30:00", NOW_UTC) == 10.0)
    check("age_minutes: garbage", lf.age_minutes("not a time", NOW_UTC) is None and lf.age_minutes(None) is None)


SCAN = {"as_of": "x", "expected_trading_day": "2026-12-07", "overall": "DEGRADED",
        "stale_domains": ["margins", "relay_coverage"],
        "domains": [
            {"domain": "revenue", "table": "mcx_daily_revenue", "latest": "2026-12-07",
             "expected": "2026-12-07", "min_acceptable": "2026-12-07", "status": "OK", "fixer": "r"},
            {"domain": "margins", "table": "mcx_margin_daily", "latest": "2026-12-01",
             "expected": "2026-12-07", "min_acceptable": "2026-12-03", "status": "STALE"},
            {"domain": "watchlist", "latest": "2026-11-01", "min_acceptable": "2026-12-03",
             "status": "INFO_STALE"},
            {"domain": "quarterly", "kind": "code", "latest_present": "Q2 FY27",
             "last_reportable": "Q2 FY27", "status": "OK"},
            {"domain": "relay_coverage", "status": "STALE", "latest": "2026-12-07",
             "message": "2026-12-07: last snapshot 19:08, close 23:55", "incomplete_days": [1, 2]},
            {"domain": "calendar", "kind": "code", "status": "OK", "latest_present": 2026, "year": 2026,
             "message": None},
        ]}


def test_compact():
    print("\n[2] freshness summary")
    c = lf.compact(SCAN)
    by = {d["domain"]: d for d in c["domains"]}
    check("keeps overall + stale list", c["overall"] == "DEGRADED" and c["stale_domains"] == ["margins", "relay_coverage"])
    check("table domain: latest vs min acceptable",
          by["margins"] == {"domain": "margins", "status": "STALE", "latest": "2026-12-01", "expected": "2026-12-03"},
          str(by["margins"]))
    check("code domain: latest_present vs last_reportable",
          by["quarterly"]["latest"] == "Q2 FY27" and by["quarterly"]["expected"] == "Q2 FY27", str(by["quarterly"]))
    check("drops the bulky fields", "incomplete_days" not in by["relay_coverage"] and "fixer" not in by["revenue"])
    r = lf.freshness_reasons(c)
    check("one reason per stale domain, INFO_ skipped", len(r) == 2, str(r))
    check("reason with dates", r[0] == "freshness: margins STALE (latest 2026-12-01, expected 2026-12-03)", r[0])
    check("reason with message", r[1] == "freshness: relay_coverage STALE: 2026-12-07: last snapshot 19:08, close 23:55", r[1])


def test_manifest_parity():
    print("\n[3] DOMAINS == manifest scan fields")
    with open(os.path.join(ROOT, ".claude", "state", "freshness-manifest.json")) as f:
        man = json.load(f)["domains"]
    pick = lambda d: {k: d[k] for k in lf.SCAN_KEYS if k in d}
    mine, theirs = [pick(d) for d in lf.DOMAINS], [pick(d) for d in man]
    check("same domains in the same order",
          [d["domain"] for d in mine] == [d["domain"] for d in theirs])
    for a, b in zip(mine, theirs):
        check(f"{a['domain']}: same scan fields", a == b, f"lib {a} vs manifest {b}")
    calls = []
    real = lf.check_calendar
    try:
        lf.check_calendar = lambda: calls.append(1) or {"status": "OK"}
        lf.scan([{"domain": "calendar", "cadence": "yearly"}])
    finally:
        lf.check_calendar = real
    check("scan() dispatches on the rule fields", calls == [1])


class _Capture:
    def __init__(self):
        self.sent = None

    def __call__(self, data, status=200, cache=None):
        self.sent = (data, status, cache)


def _call_health(path, *, now, snap_age, hb, cal=OK_CAL, scan=None, fail=None):
    import api.refresh as ar
    h = ar.handler.__new__(ar.handler)
    cap = _Capture()
    h.send_json = cap
    h.path = path
    cap_ts = (datetime.now(timezone.utc) - timedelta(minutes=snap_age)).isoformat() if snap_age is not None else None

    def fake_read(table, params="", **k):
        if fail == table:
            raise RuntimeError(f"{table} 503")
        if table == "relay_heartbeat":
            return [hb] if hb else []
        if table == "mcx_snapshots":
            return [{"captured_at": cap_ts, "trading_date": "2026-12-08", "total_rev_cr": 10.3,
                     "elapsed_min": 210}] if cap_ts else []
        raise AssertionError(table)

    saved = (ar.supabase_read, ar.now_ist, ar.calendar_status, ar.SUPABASE_ANON_KEY, lf.scan)
    ar.supabase_read, ar.now_ist = fake_read, (lambda: now)
    ar.calendar_status, ar.SUPABASE_ANON_KEY = (lambda d=None: cal), "test"
    if scan is not None:
        lf.scan = lambda domains=None: scan
    try:
        h.do_GET()
    finally:
        ar.supabase_read, ar.now_ist, ar.calendar_status, ar.SUPABASE_ANON_KEY, lf.scan = saved
    return cap.sent


def test_endpoint():
    print("\n[4] /api/refresh?health=1")
    noon = datetime(2026, 12, 8, 12, 40)
    data, status, cache = _call_health("/api/refresh?health=1", now=noon, snap_age=4, hb=GOOD_HB)
    check("healthy, empty reasons", data["healthy"] is True and data["reasons"] == [], str(data))
    check("old fields kept", all(k in data for k in ("success", "checked_at", "market_open", "calendar",
                                                     "last_snapshot", "heartbeat")), str(list(data)))
    check("snapshot age measured in UTC", 3.9 <= data["last_snapshot"]["age_min"] <= 4.2, str(data["last_snapshot"]))
    check("never cached", cache == "no-store", str(cache))
    check("no freshness without full", "freshness" not in data)

    hb = dict(GOOD_HB, status="error", last_error="watchdog exit: 5 consecutive failures")
    data, _, _ = _call_health("/api/refresh?health=1", now=noon, snap_age=4, hb=hb)
    check("heartbeat error: unhealthy with reasons", data["healthy"] is False and len(data["reasons"]) == 2, str(data))

    data, _, _ = _call_health("/api/refresh?health=1", now=noon, snap_age=4, hb=GOOD_HB, fail="relay_heartbeat")
    check("heartbeat read failure while trading: unhealthy",
          data["healthy"] is False and any("heartbeat read failed" in r for r in data["reasons"]), str(data))

    data, _, cache = _call_health("/api/refresh?health=1", now=noon, snap_age=4, hb=GOOD_HB, fail="mcx_snapshots")
    check("snapshot read failure: success false, reason, no-store",
          data["success"] is False and data["healthy"] is False and data["reasons"] and cache == "no-store", str(data))

    data, _, _ = _call_health("/api/refresh?health=1&full=1", now=noon, snap_age=4, hb=GOOD_HB, scan=SCAN)
    check("full=1: freshness summary attached", data["freshness"]["overall"] == "DEGRADED", str(data.get("freshness")))
    check("full=1: stale domains unhealthy", data["healthy"] is False and len(data["reasons"]) == 2, str(data["reasons"]))
    ok_scan = dict(SCAN, overall="OK", stale_domains=[])
    data, _, _ = _call_health("/api/refresh?health=1&full=1", now=noon, snap_age=4, hb=GOOD_HB, scan=ok_scan)
    check("full=1, all fresh: healthy", data["healthy"] is True and data["reasons"] == [], str(data))
    data, _, _ = _call_health("/api/refresh?health=1&full=0", now=noon, snap_age=4, hb=GOOD_HB, scan=SCAN)
    check("full=0: no scan", "freshness" not in data and data["healthy"] is True)
    sat = datetime(2026, 12, 12, 10, 0)
    data, _, _ = _call_health("/api/refresh?health=1&full=1", now=sat, snap_age=2000, hb=hb, scan=ok_scan)
    check("Saturday full check: relay ignored, fresh data healthy",
          data["market_open"] is False and data["healthy"] is True, str(data))


# ── scripts/health_monitor.py ───────────────────────────────────────────────

class FakeGH:
    def __init__(self, issue=None, last=None):
        self.issue, self.calls, self.last = issue, [], last

    def last_trigger(self):
        if isinstance(self.last, Exception):
            raise self.last
        return self.last

    def open_issue(self):
        return self.issue

    def ensure_label(self):
        self.calls.append(("label",))

    def create(self, body):
        self.calls.append(("create", body))
        self.issue = {"number": 7, "body": body}

    def edit(self, number, body):
        self.calls.append(("edit", number, body))
        self.issue = {"number": number, "body": body}

    def comment(self, number, body):
        self.calls.append(("comment", number, body))

    def close(self, number, body):
        self.calls.append(("close", number, body))
        self.issue = None


def _fetcher(payload, err=None, seen=None):
    def f(url):
        if seen is not None:
            seen.append(url)
        return payload, err
    return f


HEALTHY_OPEN = {"success": True, "healthy": True, "reasons": [], "market_open": True}
HEALTHY_CLOSED = {"success": True, "healthy": True, "reasons": [], "market_open": False}
RELAY_BAD = {"success": True, "healthy": False, "market_open": True,
             "reasons": ["relay: latest snapshot is 75 min old (limit 30 while MCX trades)"]}


def test_monitor_fetch():
    print("\n[5] health_monitor.fetch: one retry")

    class Resp(io.BytesIO):
        status = 200
        def __enter__(self): return self
        def __exit__(self, *a): return False

    tries, sleeps = [], []
    def flaky(req, timeout):
        tries.append(req.full_url)
        if len(tries) == 1:
            raise OSError("connection reset")
        return Resp(json.dumps(HEALTHY_OPEN).encode())
    js, err = hm.fetch("https://x/api/refresh?health=1", opener=flaky, sleep=sleeps.append)
    check("second try succeeds", js == HEALTHY_OPEN and err is None and len(tries) == 2 and sleeps == [20])

    tries.clear()
    def down(req, timeout):
        tries.append(1)
        raise OSError("Name or service not known")
    js, err = hm.fetch("https://bad.invalid/", opener=down, sleep=lambda s: None)
    check("two failures: error, no payload", js is None and "Name or service" in err and len(tries) == 2, str(err))
    js, err = hm.fetch("https://x/", opener=lambda r, timeout: Resp(b"<html>"), sleep=lambda s: None)
    check("non-JSON body is a failure", js is None and err.startswith("non-JSON"), str(err))

    check("with_full adds &full=1", hm.with_full("https://x/a?health=1", True) == "https://x/a?health=1&full=1")
    check("with_full idempotent", hm.with_full("https://x/a?health=1&full=1", True) == "https://x/a?health=1&full=1")
    check("with_full off", hm.with_full("https://x/a?health=1", False) == "https://x/a?health=1")


def test_monitor_issue_flow():
    print("\n[6] health_monitor.run: one issue, opened, updated, closed")
    log = lambda *a: None
    URL = hm.DEFAULT_URL

    gh = FakeGH()
    hm.run(URL, False, gh, fetch_fn=_fetcher(HEALTHY_OPEN), log=log)
    check("healthy, no issue: nothing done", gh.calls == [])

    hm.run(URL, False, gh, fetch_fn=_fetcher(RELAY_BAD), log=log)
    check("relay down: label ensured + issue opened",
          [c[0] for c in gh.calls] == ["label", "create"] and "75 min old" in gh.calls[1][1], str(gh.calls))
    check("state recorded in the body", hm.parse_state(gh.issue["body"]) == {"relay": RELAY_BAD["reasons"]})

    gh.calls.clear()
    worse = dict(RELAY_BAD, reasons=["relay: latest snapshot is 105 min old (limit 30 while MCX trades)"])
    hm.run(URL, False, gh, fetch_fn=_fetcher(worse), log=log)
    check("still down: body edited, no comment (same kind)",
          [c[0] for c in gh.calls] == ["edit"] and "105 min" in gh.calls[0][2], str(gh.calls))

    gh.calls.clear()
    hm.run(URL, False, gh, fetch_fn=_fetcher(HEALTHY_CLOSED), log=log)
    check("market closed: relay not judged, issue stays open",
          gh.calls == [("edit", 7, gh.issue["body"])] and "relay" in hm.parse_state(gh.issue["body"]), str(gh.calls))

    gh.calls.clear()
    hm.run(URL, False, gh, fetch_fn=_fetcher(None, "HTTP 504"), log=log)
    check("endpoint fails too: comment on the new kind",
          [c[0] for c in gh.calls] == ["edit", "comment"] and "HTTP 504" in gh.calls[1][2], str(gh.calls))
    check("both kinds kept", set(hm.parse_state(gh.issue["body"])) == {"relay", "endpoint"})

    gh.calls.clear()
    hm.run(URL, False, gh, fetch_fn=_fetcher(HEALTHY_OPEN), log=log)
    check("healthy while trading: commented + closed",
          [c[0] for c in gh.calls] == ["close"] and gh.issue is None, str(gh.calls))


def test_monitor_freshness_flow():
    print("\n[7] health_monitor.run: the daily full check")
    log = lambda *a: None
    URL = hm.DEFAULT_URL
    stale = {"success": True, "healthy": False, "market_open": False, "freshness": {"overall": "DEGRADED"},
             "reasons": ["freshness: margins STALE (latest 2026-12-01, expected 2026-12-03)"]}
    gh, seen = FakeGH(), []
    hm.run(URL, True, gh, fetch_fn=_fetcher(stale, seen=seen), log=log)
    check("full check asks for &full=1", seen == [URL + "&full=1"], str(seen))
    check("stale data: issue opened", gh.issue and "margins STALE" in gh.issue["body"])

    gh.calls.clear(); seen.clear()
    plain_ok = dict(HEALTHY_OPEN)   # a 30-min check that did not scan freshness
    hm.run(URL, False, gh, fetch_fn=_fetcher(plain_ok, seen=seen), log=log)
    check("open freshness issue: the 30-min check runs full", seen == [URL + "&full=1"], str(seen))
    check("payload without freshness: not judged, issue stays", gh.issue is not None and
          not any(c[0] == "close" for c in gh.calls), str(gh.calls))

    gh.calls.clear()
    fresh = dict(HEALTHY_CLOSED, freshness={"overall": "OK"})
    hm.run(URL, False, gh, fetch_fn=_fetcher(fresh), log=log)
    check("data fixed: closed even outside market hours", gh.issue is None and gh.calls[-1][0] == "close", str(gh.calls))

    gh = FakeGH()
    cal = {"success": True, "healthy": False, "market_open": False,
           "reasons": ["calendar: 2027 holiday calendar not loaded"]}
    hm.run(URL, False, gh, fetch_fn=_fetcher(cal), log=log)
    check("STALE calendar alerts outside market hours too", gh.issue and "2027" in gh.issue["body"])

    gh = FakeGH()
    hm.run(URL, False, gh, fetch_fn=_fetcher({"success": False, "healthy": False, "error": "Supabase 503",
                                              "reasons": ["health check failed: Supabase 503"]}), log=log)
    check("success=false: endpoint alert", hm.parse_state(gh.issue["body"]) == {"endpoint": ["endpoint: Supabase 503"]},
          gh.issue and gh.issue["body"])

    gh = FakeGH()
    rc = hm.run(URL, False, gh, fetch_fn=_fetcher(RELAY_BAD), dry=True, log=log)
    check("dry run: no gh writes", gh.calls == [] and rc == 1)

    calls = []
    class P:
        returncode, stdout, stderr = 0, "[]", ""
    real = hm.GH(repo="o/r", run=lambda cmd, **k: calls.append(cmd) or P())
    real.open_issue()
    check("gh issue list is scoped to the repo and label",
          calls[0][:3] == ["gh", "issue", "list"] and "health-alert" in calls[0] and calls[0][-2:] == ["--repo", "o/r"],
          str(calls))


def test_monitor_trigger():
    print("\n[8] the Supabase trigger")
    URL, logs = hm.DEFAULT_URL, []
    ago = lambda now, m: now - timedelta(minutes=m)
    noon = NOW_UTC                                                  # Tue 12:40 IST
    utc = lambda *a: datetime(*a, tzinfo=timezone.utc)

    check("recent run: judged, fine", hm.judge_trigger(ago(noon, 40), noon) == (True, None))
    on, why = hm.judge_trigger(ago(noon, 130), noon)
    check("late on a weekday: a reason, of its own kind", on and hm.kind_of(why) == "trigger" and "Vault" in why, str(why))
    check("never seen: not judged", hm.judge_trigger(None, noon) == (False, None))
    before, after = utc(2026, 12, 8, 5, 44), utc(2026, 12, 8, 5, 45)   # 11:14 / 11:15 IST
    check("overnight gap not judged before 11:15 IST", hm.judge_trigger(utc(2026, 12, 7, 18, 45), before) == (False, None))
    check("judged from 11:15 IST", hm.judge_trigger(utc(2026, 12, 7, 18, 45), after)[1] is not None)
    check("11:15 with only the 09:30 run: late", hm.judge_trigger(utc(2026, 12, 8, 4, 0), after)[1] is not None)
    check("not judged after midnight IST or at the weekend",
          hm.judge_trigger(ago(noon, 9000), utc(2026, 12, 8, 18, 31)) == (False, None)
          and hm.judge_trigger(ago(noon, 9000), utc(2026, 12, 12, 7, 0)) == (False, None))

    def run(gh, now, payload=HEALTHY_OPEN, err=None):
        gh.calls.clear()
        hm.run(URL, False, gh, fetch_fn=_fetcher(payload, err), now=now, log=logs.append)
        return [c[0] for c in gh.calls]

    gh = FakeGH(last=ago(noon, 130))
    check("late: alert opened", run(gh, noon) == ["label", "create"] and set(hm.parse_state(gh.issue["body"])) == {"trigger"})
    gh.last = ago(noon, 9000)
    check("still open overnight, when it cannot be judged",
          run(gh, utc(2026, 12, 8, 19, 0), HEALTHY_CLOSED) == ["edit"] and gh.issue is not None)
    now = utc(2026, 12, 9, 3, 45)                                   # the daily 09:15 IST run
    gh.last = ago(now, 0)
    check("Supabase starts a run again: closed, whatever the hour", run(gh, now, HEALTHY_CLOSED) == ["close"] and gh.issue is None)

    gh = FakeGH(last=ago(noon, 130))
    run(gh, noon, None, "HTTP 504")
    check("endpoint down and trigger late: both recorded", set(hm.parse_state(gh.issue["body"])) == {"endpoint", "trigger"})
    gh = FakeGH(last=RuntimeError("gh api: HTTP 403"))
    check("GitHub's run list unreadable: the health check still works",
          run(gh, noon, RELAY_BAD) == ["label", "create"] and set(hm.parse_state(gh.issue["body"])) == {"relay"}
          and any("trigger not judged" in s for s in logs))

    calls = []
    class P:
        returncode, stderr = 0, ""
        stdout = json.dumps({"workflow_runs": [
            {"display_title": "health-monitor", "created_at": "2026-12-08T07:00:00Z"},
            {"display_title": hm.TRIGGER_RUN, "created_at": "2026-12-08T06:30:09Z"},
            {"display_title": hm.TRIGGER_RUN, "created_at": "2026-12-08T06:00:08Z"}]})
    real = hm.GH(repo="o/r", run=lambda cmd, **k: calls.append(cmd) or P())
    check("the newest Supabase run, not a run started by hand", real.last_trigger() == utc(2026, 12, 8, 6, 30, 9))
    check("gh api takes no --repo", calls[0][:2] == ["gh", "api"] and "--repo" not in calls[0]
          and "repos/o/r/actions/workflows/health-monitor.yml/runs" in calls[0][2], str(calls))
    P.stdout = '{"workflow_runs": []}'
    check("no such run: None", real.last_trigger() is None)

    yml = open(os.path.join(ROOT, ".github", "workflows", "health-monitor.yml")).read()
    sql = open(os.path.join(ROOT, "scripts", "sql", "create_health_trigger.sql")).read()
    source = hm.TRIGGER_RUN[len("health-monitor ("):-1]
    check("run name, SQL and script agree", "format('health-monitor ({0})', inputs.source)" in yml
          and f"'source', '{source}'" in sql and f"/workflows/{hm.WORKFLOW}/dispatches" in sql)
    check("Supabase's times are the workflow's", all(yml.count(f'"{c}"') == 1 and sql.count(f"'{c}'") == 1
          for c in ("0,30 4-18 * * 1-5", "45 18 * * 1-5", "45 3 * * *")))


if __name__ == "__main__":
    test_relay_verdict()
    test_compact()
    test_manifest_parity()
    test_endpoint()
    test_monitor_fetch()
    test_monitor_issue_flow()
    test_monitor_freshness_flow()
    test_monitor_trigger()
    if FAILED:
        print(f"\n{len(FAILED)} FAILED: {FAILED}")
        sys.exit(1)
    print("\nAll tests passed.")
