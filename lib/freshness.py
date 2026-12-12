"""
Data freshness per domain (read-only), and the relay health verdict.

Shared by scripts/freshness_scan.py (the local scan, the freshness-scanner
agent, /freshness-check, the 09:00 alert) and api/refresh.py ?health=1
(`&full=1` adds the compact freshness summary; the off-machine GitHub Actions
monitor polls it). Writes nothing.

The scan rules are DOMAINS below. .claude/state/freshness-manifest.json holds
the same rules plus the fixer agents and notes; .claude/ is not deployed, so
Vercel scans from DOMAINS. scripts/test_health_monitor.py fails when the two
disagree on any scan field.
The frontend's "data to <date>" labels mirror grace_days in MCX.fresh.GRACE
(assets/js/core.js); scripts/test_core_js.js fails when they disagree.
"""
from datetime import datetime, timedelta, timezone

from lib.mcx_config import (
    now_ist, is_trading_day, is_market_open, session_end, session_shape, supabase_read,
    SESSION_START, ADAPTIVE_CLOSE_TOLERANCE_MIN, fmt_ist_minutes,
)

# Scan rules: the fields of the manifest that the scan reads, nothing else.
DOMAINS = [
    {"domain": "revenue", "table": "mcx_daily_revenue", "date_col": "trading_date", "grace_days": 0},
    {"domain": "share_price", "table": "mcx_share_price", "date_col": "trading_date", "grace_days": 1},
    {"domain": "valuation", "table": "mcx_valuation", "date_col": "trading_date", "grace_days": 1},
    {"domain": "models", "table": "mcx_model_signals", "date_col": "trading_date", "grace_days": 1},
    {"domain": "momentum", "table": "mcx_momentum_signals", "date_col": "trading_date", "grace_days": 1},
    {"domain": "commodity", "table": "mcx_commodity_daily", "date_col": "trading_date", "grace_days": 1},
    {"domain": "commodity_signals", "table": "mcx_commodity_signals", "date_col": "trading_date", "grace_days": 1},
    {"domain": "icomdex", "table": "mcx_icomdex_daily", "date_col": "trading_date", "grace_days": 2},
    {"domain": "margins", "table": "mcx_margin_daily", "date_col": "snapshot_date", "grace_days": 2},
    {"domain": "oi", "table": "mcx_oi_participants", "date_col": "report_date", "grace_days": 1},
    {"domain": "nse_commodity", "table": "nse_commodity_daily", "date_col": "trading_date", "grace_days": 2,
     "monitor": False},
    {"domain": "quarterly", "cadence": "quarterly", "report_lag_days": 45},
    {"domain": "relay_coverage", "table": "mcx_snapshots", "cadence": "session", "lookback_days": 5},
    {"domain": "calendar", "cadence": "yearly"},
]
# The keys above, compared with the manifest by the test.
SCAN_KEYS = ("domain", "table", "date_col", "grace_days", "monitor", "cadence",
             "report_lag_days", "lookback_days")


def expected_trading_day(ref=None):
    """Latest COMPLETED trading day. Today counts only after the session close
    (23:30 IST, or 23:55 while the US is on standard time); otherwise walk back
    to the previous trading day."""
    d = ref or now_ist()
    today = d.date()
    complete_today = is_trading_day(today) and d.hour * 60 + d.minute >= session_end(today)
    cur = today if complete_today else today - timedelta(days=1)
    while not is_trading_day(cur):
        cur -= timedelta(days=1)
    return cur


def minus_trading_days(d, n):
    cur = d
    while n > 0:
        cur -= timedelta(days=1)
        if is_trading_day(cur):
            n -= 1
    return cur


def max_date(table, date_col):
    try:
        rows = supabase_read(table, f"?select={date_col}&order={date_col}.desc&limit=1")
        return rows[0][date_col] if rows else None
    except Exception as e:
        return f"ERROR: {str(e)[:80]}"


def check_quarterly(report_lag_days):
    """STALE when the most recently reportable fiscal quarter is missing from
    QUARTERLY_ACTUALS (a quarter is 'reportable' report_lag_days after it ends)."""
    try:
        from datetime import date
        from api.quarterly import QUARTERLY_ACTUALS
        probe = now_ist().date() - timedelta(days=report_lag_days)
        have = {a["quarter"] for a in QUARTERLY_ACTUALS}
        y = probe.year
        # Quarter ends (Mar 31, Jun 30, Sep 30, Dec 31) and their FY labels;
        # the last one that ended on or before `probe` is the one we should have.
        ends = [(date(y, 3, 31), f"Q4 FY{str(y)[-2:]}"),
                (date(y, 6, 30), f"Q1 FY{str(y+1)[-2:]}"),
                (date(y, 9, 30), f"Q2 FY{str(y+1)[-2:]}"),
                (date(y, 12, 31), f"Q3 FY{str(y+1)[-2:]}"),
                (date(y - 1, 12, 31), f"Q3 FY{str(y)[-2:]}")]
        past = sorted((e, lbl) for e, lbl in ends if e <= probe)
        last_reportable = past[-1][1] if past else None
        latest_have = QUARTERLY_ACTUALS[-1]["quarter"] if QUARTERLY_ACTUALS else None
        stale = last_reportable is not None and last_reportable not in have
        return {"latest_present": latest_have, "last_reportable": last_reportable,
                "status": "STALE" if stale else "OK"}
    except Exception as e:
        return {"status": "ERROR", "error": str(e)[:100]}


def check_calendar():
    """MCX holiday calendar coverage (lib.mcx_config.calendar_status). STALE
    when the running year is not loaded (holidays count as trading days, so
    every expected-day computation above is wrong too); DUE in the weeks before
    1 Jan when next year's circular hasn't been entered. Both count as stale:
    there is no fixer, a human adds the dates from MCX's circular."""
    try:
        from lib.mcx_config import calendar_status
        st = calendar_status()
        return {"status": st["status"], "latest_present": max(st["covered_years"], default=None),
                "year": st["year"], "days_to_rollover": st["days_to_rollover"],
                "message": st["message"]}
    except Exception as e:
        return {"status": "ERROR", "error": str(e)[:100]}


def check_relay_coverage(lookback_days=5):
    """STALE when the expected trading day's snapshots stop before that day's
    close (or are missing): the relay was down or ran wrong session hours.
    2-16 Nov 2026 all ended at 23:30 because the production checkout ran
    pre-23:55 code; nothing flagged it, and every winter day was then unusable
    for the intraday curves. The last `lookback_days` trading days are listed
    for context; only the expected day decides the status, so one bad night
    alerts once. No fixer: a past session's snapshots cannot be recovered
    (revenue still is, by daily_verify); a human checks the relay."""
    try:
        exp = expected_trading_day()
        days, cur = [], exp
        while len(days) < lookback_days:
            if is_trading_day(cur):
                days.append(cur)
            cur -= timedelta(days=1)
        incomplete, latest_last = [], None
        for i, d in enumerate(days):
            iso = d.strftime("%Y-%m-%d")
            rows = supabase_read("mcx_snapshots", f"?select=elapsed_min&trading_date=eq.{iso}"
                                                  f"&order=elapsed_min.desc&limit=1")
            last = rows[0]["elapsed_min"] if rows else None
            # The day's own close (part days included); elapsed counts from 09:00.
            close = session_shape(d)["end"]
            last_lbl = fmt_ist_minutes(SESSION_START + last) if last is not None else None
            if i == 0:
                latest_last = last_lbl
            if last is None or last < close - SESSION_START - ADAPTIVE_CLOSE_TOLERANCE_MIN:
                incomplete.append({"date": iso, "last_snapshot": last_lbl, "close": fmt_ist_minutes(close)})
        stale = bool(incomplete) and incomplete[0]["date"] == days[0].strftime("%Y-%m-%d")
        msg = (f"{days[0]}: last snapshot {latest_last or 'none'}, close "
               f"{fmt_ist_minutes(session_shape(days[0])['end'])}") if stale else ""
        return {"status": "STALE" if stale else "OK", "latest": days[0].strftime("%Y-%m-%d"),
                "last_snapshot": latest_last, "incomplete_days": incomplete, "message": msg}
    except Exception as e:
        return {"status": "ERROR", "error": str(e)[:100]}


def scan(domains=None):
    """Freshness of every domain. `domains`: the manifest's list (extra keys
    such as fixer and depends_on are carried into the result), else DOMAINS."""
    domains = DOMAINS if domains is None else domains
    exp = expected_trading_day()
    exp_iso = exp.strftime("%Y-%m-%d")
    out = {"as_of": now_ist().strftime("%Y-%m-%dT%H:%M:%S%z"),
           "expected_trading_day": exp_iso, "domains": []}
    stale = []
    for dom in domains:
        name = dom["domain"]
        if dom.get("cadence") == "yearly":
            c = check_calendar()
            out["domains"].append({"domain": name, "kind": "code", **c, "fixer": dom.get("fixer")})
            if c.get("status") != "OK":
                stale.append(name)
            continue
        if dom.get("cadence") == "session":
            c = check_relay_coverage(dom.get("lookback_days", 5))
            out["domains"].append({"domain": name, "table": dom.get("table"), **c, "fixer": dom.get("fixer")})
            if c.get("status") != "OK":
                stale.append(name)
            continue
        if dom.get("source", "").startswith("code") or dom.get("cadence") == "quarterly":
            q = check_quarterly(dom.get("report_lag_days", 45))
            entry = {"domain": name, "kind": "code", **q, "fixer": dom.get("fixer")}
            if q.get("status") == "STALE":
                stale.append(name)
            out["domains"].append(entry)
            continue
        grace = dom.get("grace_days", 0)
        min_ok = minus_trading_days(exp, grace).strftime("%Y-%m-%d")
        latest = max_date(dom["table"], dom["date_col"])
        if isinstance(latest, str) and latest.startswith("ERROR"):
            status = "ERROR"
        elif latest is None:
            status = "EMPTY"
        elif latest >= min_ok:
            status = "OK"
        else:
            status = "STALE"
        monitored = dom.get("monitor", True)
        if not monitored and status != "OK":
            status = f"INFO_{status}"  # unmonitored domain: report, never alert
        entry = {"domain": name, "table": dom["table"], "latest": latest,
                 "expected": exp_iso, "min_acceptable": min_ok, "grace_days": grace,
                 "status": status, "fixer": dom.get("fixer"),
                 "depends_on": dom.get("depends_on", [])}
        if monitored and status in ("STALE", "EMPTY", "ERROR"):
            stale.append(name)
        out["domains"].append(entry)
    out["stale_domains"] = stale
    out["overall"] = "OK" if not stale else "DEGRADED"
    return out


def compact(result):
    """A scan() result cut to what an alert needs: per domain the latest date,
    `expected` (for a table, the oldest date that still counts as fresh: the
    expected trading day less the domain's grace days; for quarterly the last
    reportable quarter; for the calendar the running year) and the status,
    plus the message when there is one."""
    doms = []
    for d in result.get("domains", []):
        e = {"domain": d["domain"], "status": d.get("status"),
             "latest": d.get("latest") or d.get("latest_present")}
        exp = d.get("min_acceptable") or d.get("last_reportable") or d.get("year")
        if exp is not None:
            e["expected"] = exp
        msg = d.get("message") or d.get("error")
        if msg:
            e["message"] = msg
        doms.append(e)
    return {"expected_trading_day": result.get("expected_trading_day"),
            "overall": result.get("overall"), "stale_domains": result.get("stale_domains", []),
            "domains": doms}


def freshness_reasons(summary):
    """One line per stale domain of a compact() summary, for `reasons`."""
    out = []
    stale = set(summary.get("stale_domains") or [])
    for d in summary.get("domains", []):
        if d["domain"] not in stale:
            continue
        line = f"freshness: {d['domain']} {d.get('status')}"
        if d.get("message"):
            line += f": {d['message']}"
        else:
            line += f" (latest {d.get('latest') or 'none'}, expected {d.get('expected') or '?'})"
        out.append(line)
    return out


# ── Relay health (api/refresh.py ?health=1) ─────────────────────────────────

# The latest snapshot may be at most this old while MCX trades. The relay
# writes one every 15 min; two missed cycles is an outage.
SNAPSHOT_MAX_AGE_MIN = 30
# Heartbeat statuses that mean the relay itself reported a failure.
HEARTBEAT_ERROR_STATUSES = {"error"}


def age_minutes(ts, now_utc=None):
    """Minutes since an ISO timestamp (any offset), or None."""
    if not ts:
        return None
    try:
        t = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except ValueError:
        return None
    if t.tzinfo is None:   # a naive stamp is IST wall clock
        t = t.replace(tzinfo=timezone(timedelta(hours=5, minutes=30)))
    now_utc = now_utc or datetime.now(timezone.utc)
    return round((now_utc - t.astimezone(timezone.utc)).total_seconds() / 60, 1)


def relay_verdict(t_ist, snap_age_min, heartbeat, calendar, now_utc=None):
    """(market_open, healthy, reasons) for the relay at IST wall clock t_ist.

    While MCX trades: the latest snapshot must be under SNAPSHOT_MAX_AGE_MIN
    old (not checked in the first SNAPSHOT_MAX_AGE_MIN of a session, before the
    relay has had two cycles: 09:00, or 17:00 on a morning-closed day), and the
    heartbeat must exist, not carry an error status and have no last_error.
    The relay clears last_error on every good beat, so a set one is current.
    At any time: a STALE holiday calendar (holidays would count as trading
    days, so every session and projection is wrong)."""
    reasons = []
    market_open = is_market_open(t_ist)
    if market_open:
        start = session_shape(t_ist)["start"]
        into_session = t_ist.hour * 60 + t_ist.minute - start
        if into_session >= SNAPSHOT_MAX_AGE_MIN:
            if snap_age_min is None:
                reasons.append("relay: no snapshot found")
            elif snap_age_min >= SNAPSHOT_MAX_AGE_MIN:
                reasons.append(f"relay: latest snapshot is {snap_age_min:g} min old "
                               f"(limit {SNAPSHOT_MAX_AGE_MIN} while MCX trades)")
        if not heartbeat:
            reasons.append("relay: no heartbeat row")
        else:
            hb_age = age_minutes(heartbeat.get("heartbeat_at"), now_utc)
            when = f", {hb_age:g} min ago" if hb_age is not None else ""
            status = heartbeat.get("status")
            if status in HEARTBEAT_ERROR_STATUSES:
                reasons.append(f"relay: heartbeat status '{status}'{when}")
            if heartbeat.get("last_error"):
                reasons.append(f"relay: last_error: {str(heartbeat['last_error'])[:200]}")
    if (calendar or {}).get("status") == "STALE":
        reasons.append(f"calendar: {calendar.get('message') or 'STALE'}")
    return market_open, not reasons, reasons
