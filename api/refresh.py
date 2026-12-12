"""
/api/refresh — the latest live snapshot, read from Supabase.

The local relay (scripts/mcx_relay.py) fetches MCX every 15 minutes and writes
mcx_snapshots; this endpoint only reads it and enriches it for the frontend
(share of the session gone, projection band, booked/projected revenue by
segment). ?health=1 reports relay health (snapshot age, heartbeat status and
last_error, calendar) as `healthy` + `reasons`; &full=1 adds data freshness
per domain (lib/freshness.py). Polled off-machine by
.github/workflows/health-monitor.yml.

GET only. The old POST path, which asked Vercel to fetch MCX itself and upsert
the snapshot, was removed: MCX's Akamai blocks cloud IPs, so it only added
12-30 s to every manual refresh before the frontend fell back to GET.
"""
from lib.api_handler import JSONHandler, CACHE_SNAPSHOT
from lib.mcx_config import (
    session_shape, traded_minutes, DAY_DESCRIPTION,
    get_day_type, project_full_day, calc_revenue, now_ist,
    SUPABASE_ANON_KEY, supabase_read, calendar_status, MCX_HOLIDAYS,
)
from datetime import timedelta

# What GET serves: the fields the frontend reads (shell.js: timestamp, proj_rev_cr,
# session_closed; today.js: the rest; value.js: proj_rev_cr). The snapshot row's
# other columns (stored revenue / projection in ₹ Cr, confidence, uncertainty,
# data_source, ...) and the old band (rev_low / rev_high) were sent and never read.
# Today's likely range comes from view=home (lib/home_view.py), not from here.
SERVED_KEYS = (
    "success", "timestamp", "trading_date", "session_closed", "elapsed_min",
    "elapsed_pct", "range_min", "day_type", "day_description",
    "fut_notl_cr", "opt_notl_cr", "opt_prem_cr", "active_futures", "active_options",
    "top_futures", "top_options",
    "booked_fut_rev_cr", "booked_opt_rev_cr", "booked_rev_cr",
    "proj_fut_rev_cr", "proj_opt_rev_cr", "proj_rev_cr", "opening_artifact",
    "mcx_holidays",
)

# The frontend's freshness labels ("data to 8 Dec", amber when behind: MCX.fresh in
# assets/js/core.js) count trading days like lib/freshness.py; this gives them MCX's
# full-day closures around today, from lib/calendar.py, on every GET answer.
HOLIDAYS_BACK_DAYS, HOLIDAYS_AHEAD_DAYS = 120, 14


def recent_holidays(today):
    """MCX full-day closures from HOLIDAYS_BACK_DAYS before `today` (a date) to
    HOLIDAYS_AHEAD_DAYS after it, as sorted 'YYYY-MM-DD' strings."""
    lo = (today - timedelta(days=HOLIDAYS_BACK_DAYS)).isoformat()
    hi = (today + timedelta(days=HOLIDAYS_AHEAD_DAYS)).isoformat()
    return sorted(d for d in MCX_HOLIDAYS if lo <= d <= hi)


def _revenue_fields(fut_notl, opt_prem, proj_fut, proj_opt):
    """Revenue booked so far and projected for the day, ₹ Cr, split by segment."""
    bf, bo, _, _ = calc_revenue(fut_notl or 0, opt_prem or 0)
    pf, po, _, _ = calc_revenue(proj_fut or 0, proj_opt or 0)
    return {
        "booked_fut_rev_cr": round(bf, 4), "booked_opt_rev_cr": round(bo, 4), "booked_rev_cr": round(bf + bo, 4),
        "proj_fut_rev_cr": round(pf, 4), "proj_opt_rev_cr": round(po, 4), "proj_rev_cr": round(pf + po, 4),
    }


class handler(JSONHandler):

    def _health_check(self, full=False):
        """Relay health for the off-machine monitor (.github/workflows/
        health-monitor.yml) and the header. `healthy` is lib.freshness.
        relay_verdict: while MCX trades, a snapshot under 30 min old and a
        heartbeat with no error status or last_error; at any time, a loaded
        holiday calendar. `reasons` lists each failed check. full=True adds
        `freshness` (per domain: latest vs expected, status) and folds its
        stale domains into `healthy` and `reasons`. Never cached."""
        from lib.freshness import relay_verdict, age_minutes
        try:
            t = now_ist()

            heartbeat, hb_error = None, None
            try:
                # Skip daily_verify's run-status row (relay_id 'daily_verify'), which
                # shares the table: it is not the relay.
                hb = supabase_read("relay_heartbeat",
                                   "?relay_id=neq.daily_verify&order=heartbeat_at.desc&limit=1")
                if hb:
                    heartbeat = hb[0]
            except Exception as e:
                hb_error = str(e)[:120]

            snaps = supabase_read("mcx_snapshots", "?order=captured_at.desc&limit=1")
            snap = snaps[0] if snaps else None
            # age_minutes works in UTC: now_ist() is a naive IST wall clock, and
            # astimezone() would read it in the host's zone (UTC on Vercel).
            snap_age_min = age_minutes(snap.get("captured_at")) if snap else None

            cal = calendar_status(t.date())
            is_market_hours, alive, reasons = relay_verdict(t, snap_age_min, heartbeat, cal)
            if hb_error and is_market_hours:
                reasons.append(f"relay: heartbeat read failed: {hb_error}")
                alive = False

            result = {
                "success": True,
                "healthy": alive,
                "reasons": reasons,
                "checked_at": t.strftime("%Y-%m-%dT%H:%M:%S+05:30"),
                "market_open": is_market_hours,
                "calendar": cal,
                "last_snapshot": {
                    "captured_at": snap.get("captured_at") if snap else None,
                    "trading_date": snap.get("trading_date") if snap else None,
                    "total_rev_cr": snap.get("total_rev_cr") if snap else None,
                    "elapsed_min": snap.get("elapsed_min") if snap else None,
                    "age_min": snap_age_min,
                },
            }
            if heartbeat:
                result["heartbeat"] = heartbeat

            if full:
                from lib.freshness import scan, compact, freshness_reasons
                summary = compact(scan())
                result["freshness"] = summary
                fresh_reasons = freshness_reasons(summary)
                if fresh_reasons:
                    result["reasons"] = reasons + fresh_reasons
                    result["healthy"] = False

            self.send_json(result, cache="no-store")
        except Exception as e:
            self.send_json({"success": False, "healthy": False,
                            "reasons": [f"health check failed: {str(e)[:200]}"],
                            "error": str(e)[:200]}, cache="no-store")

    def do_GET(self):
        """F-08: Read latest snapshot from Supabase and enrich for frontend.
        ?health=1 — relay health check (heartbeat + snapshot age);
        &full=1 adds the per-domain data freshness summary."""
        if not SUPABASE_ANON_KEY:
            self.send_json({"success": False, "error": "Supabase not configured"})
            return

        # ── Health check endpoint ─────────────────────────────────────────
        from urllib.parse import urlparse, parse_qs
        qs = parse_qs(urlparse(self.path).query)
        if "health" in qs:
            return self._health_check(full=qs.get("full", ["0"])[0] not in ("", "0", "false"))

        try:
            holidays = recent_holidays(now_ist().date())
            today = now_ist().strftime("%Y-%m-%d")
            # Fetch the top 2 latest rows (by elapsed_min) so we can fall back
            # past a known "stale opening cumulative" artifact (see clamp below).
            rows = supabase_read(
                "mcx_snapshots",
                f"?trading_date=eq.{today}&order=elapsed_min.desc&limit=2"
            )
            if rows:
                row = rows[0]
                # ── Opening-artifact clamp ──────────────────────────────────
                # Early in the session MCX occasionally reports a stale, oversized
                # cumulative value (carry-over from the prior session). Symptom:
                # a very low elapsed_min paired with an implausibly high total_rev_cr
                # (full days are ~8-14 Cr). If the latest row looks like this, fall
                # back to the next-highest-elapsed_min row for the day if one exists;
                # otherwise serve it but flag it so the frontend won't trust the projection.
                opening_artifact = False
                try:
                    _traded = traded_minutes(row.get("elapsed_min") or 0, today)
                    _total = row.get("total_rev_cr") or 0
                    if _traded <= 20 and _total > 30:
                        if len(rows) > 1:
                            # Use the previous good snapshot for the day.
                            row = rows[1]
                        else:
                            # Only one snapshot exists — serve it but mark untrusted.
                            opening_artifact = True
                except Exception:
                    pass  # Never let the clamp crash the serve path.
                result = {
                    "success": True,
                    "timestamp": row.get("captured_at", ""),
                    **{k: row[k] for k in row if k not in ("id", "captured_at")},
                }
                # Enrich with computed fields the frontend expects
                elapsed = result.get("elapsed_min") or 0
                total_min = session_shape(today)["total"]
                traded = traded_minutes(elapsed, today)
                result["elapsed_pct"] = round(traded / total_min * 100, 1) if total_min > 0 else 0
                result["range_min"] = traded   # see process_market_data

                fut_n = result.get("fut_notl_cr") or 0
                opt_p = result.get("opt_prem_cr") or 0

                day_type = result.get("day_type") or get_day_type(now_ist())
                result["day_type"] = day_type
                result["day_description"] = DAY_DESCRIPTION.get(day_type, "")

                # The relay stores the projection; project here only if a row lacks it
                proj_fut, proj_opt = result.get("proj_fut_cr"), result.get("proj_opt_cr")
                if proj_fut is None or proj_opt is None:
                    pf, po, _ = project_full_day(fut_n, opt_p, elapsed, day_type, trading_date=today)
                    proj_fut, proj_opt = round(pf, 2), round(po, 2)   # as stored by the relay
                result.update(_revenue_fields(fut_n, opt_p, proj_fut, proj_opt))

                # Surface the opening-artifact flag so the frontend doesn't
                # trust the projection derived from a stale opening cumulative.
                if opening_artifact:
                    result["opening_artifact"] = True
                result["mcx_holidays"] = holidays

                result = {k: result[k] for k in SERVED_KEYS if k in result}
                self.send_json(result, cache=CACHE_SNAPSHOT)
            else:
                # No snapshot today: a weekend, a holiday, before the open, or the relay
                # has not reported (shell.js words it for the reader by the market's hours).
                self.send_json({"success": False, "error": "No live snapshot for today yet",
                                "mcx_holidays": holidays})
        except Exception as e:
            self.send_json({"success": False, "error": f"Supabase read failed: {str(e)[:200]}"})
