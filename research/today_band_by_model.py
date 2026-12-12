#!/usr/bin/env python3
"""
The Today page's likely range, measured three ways (review item P2-12, 8 Dec 2026).

The band is the 10th-90th percentile of the signed error of past live projections
(proj_total_rev / final - 1) at the same time of day: the final lay in
[P / (1 + q90), P / (1 + q10)] on 8 past days in 10. It is measured from the
projections users saw (mcx_snapshots), so it mixes every projection model that ran.

For 10:00 / 12:00 / 15:00 / 17:00 / 19:00 / 21:00 / 23:00 IST this prints n, q10,
median, q90 and the spread (q90 - q10), in percent of the projection:

  1. all: the last 90 measurable sessions (what the page used before this change)
  2. by model: sessions since PROJECTION_MODEL_SINCE (the 8 Dec model), and, for
     reference, since the 18-20 Nov rework
  3. by day type (lib.mcx_config.get_day_type) inside the 90
  4. how often each type's sessions landed outside the pooled band (8-in-10 means 20%)
  5. walk-forward: each session against the band from the 90 before it, pooled and,
     for LOW days, LOW-only (is a band per day type worth having?)
  6. the band the page now shows for today's day type, before -> after

Part-day sessions and US market holidays are left out, as on the page. Percentiles
need at least ACCURACY_MIN_N (20) days at a time; below that the row shows n only.
Read-only.

Usage:
  scripts/mcx_uv.sh python -I research/today_band_by_model.py
  scripts/mcx_uv.sh python -I research/today_band_by_model.py --cache /tmp/band.json   # reuse a fetch
"""
import os, sys, json, argparse
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lib import home_view as hv  # noqa: E402
from lib.mcx_config import (  # noqa: E402
    supabase_read_all, now_ist, get_day_type, PROJECTION_MODEL_SINCE,
)

TIMES = [60, 180, 360, 480, 600, 720, 840]      # minutes after 09:00: 10:00 ... 23:00
NOV_REWORK = "2026-11-20"                        # first full session after #42 / #44 / #46
TYPES = ["LOW", "MEDIUM", "HIGH", "EXPIRY", "AFTER_OPT_EXPIRY", "BULLION_EXPIRY"]


def fetch(today):
    rows = supabase_read_all(
        "mcx_daily_revenue",
        "?select=trading_date,fut_rev_cr,opt_rev_cr,total_rev_cr,source&order=trading_date.asc",
        max_rows=5000, newest_first=True)
    since = (today - timedelta(days=150)).isoformat()
    snaps = supabase_read_all(
        "mcx_snapshots",
        f"?select=trading_date,elapsed_min,proj_total_rev&proj_total_rev=not.is.null"
        f"&trading_date=gte.{since}&trading_date=lt.{today.isoformat()}"
        f"&order=trading_date.asc,elapsed_min.asc",
        max_rows=15000, newest_first=True)
    return rows, snaps


def fmt(v):
    return "" if v is None else f"{v:+.1f}"


def table(title, grid_rows):
    print(f"\n{title}")
    print(f"| IST | n | q10 | median | q90 | spread |")
    print(f"|---|---|---|---|---|---|")
    for g in grid_rows:
        sp = "" if g["q10_pct"] is None else f"{g['q90_pct'] - g['q10_pct']:.1f}"
        print(f"| {g['time']} | {g['n']} | {fmt(g['q10_pct'])} | {fmt(g['median_pct'])} | {fmt(g['q90_pct'])} | {sp} |")


def final_band(g):
    """The likely range as the page shows it: the final relative to the projection, in %."""
    if g["q10_pct"] is None:
        return "—"
    below = (1 - 1 / (1 + g["q90_pct"] / 100)) * 100
    above = (1 / (1 + g["q10_pct"] / 100) - 1) * 100 if g["q10_pct"] > -95 else None
    return f"−{below:.1f}% … " + ("open" if above is None else f"+{above:.1f}%")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", help="JSON file: read it if present, else fetch and write it")
    ap.add_argument("--today", help="YYYY-MM-DD (default: today IST)")
    a = ap.parse_args()
    today = date.fromisoformat(a.today) if a.today else now_ist().date()
    if a.cache and os.path.exists(a.cache):
        d = json.load(open(a.cache))
        rows, snaps = d["rows"], d["snaps"]
    else:
        rows, snaps = fetch(today)
        if a.cache:
            json.dump({"rows": rows, "snaps": snaps}, open(a.cache, "w"))

    now = datetime(today.year, today.month, today.day, 12, 0)
    days = hv.completed_days(rows, now)
    finals = {r["date"].isoformat(): r["total"] for r in days}
    by_day = hv.projections_by_day(snaps, finals, today)
    skip = hv.THIN_SESSIONS | hv.US_MARKET_HOLIDAYS
    eligible = [d for d in sorted(by_day) if d not in skip]
    pool = eligible[-hv.ACCURACY_SESSIONS:]
    dtype = {d: get_day_type(datetime.fromisoformat(d)) for d in pool}

    print(f"As of {today}: {len(pool)} measurable sessions, {pool[0]} to {pool[-1]} "
          f"(part-day sessions and US market holidays out).")
    print("Percent of the projection; error = projection / final - 1.")

    # 1. All
    g_all = hv.error_grid(by_day, finals, pool, TIMES)
    table(f"1. All {len(pool)} sessions ({pool[0]} to {pool[-1]})", g_all)

    # 2. By model
    since_model = [d for d in eligible if d >= PROJECTION_MODEL_SINCE]
    print(f"\n2a. Since the last model change ({PROJECTION_MODEL_SINCE}): {len(since_model)} sessions")
    if since_model:
        table("", hv.error_grid(by_day, finals, since_model, TIMES))
    since_nov = [d for d in eligible if NOV_REWORK <= d < PROJECTION_MODEL_SINCE]
    table(f"2b. Reference: the 18-20 Nov model, {NOV_REWORK} to {since_nov[-1] if since_nov else '-'} "
          f"({len(since_nov)} sessions; under 20, so n only)", hv.error_grid(by_day, finals, since_nov, TIMES))
    before_nov = [d for d in pool if d < NOV_REWORK]
    table(f"2c. Reference: sessions before the Nov rework ({len(before_nov)})",
          hv.error_grid(by_day, finals, before_nov, TIMES))

    # 3. By day type
    for t in TYPES:
        sel = [d for d in pool if dtype[d] == t]
        table(f"3. {t}: {len(sel)} of the {len(pool)} sessions", hv.error_grid(by_day, finals, sel, TIMES))

    # 4. Outside the pooled band, by type
    print("\n4. Share of each type's sessions outside the pooled 8-in-10 band (20% expected)")
    print("| IST | " + " | ".join(TYPES) + " |")
    print("|---|" + "---|" * len(TYPES))
    tot = {t: [0, 0] for t in TYPES}
    for g in g_all:
        if g["q10_pct"] is None:
            continue
        cells = []
        for t in TYPES:
            sel = [d for d in pool if dtype[d] == t]
            errs = hv.errors_at(by_day, finals, sel, g["min"])
            out = sum(1 for e in errs if not g["q10_pct"] / 100 <= e <= g["q90_pct"] / 100)
            tot[t][0] += out
            tot[t][1] += len(errs)
            cells.append(f"{out}/{len(errs)}")
        print(f"| {g['time']} | " + " | ".join(cells) + " |")
    print("| all times | " + " | ".join(f"{o / n * 100:.0f}%" if n else "-" for o, n in tot.values()) + " |")

    # 5. Walked forward: each session scored against a band from the 90 sessions before it
    print("\n5. Walk-forward coverage (each session against the band from the 90 sessions before it;")
    print("   needs 40 prior sessions and 20 errors at the time). 80% is what the page claims.")
    print("| IST | all days: covered | spread | LOW days, pooled band | LOW days, LOW-only band |")
    print("|---|---|---|---|---|")
    typ = {d: get_day_type(datetime.fromisoformat(d)) for d in eligible}

    def band_from(sessions, m):
        e = hv.errors_at(by_day, finals, sessions, m)
        return (hv._quantile(e, 0.1), hv._quantile(e, 0.9)) if len(e) >= hv.ACCURACY_MIN_N else None

    for m in TIMES:
        cov = {"all": [0, 0], "lp": [0, 0], "ll": [0, 0]}
        width = 0.0
        for i, d in enumerate(eligible[40:], start=40):
            t = hv.errors_at(by_day, finals, [d], m)
            if not t:
                continue
            prior = eligible[max(0, i - hv.ACCURACY_SESSIONS):i]
            pooled = band_from(prior, m)
            if pooled:
                inside = pooled[0] <= t[0] <= pooled[1]
                cov["all"][0] += 1
                cov["all"][1] += inside
                width += (pooled[1] - pooled[0]) * 100
                if typ[d] == "LOW":
                    cov["lp"][0] += 1
                    cov["lp"][1] += inside
            if typ[d] == "LOW":
                own = band_from([x for x in prior if typ[x] == "LOW"], m)
                if own:
                    cov["ll"][0] += 1
                    cov["ll"][1] += own[0] <= t[0] <= own[1]
        pc = lambda c: f"{c[1] / c[0] * 100:.0f}% of {c[0]}" if c[0] else "-"
        sp = f"{width / cov['all'][0]:.1f}" if cov["all"][0] else "-"
        print(f"| {hv.minutes_to_clock(m)} | {pc(cov['all'])} | {sp} | {pc(cov['lp'])} | {pc(cov['ll'])} |")

    # 6. The page's band for today's type: before (all 90 pooled) -> after
    acc = hv.projection_accuracy(snaps, days, today)
    after = {g["min"]: g for g in acc["grid"]}
    print(f"\n6. Today ({today}) is a {acc['today_day_type']} day. Band basis: {acc['basis']} "
          f"({acc['model_sessions']} of the {acc['min_sessions']} sessions needed since {acc['model_since']}), "
          f"{acc['sessions']} sessions, {acc['first']} to {acc['last']}.")
    if acc["today_type"]:
        f = acc["today_type"]
        print(f"   Page note: past {f['day_type']} days ({f['sessions']}) landed outside the band "
              f"{f['share_pct']}% of the time.")
    print("| IST | before: final vs projection | after |")
    print("|---|---|---|")
    full_before = {g["min"]: g for g in hv.error_grid(by_day, finals, pool)}
    for m in TIMES:
        print(f"| {hv.minutes_to_clock(m)} | {final_band(full_before[m])} | {final_band(after[m])} |")


if __name__ == "__main__":
    main()
