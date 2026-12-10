#!/usr/bin/env python3
"""
Gold / silver options expiry days in the live projection (10 Dec 2026).

Point-in-time replay of lib.mcx_config.project_full_day: each session sees only the
snapshots and finals dated before it (now_ist is set to 08:00 that day and the
Supabase reads are served from memory), so the adaptive curve and the trailing prior
are what the relay would have had. For every full ordinary session Feb-Nov 2026, the
snapshot nearest 10 / 25 / 40 / 55 / 70 / 85% of the session is projected and
compared with the day's final (tx + non-tx revenue at today's fees).

On a GOLD or SILVER options expiry that the calendar would otherwise call LOW, it
scores the day as LOW (the model before this change), with multipliers 1.05-1.20 on
both legs, 1.10-1.30 on the options leg only, an evening-heavier curve
(us_holiday_curve's rule with a factor above 1), and the live day type
(get_day_type -> BULLION_EXPIRY), which must equal "both legs 1.10".

Read-only: Supabase reads.

Usage:
  scripts/mcx_uv.sh python -I research/bullion_expiry_replay.py
  scripts/mcx_uv.sh python -I research/bullion_expiry_replay.py --cache ~/.cache/mcx-vercel/bullion_replay.json
"""
import os, sys, json, math, argparse, statistics
from collections import defaultdict
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lib.mcx_config as mc  # noqa: E402
import lib.calendar as cal   # noqa: E402

FIRST, LAST = "2026-02-01", "2026-11-30"
FRACS = [0.10, 0.25, 0.40, 0.55, 0.70, 0.85]
B = "BULLION_EXPIRY"
VARIANTS = ([("as LOW (1.00)", "LOW")]
            + [(f"both legs {x:.2f}", ("both", x)) for x in (1.05, 1.10, 1.15, 1.20)]
            + [(f"options only {x:.2f}", ("opt", x)) for x in (1.10, 1.20, 1.30)]
            + [(f"evening x{f:.1f}", ("eve", f)) for f in (1.2, 1.4, 1.6)]
            + [("live (get_day_type)", "live")])


def fetch(cache):
    if cache and os.path.exists(cache):
        return json.load(open(cache))
    snaps = mc.supabase_read_all(
        "mcx_snapshots",
        f"?trading_date=gte.2025-11-20&trading_date=lte.{LAST}"
        "&select=trading_date,elapsed_min,fut_notl_cr,opt_prem_cr&order=trading_date.asc,elapsed_min.asc",
        max_rows=300000)
    eod = mc.supabase_read_all(
        "mcx_daily_revenue",
        "?trading_date=gte.2025-01-01&select=trading_date,fut_notl_cr,opt_prem_cr,source&order=trading_date.asc",
        max_rows=5000)
    data = [snaps, eod]
    if cache:
        os.makedirs(os.path.dirname(cache), exist_ok=True)
        json.dump(data, open(cache, "w"))
    return data


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache")
    args = ap.parse_args()
    snaps, eod = fetch(args.cache)
    by_day = defaultdict(list)
    for s in snaps:
        by_day[s["trading_date"]].append(s)
    final = {r["trading_date"]: r for r in eod}
    cur = {"d": None}

    def fake_read(table, query, **kw):
        d = cur["d"]
        if table == "mcx_snapshots":                # the adaptive curve's window, newest 5000 rows as live
            start = (date.fromisoformat(d) - timedelta(days=mc.ADAPTIVE_LOOKBACK_DAYS)).isoformat()
            return [s for s in snaps if start <= s["trading_date"] < d][-5000:]
        if table == "mcx_daily_revenue":            # the trailing prior
            return [r for r in eod if r["trading_date"] < d]
        raise RuntimeError(f"unexpected read {table}")

    def set_day(d):
        cur["d"] = d
        t = datetime.fromisoformat(d + "T08:00:00")
        mc.now_ist = cal.now_ist = lambda: t
        mc.supabase_read_all = fake_read
        for c in (mc._adaptive_cache, mc._adaptive_split_cache, mc._eod_history_cache, mc._adaptive_rows_cache):
            c.clear()

    def project(s, d, how):
        args_ = (s["fut_notl_cr"], s["opt_prem_cr"], s["elapsed_min"])
        if how == "LOW":
            pf, po, _ = mc.project_full_day(*args_, "LOW", trading_date=d)
        elif how == "live":
            pf, po, _ = mc.project_full_day(*args_, mc.get_day_type(datetime.fromisoformat(d)), trading_date=d)
        elif how[0] in ("both", "opt"):
            mc.DAY_MULTIPLIER["_F"] = how[1] if how[0] == "both" else 1.0
            mc.DAY_MULTIPLIER["_O"] = how[1]
            pf, _, _ = mc.project_full_day(*args_, "_F", trading_date=d)
            _, po, _ = mc.project_full_day(*args_, "_O", trading_date=d)
        else:                                          # evening-heavier curve, prior unscaled
            saved = (mc.US_HOLIDAY_EVENING_FACTOR, mc.DAY_MULTIPLIER["US_HOLIDAY"])
            mc.US_HOLIDAY_EVENING_FACTOR, mc.DAY_MULTIPLIER["US_HOLIDAY"] = how[1], 1.0
            pf, po, _ = mc.project_full_day(*args_, "US_HOLIDAY", trading_date=d)
            mc.US_HOLIDAY_EVENING_FACTOR, mc.DAY_MULTIPLIER["US_HOLIDAY"] = saved
        return mc.calc_revenue(pf, po)[3]

    res = defaultdict(lambda: defaultdict(dict))   # (group, variant) -> frac -> {date: err}
    d = date.fromisoformat(FIRST)
    while d.isoformat() <= LAST:
        ds = d.isoformat()
        d += timedelta(days=1)
        fr = final.get(ds)
        if not cal.is_ordinary_session(ds) or not fr or ds not in by_day:
            continue
        if not (fr.get("fut_notl_cr") and fr.get("opt_prem_cr")):
            continue
        tot = mc.session_total(ds)
        ss = sorted(by_day[ds], key=lambda s: s["elapsed_min"])
        if ss[-1]["elapsed_min"] < 0.9 * tot:      # relay gap: not a full day of snapshots
            continue
        actual = mc.calc_revenue(fr["fut_notl_cr"], fr["opt_prem_cr"])[3]
        set_day(ds)
        live = mc.get_day_type(datetime.fromisoformat(ds))
        bullion = ds in cal.BULLION_OPTIONS_EXPIRIES
        group = B if live == B else (f"bullion expiry, {live}" if bullion else "other")
        for f in FRACS:
            s = min(ss, key=lambda x: abs(x["elapsed_min"] - f * tot))
            if abs(s["elapsed_min"] - f * tot) > 20:
                continue
            for name, how in (VARIANTS if group == B else VARIANTS[-1:]):
                res[(group, name)][f][ds] = project(s, ds, how) / actual - 1

    def table(title, keep):
        print(f"\n### {title}: MAE % / median error % at each share of the session")
        print("| Days | Variant | n | " + " | ".join(f"{int(f * 100)}%" for f in FRACS) + " |")
        print("|---|---|---|" + "---|" * len(FRACS))
        for (g, name), byf in res.items():
            cells, days = [], set()
            for f in FRACS:
                xs = [e for k, e in byf[f].items() if keep(k)]
                days |= {k for k in byf[f] if keep(k)}
                cells.append(f"{statistics.fmean(abs(x) for x in xs) * 100:.1f} / {statistics.median(xs) * 100:+.1f}"
                             if xs else "—")
            if days:
                print(f"| {g} | {name} | {len(days)} | " + " | ".join(cells) + " |")

    table("Feb-Nov 2026", lambda k: True)
    table("Feb-Jul 2026", lambda k: k < "2026-08-01")
    table("Aug-Nov 2026", lambda k: k >= "2026-08-01")

    print(f"\n### {B} days: MAE change against as LOW, mean over days ± se (points)")
    base = res[(B, "as LOW (1.00)")]
    for name, _ in VARIANTS[1:]:
        alt, cells = res[(B, name)], []
        for f in FRACS:
            diffs = [abs(alt[f][k]) - abs(base[f][k]) for k in base[f] if k in alt[f]]
            se = statistics.stdev(diffs) / math.sqrt(len(diffs)) if len(diffs) > 1 else float("nan")
            cells.append(f"{statistics.fmean(diffs) * 100:+.1f} ± {se * 100:.1f}")
        print(f"| {name} | " + " | ".join(cells) + " |")

    same = all(abs(res[(B, "live (get_day_type)")][f][k] - res[(B, "both legs 1.10")][f][k]) < 1e-12
               for f in FRACS for k in res[(B, "both legs 1.10")][f])
    print(f"\nlive day type reproduces 'both legs 1.10': {same}")
    print("\n### Per day, error % as LOW -> live")
    for k in sorted(res[(B, "live (get_day_type)")][FRACS[3]] | res[(B, "live (get_day_type)")][FRACS[0]]):
        cells = []
        for f in FRACS:
            a, b = res[(B, "as LOW (1.00)")][f].get(k), res[(B, "live (get_day_type)")][f].get(k)
            cells.append("—" if a is None else f"{a * 100:+.0f} → {b * 100:+.0f}")
        kind = "/".join(n for n, L in (("gold", cal.GOLD_OPTIONS_EXPIRIES), ("silver", cal.SILVER_OPTIONS_EXPIRIES)) if k in L)
        print(f"| {k} | {kind} | " + " | ".join(cells) + " |")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
