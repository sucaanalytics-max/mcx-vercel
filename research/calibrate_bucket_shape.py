#!/usr/bin/env python3
"""
Within-bucket shape calibration (lib.mcx_config.BUCKET_SHAPE).

The live projection divides what has traded by the share of a normal day done
by now. Bucket shares come from the adaptive curve; inside a bucket the share
done by fraction x of its span comes from BUCKET_SHAPE: the mean, over
ordinary sessions that ran to their close, of the share of the bucket's
volume traded by x = 0.2 / 0.4 / 0.6 / 0.8 of its span, per season (the
23:30 and 23:55 closes) and leg (futures notional, options premium).

Prints the table to paste into lib/mcx_config.py, with the day count and the
spread of each knot. Read-only: reads mcx_snapshots.

Usage:
  scripts/mcx_uv.sh python -I research/calibrate_bucket_shape.py
  scripts/mcx_uv.sh python -I research/calibrate_bucket_shape.py --from 2026-03-01 --to 2026-11-30
"""
import os, sys, argparse, statistics
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lib.mcx_config import (  # noqa: E402
    supabase_read_all, intraday_buckets, session_end, is_ordinary_session, reached_close,
    trim_stale_open, _rolling_median_outlier, _interpolate_vol_at, SESSION_START,
    SESSION_END_US_DST, SESSION_END_US_STD, BUCKET_SHAPE_KNOTS,
)

LEGS = {"fut": "fut_notl_cr", "opt": "opt_prem_cr"}


def day_profiles(snaps, d):
    """{leg: [[share done at each knot] per bucket]} for one day, or None when
    the day can't be used (didn't reach its close, too few snapshots, a broken
    cumulative, or a bucket with no volume)."""
    snaps = sorted(snaps, key=lambda s: s["elapsed_min"])
    if len(snaps) < 4 or not reached_close(snaps[-1]["elapsed_min"], d):
        return None
    out = {}
    for leg, key in LEGS.items():
        def vol(s, key=key):
            return float(s.get(key) or 0)
        ss = trim_stale_open(snaps, vol)
        if _rolling_median_outlier([vol(s) for s in ss]):
            return None
        rows = []
        for start, end, _ in intraday_buckets(d):
            a, b = start - SESSION_START, end - SESSION_START
            va, vb = _interpolate_vol_at(ss, a, vol), _interpolate_vol_at(ss, b, vol)
            if vb - va <= 0:
                return None
            rows.append([(_interpolate_vol_at(ss, a + x * (b - a), vol) - va) / (vb - va)
                         for x in BUCKET_SHAPE_KNOTS])
        out[leg] = rows
    return out


def fit(snaps_by_day, days):
    """{close: {leg: [[mean knot shares] per bucket]}, "n": {close: days used},
    "sd": {close: {leg: [[sd]]}}} over the given days."""
    acc = defaultdict(list)          # close -> [profiles]
    for d in days:
        if not is_ordinary_session(d):
            continue
        p = day_profiles(snaps_by_day.get(d, []), d)
        if p:
            acc[session_end(d)].append(p)
    table, n, sd = {}, {}, {}
    for close, profs in acc.items():
        n[close] = len(profs)
        table[close], sd[close] = {}, {}
        for leg in LEGS:
            table[close][leg] = [[round(statistics.mean(p[leg][i][k] for p in profs), 3)
                                  for k in range(len(BUCKET_SHAPE_KNOTS))] for i in range(7)]
            sd[close][leg] = [[statistics.stdev(p[leg][i][k] for p in profs) if len(profs) > 1 else 0.0
                               for k in range(len(BUCKET_SHAPE_KNOTS))] for i in range(7)]
    return {"table": table, "n": n, "sd": sd}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="start", default="2026-01-01")
    ap.add_argument("--to", dest="end", default="2099-12-31")
    a = ap.parse_args()
    snaps = supabase_read_all(
        "mcx_snapshots",
        f"?select=trading_date,elapsed_min,fut_notl_cr,opt_prem_cr"
        f"&trading_date=gte.{a.start}&trading_date=lte.{a.end}&order=trading_date.asc,elapsed_min.asc",
        max_rows=60000)
    by_day = defaultdict(list)
    for s in snaps or []:
        if s.get("elapsed_min") is not None:
            by_day[s["trading_date"]].append(s)
    res = fit(by_day, sorted(by_day))
    names = {SESSION_END_US_DST: "SESSION_END_US_DST", SESSION_END_US_STD: "SESSION_END_US_STD"}
    print(f"Knots x = {BUCKET_SHAPE_KNOTS} of each bucket's span; linear would be the same numbers.")
    for close in sorted(res["table"]):
        print(f"\n# {names.get(close, close)}: {res['n'][close]} ordinary sessions that ran to the close")
        for leg in LEGS:
            for i, row in enumerate(res["table"][close][leg]):
                sds = res["sd"][close][leg][i]
                print(f"#   {leg} b{i}: {row}   sd {[round(v, 3) for v in sds]}")
    print("\nBUCKET_SHAPE = {")
    for close in sorted(res["table"]):
        print(f"    {names.get(close, close)}: {{")
        for leg in LEGS:
            print(f"        \"{leg}\": [")
            for row in res["table"][close][leg]:
                print(f"            {tuple(row)},")
            print("        ],")
        print("    },")
    print("}")


if __name__ == "__main__":
    main()
