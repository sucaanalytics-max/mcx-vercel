#!/usr/bin/env python3
"""
The 2026 macro dates corrected: does the HIGH multiplier still hold? (23 Dec 2026)

_MACRO_EVENTS_BY_YEAR[2026] had wrong dates (Fed, RBI, GDP, US jobs, NatGas expiry),
and the 1.11x HIGH multiplier was fitted on them. This replays the live projection
point in time (as research/bullion_expiry_replay.py does: each session sees only the
snapshots and finals before it) with a grid of multipliers, and scores the HIGH days
of the old list, of the corrected list, and the days that moved between them. It also
scores the days that are both a MEDIUM event and a gold / silver options expiry, to
choose which type wins.

Read-only: Supabase reads.
Usage: scripts/mcx_uv.sh python -I research/macro_dates_replay.py [--cache FILE]
"""
import argparse, math, os, statistics, sys
from collections import defaultdict
from datetime import date, datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.dirname(HERE), HERE]
import bullion_expiry_replay as br  # noqa: E402
import lib.calendar as cal          # noqa: E402
import lib.mcx_config as mc         # noqa: E402

FIRST, LAST = "2026-02-01", "2026-12-22"
FRACS = br.FRACS
GRID = (1.00, 1.05, 1.08, 1.11, 1.15, 1.20)
# HIGH only because of a wrong date, and HIGH now but not before.
OLD_HIGH_WRONG = {"2026-01-29", "2026-04-09", "2026-05-06", "2026-05-29", "2026-08-07", "2026-10-09"}
NEW_HIGH_ADDED = {"2026-01-28", "2026-04-08", "2026-04-29", "2026-08-05", "2026-10-07"}   # 5 Jun GDP was already RBI


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache")
    br.LAST = LAST
    snaps, eod = br.fetch(ap.parse_args().cache)
    by_day = defaultdict(list)
    for s in snaps:
        by_day[s["trading_date"]].append(s)
    final = {r["trading_date"]: r for r in eod}

    def set_day(d):
        t = datetime.fromisoformat(d + "T08:00:00")
        mc.now_ist = cal.now_ist = lambda: t
        start = (date.fromisoformat(d) - timedelta(days=mc.ADAPTIVE_LOOKBACK_DAYS)).isoformat()
        reads = {"mcx_snapshots": [s for s in snaps if start <= s["trading_date"] < d][-5000:],
                 "mcx_daily_revenue": [r for r in eod if r["trading_date"] < d]}
        mc.supabase_read_all = lambda table, query, **kw: reads[table]
        for c in (mc._adaptive_cache, mc._adaptive_split_cache, mc._eod_history_cache, mc._adaptive_rows_cache):
            c.clear()

    medium = set(mc._MEDIUM_EVENTS)
    high = {d for d in mc._HIGH_EVENTS if FIRST <= d <= LAST}
    groups = {
        "HIGH, old list": (high - NEW_HIGH_ADDED) | OLD_HIGH_WRONG,
        "HIGH, corrected": high,
        "  no longer HIGH": OLD_HIGH_WRONG,
        "  newly HIGH": NEW_HIGH_ADDED,
        "bullion expiry and MEDIUM": medium & cal.BULLION_OPTIONS_EXPIRIES,
        "MEDIUM only": medium - cal.BULLION_OPTIONS_EXPIRIES,
    }
    wanted = set().union(*groups.values())
    err = defaultdict(dict)                       # (day, frac) -> multiplier -> error
    for ds in sorted(wanted):
        fr = final.get(ds)
        if not FIRST <= ds <= LAST or ds not in by_day or not fr or not cal.is_ordinary_session(ds):
            continue
        tot, ss = mc.session_total(ds), sorted(by_day[ds], key=lambda s: s["elapsed_min"])
        if ss[-1]["elapsed_min"] < 0.9 * tot or not (fr["fut_notl_cr"] and fr["opt_prem_cr"]):
            continue
        actual = mc.calc_revenue(fr["fut_notl_cr"], fr["opt_prem_cr"])[3]
        set_day(ds)
        for f in FRACS:
            s = min(ss, key=lambda x: abs(x["elapsed_min"] - f * tot))
            if abs(s["elapsed_min"] - f * tot) > 20:
                continue
            for m in GRID:
                mc.DAY_MULTIPLIER["_X"] = m
                pf, po, _ = mc.project_full_day(s["fut_notl_cr"], s["opt_prem_cr"], s["elapsed_min"], "_X", trading_date=ds)
                err[(ds, f)][m] = mc.calc_revenue(pf, po)[3] / actual - 1

    print("MAE % / median error % at each share of the session")
    print("| Days | x | n | " + " | ".join(f"{int(f * 100)}%" for f in FRACS) + " | mean MAE |")
    print("|---|---|---|" + "---|" * (len(FRACS) + 1))
    for name, days in groups.items():
        for m in GRID:
            cells, maes, seen = [], [], set()
            for f in FRACS:
                xs = {d: err[(d, f)][m] for d in days if (d, f) in err}
                seen |= set(xs)
                if xs:
                    maes.append(statistics.fmean(abs(x) for x in xs.values()) * 100)
                    cells.append(f"{maes[-1]:.1f} / {statistics.median(xs.values()) * 100:+.1f}")
                else:
                    cells.append("-")
            if maes:
                print(f"| {name} | {m:.2f} | {len(seen)} | " + " | ".join(cells) + f" | {statistics.fmean(maes):.2f} |")

    print("\nCorrected HIGH days, MAE change against 1.11x, mean over days ± se (points)")
    for m in GRID:
        cells = []
        for f in FRACS:
            dd = [abs(err[(d, f)][m]) - abs(err[(d, f)][1.11]) for d in high if (d, f) in err]
            cells.append(f"{statistics.fmean(dd) * 100:+.1f} ± {statistics.stdev(dd) / math.sqrt(len(dd)) * 100:.1f}")
        print(f"| {m:.2f} | " + " | ".join(cells) + " |")
    for title, keep in (("Feb-Jul", lambda d: d < "2026-08-01"), ("Aug-Dec", lambda d: d >= "2026-08-01")):
        print(f"\nCorrected HIGH days, {title}: mean MAE over the six points")
        for m in GRID:
            v = [statistics.fmean([abs(err[(d, f)][m]) for d in high if keep(d) and (d, f) in err]) for f in FRACS]
            print(f"  {m:.2f}: {statistics.fmean(v) * 100:.2f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
