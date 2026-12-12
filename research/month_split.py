#!/usr/bin/env python3
"""
Early vs late in the month: days 1-10 against days 11-end, by week, by smaller
blocks, and the Jun-Nov 2026 shift (10 Dec 2026).

A follow-up to research/month_profile.py (docs/Month_Profile_Results.md), on the
same data and the same frame (its build_frame and cache). Not pre-registered:
the questions came from the user and the shift was found by looking, so read the
p-values as descriptive.

  1. Days 1-10 vs 11-end: average per session (ADR at today's fees, futures
     notional, options premium, options notional), each half against its own
     month's average session, and the same-month gap (geometric mean across
     months, 95% interval, months where 11-end was higher). Again with the crude
     options expiry window (E-3..E+2) left out, and in thirds.
  2. The same, month by month (revenue, futures notional, options premium).
  3. Week of month (W1 = 1-7 ... W5 = 29-31), 5-day blocks, trading day of the
     month (D1.., L5..L1) and sessions to the CRUDEOIL options expiry.
  4. The Jun-Nov 2026 shift: trend or sawtooth, revenue gap by commodity and
     futures / options, each options expiry's own day against its month, the gap
     with every options expiry day (E-1, E0) left out, rolling 6-month windows
     and a within-month shuffle.

Ordinary sessions only (lib.calendar.is_ordinary_session; the 2022-23 rule in
month_profile.build_frame). Revenue and options premium from Sep 2024 (the
2022-Aug 2024 backfill rows have no premium); notionals from Jan 2022.

Read-only: Supabase reads plus MCX Bhavcopy reads for the expiry dates (local only).

Usage:
  scripts/mcx_uv.sh --extra research python -I research/month_split.py --cache ~/.cache/mcx-vercel/month_profile
  scripts/mcx_uv.sh --extra research python -I research/month_split.py --to 2026-11
"""
import os, sys, math, random, argparse, statistics
from collections import defaultdict
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import month_profile as study  # noqa: E402  research/month_profile.py
from lib import month_profile as mp  # noqa: E402
from lib.mcx_config import FUTURES_RATE, OPTIONS_RATE  # noqa: E402

REV_SINCE, NOTL_SINCE = date(2024, 9, 1), date(2022, 1, 1)
SHIFT_FROM = date(2026, 6, 1)        # the run found by looking: Jun 2026 on
METRICS = {"rev": ("Revenue at today's fees (₹ Cr/day)", REV_SINCE),
           "fut_notl": ("Futures notional (₹ Cr/day)", NOTL_SINCE),
           "opt_prem": ("Options premium (₹ Cr/day)", REV_SINCE),
           "opt_notl": ("Options notional (₹ Cr/day)", NOTL_SINCE)}
GROUP = {**{c: "Crude" for c in ("CRUDEOIL", "CRUDEOILM")},
         **{c: "Natgas" for c in ("NATURALGAS", "NATGASMINI")},
         **{c: "Gold" for c in ("GOLD", "GOLDM", "GOLDPETAL", "GOLDGUINEA", "GOLDTEN")},
         **{c: "Silver" for c in ("SILVER", "SILVERM", "SILVERMIC", "SILVER100")}}
GROUPS = ["Crude", "Natgas", "Gold", "Silver", "Other"]
SEED = 20261210
N_SHUFFLE = 5000


# ─── helpers ─────────────────────────────────────────────────────────────────

def ci(xs):
    n = len(xs)
    m = statistics.fmean(xs)
    if n < 2:
        return m, None, None
    h = mp.t975(n - 1) * statistics.stdev(xs) / math.sqrt(n)
    return m, m - h, m + h


def pct(x, digits=1):
    return "n/a" if x is None else f"{(x - 1) * 100:+.{digits}f}%"


def months_in(first: date, last: date):
    m = date(first.year, first.month, 1)
    while m <= last:
        yield m
        m = date(m.year + (m.month == 12), m.month % 12 + 1, 1)


class Frame:
    def __init__(self, vals, ordinary, last_month: date):
        self.vals, self.ordinary = vals, ordinary
        self.end = date(last_month.year + (last_month.month == 12), last_month.month % 12 + 1, 1)

    def series(self, metric, since):
        return {d: v[metric] for d, v in self.vals.items()
                if d in self.ordinary and since <= d < self.end and v.get(metric, 0) > 0}

    def by_month(self, metric, since):
        out = defaultdict(dict)
        for d, x in self.series(metric, since).items():
            out[(d.year, d.month)][d] = x
        return {k: v for k, v in out.items() if len(v) >= mp.MIN_MONTH_SESSIONS}


def split_table(fr, metric, label_of, order, title, base=None):
    """Per bucket: average per session (whole span, last 6 months), its own-month
    ratio (mean of per-month ratios to the month's average session, 95% CI),
    share of value vs share of sessions and, with `base`, the same-month gap to
    the base bucket (geometric mean, 95% CI, months above)."""
    name, since = METRICS[metric]
    months = fr.by_month(metric, since)
    keys = sorted(months)
    print(f"\n### {title} — {name}, {len(keys)} months ({keys[0][0]}-{keys[0][1]:02d} to {keys[-1][0]}-{keys[-1][1]:02d})")
    pooled, ratio, recent = defaultdict(list), defaultdict(list), defaultdict(list)
    share_v, share_n, per_month = defaultdict(float), defaultdict(int), defaultdict(dict)
    tot = tot_n = 0
    for k in keys:
        days = months[k]
        mavg = statistics.fmean(days.values())
        b_days = defaultdict(list)
        for d, x in days.items():
            b = label_of(d)
            if b is not None:
                b_days[b].append(x)
        for b, xs in b_days.items():
            pooled[b] += xs
            ratio[b].append(statistics.fmean(xs) / mavg)
            per_month[k][b] = statistics.fmean(xs)
            share_v[b] += sum(xs)
            share_n[b] += len(xs)
            if k in keys[-6:]:
                recent[b] += xs
        tot += sum(days.values())
        tot_n += len(days)
    hdr = "| Bucket | Sessions | Avg/session | Avg/session, last 6 months | vs month's average session (95%) | Share of value / of sessions |"
    if base:
        hdr += f" vs {base}, same month (95%) | Months above {base} |"
    print(hdr)
    print("|" + "---|" * (hdr.count("|") - 1))
    for b in order:
        if b not in ratio:
            continue
        m, lo, hi = ci(ratio[b])
        row = (f"| {b} | {len(pooled[b])} | {statistics.fmean(pooled[b]):,.2f} | "
               f"{statistics.fmean(recent[b]):,.2f} | {pct(m)} ({pct(lo)} … {pct(hi)}) | "
               f"{share_v[b] / tot * 100:.1f}% / {share_n[b] / tot_n * 100:.1f}% |")
        if base:
            if b == base:
                row += " — | — |"
            else:
                rr = [per_month[k][b] / per_month[k][base] for k in keys if b in per_month[k] and base in per_month[k]]
                gm, glo, ghi = ci([math.log(x) for x in rr])
                ex = lambda v: None if v is None else math.exp(v)
                row += f" {pct(ex(gm))} ({pct(ex(glo))} … {pct(ex(ghi))}) | {sum(x > 1 for x in rr)}/{len(rr)} |"
        print(row)


# ─── main ────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=None, help="research/month_profile.py's cache folder (rows.json, expiries.json)")
    ap.add_argument("--to", default=None, help="last complete month, YYYY-MM (default: the month before the latest session)")
    a = ap.parse_args()

    raw = study._load_or(a.cache and os.path.join(a.cache, "rows.json"), study.fetch_supabase)
    vals, sessions, ordinary, _ = study.build_frame(raw)
    expiries = study._load_or(a.cache and os.path.join(a.cache, "expiries.json"),
                              lambda: study.fetch_expiries(date(2021, 12, 1), sessions[-1]))
    if a.to:
        last = date(int(a.to[:4]), int(a.to[5:7]), 1)
    else:
        last = date(sessions[-1].year, sessions[-1].month, 1)
        last = date(last.year - (last.month == 1), (last.month - 2) % 12 + 1, 1)
    fr = Frame(vals, ordinary, last)
    print(f"# Early vs late in the month — data to {sessions[-1]}, complete months to {last:%Y-%m}")

    tdom = mp.tdom_labels(sessions)
    crude = mp.expiry_offsets(sessions, expiries["crude_opt"], -10, 10)

    def half(d):
        return "Days 1-10" if d.day <= 10 else "Days 11-end"

    def half_ex_expiry(d):
        o = crude.get(d)
        return None if o is not None and -3 <= o <= 2 else half(d)

    def thirds(d):
        return "1-10" if d.day <= 10 else ("11-20" if d.day <= 20 else "21-end")

    def tdom_start(d):
        i = int(tdom[d][0][1:])
        return f"D{i:02d}" if i <= 22 else None

    def tdom_end(d):
        i = int(tdom[d][1][1:])
        return f"L{i}" if i <= 5 else None

    def exp_lab(d):
        o = crude.get(d)
        return mp.exp_label(o) if o is not None and -7 <= o <= 5 else None

    # 1-3. splits
    for metric in METRICS:
        print(f"\n\n## {metric}")
        split_table(fr, metric, half, ["Days 1-10", "Days 11-end"], "Days 1-10 vs 11-end", base="Days 1-10")
        split_table(fr, metric, half_ex_expiry, ["Days 1-10", "Days 11-end"],
                    "Days 1-10 vs 11-end, crude options expiry window (E-3..E+2) left out", base="Days 1-10")
        split_table(fr, metric, thirds, ["1-10", "11-20", "21-end"], "Thirds", base="1-10")
        split_table(fr, metric, mp.wom_bucket, mp.WOM_BUCKETS, "Week of month (W1 = 1-7 ... W5 = 29-31)", base="W1")
        split_table(fr, metric, mp.cal_bucket, mp.CAL_BUCKETS, "Five-day blocks", base="1-5")
        if metric in ("rev", "opt_prem"):
            split_table(fr, metric, tdom_start, [f"D{i:02d}" for i in range(1, 23)], "Trading day of the month")
            split_table(fr, metric, tdom_end, [f"L{i}" for i in range(5, 0, -1)], "Last 5 sessions")
            split_table(fr, metric, exp_lab, [mp.exp_label(o) for o in range(-7, 6)], "Sessions to the crude options expiry")
    days = sorted(int(e[8:]) for e in expiries["crude_opt"] if REV_SINCE.isoformat() <= e < fr.end.isoformat())
    print(f"\nCrude options expiry, day of month ({len(days)} months): {min(days)}-{max(days)}")

    # 2. month by month
    months = list(months_in(REV_SINCE, last))

    def days_of(m):
        return sorted(d for d in ordinary if d.year == m.year and d.month == m.month and vals[d].get("rev"))

    def avg(ds, k):
        return statistics.fmean(vals[d][k] for d in ds)

    print("\n\n## Month by month: average per session, days 1-10 vs 11-end")
    print("| Month | ADR 1-10 | ADR 11-end | Gap | Futures 1-10 | Futures 11-end | Gap | Premium 1-10 | Premium 11-end | Gap |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    gaps = []
    for m in months:
        ds = days_of(m)
        a_, b_ = [d for d in ds if d.day <= 10], [d for d in ds if d.day > 10]
        cells = []
        for k, scale, fmt in (("rev", 1, "{:.2f}"), ("fut_notl", 1e3, "{:.1f}k"), ("opt_prem", 1e3, "{:.1f}k")):
            x, y = avg(a_, k), avg(b_, k)
            cells += [fmt.format(x / scale), fmt.format(y / scale), f"{(y / x - 1) * 100:+.0f}%"]
        gaps.append(math.log(avg(b_, "rev") / avg(a_, "rev")))
        print(f"| {m:%b %Y} | " + " | ".join(cells) + " |")
    print("\n| Window | Median gap | Geometric mean gap | t | Months 11-end higher |")
    print("|---|---|---|---|---|")
    n_split = (len(months) + 1) // 2
    for lab, sel in ((f"all {len(gaps)}", gaps), (f"first {n_split}", gaps[:n_split]),
                     (f"last {len(gaps) - n_split}", gaps[n_split:]), ("last 12", gaps[-12:]), ("last 6", gaps[-6:])):
        mean, sd = statistics.fmean(sel), statistics.stdev(sel)
        print(f"| {lab} | {(math.exp(statistics.median(sel)) - 1) * 100:+.1f}% | {(math.exp(mean) - 1) * 100:+.1f}% | "
              f"{mean / (sd / math.sqrt(len(sel))):.2f} | {sum(x > 0 for x in sel)}/{len(sel)} |")

    # 4. the shift
    p1 = [m for m in months if m < SHIFT_FROM]
    p2 = [m for m in months if m >= SHIFT_FROM]
    p1_lab, p2_lab = f"{p1[0]:%b %Y}-{p1[-1]:%b %Y}", f"{p2[0]:%b %Y}-{p2[-1]:%b %Y}"
    print(f"\n\n## The shift: {p2_lab} against {p1_lab}")

    print("\n### Trend or sawtooth? Days 11-end against this month's and next month's days 1-10")
    print("| Month | ADR 1-10 | ADR 11-end | Next month 1-10 | 11-end vs the two month-starts | Medians, 11-end vs 1-10 | 11-end sessions above the 1-10 average |")
    print("|---|---|---|---|---|---|---|")
    saw = {}
    nxt_months = months + [date(last.year + (last.month == 12), last.month % 12 + 1, 1)]
    for i, m in enumerate(months):
        ds = days_of(m)
        a_ = [vals[d]["rev"] for d in ds if d.day <= 10]
        b_ = [vals[d]["rev"] for d in ds if d.day > 10]
        na = [vals[d]["rev"] for d in days_of(nxt_months[i + 1]) if d.day <= 10]
        am, bm = statistics.fmean(a_), statistics.fmean(b_)
        nm = statistics.fmean(na) if na else None
        saw[m] = None if nm is None else bm / ((am + nm) / 2) - 1
        if i >= len(months) - 15:
            print(f"| {m:%b %Y} | {am:.2f} | {bm:.2f} | {'n/a' if nm is None else f'{nm:.2f}'} | "
                  f"{'n/a' if saw[m] is None else f'{saw[m] * 100:+.0f}%'} | "
                  f"{(statistics.median(b_) / statistics.median(a_) - 1) * 100:+.0f}% | {sum(x > am for x in b_)}/{len(b_)} |")
    for lab, sel in ((p1_lab, p1), (p2_lab, p2)):
        xs = [saw[m] for m in sel if saw[m] is not None]
        print(f"{lab}: 11-end vs the average of the two month-starts around it: {statistics.fmean(xs) * 100:+.1f}%, "
              f"above in {sum(x > 0 for x in xs)}/{len(xs)}")

    # revenue by commodity group and leg, from mcx_commodity_daily
    fr_, or_ = 2 * FUTURES_RATE / 1e7, 2 * OPTIONS_RATE / 1e7
    gfo = defaultdict(lambda: defaultdict(float))
    for r in raw["com"]:
        d = date.fromisoformat(r["trading_date"])
        g = GROUP.get(r["commodity"], "Other")
        if r["instrument_type"] in ("OPTFUT", "OPTIDX"):
            gfo[d][(g, "opt")] += (r.get("premium_turnover_cr") or 0) * or_
        else:
            gfo[d][(g, "fut")] += (r.get("turnover_cr") or 0) * fr_
    cover = [(d, sum(gfo[d].values()) / vals[d]["rev"] - 1) for m in months for d in days_of(m)]
    bad = [(d.isoformat(), f"{x * 100:+.0f}%") for d, x in cover if abs(x) > 0.02]
    print(f"\nmcx_commodity_daily vs mcx_daily_revenue, revenue per session: median {statistics.median(x for _, x in cover) * 100:+.2f}%; "
          f"off by more than 2%: {bad}")

    cols = [(g, k) for g in GROUPS for k in ("fut", "opt")]
    print("\n### Where the gap comes from: days 11-end minus days 1-10, ₹ Cr per session")
    print("| Period | " + " | ".join(f"{g} {'futures' if k == 'fut' else 'options'}" for g, k in cols) + " | Total | ADR 1-10 |")
    print("|---|" + "---|" * (len(cols) + 2))
    for lab, sel in [(p1_lab, p1), (p2_lab, p2)] + [(f"{m:%b %Y}", [m]) for m in p2]:
        acc, base = defaultdict(list), []
        for m in sel:
            ds = days_of(m)
            a_, b_ = [d for d in ds if d.day <= 10], [d for d in ds if d.day > 10]
            base.append(avg(a_, "rev"))
            for c in cols:
                acc[c].append(statistics.fmean(gfo[d][c] for d in b_) - statistics.fmean(gfo[d][c] for d in a_))
        g = {c: statistics.fmean(v) for c, v in acc.items()}
        print(f"| {lab} | " + " | ".join(f"{g[c]:+.2f}" for c in cols) + f" | {sum(g.values()):+.2f} | {statistics.fmean(base):.2f} |")

    print("\n### Share of revenue by commodity, days 1-10 / days 11-end")
    print("| Period | " + " | ".join(GROUPS) + " |")
    print("|---|" + "---|" * len(GROUPS))
    for lab, sel in ((p1_lab, p1), (p2_lab, p2)):
        tot = {"a": defaultdict(float), "b": defaultdict(float)}
        for m in sel:
            for d in days_of(m):
                for g in GROUPS:
                    tot["a" if d.day <= 10 else "b"][g] += gfo[d][(g, "fut")] + gfo[d][(g, "opt")]
        sa, sb = sum(tot["a"].values()), sum(tot["b"].values())
        print(f"| {lab} | " + " | ".join(f"{tot['a'][g] / sa * 100:.0f}% / {tot['b'][g] / sb * 100:.0f}%" for g in GROUPS) + " |")

    print("\n### Each options expiry: its own options revenue around its expiry, against its month's average session")
    print("| Options | Period | E-3 | E-2 | E-1 | E0 | E+1 | E+2 | Expiry day, ₹ Cr | Average session, ₹ Cr |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    p1_end = date(SHIFT_FROM.year, SHIFT_FROM.month, 1)
    for name, g in (("crude_opt", "Crude"), ("ng_opt", "Natgas"), ("gold_opt", "Gold"), ("silver_opt", "Silver")):
        offs = mp.expiry_offsets(sessions, expiries[name], -3, 2)
        for lab, lo, hi in ((p1_lab, REV_SINCE, p1_end), (p2_lab, SHIFT_FROM, fr.end)):
            s = {d: gfo[d][(g, "opt")] for d in ordinary if lo <= d < hi and gfo[d][(g, "opt")] > 0}
            rows = mp.summarise(mp.month_ratios(s, set(s), center="mean"),
                                lambda d: mp.exp_label(offs[d]) if d in offs else None,
                                [mp.exp_label(o) for o in range(-3, 3)])
            e0 = [s[d] for d in s if d.isoformat() in expiries[name]]
            print(f"| {g} | {lab} | " + " | ".join(f"{(r['mean'] - 1) * 100:+.0f}%" for r in rows)
                  + f" | {statistics.fmean(e0):.2f} (n={len(e0)}) | {statistics.fmean(s.values()):.2f} |")

    drop = set()
    for name in ("crude_opt", "ng_opt", "gold_opt", "silver_opt"):
        drop |= set(mp.expiry_offsets(sessions, expiries[name], -1, 0))
    print("\n### The gap with every options expiry session (E-1, E0 of crude, natgas, gold, silver) left out")
    print("| Period | All sessions | Expiry sessions left out | Months positive |")
    print("|---|---|---|---|")
    for lab, sel in ((p1_lab, p1), (p2_lab, p2)):
        full, ex = [], []
        for m in sel:
            ds = days_of(m)

            def g(keep):
                return math.log(statistics.fmean(vals[d]["rev"] for d in ds if d.day > 10 and keep(d))
                                / statistics.fmean(vals[d]["rev"] for d in ds if d.day <= 10 and keep(d)))
            full.append(g(lambda d: True))
            ex.append(g(lambda d: d not in drop))
        print(f"| {lab} | {(math.exp(statistics.fmean(full)) - 1) * 100:+.1f}% | "
              f"{(math.exp(statistics.fmean(ex)) - 1) * 100:+.1f}% | {sum(x > 0 for x in ex)}/{len(ex)} |")

    print("\n### Rolling 6-month windows: months where 11-end beat 1-10, and the geometric mean gap")
    for i in range(len(gaps) - 5):
        w = gaps[i:i + 6]
        print(f"6 months to {months[i + 5]:%b %Y}: {sum(x > 0 for x in w)}/6, {(math.exp(statistics.fmean(w)) - 1) * 100:+.0f}%")

    rng = random.Random(SEED)
    obs = statistics.fmean(gaps[months.index(m)] for m in p2)
    hits = 0
    for _ in range(N_SHUFFLE):
        tot = 0.0
        for m in p2:
            ds = days_of(m)
            xs = [vals[d]["rev"] for d in ds]
            na = sum(d.day <= 10 for d in ds)
            rng.shuffle(xs)
            tot += math.log(statistics.fmean(xs[na:]) / statistics.fmean(xs[:na]))
        hits += tot / len(p2) >= obs
    print(f"\n{p2_lab}: mean log gap {obs:.3f}; one-sided p with sessions shuffled within each month "
          f"({N_SHUFFLE} shuffles, seed {SEED}) = {hits / N_SHUFFLE:.4f}. It treats sessions as independent "
          f"and the window was picked after looking, so it overstates the evidence.")


if __name__ == "__main__":
    main()
