#!/usr/bin/env python3
"""
When in the month does MCX volume run high or low? (9 Dec 2026)

Pre-registered before any result was looked at:

  Data. mcx_daily_revenue (Jan 2022 -> last complete month) and
  mcx_commodity_daily. Metrics, each per session:
    rev       transaction revenue at today's fees, calc_revenue(fut_notl, opt_prem)
              (Sep 2024 on: options premium is 0 in the 2022-Aug 2024 backfill rows)
    opt_prem  options premium turnover (Sep 2024 on)
    fut_notl  futures notional (Jan 2022 on)
    opt_notl  options notional, summed from mcx_commodity_daily (Jan 2022 on)
  Each session is divided by the median of the ordinary sessions in its calendar
  month (lib/month_profile.month_ratios). Ordinary = lib.calendar.is_ordinary_session
  for 2024+; for 2022-23 (no MCX holiday calendar) a weekday that is not a US
  market-holiday session and is not below 0.4x its month's median total (the
  part days and Muhurat). Months with < 12 ordinary sessions are left out.

  Axes. cal (1-5 ... 26-end), wom (W1-W5), tdom (D1-D5 from the start, L1-L5
  from the end), and sessions to expiry E-10..E+5 for CRUDEOIL options, CRUDEOIL
  futures, NATURALGAS options and NATURALGAS futures. Expiry dates come from MCX's
  Bhavcopy ExpiryDate (one FUTCOM + one OPTFUT report per month), not from a rule.

  Test. Day-level log ratios, demeaned within month. For each bucket, the per-
  month mean, then t across months. The family is every bucket of every axis for
  the four metrics. The null shuffles log ratios inside each month (2,000 times)
  and keeps the largest |t| of the family each time.
  A bucket PASSES when
    (1) |t| exceeds the 95th percentile of that max-|t| null (family-wise 5%), and
    (2) its sign is the same in both halves (first half of each metric's months vs
        the second half: 2022-24 vs 2025-26 for the notionals, Sep 2024-Aug 2025
        vs Sep 2025-Nov 2026 for rev / opt_prem).
  Kruskal-Wallis per axis is reported alongside, not used to pass.

  Robustness (reported, not used to pass): a centred 21-session median instead of
  the calendar-month median; per-commodity tables (descriptive only).

Read-only: Supabase reads plus MCX Bhavcopy reads (local only; MCX blocks cloud IPs).

Usage:
  scripts/mcx_uv.sh --extra research python -I research/month_profile.py
  scripts/mcx_uv.sh --extra research python -I research/month_profile.py --cache ~/.cache/mcx-vercel/month_profile
  scripts/mcx_uv.sh --extra research python -I research/month_profile.py --selftest   # flat synthetic data
"""
import os, sys, json, math, argparse, statistics, random
from collections import defaultdict
from datetime import date, timedelta, datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np  # noqa: E402
from scipy import stats  # noqa: E402

from lib import month_profile as mp  # noqa: E402
from lib.calendar import (  # noqa: E402
    is_ordinary_session, is_us_market_holiday, MCX_CALENDAR_YEARS,
)
from lib.mcx_config import supabase_read_all, calc_revenue, _get_mcx_crude_expiry  # noqa: E402

DEFAULT_CACHE = os.path.expanduser("~/.cache/mcx-vercel/month_profile")
N_PERM = 2000
SEED = 20261209
EXP_SERIES = [("crude_opt", "CRUDEOIL", "OPTFUT"), ("crude_fut", "CRUDEOIL", "FUTCOM"),
              ("ng_opt", "NATURALGAS", "OPTFUT"), ("ng_fut", "NATURALGAS", "FUTCOM"),
              ("gold_opt", "GOLD", "OPTFUT"), ("silver_opt", "SILVER", "OPTFUT")]
TEST_EXP = ["crude_opt", "crude_fut", "ng_opt", "ng_fut"]
GROUPS = {"CRUDEOIL": ("CRUDEOIL", "CRUDEOILM"), "NATURALGAS": ("NATURALGAS", "NATGASMINI"),
          "GOLD": ("GOLD", "GOLDM", "GOLDPETAL", "GOLDGUINEA", "GOLDTEN"),
          "SILVER": ("SILVER", "SILVERM", "SILVERMIC", "SILVER100")}
METRICS = ["rev", "opt_prem", "fut_notl", "opt_notl"]


# ─── data ────────────────────────────────────────────────────────────────────

def _load_or(path, fn):
    if path and os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    data = fn()
    if path:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            json.dump(data, f)
    return data


def fetch_supabase():
    rev = supabase_read_all(
        "mcx_daily_revenue",
        "?select=trading_date,fut_notl_cr,opt_prem_cr,total_rev_cr,source&order=trading_date.asc",
        max_rows=5000, newest_first=True)
    com = supabase_read_all(
        "mcx_commodity_daily",
        "?select=trading_date,commodity,instrument_type,turnover_cr,premium_turnover_cr"
        "&order=trading_date.asc", max_rows=200000)
    return {"rev": rev, "com": com}


def fetch_expiries(first: date, last: date):
    """{series: sorted ISO expiry dates} from one FUTCOM and one OPTFUT Bhavcopy per
    month (each report lists every live contract, several months ahead)."""
    from lib.mcx_bhavcopy import new_bhavcopy_session, fetch_day
    s = new_bhavcopy_session()
    found = defaultdict(set)
    m = date(first.year, first.month, 1)
    while m <= last:
        for inst in ("FUTCOM", "OPTFUT"):
            for k in range(1, 9):                     # first day of the month with a report
                d = m + timedelta(days=k - 1)
                if d.weekday() >= 5:
                    continue
                rows = fetch_day(s, d.isoformat(), inst)
                if not rows:
                    continue
                for r in rows:
                    sym = str(r.get("Symbol") or "").strip()
                    for name, base, i in EXP_SERIES:
                        if sym == base and inst == i:
                            found[name].add(datetime.strptime(r["ExpiryDate"].strip(), "%d%b%Y").date().isoformat())
                break
        print(f"  expiries: {m:%Y-%m} done", file=sys.stderr)
        m = date(m.year + (m.month == 12), m.month % 12 + 1, 1)
    return {k: sorted(v) for k, v in found.items()}


def build_frame(raw):
    """{date: {metric: value}}, the session list, the ordinary set, excluded days."""
    vals = defaultdict(dict)
    for r in raw["rev"]:
        d = date.fromisoformat(r["trading_date"])
        fut, prem = r.get("fut_notl_cr") or 0, r.get("opt_prem_cr") or 0
        if fut > 0:
            vals[d]["fut_notl"] = fut
        if prem > 0 and d >= date(2024, 9, 1):
            vals[d]["opt_prem"] = prem
            vals[d]["rev"] = calc_revenue(fut, prem)[2]
    com = defaultdict(float)
    for r in raw["com"]:
        d = date.fromisoformat(r["trading_date"])
        inst, c = r["instrument_type"], r["commodity"]
        if inst in ("OPTFUT", "OPTIDX"):
            vals[d]["opt_notl"] = vals[d].get("opt_notl", 0) + (r.get("turnover_cr") or 0)
        for g, members in GROUPS.items():
            if c in members:
                key = f"{g.lower()}_{'opt' if inst == 'OPTFUT' else 'fut'}"
                vals[d][key] = vals[d].get(key, 0) + (r.get("turnover_cr") or 0)
    sessions = sorted(vals)
    # ordinary sessions
    month_tot = defaultdict(list)
    for d in sessions:
        month_tot[(d.year, d.month)].append(vals[d].get("fut_notl", 0) + vals[d].get("opt_notl", 0))
    month_med = {k: statistics.median(v) for k, v in month_tot.items()}
    ordinary, excluded = set(), []
    for d in sessions:
        if d.year in MCX_CALENDAR_YEARS:
            ok = is_ordinary_session(d)
            why = "calendar"
        else:
            tot = vals[d].get("fut_notl", 0) + vals[d].get("opt_notl", 0)
            low = tot < 0.4 * month_med[(d.year, d.month)]
            ok = d.weekday() < 5 and not is_us_market_holiday(d) and not low
            why = "low<0.4x" if low else ("us_holiday" if is_us_market_holiday(d) else "weekend")
        if ok:
            ordinary.add(d)
        else:
            excluded.append((d.isoformat(), why))
    return vals, sessions, ordinary, excluded


# ─── axes ────────────────────────────────────────────────────────────────────

def axes_for(sessions, expiries):
    tdom = mp.tdom_labels(sessions)
    ax = {
        "cal": (lambda d: mp.cal_bucket(d), mp.CAL_BUCKETS),
        "wom": (lambda d: mp.wom_bucket(d), mp.WOM_BUCKETS),
        "tdom_start": (lambda d: tdom[d][0] if int(tdom[d][0][1:]) <= 5 else None, [f"D{i}" for i in range(1, 6)]),
        "tdom_end": (lambda d: tdom[d][1] if int(tdom[d][1][1:]) <= 5 else None, [f"L{i}" for i in range(5, 0, -1)]),
    }
    order = [mp.exp_label(o) for o in range(mp.EXP_RANGE[0], mp.EXP_RANGE[1] + 1)]
    for name, _, _ in EXP_SERIES:
        offs = mp.expiry_offsets(sessions, expiries.get(name, []))
        ax[f"exp_{name}"] = ((lambda o: (lambda d: mp.exp_label(o[d]) if d in o else None))(offs), order)
    return ax


# ─── tests ───────────────────────────────────────────────────────────────────

def demeaned_logs(ratios):
    """dates, month index, log ratio demeaned within month."""
    ds = sorted(ratios)
    x = np.log(np.array([ratios[d] for d in ds]))
    mkeys = sorted({(d.year, d.month) for d in ds})
    midx = {k: i for i, k in enumerate(mkeys)}
    m = np.array([midx[(d.year, d.month)] for d in ds])
    sums = np.bincount(m, weights=x)
    cnt = np.bincount(m)
    return ds, m, x - (sums / cnt)[m], len(mkeys)


def bucket_t(x, m, b, nb, nm):
    """t across months of the per-month bucket mean of x, per bucket (NaN when n < 3)."""
    valid = b >= 0
    key = b[valid] * nm + m[valid]
    s = np.bincount(key, weights=x[valid], minlength=nb * nm).reshape(nb, nm)
    c = np.bincount(key, minlength=nb * nm).reshape(nb, nm)
    with np.errstate(invalid="ignore", divide="ignore"):
        mm = np.where(c > 0, s / np.maximum(c, 1), np.nan)
        n = (c > 0).sum(1)
        mean = np.nanmean(mm, 1)
        sd = np.nanstd(mm, 1, ddof=1)
        t = mean / (sd / np.sqrt(n))
    t[n < 3] = np.nan
    return t, mean, n


def family(metric_ratios, axes, test_axes):
    """Arrays per (metric, axis) for the permutation test."""
    fam = []
    for metric, ratios in metric_ratios.items():
        ds, m, x, nm = demeaned_logs(ratios)
        for an in test_axes:
            fn, order = axes[an]
            idx = {lab: i for i, lab in enumerate(order)}
            b = np.array([idx.get(fn(d), -1) if fn(d) is not None else -1 for d in ds])
            fam.append({"metric": metric, "axis": an, "order": order, "ds": ds, "m": m, "x": x,
                        "nm": nm, "b": b, "nb": len(order)})
    return fam


def permutation_max_t(fam, n_perm=N_PERM, seed=SEED):
    rng = np.random.default_rng(seed)
    # one within-month shuffle per metric per permutation (all axes of a metric share it)
    by_metric = defaultdict(list)
    for f in fam:
        by_metric[f["metric"]].append(f)
    maxes = np.zeros(n_perm)
    for p in range(n_perm):
        mx = 0.0
        for metric, fs in by_metric.items():
            m, x = fs[0]["m"], fs[0]["x"]
            key = m + rng.random(len(m))          # sort inside month by a random key
            perm = np.argsort(key, kind="stable")
            order_m = np.argsort(m, kind="stable")
            xs = np.empty_like(x)
            xs[order_m] = x[perm]                # month blocks are contiguous in both orders
            for f in fs:
                t, _, _ = bucket_t(xs, m, f["b"], f["nb"], f["nm"])
                v = np.nanmax(np.abs(t)) if np.isfinite(t).any() else 0
                mx = max(mx, v)
        maxes[p] = mx
    return maxes


def halves_sign(f, cut):
    """Bucket means of demeaned log ratio in months before and after `cut` (date)."""
    first = np.array([d < cut for d in f["ds"]])
    out = []
    for sel in (first, ~first):
        mk = np.unique(f["m"][sel])
        remap = {k: i for i, k in enumerate(mk)}
        m2 = np.array([remap[k] for k in f["m"][sel]])
        _, mean, n = bucket_t(f["x"][sel], m2, f["b"][sel], f["nb"], len(mk))
        out.append(mean)
    return out


def metric_cut(ratios):
    months = sorted({(d.year, d.month) for d in ratios})
    y, mo = months[len(months) // 2]
    return date(y, mo, 1)


# ─── report helpers ──────────────────────────────────────────────────────────

def pct(v):
    return "" if v is None else f"{(v - 1) * 100:+.1f}%"


def print_profile(title, rows):
    print(f"\n{title}")
    print("| bucket | n days | n months | mean | 95% CI | median day |")
    print("|---|---|---|---|---|---|")
    for r in rows:
        ci = "" if r["lo"] is None else f"{pct(r['lo'])} … {pct(r['hi'])}"
        print(f"| {r['bucket']} | {r['n_days']} | {r['n_months']} | {pct(r['mean'])} | {ci} | {pct(r['median'])} |")


def centred_ratios(values, ordinary, sessions, half=10):
    """Robustness: value / median of the ordinary sessions in a centred 21-session window."""
    ords = [d for d in sessions if d in ordinary and values.get(d)]
    out = {}
    for i, d in enumerate(ords):
        win = ords[max(0, i - half): i + half + 1]
        if len(win) < 2 * half + 1:
            continue
        out[d] = values[d] / statistics.median(values[w] for w in win)
    return out


# ─── self-test ───────────────────────────────────────────────────────────────

def selftest():
    """Flat lognormal data on the real calendar shape: nothing should pass (run 20x)."""
    rng = random.Random(1)
    sessions = []
    d = date(2022, 1, 3)
    while d < date(2026, 12, 1):
        if d.weekday() < 5:
            sessions.append(d)
        d += timedelta(days=1)
    expiries = {n: [date(y, m, 19).isoformat() for y in range(2022, 2027) for m in range(1, 13)] for n, _, _ in EXP_SERIES}
    axes = axes_for(sessions, expiries)
    test_axes = ["cal", "wom", "tdom_start", "tdom_end"] + [f"exp_{n}" for n in TEST_EXP]
    hits = 0
    for run in range(20):
        mr = {}
        for metric in METRICS:
            vals = {s: math.exp(rng.gauss(0, 0.25)) for s in sessions}
            mr[metric] = mp.month_ratios(vals, set(sessions))
        fam = family(mr, axes, test_axes)
        null = permutation_max_t(fam, n_perm=300, seed=run)
        crit = np.quantile(null, 0.95)
        obs = max(np.nanmax(np.abs(bucket_t(f["x"], f["m"], f["b"], f["nb"], f["nm"])[0])) for f in fam)
        hits += obs > crit
    print(f"selftest: {hits}/20 flat runs had any bucket past the family-wise 5% line (expect ~1)")


# ─── main ────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=None, help="folder for the fetched rows and expiries (reused if present)")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--perm", type=int, default=N_PERM)
    a = ap.parse_args()
    if a.selftest:
        selftest()
        return

    raw = _load_or(a.cache and os.path.join(a.cache, "rows.json"), fetch_supabase)
    vals, sessions, ordinary, excluded = build_frame(raw)
    last_month_start = date(sessions[-1].year, sessions[-1].month, 1)
    expiries = _load_or(a.cache and os.path.join(a.cache, "expiries.json"),
                        lambda: fetch_expiries(date(2021, 12, 1), sessions[-1]))

    print(f"# Month profile — {sessions[0]} to {sessions[-1]}, {len(sessions)} sessions, "
          f"{len(ordinary)} ordinary; {len(excluded)} excluded")
    print("excluded (2022-23 rule-based):", [e for e in excluded if e[0] < "2024"])

    # 19th-rule check for CRUDEOIL futures
    cf = expiries.get("crude_fut", [])
    mism = []
    for e in cf:
        y, m = int(e[:4]), int(e[5:7])
        rule = _get_mcx_crude_expiry(y, m).date().isoformat()
        if rule != e:
            mism.append((e, rule))
    print(f"\nCRUDEOIL futures expiries from Bhavcopy: {len(cf)}; '19th or the day before' rule wrong on "
          f"{len(mism)}: {mism}")
    for n, _, _ in EXP_SERIES:
        es = [e for e in expiries.get(n, []) if e <= sessions[-1].isoformat()]
        days = [int(e[8:]) for e in es]
        if days:
            print(f"  {n}: {len(es)} expiries, day of month {min(days)}-{max(days)}, median {statistics.median(days)}")

    axes = axes_for(sessions, expiries)
    metric_ratios = {}
    for metric in METRICS:
        v = {d: x[metric] for d, x in vals.items() if metric in x and d < last_month_start}
        metric_ratios[metric] = mp.month_ratios(v, ordinary)

    for metric in METRICS:
        r = metric_ratios[metric]
        months = sorted({(d.year, d.month) for d in r})
        print(f"\n## {metric}: {len(r)} sessions in {len(months)} months ({months[0]} – {months[-1]})")
        for an, (fn, order) in axes.items():
            print_profile(f"{metric} by {an}", mp.summarise(r, fn, order))
            ds = sorted(r)
            groups = defaultdict(list)
            for d in ds:
                lab = fn(d)
                if lab is not None:
                    groups[lab].append(math.log(r[d]))
            gs = [g for g in groups.values() if len(g) >= 5]
            if len(gs) >= 2:
                h, p = stats.kruskal(*gs)
                print(f"Kruskal-Wallis: H = {h:.1f}, p = {p:.3g}")

    # family-wise permutation test
    test_axes = ["cal", "wom", "tdom_start", "tdom_end"] + [f"exp_{n}" for n in TEST_EXP]
    fam = family(metric_ratios, axes, test_axes)
    null = permutation_max_t(fam, n_perm=a.perm)
    crit = float(np.quantile(null, 0.95))
    print(f"\n## Family-wise test: {sum(np.isfinite(bucket_t(f['x'], f['m'], f['b'], f['nb'], f['nm'])[0]).sum() for f in fam)} "
          f"buckets, {a.perm} within-month shuffles; 95th percentile of max |t| = {crit:.2f}")
    print("| metric | axis | bucket | mean log ratio | t | n months | perm p | first half | second half | PASS |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    passes = []
    for f in fam:
        t, mean, n = bucket_t(f["x"], f["m"], f["b"], f["nb"], f["nm"])
        cut = metric_cut(metric_ratios[f["metric"]])
        h1, h2 = halves_sign(f, cut)
        for i, lab in enumerate(f["order"]):
            if not np.isfinite(t[i]):
                continue
            p = float((null >= abs(t[i])).mean())
            same = np.sign(h1[i]) == np.sign(h2[i]) and np.isfinite(h1[i]) and np.isfinite(h2[i])
            ok = abs(t[i]) > crit and same
            if abs(t[i]) >= 2 or ok:
                print(f"| {f['metric']} | {f['axis']} | {lab} | {mean[i]*100:+.1f}% | {t[i]:+.2f} | {n[i]} | {p:.3f} | "
                      f"{h1[i]*100:+.1f}% | {h2[i]*100:+.1f}% | {'PASS' if ok else ''} |")
            if ok:
                passes.append((f["metric"], f["axis"], lab, round(float(mean[i]) * 100, 1), round(float(t[i]), 2)))
    print(f"\nPASSED ({len(passes)}): {passes}")
    print("(table lists |t| >= 2 or PASS; mean log ratio ≈ % above/below the month's typical day)")

    # robustness: centred window
    print("\n## Robustness: centred 21-session median instead of the calendar-month median")
    for metric in ("rev", "fut_notl", "opt_notl"):
        v = {d: x[metric] for d, x in vals.items() if metric in x and d < last_month_start}
        cr = centred_ratios(v, ordinary, sessions)
        for an in ("cal", "tdom_end", "exp_crude_opt"):
            fn, order = axes[an]
            print_profile(f"{metric} by {an} (centred)", mp.summarise(cr, fn, order))

    # revenue share by calendar bucket
    print("\n## Share of each month's revenue by calendar bucket (complete months, Sep 2024 on)")
    shares, dshares = defaultdict(list), defaultdict(list)
    by_m = defaultdict(list)
    for d, x in vals.items():
        if "rev" in x and d < last_month_start:
            by_m[(d.year, d.month)].append((d, x["rev"]))
    for rows in by_m.values():
        tot = sum(v for _, v in rows)
        for b in mp.CAL_BUCKETS:
            sel = [v for d, v in rows if mp.cal_bucket(d) == b]
            shares[b].append(sum(sel) / tot)
            dshares[b].append(len(sel) / len(rows))
    print("| bucket | share of revenue | share of sessions | ratio |")
    print("|---|---|---|---|")
    for b in mp.CAL_BUCKETS:
        s, ds_ = statistics.mean(shares[b]), statistics.mean(dshares[b])
        print(f"| {b} | {s*100:.1f}% | {ds_*100:.1f}% | {s/ds_:.3f} |")

    # per-commodity (descriptive)
    print("\n## Per commodity (descriptive): notional by sessions to its own options expiry")
    for g, exp_name in (("crudeoil", "crude_opt"), ("naturalgas", "ng_opt"), ("gold", "gold_opt"), ("silver", "silver_opt")):
        for kind in ("opt", "fut"):
            key = f"{g}_{kind}"
            v = {d: x[key] for d, x in vals.items() if x.get(key) and d < last_month_start}
            r = mp.month_ratios(v, ordinary)
            fn, order = axes[f"exp_{exp_name}"]
            print_profile(f"{key} by exp_{exp_name}", mp.summarise(r, fn, order))
            fn, order = axes["cal"]
            print_profile(f"{key} by cal", mp.summarise(r, fn, order))


if __name__ == "__main__":
    main()
