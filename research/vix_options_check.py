#!/usr/bin/env python3
"""Independent checks for research/vix_options_signals.py (prereg section H).

Reads the raw caches with its own parsing and the run's OUT_JSON, then:
  1. recomputes one VIX, one IV-rank, one PCR and one volume signal day by hand (bisection Black-76);
  2. recomputes every counted episode return from raw closes and compares n / mean excess / t;
  3. look-ahead: features on inputs truncated at t (50 days) and with noise after t (3 days);
  4. alignment: axis, holidays, expiries, split, UDiFF units, Dhan stitching, VIX sources.
Exits non-zero if any assertion fails.

Run:
  scripts/mcx_uv.sh --extra research python -I research/vix_options_check.py OUT_JSON [--quick]
"""
from __future__ import annotations
import copy, csv, json, math, os, random, sys, datetime as dt
from collections import defaultdict
from functools import reduce
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import numpy as np

CACHE = Path(os.environ.get("VIX_OPTIONS_CACHE", Path.home() / ".cache" / "mcx-vercel" / "vix_options"))
FAILS: list[str] = []


def check(ok: bool, msg: str):
    print(("  PASS " if ok else "  FAIL ") + msg)
    if not ok:
        FAILS.append(msg)


def nan_eq(a, b, tol):
    if a is None or b is None:
        return a is None and b is None
    if a != a or b != b:
        return a != a and b != b
    return abs(a - b) <= tol


# ───────────────────────────────────────── independent raw loaders
def raw_dhan(name):
    r = json.loads((CACHE / "dhan" / f"{name}.json").read_text())
    out = {}
    for ts, c in zip(r["timestamp"], r["close"]):
        d = (dt.datetime(1970, 1, 1) + dt.timedelta(seconds=ts, hours=5, minutes=30)).date().isoformat()
        out[d] = float(c)
    return out


def raw_yf(name):
    return {r["date"]: float(r["Close"]) for r in csv.DictReader(open(CACHE / "yf" / f"{name}.csv"))
            if r["Close"] not in ("", "nan")}


def raw_bhav():
    """{date: [row dicts]} with floats, last duplicate wins, plus lot per (date, expiry) by gcd."""
    rows = {}
    for r in csv.DictReader(open(CACHE / "bhav" / "mcx_fo.csv")):
        rows[(r["date"], r["inst"], r["expiry"], float(r["strike"] or 0), r["opt"])] = r
    f = lambda s: float(s) if s not in ("", "-") else float("nan")
    out = defaultdict(list)
    for (d, inst, e, k, o), r in rows.items():
        out[d].append(dict(inst=inst, expiry=e, strike=k, opt=o, fmt=r["fmt"], close=f(r["close"]), settle=f(r["settle"]),
                           contracts=f(r["contracts"]), qty=f(r["qty"]), value=f(r["value"]), oi=f(r["oi"]),
                           lot_pub=f(r["lot"]), undl=f(r["undl"])))
    life = defaultdict(int)   # lot: published (UDiFF) or gcd of the contract's OI over its life, per split segment
    for d, rs in out.items():
        for x in rs:
            if x["oi"] == x["oi"] and x["oi"] > 0:
                life[(x["expiry"], d >= "2026-01-02")] = math.gcd(life[(x["expiry"], d >= "2026-01-02")], int(round(x["oi"])))
    for d, rs in out.items():
        for x in rs:
            lot = x["lot_pub"] if x["lot_pub"] == x["lot_pub"] and x["lot_pub"] > 0 else life.get((x["expiry"], d >= "2026-01-02"))
            cnt = x["contracts"] if x["fmt"] == "old" else x["qty"]
            x["sh"] = cnt * lot if lot and cnt == cnt else float("nan")
            x["tr"] = cnt == cnt and cnt > 0
    return out


# ───────────────────────────────────────── independent option maths (bisection)
def ncdf(x):
    return 0.5 * math.erfc(-x / math.sqrt(2))


def b76_price(F, K, T, s, call, r=0.065):
    v = s * math.sqrt(T)
    d1 = math.log(F / K) / v + v / 2
    d2 = d1 - v
    df = math.exp(-r * T)
    return df * (F * ncdf(d1) - K * ncdf(d2)) if call else df * (K * ncdf(-d2) - F * ncdf(-d1))


def iv_bisect(p, F, K, T, call):
    df = math.exp(-0.065 * T)
    lo_b = df * max(F - K, 0) if call else df * max(K - F, 0)
    hi_b = df * F if call else df * K
    if not (p > lo_b + 1e-9 and p < hi_b):
        return float("nan")
    lo, hi = 1e-4, 5.0
    if (b76_price(F, K, T, lo, call) - p) * (b76_price(F, K, T, hi, call) - p) > 0:
        return float("nan")
    for _ in range(200):
        mid = (lo + hi) / 2
        if b76_price(F, K, T, mid, call) > p:
            hi = mid
        else:
            lo = mid
    return (lo + hi) / 2


def iv30_by_hand(d, rs, verbose=False):
    fut = {}
    for x in rs:
        if x["inst"] == "FUTSTK":
            p = x["close"] if x["close"] == x["close"] and x["close"] > 0 else x["settle"]
            if p == p and p > 0:
                fut[x["expiry"]] = p
    legs = defaultdict(dict)
    for x in rs:
        if x["inst"] == "OPTSTK" and x["opt"] in ("CE", "PE"):
            legs[x["expiry"]][(x["strike"], x["opt"])] = x
    atm = {}
    for e in sorted(legs):
        if e not in fut:
            continue
        T = (dt.date.fromisoformat(e) - dt.date.fromisoformat(d)).days / 365
        if T < 1 / 365:
            continue
        F = fut[e]
        ks = sorted({k for k, _ in legs[e]})
        sel = [k for k in ks if k <= F][-1:] + [k for k in ks if k > F][:1]
        pts, traded = [], False
        for k in sel:
            v = []
            for o in ("CE", "PE"):
                x = legs[e].get((k, o))
                if not x:
                    continue
                p = x["close"] if x["tr"] and x["close"] == x["close"] and x["close"] > 0 else x["settle"]
                iv = iv_bisect(p, F, k, T, o == "CE")
                traded = traded or x["tr"]
                if verbose:
                    print(f"      {e} K {k:g} {o}: {'traded' if x['tr'] else 'settle'} price {p} F {F} T {T:.4f} → IV {iv:.5f}")
                if iv == iv:
                    v.append(iv)
            if v:
                pts.append((k, sum(v) / len(v)))
        if traded and pts:
            atm[e] = (T, pts[0][1] + (pts[1][1] - pts[0][1]) * (F - pts[0][0]) / (pts[1][0] - pts[0][0])
                      if len(pts) == 2 else pts[0][1])
    el = sorted([(T, s, e) for e, (T, s) in atm.items() if T >= 7 / 365])
    if not el:
        return float("nan")
    t30 = 30 / 365
    lo = [x for x in el if x[0] <= t30]
    hi = [x for x in el if x[0] > t30]
    if lo and hi:
        (T1, s1, _), (T2, s2, _) = lo[-1], hi[0]
        w = s1 * s1 * T1 + (s2 * s2 * T2 - s1 * s1 * T1) * (t30 - T1) / (T2 - T1)
        return math.sqrt(w / t30)
    return (hi[0] if hi else lo[-1])[1]


def window_vals(arr, i, L):
    w = [v for v in arr[max(0, i - L):i] if v == v]
    return w if len(w) >= math.ceil(0.8 * L) else None


def pct_of(x, w):
    return 100.0 * (sum(v < x for v in w) + 0.5 * sum(v == x for v in w)) / len(w)


# ───────────────────────────────────────── main
def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    quick = "--quick" in sys.argv
    J = json.loads(Path(args[0]).read_text())
    dates, close_j = J["dates"], J["close"]
    feats, conds, results = J["features"], J["conditions"], J["results"]
    N = len(dates)
    import vix_options_signals as V

    print("## 0. Axis rebuilt independently")
    nifty = raw_dhan("nifty")
    axis = sorted(d for d in nifty if d >= V.AXIS_START and d not in V.DROP_SESSIONS)
    check(axis == dates, f"axis = Dhan Nifty sessions from {V.AXIS_START} minus {len(V.DROP_SESSIONS)} special sessions ({len(axis)} rows)")
    eq = raw_dhan("mcx_eq")
    check(all(nan_eq(eq.get(d, float("nan")), c, 1e-9) for d, c in zip(dates, close_j)), "closes = raw Dhan NSE_EQ closes")
    vd, vy = raw_dhan("vix"), raw_yf("vix")
    vx = [vd[d] if vd.get(d, 0) > 0 else (vy[d] if vy.get(d, 0) > 0 else float("nan")) for d in dates]
    check(all(nan_eq(a, b, 1e-9) for a, b in zip(vx, J["vix"])), f"VIX = raw Dhan, yfinance on {len(J['vix_filled'])} listed days")

    bh = raw_bhav()
    idx = {d: i for i, d in enumerate(dates)}

    def best_start(fam, ind_prefix=None):
        cands = [r for r in results if r["family"] == fam and r["h"]["20"]["n"] >= 6 and r["h"]["20"].get("t") is not None
                 and (ind_prefix is None or r["indicator"].startswith(ind_prefix))]
        b = max(cands, key=lambda r: abs(r["h"]["20"]["t"]))
        return b, idx[b["h"]["20"]["counted"][0]]

    print("\n## 1. Hand recomputation from raw rows")
    # 1a VIX z
    b, i = best_start("V2", "VIX z state")
    L = int(b["label"].split("z")[1].split()[0])
    w = window_vals(vx, i, L)
    z = (vx[i] - np.mean(w)) / np.std(w, ddof=1)
    print(f"  VIX day: {dates[i]} ({b['label']}). VIX {vx[i]}; prior {L} rows {dates[i - L]} → {dates[i - 1]}: "
          f"mean {np.mean(w):.4f}, SD {np.std(w, ddof=1):.4f}, first/last {w[0]}/{w[-1]} → z {z:.6f}")
    check(nan_eq(z, feats[f"vix_z{L}"][i], 1e-6), f"VIX z{L} on {dates[i]}: hand {z:.6f} vs run {feats[f'vix_z{L}'][i]:.6f}")
    w250 = window_vals(vx, i, 250)
    p = pct_of(vx[i], w250)
    check(nan_eq(p, feats["vix_pct250"][i], 1e-6), f"VIX pct250 on {dates[i]}: hand {p:.4f} vs run {feats['vix_pct250'][i]:.4f}")
    c_on = conds[b["label"]]["v"][i] == 1
    check(c_on, f"condition '{b['label']}' is on at {dates[i]}")
    # 1b IV rank
    b, i = best_start("O1", "IV30 rank")
    L = int(b["label"].split("rank")[1].split()[0])
    print(f"  IV-rank day: {dates[i]} ({b['label']}); legs used today:")
    ivt = iv30_by_hand(dates[i], bh[dates[i]], verbose=True)
    hist = [iv30_by_hand(dates[j], bh[dates[j]]) if dates[j] in bh else float("nan") for j in range(i - L, i)]
    wv = [v for v in hist if v == v]
    rk = (ivt - min(wv)) / (max(wv) - min(wv))
    print(f"    IV30 hand {ivt:.6f}; prior {L} rows: {len(wv)} valid, min {min(wv):.5f}, max {max(wv):.5f} → rank {rk:.6f}")
    check(nan_eq(ivt, J["option_raw"]["iv30"][i], 1e-4), f"IV30 on {dates[i]}: hand {ivt:.6f} vs run {J['option_raw']['iv30'][i]:.6f}")
    check(nan_eq(rk, feats[f"iv30_rank{L}"][i], 1e-3), f"IV30 rank{L}: hand {rk:.5f} vs run {feats[f'iv30_rank{L}'][i]:.5f}")
    mism = sum(1 for j, v in zip(range(i - L, i), hist) if not nan_eq(v, J["option_raw"]["iv30"][j], 1e-4))
    check(mism == 0, f"IV30 hand = run on all {L} prior rows (mismatches {mism})")
    # 1c PCR
    b, i = best_start("O4")
    key = "pcr_oi" if "OI" in b["label"] else "pcr_vol"
    L = int(b["label"].split("pct")[1].split()[0])

    def pcr(d):
        rs = [x for x in bh.get(d, []) if x["inst"] == "OPTSTK"]
        if key == "pcr_oi":
            pu = sum(x["oi"] for x in rs if x["opt"] == "PE" and x["oi"] == x["oi"])
            ca = sum(x["oi"] for x in rs if x["opt"] == "CE" and x["oi"] == x["oi"])
        else:
            pu = sum(x["sh"] for x in rs if x["opt"] == "PE" and x["sh"] == x["sh"])
            ca = sum(x["sh"] for x in rs if x["opt"] == "CE" and x["sh"] == x["sh"])
        return pu / ca if ca > 0 else float("nan"), pu, ca
    v0, pu, ca = pcr(dates[i])
    hist = [pcr(dates[j])[0] for j in range(i - L, i)]
    wv = [v for v in hist if v == v]
    pp = pct_of(v0, wv) if len(wv) >= math.ceil(0.8 * L) else float("nan")
    print(f"  PCR day: {dates[i]} ({b['label']}): puts {pu:,.0f} / calls {ca:,.0f} = {v0:.5f}; pct{L} {pp:.3f}")
    check(nan_eq(v0, J["option_raw"][key][i], 1e-9), f"{key} hand = run on {dates[i]}")
    check(nan_eq(pp, feats[f"{key}_pct{L}"][i], 1e-6), f"{key}_pct{L} hand {pp:.4f} vs run {feats[f'{key}_pct{L}'][i]:.4f}")
    # 1d volume notional
    b, i = best_start("O6")
    d = dates[i]
    fut = {x["expiry"]: (x["close"] if x["close"] == x["close"] and x["close"] > 0 else x["settle"])
           for x in bh[d] if x["inst"] == "FUTSTK"}
    fn = fut[min(fut)]
    vo = sum(x["sh"] * fut.get(x["expiry"], fn) for x in bh[d] if x["inst"] == "OPTSTK" and x["sh"] == x["sh"])
    vf = sum(x["sh"] * fut.get(x["expiry"], fn) for x in bh[d] if x["inst"] == "FUTSTK" and x["sh"] == x["sh"])
    print(f"  Volume day: {d} ({b['label']}): option notional ₹{vo / 1e7:,.1f} Cr, futures ₹{vf / 1e7:,.1f} Cr "
          f"(format {bh[d][0]['fmt']})")
    check(nan_eq(vo, J["option_raw"]["vol_opt"][i], 1e-3) and nan_eq(vf, J["option_raw"]["vol_fut"][i], 1e-3),
          f"notional volume hand = run on {d}")
    # 1e the entry/exit of that day's episode
    h = 20
    r = eq[dates[i + 1 + h]] / eq[dates[i + 1]] - 1
    print(f"  Its 20d episode: enter {dates[i + 1]} close {eq[dates[i + 1]]}, exit {dates[i + 1 + h]} close "
          f"{eq[dates[i + 1 + h]]} → {r:+.4%}")

    print("\n## 2. Every counted episode recomputed from raw closes")
    samples = J["samples"]
    worst = 0.0
    nchk = 0
    for row in results:
        fam = samples[f"{row['family']}|{row['indicator']}"]
        com = fam["common"]
        for hs, st in row["h"].items():
            h = int(hs)
            rets_all = [eq[dates[j + 1 + h]] / eq[dates[j + 1]] - 1 for j in com if j + 1 + h < N]
            base = float(np.mean(rets_all))
            if abs(base - fam["base"][hs]) >= 1e-12:
                FAILS.append(f"base {row['family']} {row['indicator']} {h}")
            ex = np.array([eq[dates[idx[c] + 1 + h]] / eq[dates[idx[c] + 1]] - 1 for c in st["counted"]]) - base
            if len(ex) != st["n"]:
                FAILS.append(f"n {row['label']} {h}")
            if len(ex):
                worst = max(worst, abs(ex.mean() - st["mean_ex"]))
                if len(ex) >= 2 and ex.std(ddof=1) > 0:
                    t = ex.mean() / (ex.std(ddof=1) / math.sqrt(len(ex)))
                    worst = max(worst, abs(t - st["t"]) * 1e-3)
            # run starts and the non-overlap rule, from the stored condition series
            v = conds[row["label"]]["v"]
            starts, prev = [], False
            for j in com:
                on = v[j] == 1
                if on and not prev:
                    starts.append(dates[j])
                prev = on
            if starts != st["starts"]:
                FAILS.append(f"starts {row['label']} {h}")
            last, cnt = -10 ** 9, []
            for s_ in starts:
                j = idx[s_]
                if j - last >= h and j + 1 + h < N:
                    cnt.append(s_); last = j
            if cnt != st["counted"]:
                FAILS.append(f"counted {row['label']} {h}")
            nchk += 1
    sec2 = [f for f in FAILS if f.split()[0] in ("base", "n", "starts", "counted")]
    check(worst < 1e-9 and not sec2, f"{nchk} condition×horizon cells: base, n, starts, counted, mean excess and t match "
                                     f"(largest gap {worst:.1e}; {len(sec2)} mismatches {sec2[:3]})")

    print("\n## 3. Look-ahead")
    axis_full = V.build_axis()
    by_date, _ = V.load_bhav()
    opt_full = V.option_panel(axis_full, by_date)
    F_full, C_full = V.build_features(axis_full, opt_full)
    same_as_json = all(np.allclose(np.array(F_full[k], float), np.array(feats[k], float), equal_nan=True, atol=0, rtol=0)
                       for k in feats)
    check(same_as_json, "features rebuilt in this process = OUT_JSON (bit for bit)")
    rng = random.Random(11)
    opt_rows = [i for i in range(N) if dates[i] >= J["opt_start"]]
    v_rows = [i for i in range(N) if dates[i] >= J["eval_start"]]
    sample = sorted(rng.sample(v_rows, 5 if quick else 25) + rng.sample(opt_rows, 5 if quick else 25))
    bad = []

    def trunc_axis(t):
        a = {k: (v[:t + 1] if isinstance(v, (list, np.ndarray)) and len(v) == N else v) for k, v in axis_full.items()}
        return a
    for t in sample:
        a = trunc_axis(t)
        bd = {d: rs for d, rs in by_date.items() if d <= dates[t]}
        Ft, Ct = V.build_features(a, V.option_panel(a, bd))
        for k in F_full:
            if not nan_eq(float(Ft[k][t]), float(F_full[k][t]), 0):
                bad.append((dates[t], k, Ft[k][t], F_full[k][t]))
        for (c1, c2) in zip(Ct, C_full):
            if not nan_eq(float(c1[3][t]), float(c2[3][t]), 0):
                bad.append((dates[t], c1[2]))
    check(not bad, f"truncation at {len(sample)} random days: every feature and condition at t unchanged {bad[:5]}")
    bad = []
    nrng = np.random.default_rng(5)
    for t in rng.sample(opt_rows[300:-30], 3):
        a = copy.deepcopy(axis_full)
        for k in ("close", "vix", "nifty"):
            a[k] = a[k].copy()
            a[k][t + 1:] *= nrng.uniform(0.5, 1.5, N - t - 1)
        bd = {}
        for d, rs in by_date.items():
            if d <= dates[t]:
                bd[d] = rs
            else:
                bd[d] = [dict(x, close=x["close"] * nrng.uniform(0.5, 1.5), settle=x["settle"] * nrng.uniform(0.5, 1.5),
                              oi=x["oi"] * nrng.uniform(0.5, 1.5), vol_sh=x["vol_sh"] * nrng.uniform(0.5, 1.5)) for x in rs]
        Fn, Cn = V.build_features(a, V.option_panel(a, bd))
        for k in F_full:
            x1, x2 = np.array(Fn[k][:t + 1], float), np.array(F_full[k][:t + 1], float)
            if not np.array_equal(x1, x2, equal_nan=True):
                bad.append((dates[t], k))
    check(not bad, f"noise after t on 3 days: nothing at or before t changes {bad[:5]}")
    rd = J["adr"]["rev_date"]
    check(all(r is None or r <= d for r, d in zip(rd, dates)), "as-of revenue date never after the NSE date")

    print("\n## 4. Alignment")
    import adr_bands_followup as FU
    rev_rows, _ = FU.load()
    rev_d = [d for d, _ in rev_rows]
    rs_ = set(rev_d)
    ax = set(dates)
    mcx_only = [d for d in rev_d if d not in ax]
    ov_days = [d for d, r in zip(dates, rd) if r is not None and d >= rev_d[0]]
    nse_only = [d for d in ov_days if d not in rs_]
    print(f"  MCX revenue days that are not NSE sessions: {len(mcx_only)} {mcx_only[:12]}")
    print(f"  NSE sessions (from {rev_d[0]}) with no same-date revenue row (MCX shut or row missing): {len(nse_only)} {nse_only[:12]}")
    check(all(rd[idx[d]] < d for d in nse_only), "those NSE days use the previous revenue date")
    bd_extra = sorted(d for d in bh if d not in ax)
    print(f"  Bhav dates off the axis: {bd_extra}")
    check(all(d in V.DROP_SESSIONS for d in bd_extra), "bhav dates off the axis are only dropped special sessions")
    gaps = [d for d in dates if d >= J["opt_start"] and d not in bh]
    print(f"  Axis days in the options sample with no MCX bhav rows: {len(gaps)} {gaps[:10]}")
    exps = J["iv30_expiries"]
    bad_t = [(dates[i], e) for i, es in enumerate(exps) if es for e in es
             if (dt.date.fromisoformat(e) - dt.date.fromisoformat(dates[i])).days < 7]
    check(not bad_t, f"no IV30 uses an expiry with T < 7 days {bad_t[:5]}")
    iv = np.array(J["option_raw"]["iv30"], float)
    roll, other = [], []
    for i in range(1, N):
        if exps[i] and exps[i - 1] and iv[i] == iv[i] and iv[i - 1] == iv[i - 1]:
            (roll if exps[i] != exps[i - 1] else other).append(abs(iv[i] - iv[i - 1]))
    print(f"  |ΔIV30| on days the expiry pair changes: median {np.median(roll):.4f} (n {len(roll)}); other days "
          f"{np.median(other):.4f} (n {len(other)})")
    if V.SPLIT_DATE in idx and dates[idx[V.SPLIT_DATE] - 1] in bh and V.SPLIT_DATE in bh:
        j = idx[V.SPLIT_DATE]
        f0 = min((x["expiry"], x["close"]) for x in bh[dates[j - 1]] if x["inst"] == "FUTSTK")
        f1 = [x["close"] for x in bh[dates[j]] if x["inst"] == "FUTSTK" and x["expiry"] == f0[0]]
        cr = eq[dates[j]] / eq[dates[j - 1]]
        if f1:
            print(f"  Split {V.SPLIT_DATE}: adjusted close ratio {cr:.4f}; same-expiry future {f0[1]} → {f1[0]} "
                  f"(× 5 = {5 * f1[0] / f0[1]:.4f})")
            check(abs(5 * f1[0] / f0[1] - cr) < 0.02, "futures ratio × 5 ≈ adjusted close ratio across the split")
        crossing = [i for i in range(N) if any(dates[max(0, i - k)] < V.SPLIT_DATE <= dates[i] for k in (5,))]
        check(all(feats["doi_fut5"][i] != feats["doi_fut5"][i] for i in crossing if i - 5 >= 0),
              f"futures OI 5d change missing on the {len(crossing)} rows whose window crosses the split")
    # UDiFF units
    ru = [x["value"] / (x["sh"] * x["close"]) for rs in bh.values() for x in rs
          if x["fmt"] == "udiff" and x["inst"] == "FUTSTK" and x["tr"] and x["value"] == x["value"] and x["close"] > 0]
    ro = [x["value"] * 1e5 / (x["sh"] * x["close"]) for rs in bh.values() for x in rs
          if x["fmt"] == "old" and x["inst"] == "FUTSTK" and x["tr"] and x["value"] == x["value"] and x["close"] > 0]
    print(f"  Futures turnover ÷ (shares × close): UDiFF median {np.median(ru):.4f}; old format {np.median(ro) if ro else float('nan'):.4f}")
    check(abs(np.median(ru) - 1) < 0.02 and (not ro or abs(np.median(ro) - 1) < 0.02),
          "shares traded (count × lot) reproduce published turnover in both formats")
    # Dhan stitching and bhav vs Dhan on live contracts
    try:
        dhan_checks(bh, dates)
    except Exception as e:
        print(f"  (Dhan cross-check skipped: {e})")
    ov = sorted(d for d in set(vd) & set(vy) if d >= "2015-01-01" and d not in V.DROP_SESSIONS)
    rel = np.array([abs(vd[d] / vy[d] - 1) for d in ov])
    check(np.mean(rel <= 0.005) > 0.995, f"Dhan vs yfinance VIX since 2015: {np.mean(rel <= 0.005):.2%} of {len(ov)} days within 0.5%")

    print(f"\n{'ALL CHECKS PASSED' if not FAILS else f'{len(FAILS)} FAILED: {FAILS[:10]}'}")
    return 1 if FAILS else 0


def dhan_checks(bh, dates):
    import pandas as pd
    from dhanhq import dhanhq as D
    import vix_options_signals as V
    sm = pd.read_csv(D.DETAILED_CSV_URL, low_memory=False)
    m = sm[(sm.EXCH_ID == "NSE") & (sm.UNDERLYING_SYMBOL.astype(str) == "MCX")]
    futs = m[m.INSTRUMENT == "FUTSTK"].sort_values("SM_EXPIRY_DATE")
    today = dates[-1]
    for pos, r in enumerate(futs.itertuples()):
        h = V._dhan_post("charts/historical", {"securityId": str(int(r.SECURITY_ID)), "exchangeSegment": "NSE_FNO",
                                               "instrument": "FUTSTK", "oi": True, "fromDate": "2025-06-01", "toDate": "2026-12-31"})
        dd = {V.ist_date(t): (c, o) for t, c, o in zip(h["timestamp"], h["close"], h["open_interest"])}
        listed = min(d for d in bh if any(x["inst"] == "FUTSTK" and x["expiry"] == r.SM_EXPIRY_DATE for x in bh[d]))
        early = [d for d in dd if d < listed]
        match = n = 0
        for d, (c, o) in dd.items():
            if d not in bh:
                continue
            ex = sorted(x["expiry"] for x in bh[d] if x["inst"] == "FUTSTK" and x["expiry"] > d)
            if len(ex) > pos:
                bc = [x["close"] for x in bh[d] if x["inst"] == "FUTSTK" and x["expiry"] == ex[pos]][0]
                n += 1
                match += abs(c / bc - 1) < 0.001 or abs(c * 5 / bc - 1) < 0.001
        print(f"  Dhan future id {int(r.SECURITY_ID)} (expiry {r.SM_EXPIRY_DATE}, position {pos}): bars from {min(dd)}; "
              f"{len(early)} bars before this contract's first bhav day {listed} (stitched); equals the bhav "
              f"position-{pos} future (expiry > date) on {match}/{n} days")
    opts = m[(m.INSTRUMENT == "OPTSTK") & (m.STRIKE_PRICE == 3900.0)].sort_values("SM_EXPIRY_DATE").head(4)
    for r in opts.itertuples():
        try:
            h = V._dhan_post("charts/historical", {"securityId": str(int(r.SECURITY_ID)), "exchangeSegment": "NSE_FNO",
                                                   "instrument": "OPTSTK", "oi": True, "fromDate": "2026-06-01", "toDate": "2026-12-31"})
        except Exception as e:
            print(f"  Dhan option {r.DISPLAY_NAME}: {e}"); continue
        n = cm = om = 0
        for t, c, o in zip(h["timestamp"], h["close"], h["open_interest"]):
            d = V.ist_date(t)
            x = [x for x in bh.get(d, []) if x["inst"] == "OPTSTK" and x["expiry"] == r.SM_EXPIRY_DATE
                 and x["strike"] == 3900.0 and x["opt"] == r.OPTION_TYPE]
            if x:
                n += 1
                cm += abs(c - x[0]["close"]) < 0.051
                om += abs(o - x[0]["oi"]) < 1
        print(f"  Dhan option {r.DISPLAY_NAME}: {len(h.get('timestamp', []))} bars from "
              f"{V.ist_date(h['timestamp'][0]) if h.get('timestamp') else '–'} (not stitched); vs bhav on {n} days: close equal {cm}, OI equal {om}")


if __name__ == "__main__":
    sys.exit(main())
