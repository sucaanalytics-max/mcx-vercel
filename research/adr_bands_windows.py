#!/usr/bin/env python3
"""ADR bands follow-up, Addendum A — window grid (docs/ADR_Bands_Followup_Preregistration.md).

Slow windows 20/30/45/60/90 x forms L/M/P/R, fast windows 5/10/20, scored on the days every
variant has a fit. Reuses research/adr_bands_followup.py so every number is computed the same way.

Run:
  scripts/mcx_uv.sh --extra research python -I research/adr_bands_windows.py [OUT_JSON]
"""
from __future__ import annotations
import sys, json, math
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import numpy as np
from lib import strategy_bands as sb
import adr_bands_followup as F

SLOW = (20, 30, 45, 60, 90)
FAST = (5, 10, 20)
FORMS = ("L", "M", "P", "R")
HORIZONS = (5, 10, 20)


def r2(x, y):
    x, y = np.asarray(x), np.asarray(y)
    a, b, resid = F.ols(x, y)
    return 1 - (resid ** 2).sum() / ((y - y.mean()) ** 2).sum()


def score(V, keys, rows, close):
    """Error, calibration and width for each variant over the given row indices."""
    cc = np.array([close[i] for i in rows])
    t1, t2 = np.quantile(cc, [1 / 3, 2 / 3])
    terc = np.array([0 if close[i] <= t1 else 1 if close[i] <= t2 else 2 for i in rows])
    out = {}
    for k in keys:
        e = np.array([math.log(close[i] / V[k][i][0]) for i in rows])
        z = np.array([V[k][i][1] for i in rows])
        h1 = [float(np.mean(np.abs(z[terc == g]) <= 1)) for g in range(3)]
        h2 = [float(np.mean(np.abs(z[terc == g]) <= 2)) for g in range(3)]
        out[k] = {"rmse": float(np.sqrt((e ** 2).mean())), "bias": float(e.mean()),
                  "hit1": float(np.mean(np.abs(z) <= 1)), "hit2": float(np.mean(np.abs(z) <= 2)),
                  "cal": float(np.mean([abs(h - 0.6827) for h in h1] + [abs(h - 0.9545) for h in h2])),
                  "w_last": float(V[k][rows[-1]][2]), "n": len(rows)}
    return out


def main():
    rev_rows, price_rows = F.load()
    dates = [d for d, _ in rev_rows]
    rev = [v for _, v in rev_rows]
    close = sb.align_close(dates, price_rows)
    N = len(dates)
    adr = {w: sb.rolling_mean(rev, w) for w in sorted(set(SLOW) | set(FAST))}

    V = {f"{form}{w}": F.fit_variant(form, adr[w], close) for w in SLOW for form in FORMS}
    primary = [i for i in range(N) if all(V[k][i] for k in V) and all(adr[f][i] is not None for f in FAST)]
    print(f"# ADR bands window grid — tables\n\nRows: {N} revenue days {dates[0]} → {dates[-1]}. "
          f"Primary sample (every variant fitted): {len(primary)} days, {dates[primary[0]]} → {dates[primary[-1]]}.\n")

    # In-sample R² (descriptive only)
    print("## In-sample R² on the primary sample (descriptive: uses later days to draw the line)\n")
    print("| Window | R², price on ADR (linear) | R², log price on log ADR (power) |")
    print("|---|---|---|")
    r2s = {}
    for w in SLOW:
        xs, ys = [adr[w][i] for i in primary], [close[i] for i in primary]
        r2s[w] = (float(r2(xs, ys)), float(r2(np.log(xs), np.log(ys))))
        print(f"| ADR{w} | {r2s[w][0]:.3f} | {r2s[w][1]:.3f} |")

    # Error, calibration, width
    prim = score(V, list(V), primary, close)
    print("\n## Out-of-sample error, calibration and width — primary sample\n")
    print("| Variant | RMSE (log) | Bias | ±1σ hit | ±2σ hit | Calibration error | ±1σ width, latest |")
    print("|---|---|---|---|---|---|---|")
    for k, s in prim.items():
        print(f"| {k} | {s['rmse']:.4f} | {F.pct(s['bias'])} | {s['hit1']:.0%} | {s['hit2']:.0%} | {s['cal']:.3f} | {s['w_last']:.1%} |")

    print("\n## Secondary: each window on its own longest sample\n")
    print("| Window | Days | From | M RMSE | M calibration | L RMSE | L calibration |")
    print("|---|---|---|---|---|---|---|")
    sec = {}
    for w in SLOW:
        rows = [i for i in range(N) if all(V[f"{form}{w}"][i] for form in FORMS)]
        s = score(V, [f"M{w}", f"L{w}"], rows, close)
        sec[w] = s
        print(f"| ADR{w} | {len(rows)} | {dates[rows[0]]} | {s[f'M{w}']['rmse']:.4f} | {s[f'M{w}']['cal']:.3f} | "
              f"{s[f'L{w}']['rmse']:.4f} | {s[f'L{w}']['cal']:.3f} |")

    # Episodes
    base = {h: float(np.mean([r for r in (F.fwd(close, i, h) for i in primary) if r is not None])) for h in HORIZONS}
    print(f"\n## Episodes — primary sample\n\nBaseline mean h-day return: " + ", ".join(f"{h}d {F.pct(base[h])}" for h in HORIZONS)
          + ". Cell: non-overlapping n · mean excess · hit rate · t.\n")
    print("| Condition | Starts | 5d | 10d | 20d |")
    print("|---|---|---|---|---|")
    ep = {}

    def cell(st):
        return "–" if not st["n"] else f"{st['n']} · {F.pct(st['mean_ex'])} · {st['hit']:.0%} · " + ("–" if st.get("t") is None else f"{st['t']:.2f}")

    for w in SLOW:
        for f in FAST:
            if f >= w:
                continue
            for form in ("M", "L"):
                k = f"{form}{w}"
                name = f"Turning up {f}/{w}, {k}"
                cond = lambda i, f=f, w=w, k=k: adr[f][i] / adr[w][i] > 1 and V[k][i][1] <= -1
                cells, starts_n = [], 0
                for h in HORIZONS:
                    starts, counted = F.episodes(cond, primary, close, h)
                    st = F.stats_of([F.fwd(close, i, h) for i in counted], base[h])
                    ep.setdefault(name, {})[h] = st
                    cells.append(cell(st)); starts_n = len(starts)
                print(f"| {name} | {starts_n} | " + " | ".join(cells) + " |")

    print("\n**Revenue trend alone (ADR_f > ADR_w), every row in the condition; t on a non-overlapping subsample:**\n")
    print("| Pair | Rows (20d) | 5d mean excess (t) | 10d | 20d |")
    print("|---|---|---|---|---|")
    trend = {}
    for w in SLOW:
        for f in FAST:
            if f >= w:
                continue
            rows = [i for i in primary if adr[f][i] > adr[w][i]]
            cells = []
            for h in HORIZONS:
                no = F.nonoverlap_rows(rows, h, N)
                st = F.stats_of([F.fwd(close, i, h) for i in no], base[h])
                allr = [r for r in (F.fwd(close, i, h) for i in rows) if r is not None]
                trend.setdefault(f"{f}/{w}", {})[h] = {"all_n": len(allr), "all_ex": float(np.mean(allr) - base[h]) if allr else None, **st}
                cells.append(f"{F.pct(np.mean(allr) - base[h]) if allr else '–'} ({'–' if st.get('t') is None else f'{st['t']:.2f}'}, n {st['n']})")
            print(f"| {f}/{w} | {trend[f'{f}/{w}'][20]['all_n']} | " + " | ".join(cells) + " |")

    # Decision rules (Addendum A)
    print("\n## Decision rules applied (Addendum A)\n")
    m45 = prim["M45"]
    tu45 = ep["Turning up 10/45, M45"][20].get("mean_ex")
    for w in SLOW:
        if w == 45:
            continue
        s = prim[f"M{w}"]
        gain = 1 - s["rmse"] / m45["rmse"]
        tu = ep.get(f"Turning up 10/{w}, M{w}", {}).get(20, {}).get("mean_ex")
        ok = gain >= 0.10 and s["cal"] <= m45["cal"] and tu is not None and tu45 is not None and tu >= tu45
        print(f"- M{w} vs M45: RMSE {gain:+.1%} lower (needs ≥ +10%), calibration {s['cal']:.3f} vs {m45['cal']:.3f}, "
              f"turning-up 20d {F.pct(tu)} vs {F.pct(tu45)} → {'REPLACE' if ok else 'keep ADR45'}")
    hits = [(n, d[20]) for n, d in ep.items() if not n.startswith("Turning up 10/") and d[20].get("t") is not None
            and d[20]["t"] >= 2.5 and d[20]["n"] >= 6]
    print(f"- Fast window: {'; '.join(f'{n}: t {s['t']:.2f}, n {s['n']}' for n, s in hits) if hits else 'no other fast window reaches t ≥ 2.5 with ≥ 6 episodes → keep 10'}")

    out = [a for a in sys.argv[1:] if not a.startswith("--")]
    if out:
        Path(out[0]).write_text(json.dumps({"primary": [dates[i] for i in primary], "r2": r2s, "score": prim,
                                            "secondary": sec, "episodes": ep, "trend": trend, "base": base}, default=float, indent=0))


if __name__ == "__main__":
    main()
