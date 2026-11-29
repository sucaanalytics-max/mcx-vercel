#!/usr/bin/env python3
"""ADR bands follow-up — implements docs/ADR_Bands_Followup_Preregistration.md.

Eight variants of the price-on-ADR line (forms L/M/P/R x windows 45/20), each fitted on
prior days only, scored on out-of-sample error, band calibration and episode returns.
Data and timing are the live tracker's (api/models._mcx_band_inputs, lib/strategy_bands).

Run:
  scripts/mcx_uv.sh --extra research python -I research/adr_bands_followup.py [OUT_JSON] [--as-live]
Prints markdown tables; writes every per-day value to OUT_JSON (for spot checks).
"""
from __future__ import annotations
import sys, json, math, urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import numpy as np
from lib.mcx_config import SUPABASE_URL, SUPABASE_ANON_KEY, FINAL_ROW_SOURCES, DILUTED_SHARES_CR, MCX_SPECIAL_SESSIONS
from lib import strategy_bands as sb, house_model as hm

H = {"apikey": SUPABASE_ANON_KEY, "Authorization": "Bearer " + SUPABASE_ANON_KEY}
CLEAN_FROM = "2024-09-01"          # api/models.MCX_CLEAN_FROM
MIN_OBS = sb.MIN_OBS               # 120
WINDOWS = (45, 20)
FORMS = ("L", "M", "P", "R")
HORIZONS = (5, 10, 20)


def fetch(table, params):
    rows, off = [], 0
    while True:
        url = f"{SUPABASE_URL}/rest/v1/{table}?{params}&offset={off}&limit=1000"
        batch = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=H)).read())
        rows += batch
        if len(batch) < 1000:
            return rows
        off += 1000


def load():
    """Revenue and price rows exactly as api/models._mcx_band_inputs builds them."""
    today = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).strftime("%Y-%m-%d")
    rev = fetch("mcx_daily_revenue", f"select=trading_date,total_rev_cr,day_type,source"
                                     f"&trading_date=gte.{CLEAN_FROM}&order=trading_date.asc")
    # Deviation 1 (see the results doc): Muhurat rows are not labelled in day_type, so the
    # tracker's day_type filter keeps them; drop the listed special sessions as cron_valuation does.
    skip = set() if "--as-live" in sys.argv else set(MCX_SPECIAL_SESSIONS)
    rev_rows = [(r["trading_date"], float(r["total_rev_cr"])) for r in rev
                if r.get("total_rev_cr") not in (None, "") and float(r["total_rev_cr"]) > 0
                and "muhurat" not in (r.get("day_type") or "").lower() and r["trading_date"] not in skip
                and (r["trading_date"] < today or r.get("source") in FINAL_ROW_SOURCES)]
    px = fetch("mcx_share_price", f"select=trading_date,close&trading_date=gte.{CLEAN_FROM}&order=trading_date.asc")
    price_rows = [(r["trading_date"], float(r["close"])) for r in px if r.get("close") not in (None, "")]
    return rev_rows, price_rows


def ols(x, y):
    x, y = np.asarray(x), np.asarray(y)
    mx, my = x.mean(), y.mean()
    b = ((x - mx) * (y - my)).sum() / ((x - mx) ** 2).sum()
    a = my - b * mx
    resid = y - (a + b * x)
    return a, b, resid


def fit_variant(form, xs, ys):
    """Per index t: (centre, z, half_width_pct) from the rows before t, or None."""
    out = []
    for t in range(len(xs)):
        prior = [(xs[j], ys[j]) for j in range(t) if xs[j] is not None and ys[j] is not None]
        if len(prior) < MIN_OBS or xs[t] is None or ys[t] is None:
            out.append(None)
            continue
        px_, py_ = np.array([p[0] for p in prior]), np.array([p[1] for p in prior])
        x, y, n = xs[t], ys[t], len(prior)
        if form in ("L", "M"):
            a, b, resid = ols(px_, py_)
            line = a + b * x
            if form == "L":
                s = math.sqrt((resid ** 2).sum() / (n - 2))
                out.append((line, (y - line) / s, s / line, {"a": a, "b": b, "s": s}))
            else:
                fitted = a + b * px_
                if (fitted <= 0).any() or line <= 0:
                    out.append(None); continue
                r = np.log(py_ / fitted)
                mu, sig = r.mean(), r.std(ddof=1)
                c = line * math.exp(mu)
                out.append((c, (math.log(y / line) - mu) / sig, (math.exp(sig) - math.exp(-sig)) / 2,
                            {"a": a, "b": b, "mu": mu, "sigma": sig}))
        elif form == "P":
            al, be, resid = ols(np.log(px_), np.log(py_))
            sig = math.sqrt((resid ** 2).sum() / (n - 2))
            c = math.exp(al + be * math.log(x))
            out.append((c, math.log(y / c) / sig, (math.exp(sig) - math.exp(-sig)) / 2,
                        {"alpha": al, "beta": be, "sigma": sig}))
        else:  # R
            q = np.log(py_ / px_)
            mu, sig = q.mean(), q.std(ddof=1)
            c = x * math.exp(mu)
            out.append((c, (math.log(y / x) - mu) / sig, (math.exp(sig) - math.exp(-sig)) / 2,
                        {"mu": mu, "sigma": sig, "ratio": math.exp(mu)}))
    return out


def episodes(cond, common, close, h):
    """Run starts of cond over the common-sample row indices; non-overlapping set for stats.
    Entry at the close of row i+1, exit at row i+1+h (signal known after 23:30 on day i)."""
    starts, prev = [], False
    for i in common:
        on = bool(cond(i))
        if on and not prev:
            starts.append(i)
        prev = on
    counted, last = [], -10 ** 9
    for i in starts:
        if i - last >= h and i + 1 + h < len(close):
            counted.append(i); last = i
    return starts, counted


def fwd(close, i, h):
    return close[i + 1 + h] / close[i + 1] - 1 if i + 1 + h < len(close) else None


def stats_of(rets, base):
    if not rets:
        return {"n": 0}
    ex = np.array(rets) - base
    d = {"n": len(rets), "mean_ex": float(ex.mean()), "hit": float(np.mean(np.array(rets) > 0))}
    d["t"] = float(ex.mean() / (ex.std(ddof=1) / math.sqrt(len(ex)))) if len(ex) >= 2 and ex.std(ddof=1) > 0 else None
    return d


def nonoverlap_rows(rows, h, n_close):
    out, last = [], -10 ** 9
    for i in rows:
        if i - last >= h and i + 1 + h < n_close:
            out.append(i); last = i
    return out


def pct(v, d=1):
    return "–" if v is None else f"{v * 100:+.{d}f}%"


def main():
    rev_rows, price_rows = load()
    dates = [d for d, _ in rev_rows]
    rev = [v for _, v in rev_rows]
    close = sb.align_close(dates, price_rows)
    adr = {w: sb.rolling_mean(rev, w) for w in (10, 20, 45)}
    N = len(dates)

    V = {}
    for w in WINDOWS:
        for f in FORMS:
            V[f"{f}{w}"] = fit_variant(f, adr[w], close)

    # Check: L45 reproduces the live tracker
    live = {r["date"]: r for r in sb.compute(rev_rows, price_rows)}
    worst = 0.0
    for i, d in enumerate(dates):
        if V["L45"][i] and d in live:
            worst = max(worst, abs(V["L45"][i][1] - live[d]["z"]), abs(V["L45"][i][0] - live[d]["line"]) / 10)
    assert worst < 0.01, f"L45 does not match strategy_bands.compute (worst gap {worst})"
    assert set(live) == {d for i, d in enumerate(dates) if V["L45"][i]}, "L45 fitted days differ from the tracker's"

    common = [i for i in range(N) if all(V[k][i] for k in V) and adr[10][i] is not None]
    cc = np.array([close[i] for i in common])
    t1, t2 = np.quantile(cc, [1 / 3, 2 / 3])
    terc = lambda i: 0 if close[i] <= t1 else 1 if close[i] <= t2 else 2

    print(f"# ADR bands follow-up — tables\n\nRows: {N} revenue days {dates[0]} → {dates[-1]}. "
          f"Common sample: {len(common)} days, {dates[common[0]]} → {dates[common[-1]]}. "
          f"Price terciles: ≤ ₹{t1:,.0f} / ≤ ₹{t2:,.0f} / above.\n")
    print(f"L45 matches strategy_bands.compute on all {len(live)} fitted days (largest z gap {worst:.2e}).\n")

    # 1-3. Error, calibration, width
    print("## 1–3. Out-of-sample error, band calibration and width\n")
    print("| Variant | RMSE (log) | Bias | ±1σ hit | ±2σ hit | ±1σ hit by price tercile (low/mid/high) | ±2σ by tercile | Calibration error | ±1σ width, avg | ±1σ width, latest |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    summ = {}
    for k in V:
        e = np.array([math.log(close[i] / V[k][i][0]) for i in common])
        z = np.array([V[k][i][1] for i in common])
        tt = np.array([terc(i) for i in common])
        h1 = [float(np.mean(np.abs(z[tt == g]) <= 1)) for g in range(3)]
        h2 = [float(np.mean(np.abs(z[tt == g]) <= 2)) for g in range(3)]
        cal = float(np.mean([abs(h - 0.6827) for h in h1] + [abs(h - 0.9545) for h in h2]))
        wd = np.array([V[k][i][2] for i in common])
        summ[k] = {"rmse": float(np.sqrt((e ** 2).mean())), "bias": float(e.mean()), "hit1": float(np.mean(np.abs(z) <= 1)),
                   "hit2": float(np.mean(np.abs(z) <= 2)), "h1t": h1, "h2t": h2, "cal": cal,
                   "w_avg": float(wd.mean()), "w_last": float(wd[-1])}
        s = summ[k]
        print(f"| {k} | {s['rmse']:.4f} | {pct(s['bias'])} | {s['hit1']:.0%} | {s['hit2']:.0%} | "
              f"{' / '.join(f'{h:.0%}' for h in h1)} | {' / '.join(f'{h:.0%}' for h in h2)} | {cal:.3f} | "
              f"{s['w_avg']:.1%} | {s['w_last']:.1%} |")

    # Decisions (rules fixed in section D)
    print("\n## Decision rules applied\n")
    L = summ["L45"]
    for k in ("M45", "P45", "R45"):
        ok = summ[k]["cal"] < L["cal"] and summ[k]["rmse"] <= L["rmse"] * 1.05
        print(f"- Band method {k} vs L45: calibration {summ[k]['cal']:.3f} vs {L['cal']:.3f}, "
              f"RMSE {summ[k]['rmse']:.4f} vs {L['rmse']:.4f} → {'qualifies' if ok else 'does not qualify'}")
    for w in WINDOWS:
        gain = 1 - summ[f"P{w}"]["rmse"] / summ[f"L{w}"]["rmse"]
        print(f"- Non-linear P{w} vs L{w}: RMSE {gain:+.1%} lower → {'replace' if gain >= 0.05 else 'keep the straight line'}")

    # 4. Episodes
    rows_all = [i for i in common]
    base = {h: float(np.mean([r for r in (fwd(close, i, h) for i in rows_all) if r is not None])) for h in HORIZONS}
    print(f"\n## 4. Episode tests\n\nMean h-day return over all common-sample days (the excess baseline): "
          + ", ".join(f"{h}d {pct(base[h])}" for h in HORIZONS) + ".\n")
    print("Each cell: non-overlapping episodes n · mean excess · hit rate (raw return > 0) · t. "
          "Starts = all episode starts.\n")

    ratio10 = lambda i: adr[10][i] / adr[45][i]
    zof = lambda k, i: V[k][i][1]
    shares = DILUTED_SHARES_CR
    inp0 = hm.default_inputs()
    grow = (1 + inp0["growth_fy27"]) * (1 + inp0["growth_fy28"])
    def base_case(i, g=1.0):
        return hm.house_calc({**inp0, "adr_fy28": adr[45][i] * g}, shares, date.fromisoformat(dates[i]))["today"]["base"]

    conds = []
    for k in V:
        conds.append((f"a. Turning up, {k}", lambda i, k=k: ratio10(i) > 1 and zof(k, i) <= -1))
    for k in V:
        conds.append((f"b. At lower (z ≤ −2), {k}", lambda i, k=k: zof(k, i) <= -2))
    for th in (1.00, 1.05, 1.10, 1.15, 1.30):
        conds.append((f"c. ADR10/45 > {th:.2f}", lambda i, th=th: ratio10(i) > th))
        conds.append((f"c. ADR10/45 > {th:.2f} and M45 z ≤ −1", lambda i, th=th: ratio10(i) > th and zof("M45", i) <= -1))
    conds.append(("c. ADR20/45 > 1.10", lambda i: adr[20][i] / adr[45][i] > 1.10))
    conds.append(("c. ADR10 > ADR20 > ADR45", lambda i: adr[10][i] > adr[20][i] > adr[45][i]))
    conds.append(("d. Tree: 10>45, M45 & R45 z ≤ −1, close ≤ house base",
                  lambda i: ratio10(i) > 1 and zof("M45", i) <= -1 and zof("R45", i) <= -1 and close[i] <= base_case(i)))
    conds.append(("d. Same, house base with FY27/28 growth on ADR45",
                  lambda i: ratio10(i) > 1 and zof("M45", i) <= -1 and zof("R45", i) <= -1 and close[i] <= base_case(i, grow)))
    conds.append(("d. Close ≤ house base alone", lambda i: close[i] <= base_case(i)))
    for f in FORMS:
        conds.append((f"e. Bear mirror, {f}45 (10<45, z ≥ +1)", lambda i, f=f: ratio10(i) < 1 and zof(f"{f}45", i) >= 1))

    print("| Condition | Starts | 5d | 10d | 20d |")
    print("|---|---|---|---|---|")
    ep_out = {}
    for name, cond in conds:
        cells = []
        for h in HORIZONS:
            starts, counted = episodes(cond, common, close, h)
            st = stats_of([fwd(close, i, h) for i in counted], base[h])
            ep_out.setdefault(name, {})[h] = {**st, "starts": [dates[i] for i in starts], "counted": [dates[i] for i in counted]}
            cells.append("–" if not st["n"] else f"{st['n']} · {pct(st['mean_ex'])} · {st['hit']:.0%} · "
                         + ("–" if st.get("t") is None else f"{st['t']:.2f}"))
        print(f"| {name} | {len(ep_out[name][20]['starts'])} | " + " | ".join(cells) + " |")

    # Baseline: revenue trend alone, every row in the condition (non-overlapping subsample for t)
    print("\n**Revenue trend alone (ADR10 > ADR45), every row in the condition:**\n")
    trend_rows = [i for i in common if ratio10(i) > 1]
    for h in HORIZONS:
        allr = [r for r in (fwd(close, i, h) for i in trend_rows) if r is not None]
        no = nonoverlap_rows(trend_rows, h, N)
        st = stats_of([fwd(close, i, h) for i in no], base[h])
        tv = st.get("t")
        print(f"- {h}d: all rows n {len(allr)}, mean excess {pct(np.mean(allr) - base[h])}; non-overlapping n {st['n']}, "
              f"mean excess {pct(st.get('mean_ex'))}, t {'–' if tv is None else f'{tv:.2f}'}")

    # Latest reading per variant
    i = common[-1]
    print(f"\n## Latest reading ({dates[i]}, close ₹{close[i]:,.0f}, ADR45 ₹{adr[45][i]:.2f} Cr, ADR20 ₹{adr[20][i]:.2f} Cr, "
          f"ADR10 ₹{adr[10][i]:.2f} Cr)\n")
    print("| Variant | Centre | z | −2σ | −1σ | +1σ | +2σ |")
    print("|---|---|---|---|---|---|---|")
    latest = {}
    for k in V:
        c, z, _, p = V[k][i]
        if k.startswith("L"):
            lv = [c + m * p["s"] for m in (-2, -1, 1, 2)]
        else:
            sig = p["sigma"]
            lv = [c * math.exp(m * sig) for m in (-2, -1, 1, 2)]
        latest[k] = {"centre": c, "z": z, "levels": lv, "params": p}
        print(f"| {k} | ₹{c:,.0f} | {z:+.2f} | " + " | ".join(f"₹{v:,.0f}" for v in lv) + " |")
    print(f"\nHouse base case at today's ADR45 (no growth): ₹{base_case(i):,.0f}; with FY27/28 growth: ₹{base_case(i, grow):,.0f}.")

    out = [a for a in sys.argv[1:] if not a.startswith("--")]
    if out:
        Path(out[0]).write_text(json.dumps({
            "dates": dates, "rev": rev, "close": close, "adr": {str(k): v for k, v in adr.items()},
            "variants": {k: [None if x is None else list(x[:3]) + [x[3]] for x in v] for k, v in V.items()},
            "common": [dates[i] for i in common], "summary": summ, "episodes": ep_out, "latest": latest,
            "base": base}, default=float, indent=0))


if __name__ == "__main__":
    main()
