"""ADR band tracker: price against the line fitted on the 45-day average daily revenue.

The band maths in pure Python (no numpy/pandas), so /api/models?view=bands can compute it on
request. Same maths and timing as the study it comes from:

- ADR45 / ADR10: rolling means of daily revenue (Muhurat sessions excluded upstream).
- Line: OLS close = a + b * ADR45 fitted on every day BEFORE t (expanding, at least
  MIN_OBS pairs). The fit never sees t's own price or anything later.
- Bands, two methods (BAND_METHOD in api/models picks one per stock):
    "rupee": z = (close - line) / residual SD in Rs; bands at line +-1 and +-2 SD (the tested method).
    "ratio": z on ln(close / line), against the mean and SD of that log ratio over the prior days
             ("mean and SD of actual / predicted"); the centre is line * exp(mean) and the
             bands are centre * exp(+-1, +-2 SD), so they widen with the price. Chosen for MCX by a
             pre-registered follow-up, 29 Nov 2026 (calibration error 0.136 vs 0.257).
- Ratio view (descriptive, every stock): price / ADR45 against its own prior-day mean +- SD (in logs).
- State (the rules under test; verdict summarised in VERDICT below):
  TURNING UP   ADR10 > ADR45 and z <= -1   (the live signal, long only)
  TURNING DOWN ADR10 < ADR45 and z >= +1   (shown; the verdict found it does not work as a short)
  AT LOWER     z <= -2                     (buy-watch)
  AT UPPER     z >= +2                     (below-average returns follow, not falls)
  IN BAND      otherwise
scripts/test_strategy_bands.py checks this module against a plain OLS on prior days.
"""
from __future__ import annotations
import math
from bisect import bisect_right

WINDOW = 45
FAST = 10
MIN_OBS = 120
METHODS = ("rupee", "ratio")

# Headline results of the pre-registered test, 20 Nov 2026 (out-of-sample, after costs).
# Update with the memo; the page quotes these, it does not recompute them.
VERDICT = {
    # Rerun on point-in-time MCX revenue (21 Nov 2026): the stored Jan 2022 - Aug 2024 MCX series
    # was scaled to each quarter's reported revenue, which is only known later.
    # Revenue-trend row revised 30 Nov 2026 from two later in-house results: the ADR edge stress
    # test, corrected 20 Nov to point-in-time revenue, fails pre-registered criterion 1 (20-day IC
    # 0.26, t 1.80, t >= 2 needed); and a trade backtest (30 Nov, not pre-registered, close
    # 24 Apr 2025 - 27 Nov 2026, 0.125% a side) has the rule at +136.7% against +212.4% for
    # buy-and-hold. The Sharpe 2.3 it replaces was measured against cash, not against holding.
    "as_of": "2026-11-30",
    "tested": "2026-11-21",
    "note": "The revenue-trend row was revised on 30 Nov 2026 from two later results: a trade backtest "
            "(not pre-registered) and the 20 Nov point-in-time correction of the ADR edge stress test.",
    "doc": "internal research memos (not published): ADR bands test, ADR edge stress test, ADR bands trade backtest",
    "rules": [
        {"rule": "Line as fair value", "verdict": "Descriptive for exchanges",
         "detail": "R² 0.88 (MCX), 0.88 (BSE), 0.24 (Angel One); MCX price does not revert to the line (half-life about 86 trading days)"},
        {"rule": "Trade at ±2 SD", "verdict": "Not proven",
         "detail": "About 1 trade a year per stock; 8 test trades, chance the edge is real 0.17–0.31"},
        {"rule": "Turning up", "verdict": "Most promising, not for MCX",
         "detail": "52 episodes on 3 stocks, +4.9% above the stock's average 20-day return (t 2.4), carried by BSE and Angel One; "
                   "MCX alone +1.5% (t 0.9). Pooled t is overstated: the three stocks move together"},
        {"rule": "Turning down / top of the band", "verdict": "Exit flag, not a short",
         "detail": "Shorts lost in the rising market; returns afterwards were 4–5% below average (t 2.6–3.8)"},
        {"rule": "Revenue trend (10d > 45d), long only", "verdict": "Not proven",
         "detail": "Lagged buy-and-hold on MCX: +137% against +212%, Apr 2025 – Nov 2026, out of the share 43% of days; "
                   "the earlier Sharpe 2.3 was measured against cash, not against holding; "
                   "on point-in-time revenue the 20-day IC is 0.26, t 1.80, short of the t 2 the stress test required"},
    ],
}


def rolling_mean(xs, w):
    out, s = [], 0.0
    for i, x in enumerate(xs):
        s += x
        if i >= w:
            s -= xs[i - w]
        out.append(s / w if i >= w - 1 else None)
    return out


def expanding_fit(xs, ys, min_obs=MIN_OBS):
    """[(a, b, s, n) or None] per index, each fitted on the pairs before it (None x/y skipped)."""
    n = sx = sy = sxx = sxy = syy = 0.0
    out = []
    for x, y in zip(xs, ys):
        fit = None
        if n >= min_obs:
            cxx = sxx - sx * sx / n
            if cxx > 0:
                cxy = sxy - sx * sy / n
                cyy = syy - sy * sy / n
                b = cxy / cxx
                a = (sy - b * sx) / n
                ssr = max(cyy - b * cxy, 0.0)
                s = math.sqrt(ssr / (n - 2))
                fit = (a, b, s, int(n))
        out.append(fit)
        if x is not None and y is not None:
            n += 1; sx += x; sy += y; sxx += x * x; sxy += x * y; syy += y * y
    return out


def _mean_sd(vals):
    n = len(vals)
    m = sum(vals) / n
    return m, math.sqrt(sum((v - m) ** 2 for v in vals) / (n - 1))


def log_ratio_stats(xs, ys, fits):
    """Per index: (mean, SD) of ln(y_j / (a + b x_j)) over the pairs before it, under that index's
    fit, or None (no fit, or a fitted value <= 0). O(n^2); fine for a few hundred days."""
    out = []
    pairs = []
    for i, f in enumerate(fits):
        res = None
        if f is not None and len(pairs) >= 2:
            a, b = f[0], f[1]
            fitted = [a + b * x for x, _ in pairs]
            if min(fitted) > 0:
                res = _mean_sd([math.log(y / v) for (_, y), v in zip(pairs, fitted)])
        out.append(res)
        if xs[i] is not None and ys[i] is not None:
            pairs.append((xs[i], ys[i]))
    return out


def ratio_view(xs, ys, min_obs=MIN_OBS):
    """Per index: (mean, SD) of ln(y / x) over the pairs before it (at least min_obs), or None."""
    out, vals = [], []
    for x, y in zip(xs, ys):
        out.append(_mean_sd(vals) if len(vals) >= min_obs else None)
        if x is not None and y is not None and x > 0 and y > 0:
            vals.append(math.log(y / x))
    return out


def state(z, ratio):
    if z is None or ratio is None:
        return "NO DATA"
    if ratio > 1 and z <= -1:
        return "TURNING UP"
    if ratio < 1 and z >= 1:
        return "TURNING DOWN"
    if z <= -2:
        return "AT LOWER"
    if z >= 2:
        return "AT UPPER"
    return "IN BAND"


def _asof(rev_dates, price_rows):
    """Index into price_rows of the last close on or before each revenue date (-1: none)."""
    pd_ = [d for d, _ in price_rows]
    return [bisect_right(pd_, d) - 1 for d in rev_dates]


def align_close(rev_dates, price_rows):
    """Last close on or before each revenue date (MCX trades some NSE holidays).
    price_rows: [(iso_date, close)] sorted ascending."""
    return [price_rows[i][1] if i >= 0 else None for i in _asof(rev_dates, price_rows)]


def align_close_dates(rev_dates, price_rows):
    """The date of the close align_close uses for each revenue date (None: no close yet)."""
    return [price_rows[i][0] if i >= 0 else None for i in _asof(rev_dates, price_rows)]


def compute(rev_rows, price_rows, window=WINDOW, fast=FAST, min_obs=MIN_OBS, method="rupee"):
    """rev_rows: [(iso_date, revenue_cr)] ascending, positive; price_rows: [(iso_date, close)].
    method: "rupee" (bands in Rs SD) or "ratio" (bands on actual / predicted).
    Returns one dict per revenue date from the first fitted day. line / lo* / hi* / z follow the
    method; rv_* is the descriptive ratio view (price / ADR45)."""
    if method not in METHODS:
        raise ValueError(f"unknown band method {method!r}")
    dates = [d for d, _ in rev_rows]
    rev = [float(r) for _, r in rev_rows]
    close = align_close(dates, price_rows)
    close_dates = align_close_dates(dates, price_rows)
    slow, quick = rolling_mean(rev, window), rolling_mean(rev, fast)
    fits = expanding_fit(slow, close, min_obs)
    lrs = log_ratio_stats(slow, close, fits) if method == "ratio" else None
    rvs = ratio_view(slow, close, min_obs)
    rows = []
    for i, d in enumerate(dates):
        f, x, y = fits[i], slow[i], close[i]
        if f is None or x is None or y is None or f[2] <= 0:
            continue
        a, b, s, n = f
        fit_line = a + b * x
        ratio = quick[i] / x if quick[i] is not None and x > 0 else None
        row = {"date": d, "close": round(y, 2), "close_date": close_dates[i], "rev_cr": round(rev[i], 3), "adr45": round(x, 3),
               "adr10": round(quick[i], 3) if quick[i] is not None else None,
               "ratio": round(ratio, 4) if ratio is not None else None,
               "a": round(a, 3), "b": round(b, 3), "n": n, "method": method}
        if method == "rupee":
            line, z = fit_line, (y - fit_line) / s
            row.update(line=round(line, 1), sd=round(s, 1), z=round(z, 3),
                       lo2=round(line - 2 * s, 1), lo1=round(line - s, 1), hi1=round(line + s, 1), hi2=round(line + 2 * s, 1))
        else:
            st = lrs[i]
            if st is None or fit_line <= 0 or st[1] <= 0:
                continue
            mu, sig = st
            line, z = fit_line * math.exp(mu), (math.log(y / fit_line) - mu) / sig
            row.update(line=round(line, 1), sd=None, mu=round(mu, 5), sigma=round(sig, 5), z=round(z, 3),
                       lo2=round(line * math.exp(-2 * sig), 1), lo1=round(line * math.exp(-sig), 1),
                       hi1=round(line * math.exp(sig), 1), hi2=round(line * math.exp(2 * sig), 1))
        rv = rvs[i]
        if rv is not None and rv[1] > 0:
            mu, sig = rv
            c = x * math.exp(mu)
            row.update(rv_line=round(c, 1), rv_mult=round(math.exp(mu), 2), rv_z=round((math.log(y / x) - mu) / sig, 3),
                       rv_lo2=round(c * math.exp(-2 * sig), 1), rv_lo1=round(c * math.exp(-sig), 1),
                       rv_hi1=round(c * math.exp(sig), 1), rv_hi2=round(c * math.exp(2 * sig), 1))
        row["state"] = state(row["z"], ratio)
        rows.append(row)
    return rows


FLAG_TESTS = (("turning_up", lambda r: r["state"] == "TURNING UP"),
              ("lower_band", lambda r: r["z"] <= -2),
              ("upper_band", lambda r: r["z"] >= 2),
              ("turning_down", lambda r: r["state"] == "TURNING DOWN"))


def episodes(rows, n=5, h=20):
    """The last n flag episode starts (any flag), newest first, each with the change in the
    close h rows later (close to close on revenue days; None until h rows have passed)."""
    out = []
    for key, test in FLAG_TESTS:
        prev = False
        for i, r in enumerate(rows):
            on = test(r)
            if on and not prev:
                j = i + h
                ret = round(rows[j]["close"] / r["close"] - 1, 4) if j < len(rows) and r["close"] else None
                out.append({"flag": key, "date": r["date"], "z": r["z"], "close": r["close"], "ret": ret, "h": h})
            prev = on
    out.sort(key=lambda e: e["date"], reverse=True)
    return out[:n]


def flags(rows):
    """The latest start of each flag (non-overlapping episodes) and how long ago it was."""
    out = {}
    for key, test in FLAG_TESTS:
        last, prev, count = None, False, 0
        for i, r in enumerate(rows):
            on = test(r)
            if on and not prev:
                last, count = i, count + 1
            prev = on
        out[key] = None if last is None else {"date": rows[last]["date"], "sessions_ago": len(rows) - 1 - last,
                                              "active": test(rows[-1]), "episodes": count}
    return out


def summary(rows):
    """Today's reading, with the CIO's weekly (5-session) averages."""
    if not rows:
        return None
    t, wk = rows[-1], rows[-5:]
    avg = lambda k: round(sum(r[k] for r in wk if r[k] is not None) / max(1, sum(r[k] is not None for r in wk)), 3)
    return {**t, "z_week": avg("z"), "ratio_week": avg("ratio"),
            "close_week": avg("close"), "line_week": avg("line")}


def line_at(row, adr):
    """Price the latest line implies at a given 45-day ADR (the input-output view); under the ratio
    method, the centre: the fitted line times exp(mean log ratio)."""
    v = row["a"] + row["b"] * adr
    return round(v * math.exp(row["mu"]) if row.get("method") == "ratio" else v, 1)
