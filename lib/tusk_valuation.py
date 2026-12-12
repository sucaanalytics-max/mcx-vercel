"""
The Tusk model: ExchangesDash's Valuation Model for MCX, ported line for line so both
dashboards give the same targets from the same inputs (lib.mcx_config.TUSK_INPUTS, a copy of
ExchangesDash's dashboard/data/valuation_inputs.json; scripts/check_exchangesdash_parity.py
fails when the two drift).

Sources, in ExchangesDash (keep in step):
  dashboard/js/14-valuation.js   valuationAdrPath, valuationAdrModel, valuationRegression,
                                 valuationRatio, valuationTriangulate, valuationModel,
                                 valuationFitFields
  dashboard/js/13-regression.js  computeShareModel, shareOlsStats, shareGateReasons,
                                 shareRatioStats, shareAbStats, shareResidualSE
  scripts/share_regression.py    the gate (n >= 60, Newey-West t >= 2, slope > 0, MA moved >= 10%)

Three methods, each bear / base / bull, blended by weight:
  Regression  price = intercept + slope x ADR, fitted on the close of day d against the 45-session
              revenue MA ending on the last revenue day BEFORE d (no look-ahead: MCX's day closes
              at 23:30, after NSE's); bear / bull = base x (A/B mean -/+ A/B sigma), A/B = close /
              fitted close over the fit (the 'pct' band, every exchange's since 10 Dec 2026).
  Ratio       (mean -/+ sigma of close / MA over the fit) x ADR (population sigma).
  ADR model   the quarter's ADR grown QoQ to the next FY; that FY's four-quarter average x
              sessions + other income -> x PAT margin / shares = EPS -> x P/E = the FY-end target,
              / (1 + d1) to this FY's end, / (1 + d2) to today.
Two tables: the 45 DMA one (every method at the last 45 sessions' ADR) and the estimate one
(at the ADR estimate, the workbook's "Tusk Input" block); without an estimate they are one.
The regression and ratio are fitted on data from `regression_from` only, as the workbook does:
the 45-session MA is built only from revenue on or after that date.
"""
import math

MA_WINDOW = 45
SHARE_GATE = {"min_n": 60, "min_t": 2.0, "min_spread": 0.10, "holdout_share": 0.20, "min_holdout": 10}
METHODS = (("reg", "Regression"), ("ratio", "Ratio"), ("adr", "ADR model"))
CASES = ("bear", "base", "bull")


# ─── The share-price fit (13-regression.js) ────────────────────────────────

def rolling_ma(xs, window):
    """Trailing mean of `window` values at each index (None until there are enough)."""
    out, s = [], 0.0
    for i, x in enumerate(xs):
        s += x
        if i >= window:
            s -= xs[i - window]
        out.append(s / window if i >= window - 1 else None)
    return out


def ols_stats(X, Y):
    """OLS of Y on X with Newey-West slope errors (Bartlett, L = floor(1.3 sqrt n)) and
    Durbin-Watson, as shareOlsStats."""
    n = len(X)
    xm, ym = sum(X) / n, sum(Y) / n
    sxx = sum((x - xm) ** 2 for x in X)
    sxy = sum((x - xm) * (y - ym) for x, y in zip(X, Y))
    syy = sum((y - ym) ** 2 for y in Y)
    slope = sxy / sxx
    intercept = ym - slope * xm
    resid = [y - (slope * x + intercept) for x, y in zip(X, Y)]
    ss_res = sum(u * u for u in resid)
    L = math.floor(1.3 * math.sqrt(n))
    g = [(x - xm) * u for x, u in zip(X, resid)]
    S = sum(v * v for v in g)
    for lag in range(1, L + 1):
        c = sum(g[t] * g[t - lag] for t in range(lag, n))
        S += 2 * (1 - lag / (L + 1)) * c
    se_nw = math.sqrt(max(S, 0.0)) / sxx
    dw_num = sum((resid[t] - resid[t - 1]) ** 2 for t in range(1, n))
    return {"slope": slope, "intercept": intercept, "n": n,
            "r2": 1 - ss_res / syy if syy else None,
            "se_nw": se_nw, "t_nw": slope / se_nw if se_nw > 0 else None, "nw_lags": L,
            "dw": dw_num / ss_res if ss_res > 0 else None}


def holdout(X, Y):
    """Out-of-sample check on the last 20% (at least 10): MAPE of the training fit against
    holding the last training price (shareHoldout)."""
    n = len(X)
    n_test = max(SHARE_GATE["min_holdout"], round(n * SHARE_GATE["holdout_share"]))
    n_train = n - n_test
    if n_train < 20:
        return None
    f = ols_stats(X[:n_train], Y[:n_train])
    last = Y[n_train - 1]
    ape = sum(abs(f["slope"] * X[i] + f["intercept"] - Y[i]) / Y[i] for i in range(n_train, n))
    ape_naive = sum(abs(last - Y[i]) / Y[i] for i in range(n_train, n))
    mape, naive = ape / n_test * 100, ape_naive / n_test * 100
    return {"n_train": n_train, "n_test": n_test, "mape_pct": mape, "naive_mape_pct": naive, "beats_naive": mape < naive}


def gate_reasons(st, X):
    """Why the fit may not publish a fair value ([] = it may), as shareGateReasons."""
    reasons = []
    if st["n"] < SHARE_GATE["min_n"]:
        reasons.append(f"only {st['n']} observations (needs {SHARE_GATE['min_n']})")
    if st["slope"] <= 0:
        reasons.append("slope is not positive")
    elif st["t_nw"] is None or st["t_nw"] < SHARE_GATE["min_t"]:
        reasons.append("slope not significant" if st["t_nw"] is None
                       else f"slope not significant (Newey-West t = {st['t_nw']:.2f}, needs {SHARE_GATE['min_t']:g})")
    xm = sum(X) / len(X)
    spread = (max(X) - min(X)) / xm if xm else 0
    if spread < SHARE_GATE["min_spread"]:
        reasons.append(f"revenue MA moved only {round(spread * 100)}% over the window "
                       f"(needs {round(SHARE_GATE['min_spread'] * 100)}%)")
    return reasons


def share_model(revenue, prices, regression_start, window=MA_WINDOW):
    """computeShareModel. revenue: [(iso_date, revenue_cr, modelled)] ascending; prices:
    [(iso_date, close)] ascending. Each close is paired with the `window`-session MA ending on
    the last revenue day before its date; a close is in the fit from `regression_start` on,
    unless its MA includes modelled revenue. None with fewer than 10 sessions in the fit."""
    rev_dates = [r[0] for r in revenue]
    mas = rolling_ma([r[1] for r in revenue], window)
    tainted, run = [], 0
    for i, r in enumerate(revenue):
        run += 1 if r[2] else 0
        if i >= window:
            run -= 1 if revenue[i - window][2] else 0
        tainted.append(run > 0)
    rows, j = [], 0
    for d, price in prices:
        while j < len(rev_dates) and rev_dates[j] < d:
            j += 1
        idx = j - 1
        if idx < 0 or mas[idx] is None:
            continue
        rows.append({"date": d, "price": price, "rev_ma": mas[idx], "in_fit": d >= regression_start and not tainted[idx]})
    fit_rows = [r for r in rows if r["in_fit"]]
    if len(fit_rows) < 10:
        return None
    X, Y = [r["rev_ma"] for r in fit_rows], [r["price"] for r in fit_rows]
    st = ols_stats(X, Y)
    reasons = gate_reasons(st, X)
    supported = not reasons
    for r in rows:
        r["price_pred"] = round(st["slope"] * r["rev_ma"] + st["intercept"], 2) if supported else None
    xm = sum(X) / len(X)
    return {"series": rows, "n": st["n"], "stats": st, "gate_reasons": reasons, "supported": supported,
            "holdout": holdout(X, Y), "ma_spread": (max(X) - min(X)) / xm if xm else 0}


def _mean_pop_sd(vals):
    m = sum(vals) / len(vals)
    return m, math.sqrt(sum((v - m) ** 2 for v in vals) / len(vals))


def fit_fields(revenue, prices, regression_from, window=MA_WINDOW):
    """valuationFitFields with a data-from date: revenue and prices from `regression_from` on
    only (so the MA is built only from that revenue), the fit from that date. Returns
    {fit, fit_why, ratio, ratio_why, win}; fit carries the A/B band and the gate's numbers."""
    rev = [r for r in revenue if r[0] >= regression_from]
    px = [p for p in prices if p[0] >= regression_from]
    model = share_model(rev, px, regression_from, window)
    fit, ratio = None, None
    fit_why = ratio_why = ""
    if not model:
        fit_why = ratio_why = f"fewer than 10 sessions with a full {window}-session MA from {regression_from}"
        return {"fit": None, "fit_why": fit_why, "ratio": None, "ratio_why": ratio_why,
                "win": {"from": regression_from, "ma_window": window, "first_point": None, "n": 0}}
    in_fit = [r for r in model["series"] if r["in_fit"]]
    st = model["stats"]
    if model["supported"] and len(in_fit) >= 3:
        se = math.sqrt(sum((r["price"] - (st["intercept"] + st["slope"] * r["rev_ma"])) ** 2 for r in in_fit) / (len(in_fit) - 2))
        ab = [r["price"] / r["price_pred"] for r in in_fit if r["price"] > 0 and r["price_pred"] and r["price_pred"] > 0]
        ab_mean, ab_sd = _mean_pop_sd(ab) if len(ab) >= 2 else (None, None)
        fit = {"intercept": st["intercept"], "slope": st["slope"], "se": se, "n": len(in_fit), "r2": st["r2"],
               "ab_mean": ab_mean, "ab_sd": ab_sd, "ab_n": len(ab) if ab_mean is not None else None,
               "t_nw": st["t_nw"], "nw_lags": st["nw_lags"], "dw": st["dw"], "ma_spread": model["ma_spread"],
               "holdout": model["holdout"]}
    elif not model["supported"]:
        fit_why = "fit withheld: " + "; ".join(model["gate_reasons"])
    else:
        fit_why = "too few sessions in the fit"
    ratios = [r["price"] / r["rev_ma"] for r in in_fit if r["rev_ma"] > 0 and r["price"] > 0]
    if len(ratios) >= 2:
        m, sd = _mean_pop_sd(ratios)
        ratio = {"mean": m, "sd": sd, "n": len(ratios)}
    else:
        ratio_why = "no price / MA history"
    return {"fit": fit, "fit_why": fit_why, "ratio": ratio, "ratio_why": ratio_why,
            "win": {"from": regression_from, "ma_window": window,
                    "first_point": in_fit[0]["date"] if in_fit else None, "n": len(in_fit)}}


def lagged_pairs(revenue, prices, regression_start, window=MA_WINDOW):
    """(MA up to the day before, close) for every close in the fit: the pairs the house model's
    regression cross-check fits on, with the MA over all of `revenue` (the published fit)."""
    model = share_model(revenue, prices, regression_start, window)
    return [(r["rev_ma"], r["price"]) for r in model["series"] if r["in_fit"]] if model else []


# ─── The Valuation Model (14-valuation.js) ─────────────────────────────────

def fy_quarter(iso):
    """Indian FY quarter of an ISO date as (q, fy): Apr-Jun 2026 is (1, 2027)."""
    y, m = int(iso[:4]), int(iso[5:7])
    return ((m - 4) // 3 + 1, y + 1) if m >= 4 else (4, y)


def adr_path(start, start_adr, qoq_pct):
    """Quarter-by-quarter ADR from the start quarter (q, fy) to Q4 of the next FY, compounding
    qoq_pct a quarter; the next FY's four-quarter average (valuationAdrPath)."""
    (q, fy), adr, path = start, start_adr, []
    while fy <= start[1] + 1:
        path.append({"q": q, "fy": fy, "label": f"Q{q} FY{str(fy)[-2:]}", "adr": adr})
        adr *= 1 + qoq_pct / 100
        q += 1
        if q > 4:
            q, fy = 1, fy + 1
    nxt = [p for p in path if p["fy"] == start[1] + 1]
    return {"path": path, "fy": start[1] + 1, "adr": sum(p["adr"] for p in nxt) / len(nxt)}


def adr_model(v, adr_fy, shares):
    """valuationAdrModel: next-FY ADR x sessions + other income -> x PAT margin / shares -> EPS
    x P/E -> FY-end target (fwd), / (1 + d1) (mid), / (1 + d2) (now); per case bear/base/bull."""
    txn = adr_fy * v["sessions"]
    total = txn + v["other_income_cr"]
    pat = total * v["pat_margin_pct"] / 100
    eps = pat / shares if shares and shares > 0 else None
    pe = [v["pe"][c] for c in CASES]
    fwd = [eps * p if eps is not None else None for p in pe]
    mid = [f / (1 + v["d1"] / 100) if f is not None else None for f in fwd]
    now = [f / (1 + v["d2"] / 100) if f is not None else None for f in mid]
    return {"adr_fy": adr_fy, "txn": txn, "oi": v["other_income_cr"], "total": total, "margin": v["pat_margin_pct"],
            "pat": pat, "eps": eps, "pe": pe, "fwd": fwd, "mid": mid, "now": now}


def regression(fit, adr, band="pct"):
    """[bear, base, bull] at an ADR: base = intercept + slope x ADR; 'pct' = base x (A/B mean
    -/+ sigma) when the fit has A/B stats, else base -/+ the standard error (valuationRegression)."""
    if not fit or fit.get("se") is None or adr is None:
        return None
    base = fit["intercept"] + fit["slope"] * adr
    if band == "pct" and fit.get("ab_mean") is not None and fit.get("ab_sd") is not None:
        return [base * (fit["ab_mean"] - fit["ab_sd"]), base, base * (fit["ab_mean"] + fit["ab_sd"])]
    return [base - fit["se"], base, base + fit["se"]]


def ratio_values(ratio, adr):
    """[bear, base, bull] = (mean -/+ sigma of price / MA) x ADR (valuationRatio)."""
    if not ratio or adr is None:
        return None
    return [k * adr for k in (ratio["mean"] - ratio["sd"], ratio["mean"], ratio["mean"] + ratio["sd"])]


def triangulate(vals, weights):
    """Per case, sum of weight x value / sum of weight over the methods that have a value and a
    positive weight (valuationTriangulate). weights: [regression, ratio, ADR model] in %."""
    methods = [{"k": k, "w": weights[i], "vals": vals.get(k)} for i, (k, _) in enumerate(METHODS)]
    used = [m for m in methods if m["vals"] and m["w"] > 0]
    w_used = sum(m["w"] for m in used)
    return {"avg": [sum(m["w"] * m["vals"][i] for m in used) / w_used for i in range(3)] if w_used > 0 else None,
            "used": [m["k"] for m in used], "dropped": [m["k"] for m in methods if not m["vals"] and m["w"] > 0],
            "w_used": w_used, "w_total": sum(weights)}


def model_inputs(cfg):
    """TUSK_INPUTS (or a browser's edits on top, same keys) -> the flat dict the model reads."""
    return {"adr": cfg.get("adr_estimate_cr"), "g": cfg["qoq_growth_pct"], "pe": dict(cfg["pe"]),
            "w": [cfg["weights_pct"]["regression"], cfg["weights_pct"]["ratio"], cfg["weights_pct"]["adr_model"]],
            "from": cfg.get("regression_from"), "other_income_cr": cfg["other_income_cr"],
            "pat_margin_pct": cfg["pat_margin_pct"], "sessions": cfg["sessions"],
            "d1": cfg["discount_to_fy_end_pct"], "d2": cfg["discount_to_today_pct"], "band": cfg.get("regression_band", "pct")}


def model(start, adr45, fit, ratio, v, shares):
    """valuationModel: the 45 DMA table and the estimate table (one and the same without an
    estimate)."""
    path = adr_path(start, adr45, v["g"])
    am = adr_model(v, path["adr"], shares)
    est_is_dma = v["adr"] is None
    path_est = path if est_is_dma else adr_path(start, v["adr"], v["g"])
    am_est = am if est_is_dma else adr_model(v, path_est["adr"], shares)

    def tri(adr, a):
        vals = {"reg": regression(fit, adr, v["band"]), "ratio": ratio_values(ratio, adr),
                "adr": a["now"] if a["eps"] is not None else None}
        return {"adr": adr, "vals": vals, **triangulate(vals, v["w"])}

    return {"path": path, "adr_model": am, "path_est": path_est, "adr_model_est": am_est,
            "dma": tri(adr45, am), "est": tri(v["adr"] if v["adr"] is not None else adr45, am_est), "est_is_dma": est_is_dma}


# ─── The view /api/valuation serves ────────────────────────────────────────

def _r(x, dp=2):
    return None if x is None else round(x, dp)


def _cases(vals, dp=0):
    return None if vals is None else {c: _r(vals[i], dp) for i, c in enumerate(CASES)}


def tusk_view(revenue, prices, cfg, shares, price=None, price_date=None):
    """Everything the Fair value page's Tusk panel needs. revenue: [(iso_date, fut + opt, modelled)]
    ascending, special sessions left out; prices: [(iso_date, close)] ascending; cfg: TUSK_INPUTS."""
    if len(revenue) < MA_WINDOW:
        return None
    v = model_inputs(cfg)
    last = revenue[-1][0]
    start = fy_quarter(last)
    r45 = revenue[-MA_WINDOW:]
    adr45 = sum(r[1] for r in r45) / MA_WINDOW
    q_rows = [r for r in revenue if fy_quarter(r[0]) == start]
    ff = fit_fields(revenue, prices, v["from"]) if v["from"] else fit_fields(revenue, prices, revenue[0][0])
    m = model(start, adr45, ff["fit"], ff["ratio"], v, shares)
    cmp_ = price if price is not None else (prices[-1][1] if prices else None)

    def table(t):
        rows = {k: _cases(t["vals"][k]) for k, _ in METHODS}
        avg = _cases(t["avg"])
        return {"adr": _r(t["adr"], 6), "rows": rows, "avg": avg, "used": t["used"], "dropped": t["dropped"],
                "w_used": t["w_used"], "w_total": t["w_total"],
                "upside_pct": None if not (cmp_ and t["avg"]) else {c: _r((t["avg"][i] / cmp_ - 1) * 100, 1) for i, c in enumerate(CASES)}}

    def adr_block(path, am):
        return {"path": [{"label": p["label"], "adr": _r(p["adr"], 4)} for p in path["path"]],
                "fy": path["fy"], "adr_fy": _r(am["adr_fy"], 4), "txn_cr": _r(am["txn"], 2), "other_income_cr": am["oi"],
                "total_cr": _r(am["total"], 2), "pat_cr": _r(am["pat"], 2), "eps": _r(am["eps"], 2),
                "fwd": _cases(am["fwd"]), "mid": _cases(am["mid"]), "now": _cases(am["now"]),
                # ExchangesDash's ADR-model table: the FY-end target against the price
                "fwd_upside_pct": None if not cmp_ or am["eps"] is None else {c: _r((am["fwd"][i] / cmp_ - 1) * 100, 1) for i, c in enumerate(CASES)}}

    fit = ff["fit"]
    return {
        "source": cfg.get("source"), "inputs_as_of": cfg.get("as_of"), "inputs": cfg,
        "shares_cr": shares, "price": cmp_, "price_date": price_date or (prices[-1][0] if prices else None),
        "last_revenue_date": last, "quarter": f"Q{start[0]} FY {start[1]}",
        "adr45": _r(adr45, 6), "n45": len(r45), "q_adr": _r(sum(r[1] for r in q_rows) / len(q_rows), 4), "q_n": len(q_rows),
        "fit": None if not fit else {
            "intercept": _r(fit["intercept"], 6), "slope": _r(fit["slope"], 6), "se": _r(fit["se"], 4), "n": fit["n"],
            "r2": _r(fit["r2"], 4), "ab_mean": _r(fit["ab_mean"], 6), "ab_sd": _r(fit["ab_sd"], 6),
            "t_nw": _r(fit["t_nw"], 2), "nw_lags": fit["nw_lags"], "dw": _r(fit["dw"], 3), "ma_spread_pct": _r(fit["ma_spread"] * 100, 1),
            "holdout": None if not fit["holdout"] else {k: (_r(x, 2) if isinstance(x, float) else x) for k, x in fit["holdout"].items()}},
        "fit_why": ff["fit_why"],
        "ratio": None if not ff["ratio"] else {"mean": _r(ff["ratio"]["mean"], 6), "sd": _r(ff["ratio"]["sd"], 6), "n": ff["ratio"]["n"]},
        "ratio_why": ff["ratio_why"], "window": ff["win"],
        "adr_model": adr_block(m["path"], m["adr_model"]),
        "adr_model_est": None if m["est_is_dma"] else adr_block(m["path_est"], m["adr_model_est"]),
        "dma": table(m["dma"]), "est": None if m["est_is_dma"] else table(m["est"]),
    }
