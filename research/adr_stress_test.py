#!/usr/bin/env python3
"""ADR-trend edge stress test — implements Docs/ADR_Edge_StressTest_Preregistration.md.

Parts: B = walk-forward on the stock, E = feature screen of other MCX data,
C = option pricing from NSE bhavcopy (needs research/fetch_nse_fo_bhav.py output).
Part C also prices a per-leg spread model from live Dhan quotes, with and without liquidity scaling
(h = 'model' / 'model_liq'; docs/ADR_PartC_SpreadModel_Sensitivity.md). It needs the calibration days:
  fetch_nse_fo_bhav.py BHAV_DIR MCX --days <LIQ_REF_DAYS>

Run:
  scripts/mcx_uv.sh --extra research \
    python -I research/adr_stress_test.py B|E|C [BHAV_DIR] [--rev reported|pit|flat]
  ... adr_stress_test.py Bcmp     # part B on all three revenue series, side by side

--rev picks the Jan 2022 - Aug 2024 revenue series (see REV_MODE below); default reported.
"""
from __future__ import annotations
import sys, json, math, functools, urllib.request
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import numpy as np, pandas as pd, yfinance as yf
from scipy import stats
from lib.mcx_config import SUPABASE_URL, SUPABASE_ANON_KEY, supabase_headers

H = {**supabase_headers(SUPABASE_ANON_KEY)}
VARIANTS = [(w, L) for w in (20, 45, 60) for L in (10, 20, 40)]
PRIMARY = (45, 20)
TEST_YEARS = (2023, 2024, 2025, 2026)


def fetch(table, select, order, flt=""):
    rows, off = [], 0
    while True:
        url = f"{SUPABASE_URL}/rest/v1/{table}?select={select}&order={order}{flt}&offset={off}&limit=1000"
        batch = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=H)).read())
        rows += batch
        if len(batch) < 1000:
            return pd.DataFrame(rows)
        off += 1000


def spearman(x, y, min_n=8):
    m = x.notna() & y.notna()
    if m.sum() < min_n:
        return None
    return float(stats.spearmanr(x[m], y[m])[0])


def ic_nonoverlap(df, sig, ret, h, min_n=8):
    """Mean Spearman IC over the h non-overlapping subsamples; t uses the per-subsample n."""
    vals, ns = [], []
    for off in range(h):
        sub = df.iloc[off::h]
        r = spearman(sub[sig], sub[ret], min_n)
        if r is not None and not math.isnan(r):
            vals.append(r); ns.append(int((sub[sig].notna() & sub[ret].notna()).sum()))
    if not vals:
        return None
    m, n = float(np.mean(vals)), int(np.mean(ns))
    t = m * math.sqrt(max(n - 2, 1)) / math.sqrt(max(1e-9, 1 - m * m))
    return {"ic": round(m, 3), "t": round(t, 2), "n": n}


# ---------------------------------------------------------------- revenue series
# mcx_daily_revenue rows from Jan 2022 to Aug 2024 (source mcx_historical_backfill) were
# rebuilt from MCX notional with a per-quarter scale k_q fitted to MCX's *reported*
# quarterly revenue: fut_rev = fut_notl * k_q * 2 / 1e7, opt_rev = opt_notl * 0.016 * k_q * 2 / 1e7,
# plus Rs 0.95 Cr non-transaction revenue. Results come out ~45 days after the quarter ends,
# so the "reported" series carries look-ahead. REV_MODE picks the series (correction 20 Nov 2026):
#   reported  the table as stored (the original 28 Oct 2026 run)
#   pit       point-in-time: each backfill row re-scaled with the k of the latest quarter whose
#             results were out (quarter end + 45 days, usable from the next day); the first
#             quarter's k before any result is out
#   flat      one k (the first quarter's) for every backfill row: notional only, no results input
BACKFILL_SOURCE = "mcx_historical_backfill"
RESULTS_LAG_DAYS = 45
REV_MODES = ("reported", "pit", "flat")
REV_MODE = "reported"


def quarter_k(bf: pd.DataFrame) -> pd.Series:
    """Per calendar quarter k_q, read back from the backfill rows (constant within a quarter)."""
    k = bf["fut_rev_cr"] / bf["fut_notl_cr"] * 1e7 / 2
    q = bf["trading_date"].dt.to_period("Q")
    g = k.groupby(q)
    spread = (g.max() - g.min()).max()
    assert spread < 0.5, f"k_q not constant within a quarter (spread {spread:.2f})"
    return g.median()


def pit_k(dates: pd.Series, kq: pd.Series, lag_days: int = RESULTS_LAG_DAYS) -> pd.Series:
    """k of the latest quarter whose results were public before each date."""
    out_on = pd.Series(kq.index.to_timestamp(how="end").normalize() + pd.Timedelta(days=lag_days), index=kq.index)
    def k_for(d):
        known = kq[out_on < d]
        return float(known.iloc[-1]) if len(known) else float(kq.iloc[0])
    return dates.map(k_for)


def rescale_backfill(rev: pd.DataFrame, mode: str) -> pd.Series:
    """total_rev_cr with the backfill rows re-scaled for the given mode."""
    total = rev["total_rev_cr"].astype(float).copy()
    if mode == "reported":
        return total
    bf = rev[rev["source"] == BACKFILL_SOURCE]
    kq = quarter_k(bf)
    k_row = bf["trading_date"].dt.to_period("Q").map(kq).astype(float)
    k_new = pit_k(bf["trading_date"], kq) if mode == "pit" else pd.Series(float(kq.iloc[0]), index=bf.index)
    tx = bf["fut_rev_cr"].astype(float) + bf["opt_rev_cr"].astype(float)
    total.loc[bf.index] = tx * k_new / k_row + bf["nontx_rev_cr"].astype(float)
    return total


def revenue(mode: str | None = None):
    mode = mode or REV_MODE
    rev = fetch("mcx_daily_revenue", "trading_date,source,fut_rev_cr,fut_notl_cr,opt_rev_cr,nontx_rev_cr,total_rev_cr",
                "trading_date.asc")
    rev["trading_date"] = pd.to_datetime(rev["trading_date"])
    rev["total_rev_cr"] = rescale_backfill(rev, mode)
    return rev[rev["total_rev_cr"] > 0].set_index("trading_date")["total_rev_cr"].sort_index()


def adr_trend(rev, w, L):
    adr = rev.rolling(w, min_periods=w).mean()
    return np.log(adr / adr.shift(L))


@functools.lru_cache(maxsize=1)
def stock_daily():
    d = yf.download("MCX.NS", start="2021-12-01", interval="1d", auto_adjust=True, progress=False)
    d.columns = [c[0] if isinstance(c, tuple) else c for c in d.columns]
    d.index = pd.to_datetime(d.index)
    return d


def forward_frame(signals: dict, px, horizons=(10, 20)):
    """One row per MCX signal date: entry = next NSE open, exit = close h NSE days later.
    exit_date is kept so walk-forward windows can use only fully-known returns."""
    nse = px.index
    rows = []
    any_sig = next(iter(signals.values()))
    for d in any_sig.index:
        i = nse.searchsorted(d, side="right")  # first NSE day strictly after d
        if i >= len(nse):
            continue
        r = {"date": d, "year": d.year}
        o = px["Open"].iloc[i]
        for h in horizons:
            j = i + h - 1
            r[f"ret_{h}"] = px["Close"].iloc[j] / o - 1 if j < len(nse) else np.nan
            r[f"exit_{h}"] = nse[j] if j < len(nse) else pd.NaT
        for k, s in signals.items():
            r[k] = s.get(d, np.nan)
        rows.append(r)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- Part B
def part_b():
    rev, px = revenue(), stock_daily()
    sigs = {f"v{w}_{L}": adr_trend(rev, w, L) for w, L in VARIANTS}
    df = forward_frame(sigs, px)
    pk = f"v{PRIMARY[0]}_{PRIMARY[1]}"
    out = {"per_year_primary": {}, "pooled_oos_primary": {}, "variants_pooled_oos_20d": {},
           "walk_forward_selection": {}}
    for y in range(2022, 2027):
        sub = df[df["year"] == y]
        out["per_year_primary"][y] = {h: ic_nonoverlap(sub, pk, f"ret_{h}", h) for h in (10, 20)}
    oos = df[df["year"] >= 2023]
    out["pooled_oos_primary"] = {h: ic_nonoverlap(oos, pk, f"ret_{h}", h) for h in (10, 20)}
    for k in sigs:
        out["variants_pooled_oos_20d"][k] = ic_nonoverlap(oos, k, "ret_20", 20)
    # walk-forward selection: choose by 20d IC on returns fully known before Jan 1 of Y
    picked = []
    for y in TEST_YEARS:
        cut = pd.Timestamp(f"{y}-01-01")
        train = df[df["exit_20"] < cut]
        scores = {k: (ic_nonoverlap(train, k, "ret_20", 20) or {"ic": -9})["ic"] for k in sigs}
        best = max(scores, key=scores.get)
        test = df[df["year"] == y][["date", "ret_10", "ret_20", best]].rename(columns={best: "sel"})
        picked.append(test)
        out["walk_forward_selection"][y] = {"picked": best, "train_ic": scores[best],
                                            "test_ic_20d": ic_nonoverlap(test, "sel", "ret_20", 20)}
    sel = pd.concat(picked).sort_values("date")
    out["walk_forward_selection"]["pooled_oos"] = {h: ic_nonoverlap(sel, "sel", f"ret_{h}", h) for h in (10, 20)}
    pos = sum(1 for v in out["variants_pooled_oos_20d"].values() if v and v["ic"] > 0)
    yrs_pos = sum(1 for y in TEST_YEARS if (out["per_year_primary"][y][20] or {"ic": -1})["ic"] > 0)
    p = out["pooled_oos_primary"][20]
    out["criteria"] = {
        "1_pooled_oos_ic>0_t>=2": bool(p and p["ic"] > 0 and p["t"] >= 2),
        "2_positive_in_>=3_of_4_years": f"{yrs_pos}/4",
        "3_>=6_of_9_variants_positive": f"{pos}/9",
    }
    return out


# ---------------------------------------------------------------- Part E
def part_e():
    rev, px = revenue(), stock_daily()
    base = adr_trend(rev, *PRIMARY)
    feats = {}
    cd = fetch("mcx_commodity_daily", "trading_date,commodity_head,instrument_type,turnover_cr", "trading_date.asc")
    cd["trading_date"] = pd.to_datetime(cd["trading_date"])
    tot = cd.groupby("trading_date")["turnover_cr"].sum()
    opt = cd[cd["instrument_type"].isin(["OPTFUT", "OPTIDX"])].groupby("trading_date")["turnover_cr"].sum().reindex(tot.index).fillna(0)
    bul = cd[cd["commodity_head"] == "BULLION"].groupby("trading_date")["turnover_cr"].sum().reindex(tot.index).fillna(0)
    o20 = opt.rolling(20).mean()
    feats["E1_opt_turnover_trend"] = np.log(o20 / o20.shift(20))
    share = (opt / tot).rolling(20).mean()
    feats["E2_opt_share_shift"] = share - share.shift(20)
    bshare = (bul / tot).rolling(20).mean()
    feats["E3_bullion_share_shift"] = bshare - bshare.shift(20)
    ic_ = fetch("mcx_icomdex_daily", "trading_date,close", "trading_date.asc", "&index_code=eq.MCXCOMPDEX")
    ic_["trading_date"] = pd.to_datetime(ic_["trading_date"])
    c = ic_.set_index("trading_date")["close"].astype(float).sort_index()
    rv = np.log(c).diff().rolling(20).std() * math.sqrt(252)
    feats["E4_comdex_vol_trend"] = np.log(rv / rv.shift(20))
    val = fetch("mcx_valuation", "trading_date,close_price,fair_value_base", "trading_date.asc")
    val["trading_date"] = pd.to_datetime(val["trading_date"])
    val = val.set_index("trading_date")
    feats["E5_valuation_gap"] = val["close_price"].astype(float) / val["fair_value_base"].astype(float) - 1
    ms = fetch("mcx_model_signals", "trading_date,ensemble_score", "trading_date.asc")
    ms["trading_date"] = pd.to_datetime(ms["trading_date"])
    feats["E6_ensemble_score"] = ms.set_index("trading_date")["ensemble_score"].astype(float)
    # Deviation (logged in the pre-registration): older mcxccl rows have no expiry and a different
    # "total" definition, so use initial_margin_pct and drop changes that straddle a source switch.
    mg = fetch("mcx_margin_daily", "snapshot_date,symbol,instrument,expiry,initial_margin_pct,source", "snapshot_date.asc",
               "&symbol=in.(GOLD,SILVER,CRUDEOIL)&instrument=eq.FUTCOM")
    mg["snapshot_date"] = pd.to_datetime(mg["snapshot_date"])
    mg["expiry"] = pd.to_datetime(mg["expiry"], errors="coerce")
    mg = mg[(mg["expiry"].isna() | (mg["expiry"] >= mg["snapshot_date"])) & mg["initial_margin_pct"].notna()]
    near = mg.sort_values("expiry", na_position="first").groupby(["snapshot_date", "symbol"]).first().reset_index()
    lvl = near.groupby("snapshot_date")["initial_margin_pct"].mean().astype(float)
    src = near.groupby("snapshot_date")["source"].agg(lambda s: s.mode().iloc[0])
    e7 = lvl - lvl.shift(20)
    feats["E7_margin_trend"] = e7[src == src.shift(20)]
    op = fetch("mcx_oi_participants", "*", "report_date.asc")
    op["report_date"] = pd.to_datetime(op["report_date"])
    sides = [c for c in op.columns if c.endswith("_long") or c.endswith("_short")]
    op[sides] = op[sides].apply(pd.to_numeric, errors="coerce")
    g = op.groupby("report_date")[sides].sum()
    pshare = ((g["prop_long"] + g["prop_short"]) / g.sum(axis=1)).rolling(20).mean()
    feats["E8_prop_share_shift"] = pshare - pshare.shift(20)

    out = {}
    for k, f in feats.items():
        f = f.dropna().sort_index()
        sig = {"f": f, "base": base.reindex(f.index)}
        df = forward_frame(sig, px, horizons=(20,)).dropna(subset=["f", "ret_20"])
        # partial: rank-residualise the feature on the ADR trend
        m = df["base"].notna()
        rf, rb = df.loc[m, "f"].rank(), df.loc[m, "base"].rank()
        b = np.polyfit(rb, rf, 1)
        df.loc[m, "f_resid"] = rf - np.polyval(b, rb)
        out[k] = {"from": str(df["date"].min().date()), "raw": ic_nonoverlap(df, "f", "ret_20", 20),
                  "partial_vs_adr": ic_nonoverlap(df[m], "f_resid", "ret_20", 20),
                  "corr_with_adr": round(float(stats.spearmanr(df.loc[m, "f"], df.loc[m, "base"])[0]), 2)}
    return out


# ---------------------------------------------------------------- Part C
from lib.options_costs import (FUT_TXN, FUT_STT_SELL, GST, BROKERAGE, DEFAULT_LOT, TICK,
                               leg_fees)
HALF_SPREADS = (0.0, 0.01, 0.025, 0.05, 0.10)
SPLIT_DATE = "2026-01-02"  # MCX 1:5 split; bhavcopy prices switch units on this day


# Spread model (docs/ADR_PartC_SpreadModel_Sensitivity.md, pre-registered 29 Nov 2026): median live
# Dhan half-spreads, near-month, OTM side, by moneyness bucket and NSE trading days to expiry
# (tasks/option_quote_history.md, from data/options_paper/spreads.csv, 28 Oct - 20 Nov 2026).
SPREAD_MODELS = ("model", "model_liq")
SPREAD_BUCKET_MID = (0.0075, 0.025, 0.05, 0.0825)  # midpoints of <1.5%, 1.5-3.5%, 3.5-6.5%, 6.5-10%
SPREAD_ENTRY = (0.0037, 0.0037, 0.0044, 0.0056)    # 5+ trading days to expiry
SPREAD_EXIT = (0.0088, 0.0087, 0.0129, 0.0254)     # 1-4 trading days to expiry
LIQ_REF_EXPIRY = "2026-11-23"
LIQ_REF_DAYS = ("2026-10-28", "2026-10-29", "2026-10-30", "2026-11-02", "2026-11-03", "2026-11-04", "2026-11-05",
                "2026-11-06", "2026-11-09", "2026-11-11", "2026-11-12", "2026-11-17", "2026-11-18", "2026-11-19",
                "2026-11-20")
LIQ_FLOOR, LIQ_CAP = 1.0, 4.0


def model_half_spread(strike, opt, fut, dte):
    """Half-spread for one leg: ITM -> ATM value; OTM -> linear in OTM distance between bucket
    midpoints, flat outside them; dte >= 5 entry row, 1-4 exit row."""
    assert dte >= 1, "expiry day is never traded"
    row = SPREAD_ENTRY if dte >= 5 else SPREAD_EXIT
    m = strike / fut - 1
    otm = (opt == "CE" and m > 0) or (opt == "PE" and m < 0)
    d = abs(m) if otm else 0.0
    return float(np.interp(d, SPREAD_BUCKET_MID, row))


def liq_factor(ref, series):
    return float(min(LIQ_CAP, max(LIQ_FLOOR, math.sqrt(ref / series)))) if series > 0 else LIQ_CAP


def leg_cost(price, qty_sign, lot, h, opening):
    """Per-share cost of one leg trade. qty_sign +1 buy / -1 sell."""
    slip = max(price * h, TICK) if h > 0 else 0.0
    return slip + leg_fees(price, qty_sign, lot)


def part_c(bhav_dir: Path):
    bh = pd.read_csv(bhav_dir / "mcx_bhav.csv", dtype={"opt": str})
    for col in ("strike", "close", "settle", "contracts", "lot"):
        bh[col] = pd.to_numeric(bh[col], errors="coerce")
    sched = json.loads((bhav_dir / "schedule.json").read_text())
    nse_days = json.loads((bhav_dir / "nse_days.json").read_text())
    nse_pos = {d: i for i, d in enumerate(nse_days)}
    near_opt = bh[bh["inst"] == "OPTSTK"].groupby(["date", "expiry"])["contracts"].sum()

    def near_contracts(days, exp):
        v = [float(near_opt.get((d, exp), np.nan)) for d in days]
        v = [x for x in v if not math.isnan(x)]
        return float(np.median(v)) if v else None

    liq_ref = near_contracts(LIQ_REF_DAYS, LIQ_REF_EXPIRY)
    assert liq_ref, "fetch the calibration days first: fetch_nse_fo_bhav.py OUT MCX --days " + ",".join(LIQ_REF_DAYS)
    liq_rows, spread_legs = [], []
    rev = revenue()
    sig = adr_trend(rev, *PRIMARY)
    sig_dates = sig.dropna().index

    def z_at(d):
        prior = sig[sig.index < d].dropna()
        if len(prior) < 120:
            return None, None
        s = prior.iloc[-1]
        hist = prior.iloc[:-1]
        return float(s), float((s - hist.mean()) / hist.std())

    def quote(day, inst, exp, strike=0, opt="XX"):
        q = bh[(bh["date"] == day) & (bh["inst"] == inst) & (bh["expiry"] == exp)]
        if inst == "OPTSTK":
            q = q[(q["strike"] == strike) & (q["opt"] == opt)]
        if q.empty:
            return None, None
        r = q.iloc[0]
        stale = not (r["contracts"] > 0)
        px = r["settle"] if stale or not (r["close"] > 0) else r["close"]
        return float(px), stale

    trades = []
    for s in sched:
        exp = s["expiry"]
        for sch, entry in (("A", s["entry_A"]), ("B", s["entry_B"])):
            exit_ = s["exit"]
            if entry < SPLIT_DATE <= exit_:
                continue  # entry in pre-split prices, exit in post-split prices
            raw, z = z_at(pd.Timestamp(entry))
            if raw is None:
                continue
            F0, _ = quote(entry, "FUTSTK", exp)
            F1, _ = quote(exit_, "FUTSTK", exp)
            if not F0 or not F1:
                continue
            dte0, dte1 = nse_pos[exp] - nse_pos[entry], nse_pos[exp] - nse_pos[exit_]
            L_series = near_contracts((s["entry_A"], s["entry_B"], s["exit"]), exp)
            fac = liq_factor(liq_ref, L_series)
            liq_rows.append({"sched": sch, "expiry": exp, "contracts": L_series, "factor": fac})
            lots = bh[(bh["date"] == entry) & (bh["expiry"] == exp)]["lot"].dropna()
            lot = float(lots.iloc[0]) if len(lots) else DEFAULT_LOT
            strikes = np.array(sorted(bh[(bh["date"] == entry) & (bh["inst"] == "OPTSTK") & (bh["expiry"] == exp)]["strike"].unique()))
            if len(strikes) < 3:
                continue
            atm = float(strikes[np.abs(strikes - F0).argmin()])
            c_otm = float(strikes[np.abs(strikes - F0 * 1.05).argmin()])
            p_otm = float(strikes[np.abs(strikes - F0 * 0.95).argmin()])
            for direction in (+1, -1):
                # legs: (strike, opt, qty) with qty +1 long / -1 short
                if direction > 0:
                    legs = {"S1": [(atm, "CE", 1)], "S2": [(atm, "CE", 1), (c_otm, "CE", -1)],
                            "S3": [(atm, "PE", -1), (p_otm, "PE", 1)]}
                else:
                    legs = {"S1": [(atm, "PE", 1)], "S2": [(atm, "PE", 1), (p_otm, "PE", -1)],
                            "S3": [(atm, "CE", -1), (c_otm, "CE", 1)]}
                for name, L in legs.items():
                    if len({k for k, _, _ in L}) < len(L):
                        continue  # OTM collapsed onto ATM
                    q0 = [quote(entry, "OPTSTK", exp, k, o) for k, o, _ in L]
                    q1 = [quote(exit_, "OPTSTK", exp, k, o) for k, o, _ in L]
                    if any(p is None for p, _ in q0 + q1):
                        continue
                    stale = any(st for _, st in q0 + q1)
                    gross = sum(qty * (q1[i][0] - q0[i][0]) for i, (_, _, qty) in enumerate(L))
                    net_entry = sum(qty * q0[i][0] for i, (_, _, qty) in enumerate(L))
                    width = abs(L[0][0] - L[1][0]) if len(L) == 2 else None
                    risk = net_entry if name in ("S1", "S2") else (width - (-net_entry))
                    if risk is None or risk <= 0:
                        continue
                    hm0 = [model_half_spread(k, o, F0, dte0) for k, o, _ in L]
                    hm1 = [model_half_spread(k, o, F1, dte1) for k, o, _ in L]
                    for i, (k, o, _) in enumerate(L):
                        spread_legs.append({"sched": sch, "struct": name, "year": entry[:4], "entry_h": hm0[i],
                                            "exit_h": hm1[i], "factor": fac,
                                            "exit_otm_gt10": bool((o == "CE" and k / F1 - 1 > .10) or (o == "PE" and k / F1 - 1 < -.10))})
                    for h in HALF_SPREADS + SPREAD_MODELS:
                        if h in SPREAD_MODELS:
                            f = fac if h == "model_liq" else 1.0
                            h0, h1 = [x * f for x in hm0], [x * f for x in hm1]
                        else:
                            h0 = h1 = [h] * len(L)
                        cost = sum(leg_cost(q0[i][0], qty, lot, h0[i], True) + leg_cost(q1[i][0], -qty, lot, h1[i], False)
                                   for i, (_, _, qty) in enumerate(L))
                        trades.append({"sched": sch, "expiry": exp, "entry": entry, "struct": name, "dir": direction,
                                       "sig": raw, "z": z, "h": h, "ret": (gross - cost) / risk, "stale": stale})
                # S0 futures
                for h in HALF_SPREADS + SPREAD_MODELS:
                    cost = F0 * FUT_TXN * (1 + GST) + F1 * FUT_TXN * (1 + GST) + (F1 if direction > 0 else F0) * FUT_STT_SELL + 2 * BROKERAGE / lot
                    trades.append({"sched": sch, "expiry": exp, "entry": entry, "struct": "S0", "dir": direction,
                                   "sig": raw, "z": z, "h": h, "ret": (direction * (F1 - F0) - cost) / F0, "stale": False})
    T = pd.DataFrame(trades)
    T.to_csv(bhav_dir / "trades_all.csv", index=False)

    def summarise(x):
        r = x["ret"]
        cum = r.cumsum()
        return {"n": int(len(r)), "stale": int(x["stale"].sum()), "mean": round(r.mean(), 4), "median": round(r.median(), 4),
                "hit": round(float((r > 0).mean()), 3), "t": round(r.mean() / r.std() * math.sqrt(len(r)), 2) if len(r) > 2 and r.std() > 0 else None,
                "sum": round(r.sum(), 3), "worst": round(r.min(), 3), "max_dd": round(float((cum.cummax() - cum).max()), 3)}

    out = {}
    for sch in ("A", "B"):
        for st in ("S0", "S1", "S2", "S3"):
            base_rows = T[(T["sched"] == sch) & (T["struct"] == st)]
            for h in HALF_SPREADS + SPREAD_MODELS:
                b = base_rows[base_rows["h"].astype(str) == str(h)]
                r1 = b[np.sign(b["sig"]) == b["dir"]]
                r2 = r1[r1["z"].abs() >= 0.5]
                bench = b[b["dir"] == 1]
                key = f"{sch}|{st}|h={h}"
                out[key] = {"R1": summarise(r1), "R2": summarise(r2), "bench_always_bull": summarise(bench),
                            "R1_bull": summarise(r1[r1["dir"] == 1]), "R1_bear": summarise(r1[r1["dir"] == -1]),
                            "R2_bear": summarise(r2[r2["dir"] == -1])}
                # post-hoc bullish filter (Schedule B in the Results doc): signal > 0 -> bull, else flat
                bull = b[b["dir"] == 1]
                out[key]["bull_sig_pos"] = summarise(bull[bull["sig"] > 0])
                out[key]["bull_sig_nonpos"] = summarise(bull[bull["sig"] <= 0])
                if h in (0.025,) + SPREAD_MODELS:
                    out[key]["R1_by_year"] = r1.groupby(r1["entry"].str[:4])["ret"].mean().round(3).to_dict()
            # breakeven half-spread for R1 and R2 (linear interpolation on the grid)
            for rule in ("R1", "R2"):
                xs, ys = [], []
                for h in HALF_SPREADS:
                    xs.append(h); ys.append(out[f"{sch}|{st}|h={h}"][rule]["mean"])
                be = None
                for i in range(len(xs) - 1):
                    if ys[i] > 0 >= ys[i + 1]:
                        be = xs[i] + (xs[i + 1] - xs[i]) * ys[i] / (ys[i] - ys[i + 1])
                if ys[0] <= 0:
                    be = "negative even at zero spread"
                elif be is None:
                    be = f">{xs[-1]}"
                out[f"{sch}|{st}|breakeven_{rule}"] = be
    LQ = pd.DataFrame(liq_rows).drop_duplicates(["sched", "expiry"])
    LQ.to_csv(bhav_dir / "liquidity_factors.csv", index=False)
    SL = pd.DataFrame(spread_legs)
    out["spread_model"] = {
        "liq_ref_contracts": liq_ref,
        "liq_by_year": LQ[LQ["sched"] == "B"].assign(year=LQ["expiry"].str[:4]).groupby("year")
                         .agg(series=("factor", "size"), median_contracts=("contracts", "median"),
                              median_factor=("factor", "median"), max_factor=("factor", "max")).round(2).to_dict("index"),
        "mean_leg_half_spread": SL.groupby(["sched", "struct"]).agg(
            entry=("entry_h", "mean"), exit=("exit_h", "mean"),
            entry_liq=("entry_h", lambda x: float((x * SL.loc[x.index, "factor"]).mean())),
            exit_liq=("exit_h", lambda x: float((x * SL.loc[x.index, "factor"]).mean()))).round(4)
            .reset_index().to_dict("records"),
        "legs": int(len(SL)), "exit_legs_otm_gt10pct": int(SL["exit_otm_gt10"].sum()),
    }
    return out


def part_b_compare():
    """Part B on each revenue series, plus a compact side-by-side table."""
    global REV_MODE
    full = {}
    for m in REV_MODES:
        REV_MODE = m
        full[m] = part_b()
    REV_MODE = "reported"

    def ic(x):
        return f"{x['ic']:+.2f} (t {x['t']:.2f})" if x else "-"
    rows = {}
    for h in (10, 20):
        rows[f"pooled_oos_primary_{h}d"] = {m: ic(full[m]["pooled_oos_primary"][h]) for m in REV_MODES}
    for y in range(2022, 2027):
        rows[f"primary_20d_{y}"] = {m: ic(full[m]["per_year_primary"][y][20]) for m in REV_MODES}
    for k in full["reported"]["variants_pooled_oos_20d"]:
        rows[f"variant_{k}_20d"] = {m: ic(full[m]["variants_pooled_oos_20d"][k]) for m in REV_MODES}
    for y in TEST_YEARS:
        rows[f"wf_{y}"] = {m: f"{full[m]['walk_forward_selection'][y]['picked']} "
                              f"{ic(full[m]['walk_forward_selection'][y]['test_ic_20d'])}" for m in REV_MODES}
    for h in (10, 20):
        rows[f"wf_pooled_oos_{h}d"] = {m: ic(full[m]["walk_forward_selection"]["pooled_oos"][h]) for m in REV_MODES}
    for c in full["reported"]["criteria"]:
        rows[c] = {m: full[m]["criteria"][c] for m in REV_MODES}
    return {"table": rows, "full": full}


if __name__ == "__main__":
    args = sys.argv[1:]
    if "--rev" in args:
        i = args.index("--rev")
        REV_MODE = args[i + 1]
        assert REV_MODE in REV_MODES, f"--rev must be one of {REV_MODES}"
        del args[i:i + 2]
    part = args[0]
    res = {"B": part_b, "E": part_e, "Bcmp": part_b_compare}.get(part, lambda: part_c(Path(args[1])))()
    print(json.dumps(res, indent=1, default=str))
