#!/usr/bin/env python3
"""India VIX and MCX stock-option signals for MCX Ltd — implements
docs/VIX_Options_Signals_Preregistration.md.

Modes:
  fetch dhan|yf|bhav     cache raw inputs in ~/.cache/mcx-vercel/vix_options/ (outside git)
  inventory              what each source holds; no feature-vs-return numbers
  run [OUT_JSON] [--traded-legs-only]
                         the pre-registered tables; OUT_JSON gets every per-day value. The flag is the
                         post-hoc sensitivity that drops settle-priced (untraded) option legs
  explore RUN_JSON       post-hoc (not pre-registered): reversal lifts against price-only controls
  size [RUNS]            size check of the decision rules: the same run on synthetic random-walk
                         prices (real features), counting passes, which are all false by construction

Run:
  scripts/mcx_uv.sh --extra research python -I research/vix_options_signals.py <mode> …

Timing: one row per NSE trading day. VIX / option features for day t use day t's close;
ADR features for day t use MCX revenue dated <= t (known 23:30). A signal on row t is entered
at the close of row t+1 and exited at row t+1+h. Every normaliser uses rows before t only.
"""
from __future__ import annotations
import csv, hashlib, io, json, math, os, sys, time, zipfile, urllib.request, datetime as dt
from bisect import bisect_right
from collections import Counter, defaultdict
from functools import reduce
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import numpy as np

CACHE = Path(os.environ.get("VIX_OPTIONS_CACHE", Path.home() / ".cache" / "mcx-vercel" / "vix_options"))
AXIS_START = "2007-11-01"      # first Dhan India VIX bar; features may use history from here
EVAL_START = "2015-01-01"      # V families are scored from here
DHAN_IDS = {"vix": 21, "nifty": 13}          # IDX_I security ids (scrip master, 29 Nov 2026)
MCX_EQ_ID = 31181                            # NSE_EQ, split-adjusted daily closes
BHAV_CSV = CACHE / "bhav" / "mcx_fo.csv"
BHAV_DONE = CACHE / "bhav" / "done.json"
BHAV_COLS = ["date", "fmt", "inst", "expiry", "strike", "opt", "open", "close", "settle", "contracts",
             "qty", "value", "oi", "chg_oi", "lot", "undl"]

# Sessions off the axis (prereg A): NSE Muhurat (about 1 hour) and the 2024 DR-site drill
# Saturdays (two short segments). Full Budget-day weekend sessions stay.
MUHURAT = {"2015-11-11", "2016-10-30", "2017-10-19", "2018-11-07", "2019-10-27", "2020-11-14",
           "2021-11-04", "2022-10-24", "2023-11-12", "2024-11-01", "2025-10-21", "2026-11-08"}
DR_DRILLS = {"2024-01-20", "2024-03-02", "2024-05-18"}
DROP_SESSIONS = MUHURAT | DR_DRILLS
SPLIT_DATE = "2026-01-02"      # 1:5 split, first ex-date session
UDIFF_START = "2024-07-08"
OI_UNIT_BREAKS = (SPLIT_DATE,)  # set in the prereg from the inventory unit check
PRICE_OVERRIDES: dict[str, float] = {}   # set in the prereg from the price cross-check

R = 0.065                       # flat rate in Black-76 (discount factor only)
HORIZONS = (5, 10, 20)
MIN_N, T_BAR, P_BAR = 6, 2.5, 0.05
N_PERM, PERM_SEED, MIN_SHIFT = 1000, 20261129, 60
ZIGZAG, REV_WIN = 0.10, 10
COST = 0.0025
COVERAGE_BAR = 0.80
MIN_SAMPLE = 250                # an indicator with fewer scoreable rows is reported as "not scored"
TRADED_LEGS_ONLY = False         # post-hoc sensitivity (results doc): True ignores untraded (settle-priced) legs
OPT_START = "2021-09-01"          # inventory coverage rule (prereg A): first month from which ≥ 80% of days have a traded ATM option


# ═════════════════════════════════════════════════════════════ fetch
def _dhan_post(path: str, body: dict) -> dict:
    from lib import dhan_client as dc
    cid, tok = dc._credentials()
    req = urllib.request.Request("https://api.dhan.co/v2/" + path, data=json.dumps(body).encode(), method="POST",
                                 headers={"access-token": tok, "client-id": cid, "Content-Type": "application/json",
                                          "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def ist_date(ts: float) -> str:
    """Dhan stamps daily bars at IST midnight (18:30 UTC the day before)."""
    return (dt.datetime.fromtimestamp(ts, dt.timezone.utc) + dt.timedelta(hours=5, minutes=30)).date().isoformat()


def fetch_dhan():
    (CACHE / "dhan").mkdir(parents=True, exist_ok=True)
    today = dt.date.today().isoformat()
    jobs = [(n, {"securityId": str(s), "exchangeSegment": "IDX_I", "instrument": "INDEX"}) for n, s in DHAN_IDS.items()]
    jobs.append(("mcx_eq", {"securityId": str(MCX_EQ_ID), "exchangeSegment": "NSE_EQ", "instrument": "EQUITY"}))
    for name, body in jobs:
        r = _dhan_post("charts/historical", {**body, "fromDate": "2005-01-01", "toDate": today})
        (CACHE / "dhan" / f"{name}.json").write_text(json.dumps(r))
        print(f"dhan {name}: {len(r.get('timestamp', []))} bars "
              f"{ist_date(r['timestamp'][0])} → {ist_date(r['timestamp'][-1])}")
        time.sleep(1.2)


def load_dhan(name: str) -> dict:
    """{date: close} from the cached raw Dhan JSON (a duplicate date keeps the last bar)."""
    r = json.loads((CACHE / "dhan" / f"{name}.json").read_text())
    return {ist_date(t): float(c) for t, c in zip(r["timestamp"], r["close"])}


def fetch_yf():
    import yfinance as yf
    (CACHE / "yf").mkdir(parents=True, exist_ok=True)
    for tick, name in (("^INDIAVIX", "vix"), ("^NSEI", "nifty"), ("MCX.NS", "mcx")):
        d = yf.download(tick, start="2007-01-01", progress=False, auto_adjust=False)
        d.columns = [c[0] if isinstance(c, tuple) else c for c in d.columns]
        d.index = d.index.strftime("%Y-%m-%d")
        d.to_csv(CACHE / "yf" / f"{name}.csv", index_label="date")
        print(f"yf {tick}: {len(d)} rows {d.index[0]} → {d.index[-1]}")


def load_yf(name: str, col: str = "Close") -> dict:
    out = {}
    for r in csv.DictReader(open(CACHE / "yf" / f"{name}.csv")):
        if r.get(col) not in (None, "", "nan"):
            out[r["date"]] = float(r[col])
    return out


def parse_bhav(data: bytes, d: dt.date, symbol: str = "MCX") -> list[dict]:
    """MCX OPTSTK/FUTSTK rows, keeping turnover, quantity, OI change and lot size
    (research/fetch_nse_fo_bhav.parse drops them). Stored as published; units reconciled in load_bhav."""
    z = zipfile.ZipFile(io.BytesIO(data))
    text = z.read(z.namelist()[0]).decode("utf-8", "replace")
    out = []
    for r in csv.DictReader(io.StringIO(text)):
        r = {k.strip(): (v or "").strip() for k, v in r.items() if k}
        if "TckrSymb" in r:  # UDiFF (from 8 Jul 2024)
            if r["TckrSymb"] != symbol or r.get("FinInstrmTp") not in ("STO", "STF"):
                continue
            out.append({"date": d.isoformat(), "fmt": "udiff",
                        "inst": "OPTSTK" if r["FinInstrmTp"] == "STO" else "FUTSTK",
                        "expiry": r["XpryDt"], "strike": r.get("StrkPric") or "0", "opt": r.get("OptnTp") or "XX",
                        "open": r.get("OpnPric", ""), "close": r["ClsPric"], "settle": r["SttlmPric"],
                        "contracts": "", "qty": r.get("TtlTradgVol", ""), "value": r.get("TtlTrfVal", ""),
                        "oi": r.get("OpnIntrst", ""), "chg_oi": r.get("ChngInOpnIntrst", ""),
                        "lot": r.get("NewBrdLotQty", ""), "undl": r.get("UndrlygPric", "")})
        elif r.get("SYMBOL") == symbol and r.get("INSTRUMENT") in ("OPTSTK", "FUTSTK"):
            exp = dt.datetime.strptime(r["EXPIRY_DT"], "%d-%b-%Y").date().isoformat()
            out.append({"date": d.isoformat(), "fmt": "old", "inst": r["INSTRUMENT"], "expiry": exp,
                        "strike": r["STRIKE_PR"], "opt": r["OPTION_TYP"], "open": r.get("OPEN", ""),
                        "close": r["CLOSE"], "settle": r["SETTLE_PR"], "contracts": r["CONTRACTS"], "qty": "",
                        "value": r.get("VAL_INLAKH", ""), "oi": r["OPEN_INT"], "chg_oi": r.get("CHG_IN_OI", ""),
                        "lot": "", "undl": ""})
    return out


def fetch_bhav(start: str = "2015-01-01"):
    """Every NSE trading day from `start` (the Dhan Nifty calendar), resumable."""
    import fetch_nse_fo_bhav as nb
    BHAV_CSV.parent.mkdir(parents=True, exist_ok=True)
    days = sorted(d for d in load_dhan("nifty") if d >= start)
    done = json.loads(BHAV_DONE.read_text()) if BHAV_DONE.exists() else {}
    new_file = not BHAV_CSV.exists()
    f = open(BHAV_CSV, "a", newline="")
    w = csv.DictWriter(f, fieldnames=BHAV_COLS)
    if new_file:
        w.writeheader()
    todo = [d for d in days if d not in done]
    print(f"bhav: {len(days)} NSE days from {start}, {len(todo)} to fetch", flush=True)
    for k, d in enumerate(todo):
        data = nb.fetch(dt.date.fromisoformat(d))
        if data is None:
            done[d] = "missing"
        else:
            rows = parse_bhav(data, dt.date.fromisoformat(d))
            w.writerows(rows)
            done[d] = len(rows)
        if k % 25 == 0 or k == len(todo) - 1:
            f.flush()
            BHAV_DONE.write_text(json.dumps(done))
            print(f"  {d}: {done[d]} rows ({k + 1}/{len(todo)})", flush=True)
        time.sleep(0.4)
    f.close()
    BHAV_DONE.write_text(json.dumps(done))


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()[:16]


# ═════════════════════════════════════════════════════════════ axis, prices, VIX
def build_axis():
    """NSE trading days (Dhan Nifty calendar) from AXIS_START, special sessions dropped,
    with MCX close (Dhan, split-adjusted; PRICE_OVERRIDES applied), VIX (Dhan; a day Dhan lacks
    comes from yfinance and is listed) and Nifty close."""
    nifty = load_dhan("nifty")
    eq = load_dhan("mcx_eq")
    eq.update(PRICE_OVERRIDES)
    vd, vy = load_dhan("vix"), load_yf("vix")
    dates = sorted(d for d in nifty if d >= AXIS_START and d not in DROP_SESSIONS)
    vix, filled = [], []
    for d in dates:
        if vd.get(d, 0) > 0:          # Dhan carries zero bars before India VIX's Mar 2008 launch
            vix.append(vd[d])
        elif vy.get(d, 0) > 0:
            vix.append(vy[d]); filled.append(d)
        else:
            vix.append(float("nan"))
    close = [eq.get(d, float("nan")) for d in dates]
    return {"dates": dates, "close": np.array(close, float), "vix": np.array(vix, float),
            "nifty": np.array([nifty[d] for d in dates], float), "vix_filled": filled}


# ═════════════════════════════════════════════════════════════ bhavcopy → option features
def _ncdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def b76(F, K, T, sig, call):
    df = math.exp(-R * T)
    v = sig * math.sqrt(T)
    d1 = (math.log(F / K) + 0.5 * v * v) / v
    d2 = d1 - v
    return df * (F * _ncdf(d1) - K * _ncdf(d2)) if call else df * (K * _ncdf(-d2) - F * _ncdf(-d1))


def implied_vol(price, F, K, T, call):
    """Black-76 IV by Brent; NaN outside the no-arbitrage bounds."""
    from scipy.optimize import brentq
    if not (price > 0 and F > 0 and K > 0 and T > 0):
        return float("nan")
    df = math.exp(-R * T)
    lo = df * max(F - K, 0.0) if call else df * max(K - F, 0.0)
    hi = df * F if call else df * K
    if not (lo + 1e-9 < price < hi):
        return float("nan")
    try:
        return brentq(lambda s: b76(F, K, T, s, call) - price, 1e-4, 5.0, xtol=1e-10, maxiter=200)
    except ValueError:
        return float("nan")


def load_bhav():
    """Rows as dicts of floats, de-duplicated; adds lot, vol_sh (shares traded), n_contracts and a
    traded flag.

    Lot size is a contract specification fixed at listing (changed only by the 2 Jan 2026 split
    adjustment). It is UDiFF's NewBrdLotQty where published; otherwise the gcd of that expiry's
    non-zero OI over its life, pre- and post-split separately (OI is always a whole number of lots;
    one day's gcd can be a multiple of the lot for a thin far month). Units (checked in the inventory):
    OI is shares in both formats; old-format CONTRACTS and UDiFF TtlTradgVol are contract counts."""
    rows = {}
    for r in csv.DictReader(open(BHAV_CSV)):
        key = (r["date"], r["inst"], r["expiry"], float(r["strike"] or 0), r["opt"])
        rows[key] = r
    num = lambda s: float(s) if s not in ("", None, "-") else float("nan")
    by_date = defaultdict(list)
    for (d, inst, exp, k, opt), r in rows.items():
        by_date[d].append({"inst": inst, "expiry": exp, "strike": k, "opt": opt, "fmt": r["fmt"],
                           "close": num(r["close"]), "settle": num(r["settle"]), "contracts": num(r["contracts"]),
                           "qty": num(r["qty"]), "value": num(r["value"]), "oi": num(r["oi"]),
                           "lot_pub": num(r["lot"]), "undl": num(r["undl"])})
    life = defaultdict(int)
    for d, rs in by_date.items():
        seg = d >= SPLIT_DATE
        for x in rs:
            if x["oi"] == x["oi"] and x["oi"] > 0:
                life[(x["expiry"], seg)] = math.gcd(life[(x["expiry"], seg)], int(round(x["oi"])))
    lots = {}
    for d, rs in by_date.items():
        seg = d >= SPLIT_DATE
        lots[d] = {}
        for x in rs:
            lot = x["lot_pub"] if x["lot_pub"] == x["lot_pub"] and x["lot_pub"] > 0 else (life.get((x["expiry"], seg)) or None)
            x["lot_gcd"] = life.get((x["expiry"], seg)) or None
            x["lot"] = lot
            lots[d][x["expiry"]] = lot
            n = x["contracts"] if x["fmt"] == "old" else x["qty"]
            x["n_contracts"] = n
            x["vol_sh"] = n * lot if lot and n == n else float("nan")
            x["traded"] = bool(n == n and n > 0)
    return dict(by_date), lots


def _t_years(d: str, e: str) -> float:
    return (dt.date.fromisoformat(e) - dt.date.fromisoformat(d)).days / 365.0


def chain_features(d: str, rs: list[dict]) -> dict:
    """Per-day option features from one day's MCX rows (prereg B)."""
    fut = {}
    for x in rs:
        if x["inst"] == "FUTSTK":
            p = x["close"] if x["close"] == x["close"] and x["close"] > 0 else x["settle"]
            if p == p and p > 0:
                fut[x["expiry"]] = p
    opts = [x for x in rs if x["inst"] == "OPTSTK" and x["opt"] in ("CE", "PE")]
    by_exp = defaultdict(dict)
    for x in opts:
        by_exp[x["expiry"]][(x["strike"], x["opt"])] = x
    out = {"n_fut": len(fut), "n_opt": len(opts)}
    per = {}
    for e, legs in by_exp.items():
        if e not in fut:
            continue
        T = _t_years(d, e)
        if T < 1 / 365:
            continue
        F = fut[e]

        def leg_iv(k, typ):
            x = legs.get((k, typ))
            if x is None:
                return float("nan"), False
            if TRADED_LEGS_ONLY and not x["traded"]:
                return float("nan"), False
            p = x["close"] if x["traded"] and x["close"] == x["close"] and x["close"] > 0 else x["settle"]
            return implied_vol(p, F, k, T, typ == "CE"), x["traded"]

        strikes = sorted({k for k, _ in legs})
        below = [k for k in strikes if k <= F]
        above = [k for k in strikes if k > F]
        atm, traded_any, atm_legs = float("nan"), False, {}
        if below or above:
            pts = []
            for k in ([below[-1]] if below else []) + ([above[0]] if above else []):
                ivs = []
                for typ in ("CE", "PE"):
                    iv, tr = leg_iv(k, typ)
                    atm_legs[f"{k:g}{typ}"] = (iv, tr)
                    traded_any |= tr
                    if iv == iv:
                        ivs.append(iv)
                if ivs:
                    pts.append((k, sum(ivs) / len(ivs)))
            if traded_any and pts:
                if len(pts) == 2:
                    (k1, v1), (k2, v2) = pts
                    atm = v1 + (v2 - v1) * (F - k1) / (k2 - k1)
                else:
                    atm = pts[0][1]
        skew = float("nan")
        pk = [k for k in strikes if k < F]
        ck = [k for k in strikes if k > F]
        if pk and ck:
            kp = min(pk, key=lambda k: abs(k - 0.95 * F))
            kc = min(ck, key=lambda k: abs(k - 1.05 * F))
            ivp, trp = leg_iv(kp, "PE")
            ivc, trc = leg_iv(kc, "CE")
            if trp and trc and ivp == ivp and ivc == ivc:
                skew = ivp - ivc
        per[e] = {"T": T, "F": F, "atm": atm, "skew": skew, "traded": traded_any, "legs": atm_legs}
    out["per_expiry"] = per
    # coverage flag (inventory): nearest expiry with T >= 1 day has a traded ATM leg
    near = sorted(per, key=lambda e: per[e]["T"])
    out["atm_traded"] = bool(near and per[near[0]]["traded"])
    elig = [e for e in near if per[e]["T"] >= 7 / 365 and per[e]["atm"] == per[e]["atm"]]
    tgt = 30 / 365
    iv30 = skew30 = float("nan")
    used = []
    if elig:
        lo = [e for e in elig if per[e]["T"] <= tgt]
        hi = [e for e in elig if per[e]["T"] > tgt]
        if lo and hi:
            e1, e2 = lo[-1], hi[0]
            T1, T2, s1, s2 = per[e1]["T"], per[e2]["T"], per[e1]["atm"], per[e2]["atm"]
            w = s1 * s1 * T1 + (s2 * s2 * T2 - s1 * s1 * T1) * (tgt - T1) / (T2 - T1)
            iv30 = math.sqrt(w / tgt) if w > 0 else float("nan")
            used = [e1, e2]
            k1, k2 = per[e1]["skew"], per[e2]["skew"]
            if k1 == k1 and k2 == k2:
                skew30 = k1 + (k2 - k1) * (tgt - T1) / (T2 - T1)
            else:
                skew30 = k1 if k1 == k1 else k2
        else:
            e1 = hi[0] if hi else lo[-1]
            iv30, skew30, used = per[e1]["atm"], per[e1]["skew"], [e1]
    out["iv30"], out["skew30"], out["iv30_expiries"] = iv30, skew30, used
    out["term"] = per[elig[0]]["atm"] / per[elig[1]]["atm"] if len(elig) >= 2 and per[elig[1]]["atm"] > 0 else float("nan")
    put_oi = sum(x["oi"] for x in opts if x["opt"] == "PE" and x["oi"] == x["oi"])
    call_oi = sum(x["oi"] for x in opts if x["opt"] == "CE" and x["oi"] == x["oi"])
    put_v = sum(x["vol_sh"] for x in opts if x["opt"] == "PE" and x["vol_sh"] == x["vol_sh"])
    call_v = sum(x["vol_sh"] for x in opts if x["opt"] == "CE" and x["vol_sh"] == x["vol_sh"])
    out["pcr_oi"] = put_oi / call_oi if call_oi > 0 else float("nan")
    out["pcr_vol"] = put_v / call_v if call_v > 0 else float("nan")
    fnear = fut[min(fut)] if fut else float("nan")
    notional = lambda inst: sum(x["vol_sh"] * fut.get(x["expiry"], fnear) for x in rs
                                if x["inst"] == inst and x["vol_sh"] == x["vol_sh"])
    out["vol_opt"], out["vol_fut"] = notional("OPTSTK"), notional("FUTSTK")
    out["contracts_opt"] = sum(x["n_contracts"] for x in opts if x["n_contracts"] == x["n_contracts"])
    out["contracts_fut"] = sum(x["n_contracts"] for x in rs if x["inst"] == "FUTSTK" and x["n_contracts"] == x["n_contracts"])
    oi_opt, oi_fut = defaultdict(float), defaultdict(float)
    for x in rs:
        if x["oi"] == x["oi"]:
            (oi_opt if x["inst"] == "OPTSTK" else oi_fut)[x["expiry"]] += x["oi"]
    out["oi_opt"], out["oi_fut"] = dict(oi_opt), dict(oi_fut)
    return out


def option_panel(axis: dict, by_date: dict) -> dict:
    """Option features on the axis (NaN where MCX had no F&O rows)."""
    dates = axis["dates"]
    feats = {k: np.full(len(dates), np.nan) for k in
             ("iv30", "skew30", "term", "pcr_oi", "pcr_vol", "vol_opt", "vol_fut", "contracts_opt", "contracts_fut")}
    chains = [None] * len(dates)
    for i, d in enumerate(dates):
        rs = by_date.get(d)
        if not rs:
            continue
        c = chain_features(d, rs)
        chains[i] = c
        if c["n_opt"] == 0 and c["n_fut"] == 0:
            continue
        for k in feats:
            feats[k][i] = c[k]
    return {"feats": feats, "chains": chains}


def oi_change(dates, chains, key, k):
    """Like-for-like k-row % change in OI (prereg B): expiries alive after day t and present on
    both days; missing when the window crosses an OI unit break (the split)."""
    out = np.full(len(dates), np.nan)
    for i in range(k, len(dates)):
        a, b = chains[i], chains[i - k]
        if not a or not b or any(dates[i - k] < br <= dates[i] for br in OI_UNIT_BREAKS):
            continue
        es = [e for e in a[key] if e > dates[i] and e in b[key]]
        base = sum(b[key][e] for e in es)
        if base > 0:
            out[i] = sum(a[key][e] for e in es) / base - 1
    return out


# ═════════════════════════════════════════════════════════════ normalisers (prior rows only)
def _window(x, i, L):
    w = x[max(0, i - L):i]
    w = w[~np.isnan(w)]
    return w if len(w) >= math.ceil(0.8 * L) else None


def roll_pct(x, L):
    """Percentile of x[t] among the L rows before t (ties count half); ≥ 80% of the window valid."""
    out = np.full(len(x), np.nan)
    for i in range(len(x)):
        if x[i] != x[i]:
            continue
        w = _window(x, i, L)
        if w is not None:
            out[i] = 100.0 * ((w < x[i]).sum() + 0.5 * (w == x[i]).sum()) / len(w)
    return out


def exp_pct(x, min_n=250):
    out = np.full(len(x), np.nan)
    for i in range(len(x)):
        if x[i] != x[i]:
            continue
        w = x[:i][~np.isnan(x[:i])]
        if len(w) >= min_n:
            out[i] = 100.0 * ((w < x[i]).sum() + 0.5 * (w == x[i]).sum()) / len(w)
    return out


def roll_z(x, L):
    out = np.full(len(x), np.nan)
    for i in range(len(x)):
        if x[i] != x[i]:
            continue
        w = _window(x, i, L)
        if w is not None and len(w) > 1 and w.std(ddof=1) > 0:
            out[i] = (x[i] - w.mean()) / w.std(ddof=1)
    return out


def roll_rank(x, L):
    out = np.full(len(x), np.nan)
    for i in range(len(x)):
        if x[i] != x[i]:
            continue
        w = _window(x, i, L)
        if w is not None and w.max() > w.min():
            out[i] = (x[i] - w.min()) / (w.max() - w.min())
    return out


def hv(close, m):
    """Annualised close-to-close vol of the m log returns ending at t (√252)."""
    lr = np.full(len(close), np.nan)
    lr[1:] = np.log(close[1:] / close[:-1])
    out = np.full(len(close), np.nan)
    for i in range(m, len(close)):
        w = lr[i - m + 1:i + 1]
        if not np.isnan(w).any():
            out[i] = w.std(ddof=1) * math.sqrt(252)
    return out


def log_change(x, k):
    out = np.full(len(x), np.nan)
    out[k:] = np.log(x[k:] / x[:-k])
    return out


# ═════════════════════════════════════════════════════════════ features and conditions
def build_features(axis, opt=None):
    """{name: array} of every normalised feature (prereg C), plus a registry of conditions:
    [(family, indicator, label, bool-or-nan array)]."""
    vix, close, nifty = axis["vix"], axis["close"], axis["nifty"]
    F, C = {}, []

    def thresh(fam, ind, name, arr, lows=(10, 20), highs=(80, 90), scale=1.0):
        for q in lows:
            C.append((fam, ind, f"{name} ≤ {q * scale:g}", _cmp(arr, "le", q * scale)))
        for q in highs:
            C.append((fam, ind, f"{name} ≥ {q * scale:g}", _cmp(arr, "ge", q * scale)))

    # V1 VIX percentile
    for L in (60, 120, 250):
        F[f"vix_pct{L}"] = roll_pct(vix, L)
        thresh("V1", "VIX percentile", f"VIX pct{L}", F[f"vix_pct{L}"])
    F["vix_pctexp"] = exp_pct(vix)
    thresh("V1", "VIX percentile", "VIX pct-exp", F["vix_pctexp"])
    # V2 VIX z-score: state and re-entry
    for L in (10, 20, 45, 60, 90, 120):
        z = F[f"vix_z{L}"] = roll_z(vix, L)
        zp = np.r_[np.nan, z[:-1]]
        for k in (1.0, 1.5, 2.0):
            C.append(("V2", "VIX z state", f"VIX z{L} ≥ +{k:g}", _cmp(z, "ge", k)))
            C.append(("V2", "VIX z state", f"VIX z{L} ≤ −{k:g}", _cmp(z, "le", -k)))
            C.append(("V2", "VIX z re-entry", f"VIX z{L} back below +{k:g}", _and(_cmp(zp, "ge", k), _cmp(z, "lt", k))))
            C.append(("V2", "VIX z re-entry", f"VIX z{L} back above −{k:g}", _and(_cmp(zp, "le", -k), _cmp(z, "gt", -k))))
    # V3 VIX change; Nifty implied − realised
    for k in (5, 10, 20):
        F[f"vix_chg{k}"] = log_change(vix, k)
        F[f"vix_chg{k}_pctexp"] = exp_pct(F[f"vix_chg{k}"])
        thresh("V3", "VIX change", f"VIX {k}d change pct-exp", F[f"vix_chg{k}_pctexp"], lows=(10,), highs=(90,))
    F["vrp"] = vix - 100 * hv(nifty, 20)
    for L in (120, 250):
        F[f"vrp_pct{L}"] = roll_pct(F["vrp"], L)
        thresh("V3", "Nifty IV − RV", f"VIX − Nifty HV20 pct{L}", F[f"vrp_pct{L}"])
    if opt is None:
        return F, C
    o, ch, dates = opt["feats"], opt["chains"], axis["dates"]
    # O1 IV30 rank and percentile
    for L in (45, 60, 90, 120, 250):
        F[f"iv30_rank{L}"] = roll_rank(o["iv30"], L)
        F[f"iv30_pct{L}"] = roll_pct(o["iv30"], L)
        thresh("O1", "IV30 rank", f"IV30 rank{L}", F[f"iv30_rank{L}"], lows=(0.1, 0.2), highs=(0.8, 0.9))
        thresh("O1", "IV30 percentile", f"IV30 pct{L}", F[f"iv30_pct{L}"])
    # O2 IV30 − HV_m
    for m in (10, 20):
        F[f"ivhv{m}"] = o["iv30"] - hv(close, m)
        for L in (60, 120, 250):
            F[f"ivhv{m}_pct{L}"] = roll_pct(F[f"ivhv{m}"], L)
            thresh("O2", f"IV30 − HV{m}", f"IV30 − HV{m} pct{L}", F[f"ivhv{m}_pct{L}"])
    # O3 term structure, skew
    for nm, lab in (("term", "IV term (near/next)"), ("skew30", "Skew (95P − 105C)")):
        for L in (60, 120, 250):
            F[f"{nm}_pct{L}"] = roll_pct(o[nm], L)
            thresh("O3", lab, f"{lab} pct{L}", F[f"{nm}_pct{L}"])
    # O4 PCR
    for nm, lab in (("pcr_oi", "PCR (OI)"), ("pcr_vol", "PCR (volume)")):
        for L in (20, 45, 60, 90, 120):
            F[f"{nm}_pct{L}"] = roll_pct(o[nm], L)
            thresh("O4", lab, f"{lab} pct{L}", F[f"{nm}_pct{L}"])
    # O5 OI change, build-up
    for key, lab in (("oi_opt", "Option OI"), ("oi_fut", "Futures OI")):
        for k in (5, 10):
            F[f"d{key}{k}"] = oi_change(dates, ch, key, k)
            for L in (120, 250):
                F[f"d{key}{k}_pct{L}"] = roll_pct(F[f"d{key}{k}"], L)
                thresh("O5", f"{lab} change", f"{lab} {k}d change pct{L}", F[f"d{key}{k}_pct{L}"], lows=(10,), highs=(90,))
    r5 = np.full(len(close), np.nan)
    r5[5:] = close[5:] / close[:-5] - 1
    doi = F["doi_fut5"]
    for lab, ps, os_ in (("long build-up", 1, 1), ("short build-up", -1, 1), ("short covering", 1, -1),
                         ("long unwinding", -1, -1)):
        arr = np.where(np.isnan(r5) | np.isnan(doi), np.nan, ((np.sign(r5) == ps) & (np.sign(doi) == os_)).astype(float))
        C.append(("O5", "Build-up (5d)", f"Futures {lab} (5d)", arr))
    # O6 contracts traded (lot-adjusted notional)
    r1 = np.full(len(close), np.nan)
    r1[1:] = close[1:] / close[:-1] - 1
    for nm, lab in (("vol_opt", "Option volume"), ("vol_fut", "Futures volume")):
        for L in (20, 60, 120, 250):
            F[f"{nm}_pct{L}"] = roll_pct(o[nm], L)
            thresh("O6", lab, f"{lab} pct{L}", F[f"{nm}_pct{L}"])
        hi = _cmp(F[f"{nm}_pct60"], "ge", 80)
        C.append(("O6", "Volume × direction", f"{lab} pct60 ≥ 80 on an up day", _and(hi, _cmp(r1, "gt", 0))))
        C.append(("O6", "Volume × direction", f"{lab} pct60 ≥ 80 on a down day", _and(hi, _cmp(r1, "lt", 0))))
    return F, C


def _cmp(a, op, v):
    with np.errstate(invalid="ignore"):
        r = {"le": a <= v, "ge": a >= v, "lt": a < v, "gt": a > v}[op].astype(float)
    r[np.isnan(a)] = np.nan
    return r


def _and(a, b):
    r = ((a == 1) & (b == 1)).astype(float)
    r[np.isnan(a) | np.isnan(b)] = np.nan
    return r


# ═════════════════════════════════════════════════════════════ ADR inputs (point in time)
def adr_on_axis(dates):
    """ADR10/ADR45 ratio and the live band state (ratio method) mapped to NSE days, as-of:
    the revenue row used for day t is the last one dated <= t (known 23:30 on that date)."""
    import adr_bands_followup as FU
    from lib import strategy_bands as sb
    rev_rows, price_rows = FU.load()
    rd = [d for d, _ in rev_rows]
    rv = [v for _, v in rev_rows]
    a10, a45 = sb.rolling_mean(rv, 10), sb.rolling_mean(rv, 45)
    band = {r["date"]: r["state"] for r in sb.compute(rev_rows, price_rows, method="ratio")}
    ratio = np.full(len(dates), np.nan)
    turn = np.full(len(dates), np.nan)
    used = [None] * len(dates)
    for i, d in enumerate(dates):
        j = bisect_right(rd, d) - 1
        if j < 0:
            continue
        used[i] = rd[j]
        if a45[j] is not None and a10[j] is not None:
            ratio[i] = a10[j] / a45[j]
        if rd[j] in band:
            turn[i] = 1.0 if band[rd[j]] == "TURNING UP" else 0.0
    return {"ratio": ratio, "turn": turn, "rev_date": used, "rev_first": rd[0], "rev_last": rd[-1],
            "n_rev": len(rd), "band_first": min(band) if band else None}


# ═════════════════════════════════════════════════════════════ episodes, permutations
def fwd_array(close, h):
    n = len(close)
    out = np.full(n, np.nan)
    for i in range(n - 1 - h):
        out[i] = close[i + 1 + h] / close[i + 1] - 1
    return out


def episodes_vec(vals, common, h, n_close):
    """Same rule as adr_bands_followup.episodes on the common rows: run starts, then a greedy
    non-overlapping subset (start >= h rows after the last counted, exit inside the data)."""
    v = vals.astype(bool)
    prev = np.r_[False, v[:-1]]
    starts = common[np.flatnonzero(v & ~prev)]
    counted, last = [], -10 ** 9
    for i in starts:
        if i - last >= h and i + 1 + h < n_close:
            counted.append(i); last = i
    return starts, np.array(counted, int)


def tstat(ex):
    n = len(ex)
    if n < 2:
        return None
    s = ex.std(ddof=1)
    return float(ex.mean() / (s / math.sqrt(n))) if s > 0 else None


def zigzag(close, thr):
    """Pivots of a thr zig-zag on close (NaN skipped): (troughs, peaks, last_conf). Each pivot is
    dated at the extreme; last_conf is the row on which the latest pivot was confirmed. A later
    pivot always lies at or after last_conf, so rows with i + REV_WIN < last_conf are settled."""
    idx = [i for i in range(len(close)) if close[i] == close[i]]
    troughs, peaks = [], []
    if not idx:
        return troughs, peaks, -1
    hi_i = lo_i = idx[0]
    trend, last_conf = 0, -1
    for i in idx[1:]:
        c = close[i]
        if trend == 0:
            if c > close[hi_i]:
                hi_i = i
            if c < close[lo_i]:
                lo_i = i
            if c >= close[lo_i] * (1 + thr):
                troughs.append(lo_i); trend, hi_i, last_conf = 1, i, i
            elif c <= close[hi_i] * (1 - thr):
                peaks.append(hi_i); trend, lo_i, last_conf = -1, i, i
        elif trend == 1:
            if c > close[hi_i]:
                hi_i = i
            elif c <= close[hi_i] * (1 - thr):
                peaks.append(hi_i); trend, lo_i, last_conf = -1, i, i
        else:
            if c < close[lo_i]:
                lo_i = i
            elif c >= close[lo_i] * (1 + thr):
                troughs.append(lo_i); trend, hi_i, last_conf = 1, i, i
    return troughs, peaks, last_conf


# ═════════════════════════════════════════════════════════════ stats helpers
def spearman(x, y):
    from scipy import stats
    m = ~np.isnan(x) & ~np.isnan(y)
    if m.sum() < 8:
        return None, int(m.sum())
    r = stats.spearmanr(x[m], y[m])[0]
    return (None if r != r else float(r)), int(m.sum())


def ic_nonoverlap(x, y, rows, h):
    """Mean Spearman IC over the h non-overlapping subsamples of `rows` (as adr_stress_test);
    t from the mean IC and mean subsample n."""
    vals, ns = [], []
    for off in range(h):
        sub = rows[off::h]
        r, n = spearman(x[sub], y[sub])
        if r is not None:
            vals.append(r); ns.append(n)
    if not vals:
        return None
    m, n = float(np.mean(vals)), int(np.mean(ns))
    return {"ic": m, "t": m * math.sqrt(max(n - 2, 1)) / math.sqrt(max(1e-9, 1 - m * m)), "n": n}


def partial_ic_nonoverlap(x, y, z, rows, h):
    """Partial Spearman of x and y controlling for z (ranks, linear residuals), per subsample."""
    from scipy import stats
    vals, ns = [], []
    for off in range(h):
        sub = rows[off::h]
        m = ~np.isnan(x[sub]) & ~np.isnan(y[sub]) & ~np.isnan(z[sub])
        if m.sum() < 8:
            continue
        rx, ry, rz = (stats.rankdata(a[sub][m]) for a in (x, y, z))
        A = np.c_[np.ones(len(rz)), rz]
        ex = rx - A @ np.linalg.lstsq(A, rx, rcond=None)[0]
        ey = ry - A @ np.linalg.lstsq(A, ry, rcond=None)[0]
        if ex.std() > 0 and ey.std() > 0:
            vals.append(float(np.corrcoef(ex, ey)[0, 1])); ns.append(int(m.sum()))
    if not vals:
        return None
    m, n = float(np.mean(vals)), int(np.mean(ns))
    return {"ic": m, "t": m * math.sqrt(max(n - 3, 1)) / math.sqrt(max(1e-9, 1 - m * m)), "n": n}


def hac_ols(y, X, lag):
    """OLS with Newey–West (Bartlett) standard errors."""
    n, k = X.shape
    XtX_inv = np.linalg.inv(X.T @ X)
    b = XtX_inv @ X.T @ y
    u = y - X @ b
    Xu = X * u[:, None]
    S = Xu.T @ Xu
    for L in range(1, lag + 1):
        w = 1 - L / (lag + 1)
        G = Xu[L:].T @ Xu[:-L]
        S += w * (G + G.T)
    V = XtX_inv @ S @ XtX_inv
    se = np.sqrt(np.diag(V))
    return b, se, b / se, n


def pct(v, d=1):
    return "–" if v is None or v != v else f"{v * 100:+.{d}f}%"


def fmt_t(t):
    return "–" if t is None else f"{t:.2f}"


def fmt_p(p):
    return "–" if p is None else f"{p:.3f}"


# ═════════════════════════════════════════════════════════════ inventory
def inventory():
    axis = build_axis()
    dates = axis["dates"]
    print("# VIX & options signals — data inventory\n")
    print(f"Generated {dt.datetime.now():%Y-%m-%d %H:%M} IST. Cache: `{CACHE}`.\n")
    print("## Sources\n\n| Source | Rows | First | Last | SHA-256 (16) |\n|---|---|---|---|---|")
    for name in ("vix", "nifty", "mcx_eq"):
        s = load_dhan(name)
        ks = sorted(s)
        print(f"| Dhan {name} | {len(s)} | {ks[0]} | {ks[-1]} | {sha(CACHE / 'dhan' / f'{name}.json')} |")
    for name in ("vix", "nifty", "mcx"):
        s = load_yf(name)
        ks = sorted(s)
        print(f"| yfinance {name} | {len(s)} | {ks[0]} | {ks[-1]} | {sha(CACHE / 'yf' / f'{name}.csv')} |")
    if BHAV_CSV.exists():
        done = json.loads(BHAV_DONE.read_text())
        print(f"| NSE F&O bhavcopy, MCX rows | {sum(v for v in done.values() if isinstance(v, int))} rows on "
              f"{sum(1 for v in done.values() if isinstance(v, int) and v > 0)} days | {min(done)} | {max(done)} | {sha(BHAV_CSV)} |")

    print("\n## India VIX: Dhan vs yfinance\n")
    vd, vy = load_dhan("vix"), load_yf("vix")
    for lab, frm in (("since 2007", "0000"), ("since 2015", "2015-01-01")):
        ov = sorted(d for d in set(vd) & set(vy) if d >= frm)
        rel = np.array([abs(vd[d] / vy[d] - 1) for d in ov])
        print(f"- {lab}: {len(ov)} common days; within 0.5%: {np.mean(rel <= 0.005):.2%}; largest gap {rel.max():.2%} "
              f"({ov[int(rel.argmax())]})")
    big = sorted(d for d in set(vd) & set(vy) if abs(vd[d] / vy[d] - 1) > 0.005)
    print(f"- Days off by more than 0.5%: {len(big)}, years {sorted(Counter(d[:4] for d in big).items())}")
    zero = sorted(d for d, v in vd.items() if v <= 0)
    print(f"- Dhan VIX bars ≤ 0 (before the Mar 2008 launch), treated as missing: {len(zero)}, {zero[0] if zero else '–'} → {zero[-1] if zero else '–'}")
    print(f"- Axis days with no Dhan VIX, filled from yfinance: {axis['vix_filled']}")
    print(f"- Axis days with no VIX at all: {[d for d, v in zip(dates, axis['vix']) if v != v]}")
    import random
    random.seed(7)
    ov = sorted(d for d in set(vd) & set(vy) if d >= "2015-01-01")
    print("- Ten sampled dates (Dhan / yfinance): " + "; ".join(f"{d} {vd[d]:.2f}/{vy[d]:.2f}"
                                                            for d in sorted(random.sample(ov, 10))))

    print("\n## MCX close: Dhan vs yfinance vs `mcx_share_price`\n")
    eq, ym = load_dhan("mcx_eq"), load_yf("mcx")
    ov = sorted(set(eq) & set(ym))
    off = [(d, eq[d], round(ym[d], 2)) for d in ov if abs(eq[d] / ym[d] - 1) > 0.002]
    print(f"- Dhan vs yfinance: {len(ov)} common days; off by > 0.2%: {off}")
    sp = _supabase_prices()
    ov2 = sorted(set(eq) & set(sp))
    off2 = [(d, eq[d], sp[d]) for d in ov2 if abs(eq[d] / sp[d] - 1) > 0.002]
    print(f"- Dhan vs mcx_share_price: {len(ov2)} common days; off by > 0.2%: {off2}")
    print(f"- mcx_share_price dates that are not NSE sessions (Dhan): {sorted(d for d in sp if d not in eq)}")
    print(f"- yfinance dates that are not NSE sessions: {sorted(d for d in ym if d not in eq and d >= '2015')}")
    print(f"- Split check (Dhan, split-adjusted): " + ", ".join(f"{d} {eq.get(d)}" for d in
                                                            ("2025-12-30", "2025-12-31", "2026-01-01", "2026-01-02", "2026-01-05")))
    print(f"- PRICE_OVERRIDES in force: {PRICE_OVERRIDES}")

    print("\n## NSE axis\n")
    nd = load_dhan("nifty")
    wk = [d for d in sorted(nd) if d >= "2015" and dt.date.fromisoformat(d).weekday() >= 5]
    print(f"- Axis: {len(dates)} NSE sessions {dates[0]} → {dates[-1]}; from {EVAL_START}: "
          f"{sum(d >= EVAL_START for d in dates)}")
    print(f"- Dropped (Muhurat + DR drills) present in the calendar: {sorted(d for d in DROP_SESSIONS if d in nd)}")
    print(f"- Weekend sessions since 2015: {wk}")
    print(f"- Axis days with no MCX close since listing: "
          f"{[d for d, c in zip(dates, axis['close']) if c != c and d >= '2012-03-09']}")

    if not BHAV_CSV.exists():
        return
    print("\n## NSE F&O bhavcopy (MCX rows)\n")
    done = json.loads(BHAV_DONE.read_text())
    miss = sorted(d for d, v in done.items() if v == "missing")
    print(f"- Days requested {len(done)}; file missing on NSE: {len(miss)} {miss[:20]}")
    by_date, lots = load_bhav()
    months = defaultdict(lambda: [0, 0, 0])   # NSE days, days with MCX F&O rows, days ATM traded
    chains = {}
    for d in dates:
        if d < "2015-01-01":
            continue
        m = d[:7]
        months[m][0] += 1
        rs = by_date.get(d)
        if rs:
            months[m][1] += 1
            c = chain_features(d, rs)
            chains[d] = c
            months[m][2] += c["atm_traded"]
    print("\nMonthly presence (NSE days / days with MCX F&O rows / days a near-month ATM option traded):\n")
    rows = sorted(months.items())
    line = []
    for m, (n, f, a) in rows:
        line.append(f"{m} {n}/{f}/{a}")
    for i in range(0, len(line), 6):
        print("    " + " · ".join(line[i:i + 6]))
    cov = [(m, a / n if n else 0) for m, (n, f, a) in rows]
    start = None
    for j in range(len(cov)):
        if all(c >= COVERAGE_BAR for _, c in cov[j:]):
            start = cov[j][0]; break
    print(f"\n- Coverage rule (≥ {COVERAGE_BAR:.0%} of days with a traded near-month ATM option, every month to the end): "
          f"options sample starts **{start}**")
    segs, cur = [], None
    for m, (n, f, a) in rows:
        on = f > 0
        if on and cur is None:
            cur = [m, m]
        elif on:
            cur[1] = m
        elif cur:
            segs.append(tuple(cur)); cur = None
    if cur:
        segs.append(tuple(cur))
    print(f"- Months with MCX F&O rows, as runs: {segs}")
    # units
    ud = [d for d in by_date if d >= UDIFF_START]
    old = [d for d in by_date if d < UDIFF_START]
    fu = [x for d in ud for x in by_date[d] if x["inst"] == "FUTSTK" and x["traded"] and x["value"] == x["value"] and x["close"] > 0]
    r_cnt = [x["value"] / (x["qty"] * x["close"]) for x in fu]
    r_sh = [x["value"] / (x["vol_sh"] * x["close"]) for x in fu]
    print(f"- UDiFF futures: TtlTrfVal ÷ (TtlTradgVol × close): median {np.median(r_cnt):.1f} (≈ the lot, so TtlTradgVol counts "
          f"contracts); TtlTrfVal ÷ (TtlTradgVol × lot × close): median {np.median(r_sh):.4f}, "
          f"5–95% {np.percentile(r_sh, 5):.3f}–{np.percentile(r_sh, 95):.3f}, n {len(r_sh)}")
    fo = [x for d in old for x in by_date[d] if x["inst"] == "FUTSTK" and x["traded"] and x["value"] == x["value"] and x["close"] > 0]
    r_old = [x["value"] * 1e5 / (x["vol_sh"] * x["close"]) for x in fo]
    if r_old:
        print(f"- Old format futures: VAL_INLAKH × 1e5 ÷ (CONTRACTS × lot × close): median {np.median(r_old):.4f}, "
              f"5–95% {np.percentile(r_old, 5):.3f}–{np.percentile(r_old, 95):.3f}, n {len(r_old)}")
    pairs = [(d, x["expiry"], x["lot_gcd"], x["lot_pub"]) for d in ud for x in by_date[d]
             if x["lot_pub"] == x["lot_pub"] and x["lot_gcd"]]
    bad = sorted({(p[1], p[0] >= SPLIT_DATE, p[2], p[3]) for p in pairs if p[2] != p[3]})
    print(f"- Life-gcd lot vs UDiFF NewBrdLotQty, per row: {sum(p[2] == p[3] for p in pairs)}/{len(pairs)} agree; "
          f"disagreeing (expiry, post-split, gcd, published): {bad[:10]}")
    lot_runs, prev = [], None
    for d in sorted(lots):
        cur = tuple(sorted({v for v in lots[d].values() if v}))
        if cur != prev:
            lot_runs.append((d, cur)); prev = cur
    print(f"- Lot sizes in use (all live expiries) when the set changes: {lot_runs}")
    for lab, frm, to in (("UDiFF switch", "2024-07-01", "2024-07-15"), ("split", "2025-12-24", "2026-01-09")):
        ds = [d for d in sorted(by_date) if frm <= d <= to]
        print(f"- Around the {lab}: " + "; ".join(
            f"{d} lots {sorted(set(lots[d].values()))} optOI {sum(x['oi'] for x in by_date[d] if x['inst'] == 'OPTSTK'):,.0f} "
            f"futOI {sum(x['oi'] for x in by_date[d] if x['inst'] == 'FUTSTK'):,.0f} "
            f"F {min(((x['expiry'], x['close']) for x in by_date[d] if x['inst'] == 'FUTSTK'), default=(0, None))[1]}"
            for d in ds))
    # UDiFF underlying vs Dhan close (third source for price disagreements)
    und = {}
    for d in ud:
        u = [x["undl"] for x in by_date[d] if x["inst"] == "FUTSTK" and x["undl"] == x["undl"]]
        if u:
            und[d] = u[0]
    ov = sorted(set(und) & set(eq))
    adj = lambda d: und[d] / (5 if d < SPLIT_DATE else 1)
    offu = [(d, eq[d], round(adj(d), 2)) for d in ov if abs(eq[d] / adj(d) - 1) > 0.002]
    print(f"- UDiFF UndrlygPric (÷ 5 before the split) vs Dhan close: {len(ov)} days; off by > 0.2%: {offu}")
    ex = sorted({x["expiry"] for rs in by_date.values() for x in rs if x["inst"] == "FUTSTK"})
    print(f"- Futures expiries seen: {len(ex)} ({ex[0]} → {ex[-1]})")
    # feature coverage (no returns)
    cov_iv = [d for d, c in chains.items() if c["iv30"] == c["iv30"]]
    print(f"- Days with IV30: {len(cov_iv)}; with skew30: {sum(c['skew30'] == c['skew30'] for c in chains.values())}; "
          f"with term: {sum(c['term'] == c['term'] for c in chains.values())}; with PCR(OI): "
          f"{sum(c['pcr_oi'] == c['pcr_oi'] for c in chains.values())}")


def _supabase_prices():
    from lib.mcx_config import SUPABASE_URL, SUPABASE_ANON_KEY
    H = {"apikey": SUPABASE_ANON_KEY, "Authorization": "Bearer " + SUPABASE_ANON_KEY}
    rows, off = [], 0
    while True:
        url = f"{SUPABASE_URL}/rest/v1/mcx_share_price?select=trading_date,close&order=trading_date.asc&offset={off}&limit=1000"
        b = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=H)).read())
        rows += b
        if len(b) < 1000:
            break
        off += 1000
    return {r["trading_date"]: float(r["close"]) for r in rows if r.get("close") not in (None, "")}


# ═════════════════════════════════════════════════════════════ run
def run(out_json: str | None):
    import adr_bands_followup as FU
    assert OPT_START, "OPT_START must be set from the inventory before running"
    axis = build_axis()
    dates, close = axis["dates"], axis["close"]
    N = len(dates)
    by_date, lots = load_bhav()
    opt = option_panel(axis, by_date)
    feats, conds = build_features(axis, opt)
    adr = adr_on_axis(dates)
    closel = [float(c) for c in close]
    fwd = {h: fwd_array(close, h) for h in HORIZONS}
    rng = np.random.default_rng(PERM_SEED)

    fam_start = {f: EVAL_START for f in ("V1", "V2", "V3")}
    fam_start.update({f: OPT_START for f in ("O1", "O2", "O3", "O4", "O5", "O6")})
    families = sorted({c[0] for c in conds})
    print(f"# VIX & options signals — tables\n\nAxis: {N} NSE sessions {dates[0]} → {dates[-1]} "
          f"(features may use history from {AXIS_START}). Options sample from {OPT_START}. "
          f"ADR revenue {adr['rev_first']} → {adr['rev_last']} ({adr['n_rev']} rows); band state from {adr['band_first']}.\n")

    # Scoring unit = indicator: its sample is every row from the family start where all of the
    # indicator's conditions are defined; its baseline is that sample's mean h-day return. The
    # permutation null is family-wise: one circular offset per draw, applied to every indicator's
    # sample in the family, and the family's largest |t| recorded.
    results, samples, fam_null, too_short = [], {}, {}, {}
    U = rng.random(N_PERM)          # one draw per shuffle, shared by every family (global null)
    for fam in families:
        fc = [c for c in conds if c[0] == fam]
        inds = list(dict.fromkeys(c[1] for c in fc))
        for ind in list(inds):
            ok = np.array([d >= fam_start[fam] for d in dates]) & ~np.isnan(close)
            for c in fc:
                if c[1] == ind:
                    ok &= ~np.isnan(c[3])
            common = np.flatnonzero(ok)
            common = common[common + 1 + min(HORIZONS) < N]
            if len(common) < MIN_SAMPLE:
                too_short[(fam, ind)] = int(len(common))
                inds.remove(ind)
                print(f"- {fam} {ind}: only {len(common)} rows with every condition defined (< {MIN_SAMPLE}); not scored")
                continue
            samples[(fam, ind)] = {"common": common, "mid": int(common[len(common) // 2]),
                                   "base": {h: float(np.nanmean(fwd[h][common])) for h in HORIZONS},
                                   "first": dates[common[0]], "last": dates[common[-1]], "n": int(len(common))}
        fc = [c for c in fc if c[1] in inds]
        if not fc:
            continue
        vals = {}
        for (_, ind, lab, arr) in fc:
            sm = samples[(fam, ind)]
            common, base, mid = sm["common"], sm["base"], sm["mid"]
            vals[lab] = (arr[common], ind)
            row = {"family": fam, "indicator": ind, "label": lab, "h": {}}
            for h in HORIZONS:
                starts, counted = FU.episodes(lambda i: arr[i] == 1, list(common), closel, h)
                s2, c2 = episodes_vec(arr[common], common, h, N)
                assert list(starts) == list(s2) and list(counted) == list(c2), f"episode mismatch {lab} {h}"
                st = FU.stats_of([FU.fwd(closel, i, h) for i in counted], base[h])
                ex = np.array([fwd[h][i] for i in counted]) - base[h]
                ca = np.array(counted, int)
                halves = {}
                for hn, sel in (("first", ex[ca < mid]), ("second", ex[ca >= mid])):
                    halves[hn] = {"n": int(len(sel)), "mean_ex": float(sel.mean()) if len(sel) else None}
                row["h"][h] = {**st, "starts": [dates[i] for i in starts], "counted": [dates[i] for i in counted],
                               "halves": halves}
            results.append(row)
        null = {h: np.zeros(N_PERM) for h in HORIZONS}
        shortest = min(samples[(fam, i)]["n"] for i in inds)
        offs = MIN_SHIFT + np.floor(U * (shortest - 2 * MIN_SHIFT)).astype(int)
        for s_, o in enumerate(offs):
            for lab, (v, ind) in vals.items():
                sm = samples[(fam, ind)]
                vr = np.roll(v, o)
                for h in HORIZONS:
                    _, cnt = episodes_vec(vr, sm["common"], h, N)
                    if len(cnt) >= MIN_N:
                        t = tstat(fwd[h][cnt] - sm["base"][h])
                        if t is not None and abs(t) > null[h][s_]:
                            null[h][s_] = abs(t)
        fam_null[fam] = {h: null[h].tolist() for h in HORIZONS}
        for row in results:
            if row["family"] != fam:
                continue
            for h in HORIZONS:
                st = row["h"][h]
                t = st.get("t")
                st["p_fw"] = float((1 + (null[h] >= abs(t)).sum()) / (1 + N_PERM)) if t is not None and st["n"] >= MIN_N else None
                hv_ = st["halves"]
                same = bool(st["n"] >= MIN_N and hv_["first"]["n"] >= 3 and hv_["second"]["n"] >= 3 and st.get("mean_ex") is not None
                            and np.sign(hv_["first"]["mean_ex"]) == np.sign(st["mean_ex"]) == np.sign(hv_["second"]["mean_ex"]))
                st["halves_ok"] = same
                st["pass_family"] = bool(st["n"] >= MIN_N and t is not None and abs(t) >= T_BAR and same
                                         and st["p_fw"] is not None and st["p_fw"] < P_BAR)
        for ind in inds:
            sm = samples[(fam, ind)]
            print(f"- {fam} {ind}: sample {sm['first']} → {sm['last']} ({sm['n']} rows); base h-day mean "
                  + ", ".join(f"{h}d {pct(sm['base'][h])}" for h in HORIZONS))
        print(f"  {fam} null, 95th percentile of the family's max |t|: "
              + ", ".join(f"{h}d {np.percentile(null[h], 95):.2f}" for h in HORIZONS), flush=True)

    glob = {h: np.max([np.array(fam_null[f][h]) for f in fam_null], axis=0) for h in HORIZONS}
    for row in results:
        for h in HORIZONS:
            st = row["h"][h]
            t = st.get("t")
            st["p_global"] = float((1 + (glob[h] >= abs(t)).sum()) / (1 + N_PERM)) if t is not None and st["n"] >= MIN_N else None
            st["pass"] = bool(st["pass_family"] and st["p_global"] is not None and st["p_global"] < P_BAR)
    print("  Global null (all families), 95th percentile of max |t|: "
          + ", ".join(f"{h}d {np.percentile(glob[h], 95):.2f}" for h in HORIZONS))

    # reversal events
    troughs, peaks, last_conf = zigzag(close, ZIGZAG)
    ahead = {}
    for nm, piv in (("trough", troughs), ("peak", peaks)):
        a = np.zeros(N, bool)
        ps = np.array(piv, int)
        for i in range(N):
            a[i] = bool(((ps >= i) & (ps <= i + REV_WIN)).any())
        ahead[nm] = a
    rrng = np.random.default_rng(PERM_SEED + 1)
    for row in results:
        common = samples[(row["family"], row["indicator"])]["common"]
        cr = common[common + REV_WIN < last_conf]
        arr = [c for c in conds if c[2] == row["label"]][0][3]
        v = arr[cr]
        prev = np.r_[False, v[:-1].astype(bool)]
        st_pos = np.flatnonzero(v.astype(bool) & ~prev)
        row["rev"] = {}
        offs = rrng.integers(MIN_SHIFT, max(MIN_SHIFT + 1, len(cr) - MIN_SHIFT), size=N_PERM)
        for nm in ("trough", "peak"):
            hit = ahead[nm][cr]
            base_r = hit.mean()
            if len(st_pos) == 0 or base_r == 0:
                row["rev"][nm] = {"n": int(len(st_pos)), "lift": None, "p": None}
                continue
            lift = hit[st_pos].mean() / base_r
            nl = []
            for o in offs:
                vr = np.roll(v.astype(bool), o)
                pr = np.r_[False, vr[:-1]]
                sp = np.flatnonzero(vr & ~pr)
                nl.append(hit[sp].mean() / base_r if len(sp) else 0.0)
            row["rev"][nm] = {"n": int(len(st_pos)), "lift": float(lift), "base": float(base_r),
                              "p": float((1 + (np.array(nl) >= lift).sum()) / (1 + N_PERM))}
    print(f"- Reversal events (10% zig-zag, confirmed to {dates[last_conf]}): {len(troughs)} troughs, {len(peaks)} peaks "
          f"from {dates[min(troughs + peaks)]}\n")

    # ── tables
    def cell(st):
        if not st["n"]:
            return "–"
        return f"{st['n']} · {pct(st['mean_ex'])} · {st['hit']:.0%} · {fmt_t(st.get('t'))}"

    print("## 1. Every condition\n\nCell: non-overlapping episodes n · mean excess over the indicator sample's h-day mean · "
          "hit rate (raw return > 0) · t. p_fw = family-wise permutation p of |t| at 5 / 10 / 20 days. "
          "Halves = mean excess at 20d in the first / second half of the indicator sample (n). ✓ = passes every rule at that horizon.\n")
    for fam in families:
        print(f"\n### {fam}\n")
        for ind in dict.fromkeys(r["indicator"] for r in results if r["family"] == fam):
            sm = samples[(fam, ind)]
            print(f"- {ind}: {sm['first']} → {sm['last']}, {sm['n']} rows")
        print("\n| Condition | Starts | 5d | 10d | 20d | p_fw 5/10/20 | Halves 20d | Trough lift (p) | Peak lift (p) |")
        print("|---|---|---|---|---|---|---|---|---|")
        for row in results:
            if row["family"] != fam:
                continue
            H_ = row["h"]
            pf = " / ".join("–" if H_[h]["p_fw"] is None else f"{H_[h]['p_fw']:.3f}" + ("✓" if H_[h]["pass"] else "")
                            for h in HORIZONS)
            hv_ = H_[20]["halves"]
            halves = f"{pct(hv_['first']['mean_ex'])} ({hv_['first']['n']}) / {pct(hv_['second']['mean_ex'])} ({hv_['second']['n']})"
            rv = lambda nm: "–" if row["rev"][nm]["lift"] is None else f"{row['rev'][nm]['lift']:.2f} ({row['rev'][nm]['p']:.3f})"
            print(f"| {row['label']} | {len(H_[20]['starts'])} | {cell(H_[5])} | {cell(H_[10])} | {cell(H_[20])} | {pf} | "
                  f"{halves} | {rv('trough')} | {rv('peak')} |")

    print("\n## 2. Best interval and band per indicator (highest |t| at 20 days with n ≥ 6; \"best of grid\" unless it passes)\n")
    print("| Family | Indicator | Best condition | 5d | 10d | 20d | p_fw 20d | Global p 20d | Halves 20d | Verdict |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    best = {}
    for fam in families:
        for ind in dict.fromkeys(r["indicator"] for r in results if r["family"] == fam):
            cands = [r for r in results if r["family"] == fam and r["indicator"] == ind
                     and r["h"][20]["n"] >= MIN_N and r["h"][20].get("t") is not None]
            if not cands:
                print(f"| {fam} | {ind} | no condition with n ≥ {MIN_N} | | | | | | | |"); continue
            b = max(cands, key=lambda r: abs(r["h"][20]["t"]))
            best[(fam, ind)] = b
            st = b["h"][20]
            passes = [h for h in HORIZONS if b["h"][h]["pass"]]
            verdict = ("passes at " + "/".join(f"{h}d" for h in passes)) if passes else \
                ("suggestive" if abs(st["t"]) >= 2 else "no edge")
            hv_ = st["halves"]
            print(f"| {fam} | {ind} | {b['label']} | {cell(b['h'][5])} | {cell(b['h'][10])} | {cell(st)} | "
                  f"{fmt_p(st['p_fw'])} | {fmt_p(st['p_global'])} | {pct(hv_['first']['mean_ex'])} / {pct(hv_['second']['mean_ex'])} | {verdict} |")

    passers = [(r, h) for r in results for h in HORIZONS if r["h"][h]["pass"]]
    print(f"\n## 3. Conditions that pass every rule: {len(passers)}\n")
    for r, h in passers:
        st = r["h"][h]
        print(f"- {r['family']} {r['label']} at {h}d: n {st['n']}, mean excess {pct(st['mean_ex'])} "
              f"(net of a {COST:.2%} round trip {pct(st['mean_ex'] - COST)}), hit {st['hit']:.0%}, t {st['t']:.2f}, "
              f"p_fw {st['p_fw']:.3f}, global p {st['p_global']:.3f}")
    if not passers:
        print("None.")

    # ── IC table
    print("\n## 4. Rank correlation (IC) of every continuous feature with the forward return\n")
    print("Mean Spearman IC over the h non-overlapping subsamples of the rows where the feature exists (from the family start); t from the mean IC. "
          "Partial IC = on the ADR overlap sample, controlling for ADR10/ADR45 (raw IC on the same rows alongside). "
          "Report only; bar |t| ≥ 2.5.\n")
    print("| Feature | Family | IC 5d (t) | IC 10d (t) | IC 20d (t) | Overlap IC 20d (t) | Partial IC 20d (t) |")
    print("|---|---|---|---|---|---|---|")
    feat_fam = _feature_families()
    ov_rows = np.flatnonzero(~np.isnan(adr["ratio"]) & ~np.isnan(close))
    ics = {}
    for fname, fam in feat_fam:
        if fname not in feats:
            continue
        x = feats[fname]
        com = np.flatnonzero(np.array([d >= fam_start[fam] for d in dates]) & ~np.isnan(x) & ~np.isnan(close))
        com = com[com + 1 + min(HORIZONS) < N]
        cells = []
        for h in HORIZONS:
            r = ic_nonoverlap(x, fwd[h], com, h)
            ics[(fname, h)] = r
            cells.append("–" if r is None else f"{r['ic']:+.3f} ({r['t']:.2f})" + (" ◆" if abs(r["t"]) >= T_BAR else ""))
        ovr = ov_rows[np.isin(ov_rows, com)]
        r0 = ic_nonoverlap(x, fwd[20], ovr, 20)
        rp = partial_ic_nonoverlap(x, fwd[20], adr["ratio"], ovr, 20)
        ics[(fname, "ov")], ics[(fname, "partial")] = r0, rp
        f2 = lambda r: "–" if r is None else f"{r['ic']:+.3f} ({r['t']:.2f}, n {r['n']})"
        print(f"| {fname} | {fam} | " + " | ".join(cells) + f" | {f2(r0)} | {f2(rp)} |")

    # ── ADR baselines and incremental tests
    print("\n## 5. ADR baselines and what VIX / options add on top (point-in-time revenue from 2024-09-01)\n")
    trend = np.where(np.isnan(adr["ratio"]), np.nan, (adr["ratio"] > 1).astype(float))
    ov = np.flatnonzero(~np.isnan(trend) & ~np.isnan(close))
    ov = ov[ov + 1 + min(HORIZONS) < N]
    print(f"ADR overlap sample: {dates[ov[0]]} → {dates[ov[-1]]} ({len(ov)} rows).\n")
    base_ov = {h: float(np.nanmean(fwd[h][ov])) for h in HORIZONS}
    print("| Baseline | 5d | 10d | 20d |\n|---|---|---|---|")
    print("| All days, mean h-day return | " + " | ".join(pct(base_ov[h]) for h in HORIZONS) + " |")
    tr_rows = [i for i in ov if trend[i] == 1]
    cells = []
    for h in HORIZONS:
        allr = [fwd[h][i] for i in tr_rows if fwd[h][i] == fwd[h][i]]
        no = FU.nonoverlap_rows(tr_rows, h, N)
        st = FU.stats_of([fwd[h][i] for i in no], base_ov[h])
        cells.append(f"all rows {len(allr)}, {pct(np.mean(allr) - base_ov[h])}; non-overlap {st['n']} · "
                     f"{pct(st.get('mean_ex'))} · t {fmt_t(st.get('t'))}")
    print("| ADR10 > ADR45, every row in the condition | " + " | ".join(cells) + " |")
    tu = adr["turn"]
    tu_rows = np.array([i for i in ov if tu[i] == tu[i]], int)
    cells = []
    for h in HORIZONS:
        s_, c_ = episodes_vec((tu[tu_rows] == 1).astype(float), tu_rows, h, N)
        st = FU.stats_of([fwd[h][i] for i in c_], base_ov[h])
        cells.append(cell(st) if st["n"] else "–")
    print(f"| Band \"turning up\" (ratio method, from {dates[tu_rows[0]] if len(tu_rows) else '–'}), episodes | "
          + " | ".join(cells) + " |")
    s_, c_ = episodes_vec(trend[ov], ov, 20, N)
    st_tr = FU.stats_of([fwd[20][i] for i in c_], base_ov[20])

    print("\nIncremental tests: OLS of the h-day return on 1 + trend_on + signal_on over every overlap row, "
          "Newey–West (lag h−1). \"Adds\" = signal HAC |t| ≥ 2.5 at 20d with the standalone sign and ≥ 6 "
          "non-overlapping signal episodes inside the overlap sample. "
          f"Episodes: trend ∧ signal vs trend alone (trend-alone run starts, 20d: {cell(st_tr)}).\n")
    print("| Condition | Standalone 20d | β signal 5d (t) | β signal 10d (t) | β signal 20d (t) | Signal episodes in overlap (20d) | Trend ∧ signal episodes 20d | Adds? |")
    print("|---|---|---|---|---|---|---|---|")
    tested = {r["label"]: r for r in list(best.values()) + [r for r, _ in passers]}
    incr = {}
    for lab, r in tested.items():
        arr = [c for c in conds if c[2] == lab][0][3]
        rows_ = np.array([i for i in ov if arr[i] == arr[i]], int)
        cells = []
        tt20 = None
        for h in HORIZONS:
            rr = rows_[~np.isnan(fwd[h][rows_])]
            if len(rr) < 30 or arr[rr].sum() < 3:
                cells.append("–"); continue
            X = np.c_[np.ones(len(rr)), trend[rr], arr[rr]]
            b, se, t, n = hac_ols(fwd[h][rr], X, h - 1)
            cells.append(f"{pct(b[2])} ({t[2]:.2f})")
            if h == 20:
                tt20 = float(t[2])
            incr[(lab, h)] = {"beta": float(b[2]), "t": float(t[2]), "n": int(n), "on": int(arr[rr].sum())}
        both = np.where(np.isnan(arr), np.nan, ((arr == 1) & (trend == 1)).astype(float))
        rb = np.array([i for i in ov if both[i] == both[i]], int)
        s_, c_ = episodes_vec(both[rb], rb, 20, N)
        st = FU.stats_of([fwd[20][i] for i in c_], base_ov[20])
        sa = r["h"][20]
        _, sig_eps = episodes_vec((arr[rows_] == 1).astype(float), rows_, 20, N) if len(rows_) else (None, [])
        adds = (tt20 is not None and abs(tt20) >= T_BAR and sa.get("mean_ex") is not None
                and np.sign(tt20) == np.sign(sa["mean_ex"]) and len(sig_eps) >= MIN_N)
        if (lab, 20) in incr:
            incr[(lab, 20)]["signal_episodes"] = int(len(sig_eps))
        print(f"| {r['family']} {lab} | {cell(sa)} | " + " | ".join(cells) + f" | {len(sig_eps)} | {cell(st) if st['n'] else '–'} | "
              f"{'yes' if adds else 'no'} |")

    # ── latest reading
    i = N - 1
    print(f"\n## 6. Latest reading ({dates[i]}, MCX ₹{close[i]:,.1f}, India VIX {axis['vix'][i]:.2f})\n")
    on = [c for c in conds if c[3][i] == 1]
    keyf = ["vix_pct250", "vix_z20", "vix_z60", "vrp_pct250", "iv30_rank250", "iv30_pct250", "ivhv20_pct250",
            "term_pct250", "skew30_pct250", "pcr_oi_pct60", "pcr_vol_pct60", "doi_fut5_pct250", "vol_opt_pct60", "vol_fut_pct60"]
    print("Features: " + "; ".join(f"{k} {feats[k][i]:.2f}" for k in keyf if k in feats and feats[k][i] == feats[k][i]))
    print(f"IV30 {opt['feats']['iv30'][i]:.1%}, PCR(OI) {opt['feats']['pcr_oi'][i]:.2f}, PCR(vol) {opt['feats']['pcr_vol'][i]:.2f}.")
    print("Conditions on today: " + ("; ".join(f"{c[0]} {c[2]}" for c in on) if on else "none"))

    if out_json:
        Path(out_json).write_text(json.dumps({
            "dates": dates, "close": closel, "vix": axis["vix"].tolist(), "vix_filled": axis["vix_filled"],
            "opt_start": OPT_START, "eval_start": EVAL_START,
            "features": {k: v.tolist() for k, v in feats.items()},
            "option_raw": {k: v.tolist() for k, v in opt["feats"].items()},
            "iv30_expiries": [None if c is None else c["iv30_expiries"] for c in opt["chains"]],
            "lots": lots, "conditions": {c[2]: {"family": c[0], "indicator": c[1], "v": c[3].tolist()} for c in conds},
            "adr": {"ratio": adr["ratio"].tolist(), "turn": adr["turn"].tolist(), "rev_date": adr["rev_date"]},
            "samples": {f"{k[0]}|{k[1]}": {kk: (vv.tolist() if isinstance(vv, np.ndarray) else vv) for kk, vv in sm.items()}
                        for k, sm in samples.items()},
            "family_null": fam_null, "too_short": {f"{k[0]}|{k[1]}": v for k, v in too_short.items()},
            "results": results, "troughs": troughs, "peaks": peaks, "last_conf": last_conf,
            "ic": {f"{k[0]}|{k[1]}": v for k, v in ics.items()},
            "incremental": {f"{k[0]}|{k[1]}": v for k, v in incr.items()},
        }, default=float, sort_keys=True))


def size_check(runs: int):
    """Prereg G: how often the rules pass on prices with no signal in them. Each run swaps the MCX
    close for a random walk (daily drift 0.05%, vol 2.2%, seed 1000 + run) and keeps every real feature."""
    import contextlib, tempfile
    global build_axis
    real = build_axis
    rows = []
    print("| Run | Cells with n ≥ 6 and abs(t) ≥ 2.5 | Pass, rules 1–4 | Pass, all rules (incl. global p) |")
    print("|---|---|---|---|", flush=True)
    try:
        for k in range(runs):
            def fake(k=k):
                a = real()
                g = np.random.default_rng(1000 + k)
                a["close"] = np.where(np.isnan(a["close"]), np.nan,
                                      100 * np.exp(np.cumsum(g.normal(0.0005, 0.022, len(a["dates"])))))
                return a
            build_axis = fake
            with tempfile.NamedTemporaryFile(suffix=".json") as tf:
                with contextlib.redirect_stdout(io.StringIO()):
                    run(tf.name)
                J = json.loads(Path(tf.name).read_text())
            cells = [st for r in J["results"] for st in r["h"].values()]
            t25 = sum(1 for st in cells if st["n"] >= MIN_N and st.get("t") is not None and abs(st["t"]) >= T_BAR)
            fam = sum(1 for st in cells if st["pass_family"])
            full = sum(1 for st in cells if st["pass"])
            rows.append((k, t25, fam, full))
            print(f"| {k} | {t25} | {fam} | {full} |", flush=True)
    finally:
        build_axis = real
    print(f"\nRuns with any false pass: family rule {sum(r[2] > 0 for r in rows)}/{runs}; "
          f"all rules {sum(r[3] > 0 for r in rows)}/{runs}.")


def explore(run_json: str):
    """POST-HOC (added after the pre-registered run; not part of any decision rule).

    Reversal lifts can be high simply because a condition encodes recent price moves: a zig-zag
    trough sits right after a decline. Two controls:
      A. the same lift for price-only conditions (k-day return in its expanding 10th / 90th pct);
      B. for every VIX / option condition with reversal p < 0.05, the lift against a price-matched
         base: the expected hit rate of its episode starts given each start's quintile of the
         10-day return (expanding percentile, prior rows), with a circular-shift p."""
    J = json.loads(Path(run_json).read_text())
    axis = build_axis()
    dates, close = axis["dates"], axis["close"]
    N = len(dates)
    troughs, peaks, last_conf = zigzag(close, ZIGZAG)
    ahead = {}
    for nm, piv in (("trough", troughs), ("peak", peaks)):
        ps = np.array(piv, int)
        ahead[nm] = np.array([bool(((ps >= i) & (ps <= i + REV_WIN)).any()) for i in range(N)])
    rk = {}
    for k in (5, 10, 20):
        r = np.full(N, np.nan)
        r[k:] = close[k:] / close[:-k] - 1
        rk[k] = exp_pct(r)
    quint = np.where(np.isnan(rk[10]), np.nan, np.minimum(4, np.floor(rk[10] / 20)))
    hvp = exp_pct(hv(close, 20))
    terc = np.where(np.isnan(hvp), np.nan, np.minimum(2, np.floor(hvp / (100 / 3))))
    strata = {"price": quint, "price+vol": np.where(np.isnan(quint) | np.isnan(terc), np.nan, quint * 3 + terc)}
    rng = np.random.default_rng(PERM_SEED + 2)

    def starts_of(v):
        v = v.astype(bool)
        return np.flatnonzero(v & ~np.r_[False, v[:-1]])

    def lifts(cond, rows, nm, adj, by="price"):
        st_ = strata[by]
        rows = rows[(rows + REV_WIN < last_conf) & ~np.isnan(cond[rows]) & ~np.isnan(st_[rows])]
        hit = ahead[nm][rows]
        q = st_[rows].astype(int)
        qb = np.array([hit[q == j].mean() if (q == j).any() else np.nan for j in range(15)])
        v = cond[rows] == 1
        def stat(vv):
            s = starts_of(vv)
            if not len(s):
                return np.nan
            exp_ = np.nanmean(qb[q[s]]) if adj else hit.mean()
            return hit[s].mean() / exp_ if exp_ > 0 else np.nan
        obs = stat(v)
        null = np.array([stat(np.roll(v, o)) for o in rng.integers(MIN_SHIFT, len(rows) - MIN_SHIFT, size=N_PERM)])
        return obs, float((1 + np.nansum(null >= obs)) / (1 + N_PERM)), len(starts_of(v))

    print("# Post-hoc: are the reversal lifts more than recent price action? (not pre-registered)\n")
    print(f"Zig-zag 10%: {len(troughs)} troughs, {len(peaks)} peaks, confirmed to {dates[last_conf]}.\n")
    print("## A. Price-only conditions (k-day return, expanding percentile)\n")
    print("| Condition | Sample | Starts | Trough lift (p) | Peak lift (p) |\n|---|---|---|---|---|")
    for lab0, start in (("V sample", EVAL_START), ("O sample", OPT_START)):
        rows = np.flatnonzero(np.array([d >= start for d in dates]) & ~np.isnan(close))
        for k in (5, 10, 20):
            for side, op, q in (("≤ 10th", "le", 10), ("≥ 90th", "ge", 90)):
                c = _cmp(rk[k], op, q)
                tl, tp, n = lifts(c, rows, "trough", False)
                pl, pp, _ = lifts(c, rows, "peak", False)
                print(f"| {k}d return {side} | {lab0} | {n} | {tl:.2f} ({tp:.3f}) | {pl:.2f} ({pp:.3f}) |")
    print("\n## B. VIX / option conditions with reversal p < 0.05: lift against a price-matched base\n")
    print("Price-matched base = mean hit rate of the 10-day-return quintile each episode start falls in. "
          "Price + vol = the same over 10-day-return quintile × HV20 tercile (expanding percentiles): pivots of a "
          "fixed-% zig-zag are denser when volatility is high.\n")
    print("| Family | Condition | Event | Starts | Lift (p) | Price-matched lift (p) | Price + vol matched lift (p) |\n|---|---|---|---|---|---|---|")
    by_date, _ = load_bhav()
    F_, C_ = build_features(axis, option_panel(axis, by_date))
    cmap = {c[2]: c[3] for c in C_}
    kept, kept2, tested = 0, 0, 0
    for r in J["results"]:
        for nm in ("trough", "peak"):
            rv = r["rev"][nm]
            if rv["lift"] is None or rv["p"] >= 0.05:
                continue
            sm = J["samples"][f"{r['family']}|{r['indicator']}"]
            rows = np.array(sm["common"], int)
            la, pa, n = lifts(cmap[r["label"]], rows, nm, True)
            lv, pv, _ = lifts(cmap[r["label"]], rows, nm, True, "price+vol")
            tested += 1
            kept += pa < 0.05
            kept2 += pv < 0.05
            print(f"| {r['family']} | {r['label']} | {nm} | {rv['n']} | {rv['lift']:.2f} ({rv['p']:.3f}) | {la:.2f} ({pa:.3f}) | "
                  f"{lv:.2f} ({pv:.3f}) |")
    tot = sum(1 for r in J["results"] for nm in ("trough", "peak") if r["rev"][nm]["lift"] is not None)
    print(f"\n{tested} of {tot} condition-event lifts had p < 0.05 (about {0.05 * tot:.0f} expected by chance if independent); "
          f"{kept} keep p < 0.05 against the price-matched base, {kept2} against the price + volatility base.")


def _feature_families():
    out = [(f"vix_pct{L}", "V1") for L in (60, 120, 250)] + [("vix_pctexp", "V1")]
    out += [(f"vix_z{L}", "V2") for L in (10, 20, 45, 60, 90, 120)]
    out += [(f"vix_chg{k}_pctexp", "V3") for k in (5, 10, 20)] + [(f"vrp_pct{L}", "V3") for L in (120, 250)]
    out += [(f"iv30_{m}{L}", "O1") for L in (45, 60, 90, 120, 250) for m in ("rank", "pct")]
    out += [(f"ivhv{m}_pct{L}", "O2") for m in (10, 20) for L in (60, 120, 250)]
    out += [(f"{n}_pct{L}", "O3") for n in ("term", "skew30") for L in (60, 120, 250)]
    out += [(f"{n}_pct{L}", "O4") for n in ("pcr_oi", "pcr_vol") for L in (20, 45, 60, 90, 120)]
    out += [(f"d{k}{j}_pct{L}", "O5") for k in ("oi_opt", "oi_fut") for j in (5, 10) for L in (120, 250)]
    out += [(f"{n}_pct{L}", "O6") for n in ("vol_opt", "vol_fut") for L in (20, 60, 120, 250)]
    return out


# ═════════════════════════════════════════════════════════════ main
def main():
    args = sys.argv[1:]
    if not args:
        print(__doc__); return 2
    if args[0] == "fetch":
        for what in args[1:] or ["dhan", "yf", "bhav"]:
            {"dhan": fetch_dhan, "yf": fetch_yf, "bhav": fetch_bhav}[what]()
        return 0
    if args[0] == "inventory":
        inventory(); return 0
    if args[0] == "run":
        global TRADED_LEGS_ONLY
        TRADED_LEGS_ONLY = "--traded-legs-only" in args
        run(next((a for a in args[1:] if not a.startswith("--")), None)); return 0
    if args[0] == "size":
        size_check(int(args[1]) if len(args) > 1 else 10); return 0
    if args[0] == "explore":
        explore(args[1]); return 0
    print(f"unknown mode {args[0]}"); return 2


if __name__ == "__main__":
    sys.exit(main())
