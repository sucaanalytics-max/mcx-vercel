"""Commodity VIX: CBOE's crude oil (OVX) and gold (GVZ) volatility indices, and MCX revenue's
sensitivity to them. The Drivers page's volatility section (/api/commodities?view=vix).

A port of ExchangesDash: scripts/commodity_vix.py (FRED read, 10-year window, mean / sample
sigma / z) and dashboard/js/21-vix.js + 25-vix-history.js (the fit and the low-VIX test).
MCX's revenue is mostly crude and bullion options, so these are its VIX; MCX trades to 23:30
IST, into the US session, so each MCX session is paired with the previous US close.

- Sensitivity: ln(revenue / its 45-session mean before the session) on ln(VIX / its mean over
  those 45 sessions) with weekday dummies, MCX sessions from FIT_FROM (ExchangesDash's
  vixFit; MCX has no expiry dummies there either). beta is the elasticity, r2_vix the R^2 the
  VIX term adds over the weekday dummies. The projection ADR(V) = ADR45 x (V / V45)^beta.
- Low VIX and rising ADR: the VIX's z < 0 that day and the 20-session ADR at least 5 % above
  the 45-session ADR (the Logic Tree's Check 1 Strong or Moderate); then the next 45
  sessions' mean revenue against the 45 to that session. Descriptive, not a backtest: z uses
  today's 10-year mean and sigma, and the 45-session windows overlap.

Source: CBOE's own no-key CSV (cdn.cboe.com .../OVX_History.csv, GVZ_History.csv), with FRED's
(fredgraph.csv?id=OVXCLS / GVZCLS) as the fallback: the same closes (checked on 593 days of
ExchangesDash's fixture), but FRED often takes 20-30 s or drops the connection, longer than a
Vercel function may wait; CBOE answers in well under a second and can be a US session ahead
of FRED. "." / blank / non-positive values are dropped.
"""
import csv
import io
import math
from datetime import date, timedelta

FRED_CSV = "https://fred.stlouisfed.org/graph/fredgraph.csv"
CBOE_CSV = "https://cdn.cboe.com/api/global/us_indices/daily_prices/{}_History.csv"
CBOE_TIMEOUT = 8           # seconds; then FRED, both series in parallel, inside the
FRED_TIMEOUT = 15          # function's 30 s maxDuration
# key -> (FRED series id, name, short label = CBOE's symbol)
SERIES = {
    "ovx": ("OVXCLS", "CBOE Crude Oil Volatility Index", "OVX"),
    "gvz": ("GVZCLS", "CBOE Gold ETF Volatility Index", "GVZ"),
}
WINDOW_YEARS = 10
MIN_ROWS = 2000            # a 10-year window is ~2,500 US sessions; fewer = a partial read
FIT_FROM = "2025-02-01"    # ExchangesDash's VIX_FIT_FROM
VIX_MA = 45
MIN_FIT_POINTS = 60
# The Logic Tree's momentum check (ExchangesDash LT_DEFAULTS): windows and % gap bands
LT_WINDOWS = {"short": 10, "mid": 20, "long": 45}
LT_MOMENTUM = {"strong": 30, "moderate": 5, "flat": -5}
# The projection's VIX levels
LEVELS = {"ovx": (25, 30, 35, 40, 45, 50, 60, 70), "gvz": (12, 15, 18, 20, 22, 25, 30, 35)}


# ─── CBOE / FRED ───────────────────────────────────────────────────────────

def clean_closes(pairs):
    """{date: close}: closes that are finite and > 0, rounded to 4 places."""
    out = {}
    for d, v in pairs:
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        if math.isfinite(v) and v > 0:
            out[str(d)[:10]] = round(v, 4)
    return out


def parse_fred_csv(text, series_id):
    """{date: close} from FRED's CSV (header `observation_date` or `DATE`, then the id)."""
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header or series_id not in header:
        raise ValueError(f"FRED CSV for {series_id} has no {series_id} column")
    col = header.index(series_id)
    return clean_closes((row[0], row[col]) for row in reader if len(row) > col and row[0])


def parse_cboe_csv(text, symbol):
    """{date: close} from CBOE's history CSV (header `DATE,<symbol>`, dates MM/DD/YYYY)."""
    reader = csv.reader(io.StringIO(text))
    header = [h.strip().upper() for h in (next(reader, None) or [])]
    if symbol not in header or "DATE" not in header:
        raise ValueError(f"CBOE CSV for {symbol} has no DATE / {symbol} column")
    dc, col = header.index("DATE"), header.index(symbol)

    def iso(s):
        m, d, y = s.strip().split("/")
        return f"{int(y):04d}-{int(m):02d}-{int(d):02d}"
    pairs = []
    for row in reader:
        if len(row) > max(dc, col) and row[dc].count("/") == 2:
            pairs.append((iso(row[dc]), row[col]))
    return clean_closes(pairs)


def years_before(d, years):
    """The same calendar day `years` earlier (29 Feb -> 28 Feb)."""
    try:
        return d.replace(year=d.year - years)
    except ValueError:
        return d.replace(year=d.year - years, day=28)


def trim_window(closes, years=WINDOW_YEARS):
    """Sorted [(date, close)] dated after the same day `years` before the latest."""
    if not closes:
        return []
    start = years_before(date.fromisoformat(max(closes)), years).isoformat()
    return sorted((d, v) for d, v in closes.items() if d > start)


def vix_stats(rows):
    """{n, mean, sd (sample), latest: {date, vix, z, pct_below}} over sorted [(date, close)]."""
    vals = [v for _, v in rows]
    n = len(vals)
    if not n:
        return {"n": 0, "mean": None, "sd": None, "latest": None}
    mean = sum(vals) / n
    sd = math.sqrt(sum((v - mean) ** 2 for v in vals) / (n - 1)) if n > 1 else None
    d, last = rows[-1]
    z = (last - mean) / sd if sd else None
    return {"n": n, "mean": round(mean, 4), "sd": None if sd is None else round(sd, 4),
            "latest": {"date": d, "vix": last, "z": None if z is None else round(z, 4),
                       "pct_below": round(sum(1 for v in vals if v < last) / n, 4)}}


def _get(url, timeout):
    import urllib.request
    req = urllib.request.Request(url, headers={"User-Agent": "mcx-revenue-monitor"})
    with urllib.request.urlopen(req, timeout=timeout) as r:     # follows CBOE's 307
        return r.read().decode("utf-8", "replace")


def fetch_series(series_id, today=None, timeout=FRED_TIMEOUT):
    """{date: close} for one FRED series from a little over WINDOW_YEARS ago."""
    from urllib.parse import urlencode
    today = today or date.today()
    start = years_before(today, WINDOW_YEARS) - timedelta(days=10)
    return parse_fred_csv(_get(f"{FRED_CSV}?{urlencode({'id': series_id, 'cosd': start.isoformat()})}", timeout), series_id)


def fetch_cboe(symbol, timeout=CBOE_TIMEOUT):
    """{date: close} for one CBOE index, its whole history (since 2009)."""
    return parse_cboe_csv(_get(CBOE_CSV.format(symbol), timeout), symbol)


def fetch_one(key, today, cboe=fetch_cboe, fred=fetch_series):
    """(sorted [(date, close)] over the 10-year window, source): CBOE, else FRED; raises when
    neither gives a full window."""
    sid, _, short = SERIES[key]
    errors = []
    for source, get in (("CBOE", lambda: cboe(short)), ("FRED", lambda: fred(sid, today))):
        try:
            rows = trim_window(get())
        except Exception as e:  # a timeout, a dropped connection, a changed file
            errors.append(f"{source}: {e}")
            continue
        if len(rows) >= MIN_ROWS:
            return rows, source
        errors.append(f"{source}: only {len(rows)} closes (need {MIN_ROWS})")
    raise ValueError(f"no full {short} history: " + "; ".join(errors))


def fetch_windows(today=None, cboe=fetch_cboe, fred=fetch_series):
    """({key: sorted [(date, close)]} over the 10-year window, {key: source}); both series at
    once, so a slow source costs its timeout once, not twice."""
    from concurrent.futures import ThreadPoolExecutor
    today = today or date.today()
    with ThreadPoolExecutor(max_workers=len(SERIES)) as pool:
        futs = {k: pool.submit(fetch_one, k, today, cboe, fred) for k in SERIES}
        got = {k: f.result() for k, f in futs.items()}
    return {k: v[0] for k, v in got.items()}, {k: v[1] for k, v in got.items()}


# ─── Pairing and the fit ───────────────────────────────────────────────────

def lag_map(dates, closes):
    """{session date: the latest close dated before it} (closes: sorted [(date, close)]):
    an MCX session on Tuesday takes Monday's US close, Monday Friday's."""
    out, j = {}, -1
    for d in sorted(dates):
        while j + 1 < len(closes) and closes[j + 1][0] < d:
            j += 1
        if j >= 0:
            out[d] = closes[j][1]
    return out


def fit_sample(revenue, vix, start=FIT_FROM, ma=VIX_MA):
    """Fit points [{date, y, x, dow}] (ExchangesDash vixFitSample): revenue [(date, rev)] in date
    order. A point needs date >= start, a full `ma`-row window before it, a VIX on its date
    and revenue > 0; y = ln(rev / window mean), x = ln(VIX / mean VIX of the window rows that
    have one). dow 0-4 for Mon-Fri, a weekend session takes Friday's."""
    out = []
    for i, (d, rev) in enumerate(revenue):
        v = vix.get(d)
        if i < ma or d < start or not (v and v > 0) or not rev > 0:
            continue
        window = revenue[i - ma:i]
        rev_ma = sum(r for _, r in window) / ma
        vs = [vix[w] for w, _ in window if vix.get(w, 0) > 0]
        vix_ma = sum(vs) / len(vs) if vs else 0
        if not (rev_ma > 0 and vix_ma > 0):
            continue
        wd = date.fromisoformat(d).weekday()
        out.append({"date": d, "y": math.log(rev / rev_ma), "x": math.log(v / vix_ma), "dow": wd if wd <= 4 else 4})
    return out


def ols(X, y):
    """OLS coefficients by the normal equations, Gaussian elimination with partial pivoting
    (ExchangesDash vixOLS); None when X'X is singular against its scale."""
    k = len(X[0]) if X and X[0] else 0
    if not k or len(X) < k or len(y) != len(X):
        return None
    A = [[0.0] * (k + 1) for _ in range(k)]
    for row, yi in zip(X, y):
        for a in range(k):
            for b in range(k):
                A[a][b] += row[a] * row[b]
            A[a][k] += row[a] * yi
    scale = max(1e-300, max(abs(A[i][i]) for i in range(k)))
    for c in range(k):
        p = max(range(c, k), key=lambda r: abs(A[r][c]))
        if not abs(A[p][c]) > 1e-12 * scale:
            return None
        A[c], A[p] = A[p], A[c]
        for r in range(c + 1, k):
            f = A[r][c] / A[c][c]
            for j in range(c, k + 1):
                A[r][j] -= f * A[c][j]
    b = [0.0] * k
    for c in range(k - 1, -1, -1):
        s = A[c][k] - sum(A[c][j] * b[j] for j in range(c + 1, k))
        b[c] = s / A[c][c]
    return b


def vix_fit(sample):
    """{beta, r2, r2_dow, r2_vix, n, x_min, x_max} of y ~ 1 + weekday dummies (Tue-Fri) + x
    (ExchangesDash vixFit); a dummy that is all zero or collinear is left out. None below 60
    points or if singular."""
    n = len(sample or [])
    if n < MIN_FIT_POINTS:
        return None
    y = [p["y"] for p in sample]
    Xd = [[1.0] for _ in sample]
    for d in (1, 2, 3, 4):
        col = [1.0 if p["dow"] == d else 0.0 for p in sample]
        if not any(col):
            continue
        X = [row + [c] for row, c in zip(Xd, col)]
        if ols(X, y) is None:
            continue
        Xd = X
    Xf = [row + [p["x"]] for row, p in zip(Xd, sample)]
    bf, bd = ols(Xf, y), ols(Xd, y)
    if bf is None or bd is None:
        return None
    ym = sum(y) / n
    sst = sum((v - ym) ** 2 for v in y)

    def r2(X, b):
        if not sst > 0:
            return 0.0
        ssr = sum((yi - sum(v * bj for v, bj in zip(row, b))) ** 2 for row, yi in zip(X, y))
        return 1 - ssr / sst
    r2f, r2d = r2(Xf, bf), r2(Xd, bd)
    xs = [p["x"] for p in sample]
    return {"beta": bf[-1], "r2": r2f, "r2_dow": r2d, "r2_vix": r2f - r2d, "n": n,
            "from": sample[0]["date"], "to": sample[-1]["date"], "x_min": min(xs), "x_max": max(xs)}


# ─── Low VIX and rising ADR ────────────────────────────────────────────────

def momentum(revs):
    """The Logic Tree's Check 1 on revenue values in date order: {a20, a45, gap, band}, or
    None with fewer than 45 values."""
    L, M = LT_WINDOWS["long"], LT_WINDOWS["mid"]
    if len(revs) < L:
        return None
    a20 = sum(revs[-M:]) / M
    a45 = sum(revs[-L:]) / L
    if not (a45 > 0 and a20 > 0):
        return None
    gap = a20 / a45 - 1
    g, t = round(gap * 1e11) / 1e9, LT_MOMENTUM
    band = "strong" if g >= t["strong"] else "moderate" if g >= t["moderate"] else "flat" if g >= t["flat"] else "negative"
    return {"a20": a20, "a45": a45, "gap": gap, "band": band}


def low_rising(revenue, vix, mean, sd):
    """ExchangesDash vixLowRising: {n, flagged, now, fwd_flag, fwd_other, n_fwd_flag,
    n_fwd_other, up_flag, up_other}; None without a sigma."""
    if not (sd and sd > 0):
        return None
    L = LT_WINDOWS["long"]
    revs = [r for _, r in revenue]
    days = []
    for i, (d, _) in enumerate(revenue):
        v = vix.get(d)
        if not (v and v > 0) or i < L - 1:
            continue
        mom = momentum(revs[:i + 1])
        if not mom:
            continue
        z = (v - mean) / sd
        nxt = sum(revs[i + 1:i + 1 + L]) / L if i + L < len(revs) else None
        days.append({"date": d, "z": z, "gap": mom["gap"],
                     "flag": z < 0 and mom["band"] in ("strong", "moderate"),
                     "fwd": None if nxt is None else nxt / mom["a45"] - 1})
    fl = [x["fwd"] for x in days if x["flag"] and x["fwd"] is not None]
    ot = [x["fwd"] for x in days if not x["flag"] and x["fwd"] is not None]
    avg = lambda xs: sum(xs) / len(xs) if xs else None  # noqa: E731
    return {"n": len(days), "flagged": sum(1 for x in days if x["flag"]),
            "now": days[-1] if days else None,
            "fwd_flag": avg(fl), "fwd_other": avg(ot), "n_fwd_flag": len(fl), "n_fwd_other": len(ot),
            "up_flag": sum(1 for v in fl if v > 0) / len(fl) if fl else None,
            "up_other": sum(1 for v in ot if v > 0) / len(ot) if ot else None}


# ─── The view ──────────────────────────────────────────────────────────────

def projection(key, fit, adr45, v45, latest):
    """ADR at each VIX level (and the latest close): ADR45 x (V / V45)^beta; `outside` when
    ln(V / V45) is outside the fit's range of x."""
    if not fit or not (adr45 and v45):
        return []
    levels = sorted(set(LEVELS[key]) | ({round(latest, 2)} if latest else set()))
    out = []
    for v in levels:
        x = math.log(v / v45)
        out.append({"vix": v, "latest": bool(latest) and abs(v - latest) < 0.005,
                    "vs_v45_pct": (v / v45 - 1) * 100, "adr": adr45 * (v / v45) ** fit["beta"],
                    "adr_pct": ((v / v45) ** fit["beta"] - 1) * 100,
                    "outside": not (fit["x_min"] <= x <= fit["x_max"])})
    return out


def weekly(rows):
    """The last close of each Mon-Sun week, [(date, close)], for the 10-year chart."""
    by = {}
    for d, v in rows:
        dd = date.fromisoformat(d)
        by[(dd - timedelta(days=dd.weekday())).isoformat()] = (d, v)
    return [by[k] for k in sorted(by)]


def _r(o, dp=4):
    if isinstance(o, dict):
        return {k: _r(v, dp) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_r(v, dp) for v in o]
    return round(o, dp) if isinstance(o, float) else o


SOURCE_LABELS = {"CBOE": "CBOE (cdn.cboe.com): {}, daily close",
                 "FRED": "FRED (St. Louis Fed): CBOE {}, daily close"}


def source_label(sources):
    """One line naming where the closes came from ({key: "CBOE" | "FRED"})."""
    by = {}
    for key, src in sources.items():
        by.setdefault(src, []).append(SERIES[key][2] if src == "CBOE" else SERIES[key][0])
    return "; ".join(SOURCE_LABELS[src].format(", ".join(names)) for src, names in sorted(by.items()))


def view(revenue, windows, recent_from="2024-09-01", sources=None):
    """The payload: revenue [(date, rev)] MCX sessions in date order (special sessions out);
    windows {key: sorted [(date, close)]} (fetch_windows). Per series: name, stats, weekly
    closes, the fit, the low-VIX test, the projection; `daily`: [[date, ovx, gvz]] from
    recent_from (the Drivers page averages them over its periods)."""
    dates = [d for d, _ in revenue]
    adr45 = sum(r for _, r in revenue[-VIX_MA:]) / min(len(revenue), VIX_MA) if revenue else None
    sources = sources or {k: "CBOE" for k in windows}
    out = {"source": source_label(sources), "fit_from": FIT_FROM,
           "window_years": WINDOW_YEARS, "adr45": adr45,
           "last_session": dates[-1] if dates else None, "series": {}}
    for key, rows in windows.items():
        sid, name, short = SERIES[key]
        st = vix_stats(rows)
        lag = lag_map(dates, rows)
        fit = vix_fit(fit_sample(revenue, lag))
        last45 = [lag[d] for d in dates[-VIX_MA:] if d in lag]
        v45 = sum(last45) / len(last45) if last45 else None
        latest = st["latest"]["vix"] if st["latest"] else None
        out["series"][key] = {
            "name": name, "short": short, "fred_id": sid, "source": sources.get(key), "from": rows[0][0], "to": rows[-1][0], "stats": st,
            "v45": v45, "fit": fit, "low_rising": low_rising(revenue, lag, st["mean"], st["sd"]),
            "projection": projection(key, fit, adr45, v45, latest),
            "weekly": [[d, v] for d, v in weekly(rows)],
        }
    by = {k: dict(r) for k, r in windows.items()}
    ds = sorted({d for r in windows.values() for d, _ in r if d >= recent_from})
    out["daily"] = [[d] + [by[k].get(d) for k in windows] for d in ds]
    out["daily_keys"] = list(windows)
    return _r(out)


def fetch_revenue(today_iso):
    """MCX sessions [(date, fut + opt)] from 2 Sep 2024 (the first live row), special sessions
    and today's provisional row out, as the Drivers page's bridge reads them."""
    from lib.adr_bridge import BRIDGE_FROM, _special
    from lib.mcx_config import FINAL_ROW_SOURCES
    from lib.supabase import supabase_read_all
    rows = supabase_read_all(
        "mcx_daily_revenue",
        f"?select=trading_date,fut_rev_cr,opt_rev_cr,day_type,source&trading_date=gte.{BRIDGE_FROM}"
        "&order=trading_date.asc", max_rows=5000)
    out = []
    for r in rows:
        d = r["trading_date"]
        tot = float(r.get("fut_rev_cr") or 0) + float(r.get("opt_rev_cr") or 0)
        if tot <= 0 or _special(d, r.get("day_type")) or (d >= today_iso and r.get("source") not in FINAL_ROW_SOURCES):
            continue
        out.append((d, tot))
    return out


def generate(today_iso):
    """/api/commodities?view=vix."""
    windows, sources = fetch_windows(date.fromisoformat(today_iso))
    revenue = fetch_revenue(today_iso)
    return {"success": True, **view(revenue, windows, sources=sources)}
