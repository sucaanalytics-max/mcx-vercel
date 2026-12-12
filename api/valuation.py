"""
/api/valuation — EPS-Path Fair Value Model (Model A)

Economic chain:
  45DMA F&O Rev → Annualized Total Rev → PAT (PAT_MARGIN) → EPS → Fair Value via P/E bands

Primary: reads pre-computed valuations from mcx_valuation table (written by lib/cron_valuation.py: the Vercel cron, and scripts/run_cron.py valuation locally).

Returns:
  - Current valuation snapshot (EPS, fair value bear/base/bull, signal)
  - Historical fair value vs actual price time series (for charting)
  - Dynamic P/E band statistics
  - Revenue-to-EPS conversion chain (full transparency)
  - house: the Tusk house model of 29 Sep 2026 (lib/house_model.py)
  - tusk: ExchangesDash's Valuation Model for MCX, Regression / Ratio / ADR model blended
    (lib/tusk_valuation.py, inputs lib.mcx_config.TUSK_INPUTS); shown beside the house model
"""
from datetime import date

from lib.api_handler import JSONHandler, CACHE_DAILY

from lib.mcx_config import (
    TRADING_DAYS, PAT_MARGIN, NON_FO_REV_ANNUAL_CR, DILUTED_SHARES_CR,
    PE_MEAN_DEFAULT, PE_SD_DEFAULT,
    SUPABASE_ANON_KEY, supabase_read, supabase_read_all, now_ist,
    RANGE_DAYS, DEFAULT_RANGE, SCENARIO_DEFAULTS,
    TUSK_INPUTS, ANALYST_TARGETS, ANALYST_TARGET_STALE_DAYS, FINAL_ROW_SOURCES, MCX_SPECIAL_SESSIONS,
)

from lib import house_model, tusk_valuation


# ─── Core valuation engine ─────────────────────────────────────────────────

def compute_eps_chain(ma45_rev_cr):
    """
    Convert 45DMA daily F&O revenue to trailing EPS.
    Chain: ma45 × trading_days → annual F&O → (+non-F&O) → PAT → EPS
    """
    annual_fo_rev = ma45_rev_cr * TRADING_DAYS
    annual_total_rev = annual_fo_rev + NON_FO_REV_ANNUAL_CR
    pat = annual_total_rev * PAT_MARGIN
    eps = pat / DILUTED_SHARES_CR
    return {
        "ma45_rev_cr": round(ma45_rev_cr, 2),
        "annual_fo_rev_cr": round(annual_fo_rev, 2),
        "non_fo_rev_cr": round(NON_FO_REV_ANNUAL_CR, 2),
        "annual_total_rev_cr": round(annual_total_rev, 2),
        "pat_cr": round(pat, 2),
        "eps": round(eps, 2),
        "pat_margin": PAT_MARGIN,
        "trading_days": TRADING_DAYS,
        "diluted_shares_cr": DILUTED_SHARES_CR,
    }


def classify_signal(price, fair_bear, fair_base, fair_bull):
    """
    Classify current price vs fair value range.
    DEEP_VALUE: below bear (-1 SD)
    UNDERVALUED: below base but above bear
    FAIR: within ±5% of base
    OVERVALUED: above base but below bull
    STRETCHED: above bull (+1 SD)
    """
    if not price or not fair_base or fair_base <= 0:
        return "NO_DATA"
    if price < fair_bear:
        return "DEEP_VALUE"
    elif price < fair_base * 0.95:
        return "UNDERVALUED"
    elif price <= fair_base * 1.05:
        return "FAIR"
    elif price <= fair_bull:
        return "OVERVALUED"
    else:
        return "STRETCHED"


# ─── Pre-computed data from Supabase ───────────────────────────────────────

def _fetch_precomputed_valuations(limit=90):
    """Fetch pre-computed valuations from mcx_valuation table. limit=None fetches all."""
    if not SUPABASE_ANON_KEY:
        return []
    try:
        q = (
            f"?select=trading_date,daily_rev_cr,ma45_rev_cr,annualized_rev_cr,"
            f"pat_cr,eps,close_price,implied_pe,fair_value_bear,fair_value_base,"
            f"fair_value_bull,signal,pe_mean_used,pe_sd_used"
            f"&order=trading_date.desc"
        )
        if limit is None:
            rows = supabase_read_all("mcx_valuation", q, max_rows=5000)
        else:
            q += f"&limit={limit}"
            rows = supabase_read("mcx_valuation", q)
        rows = [r for r in rows if (r.get("trading_date") or "") >= "2020-01-01"]
        return sorted(rows, key=lambda r: r["trading_date"])
    except Exception:
        return []


# Revenue before Sep 2024 is the modelled backfill (lib/revenue_pit.py); the fits start Nov 2024
# and their 45-session MA needs only the sessions after Sep 2024.
FIT_DATA_FROM = "2024-09-01"


def _fetch_fit_series(today_iso):
    """(revenue, prices) for the regression fits, as ExchangesDash builds them: revenue is
    fut + opt per finished session (special sessions out; today's row only once final), as
    [(date, revenue, modelled=False)]; prices are mcx_share_price's closes [(date, close)]."""
    rev = supabase_read_all(
        "mcx_daily_revenue",
        f"?select=trading_date,fut_rev_cr,opt_rev_cr,day_type,source&trading_date=gte.{FIT_DATA_FROM}"
        "&order=trading_date.asc", max_rows=5000)
    revenue = []
    for r in rev:
        d = r["trading_date"]
        tot = float(r.get("fut_rev_cr") or 0) + float(r.get("opt_rev_cr") or 0)
        if (tot <= 0 or d in MCX_SPECIAL_SESSIONS or "muhurat" in (r.get("day_type") or "").lower()
                or (d >= today_iso and r.get("source") not in FINAL_ROW_SOURCES)):
            continue
        revenue.append((d, tot, False))
    px = supabase_read_all("mcx_share_price", f"?select=trading_date,close&trading_date=gte.{FIT_DATA_FROM}"
                           "&order=trading_date.asc", max_rows=5000)
    prices = [(r["trading_date"], float(r["close"])) for r in px if r.get("close")]
    return revenue, prices


def _analyst_targets(today):
    """ANALYST_TARGETS with each note's age and the stale flag (older than 90 days)."""
    out = []
    for a in ANALYST_TARGETS:
        y, m, d = (int(x) for x in a["date"].split("-"))
        age = (today - date(y, m, d)).days
        out.append({**a, "age_days": age, "stale": age > ANALYST_TARGET_STALE_DAYS})
    return out


def _fetch_latest_price():
    """Fetch the most recent share price."""
    if not SUPABASE_ANON_KEY:
        return None, None
    try:
        rows = supabase_read(
            "mcx_share_price",
            "?select=trading_date,close&order=trading_date.desc&limit=1"
        )
        if rows and rows[0].get("close"):
            return float(rows[0]["close"]), rows[0]["trading_date"]
        return None, None
    except Exception:
        return None, None


# ─── History on the snapshot's basis ───────────────────────────────────────

def history_point(row, pe_mean_default=PE_MEAN_DEFAULT, pe_sd_default=PE_SD_DEFAULT):
    """One chart point from a stored mcx_valuation row, on the SAME basis as the
    snapshot: EPS from the row's 45-day MA through today's compute_eps_chain
    constants (trading days, non-F&O revenue, PAT margin, shares), fair values
    from the row's own P/E bands.

    Stored eps / fair_value_* depend on whoever wrote the row and with which
    constants. From mid-Oct to 16 Nov 2026 an old Vercel deployment (20:27 UTC
    weekdays) wrote rows with the pre-29-Sep constants (252 days, Rs 527 Cr
    non-F&O), so stored fair values sat ~2.6% above the snapshot on the same
    day, and the chart stepped up ~3% where its rows began. Its writes have
    been refused since 17 Nov (anon is read-only), but recomputing here keeps
    the history on one basis whoever wrote a row; the P/E bands are kept per
    row, so the band history is unchanged."""
    ma45 = float(row["ma45_rev_cr"]) if row.get("ma45_rev_cr") else None
    price = float(row["close_price"]) if row.get("close_price") else None
    pe_mean = float(row.get("pe_mean_used") or pe_mean_default)
    pe_sd = float(row.get("pe_sd_used") or pe_sd_default)
    eps = compute_eps_chain(ma45)["eps"] if ma45 is not None else None
    if eps is None:
        bear = base = bull = implied_pe = None
        signal = row.get("signal")
    else:
        bear = round(eps * max(pe_mean - pe_sd, 5.0), 2)
        base = round(eps * pe_mean, 2)
        bull = round(eps * (pe_mean + pe_sd), 2)
        implied_pe = round(price / eps, 2) if price and eps > 0 else None
        signal = classify_signal(price, bear, base, bull) if price else "NO_PRICE"
    return {
        "date": row["trading_date"],
        "price": price,
        "eps": eps,
        "implied_pe": implied_pe,
        "fair_bear": bear,
        "fair_base": base,
        "fair_bull": bull,
        "signal": signal,
        "ma45_rev": ma45,
    }


# ─── Main valuation generator ──────────────────────────────────────────────

def generate_valuation(range_key=DEFAULT_RANGE):
    """
    Full EPS-Path valuation: pre-computed data + live snapshot.
    """
    if range_key not in RANGE_DAYS:
        range_key = DEFAULT_RANGE
    window = RANGE_DAYS[range_key]

    ist_now = now_ist()

    # ── Primary: pre-computed valuations from Supabase ──────────────
    fetch_limit = None if window is None else max(90, window + 10)
    precomputed = _fetch_precomputed_valuations(limit=fetch_limit)

    if not precomputed:
        return {"error": "No valuation data available. Run scripts/run_cron.py valuation backfill first.", "success": False}

    latest = precomputed[-1]

    # Extract PE bands from latest row
    pe_mean = float(latest.get("pe_mean_used") or PE_MEAN_DEFAULT)
    pe_sd = float(latest.get("pe_sd_used") or PE_SD_DEFAULT)

    # ── Current EPS chain (full transparency) ───────────────────────
    ma45 = float(latest["ma45_rev_cr"])
    eps_chain = compute_eps_chain(ma45)

    # ── Live price check (may be newer than last valuation row) ─────
    latest_price, latest_price_date = _fetch_latest_price()
    # Use pre-computed price if live fetch fails
    if not latest_price and latest.get("close_price"):
        latest_price = float(latest["close_price"])
        latest_price_date = latest["trading_date"]

    current_eps = eps_chain["eps"]
    fair_bear = round(current_eps * max(pe_mean - pe_sd, 5.0), 2)
    fair_base = round(current_eps * pe_mean, 2)
    fair_bull = round(current_eps * (pe_mean + pe_sd), 2)

    signal = "NO_PRICE"
    implied_pe = None
    pct_from_base = None
    upside_to_base = None
    if latest_price and current_eps > 0:
        signal = classify_signal(latest_price, fair_bear, fair_base, fair_bull)
        implied_pe = round(latest_price / current_eps, 2)
        pct_from_base = round((latest_price - fair_base) / fair_base * 100, 2)
        upside_to_base = round((fair_base - latest_price) / latest_price * 100, 2)

    # ── Build history for charting (range-based window) ────────────────
    display_rows = precomputed if window is None else precomputed[-window:]
    history = [history_point(row, pe_mean, pe_sd) for row in display_rows]

    # ── The fits' data (shared by the house cross-check and the Tusk model) ──
    revenue, prices, fit_error = [], [], None
    try:
        revenue, prices = _fetch_fit_series(ist_now.strftime("%Y-%m-%d"))
    except Exception as e:
        fit_error = str(e)[:200]

    # ── Tusk house model (forward multiple, hurdle, regression, analysts) ──
    # The regression cross-check pairs each close with the 45-session MA up to the session
    # before (ExchangesDash's pairing): the day's own revenue is booked after NSE's close.
    house, house_error = None, fit_error
    try:
        if latest_price:
            pairs = tusk_valuation.lagged_pairs(revenue, prices, house_model.REGRESSION_START.isoformat())
            house = house_model.house_view(ma45, float(latest_price), ist_now.date(), DILUTED_SHARES_CR, pairs)
    except Exception as e:
        house_error = str(e)[:200]

    # ── Tusk model: ExchangesDash's Valuation Model (Regression / Ratio / ADR model) ──
    tusk, tusk_error = None, fit_error
    try:
        if revenue and not fit_error:
            tusk = tusk_valuation.tusk_view(revenue, prices, TUSK_INPUTS, DILUTED_SHARES_CR,
                                            float(latest_price) if latest_price else None, latest_price_date)
            if tusk is None:
                tusk_error = "fewer than 45 finished sessions"
    except Exception as e:
        tusk_error = str(e)[:200]

    return {
        "success": True,
        "model": "EPS-Path Fair Value (Model A)",
        "as_of": ist_now.strftime("%Y-%m-%d %H:%M IST"),
        "snapshot": {
            "latest_price": latest_price,
            "latest_price_date": latest_price_date,
            "eps_chain": eps_chain,
            "current_eps": current_eps,
            "fair_value": {"bear": fair_bear, "base": fair_base, "bull": fair_bull},
            "signal": signal,
            "implied_pe": implied_pe,
            "pct_from_base": pct_from_base,
            "upside_to_base_pct": upside_to_base,
        },
        "pe_bands": {
            "mean": pe_mean,
            "sd": pe_sd,
            "bear_pe": round(max(pe_mean - pe_sd, 5.0), 2),
            "bull_pe": round(pe_mean + pe_sd, 2),
            "source": "dynamic",
            "data_points": len(precomputed),
        },
        "history": history,
        "house": house,
        "house_error": house_error,
        "tusk": tusk,
        "tusk_error": tusk_error,
        "analyst_targets": _analyst_targets(ist_now.date()),
        # the Scenarios page's starting inputs (lib/mcx_config.py; the page keeps none of its own)
        "scenario_defaults": SCENARIO_DEFAULTS,
        "data_quality": {
            "valuation_rows": len(precomputed),
            "history_returned": len(history),
            "revenue_window": 45,
            "latest_valuation_date": latest["trading_date"],
            # history eps / fair values are recomputed from each row's 45-day MA
            # with the snapshot's constants (see history_point), not read as stored
            "history_basis": "current_constants",
            "range": range_key,
        },
    }


# ─── Vercel handler ─────────────────────────────────────────────────────────

class handler(JSONHandler):
    default_cache = CACHE_DAILY

    def do_GET(self):
        try:
            from urllib.parse import urlparse, parse_qs
            qs = parse_qs(urlparse(self.path).query)
            range_key = qs.get("range", [DEFAULT_RANGE])[0]
            result = generate_valuation(range_key=range_key)
            self.send_json(result)
        except Exception as e:
            self.send_json({"success": False, "error": str(e)[:200]}, 500)
