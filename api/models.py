"""
/api/models — Multi-Model Signal Dashboard (Models A + B + C + Ensemble)

Returns:
  - Latest snapshot: all model signals, z-scores, ensemble recommendation
  - History: 60-day time series for charting (ECM spread, MF factors, ensemble)
  - Model metadata: descriptions, factor weights, window sizes

Data: pre-computed in mcx_model_signals table (refreshed by cron_models.py).
"""
from lib.api_handler import JSONHandler, CACHE_DAILY
import math

from lib.mcx_config import (
    SUPABASE_ANON_KEY, supabase_read, supabase_read_all, now_ist,
    safe_float as _f, RANGE_DAYS, DEFAULT_RANGE,
)


# ─── Model metadata ─────────────────────────────────────────────────────

MODEL_META = {
    "B": {
        "name": "Error Correction Model (ECM)",
        "description": "Measures price deviation from Model A fair value, as a "
                       "z-score of the spread against its last 60 days. The score "
                       "assumes the gap closes; MCX's price has not been shown to "
                       "revert to fair value.",
        "window": 60,
        "signals": {
            "STRONG_REVERT_UP": "Gap well below its 60-day norm (z < -1.5)",
            "MILD_REVERT_UP": "Gap below its 60-day norm",
            "NEUTRAL": "Gap near its 60-day norm",
            "MILD_EXTEND_DOWN": "Gap above its 60-day norm",
            "STRONG_EXTEND_DOWN": "Gap well above its 60-day norm (z > +1.5)",
        },
    },
    "C": {
        "name": "Multi-Factor Momentum",
        "description": "Composite score from 2 exchange-level factors: "
                       "revenue (43%) and total turnover (57%), each a 5-day average. "
                       "Phase 3 analysis dropped volume and intraday volatility "
                       "(zero marginal IC contribution). "
                       "Positive composite = bullish exchange activity momentum.",
        "window": 60,
        "weights": {"revenue": 0.4286, "turnover": 0.5714},
        "signals": {
            "STRONG_BUY": "All factors strongly positive",
            "BUY": "Net positive factor momentum",
            "NEUTRAL": "Mixed or average factor readings",
            "SELL": "Net negative factor momentum",
            "STRONG_SELL": "All factors strongly negative",
        },
    },
    "ensemble": {
        "name": "Ensemble Signal",
        "description": "Blended score: ECM price gap (30%) + "
                       "Multi-Factor activity (70%). "
                       "Expands to: Revenue 30% + Turnover 40% + ECM 30%.",
        "in_sample": "Weights, 5-day smoothing and thresholds were chosen on the "
                     "same history; no out-of-sample record.",
        "signals": {
            "STRONG_BUY": "Score above +1.5",
            "BUY": "Score above +0.5",
            "NEUTRAL": "Score from -0.5 to +0.5",
            "SELL": "Score below -0.5",
            "STRONG_SELL": "Score below -1.5",
        },
    },
}


# Range key → trading-day window. Used both to size the Supabase fetch and to
# slice the tail of the sorted result for chart history.


def _fetch_model_signals(limit=120):
    """Fetch pre-computed model signals from Supabase. limit=None fetches all."""
    if not SUPABASE_ANON_KEY:
        return []
    try:
        q = (
            f"?select=trading_date,close_price,fair_value_base,"
            f"ecm_spread,ecm_spread_pct,ecm_spread_zscore,ecm_signal,"
            f"mf_revenue_z,mf_turnover_z,mf_volume_z,mf_volatility_z,mf_composite_z,mf_signal,"
            f"ensemble_score,ensemble_signal,"
            f"position_score,conviction,signal_momentum,position_velocity,conviction_2d_ma"
            f"&order=trading_date.desc"
        )
        if limit is not None:
            q += f"&limit={limit}"
            rows = supabase_read("mcx_model_signals", q)
        else:
            rows = supabase_read_all("mcx_model_signals", q, max_rows=5000)
        rows = [r for r in rows if (r.get("trading_date") or "") >= "2020-01-01"]
        return sorted(rows, key=lambda r: r["trading_date"])
    except Exception:
        return []


def generate_models_response(range_key=DEFAULT_RANGE):
    if range_key not in RANGE_DAYS:
        range_key = DEFAULT_RANGE
    window = RANGE_DAYS[range_key]
    # +60 warm-up rows so the rolling σ-bands are well-formed at the window start
    fetch_limit = None if window is None else max(120, window + 60)

    ist_now = now_ist()
    rows = _fetch_model_signals(limit=fetch_limit)

    if not rows:
        return {"success": False, "error": "No model signals available. Run cron_models first."}

    latest = rows[-1]

    # Build snapshot
    snapshot = {
        "date": latest["trading_date"],
        "price": _f(latest.get("close_price")),
        "fair_value_base": _f(latest.get("fair_value_base")),
        "ecm": {
            "spread": _f(latest.get("ecm_spread")),
            "spread_pct": _f(latest.get("ecm_spread_pct")),
            "z_score": _f(latest.get("ecm_spread_zscore")),
            "signal": latest.get("ecm_signal"),
        },
        "multi_factor": {
            "revenue_z": _f(latest.get("mf_revenue_z")),
            "turnover_z": _f(latest.get("mf_turnover_z")),
            "volume_z": _f(latest.get("mf_volume_z")),
            "volatility_z": _f(latest.get("mf_volatility_z")),
            "composite_z": _f(latest.get("mf_composite_z")),
            "signal": latest.get("mf_signal"),
        },
        "ensemble": {
            "score": _f(latest.get("ensemble_score")),
            "signal": latest.get("ensemble_signal"),
        },
        "position": {
            "score": _f(latest.get("position_score")),
            "conviction": _f(latest.get("conviction")),
            "momentum": _f(latest.get("signal_momentum")),
            "velocity_1d": _f(latest.get("position_velocity")),
            "conviction_2d_ma": _f(latest.get("conviction_2d_ma")),
        },
    }

    # Build history (sized by range window)
    # Pre-extract all spreads from the full fetch for rolling band computation
    all_spreads = [_f(r.get("ecm_spread_pct")) for r in rows]
    display_rows = rows if window is None else rows[-window:]
    offset = len(rows) - len(display_rows)   # index offset into full array

    history = []
    for i, r in enumerate(display_rows):
        entry = {
            "date": r["trading_date"],
            "price": _f(r.get("close_price")),
            "fair_value": _f(r.get("fair_value_base")),
            "ecm_spread_pct": _f(r.get("ecm_spread_pct")),
            "ecm_z": _f(r.get("ecm_spread_zscore")),
            "ecm_signal": r.get("ecm_signal"),
            "mf_revenue_z": _f(r.get("mf_revenue_z")),
            "mf_turnover_z": _f(r.get("mf_turnover_z")),
            "mf_volume_z": _f(r.get("mf_volume_z")),
            "mf_volatility_z": _f(r.get("mf_volatility_z")),
            "mf_composite_z": _f(r.get("mf_composite_z")),
            "mf_signal": r.get("mf_signal"),
            "ensemble_score": _f(r.get("ensemble_score")),
            "ensemble_signal": r.get("ensemble_signal"),
            "position_score": _f(r.get("position_score")),
            "conviction": _f(r.get("conviction")),
            "signal_momentum": _f(r.get("signal_momentum")),
            "position_velocity": _f(r.get("position_velocity")),
        }

        # Rolling 60-day ±σ bands matching backend z-score window
        gi = offset + i                       # global index in all_spreads
        ws = max(0, gi - 59)                   # window start (60 obs max)
        window = [v for v in all_spreads[ws:gi + 1] if v is not None]
        if len(window) >= 30:
            m = sum(window) / len(window)
            sd = math.sqrt(sum((v - m) ** 2 for v in window) / len(window))
            entry["ecm_band_mean"] = round(m, 3)
            entry["ecm_band_1up"]  = round(m + sd, 3)
            entry["ecm_band_1dn"]  = round(m - sd, 3)
            entry["ecm_band_15up"] = round(m + 1.5 * sd, 3)
            entry["ecm_band_15dn"] = round(m - 1.5 * sd, 3)

        history.append(entry)

    return {
        "success": True,
        "as_of": ist_now.strftime("%Y-%m-%d %H:%M IST"),
        "snapshot": snapshot,
        "history": history,
        "models": MODEL_META,
        "data_quality": {
            "total_rows": len(rows),
            "history_returned": len(history),
            "latest_date": latest["trading_date"],
            "rolling_window": 60,
            "range": range_key,
        },
    }


# ─── Momentum view ───────────────────────────────────────────────────────

MOMENTUM_META = {
    "revenue_regime": {
        "name": "F&O Revenue Regime (10D/45D Ratio)",
        "description": "Compares trailing 10-day avg F&O revenue against 45-day baseline. "
                       "Ratio > 1.05 = HOT (elevated activity), < 0.95 = COLD (declining).",
        "thresholds": {"HOT": "> 1.05", "NEUTRAL": "0.95 – 1.05", "COLD": "< 0.95"},
        # In-sample figures as reported by the source study; the page tests the
        # out-of-sample record itself (assets/js/signals.js, momCaveat).
        "study_reported": {
            "source": "Vanshika Gupta for Tusk, 'MCX Momentum Strategy: Entry and "
                      "Exit Framework' (13 Mar 2026), data Sep 2024 - 11 Mar 2026",
            "in_sample": True,
            "HOT_avg_10d_return": "+5.4%", "HOT_share_up": "82%",
            "COLD_avg_10d_return": "-1.1%", "COLD_share_up": "35%",
        },
        "out_of_sample": "As of Dec 2026: since 11 Mar 2026, Strong-buy days have done worse than "
                         "all days over the next 10 trading days: read the composite "
                         "as a description of revenue activity, not a trade.",
    },
    "adr_divergence": {
        "name": "ADR Divergence Overlay",
        "description": "Short-term price move against its volatility, meant to "
                       "time entries within the regime (no out-of-sample support).",
        "signals": {
            "BREAKOUT": "PriceMom5D > +1.5% AND ADR Ratio > 1.50 — breakout",
            "BULL_CONT": "PriceMom5D > +1.0% AND ADR Ratio < 0.80 — quiet momentum",
            "OVERSOLD": "PriceMom5D < -1.0% AND ADR Ratio > 1.30 — sharp fall (the study expected a bounce)",
            "NEUTRAL": "None of the above — follow regime only",
        },
    },
    "composite": {
        "name": "Composite Signal",
        "description": "Combines regime + ADR overlay into one label.",
        "signals": {
            "STRONG_BUY": "HOT + (BULL_CONT / BREAKOUT / NEUTRAL)",
            "BUY": "HOT + OVERSOLD  OR  NEUTRAL + (BULL_CONT / BREAKOUT)",
            "HOLD": "NEUTRAL regime + no special ADR signal",
            "WATCH": "COLD + OVERSOLD — potential reversal, wait for confirmation",
            "SELL": "COLD + (NEUTRAL / BREAKOUT / BULL_CONT)",
        },
    },
}


def _fetch_momentum_signals(limit=120):
    """Fetch pre-computed momentum signals from Supabase. limit=None fetches all."""
    if not SUPABASE_ANON_KEY:
        return []
    try:
        q = (
            "?select=trading_date,fno_rev_cr,close_price,"
            "ma10_rev_cr,ma45_rev_cr,ratio_10d_45d,regime,"
            "daily_range,adr_5d,adr_20d,adr_ratio,price_mom_5d,"
            "adr_signal,composite_signal"
            "&order=trading_date.desc"
        )
        if limit is not None:
            q += f"&limit={limit}"
            rows = supabase_read("mcx_momentum_signals", q)
        else:
            rows = supabase_read_all("mcx_momentum_signals", q, max_rows=5000)
        rows = [r for r in rows if (r.get("trading_date") or "") >= "2020-01-01"]
        return sorted(rows, key=lambda r: r["trading_date"])
    except Exception:
        return []


def generate_momentum_response(range_key=DEFAULT_RANGE):
    if range_key not in RANGE_DAYS:
        range_key = DEFAULT_RANGE
    window = RANGE_DAYS[range_key]

    ist_now = now_ist()
    # Need at least 120 rows so regime_stats / streaks reflect a meaningful
    # window even on short ranges; otherwise size to the requested window
    # with a small buffer.
    if window is None:
        fetch_limit = None
    else:
        fetch_limit = max(120, window + 10)
    rows = _fetch_momentum_signals(limit=fetch_limit)

    if not rows:
        return {"success": False, "error": "No momentum signals available. Run cron_momentum first."}

    latest = rows[-1]

    # Build snapshot
    snapshot = {
        "date": latest["trading_date"],
        "close_price": _f(latest.get("close_price")),
        "fno_rev_cr": _f(latest.get("fno_rev_cr")),
        "regime": latest.get("regime"),
        "ratio_10d_45d": _f(latest.get("ratio_10d_45d")),
        "ma10_rev_cr": _f(latest.get("ma10_rev_cr")),
        "ma45_rev_cr": _f(latest.get("ma45_rev_cr")),
        "adr_signal": latest.get("adr_signal"),
        "adr_ratio": _f(latest.get("adr_ratio")),
        "price_mom_5d": _f(latest.get("price_mom_5d")),
        "composite_signal": latest.get("composite_signal"),
    }

    # Build history for charting — sized by the requested range.
    display_rows = rows if window is None else rows[-window:]
    history = []
    for r in display_rows:
        history.append({
            "date": r["trading_date"],
            "close_price": _f(r.get("close_price")),
            "fno_rev_cr": _f(r.get("fno_rev_cr")),
            "ma10_rev_cr": _f(r.get("ma10_rev_cr")),
            "ma45_rev_cr": _f(r.get("ma45_rev_cr")),
            "ratio_10d_45d": _f(r.get("ratio_10d_45d")),
            "regime": r.get("regime"),
            "daily_range": _f(r.get("daily_range")),
            "adr_5d": _f(r.get("adr_5d")),
            "adr_20d": _f(r.get("adr_20d")),
            "adr_ratio": _f(r.get("adr_ratio")),
            "price_mom_5d": _f(r.get("price_mom_5d")),
            "adr_signal": r.get("adr_signal"),
            "composite_signal": r.get("composite_signal"),
        })

    # Regime stats from full dataset
    all_regimes = [r.get("regime") for r in rows if r.get("regime")]
    hot_count = sum(1 for r in all_regimes if r == "HOT")
    cold_count = sum(1 for r in all_regimes if r == "COLD")
    neutral_count = sum(1 for r in all_regimes if r == "NEUTRAL")

    # Current streak
    streak_regime = latest.get("regime")
    streak_count = 0
    for r in reversed(rows):
        if r.get("regime") == streak_regime:
            streak_count += 1
        else:
            break

    return {
        "success": True,
        "as_of": ist_now.strftime("%Y-%m-%d %H:%M IST"),
        "snapshot": snapshot,
        "history": history,
        "regime_stats": {
            "hot_days": hot_count,
            "neutral_days": neutral_count,
            "cold_days": cold_count,
            "current_streak": streak_count,
            "streak_regime": streak_regime,
        },
        "methodology": MOMENTUM_META,
        "data_quality": {
            "total_rows": len(rows),
            "history_returned": len(history),
            "latest_date": latest["trading_date"],
            "range": range_key,
        },
    }


# ─── Vercel handler ──────────────────────────────────────────────────────

# ─── Options feed (Signals → Options) ─────────────────────────────────────
# Written by scripts/options_paper.py after each 15:10 IST run (tables:
# scripts/sql/create_options_feed.sql). Paper trades only; no orders are placed.
# Backtest references: the ADR edge stress test (pre-registered, 28 Oct 2026) — Schedule B, signal > 0,
# 2.5% half-spread per leg plus costs, 2022–2026, on point-in-time revenue (correction of
# 20 Nov 2026; was PCS +22.0% / 75%, CDS +32.0% / 61% on revenue scaled to reported results).
# On that point-in-time series the stress test fails its criterion 1 (20-day IC t 1.80, t >= 2 needed) and
# the bullish filter was post-hoc, so the Options page shows these with a caveat (OPT_CAVEAT, signals.js).
OPTIONS_BACKTEST = {
    "PCS": {"label": "Put credit spread", "mean": 0.146, "hit": 0.679, "n": 28},
    "CDS": {"label": "Call debit spread", "mean": 0.235, "hit": 0.607, "n": 28},
}


def summarise_trades(trades):
    """Closed paper trades grouped by (variant, book, shadow): n, mean return on risk, hit rate, P&L per lot."""
    groups = {}
    for t in trades:
        if t.get("status") != "closed" or t.get("ret") is None:
            continue
        key = (t.get("variant") or "event", t.get("book"), bool(t.get("shadow")))
        groups.setdefault(key, []).append(t)
    out = []
    for (variant, book, shadow), ts in sorted(groups.items(), key=lambda kv: (kv[0][2], kv[0][0], kv[0][1] or "")):
        rets = [float(t["ret"]) for t in ts]
        out.append({
            "variant": variant, "book": book, "shadow": shadow, "n": len(ts),
            "mean_ret": round(sum(rets) / len(rets), 4),
            "hit": round(sum(r > 0 for r in rets) / len(rets), 3),
            "pnl_per_lot": round(sum(float(t.get("pnl_per_lot") or 0) for t in ts)),
            "worst": round(min(rets), 4), "best": round(max(rets), 4),
        })
    return out


def _trade_row(r):
    rec = r.get("record") or {}
    legs = [{"strike": l.get("strike"), "type": l.get("type"), "qty": l.get("qty"),
             "fill": l.get("entry_fill"), "exit": l.get("exit_fill")} for l in rec.get("legs") or []]
    keep = ("id", "variant", "book", "direction", "shadow", "event", "status", "expiry",
            "entry_date", "exit_date", "signal", "z", "net_entry", "risk", "ret", "pnl_per_lot")
    row = {k: r.get(k) for k in keep}
    row.update(legs=legs, flags=rec.get("flags") or [], reading=rec.get("reading"))
    return row


def generate_options_response():
    try:
        feed = supabase_read("mcx_options_feed", "?select=*&order=trading_date.desc&limit=60")
    except Exception as e:
        return {"success": False, "setup": True, "error": f"Options feed tables are not set up: {str(e)[:120]}"}
    if not feed:
        return {"success": False, "setup": True, "error": "No options feed published yet"}
    try:
        ledger = supabase_read_all("mcx_options_paper", "?select=*&order=entry_date.asc", max_rows=5000)
    except Exception:
        ledger = []
    trades = [_trade_row(r) for r in ledger]
    return {
        "success": True,
        "as_of": now_ist().strftime("%Y-%m-%d %H:%M IST"),
        "latest": feed[0],
        "history": [{"date": f["trading_date"], "spot": f.get("spot"), "signals": f.get("signals")} for f in reversed(feed)],
        "trades": trades,
        "track": summarise_trades(trades),
        "backtest": OPTIONS_BACKTEST,
    }


# ─── ADR band tracker (lib/strategy_bands.py) ───────────────────────────────

BAND_STOCKS = [
    # name, NSE ticker, where the daily revenue comes from
    ("MCX", "MCX.NS", "mcx_daily_revenue (this project)"),
    ("BSE", "BSE.NS", "codex_bse_daily (NSE-BSE project)"),
    ("Angel One", "ANGELONE.NS", "sb_daily_revenue, latest run (NSE-BSE project; a model, not reported revenue)"),
    ("Motilal Oswal", "MOTILALOFS.NS",
     "sb_daily_revenue, latest run (NSE-BSE project; a model of its broking revenue, not reported revenue)"),
]
ANGEL_SEGMENTS = ("fo", "cash", "comm", "mtf_net")     # the segments the band study used for Angel One
MOSL_SEGMENTS = ("fo", "cash", "comm")                 # its MTF segment starts partway through the history
# Band method per stock (lib/strategy_bands): MCX moved to bands on actual / predicted after the
# pre-registered follow-up (29 Nov 2026); BSE and Angel One were not in that
# study and keep the rupee bands the verdict tested.
BAND_METHOD = {"MCX": "ratio"}


# MCX revenue before Sep 2024 is the Jan 2022 - Aug 2024 backfill, scaled per quarter to reported
# revenue that was only published weeks later (look-ahead). The tracker uses the live series only:
# ADR45 is defined from late Oct 2024, so the line is fitted from about Nov 2024.
MCX_CLEAN_FROM = "2024-09-01"


def _mcx_band_inputs():
    from lib.mcx_config import FINAL_ROW_SOURCES, MCX_SPECIAL_SESSIONS
    today = now_ist().strftime("%Y-%m-%d")
    # Muhurat rows carry an ordinary day_type (EXPIRY/HIGH/LOW/MEDIUM), so the day_type check alone
    # keeps them; the calendar's special sessions are dropped as in lib/cron_valuation.
    rev = supabase_read_all("mcx_daily_revenue",
                            f"?select=trading_date,total_rev_cr,day_type,source&trading_date=gte.{MCX_CLEAN_FROM}"
                            "&order=trading_date.asc", max_rows=20000)
    rev_rows = [(r["trading_date"], float(r["total_rev_cr"])) for r in rev
                if _f(r.get("total_rev_cr")) and float(r["total_rev_cr"]) > 0
                and "muhurat" not in (r.get("day_type") or "").lower()
                and r["trading_date"] not in MCX_SPECIAL_SESSIONS
                and (r["trading_date"] < today or r.get("source") in FINAL_ROW_SOURCES)]
    px = supabase_read_all("mcx_share_price", f"?select=trading_date,close&trading_date=gte.{MCX_CLEAN_FROM}"
                           "&order=trading_date.asc", max_rows=20000)
    price_rows = [(r["trading_date"], float(r["close"])) for r in px if _f(r.get("close"))]
    return rev_rows, price_rows


def _bse_band_inputs():
    from lib.supabase import nsebse_read_all, NSEBSE_SUPABASE_KEY
    if not NSEBSE_SUPABASE_KEY:
        return None, None, "BSE revenue is not connected yet: needs a read key for the NSE-BSE project (NSEBSE_SUPABASE_KEY)"
    rev = nsebse_read_all("codex_bse_daily", "?select=date,total_rev&order=date.asc")
    rev_rows = [(r["date"], float(r["total_rev"])) for r in rev if _f(r.get("total_rev")) and float(r["total_rev"]) > 0]
    price_rows = _yf_closes("BSE.NS", rev_rows[0][0] if rev_rows else "2023-01-01")
    return rev_rows, price_rows, None


# BSE's share price is in no Supabase table (MCX's is in mcx_share_price; Angel One's and Motilal's
# in the NSE-BSE project's sb_share_prices), so it still comes from yfinance, but at most once per
# PRICE_MEMO_S on a warm instance: the four range chips are four CDN entries, and each used to call
# yfinance. A memo can lack the latest close for up to PRICE_MEMO_S; the close is then the one before
# the revenue date, and the page says so ("price <date>", bandDateText in signals.js).
PRICE_MEMO_S = 1800                  # = CACHE_DAILY's s-maxage
_price_memo = {}                     # ticker -> (time.monotonic() when fetched, start, price_rows)


def _yf_closes(ticker, start):
    import time
    hit = _price_memo.get(ticker)
    if hit and time.monotonic() - hit[0] < PRICE_MEMO_S and hit[1] <= start:
        return [r for r in hit[2] if r[0] >= start]
    import yfinance as yf
    d = yf.download(ticker, start=start, interval="1d", auto_adjust=True, progress=False, timeout=10)
    closes = d["Close"]
    if hasattr(closes, "columns"):
        closes = closes.iloc[:, 0]
    price_rows = [(i.strftime("%Y-%m-%d"), float(v)) for i, v in closes.dropna().items()]
    if price_rows:
        _price_memo[ticker] = (time.monotonic(), start, price_rows)
    return price_rows


def _angel_band_inputs():
    """Angel One: F&O + cash + commodity + net MTF (the band study's segments)."""
    return _broker_band_inputs("ANGELONE", "ANGELONE.NS", ANGEL_SEGMENTS, "Angel One")


def _mosl_band_inputs():
    """Motilal Oswal: F&O + cash + commodity (added 1 Dec 2026)."""
    return _broker_band_inputs("MOSL", "MOTILALOFS.NS", MOSL_SEGMENTS, "Motilal Oswal")


def _broker_band_inputs(broker_id, ticker, segments, name):
    """A broker's modelled daily revenue (sum of `segments`) from its latest successful run, and its
    share price, both from the NSE-BSE project. Days missing a segment are dropped, as in the study."""
    from lib.supabase import nsebse_read_all, NSEBSE_SUPABASE_KEY
    if not NSEBSE_SUPABASE_KEY:
        return None, None, f"{name} revenue is not connected yet: needs a read key for the NSE-BSE project (NSEBSE_SUPABASE_KEY)"
    runs = nsebse_read_all("sb_runs", f"?select=run_id&broker_id=eq.{broker_id}&status=eq.success&order=finished_at.desc",
                           page_size=1, max_rows=1)
    if not runs:
        return None, None, f"No {name} revenue run found"
    from concurrent.futures import ThreadPoolExecutor
    import re
    run = str(runs[0].get("run_id"))
    if not re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", run):
        return None, None, f"{name} revenue run id is not a UUID"       # never put an unchecked value in a filter
    with ThreadPoolExecutor(max_workers=len(segments)) as pool:         # one page per segment, fetched together
        parts = pool.map(lambda seg: nsebse_read_all(
            "sb_daily_revenue", f"?select=trade_date,segment,revenue_cr&run_id=eq.{run}&segment=eq.{seg}"
                                "&order=trade_date.asc"), segments)
        rows = [r for part in parts for r in part]
    by_day = {}
    for r in rows:
        v = _f(r.get("revenue_cr"))
        if v is not None:
            by_day.setdefault(r["trade_date"], {})[r["segment"]] = v
    rev_rows = [(d, sum(seg.values())) for d, seg in sorted(by_day.items())
                if len(seg) == len(segments) and sum(seg.values()) > 0]
    start = rev_rows[0][0] if rev_rows else "2024-01-01"
    px = nsebse_read_all("sb_share_prices", f"?select=trade_date,close&ticker=eq.{ticker}&trade_date=gte.{start}"
                                            "&order=trade_date.asc")
    price_rows = [(r["trade_date"], float(r["close"])) for r in px if _f(r.get("close"))]
    return rev_rows, price_rows, None


# Every stock loads in parallel; one not back within BANDS_DEADLINE_S (yfinance or a slow NSE-BSE
# read) is shown as not loaded, so the request ends well inside its 30 s maxDuration (vercel.json).
# Such a partial answer (or one where a load raised) is held at the CDN for a minute only (CACHE_PARTIAL), not CACHE_DAILY.
BANDS_DEADLINE_S = 20
CACHE_PARTIAL = "public, max-age=0, s-maxage=60"


def generate_bands_response(range_key="1Y"):
    from lib import strategy_bands as sb
    from concurrent.futures import ThreadPoolExecutor, wait
    days = RANGE_DAYS.get(range_key, 252)
    errored = []                     # stocks whose load raised (a transient failure, like a timeout)
    loaders = {"MCX": lambda: (*_mcx_band_inputs(), None), "BSE": _bse_band_inputs, "Angel One": _angel_band_inputs,
               "Motilal Oswal": _mosl_band_inputs}

    def one(spec):
        name, ticker, source = spec
        entry = {"name": name, "ticker": ticker, "source": source}
        try:
            rev_rows, price_rows, why = loaders[name]()
            if why:
                entry.update(available=False, reason=why)
            else:
                method = BAND_METHOD.get(name, "rupee")
                rows = sb.compute(rev_rows, price_rows, method=method)
                entry["method"] = method
                if not rows:
                    entry.update(available=False, reason="Not enough history to fit the line")
                else:
                    today = sb.summary(rows)
                    fit_ok, fit_note = _fit_check(today)
                    entry.update(available=True, today=today, flags=sb.flags(rows), episodes=sb.episodes(rows),
                                 fit_ok=fit_ok, fit_note=fit_note,
                                 line_at={str(a): sb.line_at(today, a) for a in _adr_steps(today["adr45"])},
                                 history=rows[-days:] if days else rows)
        except Exception as e:
            entry.update(available=False, reason=f"Could not load: {str(e)[:120]}")
            errored.append(name)
        return entry

    pool = ThreadPoolExecutor(max_workers=len(BAND_STOCKS))           # the reads are independent
    futs = [pool.submit(one, spec) for spec in BAND_STOCKS]
    done, _ = wait(futs, timeout=BANDS_DEADLINE_S)
    pool.shutdown(wait=False, cancel_futures=True)                      # a late load finishes unwatched
    stocks = [f.result() if f in done else
              {"name": name, "ticker": ticker, "source": source, "available": False,
               "reason": f"Data did not load within {BANDS_DEADLINE_S} s; reload the page to try again"}
              for f, (name, ticker, source) in zip(futs, BAND_STOCKS)]
    out = {"success": any(s.get("available") for s in stocks), "as_of": now_ist().strftime("%Y-%m-%d %H:%M IST"),
           "window": sb.WINDOW, "fast": sb.FAST, "min_obs": sb.MIN_OBS, "verdict": sb.VERDICT, "stocks": stocks,
           "error": None if any(s.get("available") for s in stocks) else "No stock could be computed"}
    if len(done) < len(futs) or errored:
        out["partial"] = True
    return out


def _fit_check(today):
    """(fit_ok, note): a line whose slope on ADR45 is zero or negative says the price falls as revenue
    rises, so its bands and states mean nothing; the page then shows the note instead of bands."""
    b = today.get("b")
    if b is not None and b > 0:
        return True, None
    if b is None:
        return False, "Revenue line has no slope, so no bands are shown"
    slope = f"{b:+.1f}".replace("-", "\u2212")           # a real minus sign, as elsewhere on the page
    return False, (f"Revenue line doesn't fit: price falls as revenue rises (slope {slope} per ₹1 Cr of ADR45), "
                   "so no bands are shown")


def _adr_steps(adr):
    """Round ADR levels around today's for the input-output table: -20%, today, +20%, +40%."""
    return [round(adr * k, 1) for k in (0.8, 1.0, 1.2, 1.4)]


class handler(JSONHandler):
    default_cache = CACHE_DAILY

    def do_GET(self):
        from urllib.parse import urlparse, parse_qs
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)
        view = qs.get("view", [None])[0]

        try:
            if view == "momentum":
                range_key = qs.get("range", [DEFAULT_RANGE])[0]
                result = generate_momentum_response(range_key=range_key)
            elif view == "options":
                result = generate_options_response()
            elif view == "bands":
                result = generate_bands_response(qs.get("range", ["1Y"])[0])
                if result.get("partial"):
                    self.send_json(result, cache=CACHE_PARTIAL)
                    return
            else:
                range_key = qs.get("range", [DEFAULT_RANGE])[0]
                result = generate_models_response(range_key=range_key)
            self.send_json(result)
        except Exception as e:
            self.send_json({"success": False, "error": str(e)[:200]}, 500)
