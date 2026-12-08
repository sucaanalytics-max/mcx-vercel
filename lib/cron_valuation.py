"""
/api/cron_valuation — Daily EPS-Path valuation refresh (Vercel Cron)

Runs as a Vercel serverless function on a cron schedule.
Computes today's (and last 30 days') valuations and upserts to mcx_valuation.

Secured by CRON_SECRET — Vercel cron sends this automatically.
Can also be triggered manually via GET with ?secret=<CRON_SECRET>.

Chain: 45DMA F&O Rev → Annualized Rev → PAT (PAT_MARGIN) → EPS → Fair Value via P/E bands
"""
from http.server import BaseHTTPRequestHandler
import json, math
from urllib.parse import urlparse, parse_qs

from lib.mcx_config import (
    TRADING_DAYS, PAT_MARGIN, NON_FO_REV_ANNUAL_CR, DILUTED_SHARES_CR,
    PE_MEAN_DEFAULT, PE_SD_DEFAULT,
    now_ist, make_cors_headers,
)
try:
    from lib.mcx_config import MCX_SPECIAL_SESSIONS   # weekend Muhurat etc.
except ImportError:
    MCX_SPECIAL_SESSIONS = {}

from lib.supabase import fetch_all, upsert_batches  # one REST client (Phase 3)
from lib.share_price import yf_price_rows  # yfinance rows + stale-row guard

import os

CRON_SECRET = os.environ.get("CRON_SECRET", "")
MA_WINDOW = 45
PE_LOOKBACK = 252   # trailing trading days for dynamic PE computation (1 year)


# ─── Supabase helpers (self-contained, no external deps) ─────────────────

# ─── Valuation computation (the only copy: scripts/valuation_refresh.py was removed in Phase 3) ──────────

def _median(xs):
    xs = sorted(xs)
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2


def robust_pe_band(pes):
    """(mean, sd) P/E band from a list of implied P/Es: median and scaled MAD
    (1.4826 × MAD, the normal-equivalent SD; the plain SD around the median
    when the MAD is ≤ 0.5), both rounded to 2 dp. None with fewer than 30."""
    if len(pes) < 30:
        return None
    med = _median(pes)
    mad_scaled = _median([abs(p - med) for p in pes]) * 1.4826
    sd = mad_scaled if mad_scaled > 0.5 else math.sqrt(sum((p - med) ** 2 for p in pes) / len(pes))
    return round(med, 2), round(sd, 2)


def compute_valuations(rev_rows, price_rows, pe_mean=None, pe_sd=None):
    price_map = {}
    for r in price_rows:
        if r.get("close"):
            price_map[r["trading_date"]] = float(r["close"])

    # A special session (a ~1-hour Muhurat) is not a typical day: in the 45-day
    # MA it would pull fair value ~2% low for 45 sessions.
    rev_list = []
    for r in rev_rows:
        if r.get("total_rev_cr") is not None and r["trading_date"] not in MCX_SPECIAL_SESSIONS:
            rev_list.append({"date": r["trading_date"], "rev": float(r["total_rev_cr"])})

    if len(rev_list) < MA_WINDOW:
        return [], f"Only {len(rev_list)} rev days, need {MA_WINDOW}"

    # Pass 1: EPS series for dynamic P/E
    eps_series = []
    for i in range(MA_WINDOW - 1, len(rev_list)):
        window_revs = [rev_list[j]["rev"] for j in range(i - MA_WINDOW + 1, i + 1)]
        ma45 = sum(window_revs) / MA_WINDOW
        annual_total = (ma45 * TRADING_DAYS) + NON_FO_REV_ANNUAL_CR
        pat = annual_total * PAT_MARGIN
        eps = pat / DILUTED_SHARES_CR
        date_str = rev_list[i]["date"]
        price = price_map.get(date_str)
        eps_series.append({
            "date": date_str,
            "daily_rev": rev_list[i]["rev"],
            "ma45": ma45, "annual_total": annual_total,
            "pat": pat, "eps": eps, "price": price,
            "implied_pe": round(price / eps, 2) if (price and eps > 0) else None,
        })

    # Dynamic P/E, point in time: each row's band comes from the PE_LOOKBACK
    # implied P/Es BEFORE it (median + scaled MAD; trailing, so the 10x of 2022
    # does not set the 35x of 2025). Until 8 Dec 2026 one band, from the last
    # 252 values at run time, was stamped on every row, so a historical fair
    # value used P/Es from its own future (look-ahead), and the daily run, which
    # rewrites 30 rows, left the table on a mix of bands. Rows with fewer than
    # 30 earlier P/Es use PE_MEAN_DEFAULT / PE_SD_DEFAULT. pe_mean / pe_sd, when
    # given, fix one band for every row.
    fixed = pe_mean is not None and pe_sd is not None
    bands, history = [], []
    for e in eps_series:
        if fixed:
            bands.append((pe_mean, pe_sd))
        else:
            bands.append(robust_pe_band(history[-PE_LOOKBACK:]) or (PE_MEAN_DEFAULT, PE_SD_DEFAULT))
        if e["implied_pe"] is not None:
            history.append(e["implied_pe"])

    # Pass 2: valuation rows
    valuations = []
    for e, (pe_mean, pe_sd) in zip(eps_series, bands):
        pe_bear = max(pe_mean - pe_sd, 5.0)
        pe_bull = pe_mean + pe_sd
        eps = e["eps"]
        price = e["price"]
        fv_bear = round(eps * pe_bear, 2)
        fv_base = round(eps * pe_mean, 2)
        fv_bull = round(eps * pe_bull, 2)

        signal = "NO_PRICE"
        if price and eps > 0:
            if price < fv_bear:
                signal = "DEEP_VALUE"
            elif price < fv_base * 0.95:
                signal = "UNDERVALUED"
            elif price <= fv_base * 1.05:
                signal = "FAIR"
            elif price <= fv_bull:
                signal = "OVERVALUED"
            else:
                signal = "STRETCHED"

        valuations.append({
            "trading_date": e["date"],
            "daily_rev_cr": round(e["daily_rev"], 2),
            "ma45_rev_cr": round(e["ma45"], 2),
            "annualized_rev_cr": round(e["annual_total"], 2),
            "pat_cr": round(e["pat"], 2),
            "eps": round(eps, 2),
            "close_price": price,
            "implied_pe": e["implied_pe"],
            "fair_value_bear": fv_bear,
            "fair_value_base": fv_base,
            "fair_value_bull": fv_bull,
            "signal": signal,
            "pe_mean_used": round(pe_mean, 2),
            "pe_sd_used": round(pe_sd, 2),
        })

    return valuations, None


# ─── Auto price refresh (ensures mcx_share_price is up-to-date) ──────────

def _refresh_recent_prices(log):
    """Fetch last 7 days of MCX.NS prices via yfinance and upsert to mcx_share_price."""
    try:
        import yfinance as yf
        from datetime import date, timedelta
        end = date.today() + timedelta(days=1)
        start = date.today() - timedelta(days=7)
        df = yf.download("MCX.NS", start=str(start), end=str(end), auto_adjust=False, progress=False)
        if df is None or df.empty:
            log.append("Price refresh: yfinance returned no data")
            return
        # Shared with scripts/price_refresh.py: bounds + the stale-row guard
        # (this upsert would otherwise overwrite a good stored row).
        rows, skipped = yf_price_rows(df)
        for msg in skipped:
            log.append(f"Price refresh: {msg}")
        if rows:
            errors = upsert_batches("mcx_share_price", rows)
            log.append(f"Price refresh: {len(rows)} days upserted" + (f" ({len(errors)} errors)" if errors else ""))
        else:
            log.append("Price refresh: no valid rows from yfinance")
    except Exception as e:
        log.append(f"Price refresh failed (non-fatal): {str(e)[:100]}")


# ─── Main refresh logic ──────────────────────────────────────────────────

def run_refresh(mode="recent"):
    """
    mode: "recent" (last 30 days), "latest" (today only), "backfill" (all)
    """
    log = []

    # Auto-refresh share prices before computing valuations
    _refresh_recent_prices(log)

    rev_rows = fetch_all("mcx_daily_revenue", "trading_date,total_rev_cr,source")
    log.append(f"Revenue rows: {len(rev_rows)}")

    price_rows = fetch_all("mcx_share_price", "trading_date,close")
    log.append(f"Price rows: {len(price_rows)}")

    valuations, err = compute_valuations(rev_rows, price_rows)
    if err:
        return {"success": False, "error": err, "log": log}

    log.append(f"Total valuations computed: {len(valuations)}")

    # Filter by mode
    if mode == "latest":
        valuations = valuations[-1:]
    elif mode == "recent":
        valuations = valuations[-30:]
    # "backfill" = all

    log.append(f"Upserting {len(valuations)} rows ({mode} mode)")
    errors = upsert_batches("mcx_valuation", valuations)
    if errors:
        log.extend([f"Upsert error: {e}" for e in errors])

    latest = valuations[-1] if valuations else {}
    return {
        "success": len(errors) == 0,
        "mode": mode,
        "rows_upserted": len(valuations),
        "latest": {
            "date": latest.get("trading_date"),
            "eps": latest.get("eps"),
            "fair_base": latest.get("fair_value_base"),
            "signal": latest.get("signal"),
            "price": latest.get("close_price"),
            "pe_mean": latest.get("pe_mean_used"),
            "pe_sd": latest.get("pe_sd_used"),
        },
        "log": log,
        "errors": errors,
    }


# ─── Vercel handler ──────────────────────────────────────────────────────

class handler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        pass

    def _cors(self):
        origin = self.headers.get("Origin", "")
        hdrs = make_cors_headers(origin)
        for k, v in hdrs.items():
            self.send_header(k, v)

    def send_json(self, data, status=200):
        body = json.dumps(data, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._cors()
        self.end_headers()
        self.wfile.write(body)

    def _check_auth(self):
        """Verify cron secret — Vercel sends via Authorization header or query param.
        Fail closed first: with CRON_SECRET unset, an empty "Bearer " token
        would otherwise equal it."""
        import hmac
        if not CRON_SECRET:
            return False
        # Vercel cron sends: Authorization: Bearer <CRON_SECRET>
        auth_header = self.headers.get("Authorization", "")
        if auth_header.startswith("Bearer ") and hmac.compare_digest(auth_header[7:], CRON_SECRET):
            return True
        # Manual trigger via ?secret=...
        qs = parse_qs(urlparse(self.path).query)
        return hmac.compare_digest(qs.get("secret", [""])[0], CRON_SECRET)

    def do_GET(self):
        if not self._check_auth():
            self.send_json({"success": False, "error": "Unauthorized"}, 401)
            return

        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)
        mode = qs.get("mode", ["recent"])[0]
        if mode not in ("recent", "latest", "backfill"):
            mode = "recent"

        try:
            result = run_refresh(mode=mode)
            status = 200 if result.get("success") else 500
            result["as_of"] = now_ist().strftime("%Y-%m-%d %H:%M IST")
            self.send_json(result, status)
        except Exception as e:
            self.send_json({
                "success": False,
                "error": str(e)[:200],
                "as_of": now_ist().strftime("%Y-%m-%d %H:%M IST"),
            }, 500)
