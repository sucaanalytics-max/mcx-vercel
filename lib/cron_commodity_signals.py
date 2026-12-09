"""
/api/cron_commodity_signals — Daily refresh: commodity-level z-scores & signals

Reads mcx_commodity_daily, aggregates by (date, commodity), computes rolling
60-day z-scores on turnover, OI, and volume (full sessions only), then upserts to mcx_commodity_signals.

daily_verify runs it at 07:00 IST, after mcx_commodity_daily is written (05:30-07:00).
Vercel Cron 02:40 UTC Tue-Sat (08:10 IST) is the fallback: it stands down when the
table already reaches the latest traded date (lib/cron_guard.py). Until Dec 2026 it ran
at 19:50 IST, twelve hours after its inputs last changed, and recomputed every evening.
"""
from http.server import BaseHTTPRequestHandler
import json, math
from urllib.parse import urlparse, parse_qs

from lib.mcx_config import (
    COMMODITY_MAP, COMMODITY_HEAD,
    now_ist, make_cors_headers, is_full_session,
)

from lib.supabase import fetch_all, upsert_batches  # one REST client (Phase 3)
from lib.cron_guard import check_or_none  # stand down when 07:00 already ran

import os

CRON_SECRET = os.environ.get("CRON_SECRET", "")
ROLLING_WINDOW = 60

# Top commodities by turnover — skip tiny ones to keep compute fast
MIN_AVG_TURNOVER_CR = 50  # minimum avg daily turnover to process

# OI z-score is computed and shown but kept OUT of the composite. Tested 18 Nov
# 2026 (pre-registered OI z-score study): OI in Rs value adds a small
# real increment over turnover + volume (test IC 0.11 at 10 days), but averaged
# in at equal weight it lowers the 1-2 week accuracy, so it stays out.
OI_IN_COMPOSITE = False
# The OI z-score is computed on futures OI in Rs value, not lots: summing lots
# across a complex adds 1 g gold-petal lots to 1 kg gold lots, and the study
# found value beats lots at every horizon (lots added nothing over the composite).
OI_Z_BASIS = "value"
# z-scores use full sessions only. On a part-day session a commodity trades 0.3x to several times
# a normal day (base metals and cotton mostly in the closed morning, an expiry can land in the
# evening), and a Muhurat or Budget-day weekend session about 0.05x, so one weight cannot rescale
# it. The day is left out of the 60-day window and gets no z-scores (NO_DATA), so it is not shown
# as a signal or counted in momentum averages (lib.calendar.is_full_session); its turnover, volume
# and OI are still stored. Not carried forward: that would repeat the previous day's z.


def _zscore(values, idx, window):
    """Rolling z-score for values[idx] over `window` trailing observations."""
    if values[idx] is None:
        return None
    start = max(0, idx - window + 1)
    w = [v for v in values[start:idx + 1] if v is not None]
    if len(w) < 30:
        return None
    mean = sum(w) / len(w)
    var = sum((x - mean) ** 2 for x in w) / len(w)
    sd = math.sqrt(var) if var > 0 else 0
    if sd == 0:
        return None
    return round((values[idx] - mean) / sd, 3)


def compute_commodity_signals(mode="recent"):
    log = []

    # Fetch raw commodity daily data. Rows with no turnover are left out (as
    # bhav_refresh and daily_verify do): MCX's historical report lists every
    # contract, so a contract that did not trade gets a row of zeros (and the
    # old Dhan OI job wrote OI-only rows with turnover 0). Counted as a 0
    # observation, such a day turns an illiquid complex's z-scores into noise:
    # COTTON, with mostly zero days, read STRONG_BUY (z 7.7) on Rs 0.16 Cr on
    # 3 Dec 2026. A day with no trade now gets no signal row.
    raw = fetch_all(
        "mcx_commodity_daily",
        "trading_date,commodity,commodity_head,instrument_type,"
        "contracts,volume_lots,turnover_cr,premium_turnover_cr,"
        "open_interest,oi_value_cr",
        params="&turnover_cr=gt.0",
    )
    raw = [r for r in raw if (r.get("turnover_cr") or 0) > 0]   # same rule if the filter is lost
    log.append(f"Raw commodity rows (turnover > 0): {len(raw)}")

    # ── Aggregate by (trading_date, *parent* commodity) ──
    # COMMODITY_MAP folds mini/micro/petal variants under the parent symbol so
    # silver = SILVER+SILVERM+SILVERMIC is scored as ONE complex instead of
    # appearing as 3 separate STRONG_BUYs. Some commodities have FUTCOM+OPTFUT
    # rows per day; those are also summed.
    agg = {}
    for r in raw:
        sym = COMMODITY_MAP.get(r["commodity"], r["commodity"])
        key = (r["trading_date"], sym)
        if key not in agg:
            # commodity_head may be NULL on old rows; fall back to the static
            # taxonomy so the downstream NOT-NULL constraint never trips.
            head = r.get("commodity_head") or COMMODITY_HEAD.get(sym) or "OTHER"
            agg[key] = {
                "trading_date": r["trading_date"],
                "commodity": sym,
                "commodity_head": head,
                "total_contracts": 0,
                "total_volume_lots": 0,
                "total_turnover_cr": 0.0,
                "total_premium_cr": 0.0,
                "total_open_interest": 0,
                "total_oi_value_cr": 0.0,
            }
        elif not agg[key]["commodity_head"]:
            # If we already created the row with a null head, update it now
            agg[key]["commodity_head"] = (
                r.get("commodity_head") or COMMODITY_HEAD.get(sym) or "OTHER"
            )
        a = agg[key]
        a["total_contracts"] += int(r.get("contracts") or 0)
        a["total_volume_lots"] += int(r.get("volume_lots") or 0)
        a["total_turnover_cr"] += float(r.get("turnover_cr") or 0)
        a["total_premium_cr"] += float(r.get("premium_turnover_cr") or 0)
        a["total_open_interest"] += int(r.get("open_interest") or 0)
        a["total_oi_value_cr"] += float(r.get("oi_value_cr") or 0)
        # OI comes from MCX's Bhavcopy (scripts/backfill_commodity_oi.py; Dhan
        # before Nov 2026) and 0 means missing: no Bhavcopy yet, or an old
        # Dhan gap / glitch day. If any futures leg of
        # the complex lacks it, the parent total would be a partial sum, so
        # the whole day is excluded from the OI z-score.
        if r.get("instrument_type") == "FUTCOM" and not r.get("open_interest"):
            a["oi_missing"] = True

    # Group aggregated rows by commodity, sorted by date
    by_commodity = {}
    for key, row in agg.items():
        c = row["commodity"]
        if c not in by_commodity:
            by_commodity[c] = []
        by_commodity[c].append(row)

    for c in by_commodity:
        by_commodity[c].sort(key=lambda x: x["trading_date"])

    # Filter out commodities with too few rows or too little turnover
    filtered = {}
    for c, hist in by_commodity.items():
        if len(hist) < 60:
            continue
        avg_to = sum(h["total_turnover_cr"] for h in hist) / len(hist)
        if avg_to < MIN_AVG_TURNOVER_CR:
            continue
        filtered[c] = hist

    log.append(f"Commodities passing filter: {len(filtered)} of {len(by_commodity)}")

    # ── Compute daily exchange totals for weight calculation ──
    daily_totals = {}  # date → total turnover across all commodities
    for c, hist in by_commodity.items():
        for h in hist:
            dt = h["trading_date"]
            daily_totals[dt] = daily_totals.get(dt, 0) + h["total_turnover_cr"]

    # ── Compute z-scores for each commodity ──
    all_dates = sorted(daily_totals)
    recent_cutoff = all_dates[-30] if len(all_dates) >= 30 else (all_dates[0] if all_dates else "")
    results = []
    for c, hist in filtered.items():
        turnovers = [h["total_turnover_cr"] for h in hist]
        oi_field = "total_oi_value_cr" if OI_Z_BASIS == "value" else "total_open_interest"
        ois = [None if h.get("oi_missing") or not h[oi_field] or h[oi_field] <= 0
               else float(h[oi_field]) for h in hist]
        volumes = [float(h["total_volume_lots"]) for h in hist]
        # z-scores run on the full-session subsequence; pos maps a full row to its index there.
        full_idx = [i for i, h in enumerate(hist) if is_full_session(h["trading_date"])]
        pos = {i: k for k, i in enumerate(full_idx)}
        turnovers = [turnovers[i] for i in full_idx]
        ois = [ois[i] for i in full_idx]
        volumes = [volumes[i] for i in full_idx]

        # Determine slice based on mode. recent / latest write only the table's
        # last 30 sessions / last session: with no-trade days left out, a
        # commodity's own last 30 rows can lie years back (MCXMETLDEX last
        # traded in 2022) and must not be rewritten every night.
        if mode == "backfill":
            process_range = range(len(hist))
        else:
            since = recent_cutoff if mode == "recent" else all_dates[-1]
            process_range = [i for i in range(len(hist)) if hist[i]["trading_date"] >= since]

        for i in process_range:
            h = hist[i]
            dt = h["trading_date"]

            k = pos.get(i)   # None on a part-day / special session: no z-scores
            to_z = _zscore(turnovers, k, ROLLING_WINDOW) if k is not None else None
            oi_z = _zscore(ois, k, ROLLING_WINDOW) if k is not None else None
            vol_z = _zscore(volumes, k, ROLLING_WINDOW) if k is not None else None

            # Composite = average of available z-scores (see OI_IN_COMPOSITE)
            zs = [z for z in [to_z, oi_z if OI_IN_COMPOSITE else None, vol_z]
                  if z is not None]
            composite = round(sum(zs) / len(zs), 3) if zs else None

            # Discrete signal. The names are historical and stay as stored: this
            # is an activity level (z against the commodity's own history), not a
            # price call. The page shows them as "Much busier" … "Much quieter"
            # (signalPill in assets/js/revenue.js).
            signal = "NO_DATA"
            if composite is not None:
                if composite > 1.5:
                    signal = "STRONG_BUY"
                elif composite > 0.5:
                    signal = "BUY"
                elif composite > -0.5:
                    signal = "NEUTRAL"
                elif composite > -1.5:
                    signal = "SELL"
                else:
                    signal = "STRONG_SELL"

            # Weight of daily exchange turnover
            daily_total = daily_totals.get(dt, 0)
            weight = round(h["total_turnover_cr"] / daily_total, 4) if daily_total > 0 else 0

            results.append({
                "trading_date": dt,
                "commodity": c,
                "commodity_head": h["commodity_head"],
                "total_contracts": h["total_contracts"],
                "total_volume_lots": h["total_volume_lots"],
                "total_turnover_cr": round(h["total_turnover_cr"], 2),
                "total_premium_cr": round(h["total_premium_cr"], 2),
                "total_open_interest": h["total_open_interest"],
                "total_oi_value_cr": round(h["total_oi_value_cr"], 2),
                "turnover_zscore": to_z,
                "oi_zscore": oi_z,
                "volume_zscore": vol_z,
                "composite_z": composite,
                "commodity_signal": signal,
                "weight_of_turnover": weight,
            })

    log.append(f"Upserting {len(results)} rows ({mode})")
    errors = upsert_batches("mcx_commodity_signals", results, on_conflict="trading_date,commodity")
    if errors:
        log.extend([f"Error: {e}" for e in errors])

    # Summarise latest signals
    latest_date = max(r["trading_date"] for r in results) if results else None
    latest_signals = {r["commodity"]: r["commodity_signal"]
                      for r in results if r["trading_date"] == latest_date}

    return {
        "success": len(errors) == 0,
        "mode": mode,
        "commodities_processed": len(filtered),
        "rows_upserted": len(results),
        "latest_date": latest_date,
        "latest_signals": latest_signals,
        "log": log,
        "errors": errors,
    }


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
            # A fallback for the 07:00 daily_verify recompute: stand down when
            # the table is already current (lib/cron_guard.py; ?force=1 overrides).
            skip = check_or_none("commodity_signals", mode, qs)
            if skip:
                skip["as_of"] = now_ist().strftime("%Y-%m-%d %H:%M IST")
                self.send_json(skip)
                return
            result = compute_commodity_signals(mode=mode)
            result["as_of"] = now_ist().strftime("%Y-%m-%d %H:%M IST")
            self.send_json(result, 200 if result.get("success") else 500)
        except Exception as e:
            self.send_json({"success": False, "error": str(e)[:200]}, 500)
