"""
Intraday Volume Curve Analysis — Dynamic curves from mcx_snapshots.

Derives actual bucket weights from historical snapshot data and compares
against the static intraday_buckets() model. Used by exchange_dashboard?view=intraday_curve.

Each day is cut with its own session's buckets: the last one ends at 23:30, or
at 23:55 while the US is on standard time.

`bucket_shape` carries how each bucket's turnover builds up inside it (the
projection's BUCKET_SHAPE knots, futures and options mixed by their shares of
that bucket's turnover in the window), so the Today page's "a typical day has
done X% by now" follows the same within-bucket shape as the projection.
"""
from datetime import date, timedelta
from collections import defaultdict

from lib.mcx_config import (
    SESSION_START, intraday_buckets, bucket_labels, session_end, session_total,
    reached_close, is_ordinary_session, is_us_market_holiday,
    fmt_ist_minutes, supabase_read_all, now_ist, get_day_type, calc_revenue,
    bucket_shape, BUCKET_SHAPE_KNOTS, OPEN_BUCKET_ALPHA,
)


def _bucket_edges(trading_date):
    """Bucket boundaries as elapsed minutes from session start (8 edges)."""
    buckets = intraday_buckets(trading_date)
    return [b[0] - SESSION_START for b in buckets] + [buckets[-1][1] - SESSION_START]

# ─── helpers ──────────────────────────────────────────────────────────────

def _interpolate_volume(snapshots, target_elapsed, leg=None):
    """Interpolate cumulative total volume (fut_notl + opt_prem) at target_elapsed;
    leg "fut" or "opt" for one leg's alone. snapshots must be sorted by
    elapsed_min ascending."""
    if not snapshots:
        return 0.0
    # Volume metric: fut_notl_cr + opt_prem_cr (revenue-equivalent)
    def _vol(s):
        if leg == "fut":
            return s.get("fut_notl_cr") or 0
        if leg == "opt":
            return s.get("opt_prem_cr") or 0
        return (s.get("fut_notl_cr") or 0) + (s.get("opt_prem_cr") or 0)

    if target_elapsed <= 0:
        return 0.0
    if target_elapsed <= snapshots[0]["elapsed_min"]:
        v0 = _vol(snapshots[0])
        em0 = snapshots[0]["elapsed_min"]
        return v0 * (target_elapsed / em0) if em0 > 0 else 0.0
    if target_elapsed >= snapshots[-1]["elapsed_min"]:
        return _vol(snapshots[-1])
    # Linear interpolation between two bounding snapshots
    for i in range(len(snapshots) - 1):
        s1, s2 = snapshots[i], snapshots[i + 1]
        if s1["elapsed_min"] <= target_elapsed <= s2["elapsed_min"]:
            span = s2["elapsed_min"] - s1["elapsed_min"]
            if span == 0:
                return _vol(s1)
            frac = (target_elapsed - s1["elapsed_min"]) / span
            return _vol(s1) + frac * (_vol(s2) - _vol(s1))
    return _vol(snapshots[-1])


def _derive_bucket_weights(snapshots, trading_date):
    """Derive 7 bucket weights from a single day's sorted snapshots.
    Returns (weights, total_vol) where weights is a list of 7 floats summing to ~1.0,
    or (None, 0) if insufficient data."""
    if len(snapshots) < 4:
        return None, 0

    edges = _bucket_edges(trading_date)
    total_vol = _interpolate_volume(snapshots, edges[-1])
    if total_vol <= 0:
        return None, 0

    weights = []
    prev_cum = 0.0
    for i in range(len(edges) - 1):
        edge_end = edges[i + 1]
        cum = _interpolate_volume(snapshots, edge_end)
        bucket_vol = max(0, cum - prev_cum)
        weights.append(bucket_vol / total_vol)
        prev_cum = cum

    return weights, total_vol


def _leg_bucket_volumes(snapshots, trading_date):
    """Futures notional and option premium traded in each of the day's 7
    buckets, ₹ Cr: two lists."""
    edges = _bucket_edges(trading_date)
    out = []
    for leg in ("fut", "opt"):
        cum = [_interpolate_volume(snapshots, e, leg) for e in edges]
        out.append([max(0.0, b - a) for a, b in zip(cum, cum[1:])])
    return out


def _turnover_shape(trading_date, fut_vol, opt_vol):
    """How each bucket's turnover (futures notional plus option premium)
    builds up inside it: the futures and options knots of BUCKET_SHAPE for
    trading_date's season, mixed by each leg's share of that bucket's turnover
    (fut_vol / opt_vol, summed over the window). Mixing the knots is exact:
    both legs are linear between the same knots and share the opening bend.
    Futures are 77-92% of a bucket's turnover (Nov-Dec 2026), so the plain
    mean of the two shapes would lean too far towards options.

    Returns {knots, open_alpha, buckets, fut_share}; buckets and fut_share are
    None when the season has no table (the old rule then applies: the opening
    bend, linear elsewhere)."""
    out = {"knots": list(BUCKET_SHAPE_KNOTS), "open_alpha": OPEN_BUCKET_ALPHA,
           "buckets": None, "fut_share": None}
    fut, opt = bucket_shape(trading_date, "fut"), bucket_shape(trading_date, "opt")
    if fut is None or opt is None:
        return out
    shares = [f / (f + o) if f + o > 0 else 0.5 for f, o in zip(fut_vol, opt_vol)]
    out["buckets"] = [[round(w * a + (1 - w) * b, 4) for a, b in zip(fk, ok)]
                      for w, fk, ok in zip(shares, fut, opt)]
    out["fut_share"] = [round(w, 3) for w in shares]
    return out


def _percentiles(values, pcts):
    """Compute percentiles from a list of floats."""
    if not values:
        return {p: 0 for p in pcts}
    s = sorted(values)
    n = len(s)
    result = {}
    for p in pcts:
        idx = p / 100 * (n - 1)
        lo = int(idx)
        hi = min(lo + 1, n - 1)
        frac = idx - lo
        result[p] = s[lo] * (1 - frac) + s[hi] * frac
    return result


# ─── main generator ───────────────────────────────────────────────────────

def generate_intraday_curves(days=30, include_today=True):
    """Build dynamic intraday curve data from mcx_snapshots."""
    ist = now_ist()
    today_str = ist.strftime("%Y-%m-%d")
    start_date = (ist - timedelta(days=days + 10)).strftime("%Y-%m-%d")

    # The static model, labels and today's buckets follow today's session.
    today_buckets = intraday_buckets(today_str)
    bucket_edges = _bucket_edges(today_str)
    labels = bucket_labels(today_str)
    static_weights = [round(b[2], 4) for b in today_buckets]

    # Fetch snapshots
    snapshots = supabase_read_all(
        "mcx_snapshots",
        f"?select=trading_date,elapsed_min,fut_notl_cr,opt_prem_cr"
        f"&trading_date=gte.{start_date}"
        f"&order=trading_date.asc,elapsed_min.asc",
        # days<=90 (+10) is ~70 sessions x ~60 snapshots = ~4.2k rows: close to
        # the old 5k cap. newest_first: an overflow drops the oldest days.
        max_rows=8000,
        newest_first=True,
    )

    # Group by trading_date
    by_date = defaultdict(list)
    for s in snapshots:
        em = s.get("elapsed_min")
        if em is not None:
            by_date[s["trading_date"]].append(s)

    # Separate today from historical. Only days with today's close are
    # averaged: a 23:30 day and a 23:55 day cut the late bucket differently,
    # so blending them across a switch would show drift that isn't there.
    today_snaps = by_date.pop(today_str, [])
    close_today = session_end(today_str)
    other_season = [d for d in by_date if session_end(d) != close_today]
    for d in other_season:
        del by_date[d]
    # Part-day sessions (morning- or evening-closed) have no volume in the
    # closed half, and a US market holiday a thin evening, so their bucket
    # shares describe a different day; same rule as the adaptive curve in
    # mcx_config._compute_adaptive_weights (is_ordinary_session).
    unusual = [d for d in by_date if not is_ordinary_session(d)]
    us_holidays = [d for d in unusual if is_us_market_holiday(d)]
    part_days = [d for d in unusual if d not in us_holidays]
    for d in unusual:
        del by_date[d]
    hist_dates = sorted(by_date.keys(), reverse=True)[:days]

    # ── Historical bucket weights per day ──
    daily_curves = []
    all_weights = [[] for _ in range(7)]  # 7 buckets
    incomplete_days = 0   # same-season full days whose snapshots stop before the close
    fut_vol, opt_vol = [0.0] * 7, [0.0] * 7   # each leg's turnover per bucket, days used

    for dt_str in hist_dates:
        snaps = by_date[dt_str]
        if len(snaps) < 4:
            continue
        # A day cut short (relay stopped before the close) reads its missing
        # tail as zero volume; see mcx_config.reached_close.
        # 2-16 Nov 2026 all end at 23:30: the relay ran pre-23:55 code.
        if not reached_close(max(s["elapsed_min"] for s in snaps), dt_str):
            incomplete_days += 1
            continue
        w, total_vol = _derive_bucket_weights(snaps, dt_str)
        if w is None:
            continue
        daily_curves.append({
            "date": dt_str,
            "total_volume_cr": round(total_vol, 1),
            "buckets": [round(x, 4) for x in w],
        })
        for i in range(7):
            all_weights[i].append(w[i])
        fv, ov = _leg_bucket_volumes(snaps, dt_str)
        fut_vol = [a + b for a, b in zip(fut_vol, fv)]
        opt_vol = [a + b for a, b in zip(opt_vol, ov)]

    n_days = len(daily_curves)

    # ── Rolling averages ──
    avg_weights = []
    std_weights = []
    for i in range(7):
        vals = all_weights[i]
        if vals:
            m = sum(vals) / len(vals)
            var = sum((v - m) ** 2 for v in vals) / len(vals)
            avg_weights.append(round(m, 4))
            std_weights.append(round(var ** 0.5, 4))
        else:
            avg_weights.append(static_weights[i])
            std_weights.append(0)

    evening_pct = round(sum(avg_weights[4:]) * 100, 1) if n_days > 0 else 67.0

    # ── Percentiles (per bucket) ──
    # None with no qualifying day: all-zero lists read as "0% in every bucket".
    percentiles = None
    if n_days:
        percentiles = {
            f"p{p}": [round(_percentiles(all_weights[i], [p])[p], 4) for i in range(7)]
            for p in (10, 25, 50, 75, 90)
        }

    # ── Today's developing curve ──
    today_data = None
    if include_today and today_snaps:
        elapsed_now = max(s["elapsed_min"] for s in today_snaps)
        # Cumulative curve (every snapshot as a point)
        cum_curve = []
        total_so_far = _interpolate_volume(today_snaps, elapsed_now)
        for s in today_snaps:
            vol = (s.get("fut_notl_cr") or 0) + (s.get("opt_prem_cr") or 0)
            cum_curve.append({
                "elapsed_min": s["elapsed_min"],
                "volume_cr": round(vol, 1),
            })

        # Partial bucket weights (only for completed buckets)
        partial_buckets = []
        for i in range(len(bucket_edges) - 1):
            edge_start = bucket_edges[i]
            edge_end = bucket_edges[i + 1]
            if total_so_far > 0 and elapsed_now >= edge_end:
                cum_end = _interpolate_volume(today_snaps, edge_end)
                cum_start = _interpolate_volume(today_snaps, edge_start)
                w = (cum_end - cum_start) / total_so_far if total_so_far > 0 else 0
                partial_buckets.append({
                    "label": labels[i],
                    "weight": round(w, 4),
                    "complete": True,
                })
            elif elapsed_now > edge_start:
                # Partially complete bucket
                cum_now = _interpolate_volume(today_snaps, elapsed_now)
                cum_start = _interpolate_volume(today_snaps, edge_start)
                partial_w = (cum_now - cum_start) / total_so_far if total_so_far > 0 else 0
                partial_buckets.append({
                    "label": labels[i],
                    "weight": round(partial_w, 4),
                    "complete": False,
                    "bucket_pct": round((elapsed_now - edge_start) / (edge_end - edge_start) * 100, 0),
                })
            else:
                partial_buckets.append({
                    "label": labels[i],
                    "weight": None,
                    "complete": False,
                })

        today_data = {
            "elapsed_min": elapsed_now,
            "total_volume_cr": round(total_so_far, 1),
            "cumulative_curve": cum_curve,
            "partial_buckets": partial_buckets,
        }

    # ── Divergence analysis (static vs actual) ──
    divergences = []
    for i in range(7):
        static_w = static_weights[i]
        actual_w = avg_weights[i]
        diff = actual_w - static_w
        divergences.append({
            "label": labels[i],
            "static": static_w,
            "actual_avg": actual_w,
            "diff": round(diff, 4),
            "diff_pct": round(diff / static_w * 100, 1) if static_w > 0 else 0,
        })

    # Adaptive EWMA weights — computed locally to avoid circular import with mcx_config
    adaptive_data = None
    if n_days >= 10:
        import math as _math
        _halflife = 10
        _lam = _math.log(2) / _halflife
        ewma_buckets = [0.0] * 7
        ewma_total_w = 0.0
        # daily_curves is newest first (hist_dates is sorted descending), so
        # the index is the age: the newest day gets weight 1.
        for age, dc in enumerate(daily_curves):
            w = _math.exp(-_lam * age)
            for b in range(7):
                ewma_buckets[b] += w * dc["buckets"][b]
            ewma_total_w += w
        ewma_wts = [b / ewma_total_w for b in ewma_buckets] if ewma_total_w > 0 else None

        if ewma_wts:
            ewma_evening_pct = round(sum(ewma_wts[4:]) * 100, 1)
            adaptive_data = {
                "halflife_days": _halflife,
                "buckets": [
                    {"label": labels[i], "weight": round(ewma_wts[i], 4)}
                    for i in range(7)
                ],
                "evening_pct": ewma_evening_pct,
                "vs_static": [
                    {"label": labels[i],
                     "diff": round(ewma_wts[i] - static_weights[i], 4),
                     "diff_pct": round((ewma_wts[i] - static_weights[i]) / static_weights[i] * 100, 1) if static_weights[i] > 0 else 0}
                    for i in range(7)
                ],
            }

    return {
        "success": True,
        "as_of": ist.strftime("%Y-%m-%d %H:%M IST"),
        "session_end": fmt_ist_minutes(session_end(today_str)),
        "session_total_min": session_total(today_str),
        "static_model": {
            "buckets": [
                {"label": labels[i], "weight": static_weights[i],
                 "start_min": today_buckets[i][0], "end_min": today_buckets[i][1]}
                for i in range(7)
            ],
        },
        "rolling_average": {
            "days_used": n_days,
            "other_season_days_excluded": len(other_season),
            "part_days_excluded": len(part_days),
            "us_holidays_excluded": len(us_holidays),
            "incomplete_days_excluded": incomplete_days,
            "buckets": [
                {"label": labels[i], "weight": avg_weights[i], "std": std_weights[i]}
                for i in range(7)
            ],
            "evening_pct": evening_pct,
        },
        "adaptive_ewma": adaptive_data,
        "bucket_shape": _turnover_shape(today_str, fut_vol, opt_vol),
        "today": today_data,
        "percentiles": percentiles,
        "divergences": divergences,
        "historical_curves": daily_curves[:7],  # last 7 days full detail
    }
