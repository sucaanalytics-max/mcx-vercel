"""
/api/exchange_dashboard — Exchange Breakdown Analysis

Computes daily average revenue breakdown (Futures, Options, Total, O/F Ratio)
across FY, quarterly, monthly, weekly, and day-of-week dimensions.
Mirrors the user's Excel "Exchanges Dashboard" with YoY/QoQ/MoM/WoW metrics.
"""
from lib.api_handler import JSONHandler, CACHE_INTRADAY
from datetime import date
from collections import defaultdict

from lib.mcx_config import (
    supabase_read_all, now_ist, MCX_SPECIAL_SESSIONS,
    int_param, 
)


# ─── Date helpers ───────────────────────────────────────────────────────────
# FY / quarter labels come from lib.calendar (one copy for every dashboard).
from lib.month_profile import calendar_gap, page_profile as month_profile  # noqa: E402
from lib.calendar import (  # noqa: E402
    fy_label as _fy_label, quarter_label, prev_quarter as _prev_quarter,
    yoy_quarter as _yoy_quarter,
)


def _quarter_key(d):
    """Return (quarter_label, fy_label) for a date."""
    return quarter_label(d), _fy_label(d)


def _fy_start(fy_label):
    """Return start date for a FY label like 'FY26'."""
    yy = int(fy_label[2:])
    return date(2000 + yy - 1, 4, 1)


def _quarter_num(label):
    """Extract quarter number from label like 'Q4 FY26' -> 4."""
    return int(label[1])


def _month_key(d):
    """Return month key like 'FY 2026 March'."""
    fy = _fy_label(d)
    return f"{fy} {d.strftime('%B')}"


# ─── Aggregation helpers ────────────────────────────────────────────────────

def _avg(values):
    """Safe average."""
    if not values:
        return 0
    return sum(values) / len(values)


def _pct_change(current, previous):
    """Percentage change, None if previous is 0."""
    if not previous or previous == 0:
        return None
    return round((current - previous) / abs(previous) * 100, 0)


def _group_stats(rows):
    """Compute avg fut/opt/total and O/F from a list of row dicts."""
    if not rows:
        return None
    fut = [r["fut"] for r in rows if r["fut"] is not None]
    opt = [r["opt"] for r in rows if r["opt"] is not None]
    total = [r["total"] for r in rows if r["total"] is not None]
    avg_f = round(_avg(fut), 2) if fut else 0
    avg_o = round(_avg(opt), 2) if opt else 0
    avg_t = round(_avg(total), 2) if total else 0
    of_ratio = round(avg_o / avg_f, 2) if avg_f > 0 else None
    return {
        "avg_fut": avg_f, "avg_opt": avg_o, "avg_total": avg_t,
        "of_ratio": of_ratio, "trading_days": len(rows),
    }


# ─── Main computation ──────────────────────────────────────────────────────

def generate_exchange_dashboard(today=None):
    if today is None:
        today = now_ist().date()

    # Fetch ALL daily revenue rows using paginated reader (no 1000-row limit)
    rows = supabase_read_all(
        "mcx_daily_revenue",
        "?select=trading_date,fut_rev_cr,opt_rev_cr,total_rev_cr,fut_notl_cr,opt_prem_cr"
        "&order=trading_date.asc",
        max_rows=5000,
        newest_first=True,   # a cap drops the oldest days, never the latest
    )

    # Parse and normalize
    data = []
    for r in rows:
        if (r.get("trading_date") or "") < "2020-01-01":
            continue
        try:
            d = date.fromisoformat(r["trading_date"])
        except (ValueError, TypeError):
            continue
        fut = r.get("fut_rev_cr") or 0
        opt = r.get("opt_rev_cr") or 0
        total = fut + opt  # Exclude nontx for FUTURE+OPTION=TOTAL
        if total <= 0:
            continue
        data.append({
            "date": d, "dow": d.weekday(),  # 0=Mon, 4=Fri
            "fut": round(fut, 4), "opt": round(opt, 4), "total": round(total, 4),
        })

    # A special session (the ~1-hour Muhurat, e.g. Rs 0.35 Cr on Sun 8 Nov 2026)
    # keeps its bar in the daily trend but is not a trading day for any average:
    # counted as one, it pulled the 10-day average ~8% low and disagreed with the
    # Today page (lib/home_view.py excludes it the same way). Every statistic
    # below is a per-day average, so excluding it changes no total.
    all_days = data
    data = [r for r in all_days if r["date"].isoformat() not in MCX_SPECIAL_SESSIONS]

    if not data:
        return {"success": False, "error": "No data available"}

    # ── 1. FY Summary ─────────────────────────────────────────────────────
    fy_groups = defaultdict(list)
    for r in data:
        fy_groups[_fy_label(r["date"])].append(r)

    current_fy = _fy_label(today)
    fy_order = sorted(fy_groups.keys(), key=lambda f: int(f[2:]), reverse=True)

    fy_stats = {}
    for fy in fy_order:
        fy_stats[fy] = _group_stats(fy_groups[fy])

    fy_summary = []
    for fy in fy_order:
        s = fy_stats[fy]
        if not s:
            continue
        yy = int(fy[2:])
        prev_fy = f"FY{str(yy - 1).zfill(2)}"
        prev = fy_stats.get(prev_fy)
        entry = {**s, "fy": fy}
        if prev:
            entry["yoy_fut"] = _pct_change(s["avg_fut"], prev["avg_fut"])
            entry["yoy_opt"] = _pct_change(s["avg_opt"], prev["avg_opt"])
            entry["yoy_total"] = _pct_change(s["avg_total"], prev["avg_total"])
            entry["yoy_of"] = _pct_change(s["of_ratio"], prev["of_ratio"]) if s["of_ratio"] and prev.get("of_ratio") else None
        fy_summary.append(entry)

    # ── 2. Quarterly ──────────────────────────────────────────────────────
    q_groups = defaultdict(list)
    for r in data:
        ql, _ = _quarter_key(r["date"])
        q_groups[ql].append(r)

    # Sort quarters by start date (most recent first)
    def _q_sort_key(ql):
        qn = _quarter_num(ql)
        yy = int(ql.split("FY")[1])
        return yy * 10 + qn

    q_order = sorted(q_groups.keys(), key=_q_sort_key, reverse=True)

    q_stats = {}
    for q in q_order:
        q_stats[q] = _group_stats(q_groups[q])

    quarterly = []
    for q in q_order:  # All quarters (client slices via range chips)
        s = q_stats[q]
        if not s:
            continue
        entry = {**s, "quarter": q}
        # QoQ
        pq = _prev_quarter(q)
        prev_q = q_stats.get(pq)
        if prev_q:
            entry["qoq_fut"] = _pct_change(s["avg_fut"], prev_q["avg_fut"])
            entry["qoq_opt"] = _pct_change(s["avg_opt"], prev_q["avg_opt"])
            entry["qoq_total"] = _pct_change(s["avg_total"], prev_q["avg_total"])
            entry["qoq_of"] = _pct_change(s["of_ratio"], prev_q["of_ratio"]) if s["of_ratio"] and prev_q.get("of_ratio") else None
        # YoY
        yq = _yoy_quarter(q)
        yoy_q = q_stats.get(yq)
        if yoy_q:
            entry["yoy_fut"] = _pct_change(s["avg_fut"], yoy_q["avg_fut"])
            entry["yoy_opt"] = _pct_change(s["avg_opt"], yoy_q["avg_opt"])
            entry["yoy_total"] = _pct_change(s["avg_total"], yoy_q["avg_total"])
            entry["yoy_of"] = _pct_change(s["of_ratio"], yoy_q["of_ratio"]) if s["of_ratio"] and yoy_q.get("of_ratio") else None
        quarterly.append(entry)

    # ── 3. Monthly ────────────────────────────────────────────────────────
    m_groups = defaultdict(list)
    for r in data:
        mk = (r["date"].year, r["date"].month)
        m_groups[mk].append(r)

    m_order = sorted(m_groups.keys(), reverse=True)

    m_stats = {}
    for mk in m_order:
        m_stats[mk] = _group_stats(m_groups[mk])

    # 6-month rolling average
    recent_6m = m_order[:6]
    all_6m_rows = []
    for mk in recent_6m:
        all_6m_rows.extend(m_groups[mk])
    avg_6m = _group_stats(all_6m_rows)

    monthly = []
    for i, mk in enumerate(m_order):  # All months (client slices via range chips)
        s = m_stats[mk]
        if not s:
            continue
        d = date(mk[0], mk[1], 1)
        fy = _fy_label(d)
        label = f"{fy} {d.strftime('%B')}"
        entry = {**s, "label": label, "year": mk[0], "month": mk[1]}
        # MoM
        if i + 1 < len(m_order):
            prev_mk = m_order[i + 1]
            prev_s = m_stats.get(prev_mk)
            if prev_s:
                entry["mom_fut"] = _pct_change(s["avg_fut"], prev_s["avg_fut"])
                entry["mom_opt"] = _pct_change(s["avg_opt"], prev_s["avg_opt"])
                entry["mom_total"] = _pct_change(s["avg_total"], prev_s["avg_total"])
                entry["mom_of"] = _pct_change(s["of_ratio"], prev_s["of_ratio"]) if s["of_ratio"] and prev_s.get("of_ratio") else None
        # Mo6M
        if avg_6m:
            entry["mo6m_fut"] = _pct_change(s["avg_fut"], avg_6m["avg_fut"])
            entry["mo6m_opt"] = _pct_change(s["avg_opt"], avg_6m["avg_opt"])
            entry["mo6m_total"] = _pct_change(s["avg_total"], avg_6m["avg_total"])
            entry["mo6m_of"] = _pct_change(s["of_ratio"], avg_6m["of_ratio"]) if s["of_ratio"] and avg_6m.get("of_ratio") else None
        monthly.append(entry)

    # Add 6M average row
    if avg_6m:
        monthly.append({**avg_6m, "label": "Avg Of Last 6 Months", "is_average": True})

    # ── 4. Weekly ─────────────────────────────────────────────────────────
    last_50 = data[-50:] if len(data) >= 50 else data
    last_10 = data[-10:] if len(data) >= 10 else data
    prev_5 = data[-10:-5] if len(data) >= 10 else []
    last_5 = data[-5:] if len(data) >= 5 else data

    # 10-week average (last 50 days in blocks of 5)
    week_blocks = []
    for i in range(0, min(50, len(data)), 5):
        block = data[-(50 - i):-(50 - i - 5)] if 50 - i - 5 > 0 else data[-(50 - i):]
        if len(block) == 5:
            week_blocks.append(_group_stats(block))

    avg_10w = None
    if week_blocks:
        avg_10w = {
            "avg_fut": round(_avg([w["avg_fut"] for w in week_blocks]), 2),
            "avg_opt": round(_avg([w["avg_opt"] for w in week_blocks]), 2),
            "avg_total": round(_avg([w["avg_total"] for w in week_blocks]), 2),
            "of_ratio": round(_avg([w["of_ratio"] for w in week_blocks if w["of_ratio"]]), 2),
        }

    s_last5 = _group_stats(last_5)
    s_prev5 = _group_stats(prev_5)
    s_last50 = _group_stats(last_50)

    weekly = []
    if s_last5:
        entry = {**s_last5, "label": "Last 5 Trading Days"}
        if s_prev5:
            entry["wow_fut"] = _pct_change(s_last5["avg_fut"], s_prev5["avg_fut"])
            entry["wow_opt"] = _pct_change(s_last5["avg_opt"], s_prev5["avg_opt"])
            entry["wow_total"] = _pct_change(s_last5["avg_total"], s_prev5["avg_total"])
            entry["wow_of"] = _pct_change(s_last5["of_ratio"], s_prev5["of_ratio"]) if s_last5["of_ratio"] and s_prev5.get("of_ratio") else None
        if avg_10w:
            entry["wo10w_fut"] = _pct_change(s_last5["avg_fut"], avg_10w["avg_fut"])
            entry["wo10w_opt"] = _pct_change(s_last5["avg_opt"], avg_10w["avg_opt"])
            entry["wo10w_total"] = _pct_change(s_last5["avg_total"], avg_10w["avg_total"])
            entry["wo10w_of"] = _pct_change(s_last5["of_ratio"], avg_10w["of_ratio"]) if s_last5["of_ratio"] and avg_10w.get("of_ratio") else None
        weekly.append(entry)
    if s_prev5:
        weekly.append({**s_prev5, "label": "Previous 5 Trading Days"})
    if s_last50:
        weekly.append({**s_last50, "label": "Last 50 Trading Days"})

    # ── 4b. Trailing averages (last N trading days vs the prior N) ───────
    trailing = []
    for n in (5, 10, 20, 30):
        cur = _group_stats(data[-n:]) if len(data) >= n else None
        if not cur:
            continue
        entry = {**cur, "label": f"Last {n} Trading Days"}
        prev = _group_stats(data[-2 * n:-n]) if len(data) >= 2 * n else None
        if prev:
            entry["chg_fut"] = _pct_change(cur["avg_fut"], prev["avg_fut"])
            entry["chg_opt"] = _pct_change(cur["avg_opt"], prev["avg_opt"])
            entry["chg_total"] = _pct_change(cur["avg_total"], prev["avg_total"])
            entry["chg_of"] = _pct_change(cur["of_ratio"], prev["of_ratio"]) if cur["of_ratio"] and prev.get("of_ratio") else None
        trailing.append(entry)

    # ── 5. Day-of-Week ────────────────────────────────────────────────────
    dow_names = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"]
    dow_groups = defaultdict(list)
    for r in data:
        if r["dow"] <= 4:
            dow_groups[r["dow"]].append(r)

    day_of_week = []
    for dow in range(5):
        rows_for_dow = dow_groups[dow]
        if not rows_for_dow:
            continue
        latest = rows_for_dow[-1]
        avg_3 = _group_stats(rows_for_dow[-3:]) if len(rows_for_dow) >= 3 else None
        avg_10 = _group_stats(rows_for_dow[-10:]) if len(rows_for_dow) >= 10 else None

        entry = {
            "day": dow_names[dow],
            "latest_fut": latest["fut"], "latest_opt": latest["opt"], "latest_total": latest["total"],
            "latest_of": round(latest["opt"] / latest["fut"], 2) if latest["fut"] > 0 else None,
            "latest_date": latest["date"].isoformat(),
        }
        if avg_3:
            entry["avg3_fut"] = avg_3["avg_fut"]
            entry["avg3_opt"] = avg_3["avg_opt"]
            entry["avg3_total"] = avg_3["avg_total"]
            entry["avg3_of"] = avg_3["of_ratio"]
            entry["var3_total"] = _pct_change(latest["total"], avg_3["avg_total"])
        if avg_10:
            entry["avg10_fut"] = avg_10["avg_fut"]
            entry["avg10_opt"] = avg_10["avg_opt"]
            entry["avg10_total"] = avg_10["avg_total"]
            entry["avg10_of"] = avg_10["of_ratio"]
            entry["var10_total"] = _pct_change(latest["total"], avg_10["avg_total"])
        day_of_week.append(entry)

    # ── 6. Quarter × Day-of-Week ──────────────────────────────────────────
    q_dow_groups = defaultdict(lambda: defaultdict(list))
    for r in data:
        if r["dow"] <= 4:
            ql, _ = _quarter_key(r["date"])
            q_dow_groups[ql][r["dow"]].append(r)

    current_q = _quarter_key(today)[0]
    prev_q_label = _prev_quarter(current_q)
    yoy_q_label = _yoy_quarter(current_q)

    quarter_dow = []
    for dow in range(5):
        entry = {"day": dow_names[dow]}
        for q_label, key_prefix in [(current_q, "cur"), (prev_q_label, "prev"), (yoy_q_label, "yoy")]:
            rows_q = q_dow_groups.get(q_label, {}).get(dow, [])
            stats = _group_stats(rows_q)
            if stats:
                entry[f"{key_prefix}_q"] = q_label
                entry[f"{key_prefix}_fut"] = stats["avg_fut"]
                entry[f"{key_prefix}_opt"] = stats["avg_opt"]
                entry[f"{key_prefix}_total"] = stats["avg_total"]
                entry[f"{key_prefix}_of"] = stats["of_ratio"]
        # QoQ and YoY for total
        if entry.get("cur_total") and entry.get("prev_total"):
            entry["qoq_total"] = _pct_change(entry["cur_total"], entry["prev_total"])
        if entry.get("cur_total") and entry.get("yoy_total"):
            entry["yoy_total_pct"] = _pct_change(entry["cur_total"], entry["yoy_total"])
        quarter_dow.append(entry)

    # ── 7. Daily Trend (full history; client slices via range chips) ─────
    daily_trend = []
    for r in all_days:
        iso = r["date"].isoformat()
        daily_trend.append({
            "date": iso,
            "fut": r["fut"], "opt": r["opt"], "total": r["total"],
            **({"special": MCX_SPECIAL_SESSIONS[iso]} if iso in MCX_SPECIAL_SESSIONS else {}),
        })

    # ── 8. Latest day + 45d MA for hero KPI ────────────────────────────
    latest = data[-1]
    latest_day = {
        "date": latest["date"].isoformat(),
        "fut": latest["fut"], "opt": latest["opt"], "total": latest["total"],
        "of_ratio": round(latest["opt"] / latest["fut"], 2) if latest["fut"] > 0 else None,
    }
    last_45 = data[-45:] if len(data) >= 45 else data
    avg_45d = _group_stats(last_45)

    profile = month_profile(rows, today)
    return {
        "success": True,
        "as_of": now_ist().strftime("%Y-%m-%d %H:%M IST"),
        "current_fy": current_fy,
        "current_quarter": current_q,
        "latest_day": latest_day,
        "avg_45d": avg_45d,
        "fy_summary": fy_summary,
        "quarterly": quarterly,
        "monthly": monthly,
        "weekly": weekly,
        "trailing": trailing,
        "day_of_week": day_of_week,
        "quarter_dow": quarter_dow,
        "daily_trend": daily_trend,
        # Seasonality's "Within the month": revenue by calendar-day range and by
        # sessions to the crude oil options expiry (lib/month_profile.py)
        "month_profile": profile,
        # Revenue's "Is it still growing?": where the month's usual pattern alone would put
        # the last 10 sessions against the last 45, in %
        "calendar_10v45": calendar_gap([r["date"] for r in data], [r["date"] for r in all_days], profile, today),
    }


# ─── ?fields=page: what Revenue › Trends and Seasonality read ──────────────
# Both pages share one fetch (revenue.js loadEx), so one projection serves both.
# Per section, the keys the page reads (revenue.js periodRows, trendsLede,
# renderTrends, seasonLede, renderSeason, renderMonth); the rest are dropped.
_BASE = ("trading_days", "avg_fut", "avg_opt", "avg_total")
PAGE_KEYS = {
    "fy_summary": ("fy", *_BASE, "yoy_total"),
    "quarterly": ("quarter", *_BASE, "qoq_total", "yoy_total", "yoy_fut", "yoy_opt"),
    "monthly": ("label", "year", "month", "is_average", *_BASE, "mom_total", "mo6m_total"),
    "weekly": ("label", *_BASE, "wow_total", "wo10w_total"),
    "trailing": ("label", *_BASE, "chg_total"),
    "day_of_week": ("day", "latest_total", "latest_date", "avg3_total", "var3_total",
                    "avg10_total", "avg10_opt", "var10_total"),
    "quarter_dow": ("day", "cur_q", "cur_fut", "cur_opt", "cur_total", "prev_q", "prev_total",
                    "yoy_q", "yoy_total", "qoq_total", "yoy_total_pct"),
}


def page_fields(payload):
    """The part of the payload Trends and Seasonality read: about half the full
    payload's bytes. Served at ?fields=page; the full payload stays the default.
    Every value is the full payload's, untouched. The one change of shape:
    daily_trend (two thirds of the bytes, every session since 2022) goes out by
    column as daily_cols {date, fut, opt, total: [...], special: {date: label}},
    which revenue.js expandDaily turns back into the same rows."""
    if not payload.get("success"):
        return payload
    out = {k: payload.get(k) for k in ("success", "current_fy", "current_quarter", "month_profile", "calendar_10v45")}
    out["latest_day"] = {"date": (payload.get("latest_day") or {}).get("date")}
    out["avg_45d"] = {"avg_total": (payload.get("avg_45d") or {}).get("avg_total")}
    for sec, keys in PAGE_KEYS.items():
        out[sec] = [{k: r[k] for k in keys if k in r} for r in payload.get(sec) or []]
    dt = payload.get("daily_trend") or []
    out["daily_cols"] = {**{k: [r[k] for r in dt] for k in ("date", "fut", "opt", "total")},
                         "special": {r["date"]: r["special"] for r in dt if "special" in r}}
    return out


# ─── Vercel handler ────────────────────────────────────────────────────────

class handler(JSONHandler):
    def do_GET(self):
        try:
            from urllib.parse import urlparse, parse_qs
            qs = parse_qs(urlparse(self.path).query)
            view = qs.get("view", [None])[0]

            cache = CACHE_INTRADAY
            if view == "intraday_curve":
                from lib.intraday_curves import generate_intraday_curves
                result = generate_intraday_curves(days=int_param(qs, "days", 30, 5, 90))
            elif view == "home":
                # Today page: completed days, six averages, measured projection error.
                # Changes once a day (after the close), so the CDN can hold it longer.
                from lib.home_view import generate_home
                result = generate_home()
                cache = "public, max-age=60, s-maxage=600, stale-while-revalidate=1800"
            else:
                result = generate_exchange_dashboard()
                if qs.get("fields", [None])[0] == "page":
                    result = page_fields(result)

            self.send_json(result, cache=cache)
        except Exception as e:
            self.send_error_json(e)

