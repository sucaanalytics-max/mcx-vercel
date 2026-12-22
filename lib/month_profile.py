"""
The shape of MCX volume within a month: each session against its own month.

Every session's value (revenue, futures notional, options premium, ...) is
divided by the median of the ordinary sessions in the same calendar month. That
removes the trend and the regime (a quiet 2022 month and a busy 2026 month both
centre on 1.0), so what is left is only where in the month volume runs high or
low. Sessions are then grouped by an axis, and each group is summarised by the
mean of its per-month means, with a 95% interval across months (months are the
independent unit; days inside a month are not).

Axes:
  cal   calendar-day range: 1-5, 6-10, 11-15, 16-20, 21-25, 26-end
  wom   week of month by date: W1 = 1-7, W2 = 8-14, ... W5 = 29-31
  tdom  trading day of the month from the start (D1, D2, ...) and from the end
        (L1 = last session, L2 = the one before, ...)
  exp   trading days to an expiry (E-10 ... E0 ... E+5), from a list of dates

Pure Python (used by /api/exchange_dashboard on Vercel and by
research/month_profile.py, which adds the significance tests).
"""
from __future__ import annotations

import math
import statistics
from collections import defaultdict
from datetime import date

MIN_MONTH_SESSIONS = 12      # a month needs this many ordinary sessions to set its median

CAL_BUCKETS = ["1-5", "6-10", "11-15", "16-20", "21-25", "26-end"]
WOM_BUCKETS = ["W1", "W2", "W3", "W4", "W5"]
EXP_RANGE = (-10, 5)         # trading days before / after an expiry kept on the exp axis

# Two-sided 97.5% Student t quantiles by degrees of freedom (n - 1); 1.96 above 120.
_T975 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365,
         8: 2.306, 9: 2.262, 10: 2.228, 12: 2.179, 15: 2.131, 20: 2.086, 25: 2.060,
         30: 2.042, 40: 2.021, 60: 2.000, 120: 1.980}


def t975(df: int) -> float:
    """97.5% t quantile for df degrees of freedom (nearest tabulated df at or below)."""
    if df <= 0:
        return float("nan")
    if df > 120:
        return 1.96
    return _T975[max(k for k in _T975 if k <= df)]


def _as_date(d) -> date:
    return d if isinstance(d, date) else date.fromisoformat(str(d)[:10])


def cal_bucket(d) -> str:
    """Calendar-day range of date d."""
    day = _as_date(d).day
    return CAL_BUCKETS[min((day - 1) // 5, 5)]


def wom_bucket(d) -> str:
    """Week of the month by date (W1 = days 1-7 ... W5 = days 29-31)."""
    return WOM_BUCKETS[(_as_date(d).day - 1) // 7]


def tdom_labels(session_dates) -> dict:
    """{date: (from_start, from_end)} for every session: ("D1", "L5") means the
    first session of its month, five sessions before the month's end counting
    the last as L1. `session_dates` are all sessions that traded (part days
    and special sessions included: they still use up a day of the month)."""
    by_month = defaultdict(list)
    for d in sorted({_as_date(x) for x in session_dates}):
        by_month[(d.year, d.month)].append(d)
    out = {}
    for days in by_month.values():
        n = len(days)
        for i, d in enumerate(days):
            out[d] = (f"D{i + 1}", f"L{n - i}")
    return out


def expiry_offsets(session_dates, expiries, lo=EXP_RANGE[0], hi=EXP_RANGE[1]) -> dict:
    """{date: offset} in sessions to the nearest expiry within [lo, hi]
    (negative = before the expiry, 0 = the expiry session). An expiry that is
    not itself a session date (data gap) still anchors by its position. When two
    expiries are in range, the one with the smaller |offset| wins, ties to the
    coming one."""
    sessions = sorted({_as_date(x) for x in session_dates})
    if not sessions:
        return {}
    # an expiry outside the session list has no known position: it would anchor
    # on the first or last session and mislabel it
    exps = sorted({e for e in (_as_date(x) for x in expiries) if sessions[0] <= e <= sessions[-1]})
    import bisect
    out = {}
    exp_pos = [bisect.bisect_left(sessions, e) for e in exps]    # index of expiry (or the next session)
    for i, d in enumerate(sessions):
        best = None
        for e, p in zip(exps, exp_pos):
            off = i - p
            if lo <= off <= hi and (best is None or abs(off) < abs(best) or (abs(off) == abs(best) and off < best)):
                best = off
        if best is not None:
            out[d] = best
    return out


def exp_label(off: int) -> str:
    return "E0" if off == 0 else f"E{off:+d}"


def month_ratios(values: dict, ordinary, min_sessions=MIN_MONTH_SESSIONS, center="median") -> dict:
    """{date: value / median (or mean) of the ordinary sessions in its calendar month}.

    center="median" (the study: robust to a spike) or "mean" (the page: buckets
    then read as "% above the month's average session" and average out near 1).

    `values` maps date -> a positive number; `ordinary` is the set of dates that
    are ordinary sessions (the median is taken over them only, and only they get
    a ratio). Months with fewer than `min_sessions` ordinary sessions with a
    value (the current month, gaps) are left out."""
    ordinary = {_as_date(d) for d in ordinary}
    by_month = defaultdict(list)
    for d, v in values.items():
        d = _as_date(d)
        if d in ordinary and v is not None and v > 0:
            by_month[(d.year, d.month)].append((d, float(v)))
    out = {}
    for rows in by_month.values():
        if len(rows) < min_sessions:
            continue
        mid = statistics.median(v for _, v in rows) if center == "median" else statistics.fmean(v for _, v in rows)
        for d, v in rows:
            out[d] = v / mid
    return out


def summarise(ratios: dict, label_of, order=None) -> list[dict]:
    """One row per bucket: n days, n months, mean of the per-month means, its
    95% interval across months (t), and the median day.

    `label_of(date)` returns the bucket (or None to skip the day). Within a month
    a bucket's days are averaged first, so a month counts once per bucket."""
    per = defaultdict(lambda: defaultdict(list))      # bucket -> month -> [ratio]
    for d, r in ratios.items():
        b = label_of(d)
        if b is None:
            continue
        per[b][(d.year, d.month)].append(r)
    keys = order if order is not None else sorted(per)
    out = []
    for b in keys:
        months = per.get(b)
        if not months:
            continue
        mm = [sum(v) / len(v) for v in months.values()]
        days = [x for v in months.values() for x in v]
        n = len(mm)
        mean = sum(mm) / n
        if n >= 2:
            sd = statistics.stdev(mm)
            half = t975(n - 1) * sd / math.sqrt(n)
            lo, hi = mean - half, mean + half
        else:
            lo = hi = None
        out.append({"bucket": b, "n_days": len(days), "n_months": n,
                    "mean": round(mean, 4), "lo": None if lo is None else round(lo, 4),
                    "hi": None if hi is None else round(hi, 4),
                    "median": round(statistics.median(days), 4)})
    return out


# ─── The Seasonality page's "Within the month" panel ────────────────────────
PAGE_SINCE = "2024-09-01"    # options premium (and so true revenue) is stored from here on
PAGE_EXP_RANGE = (-5, 3)     # sessions around the crude oil options expiry shown on the page


def page_profile(rows, today, expiries=None) -> dict | None:
    """Revenue at today's fees by calendar-day range and by sessions to the
    CRUDEOIL options expiry, each session against the average ordinary session
    of its month, from PAGE_SINCE to the last complete month. For
    /api/exchange_dashboard; `rows` are mcx_daily_revenue rows with
    trading_date, fut_notl_cr and opt_prem_cr. None when under 6 months.

    Study and significance tests: research/month_profile.py,
    docs/Month_Profile_Results.md."""
    from lib.calendar import is_ordinary_session, CRUDE_OPTIONS_EXPIRIES
    from lib.mcx_config import calc_revenue
    today = _as_date(today)
    expiries = CRUDE_OPTIONS_EXPIRIES if expiries is None else expiries
    month_start = date(today.year, today.month, 1)
    vals, sessions = {}, []
    for r in rows:
        ds = r.get("trading_date") or ""
        if ds < PAGE_SINCE:
            continue
        d = date.fromisoformat(ds[:10])
        sessions.append(d)
        fut, prem = r.get("fut_notl_cr") or 0, r.get("opt_prem_cr") or 0
        if d < month_start and fut > 0 and prem > 0:
            vals[d] = calc_revenue(fut, prem)[2]
    ratios = month_ratios(vals, {d for d in vals if is_ordinary_session(d)}, center="mean")
    months = sorted({(d.year, d.month) for d in ratios})
    if len(months) < 6:
        return None
    lo, hi = PAGE_EXP_RANGE
    offs = _page_offsets(sessions, today, expiries)
    order = [exp_label(o) for o in range(lo, hi + 1)]
    upcoming = [e for e in expiries if e >= today.isoformat()]
    return {
        **_window(offs, today),
        "since": min(ratios).isoformat(), "to": max(ratios).isoformat(),
        "months": len(months), "sessions": len(ratios),
        "cal": summarise(ratios, cal_bucket, CAL_BUCKETS),
        "expiry": summarise(ratios, lambda d: exp_label(offs[d]) if d in offs else None, order),
        "today": today.isoformat(),
        "today_cal": cal_bucket(today),
        "today_expiry": exp_label(offs[today]) if today in offs else None,
        "next_expiry": upcoming[0] if upcoming else None,
    }


def _page_offsets(sessions, today, expiries) -> dict:
    """{date: sessions to the crude expiry} for the page. Today's offset counts the sessions
    still to come before the next expiry, so the calendar's coming trading days (today
    included) are added to the stored ones."""
    from datetime import timedelta
    from lib.calendar import is_trading_day
    coming = {today + timedelta(days=k) for k in range(0, 45) if is_trading_day(today + timedelta(days=k))}
    return expiry_offsets(sorted({d for d in sessions if d < today} | coming), expiries, *PAGE_EXP_RANGE)


def calendar_gap(dates, sessions, profile, today, short=10, long=45, expiries=None):
    """How far the last `short` of `dates` would sit from the last `long` (in %) if each
    session ran at the usual level for its place in the month: around a crude oil options
    expiry the expiry pattern, elsewhere the calendar-day range (page_profile's means).
    `dates` are the sessions the averages are made of; `sessions` every stored session.
    None without a profile or enough sessions. The Revenue page sets it beside the real gap."""
    from lib.calendar import CRUDE_OPTIONS_EXPIRIES
    dates = [_as_date(d) for d in dates]
    if not profile or len(dates) < long:
        return None
    offs = _page_offsets([_as_date(d) for d in sessions], _as_date(today),
                         CRUDE_OPTIONS_EXPIRIES if expiries is None else expiries)
    exp = {r["bucket"]: r["mean"] for r in profile["expiry"]}
    cal = {r["bucket"]: r["mean"] for r in profile["cal"]}
    usual = []
    for d in dates[-long:]:
        v = exp.get(exp_label(offs[d])) if d in offs else None
        usual.append(v if v is not None else cal.get(cal_bucket(d), 1.0))
    return round((statistics.fmean(usual[-short:]) / statistics.fmean(usual) - 1) * 100, 1)


def _window(offs: dict, today) -> dict:
    """The sessions of the expiry window the page labels with dates: the one that
    holds today, else the next one. {"window": [{"bucket", "date"}, ...]} in
    session order ([] when none is in reach)."""
    runs, run = [], []
    for d in sorted(offs):
        if run and offs[d] <= offs[run[-1]]:
            runs.append(run)
            run = []
        run.append(d)
    if run:
        runs.append(run)
    pick = next((r for r in runs if r[-1] >= today), None)
    return {"window": [{"bucket": exp_label(offs[d]), "date": d.isoformat()} for d in (pick or [])]}
