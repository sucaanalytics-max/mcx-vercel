"""
/api/quarterly — Quarterly PAT Predictor

Predicts current quarter's PAT by aggregating actual daily revenue,
projecting remaining days, and applying an expense regression model
fitted on MCX's reported quarters.

The daily table holds F&O transaction revenue only, 87-92% of reported revenue
from operations. The expense model and the PAT model are fitted on reported
revenue, so the model's projection adds estimated non-F&O revenue (the previous
quarter's non-F&O share of F&O revenue): `non_fo`. `current_quarter` keeps the
F&O-only figures, which a walk-forward test found 10.2% low on average (Q4 FY25-Q1
FY27), against +2.1% for the non-F&O basis.

The ranges are measured, not assumed: `runrate_backtest` re-runs this projection
for every past quarter with actual daily rows, as of the morning after 0, 25, 50,
75 and 100% of its sessions, from the first-printed daily rows up to that day and
the quarters reported by then, and compares it with what the quarter turned out to
be. A range is the 10th-90th percentile of those errors at the current completion
(linear between the measured points): projection ÷ (1 + q90) to projection ÷ (1 + q10).
research/quarterly_runrate_backtest.py prints the error table.

Returns:
  - Historical quarterly P&L (reported actuals)
  - Current quarter projection: F&O only (`current_quarter`) and including non-F&O (`non_fo`)
  - Full-year projection: reported quarters + the current quarter including non-F&O
  - Expense and PAT model parameters, the walk-forward backtest of both bases at the
    quarter's actual F&O revenue (`backtest`) and the run-rate backtest (`runrate_backtest`)
"""
from lib.api_handler import JSONHandler
from datetime import date, datetime, timedelta

from lib.mcx_config import (
    DILUTED_SHARES_CR, SESSION_START,
    is_trading_day, supabase_read, supabase_read_all, now_ist,
    session_shape, session_weight, SESSION_CLOSED, is_ordinary_session,
    FINAL_ROW_SOURCES,
)
from lib.revenue_pit import SCALED_END
try:
    from lib.mcx_config import session_end      # seasonal close: 23:55 in US winter
except ImportError:                             # older lib: fixed 23:30 close
    from lib.mcx_config import SESSION_END

    def session_end(d=None):
        return SESSION_END


# ─── Quarterly Actuals (from Screener.in, validated) ─────────────────────────
# other_income_cr and depreciation_cr (Screener consolidated, from Q2 FY25) feed the
# trailing-four-quarter valuation constants in lib/mcx_config.py (VALUATION_TTM_QUARTERS):
# add both with every new quarter, then refresh those constants (the quarterly-updater
# checklist; scripts/test_valuation_constants.py fails until they match).
QUARTERLY_ACTUALS = [
    {"quarter": "Q4 FY24", "label": "Mar 2024", "fy": "FY24", "q_num": 4,
     "start": "2024-01-01", "end": "2024-03-31",
     "revenue_cr": 181, "expenses_cr": 79, "pat_cr": 88},
    {"quarter": "Q1 FY25", "label": "Jun 2024", "fy": "FY25", "q_num": 1,
     "start": "2024-04-01", "end": "2024-06-30",
     "revenue_cr": 234, "expenses_cr": 102, "pat_cr": 111},
    {"quarter": "Q2 FY25", "label": "Sep 2024", "fy": "FY25", "q_num": 2,
     "start": "2024-07-01", "end": "2024-09-30",
     "revenue_cr": 286, "expenses_cr": 106, "pat_cr": 154,
     "other_income_cr": 26, "depreciation_cr": 14},
    {"quarter": "Q3 FY25", "label": "Dec 2024", "fy": "FY25", "q_num": 3,
     "start": "2024-10-01", "end": "2024-12-31",
     "revenue_cr": 301, "expenses_cr": 108, "pat_cr": 160,
     "other_income_cr": 24, "depreciation_cr": 15},
    {"quarter": "Q4 FY25", "label": "Mar 2025", "fy": "FY25", "q_num": 4,
     "start": "2025-01-01", "end": "2025-03-31",
     "revenue_cr": 291, "expenses_cr": 131, "pat_cr": 135,
     "other_income_cr": 30, "depreciation_cr": 22},
    {"quarter": "Q1 FY26", "label": "Jun 2025", "fy": "FY26", "q_num": 1,
     "start": "2025-04-01", "end": "2025-06-30",
     "revenue_cr": 373, "expenses_cr": 132, "pat_cr": 203,
     "other_income_cr": 33, "depreciation_cr": 17},
    {"quarter": "Q2 FY26", "label": "Sep 2025", "fy": "FY26", "q_num": 2,
     "start": "2025-07-01", "end": "2025-09-30",
     "revenue_cr": 374, "expenses_cr": 132, "pat_cr": 197,
     "other_income_cr": 27, "depreciation_cr": 20},
    {"quarter": "Q3 FY26", "label": "Dec 2025", "fy": "FY26", "q_num": 3,
     "start": "2025-10-01", "end": "2025-12-31",
     "revenue_cr": 666, "expenses_cr": 172, "pat_cr": 401,
     "other_income_cr": 31, "depreciation_cr": 22},
    # Q4 FY26 reported May 2026 (Screener.in consolidated; triple-corroborated
    # with Business Standard + MarketsMojo). Revenue +205% YoY, PAT +291% YoY.
    {"quarter": "Q4 FY26", "label": "Mar 2026", "fy": "FY26", "q_num": 4,
     "start": "2026-01-01", "end": "2026-03-31",
     "revenue_cr": 889, "expenses_cr": 224, "pat_cr": 530,
     "other_income_cr": 36, "depreciation_cr": 19},
    # Q1 FY27 reported 04 Aug 2026 (Screener.in consolidated; corroborated with
    # Business Standard/Capital Market, Trendlyne, MarketsMojo and the filing via
    # ScanX — all six agree exactly). Revenue +88% YoY, PAT +103% YoY.
    # revenue_cr is revenue from OPERATIONS (702), not total income (751.79).
    # expenses_cr uses the same Screener basis as the rows above, i.e. EXCLUDING
    # depreciation: filed total expenses 228.88 = 208.02 + 20.86 depreciation.
    # pat_cr is CONSOLIDATED (413.44); standalone was 327.32 — the ~86 Cr gap is
    # the clearing-corporation subsidiary. No exceptional/extraordinary items.
    {"quarter": "Q1 FY27", "label": "Jun 2026", "fy": "FY27", "q_num": 1,
     "start": "2026-04-01", "end": "2026-06-30",
     "revenue_cr": 702, "expenses_cr": 208, "pat_cr": 413,
     "other_income_cr": 50, "depreciation_cr": 21, "reported": "2026-08-04"},
    # Q2 FY27 reported 03 Nov 2026 (Screener.in consolidated; revenue and PAT
    # corroborated with Business Standard, Kotak Neo, Angel One, Multibagg and
    # Investywise, citing the BSE filing). Revenue +114% YoY, PAT +130% YoY.
    # revenue_cr is revenue from OPERATIONS (799.66), not total income (851.28).
    # expenses_cr is Screener's figure, EXCLUDING depreciation (~23): filed total
    # expenses were 211.36. pat_cr is CONSOLIDATED (454.57); standalone was 405.35.
    # Tax was ~185 Cr (~29% effective vs ~21% in Q1), so PAT grew less than PBT.
    {"quarter": "Q2 FY27", "label": "Sep 2026", "fy": "FY27", "q_num": 2,
     "start": "2026-07-01", "end": "2026-09-30",
     "revenue_cr": 800, "expenses_cr": 189, "pat_cr": 455,
     "other_income_cr": 52, "depreciation_cr": 23, "reported": "2026-11-03"},
]

# "reported" is the date a quarter's results were published, where known. The run-rate
# backtest uses a quarter only from that date; without one, from SEBI's deadline (45 days
# after the quarter, 60 for Q4), which is never before the results were public.
RESULTS_DEADLINE_DAYS = {1: 45, 2: 45, 3: 45, 4: 60}

# Q4 (Jan-Mar, the financial year's end) adds 15 Cr to the expense model. Its origin was not
# recorded: it came with the first version of this page (10 Mar 2026, 8 quarters). Checked
# 8 Dec 2026 (research/quarterly_runrate_backtest.py): walk-forward, without it the model
# under-projects Q4 expenses by 23 Cr (Q4 FY25) and 6 Cr (Q4 FY26), mean 14.6, and with it
# both quarters' PAT miss is 12-13 Cr smaller; in-sample on all 11 quarters the three Q4
# residuals are -13, +19 and +2 Cr (Q4 FY24 is the exception). Weak (two testable quarters)
# but it points the right way, so it stays; the measured range carries its error.
Q4_EXPENSE_ADJ_CR = 15

# Non-F&O revenue (the gap between reported revenue and the F&O daily sum) is estimated
# from the previous quarter's share of F&O revenue. A share outside this range, or a
# quarter with under 90% of its sessions in the daily table, points to bad data.
NON_FO_SHARE_MAX = 0.20
MIN_SESSION_COVERAGE = 0.9
BACKTEST_QUARTERS = 5

# Run-rate backtest: completion points (share of the quarter's sessions done), the
# percentiles that bound the range, and the fewest quarters a point needs to be used.
BAND_POINTS = (0.0, 0.25, 0.5, 0.75, 1.0)
BAND_PCTS = (0.10, 0.90)
BAND_MIN_QUARTERS = 4
# Daily rows before this date are modelled from the quarter's reported revenue
# (lib/revenue_pit.py), so they say nothing about the run-rate or the non-F&O share.
ACTUAL_DAILY_FROM = SCALED_END


# ─── Helpers ─────────────────────────────────────────────────────────────────

_is_trading_day = is_trading_day     # lib.calendar (was a local copy)


def _rate_day(trading_date):
    """A session that sets the full-day run-rate: an ordinary session, not a
    special session (Muhurat), a part day or a US market holiday. Those count
    as revenue but would drag the rate for every remaining full session; the
    remaining ones are weighted instead (session_weight)."""
    return is_ordinary_session(trading_date)


def _classify_days(q_start, q_end, now, rows):
    """Split the quarter's sessions into completed rows and remaining days.

    A session is completed if it is before today and has a row, or it is today
    and has a final row (FINAL_ROW_SOURCES, after the close). Every other
    scheduled session counts as remaining: today until its final row lands,
    future days, and past days with no row (returned as missing). A row on a
    day the holiday calendar doesn't list as a session (e.g. a Sunday budget
    session) counts as completed. So elapsed + remaining always equals the total.

    Returns (completed_rows, remaining, missing_dates, today_status,
    remaining_weight): remaining_weight counts each remaining part-day or
    US-holiday session at its expected share of a full day's revenue
    (session_weight).
    """
    today = now.date()
    now_min = now.hour * 60 + now.minute
    # The day's real hours: on a part-day session it opens at 17:00 or closes
    # at 17:00, so "final" and "live" follow those, not 09:00-23:55.
    shape = session_shape(today)
    if shape["type"] == SESSION_CLOSED:
        open_min, close = SESSION_START, session_end(today)
    else:
        open_min, close = shape["start"], shape["end"]
    by_date = {r["trading_date"]: r for r in rows}
    today_row = by_date.get(today.strftime("%Y-%m-%d"))
    today_final = (bool(today_row) and today_row.get("source") in FINAL_ROW_SOURCES
                   and now_min >= close)

    completed, missing, remaining, remaining_weight = [], [], 0, 0.0
    d = q_start
    while d <= q_end:
        iso = d.strftime("%Y-%m-%d")
        row = by_date.get(iso)
        done = bool(row) and (d < today or (d == today and today_final))
        if done:
            completed.append(row)
        elif _is_trading_day(d) and d >= today:
            remaining += 1
            remaining_weight += session_weight(d)
        elif _is_trading_day(d):
            missing.append(iso)
            remaining += 1
            remaining_weight += session_weight(d)
        d += timedelta(days=1)

    if today_final:
        today_status = "final"
    elif not _is_trading_day(today):
        today_status = "no_session"
    elif now_min < open_min:
        today_status = "pre_open"
    elif now_min < close:
        today_status = "live"
    else:
        today_status = "closed_awaiting_eod"
    return completed, remaining, missing, today_status, remaining_weight


def _get_quarter_bounds(d):
    """Return (q_label, q_num, fy, start_date, end_date) for MCX fiscal quarter.
    FY runs Apr-Mar: Q1=Apr-Jun, Q2=Jul-Sep, Q3=Oct-Dec, Q4=Jan-Mar."""
    m, y = d.month, d.year
    if m <= 3:
        return f"Q4 FY{str(y)[-2:]}", 4, f"FY{str(y)[-2:]}", date(y, 1, 1), date(y, 3, 31)
    elif m <= 6:
        return f"Q1 FY{str(y+1)[-2:]}", 1, f"FY{str(y+1)[-2:]}", date(y, 4, 1), date(y, 6, 30)
    elif m <= 9:
        return f"Q2 FY{str(y+1)[-2:]}", 2, f"FY{str(y+1)[-2:]}", date(y, 7, 1), date(y, 9, 30)
    else:
        return f"Q3 FY{str(y+1)[-2:]}", 3, f"FY{str(y+1)[-2:]}", date(y, 10, 1), date(y, 12, 31)


def _expected_sessions(a):
    d, end, n = date.fromisoformat(a["start"]), date.fromisoformat(a["end"]), 0
    while d <= end:
        n += _is_trading_day(d)
        d += timedelta(days=1)
    return n


def _fo_by_quarter(rows, actuals=None):
    """F&O revenue summed per reported quarter, with its non-F&O share when the data is sound:
    nearly every session present, actual (not modelled) daily rows, and a share of 0-20%."""
    out = {}
    for a in (QUARTERLY_ACTUALS if actuals is None else actuals):
        rs = [r for r in rows if a["start"] <= r["trading_date"] <= a["end"]]
        fo = sum(r["total_rev_cr"] for r in rs)
        complete = len(rs) >= MIN_SESSION_COVERAGE * _expected_sessions(a)
        share = (a["revenue_cr"] - fo) / fo if fo > 0 else None
        ok = (complete and share is not None and 0 <= share <= NON_FO_SHARE_MAX
              and a["start"] >= ACTUAL_DAILY_FROM)
        out[a["quarter"]] = {"fo_cr": round(fo, 2), "sessions": len(rs), "complete": complete,
                             "share": round(share, 4) if ok else None}
    return out


def _pat_model(rev, alpha, beta, pat_fit, q_num):
    """(expenses, PAT) at revenue `rev`: expenses = alpha + beta·rev (+ Q4), at least 80;
    PAT = c + m·(rev − expenses) with pat_fit = (c, m)."""
    exp = max(alpha + beta * rev + (Q4_EXPENSE_ADJ_CR if q_num == 4 else 0), 80)
    return exp, pat_fit[0] + pat_fit[1] * (rev - exp)


def _backtest(fo, actuals=None):
    """Walk-forward test of both revenue bases on the last reported quarters: for each quarter,
    the expense model, PAT model and non-F&O share come only from the quarters before it."""
    acts = QUARTERLY_ACTUALS if actuals is None else actuals
    rows, excluded = [], []
    for k in range(4, len(acts)):
        a, prev = acts[k], acts[k - 1]
        f, fp = fo[a["quarter"]], fo[prev["quarter"]]
        if not f["complete"] or f["fo_cr"] > a["revenue_cr"]:
            excluded.append({"quarter": a["quarter"], "reason": "F&O daily sum incomplete or above reported revenue"})
            continue
        if fp["share"] is None:
            excluded.append({"quarter": a["quarter"], "reason": f"no sound non-F&O share for {prev['quarter']}"})
            continue
        alpha, beta, _ = _fit_expense_model(acts[:k])
        pat_fit = _fit_pat_model(acts[:k])
        _, pat_fo = _pat_model(f["fo_cr"], alpha, beta, pat_fit, a["q_num"])
        _, pat_all = _pat_model(f["fo_cr"] * (1 + fp["share"]), alpha, beta, pat_fit, a["q_num"])
        rows.append({"quarter": a["quarter"], "fo_revenue_cr": f["fo_cr"], "reported_revenue_cr": a["revenue_cr"],
                     "non_fo_cr": round(a["revenue_cr"] - f["fo_cr"], 1), "share_used": fp["share"],
                     "reported_pat_cr": a["pat_cr"], "pat_fo_cr": round(pat_fo, 1), "pat_all_cr": round(pat_all, 1),
                     "miss_fo_cr": round(pat_fo - a["pat_cr"], 1), "miss_all_cr": round(pat_all - a["pat_cr"], 1)})
    rows = rows[-BACKTEST_QUARTERS:]
    mean = lambda xs: round(sum(xs) / len(xs), 1) if xs else None
    return {
        "method": "walk-forward: expense model, PAT model and non-F&O share from earlier quarters only",
        "rows": rows,
        "miss_fo_avg_cr": mean([r["miss_fo_cr"] for r in rows]),
        "miss_all_avg_cr": mean([r["miss_all_cr"] for r in rows]),
        "abs_miss_fo_avg_cr": mean([abs(r["miss_fo_cr"]) for r in rows]),
        "abs_miss_all_avg_cr": mean([abs(r["miss_all_cr"]) for r in rows]),
        "excluded": [e for e in excluded if e["quarter"] not in {r["quarter"] for r in rows}],
    }


def _ols(x, y):
    """Least squares y = a + b·x. Returns (a, b, r_squared)."""
    n = len(x)
    x_mean, y_mean = sum(x) / n, sum(y) / n
    ss_xy = sum((xi - x_mean) * (yi - y_mean) for xi, yi in zip(x, y))
    ss_xx = sum((xi - x_mean) ** 2 for xi in x)
    b = ss_xy / ss_xx if ss_xx > 0 else 0
    a = y_mean - b * x_mean
    ss_res = sum((yi - a - b * xi) ** 2 for xi, yi in zip(x, y))
    ss_tot = sum((yi - y_mean) ** 2 for yi in y)
    return a, b, (1 - ss_res / ss_tot if ss_tot > 0 else 0)


def _fit_expense_model(actuals):
    """OLS: expenses = alpha + beta * revenue. Returns (alpha, beta, r_squared)."""
    alpha, beta, r_sq = _ols([a["revenue_cr"] for a in actuals], [a["expenses_cr"] for a in actuals])
    return round(alpha, 1), round(beta, 4), round(r_sq, 3)


def _fit_pat_model(actuals):
    """OLS: PAT = c + m * (revenue − expenses), over quarters with both positive. Returns (c, m).

    Reported expenses leave out depreciation, and PAT includes other income, so the step from
    operating profit to PAT is tax less (other income − depreciation). Those two are roughly
    fixed in rupees (~50 and ~22 Cr a quarter in FY27), so the share of operating profit lost
    on the way rises with scale; the intercept c carries them. Until Dec 2026 this step was a
    single rate, the median of every quarter's 1 − PAT / (revenue − expenses) (16.4%), fitted
    mostly on smaller quarters: walk-forward it put PAT 12.1 Cr high on average (Q4 FY25-Q2 FY27,
    +29 and +56 Cr in Q4 FY26 and Q2 FY27), against +2.2 Cr for this fit.
    research/quarterly_runrate_backtest.py prints the comparison."""
    pts = [(a["revenue_cr"] - a["expenses_cr"], a["pat_cr"]) for a in actuals
           if a["revenue_cr"] - a["expenses_cr"] > 0 and a["pat_cr"] > 0]
    if len(pts) < 2:
        return 0.0, 0.8
    c, m, _ = _ols([p[0] for p in pts], [p[1] for p in pts])
    return round(c, 2), round(m, 4)


def _non_fo_share(fo, actuals):
    """(share, from, fallback): the last reported quarter's non-F&O share; if that quarter's
    data is unsound, the median of the sound shares among the four before it."""
    last = actuals[-1]
    f = fo.get(last["quarter"])
    if f and f["share"] is not None:
        return f["share"], last["quarter"], False
    sound = [fo[a["quarter"]]["share"] for a in actuals[-5:-1]
             if a["quarter"] in fo and fo[a["quarter"]]["share"] is not None]
    return (sorted(sound)[len(sound) // 2] if sound else None), "median of recent quarters", True


def _project(q_start, q_end, q_num, now, rows, actuals, fo, read_prior, errors):
    """The quarter's projection as the page shows it at IST time `now`.

    rows: the quarter's daily rows (trading_date, total_rev_cr, source) with revenue > 0;
    actuals: the reported quarters the expense and PAT models are fitted on; fo: their F&O
    sums (_fo_by_quarter), for the non-F&O share; read_prior(): the last 10 sessions before
    the quarter, called only when no session of it has completed. Problems go to `errors`."""
    daily_rows, remaining_trading, missing_dates, today_status, remaining_weight = _classify_days(
        q_start, q_end, now, rows)
    elapsed = len(daily_rows)
    total = elapsed + remaining_trading
    actual_rev = round(sum(r["total_rev_cr"] for r in daily_rows), 2)
    # Special sessions (a ~1-hour Muhurat), part-day sessions and US market
    # holidays (~0.70 of a day) count as revenue but would drag the run-rate
    # for every remaining full session, so the averages are full-day rates;
    # remaining part days and US holidays are weighted instead (remaining_weight:
    # PART_DAY_REVENUE_WEIGHT, US_HOLIDAY_REVENUE_WEIGHT).
    rate_rows = [r for r in daily_rows if _rate_day(r["trading_date"])]
    rate_rev = round(sum(r["total_rev_cr"] for r in rate_rows), 2)
    daily_avg = round(rate_rev / len(rate_rows), 2) if rate_rows else 0

    last_10 = rate_rows[-10:]
    if not last_10:
        # No completed session yet this quarter: run the projection off the
        # last 10 sessions before the quarter started.
        try:
            last_10 = [r for r in read_prior() if r.get("total_rev_cr") and r["total_rev_cr"] > 0
                       and _rate_day(r["trading_date"])]
        except Exception as e:
            errors.append(f"supabase fetch (prior quarter): {e}")
    ma10 = round(sum(r["total_rev_cr"] for r in last_10) / len(last_10), 2) if last_10 else daily_avg

    if rate_rows and total > 0:
        blend_w = min(elapsed / total, 0.8)
        daily_proj = blend_w * ma10 + (1 - blend_w) * daily_avg
    elif ma10 > 0:
        daily_proj = ma10
    else:
        errors.append("no revenue history: daily projection uses a 12 Cr placeholder")
        daily_proj = 12.0

    total_rev = round(actual_rev + round(daily_proj * remaining_weight, 2), 2)
    alpha, beta, r_sq = _fit_expense_model(actuals)
    pat_fit = _fit_pat_model(actuals)
    expenses, pat = _pat_model(total_rev, alpha, beta, pat_fit, q_num)
    share, share_from, fallback = _non_fo_share(fo, actuals)
    out = {
        "daily_rows": daily_rows, "remaining_trading": remaining_trading, "missing_dates": missing_dates,
        "today_status": today_status, "elapsed": elapsed, "total": total,
        "completion": elapsed / total if total > 0 else 0,
        "actual_rev": actual_rev, "daily_avg": daily_avg, "ma10": ma10, "total_rev": total_rev,
        "alpha": alpha, "beta": beta, "r_sq": r_sq, "pat_fit": pat_fit,
        "expenses": round(expenses, 1), "pat": round(pat, 1),
        "share": share, "share_from": share_from, "share_fallback": fallback,
        "rev_all": None, "expenses_all": None, "pat_all": None,
    }
    if share is not None:
        rev_all = total_rev * (1 + share)
        exp_all, pat_all = _pat_model(rev_all, alpha, beta, pat_fit, q_num)
        out.update(rev_all=rev_all, expenses_all=exp_all, pat_all=pat_all)
    return out


def _reported_on(a):
    """The date a quarter's results were public (its "reported" date, else SEBI's deadline)."""
    if a.get("reported"):
        return date.fromisoformat(a["reported"])
    return _results_due(a["q_num"], date.fromisoformat(a["end"]))


def _pct(xs, p):
    """Percentile p of xs, linear between order statistics."""
    xs = sorted(xs)
    h = (len(xs) - 1) * p
    i = int(h)
    return xs[i] + (h - i) * (xs[min(i + 1, len(xs) - 1)] - xs[i])


BAND_SERIES = {
    "fo_revenue": "F&O revenue projection vs the quarter's F&O daily sum",
    "revenue": "revenue including non-F&O vs reported revenue",
    "pat": "PAT including non-F&O vs reported PAT",
    "pat_fo": "PAT on F&O revenue only vs reported PAT",
}


def _runrate_backtest(fp_rows, actuals):
    """The page's projection re-run for every past quarter with actual daily rows, as of the
    morning (06:00 IST) after 0, 25, 50, 75 and 100% of its sessions, from what was known then:
    first-printed daily rows before that day and the quarters reported by then.

    fp_rows: mcx_daily_revenue_first_print rows (trading_date, total_rev_cr = first print,
    current_total_rev_cr, source). Each error is projection ÷ outcome − 1; the outcome is the
    quarter's reported revenue / PAT, or for fo_revenue its F&O daily sum as stored now."""
    first = sorted((r for r in fp_rows if (r.get("total_rev_cr") or 0) > 0), key=lambda r: r["trading_date"])
    current = {r["trading_date"]: r.get("current_total_rev_cr", r["total_rev_cr"]) for r in fp_rows}
    rows_out, excluded = [], []
    for a in actuals:
        if a["start"] < ACTUAL_DAILY_FROM:
            continue                    # modelled daily rows (lib/revenue_pit.py)
        q_start, q_end = date.fromisoformat(a["start"]), date.fromisoformat(a["end"])
        q_rows = [r for r in first if a["start"] <= r["trading_date"] <= a["end"]]
        if len(q_rows) < MIN_SESSION_COVERAGE * _expected_sessions(a):
            excluded.append({"quarter": a["quarter"], "reason": "daily rows incomplete"})
            continue
        sessions, d = set(r["trading_date"] for r in q_rows), q_start
        while d <= q_end:
            if _is_trading_day(d):
                sessions.add(d.isoformat())
            d += timedelta(days=1)
        sessions = sorted(sessions)
        fo_outcome = sum(current[r["trading_date"]] or 0 for r in q_rows)
        for p in BAND_POINTS:
            k = round(p * len(sessions))
            day = q_start if k == 0 else date.fromisoformat(sessions[k - 1]) + timedelta(days=1)
            now = datetime.combine(day, datetime.min.time()).replace(hour=6)
            known_acts = [x for x in actuals if x["end"] < a["start"] and _reported_on(x) <= day]
            if len(known_acts) < 2:
                continue
            known = [r for r in first if r["trading_date"] < day.isoformat()]
            fo = _fo_by_quarter(known, known_acts)
            prior = [r for r in known if r["trading_date"] < a["start"]][-10:]
            pr = _project(q_start, q_end, a["q_num"], now, [r for r in known if r["trading_date"] >= a["start"]],
                          known_acts, fo, lambda: prior, [])
            row = {"quarter": a["quarter"], "point": p, "as_of": day.isoformat(), "sessions_done": pr["elapsed"],
                   "sessions": pr["total"], "known_through": known_acts[-1]["quarter"],
                   "fo_projected_cr": round(pr["total_rev"], 1), "fo_outcome_cr": round(fo_outcome, 1),
                   "share_used": pr["share"], "share_from": pr["share_from"],
                   "revenue_projected_cr": round(pr["rev_all"], 1) if pr["rev_all"] is not None else None,
                   "reported_revenue_cr": a["revenue_cr"],
                   "pat_projected_cr": round(pr["pat_all"], 1) if pr["pat_all"] is not None else None,
                   "pat_fo_projected_cr": pr["pat"], "reported_pat_cr": a["pat_cr"]}
            row["err"] = {
                "fo_revenue": pr["total_rev"] / fo_outcome - 1 if fo_outcome > 0 else None,
                "revenue": pr["rev_all"] / a["revenue_cr"] - 1 if pr["rev_all"] is not None else None,
                "pat": pr["pat_all"] / a["pat_cr"] - 1 if pr["pat_all"] is not None else None,
                "pat_fo": pr["pat"] / a["pat_cr"] - 1,
            }
            row["err"] = {key: (round(v, 4) if v is not None else None) for key, v in row["err"].items()}
            rows_out.append(row)
    points = []
    for p in BAND_POINTS:
        pt = {"completion": p}
        for key in BAND_SERIES:
            errs = [r["err"][key] for r in rows_out if r["point"] == p and r["err"][key] is not None]
            pt[key] = {"n": len(errs),
                       "q10": round(_pct(errs, BAND_PCTS[0]), 4) if errs else None,
                       "q90": round(_pct(errs, BAND_PCTS[1]), 4) if errs else None,
                       "mean": round(sum(errs) / len(errs), 4) if errs else None}
        points.append(pt)
    return {
        "method": ("the page's projection as of the morning after 0/25/50/75/100% of each past quarter's "
                   "sessions, from first-printed daily rows before that day and the quarters reported by "
                   "then; error = projection ÷ outcome − 1"),
        "series": BAND_SERIES, "percentiles": list(BAND_PCTS), "min_quarters": BAND_MIN_QUARTERS,
        "quarters": sorted({r["quarter"] for r in rows_out}, key=lambda qq: [x["quarter"] for x in actuals].index(qq)),
        "points": points, "rows": rows_out, "excluded": excluded,
    }


def _band_at(rbt, key, completion):
    """(q10, q90) error of series `key` at `completion`, linear between the measured points that
    have at least BAND_MIN_QUARTERS quarters (held flat beyond the first and last). None if none."""
    if not rbt:
        return None
    pts = [(p["completion"], p[key]["q10"], p[key]["q90"]) for p in rbt["points"]
           if p[key]["n"] >= BAND_MIN_QUARTERS]
    if not pts:
        return None
    if completion <= pts[0][0]:
        return pts[0][1], pts[0][2]
    for (c0, lo0, hi0), (c1, lo1, hi1) in zip(pts, pts[1:]):
        if completion <= c1:
            w = (completion - c0) / (c1 - c0)
            return lo0 + w * (lo1 - lo0), hi0 + w * (hi1 - hi0)
    return pts[-1][1], pts[-1][2]


def _range(value, band):
    """(low, high) for a projection whose past errors at this point ran from q10 to q90."""
    q10, q90 = band
    return round(value / (1 + q90), 1), round(value / (1 + q10), 1)


def _results_due(q_num, q_end):
    """SEBI's deadline for a quarter's results."""
    return q_end + timedelta(days=RESULTS_DEADLINE_DAYS[q_num])


def _quarter_view(bounds, now, rows, fo, rbt, read_prior, errors):
    """(current_quarter, non_fo, _project's output): one quarter as the page shows it at `now`.
    bounds: _get_quarter_bounds; rows: its daily rows; rbt: _runrate_backtest, for the ranges."""
    q_label, q_num, fy, q_start, q_end = bounds
    pr = _project(q_start, q_end, q_num, now, rows, QUARTERLY_ACTUALS, fo, read_prior, errors)
    daily_rows, total_rev, completion = pr["daily_rows"], pr["total_rev"], pr["completion"]
    elapsed_trading, remaining_trading, total_trading = pr["elapsed"], pr["remaining_trading"], pr["total"]
    expenses_proj, pat_proj = pr["expenses"], pr["pat"]
    pat_margin = round(pat_proj / total_rev * 100, 1) if total_rev > 0 else 0
    seasonal_adj = Q4_EXPENSE_ADJ_CR if q_num == 4 else 0

    # Ranges: the 10th-90th percentile of past errors at this completion (run-rate backtest)
    bands = {key: _band_at(rbt, key, completion) for key in BAND_SERIES}
    if any(v is None for v in bands.values()):
        errors.append("run-rate backtest unavailable: ranges use the old uncalibrated ±(2% + 18% × sessions left)")
        u = 0.02 + 0.18 * (1 - completion)
        bands = {key: (v if v is not None else (-u, u)) for key, v in bands.items()}
    rev_low, rev_high = _range(total_rev, bands["fo_revenue"])
    pat_low, pat_high = _range(pat_proj, bands["pat_fo"])
    band = {
        "method": "10th-90th percentile of the run-rate backtest's errors at this completion, linear between "
                  "measured points: projection ÷ (1 + q90) to projection ÷ (1 + q10)",
        "completion": round(completion, 4),
        "calibrated": rbt is not None and all(_band_at(rbt, k, completion) is not None for k in BAND_SERIES),
        "errors": {key: {"q10": round(v[0], 4), "q90": round(v[1], 4)} for key, v in bands.items()},
        "quarters": rbt["quarters"] if rbt else [],
        "n": {key: [p[key]["n"] for p in rbt["points"]] for key in BAND_SERIES} if rbt else {},
        "points": list(BAND_POINTS),
    }

    # ── Revenue basis including estimated non-F&O revenue ──
    non_fo = None
    if pr["rev_all"] is not None:
        rev_b, exp_b, pat_b = pr["rev_all"], pr["expenses_all"], pr["pat_all"]
        lo_b, hi_b = _range(rev_b, bands["revenue"])
        plo_b, phi_b = _range(pat_b, bands["pat"])
        non_fo = {
            "share": round(pr["share"], 4), "share_from": pr["share_from"], "fallback": pr["share_fallback"],
            "estimate_cr": round(total_rev * pr["share"], 1),
            "revenue_projected_cr": round(rev_b, 1),
            "revenue_low_cr": lo_b, "revenue_high_cr": hi_b,
            "expenses_projected_cr": round(exp_b, 1),
            "pat_projected_cr": round(pat_b, 1),
            "pat_low_cr": plo_b, "pat_high_cr": phi_b,
            "pat_margin_pct": round(pat_b / rev_b * 100, 1),
        }

    # Daily series for chart
    cumul = 0
    daily_series = []
    for r in daily_rows:
        cumul += r["total_rev_cr"]
        daily_series.append({
            "date": r["trading_date"],
            "rev_cr": round(r["total_rev_cr"], 2),
            "cumul_cr": round(cumul, 2),
        })

    q_month = ["", "Jun", "Sep", "Dec", "Mar"][q_num]
    current_quarter = {
        "quarter": q_label, "label": f"{q_month} {q_end.year}",
        "q_num": q_num, "fy": fy,
        "trading_days_elapsed": elapsed_trading,
        "trading_days_total": total_trading,
        "trading_days_remaining": remaining_trading,
        "today_status": pr["today_status"],
        "today_in_remaining": pr["today_status"] in ("pre_open", "live", "closed_awaiting_eod"),
        "missing_dates": pr["missing_dates"],
        "rows_through": daily_rows[-1]["trading_date"] if daily_rows else None,
        "revenue_actual_cr": pr["actual_rev"],
        "revenue_daily_avg_cr": pr["daily_avg"],
        "revenue_ma10_cr": pr["ma10"],
        "revenue_projected_cr": total_rev,
        "revenue_low_cr": rev_low, "revenue_high_cr": rev_high,
        "expenses_projected_cr": expenses_proj,
        "pat_projected_cr": pat_proj,
        "pat_low_cr": pat_low, "pat_high_cr": pat_high,
        "pat_margin_pct": pat_margin,
        "completion_pct": round(completion * 100, 1),
        "band": band,
        "daily_series": daily_series,
        "results_due": _results_due(q_num, q_end).isoformat(),
        "seasonal_adj_cr": seasonal_adj,
    }
    return current_quarter, non_fo, pr


# ─── Main computation ────────────────────────────────────────────────────────

def generate_quarterly(today=None, now=None):
    """`now` is the IST clock time; `today` alone means midday on that date."""
    if now is None:
        now = datetime.combine(today, datetime.min.time()).replace(hour=12) if today else now_ist()
    today = now.date()

    errors = []
    q_label, q_num, fy, q_start, q_end = _get_quarter_bounds(today)

    # Format actuals
    actuals_resp = []
    for a in QUARTERLY_ACTUALS:
        margin = round(a["pat_cr"] / a["revenue_cr"] * 100, 1) if a["revenue_cr"] > 0 else 0
        actuals_resp.append({
            "quarter": a["quarter"], "label": a["label"],
            "q_num": a["q_num"], "fy": a["fy"],
            "revenue_cr": a["revenue_cr"], "expenses_cr": a["expenses_cr"],
            "pat_cr": a["pat_cr"], "pat_margin_pct": margin,
            "is_actual": True, "reported": a.get("reported"),   # results date, where known
        })

    # Fetch daily revenue for current quarter
    q_start_iso = q_start.strftime("%Y-%m-%d")
    today_iso = today.strftime("%Y-%m-%d")
    fetched = []
    try:
        rows = supabase_read(
            "mcx_daily_revenue",
            f"?select=trading_date,total_rev_cr,source"
            f"&trading_date=gte.{q_start_iso}&trading_date=lte.{today_iso}"
            f"&order=trading_date.asc&limit=100"
        )
        fetched = [r for r in rows if r.get("total_rev_cr") and r["total_rev_cr"] > 0]
    except Exception as e:
        errors.append(f"supabase fetch: {e}")

    # Daily revenue over the reported quarters, first prints beside the stored values:
    # the stored values give each quarter's F&O sum and non-F&O share, the first prints
    # feed the run-rate backtest (what the page would have seen on the day).
    fo, backtest, rbt = {}, None, None
    try:
        hist = supabase_read_all(
            "mcx_daily_revenue_first_print",
            f"?select=trading_date,total_rev_cr,current_total_rev_cr,source"
            f"&trading_date=gte.{QUARTERLY_ACTUALS[0]['start']}"
            f"&trading_date=lte.{QUARTERLY_ACTUALS[-1]['end']}&order=trading_date.asc",
            max_rows=3000)
        stored = [{"trading_date": r["trading_date"], "total_rev_cr": r.get("current_total_rev_cr", r["total_rev_cr"])}
                  for r in hist]
        fo = _fo_by_quarter([r for r in stored if (r["total_rev_cr"] or 0) > 0])
        backtest = _backtest(fo)
    except Exception as e:
        hist = []
        errors.append(f"revenue basis: {e}")
    try:
        rbt = _runrate_backtest(hist, QUARTERLY_ACTUALS) if hist else None
    except Exception as e:
        errors.append(f"run-rate backtest: {e}")

    def read_prior():
        return supabase_read(
            "mcx_daily_revenue",
            f"?select=trading_date,total_rev_cr"
            f"&trading_date=lt.{q_start_iso}&total_rev_cr=gt.0"
            f"&order=trading_date.desc&limit=10"
        )

    current_quarter, non_fo, pr = _quarter_view((q_label, q_num, fy, q_start, q_end), now, fetched, fo, rbt, read_prior, errors)
    alpha, beta, r_sq, pat_fit = pr["alpha"], pr["beta"], pr["r_sq"], pr["pat_fit"]
    for a in actuals_resp:
        f = fo.get(a["quarter"])
        if f:
            a["fo_revenue_cr"] = f["fo_cr"] if f["complete"] else None
            a["non_fo_share"] = f["share"]

    # ── A finished quarter whose results are not entered yet ────────────────
    # From its last day until QUARTERLY_ACTUALS has it (up to 45-60 days) the current quarter is
    # already the next one. Without this block the finished quarter was in neither the page nor
    # the year's total. Its figures are the projection with every session done.
    awaiting = None
    done = _get_quarter_bounds(q_start - timedelta(days=1))
    if done[0] not in {a["quarter"] for a in QUARTERLY_ACTUALS} and done[3].isoformat() > QUARTERLY_ACTUALS[-1]["end"]:
        try:
            rows = supabase_read(
                "mcx_daily_revenue",
                f"?select=trading_date,total_rev_cr,source"
                f"&trading_date=gte.{done[3].isoformat()}&trading_date=lte.{done[4].isoformat()}"
                f"&order=trading_date.asc&limit=100"
            )
            rows = [r for r in rows if r.get("total_rev_cr") and r["total_rev_cr"] > 0]
            if rows:
                cq_done, nf_done, _ = _quarter_view(done, now, rows, fo, rbt, lambda: [], errors)
                awaiting = {"current_quarter": cq_done, "non_fo": nf_done}
            else:
                errors.append(f"{done[0]} awaits results but has no daily rows")
        except Exception as e:
            errors.append(f"{done[0]} (awaiting results): {e}")

    # ── Full-year projection (fiscal-year generic) ──────────────────────────
    # Target the current FY once it has any reported quarter; until then show the
    # most recent COMPLETE fiscal year as final actuals. Previously this hardcoded
    # "FY26" and always added the current quarter's projection — which, once the
    # calendar rolled into FY27, silently folded an FY27 quarter into the FY26
    # total (and left FY26 missing its real Q4). This generic version fixes both.
    last_actual_fy = QUARTERLY_ACTUALS[-1]["fy"]
    target_fy = fy if any(a["fy"] == fy for a in QUARTERLY_ACTUALS) else last_actual_fy
    fy_actuals = [a for a in QUARTERLY_ACTUALS if a["fy"] == target_fy]
    fy_actual_rev = sum(a["revenue_cr"] for a in fy_actuals)
    fy_actual_pat = sum(a["pat_cr"] for a in fy_actuals)

    # Only fold the current-quarter projection into the FY total when that quarter
    # belongs to target_fy and has not yet been reported as an actual.
    # The actuals are reported revenue and PAT, so the projected quarter is added on the
    # same basis (F&O plus estimated non-F&O). F&O alone ran 8-13% below reported
    # revenue in every quarter since Q3 FY25, so it is only the fallback.
    reported_labels = {a["quarter"] for a in fy_actuals}
    project_current = (fy == target_fy) and (q_label not in reported_labels)
    if project_current:
        if non_fo:
            q_rev, q_pat, q_basis = non_fo["revenue_projected_cr"], non_fo["pat_projected_cr"], "all"
        else:
            q_rev, q_pat, q_basis = current_quarter["revenue_projected_cr"], current_quarter["pat_projected_cr"], "fo"
            errors.append("non-F&O share unavailable: full-year projection uses F&O revenue only")
        fy_total_rev = round(fy_actual_rev + q_rev, 1)
        fy_total_pat = round(fy_actual_pat + q_pat, 1)
        projected_q = {"quarter": q_label, "pat_cr": q_pat, "revenue_cr": q_rev, "basis": q_basis}
    else:
        fy_total_rev = round(float(fy_actual_rev), 1)
        fy_total_pat = round(float(fy_actual_pat), 1)
        projected_q = None
    awaiting_q = None
    if awaiting and awaiting["current_quarter"]["fy"] == target_fy:
        cq_done, nf_done = awaiting["current_quarter"], awaiting["non_fo"]
        src = nf_done or cq_done
        awaiting_q = {"quarter": cq_done["quarter"], "pat_cr": src["pat_projected_cr"],
                      "revenue_cr": src["revenue_projected_cr"], "basis": "all" if nf_done else "fo"}
        fy_total_rev = round(fy_total_rev + awaiting_q["revenue_cr"], 1)
        fy_total_pat = round(fy_total_pat + awaiting_q["pat_cr"], 1)
    fy_eps = round(fy_total_pat / DILUTED_SHARES_CR, 2)
    fy_is_complete = (len(fy_actuals) == 4) and not project_current

    fy_projection = {
        "fy": target_fy,
        "is_complete": fy_is_complete,
        "quarters_actual": [{"quarter": a["quarter"], "pat_cr": a["pat_cr"],
                             "revenue_cr": a["revenue_cr"]} for a in fy_actuals],
        "awaiting_quarter": awaiting_q,      # finished, results not entered yet; in the totals
        "projected_quarter": projected_q,   # None when the FY is complete
        "q4_projected": projected_q,         # back-compat alias (may be None)
        "fy_revenue_cr": fy_total_rev,
        "fy_pat_cr": fy_total_pat,
        "fy_eps": fy_eps,
        "diluted_shares_cr": DILUTED_SHARES_CR,
    }

    return {
        "success": True,
        "as_of": now_ist().strftime("%Y-%m-%d %H:%M IST"),
        "actuals": actuals_resp,
        "current_quarter": current_quarter,
        "awaiting": awaiting,       # a finished quarter without results, same shape; None otherwise
        "expense_model": {
            "method": "ols_regression_seasonal",
            "fixed_cr": alpha,
            "variable_pct": round(beta * 100, 1),
            "seasonal_adj_cr": current_quarter["seasonal_adj_cr"],
            "pat_intercept_cr": pat_fit[0],
            "pat_slope": pat_fit[1],
            "pat_method": "PAT = intercept + slope × (revenue − expenses), least squares on reported quarters",
            "r_squared": r_sq,
            "data_points": len(QUARTERLY_ACTUALS),
        },
        "fy_projection": fy_projection,
        "non_fo": non_fo,
        "backtest": backtest,
        "runrate_backtest": rbt,
        "errors": errors,
    }


# ─── Vercel handler ──────────────────────────────────────────────────────────

class handler(JSONHandler):
    def do_GET(self):
        try:
            self.send_json(generate_quarterly(), cache="public, max-age=60, s-maxage=60")
        except Exception as e:
            self.send_error_json(e)

