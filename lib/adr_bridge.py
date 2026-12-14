"""MCX ADR bridge: what moved average daily revenue (ADR) from one week, month or quarter
to the next, or to the same period a year earlier. The Revenue > Drivers page.

ExchangesDash's ADR Drivers tab (dashboard/js/29-adr-bridge.js) does this for NSE and
BSE only; this is the MCX version, built from MCX's own per-commodity report
(mcx_commodity_daily: futures notional, options notional, options premium) and its daily
revenue (mcx_daily_revenue: fut_rev_cr + opt_rev_cr).

At today's rates (lib.mcx_config FUTURES_RATE / OPTIONS_RATE), a session's revenue is

    futures notional x rf  +  options notional x (premium / notional) x ro

so a change in ADR between two periods (session averages) splits with no residual into:

    futures        = F1 - F0                                   futures revenue a session
    options volume = L(O0, O1) x ln(N1 / N0)                   options notional a session
    options price  = (O1 - O0) - options volume                premium per rupee of notional
    not in report  = R1 - R0, R = reported ADR - the report's revenue (rounding, rows MCX
                     corrects later, and rate history: the report is priced at today's rates)

where O is options revenue, N options notional and L the log mean (a - b) / ln(a / b), the
LMDI weight ExchangesDash's adrbBridge uses. Each commodity group gets the same split on its
own figures; the groups add up to the futures and options totals exactly, and their volume
effects differ from the total's by the mix (a shift of notional between groups whose premium
per notional differs), which is shown, not hidden.

A period still trading (a month, week or quarter to date) is compared like for like: with
the first as many sessions of the period it is compared with, not the whole of it (`base` on
the bridge row). Options notional piles up in the sessions before each expiry at a fraction
of the premium (crude options expire mid-month, bullion's near the month end), so a month
to date before its expiries against a whole month that had them shows a large fall in
volume and an offsetting rise in price that is only the expiry cycle (1-11 Dec 2026 against
all of Nov: notional -62%, premium per Rs 100 of notional +109%; against Nov's first 9
sessions: -10% and +1%). The same cycle moves the split between whole weeks (one with an
expiry against one without) and, less, between months; see the page's note.

Left out: sessions before BRIDGE_FROM (the Jan 2022 - Aug 2024 revenue rows are modelled,
lib/revenue_pit.py), Muhurat and other special sessions, and sessions whose commodity report
is missing or incomplete (counted as `skipped`; the latest session waits for the report,
which lands at 05:30-07:00 IST). Pure functions; the reads are in fetch_inputs.
"""
import math
from collections import defaultdict
from datetime import date, timedelta

from lib.calendar import MCX_SPECIAL_SESSIONS, is_trading_day, quarter_label
from lib.mcx_config import (COMMODITY_HEAD, FINAL_ROW_SOURCES, FUTURES_RATE, OPTIONS_RATE,
                            consolidate_commodity)

BRIDGE_FROM = "2024-09-02"     # first live (not modelled) revenue row
GRAINS = ("week", "month", "quarter")
COMPARE = ("prev", "yoy")
# Groups, in the order they are listed: (key, label)
GROUPS = (("GOLD", "Gold"), ("SILVER", "Silver"), ("CRUDEOIL", "Crude oil"),
          ("NATURALGAS", "Natural gas"), ("BASE", "Base metals"), ("OTHER", "Other"))
_GROUP_KEYS = tuple(k for k, _ in GROUPS)
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def group_of(symbol):
    """The bridge's group for an MCX symbol (minis and micros go with their parent)."""
    s = consolidate_commodity(symbol or "")
    if s in ("GOLD", "SILVER", "CRUDEOIL", "NATURALGAS"):
        return s
    if COMMODITY_HEAD.get(symbol) == "BASE METALS" or COMMODITY_HEAD.get(s) == "BASE METALS":
        return "BASE"
    return "OTHER"


def fut_rev(notional_cr):
    return 2 * notional_cr * FUTURES_RATE / 1e7


def opt_rev(premium_cr):
    return 2 * premium_cr * OPTIONS_RATE / 1e7


def log_mean(a, b):
    """(a - b) / ln(a / b), = a when a == b; None unless both are positive."""
    if not (a > 0 and b > 0):
        return None
    if abs(a - b) < 1e-12 * max(a, b):
        return a
    return (a - b) / math.log(a / b)


# ─── Sessions ──────────────────────────────────────────────────────────────

def _special(d, day_type):
    return d in MCX_SPECIAL_SESSIONS or "muhurat" in (day_type or "").lower()


def build_sessions(commodity_rows, revenue_rows, today_iso=None):
    """Per-session figures, oldest first, and the sessions left out.

    commodity_rows: mcx_commodity_daily rows (trading_date, commodity, instrument_type,
    turnover_cr, premium_turnover_cr). revenue_rows: mcx_daily_revenue rows (trading_date,
    fut_rev_cr, opt_rev_cr, day_type, source). Returns (sessions, info): each session
    {date, rev (reported fut + opt), g: {group: {f, n, p}}} (futures notional, options
    notional, options premium, Rs Cr); info {last_revenue, last_report, skipped: [dates]}.
    A session needs a reported revenue above 0 and a report with futures turnover and, when
    options traded, their premium."""
    rev = {}
    for r in revenue_rows or []:
        d = r.get("trading_date")
        if not d or d < BRIDGE_FROM or _special(d, r.get("day_type")):
            continue
        if today_iso and d >= today_iso and r.get("source") not in FINAL_ROW_SOURCES:
            continue
        tot = float(r.get("fut_rev_cr") or 0) + float(r.get("opt_rev_cr") or 0)
        if tot > 0:
            rev[d] = tot
    rep = defaultdict(lambda: {k: {"f": 0.0, "n": 0.0, "p": 0.0} for k in _GROUP_KEYS})
    for r in commodity_rows or []:
        d = r.get("trading_date")
        if d not in rev:
            continue
        inst = str(r.get("instrument_type") or "").upper()
        g = rep[d][group_of(r.get("commodity"))]
        t = float(r.get("turnover_cr") or 0)
        if inst.startswith("FUT"):
            g["f"] += t
        elif inst.startswith("OPT"):
            g["n"] += t
            g["p"] += float(r.get("premium_turnover_cr") or 0)
    sessions, skipped = [], []
    for d in sorted(rev):
        g = rep.get(d)
        ok = (g is not None and sum(x["f"] for x in g.values()) > 0
              and sum(x["p"] for x in g.values()) > 0)
        if not ok:
            skipped.append(d)
            continue
        sessions.append({"date": d, "rev": rev[d], "g": {k: dict(v) for k, v in g.items()}})
    info = {"last_revenue": max(rev) if rev else None,
            "last_report": sessions[-1]["date"] if sessions else None, "skipped": skipped}
    return sessions, info


# ─── Periods ───────────────────────────────────────────────────────────────

def _d(iso):
    return date.fromisoformat(iso)


def period_key(iso, grain):
    """The period a date falls in, keyed by its first day: the week's Monday, the month's
    1st, or the Indian FY quarter's 1st (Apr / Jul / Oct / Jan)."""
    d = _d(iso)
    if grain == "week":
        return (d - timedelta(days=d.weekday())).isoformat()
    if grain == "month":
        return d.replace(day=1).isoformat()
    return date(d.year, (d.month - 1) // 3 * 3 + 1, 1).isoformat()


def _add_months(d, n):
    m = d.month - 1 + n
    return date(d.year + m // 12, m % 12 + 1, 1)


def period_end(key, grain):
    """The period's last calendar day."""
    d = _d(key)
    if grain == "week":
        return (d + timedelta(days=6)).isoformat()
    return (_add_months(d, 1 if grain == "month" else 3) - timedelta(days=1)).isoformat()


def period_last_session(key, grain):
    """The period's last regular MCX session: its last weekday that is not a full-day
    holiday (Friday for most weeks; Thursday when Friday is a holiday). A period whose last
    session has reported is complete, even before its calendar end (a week on its Friday
    evening, a month that ends on a Saturday)."""
    d, start = _d(period_end(key, grain)), _d(key)
    while d > start and not is_trading_day(d):
        d -= timedelta(days=1)
    return d.isoformat()


def compare_key(key, grain, cmp):
    """The period compared with: the one before, or the same one a year earlier (52 weeks
    for a week, so Monday stays Monday)."""
    d = _d(key)
    if grain == "week":
        return (d - timedelta(days=364 if cmp == "yoy" else 7)).isoformat()
    return _add_months(d, -12 if cmp == "yoy" else -1 if grain == "month" else -3).isoformat()


def period_label(key, grain):
    """'w/c 1 Dec 2026', 'Nov 2026', 'Q3 FY27'."""
    d = _d(key)
    if grain == "week":
        return f"w/c {d.day} {_MONTHS[d.month - 1]} {d.year}"
    if grain == "month":
        return f"{_MONTHS[d.month - 1]} {d.year}"
    return quarter_label(d)


def _average(key, ss, grain, partial, skipped):
    """One period's session averages (build_periods' entry) over the sessions ss."""
    n = len(ss)
    g = {}
    for k in _GROUP_KEYS:
        f = sum(s["g"][k]["f"] for s in ss) / n
        nn = sum(s["g"][k]["n"] for s in ss) / n
        p = sum(s["g"][k]["p"] for s in ss) / n
        g[k] = {"fut": fut_rev(f), "opt": opt_rev(p), "notl": nn, "prem": p}
    fut = sum(x["fut"] for x in g.values())
    opt = sum(x["opt"] for x in g.values())
    adr = sum(s["rev"] for s in ss) / n
    return {
        "key": key, "label": period_label(key, grain), "from": ss[0]["date"], "to": ss[-1]["date"],
        "sessions": n, "partial": partial, "skipped": skipped,
        "adr": adr, "report": fut + opt, "recon": adr - fut - opt, "fut": fut, "opt": opt,
        "notl": sum(x["notl"] for x in g.values()), "prem": sum(x["prem"] for x in g.values()), "g": g,
    }


def _by_period(sessions, grain):
    by = defaultdict(list)
    for s in sessions:
        by[period_key(s["date"], grain)].append(s)
    return by


def build_periods(sessions, grain, last_date=None, skipped=()):
    """Session averages per period, oldest first: {key, label, from, to, sessions, partial,
    skipped, adr (reported), report (the report's revenue at today's rates), recon (adr -
    report), fut, opt (revenue), notl (options notional), prem (options premium), g: {group:
    {fut, opt, notl, prem}}}. partial: the period is not all in yet (its last session,
    period_last_session, is after last_date: model passes the latest session with a
    commodity report, so a week whose Friday waits for its report is still to date)."""
    by = _by_period(sessions, grain)
    skip = defaultdict(int)
    for d in skipped:
        skip[period_key(d, grain)] += 1
    last = last_date or (sessions[-1]["date"] if sessions else None)
    return [_average(key, by[key], grain, bool(last and period_last_session(key, grain) > last), skip.get(key, 0))
            for key in sorted(by)]


def like_for_like(p, p0, compare_sessions, grain, skipped=()):
    """The base a period still trading is compared with: the first p's-sessions-many sessions
    of p0 (compare_sessions: p0's sessions, oldest first), marked like_for_like with `of` =
    p0's session count. None when p is complete or p0 has no more sessions than p (the
    whole of p0 is then already like for like)."""
    n = p["sessions"]
    if not p["partial"] or len(compare_sessions) <= n:
        return None
    ss = compare_sessions[:n]
    lo, hi = ss[0]["date"], ss[-1]["date"]
    base = _average(p0["key"], ss, grain, False, sum(1 for d in skipped if lo <= d <= hi))
    base.update(like_for_like=True, of=len(compare_sessions))
    return base


# ─── The bridge ────────────────────────────────────────────────────────────

def _split_options(o0, o1, n0, n1):
    """(volume, price) effects on options revenue o0 -> o1 with notional n0 -> n1. When a
    side is zero (a group that did not trade options in one period) the log mean is
    undefined and the whole change is volume."""
    L = log_mean(o0, o1)
    if L is None or not (n0 > 0 and n1 > 0):
        return o1 - o0, 0.0
    vol = L * math.log(n1 / n0)
    return vol, (o1 - o0) - vol


def bridge(p0, p1):
    """ADR change from p0 to p1 (build_periods' entries), Rs Cr a session. fut + vol + price
    + recon = total exactly; each group's fut + vol + price = its revenue change, and the
    groups' fut, and vol + price, add up to the totals' (mix = the groups' volume less the
    total's)."""
    vol, price = _split_options(p0["opt"], p1["opt"], p0["notl"], p1["notl"])
    groups, gvol = {}, 0.0
    for k in _GROUP_KEYS:
        a, b = p0["g"][k], p1["g"][k]
        v, pr = _split_options(a["opt"], b["opt"], a["notl"], b["notl"])
        gvol += v
        groups[k] = {"fut": b["fut"] - a["fut"], "vol": v, "price": pr,
                     "total": (b["fut"] - a["fut"]) + (b["opt"] - a["opt"])}
    return {"total": p1["adr"] - p0["adr"], "fut": p1["fut"] - p0["fut"], "opt": p1["opt"] - p0["opt"],
            "vol": vol, "price": price, "recon": p1["recon"] - p0["recon"], "mix": gvol - vol, "g": groups}


_VOLUME_KEYS = ("notl", "prem")     # Rs Cr of notional / premium: 2 dp; revenue (Rs Cr): 4 dp


def _round_tree(o, dp=4):
    if isinstance(o, dict):
        return {k: _round_tree(v, 2 if k in _VOLUME_KEYS else dp) for k, v in o.items()}
    if isinstance(o, list):
        return [_round_tree(v, dp) for v in o]
    return round(o, dp) if isinstance(o, float) else o


def model(sessions, info, grains=GRAINS):
    """The page's payload: for each grain asked for, its periods (oldest first) and, for
    each comparison, the bridges (newest first: {key, vs, b}, plus base, the like-for-like
    part of the period vs, when key is still trading). The page asks for one grain
    at a time: weeks alone are ~150 KB. OVX / GVZ come from /api/commodities?view=vix; the
    page averages them over each period's sessions."""
    out = {"groups": [{"key": k, "label": lab} for k, lab in GROUPS], "grains": {},
           "from": BRIDGE_FROM, "rates": {"futures": FUTURES_RATE, "options": OPTIONS_RATE},
           "sessions": len(sessions), **info, "skipped": len(info.get("skipped") or ())}
    skipped = info.get("skipped") or ()
    for grain in grains:
        periods = build_periods(sessions, grain, info.get("last_report"), skipped)
        by = {p["key"]: p for p in periods}
        sess = _by_period(sessions, grain)
        g = {"periods": periods}
        for cmp in COMPARE:
            rows = []
            for p in periods:
                p0 = by.get(compare_key(p["key"], grain, cmp))
                if p0:
                    base = like_for_like(p, p0, sess[p0["key"]], grain, skipped)
                    row = {"key": p["key"], "vs": p0["key"], "b": bridge(base or p0, p)}
                    if base:
                        row["base"] = base
                    rows.append(row)
            g[cmp] = rows[::-1]
        out["grains"][grain] = g
    return _round_tree(out)


# ─── Reads ─────────────────────────────────────────────────────────────────

def fetch_inputs(today_iso):
    """(commodity_rows, revenue_rows) from BRIDGE_FROM, through lib.supabase."""
    from lib.supabase import supabase_read_all
    comm = supabase_read_all(
        "mcx_commodity_daily",
        "?select=trading_date,commodity,instrument_type,turnover_cr,premium_turnover_cr"
        f"&trading_date=gte.{BRIDGE_FROM}&order=trading_date.asc",
        # ~42 rows a session: 600 sessions is ~25k rows; newest_first so any overflow
        # drops the oldest, never the latest
        max_rows=60000, newest_first=True)
    rev = supabase_read_all(
        "mcx_daily_revenue",
        f"?select=trading_date,fut_rev_cr,opt_rev_cr,day_type,source&trading_date=gte.{BRIDGE_FROM}"
        "&order=trading_date.asc", max_rows=5000)
    return comm, rev


def generate(today_iso, grain="month"):
    """/api/commodity_dashboard?view=adr_bridge&grain=week|month|quarter (default month)."""
    if grain not in GRAINS:
        grain = "month"
    comm, rev = fetch_inputs(today_iso)
    sessions, info = build_sessions(comm, rev, today_iso)
    if not sessions:
        return {"success": False, "error": "no data"}
    return {"success": True, "grain": grain, **model(sessions, info, (grain,))}
