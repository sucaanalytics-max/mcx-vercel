"""NSE's share of India's commodity derivatives against MCX, and the MCX revenue it puts at risk.

A port of ExchangesDash's competition tab (dashboard/js/19-mcx-competition.js, its ccVal /
ccShare / ccWindow / ccExpiryWindow / ccRiskDay / ccRiskSum / ccRiskLoss / ccRiskYear /
ccShiftShare / ccShiftYoY / ccExpiryEvents) and of the MCX side of its pipeline
(scripts/nse_commodity_pipeline.py: UNDERLYINGS, mcx_underlying, mcx_by_date, periods).
scripts/test_competition.py pins the results to ExchangesDash's own on its 12 Dec 2026 data.

Inputs:
- NSE: nse_commodity_daily in this Supabase project, written by ExchangesDash's NSE
  commodity pipeline (one row per date, underlying and segment; options_expiry marks an
  underlying's NSE options expiry day; scripts/sql/create_nse_commodity_daily.sql).
- MCX: mcx_commodity_daily (per commodity) and mcx_daily_revenue (reported fut / opt revenue,
  for MCX's realised rates).

Shares are taken per underlying in Rs (futures notional, options notional, options premium),
never per contract: the two exchanges' contract sizes differ. A day counts once both
exchanges' figures are in (MCX's per-commodity rows land the next morning); special
sessions stay out. Revenue at risk prices NSE's volume at MCX's own realised rates that
session (the ceiling), split into NSE's options expiry window (an underlying's expiry day and
the NSE session before) and ordinary days, with an assumed share of each that would otherwise
have traded on MCX (TUSK_INPUTS["competition"]; the page lets a reader change them).
"""
from collections import defaultdict
from datetime import date

from lib.calendar import MCX_SPECIAL_SESSIONS
from lib.mcx_config import safe_float

# key -> (label, NSE symbols, MCX symbols); a copy of ExchangesDash's UNDERLYINGS
UNDERLYINGS = {
    "crude":       ("Crude oil",   ("CRUDEOIL", "CRUDEOILM"), ("CRUDEOIL", "CRUDEOILM")),
    "brent":       ("Brent crude", ("BRCRUDEOIL",), ()),
    "natgas":      ("Natural gas", ("NATURALGAS", "NATGASMINI"), ("NATURALGAS", "NATGASMINI")),
    "natgas_ind":  ("Natural gas (India)", ("NATGASIND",), ()),
    "gold":        ("Gold",        ("GOLD", "GOLDM", "GOLD10G", "GOLD1G", "GOLDGUINEA", "GOLDPETAL", "GOLDTEN"),
                    ("GOLD", "GOLDM", "GOLDGUINEA", "GOLDPETAL", "GOLDTEN")),
    "silver":      ("Silver",      ("SILVER", "SILVERM", "SILVER100", "SILVERMIC"),
                    ("SILVER", "SILVERM", "SILVERMIC", "SILVER100")),
    "electricity": ("Electricity", ("ELECMBL",), ("ELECDMBL", "ELECMBL")),
    "copper":      ("Copper",      ("COPPER",), ("COPPER",)),
    "aluminium":   ("Aluminium",   ("ALUMINIUM", "ALUMINI"), ("ALUMINIUM", "ALUMINI")),
    "zinc":        ("Zinc",        ("ZINC", "ZINCMINI"), ("ZINC", "ZINCMINI")),
    "lead":        ("Lead",        ("LEAD", "LEADMINI"), ("LEAD", "LEADMINI")),
    "nickel":      ("Nickel",      ("NICKEL",), ("NICKEL",)),
    "steel":       ("Steel rebar", (), ("STEELREBAR",)),
    "agri":        ("Agri",        (), ()),            # MCX's AGRO COMMODITIES head
    "index":       ("Indices",     (), ()),            # MCX's FUTIDX / OPTIDX
}
MCX_SYMBOL = {s: k for k, (_, _, mcx) in UNDERLYINGS.items() for s in mcx}
MCX_INSTRUMENT = {"FUTCOM": "f", "OPTFUT": "o", "FUTIDX": "f", "OPTIDX": "o"}

WINDOWS = ("day", "20d", "mtd", "qtd", "fytd")
METRICS = ("prem", "onot", "fut")
CHART_UNDS = ("all", "natgas", "crude", "gold", "silver", "electricity")
# Shift-share measures: key -> (label, underlying, metric)
GROW_MEASURES = {"prem": ("Options premium", "all", "prem"),
                 "crude": ("Crude options premium", "crude", "prem"),
                 "fut": ("Futures notional", "all", "fut")}
EVENTS_SHOWN = 8


# ── Inputs → days ────────────────────────────────────────────────────────────

def _num(x):
    return safe_float(x) or 0.0


def mcx_underlying(r):
    if r.get("instrument_type") in ("FUTIDX", "OPTIDX"):
        return "index"
    sym = (r.get("commodity") or "").strip().upper()
    if sym in MCX_SYMBOL:
        return MCX_SYMBOL[sym]
    if sym.startswith("ELEC"):
        return "electricity"
    if "AGRO" in (r.get("commodity_head") or "").upper():
        return "agri"
    return sym.lower()


def mcx_by_date(rows):
    """{date: {underlying: {"f": [contracts, notional], "o": [contracts, notional, premium]}}}
    from mcx_commodity_daily rows, rounded to 2 dp as ExchangesDash stores them. A day with
    no turnover at all is left out (its rows have not landed)."""
    acc = defaultdict(lambda: defaultdict(dict))
    for r in rows or []:
        d, inst = r.get("trading_date"), MCX_INSTRUMENT.get(r.get("instrument_type"))
        con, notional = int(_num(r.get("contracts"))), _num(r.get("turnover_cr"))
        if not d or inst is None or (con <= 0 and notional <= 0):
            continue
        cell = acc[d][mcx_underlying(r)].setdefault(inst, [0, 0.0, 0.0])
        cell[0] += con
        cell[1] += notional
        if inst == "o":
            cell[2] += _num(r.get("premium_turnover_cr"))
    out = {}
    for d, unds in acc.items():
        if sum(c[1] for u in unds.values() for c in u.values()) <= 0:
            continue
        day = {}
        for u, cells in unds.items():
            kept = {}
            for k, c in cells.items():
                if not c[0] and not c[1]:
                    continue
                kept[k] = [c[0], round(c[1], 2)] if k == "f" else [c[0], round(c[1], 2), round(c[2], 2)]
            if kept:
                day[u] = kept
        out[d] = day
    return out


def nse_by_date(rows):
    """{date: {"nse": compact, "xo": [underlyings], "parser": n}} from nse_commodity_daily rows.
    The zero options row ExchangesDash writes for an untraded expiry adds only to xo."""
    out = {}
    for r in rows or []:
        d, seg, und = r.get("trading_date"), r.get("segment"), r.get("underlying")
        if not d or not und or seg not in ("fut", "opt"):
            continue
        day = out.setdefault(d, {"nse": {}, "xo": set(), "parser": 1})
        day["parser"] = max(day["parser"], int(r.get("parser") or 1))
        if seg == "opt" and r.get("options_expiry"):
            day["xo"].add(und)
        con, n = int(_num(r.get("contracts"))), _num(r.get("notional_cr"))
        if not con and not n:
            continue
        if seg == "fut":
            day["nse"].setdefault(und, {})["f"] = [con, n]
        else:
            p = r.get("premium_cr")
            day["nse"].setdefault(und, {})["o"] = [con, n, None if p is None else float(p)]
    for day in out.values():
        day["xo"] = sorted(day["xo"])
    return out


def build_days(nse_rows, mcx_rows, revenue_rows):
    """(all_days, mcx_rev): every NSE day oldest first {date, nse, mcx (None until MCX's rows
    land), xo, parser, session}, and {date: (fut_rev, opt_rev)} from mcx_daily_revenue."""
    nse, mcx = nse_by_date(nse_rows), mcx_by_date(mcx_rows)
    rev, muhurat = {}, set()
    for r in revenue_rows or []:
        d = r.get("trading_date")
        if not d:
            continue
        if "muhurat" in (r.get("day_type") or "").lower():
            muhurat.add(d)
        fr, orv = _num(r.get("fut_rev_cr")), _num(r.get("opt_rev_cr"))
        if fr + orv > 0:
            rev[d] = (fr, orv)
    days = []
    for d in sorted(nse):
        x = nse[d]
        days.append({"date": d, "nse": x["nse"], "mcx": mcx.get(d), "xo": x["xo"], "parser": x["parser"],
                     "session": d in MCX_SPECIAL_SESSIONS or d in muhurat})
    return days, rev


def both_days(all_days):
    """Days with both exchanges' figures, special sessions left out (ccDays)."""
    return [r for r in all_days if not r["session"] and r["mcx"]]


# ── Shares ───────────────────────────────────────────────────────────────────

def val(side, und, metric):
    """One metric of one underlying ('all' = every underlying) in a compact day or period;
    None when a premium is unknown."""
    if side is None:
        return None

    def pick(cells):
        if not cells:
            return 0
        if metric == "fut":
            return cells["f"][1] if "f" in cells else 0
        if "o" not in cells:
            return 0
        return cells["o"][1] if metric == "onot" else cells["o"][2]
    if und != "all":
        return pick(side.get(und))
    t = 0
    for k in side:
        v = pick(side[k])
        if v is None:
            return None
        t += v
    return t


def ssum(rows, side, und, metric):
    t = 0
    for r in rows:
        v = val(r.get(side), und, metric)
        if v is None:
            return None
        t += v
    return t


def prem_ok(r):
    """False on a day whose MCX file gives every option a premium of 0 though options traded
    (23 Jun 2026): its premium can't be compared."""
    onot, prem = val(r.get("mcx"), "all", "onot"), val(r.get("mcx"), "all", "prem")
    return not (onot is not None and onot > 0 and prem == 0)


def rows_for(rows, metric):
    return [r for r in rows if prem_ok(r)] if metric == "prem" else rows


def share(rows, und, metric):
    """NSE / (NSE + MCX) over the rows' sums; None when unknown or neither traded."""
    rows = rows_for(rows, metric)
    n, m = ssum(rows, "nse", und, metric), ssum(rows, "mcx", und, metric)
    if n is None or m is None or n + m <= 0:
        return None
    return n / (n + m)


def fy(iso):
    y, m = int(iso[:4]), int(iso[5:7])
    return y + 1 if m >= 4 else y


def quarter_key(iso):
    m = int(iso[5:7])
    return f"{fy(iso)}-Q{(m - 3 + 2) // 3 if m >= 4 else 4}"


def _month_label(ym):
    return date(int(ym[:4]), int(ym[5:7]), 1).strftime("%b %Y")


def _day_label(iso):
    d = date.fromisoformat(iso)
    return f"{d.day} {d.strftime('%b %Y')}"


def _q_label(key):
    fy_, q = key.split("-Q")
    return f"Q{q} FY{int(fy_) % 100:02d}"


def window(days, win):
    """The selected window and the one it is compared with (ccWindow): {rows, prev, label,
    prev_label}."""
    if not days:
        return None
    last = days[-1]["date"]
    if win == "day":
        return {"rows": days[-1:], "prev": days[-2:-1], "label": _day_label(last),
                "prev_label": _day_label(days[-2]["date"]) if len(days) > 1 else ""}
    if win == "20d":
        rows, prev = days[-20:], days[-40:-20]
        return {"rows": rows, "prev": prev, "label": f"{_day_label(rows[0]['date'])} – {_day_label(last)}",
                "prev_label": "the 20 before" if prev else ""}
    fn, lab = {"mtd": (lambda d: d[:7], _month_label),
               "qtd": (quarter_key, _q_label),
               "fytd": (fy, lambda k: f"FY{int(k) % 100:02d}")}[win]
    cur, groups = fn(last), list(dict.fromkeys(fn(r["date"]) for r in days))
    i = groups.index(cur)
    prev_key = groups[i - 1] if i > 0 else None
    return {"rows": [r for r in days if fn(r["date"]) == cur],
            "prev": [r for r in days if fn(r["date"]) == prev_key] if prev_key is not None else [],
            "label": f"{lab(cur)} to date", "prev_label": lab(prev_key) if prev_key is not None else ""}


def table(days, w):
    """The shares table for a window: per underlying (all first), NSE and MCX per-session
    futures notional and options premium, NSE's shares and their previous-window values."""
    n = len(w["rows"]) or 1
    prem_rows = rows_for(w["rows"], "prem")
    n_prem = len(prem_rows)
    out = []
    for k in ["all"] + list(UNDERLYINGS):
        traded = lambda side, m: ssum(w["rows"], side, k, m) or 0  # noqa: E731
        if k != "all" and not any(traded("nse", m) + traded("mcx", m) > 0 for m in ("fut", "onot")):
            continue
        u = UNDERLYINGS.get(k)
        nse_only = bool(u) and not u[2] and bool(u[1])

        def cell(m, side, rows, cnt):
            if not cnt:
                return None
            s = ssum(rows, side, k, m)
            return None if s is None else s / cnt

        def sh(m):
            return None if nse_only else share(w["rows"], k, m)

        def prev(m, cur):
            return share(w["prev"], k, m) if w["prev"] and cur is not None else None
        fs, ps, os_ = sh("fut"), sh("prem"), sh("onot")
        nse_any = traded("nse", "fut") + traded("nse", "onot") > 0
        out.append({
            "key": k, "label": "All underlyings" if k == "all" else u[0],
            "nse_only": nse_only, "mcx_only": k != "all" and not nse_only and not nse_any,
            "fut": {"nse": cell("fut", "nse", w["rows"], n), "mcx": cell("fut", "mcx", w["rows"], n),
                    "share": fs, "prev": prev("fut", fs)},
            "prem": {"nse": cell("prem", "nse", prem_rows, n_prem), "mcx": cell("prem", "mcx", prem_rows, n_prem),
                     "share": ps, "prev": prev("prem", ps)},
            "onot": {"share": os_},
        })
    return out


# ── Revenue at risk ──────────────────────────────────────────────────────────

def expiry_window(all_days):
    """({date: set of underlyings in their NSE options expiry window}, {date: known}). Built on
    every NSE day in order, so "the session before" is NSE's; a day read before parser 2 has no
    xo, and a day's "day before" status needs the next session's file."""
    win, known = defaultdict(set), {}
    ok = lambda r: (r.get("parser") or 1) >= 2  # noqa: E731
    for i, r in enumerate(all_days):
        nxt = all_days[i + 1] if i + 1 < len(all_days) else None
        known[r["date"]] = ok(r) and (nxt is None or ok(nxt))
        for u in r.get("xo") or []:
            win[r["date"]].add(u)
            if i > 0:
                win[all_days[i - 1]["date"]].add(u)
    return win, known


def risk_day(r, m, ew):
    """One session at MCX's realised rates: {fut, opt_ord, opt_exp, known, mcx, mcx_opt,
    mcx_prem, nse_prem} in Rs Cr, or None when MCX's revenue, its futures notional or options
    premium, or NSE's premium is missing."""
    m_fut, m_prem = val(r["mcx"], "all", "fut"), val(r["mcx"], "all", "prem")
    n_fut, n_prem = val(r["nse"], "all", "fut"), val(r["nse"], "all", "prem")
    if not m or not (m_fut and m_fut > 0) or not (m_prem and m_prem > 0) or n_fut is None or n_prem is None:
        return None
    fut_rev, opt_rev = m
    fut_rate, opt_rate = fut_rev / m_fut, opt_rev / m_prem
    unds = ew[0].get(r["date"], set()) if ew else set()
    exp_prem = sum(val(r["nse"], u, "prem") or 0 for u in unds)
    return {"fut": n_fut * fut_rate, "opt_ord": (n_prem - exp_prem) * opt_rate, "opt_exp": exp_prem * opt_rate,
            "known": bool(ew and ew[1].get(r["date"])), "mcx": fut_rev + opt_rev, "mcx_opt": opt_rev,
            "mcx_prem": m_prem, "nse_prem": n_prem}


def risk_sum(rows, rev, ew):
    """Sums over rows: {days, ceil, ord, exp (None unless every day's split is known),
    unknown, mcx, mcx_opt, mcx_prem, nse_prem}."""
    t = {"days": 0, "ceil": 0.0, "ord": 0.0, "exp": 0.0, "unknown": 0,
         "mcx": 0.0, "mcx_opt": 0.0, "mcx_prem": 0.0, "nse_prem": 0.0}
    for r in rows:
        x = risk_day(r, rev.get(r["date"]), ew)
        if not x:
            continue
        t["days"] += 1
        t["ceil"] += x["fut"] + x["opt_ord"] + x["opt_exp"]
        t["ord"] += x["fut"] + x["opt_ord"]
        t["exp"] += x["opt_exp"]
        if not x["known"]:
            t["unknown"] += 1
        for k in ("mcx", "mcx_opt", "mcx_prem", "nse_prem"):
            t[k] += x[k]
    if t["unknown"]:
        t["ord"] = t["exp"] = None
    return t


def risk_loss(t, sub_ord, sub_exp):
    """Estimated loss (Rs Cr over the sessions) at substitution shares in %; None when the
    split is unknown."""
    return None if t["ord"] is None else t["ord"] * sub_ord / 100 + t["exp"] * sub_exp / 100


def risk_year(per_day, days, margin_pct, shares, pe):
    """A year of a per-session loss: {rev, pat, eps, value}."""
    rev = per_day * days
    pat = rev * margin_pct / 100
    eps = pat / shares if shares and shares > 0 else None
    return {"rev": rev, "pat": pat, "eps": eps, "value": None if eps is None else eps * pe}


def risk_by_month(days, rev, ew):
    groups = defaultdict(list)
    for r in days:
        groups[r["date"][:7]].append(r)
    out = []
    for month in sorted(groups):
        t = risk_sum(groups[month], rev, ew)
        if t["days"] > 0:
            out.append({"month": month, **t})
    return out


# ── Market growth or share shift ─────────────────────────────────────────────

def shift_from(n0, m0, n1, m1):
    M0, M1 = n0 + m0, n1 + m1
    s0, s1 = n0 / M0, n1 / M1
    return {"n0": n0, "m0": m0, "n1": n1, "m1": m1, "M0": M0, "M1": M1, "s0": s0, "s1": s1,
            "mkt": (M1 - M0) * (1 - s0), "shr": -M1 * (s1 - s0)}


def shift_share(rows0, rows1, und, metric):
    """MCX's change between two sets of sessions (per-session averages) = market effect (the
    market's change at the old share) + share effect (NSE's gain at the new market size, the
    most NSE could have taken from MCX). None when either side is empty or has no market."""
    rows0, rows1 = rows_for(rows0, metric), rows_for(rows1, metric)
    if not rows0 or not rows1:
        return None

    def avg(rows, side):
        v = ssum(rows, side, und, metric)
        return None if v is None else v / len(rows)
    n0, m0, n1, m1 = avg(rows0, "nse"), avg(rows0, "mcx"), avg(rows1, "nse"), avg(rows1, "mcx")
    if any(v is None for v in (n0, m0, n1, m1)) or not (n0 + m0 > 0) or not (n1 + m1 > 0):
        return None
    return shift_from(n0, m0, n1, m1)


def _add(acc, by_und):
    for und, cells in by_und.items():
        for inst, c in cells.items():
            a = acc.setdefault(und, {}).setdefault(inst, [0] * len(c))
            for i, v in enumerate(c):
                a[i] = None if v is None or a[i] is None else a[i] + v


def _without_premium(by_und):
    return {u: {k: (list(c[:2]) + [0.0] if k == "o" else c) for k, c in cells.items()}
            for u, cells in by_und.items()}


def months(days):
    """Monthly sums over days with both exchanges' figures (ExchangesDash's periods): a day
    whose MCX premium is out (prem_ok False) adds its contracts and notional but no premium,
    on either side, and is not in prem_days."""
    out = {}
    for r in days:
        k = r["date"][:7]
        p = out.setdefault(k, {"month": k, "days": 0, "prem_days": 0, "nse": {}, "mcx": {}})
        p["days"] += 1
        if prem_ok(r):
            p["prem_days"] += 1
            _add(p["nse"], r["nse"])
            _add(p["mcx"], r["mcx"])
        else:
            _add(p["nse"], _without_premium(r["nse"]))
            _add(p["mcx"], _without_premium(r["mcx"]))
    return [out[k] for k in sorted(out)]


def shift_yoy(periods, und, metric):
    """Each month against the same month a year earlier (per-session averages):
    [{month, base, ss}] for months that have a year-earlier month."""
    by = {p["month"]: p for p in periods}

    def per(p, side):
        v = val(p.get(side), und, metric)
        n = p["prem_days"] if metric == "prem" else p["days"]
        return None if v is None or not n else v / n
    out = []
    for p in periods:
        base = by.get(f"{int(p['month'][:4]) - 1}{p['month'][4:]}")
        if not base or not p.get("mcx") or not base.get("mcx"):
            continue
        v = [per(base, "nse"), per(base, "mcx"), per(p, "nse"), per(p, "mcx")]
        if any(x is None for x in v) or not (v[1] > 0) or not (v[0] + v[1] > 0):
            continue
        out.append({"month": p["month"], "base": base["month"], "ss": shift_from(*v)})
    return out


def _median(a):
    b = sorted(x for x in a if x is not None and x > 0)
    if not b:
        return None
    h = len(b) // 2
    return b[h] if len(b) % 2 else (b[h - 1] + b[h]) / 2


def expiry_events(days, und="crude", placebo="gold", span=7):
    """For each NSE options expiry on `und`: MCX's premium on the expiry day and the session
    before as a multiple of its median over up to `span` sessions either side (those two left
    out), NSE's premium as a share of that median, and the multiple for `placebo`."""
    def prem(x, side, u):
        return val(x.get(side), u, "prem")
    out = []
    for i, r in enumerate(days):
        if und not in (r.get("xo") or []) or i < 1 or not prem_ok(r) or not prem_ok(days[i - 1]):
            continue
        ctrl = [x for x in days[max(0, i - 1 - span):i - 1] + days[i + 1:i + 1 + span] if prem_ok(x)]
        base, pb = _median([prem(x, "mcx", und) for x in ctrl]), _median([prem(x, "mcx", placebo) for x in ctrl])
        if not base:
            continue

        def at(x):
            mcx, nse, plc = prem(x, "mcx", und), prem(x, "nse", und), prem(x, "mcx", placebo)
            return {"mcx": None if mcx is None else mcx / base, "nse": None if nse is None else nse / base,
                    "placebo": plc / pb if pb and plc is not None else None}
        out.append({"date": r["date"], "before": at(days[i - 1]), "expiry": at(r), "ctrl": len(ctrl)})
    return out


# ── The page ─────────────────────────────────────────────────────────────────

def _r(x, nd=6):
    if isinstance(x, float):
        return round(x, nd)
    if isinstance(x, dict):
        return {k: _r(v, nd) for k, v in x.items()}
    if isinstance(x, list):
        return [_r(v, nd) for v in x]
    return x


def model(all_days, rev, inputs):
    """Everything the page shows, from build_days' output and the valuation inputs
    {sub_ordinary_pct, sub_expiry_pct, sessions, pat_margin_pct, pe_base, shares_cr}."""
    days = both_days(all_days)
    if not days:
        return None
    ew = expiry_window(all_days)
    windows = {}
    for win in WINDOWS:
        w = window(days, win)
        risk, prev_risk = risk_sum(w["rows"], rev, ew), (risk_sum(w["prev"], rev, ew) if w["prev"] else None)
        windows[win] = {
            "label": w["label"], "prev_label": w["prev_label"], "days": len(w["rows"]),
            "first": w["rows"][0]["date"], "last": w["rows"][-1]["date"],
            "table": table(days, w), "risk": risk, "prev_risk": prev_risk,
            "prem_share": share(w["rows"], "all", "prem"),
            "shift": {k: (shift_share(w["prev"], w["rows"], u, m) if w["prev"] else None)
                      for k, (_, u, m) in GROW_MEASURES.items()},
        }
    per = months(days)
    risk_m = {p["month"]: p for p in risk_by_month(days, rev, ew)}
    monthly = []
    for p in per:
        day_rows = [r for r in days if r["date"][:7] == p["month"]]
        monthly.append({"month": p["month"], "days": p["days"],
                        "share": {u: {m: share(day_rows, u, m) for m in METRICS} for u in CHART_UNDS},
                        "risk": risk_m.get(p["month"])})
    ev = expiry_events(days)
    shown = ev[-EVENTS_SHOWN:]
    medians = {k: _median([e[side][k] for e in shown for side in ("before", "expiry")]) for k in ("mcx", "nse", "placebo")}
    pending = [r["date"] for r in all_days if r["date"] > days[-1]["date"] and not r["session"]]
    return _r({
        "last_date": days[-1]["date"], "first_date": days[0]["date"], "sessions": len(days),
        "last_nse": all_days[-1]["date"], "pending_mcx": pending,
        "windows": windows, "window_order": list(WINDOWS),
        "monthly": monthly, "chart_unds": [[u, "All underlyings" if u == "all" else UNDERLYINGS[u][0]] for u in CHART_UNDS],
        "yoy": {k: shift_yoy(per, u, m) for k, (_, u, m) in GROW_MEASURES.items()},
        "grow_measures": [[k, lab] for k, (lab, _, _) in GROW_MEASURES.items()],
        "events": {"rows": shown, "median": medians, "und": "crude", "placebo": "gold"},
        "inputs": inputs,
    })


def inputs():
    from lib.mcx_config import DILUTED_SHARES_CR, TUSK_INPUTS
    c = TUSK_INPUTS["competition"]
    return {"sub_ordinary_pct": c["sub_ordinary_pct"], "sub_expiry_pct": c["sub_expiry_pct"],
            "sessions": TUSK_INPUTS["sessions"], "pat_margin_pct": TUSK_INPUTS["pat_margin_pct"],
            "pe_base": TUSK_INPUTS["pe"]["base"], "shares_cr": DILUTED_SHARES_CR,
            "source": TUSK_INPUTS["source"]}


FETCH_FROM = "2024-09-02"


def fetch_inputs():
    """(nse_rows, mcx_rows, revenue_rows) through lib.supabase."""
    from lib.supabase import supabase_read_all
    nse = supabase_read_all(
        "nse_commodity_daily",
        "?select=trading_date,underlying,segment,contracts,notional_cr,premium_cr,options_expiry,parser"
        f"&trading_date=gte.{FETCH_FROM}&order=trading_date.asc", max_rows=40000, newest_first=True)
    mcx = supabase_read_all(
        "mcx_commodity_daily",
        "?select=trading_date,commodity,commodity_head,instrument_type,contracts,turnover_cr,premium_turnover_cr"
        f"&trading_date=gte.{FETCH_FROM}&order=trading_date.asc", max_rows=60000, newest_first=True)
    rev = supabase_read_all(
        "mcx_daily_revenue",
        f"?select=trading_date,fut_rev_cr,opt_rev_cr,day_type&trading_date=gte.{FETCH_FROM}"
        "&order=trading_date.asc", max_rows=5000)
    return nse, mcx, rev


def generate():
    """/api/commodity_dashboard?view=competition."""
    try:
        nse, mcx, rev_rows = fetch_inputs()
    except Exception as e:  # the table not created yet reads as an HTTP error
        if "nse_commodity_daily" in str(e) or "PGRST205" in str(e) or "42P01" in str(e):
            return {"success": False, "setup": True,
                    "error": "NSE's commodity data is not connected yet (nse_commodity_daily)"}
        raise
    if not nse:
        return {"success": False, "setup": True, "error": "No NSE commodity data yet: nse_commodity_daily is empty"}
    all_days, rev = build_days(nse, mcx, rev_rows)
    m = model(all_days, rev, inputs())
    if m is None:
        return {"success": False, "error": "No session has both NSE's and MCX's figures yet"}
    return {"success": True, "model": m}
