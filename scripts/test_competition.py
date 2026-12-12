#!/usr/bin/env python3
"""lib/competition.py against ExchangesDash's own competition tab.

The fixture is a slice of ExchangesDash's nse_commodity_daily.json (from 1 Jul 2026, data of
12 Dec 2026) with MCX's reported revenue, and the golden values its
dashboard/js/19-mcx-competition.js gives on that slice. The slice is turned back into the rows
lib.competition reads (nse_commodity_daily as ExchangesDash's pipeline writes it, and
mcx_commodity_daily), so the test covers the reading as well as the arithmetic.
"""
import json
import math
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from lib import competition as cc  # noqa: E402

FIX = os.path.join(ROOT, "scripts", "fixtures", "exchangesdash_competition_20261212.json")
FAILS = []


def check(name, cond, detail=""):
    if not cond:
        FAILS.append(f"{name}: {detail}")


def close(a, b, tol=1e-9):
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(a, b, rel_tol=tol, abs_tol=tol)


def nse_rows(daily):
    """The rows ExchangesDash's supabase_rows writes for these days."""
    rows = []
    for r in daily:
        nse, xo = r["nse"], set(r.get("xo") or [])
        for und in sorted(set(nse) | xo):
            cells = nse.get(und, {})
            base = {"trading_date": r["date"], "underlying": und, "parser": r.get("parser", 1)}
            if "f" in cells:
                rows.append({**base, "segment": "fut", "contracts": cells["f"][0], "notional_cr": cells["f"][1],
                             "premium_cr": None, "options_expiry": False})
            if "o" in cells or und in xo:
                c, n, p = (cells.get("o") or [0, 0.0, 0.0])[:3]
                rows.append({**base, "segment": "opt", "contracts": c, "notional_cr": n, "premium_cr": p,
                             "options_expiry": und in xo})
    return rows


def mcx_rows(daily):
    """mcx_commodity_daily rows that map back to each day's MCX cells."""
    rows = []
    for r in daily:
        for und, cells in (r.get("mcx") or {}).items():
            spec = cc.UNDERLYINGS.get(und)
            for k, c in cells.items():
                row = {"trading_date": r["date"], "contracts": c[0], "turnover_cr": c[1],
                       "premium_turnover_cr": c[2] if k == "o" else None, "commodity_head": ""}
                if und == "index":
                    row.update(commodity="MCXBULLDEX", instrument_type="FUTIDX" if k == "f" else "OPTIDX")
                else:
                    row["instrument_type"] = "FUTCOM" if k == "f" else "OPTFUT"
                    if und == "agri":
                        row.update(commodity="COTTONCNDY", commodity_head="AGRO COMMODITIES")
                    else:
                        row["commodity"] = spec[2][0] if spec and spec[2] else und.upper()
                rows.append(row)
    return rows


def main():
    fx = json.load(open(FIX))
    g = fx["golden"]
    all_days, rev = cc.build_days(nse_rows(fx["daily"]), mcx_rows(fx["daily"]), fx["revenue"])

    # The rows read back to ExchangesDash's days
    by = {r["date"]: r for r in fx["daily"]}
    for d in all_days:
        src = by[d["date"]]
        check("nse cells " + d["date"], d["nse"] == src["nse"])
        check("mcx cells " + d["date"], d["mcx"] == src.get("mcx"), f"{d['mcx']} vs {src.get('mcx')}")
        check("xo " + d["date"], d["xo"] == sorted(src.get("xo") or []))
    days = cc.both_days(all_days)
    check("sessions", len(days) == g["ndays"] and days[-1]["date"] == g["last"],
          f"{len(days)} to {days[-1]['date']} vs {g['ndays']} to {g['last']}")

    ew = cc.expiry_window(all_days)
    for win, gw in g["wins"].items():
        w = cc.window(days, win)
        check(f"{win} rows", len(w["rows"]) == gw["n"] and w["rows"][0]["date"] == gw["first"]
              and len(w["prev"]) == gw["prevn"], f"{len(w['rows'])}/{len(w['prev'])}")
        tab = {t["key"]: t for t in cc.table(days, w)}
        for k, gt in gw["tab"].items():
            if k not in tab:   # not traded in the window: ExchangesDash leaves the row out too
                check(f"{win} {k} untraded", not gt["fut"][0] and not gt["fut"][1], str(gt))
                continue
            t = tab[k]
            if t["nse_only"]:
                check(f"{win} {k} nse-only", t["fut"]["share"] is None)
                continue
            got = [t["fut"]["nse"], t["fut"]["mcx"], t["fut"]["share"], t["fut"]["prev"]]
            want = list(gt["fut"])
            if want[2] is None:
                want[3] = None
            check(f"{win} {k} fut", all(close(a, b) for a, b in zip(got, want)), f"{got} vs {want}")
            got = [t["prem"]["nse"], t["prem"]["mcx"], t["prem"]["share"], t["prem"]["prev"]]
            want = list(gt["prem"])
            if want[2] is None:
                want[3] = None
            check(f"{win} {k} prem", all(close(a, b) for a, b in zip(got, want)), f"{got} vs {want}")
            check(f"{win} {k} onot", close(t["onot"]["share"], gt["onot"]))
        rs = cc.risk_sum(w["rows"], rev, ew)
        gr = gw["risk"]
        for a, b in (("days", "days"), ("ceil", "ceil"), ("ord", "ord"), ("exp", "exp"), ("unknown", "unknown"),
                     ("mcx", "mcx"), ("mcx_opt", "mcxOpt"), ("mcx_prem", "mcxPrem"), ("nse_prem", "nsePrem")):
            check(f"{win} risk {a}", close(rs[a], gr[b]), f"{rs[a]} vs {gr[b]}")
        loss = cc.risk_loss(rs, 100, 30)
        check(f"{win} loss", close(loss, gw["loss"]), f"{loss} vs {gw['loss']}")
        if loss is not None:
            y = cc.risk_year(loss / rs["days"], 258, 57, 25.4992, 46)
            check(f"{win} year", all(close(y[k], gw["year"][k]) for k in ("rev", "pat", "eps", "value")), str(y))
        for k, (_, u, m) in cc.GROW_MEASURES.items():
            ss = cc.shift_share(w["prev"], w["rows"], u, m) if w["prev"] else None
            gs = gw["shift"][k]
            check(f"{win} shift {k}", (ss is None and gs is None)
                  or (ss and gs and all(close(ss[x], gs[x]) for x in gs)), f"{ss} vs {gs}")

    got = {p["month"]: p for p in cc.risk_by_month(days, rev, ew)}
    check("risk months", sorted(got) == [p["month"] for p in g["risk_months"]])
    for p in g["risk_months"]:
        q = got.get(p["month"], {})
        check("risk month " + p["month"], all(close(q.get(a), p[b]) for a, b in
                                              (("ceil", "ceil"), ("ord", "ord"), ("exp", "exp"), ("mcx", "mcx"))))
    for month, shares in g["month_share"].items():
        rows = [r for r in days if r["date"][:7] == month]
        for key, want in shares.items():
            u, m = key.split("/")
            check(f"share {month} {key}", close(cc.share(rows, u, m), want))

    # Year-on-year shift-share on ExchangesDash's own monthly sums
    for k, (_, u, m) in cc.GROW_MEASURES.items():
        got = cc.shift_yoy(fx["monthly"], u, m)
        want = g["yoy"][k]
        check(f"yoy {k} months", [x["month"] for x in got] == [x["month"] for x in want])
        for a, b in zip(got, want):
            check(f"yoy {k} {a['month']}", all(close(a["ss"][x], b["ss"][x]) for x in b["ss"]))
    # ...and this module's monthly sums match ExchangesDash's (full months in the slice)
    ed_months = {p["month"]: p for p in fx["monthly"]}
    for p in cc.months(days):
        e = ed_months.get(p["month"])
        if not e or p["month"] == days[-1]["date"][:7]:
            continue
        check(f"month {p['month']} days", (p["days"], p["prem_days"]) == (e["days"], e["prem_days"]))
        for side in ("nse", "mcx"):
            for m in cc.METRICS:
                check(f"month {p['month']} {side} {m}", close(cc.val(p[side], "all", m), cc.val(e[side], "all", m), 1e-6))

    ev = cc.expiry_events(days)[-8:]
    check("events", [e["date"] for e in ev] == [e["date"] for e in g["events"]])
    for a, b in zip(ev, g["events"]):
        for side in ("before", "expiry"):
            check(f"event {a['date']} {side}", all(close(a[side][k], b[side][k]) for k in ("mcx", "nse", "placebo")))
        check(f"event {a['date']} ctrl", a["ctrl"] == b["ctrl"])

    # The page payload builds, and its windows carry the same figures
    page = cc.model(all_days, rev, {"sub_ordinary_pct": 100, "sub_expiry_pct": 30, "sessions": 258,
                                    "pat_margin_pct": 57, "pe_base": 46, "shares_cr": 25.4992})
    check("page last date", page["last_date"] == g["last"])
    check("page pending", page["pending_mcx"] == [r["date"] for r in all_days if r["date"] > g["last"]])
    check("page 20d ceil", close(page["windows"]["20d"]["risk"]["ceil"], g["wins"]["20d"]["risk"]["ceil"], 1e-6))
    check("page events", len(page["events"]["rows"]) == len(g["events"]))
    check("page json", len(json.dumps(page)) < 80000, f"{len(json.dumps(page))} bytes")

    # Special sessions stay out; a premium-out day stays out of premium shares
    spec = [{"date": "2026-11-08", "nse": {"crude": {"f": [1, 1.0]}}, "mcx": {"crude": {"f": [1, 1.0]}},
             "xo": [], "parser": 2}]
    a, _ = cc.build_days(nse_rows(spec), mcx_rows(spec), [])
    check("special session out", a[0]["session"] and not cc.both_days(a))
    zero = {"date": "2026-06-23", "nse": {"crude": {"o": [1, 10.0, 1.0]}}, "mcx": {"crude": {"o": [5, 100.0, 0.0]}}}
    check("premium out", not cc.prem_ok(zero) and cc.share([zero], "all", "prem") is None
          and close(cc.share([zero], "all", "onot"), 10 / 110))

    if FAILS:
        print(f"FAIL test_competition: {len(FAILS)} check(s)")
        for f in FAILS[:40]:
            print("  " + f)
        sys.exit(1)
    print("test_competition: all checks pass")


if __name__ == "__main__":
    main()
