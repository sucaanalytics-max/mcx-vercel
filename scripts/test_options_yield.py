#!/usr/bin/env python3
"""lib/options_yield (Commodities, "More trading, or richer premium?"): the two effects
add up to the change in options revenue for every commodity, the windows are the last 45
sessions and the 45 ending 20 earlier, and a missing premium is never read as zero.
Pure: no Supabase. Run: python3 scripts/test_options_yield.py"""
import os
import sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib.options_yield import FEE, effects, options_yield_view  # noqa: E402

FAILED = []


def check(name, got, want):
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f": got {got}, want {want}"))
    if not ok:
        FAILED.append(name)


def near(name, got, want, tol=2e-4):
    check(name, got is not None and abs(got - want) <= tol, True)


same = {"CRUDEOILM": "CRUDEOIL", "GOLDM": "GOLD"}
bucket = lambda s: same.get(s, s)  # noqa: E731


def weekdays(n, end=date(2026, 12, 21)):
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return out[::-1]


def opt(dt, sym, value, prem):
    return {"trading_date": dt, "commodity": sym, "instrument_type": "OPTFUT", "turnover_cr": value, "premium_turnover_cr": prem}


def fut(dt):
    return {"trading_date": dt, "commodity": "GOLD", "instrument_type": "FUTCOM", "turnover_cr": 5000, "premium_turnover_cr": None}


print("the two effects")
t, p = effects([1000, 10], [1500, 15])
near("same premium rate, half as much again traded: all trading", t, 5 * FEE, 1e-12)
near("... and no premium effect", p, 0, 1e-12)
t, p = effects([1000, 10], [1000, 15])
check("same value traded, richer premium: all premium", (round(t, 12), round(p, 12)), (0, round(5 * FEE, 12)))
t, p = effects([1000, 10], [800, 12])
near("less traded at a richer premium: trading is negative", t, -2 * FEE, 1e-12)
near("... premium is positive, and they add up to the change", t + p, 2 * FEE, 1e-12)
check("a commodity new to options counts as trading", effects(None, [500, 5]), (5 * FEE, 0.0))
check("one that stopped trading counts as trading", effects([500, 5], None), (-5 * FEE, 0.0))
check("traded before, listed but idle now", effects([500, 5], [0, 0]), (-5 * FEE, 0.0))

print("the windows")
ds = weekdays(330)
rows = []
for i, d in enumerate(ds):
    late = i >= len(ds) - 20
    rows += [fut(d), opt(d, "CRUDEOIL", 900, 18), opt(d, "CRUDEOILM", 100, 2),
             opt(d, "GOLDM", 4000 if late else 2000, 40 if late else 10)]
v = options_yield_view(rows, bucket)
check("last 45 sessions, and the 45 ending 20 earlier", (v["now"]["from"], v["now"]["to"], v["before"]["from"], v["before"]["to"]),
      (ds[-45], ds[-1], ds[-65], ds[-21]))
check("a year ago ends on or before the same date", (v["year_ago"]["to"] <= "2025-12-21", v["year_ago"]["to"]), (True, "2025-12-19"))
g = v["commodities"]["GOLD"]
val_b, prem_b = (20 * 4000 + 25 * 2000) / 45, (20 * 40 + 25 * 10) / 45
near("gold: the effects add up to the change in its options revenue", g["trading_cr"] + g["premium_cr"], (prem_b - 10) * FEE)
near("gold's trading effect uses the earlier premium rate", g["trading_cr"], (val_b - 2000) * (10 / 2000) * FEE)
near("gold's premium rate now is premium over contract value, not an average of daily rates", g["rate_pct"], prem_b / val_b * 100)
check("a mini contract joins its parent", (v["commodities"]["CRUDEOIL"]["rate_pct"], sorted(v["commodities"])), (2.0, ["CRUDEOIL", "GOLD"]))
near("the total is the sum over commodities", v["total"]["trading_cr"], sum(c["trading_cr"] for c in v["commodities"].values()), 2e-4)
check("crude, gold and silver expiries in each window", (v["now"]["expiries"], v["before"]["expiries"]),
      ({"CRUDEOIL": 2, "GOLD": 2, "SILVER": 2}, {"CRUDEOIL": 2, "GOLD": 2, "SILVER": 2}))
check("the next expiry is after the latest session", v["next_expiries"], {"CRUDEOIL": "2027-01-15", "GOLD": "2026-12-31", "SILVER": "2026-12-28"})
v2 = options_yield_view([r for r in rows if r["trading_date"] <= "2026-12-16"], bucket)
check("a session on an expiry day looks past it", v2["next_expiries"]["CRUDEOIL"], "2027-01-15")
muhurat = options_yield_view(rows + [fut("2026-11-08"), opt("2026-11-08", "GOLDM", 100, 1)], bucket)
check("a special session is counted, as the page's averages count it, and named", (muhurat["now"]["special"], muhurat["now"]["from"]), (["2026-11-08"], ds[-44]))

print("not enough data")
check("64 sessions: no answer", options_yield_view([r for r in rows if r["trading_date"] >= ds[-64]], bucket), None)
short = options_yield_view([r for r in rows if r["trading_date"] >= ds[-65]], bucket)
check("65 sessions: an answer, without the year ago", (short["year_ago"], short["total"]["rate_year_ago_pct"]), (None, None))
check("no rows", options_yield_view([], bucket), None)
hole = [dict(r, premium_turnover_cr=None) if r["trading_date"] == ds[-3] else r for r in rows]
check("a day that traded options with no premium stored: no answer, never zero", options_yield_view(hole, bucket), None)
old = [dict(r, premium_turnover_cr=None) if r["trading_date"] < "2025-12-01" else r for r in rows]
ov = options_yield_view(old, bucket)
check("the same hole a year ago only drops the year-ago column", (ov["total"]["rate_pct"], ov["year_ago"]), (v["total"]["rate_pct"], None))
tiny = rows + [dict(opt(ds[-2], "MCXBULLDEX", 0.0004, None), instrument_type="OPTIDX")]
check("one idle index row with no premium does not blank it", options_yield_view(tiny, bucket)["total"]["trading_cr"], v["total"]["trading_cr"])

print(f"\n{'FAILED: ' + ', '.join(FAILED) if FAILED else 'all passed'}")
sys.exit(1 if FAILED else 0)
