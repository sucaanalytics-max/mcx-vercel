#!/usr/bin/env python3
"""Offline tests for lib/commodity_vix.py (OVX / GVZ and MCX revenue's sensitivity). No network.

The golden values are ExchangesDash's own: its dashboard JS (cvixMcxFits, vixLowRising in
dashboard/js/25-vix-history.js and 21-vix.js) run on its MCX rows and its OVX / GVZ file at its
12 Dec 2026 commit (scripts/fixtures/exchangesdash_cvix_20261212.json).
Run:  python3 scripts/test_commodity_vix.py"""
import json
import os
import sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib import commodity_vix as cv

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


def close(a, b, tol=1e-9):
    return a is not None and b is not None and abs(a - b) <= tol * max(1.0, abs(a), abs(b))


with open(os.path.join(ROOT, "scripts", "fixtures", "exchangesdash_cvix_20261212.json")) as f:
    FX = json.load(f)
REV = [(d, float(v)) for d, v in FX["revenue"]]
DATES = [d for d, _ in REV]

# ── Against ExchangesDash ──
for i, key in enumerate(("ovx", "gvz")):
    rows = [(r[0], r[i + 1]) for r in FX["closes"] if r[i + 1]]
    st, want = FX["stats"][key], FX["expected"][key]
    lag = cv.lag_map(DATES, rows)
    fit = cv.vix_fit(cv.fit_sample(REV, lag))
    check(f"{key}: fit n", fit["n"] == want["fit"]["n"], (fit["n"], want["fit"]["n"]))
    check(f"{key}: beta (elasticity)", close(fit["beta"], want["fit"]["beta"]), (fit["beta"], want["fit"]["beta"]))
    check(f"{key}: R^2, weekday R^2, R^2 the VIX adds", close(fit["r2"], want["fit"]["r2"], 1e-8) and close(fit["r2_dow"], want["fit"]["r2Dow"], 1e-8)
          and close(fit["r2_vix"], want["fit"]["r2Vix"], 1e-8), fit)
    lr, wl = cv.low_rising(REV, lag, st["mean"], st["sd"]), want["lr"]
    check(f"{key}: low-VIX test counts", (lr["n"], lr["flagged"], lr["n_fwd_flag"], lr["n_fwd_other"])
          == (wl["n"], wl["flagged"], wl["nFwdFlag"], wl["nFwdOther"]), lr)
    check(f"{key}: low-VIX test results", close(lr["fwd_flag"], wl["fwdFlag"]) and close(lr["fwd_other"], wl["fwdOther"])
          and close(lr["up_flag"], wl["upFlag"]) and close(lr["up_other"], wl["upOther"]), lr)
    check(f"{key}: latest session", lr["now"]["date"] == want["now"]["date"] and lr["now"]["flag"] == want["now"]["flag"]
          and close(lr["now"]["z"], want["now"]["z"]), lr["now"])
check("OVX golden: beta 0.2457, R^2 added 2.7 %", round(FX["expected"]["ovx"]["fit"]["beta"], 4) == 0.2457)

# ── Units ──
csv_text = "observation_date,OVXCLS\n2026-12-08,38.65\n2026-12-09,.\n2026-12-10,36.71\n2026-12-11,-1\n"
check("FRED CSV: '.' and non-positive dropped", cv.parse_fred_csv(csv_text, "OVXCLS") == {"2026-12-08": 38.65, "2026-12-10": 36.71})
try:
    cv.parse_fred_csv("DATE,GVZCLS\n", "OVXCLS")
    check("FRED CSV without the series column raises", False)
except ValueError:
    check("FRED CSV without the series column raises", True)
check("years_before on 29 Feb", cv.years_before(date(2028, 2, 29), 10) == date(2018, 2, 28))
closes = {(date(2016, 1, 1) + timedelta(days=i)).isoformat(): 20.0 + (i % 7) for i in range(4000)}
tw = cv.trim_window(closes)
check("10-year window ends at the latest close", tw[-1][0] == max(closes) and tw[0][0] > cv.years_before(date.fromisoformat(max(closes)), 10).isoformat())
s = cv.vix_stats([("a", 10.0), ("b", 20.0), ("c", 30.0)])
check("stats: sample sigma, z, share below", s["mean"] == 20.0 and s["sd"] == 10.0 and s["latest"]["z"] == 1.0 and s["latest"]["pct_below"] == round(2 / 3, 4))
check("lag map: Tuesday takes Monday's close, Monday Friday's",
      cv.lag_map(["2026-12-07", "2026-12-08"], [("2026-12-04", 30.0), ("2026-12-07", 31.0), ("2026-12-08", 32.0)])
      == {"2026-12-07": 30.0, "2026-12-08": 31.0})
check("a Saturday session takes Friday's dummy", cv.fit_sample([("2026-01-%02d" % (i + 1), 1.0) for i in range(30)] + [("2026-02-07", 1.0)],
                                                               {"2026-02-07": 20.0, **{"2026-01-%02d" % (i + 1): 20.0 for i in range(30)}},
                                                               start="2026-02-01", ma=30)[0]["dow"] == 4)
check("OLS on an exact line", all(close(a, b, 1e-9) for a, b in zip(cv.ols([[1, x] for x in range(5)], [2 + 3 * x for x in range(5)]), [2, 3])))
check("OLS singular -> None", cv.ols([[1, 1], [1, 1], [1, 1]], [1, 2, 3]) is None)
check("fit below 60 points -> None", cv.vix_fit([{"date": "d", "y": 0.0, "x": 0.0, "dow": 0}] * 59) is None)
m = cv.momentum([1.0] * 25 + [1.2] * 20)
check("momentum: ADR20 vs ADR45 gap and band", close(m["gap"], 1.2 / ((25 + 24) / 45) - 1) and m["band"] == "moderate", m)

# ── The view ──
fit = {"beta": 0.5, "x_min": -0.3, "x_max": 0.3}
pr = cv.projection("gvz", fit, 16.0, 25.0, 30.9)
row = next(r for r in pr if r["latest"])
check("projection: ADR45 x (V / V45)^beta", close(row["adr"], 16.0 * (30.9 / 25.0) ** 0.5) and row["outside"] is False)
check("projection: a level outside the fit's range is flagged", next(r for r in pr if r["vix"] == 12)["outside"] is True)
check("weekly: last close of each week", cv.weekly([("2026-12-07", 1.0), ("2026-12-11", 2.0), ("2026-12-14", 3.0)]) == [("2026-12-11", 2.0), ("2026-12-14", 3.0)])

wins = {}
for i, key in enumerate(("ovx", "gvz")):
    wins[key] = [(r[0], r[i + 1]) for r in FX["closes"] if r[i + 1]]
v = cv.view(REV, wins)
check("view: both series, fit, test, projection", set(v["series"]) == {"ovx", "gvz"} and all(
    v["series"][k]["fit"] and v["series"][k]["low_rising"] and v["series"][k]["projection"] for k in v["series"]))
check("view: daily closes from Sep 2024 for the Drivers page", v["daily"][0][0] >= "2024-09-01" and v["daily_keys"] == ["ovx", "gvz"])
check("view: ADR45 is the last 45 sessions", close(v["adr45"], round(sum(r for _, r in REV[-45:]) / 45, 4), 1e-6))

# ── Sources: CBOE first, FRED as the fallback ──
cboe_text = "DATE,OVX\n12/08/2026,38.650000\n12/09/2026,\n12/10/2026,36.710000\n12/11/2026,0\n"
check("CBOE CSV: MM/DD/YYYY to ISO; blank and non-positive dropped",
      cv.parse_cboe_csv(cboe_text, "OVX") == {"2026-12-08": 38.65, "2026-12-10": 36.71})
try:
    cv.parse_cboe_csv("DATE,GVZ\n12/08/2026,30\n", "OVX")
    check("CBOE CSV without the series column raises", False)
except ValueError:
    check("CBOE CSV without the series column raises", True)

LONG = {(date(2016, 12, 1) + timedelta(days=i)).isoformat(): 30.0 for i in range(3700)}
calls = []


def cboe_ok(symbol):
    calls.append(("CBOE", symbol))
    return LONG


def fred_ok(sid, today):
    calls.append(("FRED", sid))
    return LONG


def boom(*a):
    raise TimeoutError("The read operation timed out")


w, src = cv.fetch_windows(date(2026, 12, 12), cboe=cboe_ok, fred=fred_ok)
check("CBOE answers: FRED is not asked", src == {"ovx": "CBOE", "gvz": "CBOE"} and all(c[0] == "CBOE" for c in calls), calls)
check("CBOE symbols are OVX and GVZ", sorted(c[1] for c in calls) == ["GVZ", "OVX"], calls)
check("the window is trimmed to 10 years", len(w["ovx"]) >= cv.MIN_ROWS and w["ovx"][0][0] > "2016-12-01")
w, src = cv.fetch_windows(date(2026, 12, 12), cboe=boom, fred=fred_ok)
check("CBOE times out: FRED is used and named", src == {"ovx": "FRED", "gvz": "FRED"} and len(w["gvz"]) >= cv.MIN_ROWS)
w, src = cv.fetch_windows(date(2026, 12, 12), cboe=lambda s: {"2026-12-10": 30.0}, fred=fred_ok)
check("a short CBOE read falls back to FRED", src["ovx"] == "FRED")
try:
    cv.fetch_windows(date(2026, 12, 12), cboe=boom, fred=lambda sid, today: {"2026-12-10": 30.0})
    check("neither source full: raises", False)
except ValueError as e:
    check("neither source full: raises, naming both", "CBOE" in str(e) and "FRED" in str(e), str(e))
check("source label: all CBOE", cv.source_label({"ovx": "CBOE", "gvz": "CBOE"}) == "CBOE (cdn.cboe.com): OVX, GVZ, daily close")
check("source label: mixed names each", cv.source_label({"ovx": "CBOE", "gvz": "FRED"})
      == "CBOE (cdn.cboe.com): OVX, daily close; FRED (St. Louis Fed): CBOE GVZCLS, daily close")
v2 = cv.view(REV, wins, sources={"ovx": "FRED", "gvz": "CBOE"})
check("view: source per series and in the header", v2["series"]["ovx"]["source"] == "FRED" and "GVZ" in v2["source"])

print(f"\n{failed} FAILED" if failed else "\nAll commodity VIX tests passed.")
sys.exit(1 if failed else 0)
