#!/usr/bin/env python3
"""Offline tests for lib/tusk_valuation.py, the port of ExchangesDash's Valuation Model. No network.

The golden values are ExchangesDash's own: its Valuation Model tab (dashboard/js/14-valuation.js)
on its MCX data to 11 Dec 2026 (scripts/fixtures/exchangesdash_mcx_20261211.json) at its default
inputs (lib.mcx_config.TUSK_INPUTS) and 25.4992 Cr shares, price 4,106.5.
Run:  python3 scripts/test_tusk_valuation.py"""
import json
import math
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib import tusk_valuation as tv
from lib.mcx_config import TUSK_INPUTS, DILUTED_SHARES_CR

failed = 0


def check(name, got, want):
    global failed
    ok = got == want
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": got {got!r}, want {want!r}"))
    if not ok:
        failed += 1


with open(os.path.join(ROOT, "scripts", "fixtures", "exchangesdash_mcx_20261211.json")) as f:
    FX = json.load(f)
REV = [(d, v, False) for d, v in FX["revenue"]]
PX = [(d, p) for d, p in FX["prices"]]

check("shares are the 30 Sep 2026 filing's", DILUTED_SHARES_CR, 25.4992)
out = tv.tusk_view(REV, PX, TUSK_INPUTS, DILUTED_SHARES_CR, 4106.5, "2026-12-11")

# Context
check("45 DMA ADR", round(out["adr45"], 3), 14.638)
check("quarter to date", (out["quarter"], out["q_adr"], out["q_n"]), ("Q3 FY 2027", 14.2167, 51))
# The fit from 1 Nov 2024 (the MA built only from that revenue, close on d vs MA to d-1)
fit = out["fit"]
check("fit window", (out["window"]["first_point"], fit["n"]), ("2025-01-07", 478))
check("slope / intercept", (round(fit["slope"], 4), round(fit["intercept"], 2)), (221.5344, 342.41))
check("R² and Newey-West t", (round(fit["r2"], 4), fit["t_nw"], fit["nw_lags"]), (0.8175, 8.78, 28))
check("standard error ₹354", round(fit["se"]), 354)
check("A/B mean and σ", (round(fit["ab_mean"], 4), round(fit["ab_sd"], 4)), (0.9969, 0.1399))
check("ratio mean and σ", (round(out["ratio"]["mean"], 3), round(out["ratio"]["sd"], 3)), (269.756, 40.115))
# ADR model: 14.638 grown 7% a quarter, FY28 average
am = out["adr_model"]
check("ADR path labels", [p["label"] for p in am["path"]], ["Q3 FY27", "Q4 FY27", "Q1 FY28", "Q2 FY28", "Q3 FY28", "Q4 FY28"])
check("FY28 ADR", am["adr_fy"], 18.6023)
check("EPS", am["eps"], 117.71)
check("ADR model today", am["now"], {"bear": 3859.0, "base": 4329.0, "bull": 4800.0})
check("estimate table FY28 ADR (from 13.8)", out["adr_model_est"]["adr_fy"], 17.5374)
# The two blended tables
d = out["dma"]
check("45 DMA: regression", d["rows"]["reg"], {"bear": 3073.0, "base": 3585.0, "bull": 4076.0})
check("45 DMA: ratio", d["rows"]["ratio"], {"bear": 3361.0, "base": 3949.0, "bull": 4536.0})
check("45 DMA: weighted 20 / 40 / 40", d["avg"], {"bear": 3503.0, "base": 4028.0, "bull": 4549.0})
check("estimate: weighted", out["est"]["avg"], {"bear": 3313.0, "base": 3810.0, "bull": 4303.0})
check("upside vs 4,106.5", out["dma"]["upside_pct"]["base"], -1.9)

# Pieces
check("fy quarter", [tv.fy_quarter(x) for x in ("2026-04-01", "2026-12-11", "2027-01-05", "2027-03-31")],
      [(1, 2027), (3, 2027), (4, 2027), (4, 2027)])
p = tv.adr_path((4, 2027), 10.0, 0)
check("Q4 start: next FY is four flat quarters", (len(p["path"]), p["fy"], p["adr"]), (5, 2028, 10.0))
check("triangulate drops a missing method and rescales",
      tv.triangulate({"reg": None, "ratio": [1, 2, 3], "adr": [3, 4, 5]}, [20, 40, 40])["avg"], [2.0, 3.0, 4.0])
check("zero weight leaves a method out", tv.triangulate({"reg": [9, 9, 9], "ratio": [1, 2, 3], "adr": None}, [0, 40, 40])["used"], ["ratio"])
fitd = {"intercept": 100, "slope": 200, "se": 50, "ab_mean": 1.0, "ab_sd": 0.1}
check("pct band", tv.regression(fitd, 10, "pct"), [2100 * 0.9, 2100, 2100 * 1.1])
check("rupee band", tv.regression(fitd, 10, "rupee"), [2050, 2100, 2150])
v = tv.model_inputs(TUSK_INPUTS)
a = tv.adr_model(v, 20.0, 25.0)
check("ADR model by hand", round(a["now"][1], 6),
      round((20 * 258 + 466.5895) * 0.57 / 25 * 46 / 1.18 / 1.06, 6))
check("no estimate: one table", tv.tusk_view(REV, PX, {**TUSK_INPUTS, "adr_estimate_cr": None}, 25.4992, 4106.5)["est"], None)
# No look-ahead: a close is paired with the MA ending the session before
m = tv.share_model([("2025-01-0%d" % i, float(i), False) for i in range(1, 6)], [("2025-01-03", 50.0)], "2025-01-01", window=2)
check("close on day 3 pairs with the MA of days 1-2", m, None)   # under 10 fit rows -> no model
rev10 = [(f"2025-02-{i:02d}", float(i), False) for i in range(1, 28)]
px10 = [(f"2025-02-{i:02d}", 100.0 + 10 * i + (1 if i % 2 else -1)) for i in range(3, 28)]
m = tv.share_model(rev10, px10, "2025-02-01", window=2)
check("pairing", (m["series"][0]["date"], m["series"][0]["rev_ma"]), ("2025-02-03", 1.5))
# lagged_pairs feeds the house regression
lp = tv.lagged_pairs(REV, PX, "2024-11-01")
check("house pairs are the in-fit (MA, close) pairs", all(len(x) == 2 and x[0] > 0 for x in lp) and len(lp) > 400, True)
check("Newey-West t is finite", math.isfinite(fit["t_nw"]), True)

# The served payload, pinned: scripts/test_value_js.js re-prices it with MCX.tuskModel and must
# match. Regenerate both together if the model changes on purpose (json.dump of `out`).
with open(os.path.join(ROOT, "scripts", "fixtures", "tusk_payload_20261211.json")) as f:
    pinned = json.load(f)
check("payload matches scripts/fixtures/tusk_payload_20261211.json", json.loads(json.dumps(out)), pinned)

print(f"\n{failed} FAILED" if failed else "\nAll Tusk valuation tests passed.")
sys.exit(1 if failed else 0)
