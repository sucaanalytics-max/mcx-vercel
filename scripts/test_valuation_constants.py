#!/usr/bin/env python3
"""Offline tests for the valuation constants in lib/mcx_config.py. No network.

- The trailing-four-quarter block (PAT_MARGIN, NON_FO_REV_ANNUAL_CR and the TTM figures behind
  them) is recomputed from QUARTERLY_ACTUALS (api/quarterly.py). When a quarter is added there,
  this fails until the block is refreshed: the quarterly-updater checklist.
- SCENARIO_DEFAULTS (the Scenarios page's starting inputs): the measured ones match the same
  block, the FY26 column matches FY26 as reported, the house ones match lib/house_model.py.
- /api/valuation serves them.
Run:  python3 scripts/test_valuation_constants.py"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.pop("MCX_PAT_MARGIN", None)     # test the defaults, not a local override
os.environ.pop("MCX_NON_FO_REV", None)
from lib import mcx_config as C
from lib import house_model as hm
from api.quarterly import QUARTERLY_ACTUALS

failed = 0


def check(name, got, want):
    global failed
    ok = got == want
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": got {got!r}, want {want!r}"))
    if not ok:
        failed += 1


# ── The trailing four reported quarters ────────────────────────────────────
last4 = QUARTERLY_ACTUALS[-4:]
check("the window is the last four reported quarters (refresh the block when a quarter is added)",
      C.VALUATION_TTM_QUARTERS, tuple(q["quarter"] for q in last4))
check("each window quarter has other income and depreciation",
      [q["quarter"] for q in last4 if "other_income_cr" not in q or "depreciation_cr" not in q], [])
S = lambda k: float(sum(q.get(k, 0) for q in last4))
check("TTM revenue", C.TTM_REVENUE_CR, S("revenue_cr"))
check("TTM other income", C.TTM_OTHER_INCOME_CR, S("other_income_cr"))
check("TTM expenses", C.TTM_EXPENSES_CR, S("expenses_cr"))
check("TTM depreciation", C.TTM_DEPRECIATION_CR, S("depreciation_cr"))
check("TTM PAT", C.TTM_PAT_CR, S("pat_cr"))
check("PAT_MARGIN = PAT / (revenue + other income), 3 dp",
      C.PAT_MARGIN, round(S("pat_cr") / (S("revenue_cr") + S("other_income_cr")), 3))
check("NON_FO_REV_ANNUAL_CR = non-F&O operating + other income",
      C.NON_FO_REV_ANNUAL_CR, C.TTM_NON_FO_OPERATING_CR + C.TTM_OTHER_INCOME_CR)
share = C.TTM_NON_FO_OPERATING_CR / C.TTM_REVENUE_CR
check(f"non-F&O operating revenue is 5-15% of revenue ({share:.1%}): a sum from the daily table, not a typo",
      0.05 <= share <= 0.15, True)

# ── Scenarios defaults ──────────────────────────────────────────────────────
D = C.SCENARIO_DEFAULTS
pbt = S("revenue_cr") - S("expenses_cr") - S("depreciation_cr") + S("other_income_cr")
check("one-year costs = TTM expenses + depreciation", D["year"]["opex"], S("expenses_cr") + S("depreciation_cr"))
check("one-year other income = TTM", D["year"]["other"], S("other_income_cr"))
check("one-year tax = 1 - PAT / PBT, TTM", D["year"]["tax"], round((1 - S("pat_cr") / pbt) * 100, 1))

fy26 = [q for q in QUARTERLY_ACTUALS if q["fy"] == "FY26"]
rev26, pat26 = sum(q["revenue_cr"] for q in fy26), sum(q["pat_cr"] for q in fy26)
other26 = hm.NON_FO_FY26_CR + hm.OTHER_INCOME_FY26_CR
t26 = D["trend"]["26"]
check("FY26 other = house FY26 non-F&O + other income", t26["other"], round(other26, 1))
check("FY26 revenue per day x sessions = the F&O daily sum (reported - non-F&O), within 1 Cr",
      abs(t26["adr"] * t26["days"] - (rev26 - hm.NON_FO_FY26_CR)) < 1, True)
check("FY26 margin = PAT / total income, 1 dp", t26["margin"], round(pat26 / (rev26 + hm.OTHER_INCOME_FY26_CR) * 100, 1))

g27 = 1 + hm.GROWTH_FY27
g28 = g27 * (1 + hm.GROWTH_FY28)
house_margin = round(hm.HOUSE_MARGIN * 100, 1)
t27, t28 = D["trend"]["27"], D["trend"]["28"]
check("FY27 other = house FY27 (FY26 x 1.2)", t27["other"], round(other26 * g27, 1))
check("FY27 days = house FY27", t27["days"], hm.HOUSE_DAYS["FY27"])
check("FY28 revenue per day, days = house", (t28["adr"], t28["days"]), (hm.HOUSE_ADR_FY28, hm.HOUSE_DAYS_FY28))
check("FY28 other = house FY28 (FY26 x 1.2 x 1.15)", t28["other"], round(other26 * g28, 1))
check("FY27, FY28 margin = house", (t27["margin"], t28["margin"]), (house_margin, house_margin))
check("FY28 P/E = house base", t28["pe"], hm.HOUSE_PE["base"])
for k, c in D["cases"].items():
    check(f"FY27 {k} case: other and margin = house FY27", (c["other"], c["margin"]), (round(other26 * g27, 1), house_margin))
check("discount = the house hurdle", D["disc"], round(hm.DISCOUNT_FY28_TO_FY27 * 100, 1))

# ── Served by /api/valuation ────────────────────────────────────────────────
src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "api", "valuation.py")).read()
check("/api/valuation sends scenario_defaults from lib/mcx_config.py",
      '"scenario_defaults": SCENARIO_DEFAULTS' in src and "SCENARIO_DEFAULTS," in src, True)

print(f"\n{failed} FAILED" if failed else "\nAll valuation constants tests passed.")
sys.exit(1 if failed else 0)
