#!/usr/bin/env python3
"""Offline tests for lib/house_model.py (the Tusk house valuation). No network.
Run:  python3 scripts/test_house_model.py"""
import os
import math
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib import house_model as hm

failed = 0


def check(name, got, want):
    global failed
    ok = got == want
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": got {got!r}, want {want!r}"))
    if not ok:
        failed += 1


SH = 25.4992   # lib.mcx_config.DILUTED_SHARES_CR (30 Sep 2026 shareholding pattern)
R = lambda d: {k: round(v) for k, v in d.items()}

# The Tusk sheet: Rs 15.00 x 258 days, fixed 18% then 9% (the sheet used 25.451 shares: 3,624.5 base)
sheet = hm.house_calc({**hm.default_inputs(), "days_fy28": 258}, SH, date(2026, 9, 29))
check("operating revenue 15 x 258", round(sheet["op_rev_cr"]), 3870)
check("other operating revenue 211.06 x 1.2 x 1.15", round(sheet["non_fo_cr"]), 291)
check("other income 127.05 x 1.2 x 1.15", round(sheet["other_income_cr"]), 175)
check("total revenue", round(sheet["total_rev_cr"]), 4337)
check("PAT at 57% of total revenue", round(sheet["pat_cr"]), 2472)
check("EPS", round(sheet["eps"]), 97)
check("FY28 target at 42 / 48 / 54x", R(sheet["fy28"]), {"bear": 4071, "base": 4653, "bull": 5235})
check("FY27 target, discounted 18%", R(sheet["fy27"]), {"bear": 3450, "base": 3943, "bull": 4436})
check("today, discounted a further 9%",
      {k: round(v, 1) for k, v in sheet["today"].items()}, {"bear": 3165.5, "base": 3617.7, "bull": 4069.9})
check("at the sheet's own 25.451 shares the base is the sheet's 3,624.5",
      round(hm.house_calc({**hm.default_inputs(), "days_fy28": 258}, 25.451, date(2026, 9, 29))["today"]["base"], 1), 3624.5)

# The house defaults: 258 sessions (the workbook's count, as ExchangesDash; 260 until 12 Dec 2026)
v = hm.house_view(11.99, 3263.5, date(2026, 9, 29), SH, [])
check("house inputs", (v["inputs"]["adr_fy28"], v["inputs"]["days_fy28"], v["inputs"]["pe"], v["inputs"]["method"]),
      (15.0, 258, {"bear": 42, "base": 48, "bull": 54}, "fixed"))
check("FY28 EPS at 258 sessions", v["fy28"]["eps"], 96.94)
check("today at 258 sessions", v["today"], {"bear": 3165.0, "base": 3618.0, "bull": 4070.0})
check("no blend: the house view is the model alone", "blend" in v, False)

# Pro-rata second step: 18% x days left to 31 Mar 2027 / 365
check("183 days left on 29 Sep 2026 gives 9.02%", (v["days_to_fy27_end"], v["prorata_pct"]), (183, 9.02))
late = hm.house_calc({**hm.default_inputs(), "method": "prorata"}, SH, date(2027, 3, 1))
check("a month before year end the step is 18% x 30/365", round(late["disc_today"] * 100, 2), 1.48)
after = hm.house_calc({**hm.default_inputs(), "method": "prorata"}, SH, date(2027, 5, 1))
check("after 31 Mar 2027 the pro-rata step is zero", after["disc_today"], 0.0)
check("the fixed step ignores the date", hm.house_calc(hm.default_inputs(), SH, date(2027, 5, 1))["disc_today"], 0.09)

# Cross-checks: regression recovered, brokers discounted from their own dates
pairs = [(x / 10, 500 + 200 * (x / 10) + (5 if x % 2 else -5)) for x in range(60, 160)]
fit = hm.fit_regression(pairs)
check("OLS slope and intercept", (round(fit["b"], 1), round(fit["a"], 0)), (200.0, 500.0))
_, lo_c, hi_c = hm.predict(fit, fit["mean_x"])
_, lo_far, hi_far = hm.predict(fit, 20)
check("prediction band widens away from the data's centre", hi_far / lo_far > hi_c / lo_c, True)

# The band is in percent: misses that are the same % at every price give the same % band at every price
pct_pairs = [(x / 10, (500 + 200 * (x / 10)) * (1.08 if x % 2 else 1 / 1.08)) for x in range(60, 160)]
pf = hm.fit_regression(pct_pairs)
y_lo, lo_lo, hi_lo = hm.predict(pf, 7)
y_hi, lo_hi, hi_hi = hm.predict(pf, 15)
check("log SD of an 8% miss is about 7.7%", round(pf["s_log"], 3), round(math.log(1.08) * math.sqrt(100 / 98), 3))
check("percent band: upside is the same % at a cheap and an expensive line",
      abs(hi_lo / y_lo - hi_hi / y_hi) < 0.01, True)
check("percent band: the rupee width grows with the line", (hi_hi - lo_hi) > 1.5 * (hi_lo - lo_lo), True)
check("percent band: wider above than below the line", hi_hi - y_hi > y_hi - lo_hi, True)
check("a line at or below zero: no fit", hm.fit_regression([(x, 10 * x - 50) for x in range(1, 40)]), None)
check("too few points: no fit", hm.fit_regression(pairs[:10]), None)
v2 = hm.house_view(11.87, 3271.3, date(2026, 9, 28), SH, pairs)
check("regression reported as a cross-check", round(v2["regression"]["value"]), round(500 + 200 * 11.87))
check("regression band reported as low / high around the line",
      v2["regression"]["low"] < v2["regression"]["value"] < v2["regression"]["high"] and "band" not in v2["regression"], True)

# Bear / base / bull: the line, and one log SD either side (the 95% band is 1.96 SDs)
y1, bear1, bull1 = hm.predict(pf, 11, 1.0)
y95, lo95, hi95 = hm.predict(pf, 11)
check("bear and bull are the same % below and above the line in log terms", round(math.log(bull1 / y1), 9), round(math.log(y1 / bear1), 9))
check("the 95% band is 1.96 times as wide in log terms", round(math.log(hi95 / y95) / math.log(bull1 / y1), 9), 1.96)
check("predict's default is still the 95% band", hm.predict(pf, 11, 1.96), (y95, lo95, hi95))
v3 = hm.house_view(11.0, 3000.0, date(2026, 12, 7), SH, pct_pairs)
r3 = v3["regression"]
check("house view reports bear / base / bull", (r3["bear"], r3["base"], r3["bull"]), (round(bear1), round(y1), round(bull1)))
check("base is the line", r3["base"], r3["value"])
check("bear and bull sit inside the 95% band", r3["low"] < r3["bear"] < r3["base"] < r3["bull"] < r3["high"], True)
miss = [math.log(y / (pf["a"] + pf["b"] * x)) for x, y in pct_pairs]
check("share of fitted days within one SD of the line", pf["within_1sd_pct"], 100 * sum(abs(m) <= pf["s_log"] for m in miss) / len(miss))
check("house view reports that share", r3["within_1sd_pct"], round(pf["within_1sd_pct"]))
check("analyst leg: each target discounted from its own target date", v2["analyst_leg"], 2947.0)
check("street: average FY28E EPS and P/E", (v2["street"]["eps28"], v2["street"]["pe"]), (78.22, 43.0))
check("Scenarios still gets the session counts", v2["assumptions"]["days"], {"FY27": 256, "FY28": 258})

print(f"\n{failed} FAILED" if failed else "\nAll house model tests passed.")
sys.exit(1 if failed else 0)
