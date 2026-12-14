#!/usr/bin/env python3
"""
lib/bullion_bridge (Revenue > Commodities, "Gold and silver options"): the
quantity / premium-per-kg split reproduces the 12 Dec 2026 research handover's
mcx.bridge for Nov -> Dec 2026 (first eight full sessions), and a missing
premium drops the day instead of reading as zero. Pure: no Supabase.

ROWS: GOLD, GOLDM, SILVER, SILVERM options (contracts, premium INR crore) for
the 16 matched sessions, as in mcx_commodity_daily on 12 Dec 2026.
"""
import os, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib.bullion_bridge import bullion_bridge_view, daily_bullion  # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


ROWS = [
    ("2026-11-02", "GOLD", 95677, 655.81),
    ("2026-11-02", "GOLDM", 1247879, 1747.53),
    ("2026-11-02", "SILVER", 29368, 270.61),
    ("2026-11-02", "SILVERM", 611694, 1032.45),
    ("2026-11-03", "GOLD", 80514, 623.59),
    ("2026-11-03", "GOLDM", 1211833, 1746.44),
    ("2026-11-03", "SILVER", 38341, 380.51),
    ("2026-11-03", "SILVERM", 868100, 1508.14),
    ("2026-11-04", "GOLD", 72587, 574.22),
    ("2026-11-04", "GOLDM", 1186925, 1746.13),
    ("2026-11-04", "SILVER", 46647, 400.91),
    ("2026-11-04", "SILVERM", 855313, 1341.15),
    ("2026-11-05", "GOLD", 79669, 635.27),
    ("2026-11-05", "GOLDM", 1355390, 2047.35),
    ("2026-11-05", "SILVER", 44779, 387.57),
    ("2026-11-05", "SILVERM", 889010, 1444.15),
    ("2026-11-06", "GOLD", 61993, 530.75),
    ("2026-11-06", "GOLDM", 1120272, 1728.72),
    ("2026-11-06", "SILVER", 31534, 297.68),
    ("2026-11-06", "SILVERM", 623595, 1050.69),
    ("2026-11-09", "GOLD", 34253, 281.82),
    ("2026-11-09", "GOLDM", 643328, 883.22),
    ("2026-11-09", "SILVER", 21018, 172.91),
    ("2026-11-09", "SILVERM", 423088, 580.91),
    ("2026-11-11", "GOLD", 35739, 287.75),
    ("2026-11-11", "GOLDM", 793647, 1111.34),
    ("2026-11-11", "SILVER", 28000, 196.69),
    ("2026-11-11", "SILVERM", 551243, 779.52),
    ("2026-11-12", "GOLD", 80167, 730.47),
    ("2026-11-12", "GOLDM", 1447565, 2024.60),
    ("2026-11-12", "SILVER", 43886, 333.32),
    ("2026-11-12", "SILVERM", 785732, 1028.08),
    ("2026-12-01", "GOLD", 35439, 464.13),
    ("2026-12-01", "GOLDM", 998352, 2178.55),
    ("2026-12-01", "SILVER", 37183, 317.54),
    ("2026-12-01", "SILVERM", 618285, 1119.40),
    ("2026-12-02", "GOLD", 42254, 509.00),
    ("2026-12-02", "GOLDM", 1135315, 2369.61),
    ("2026-12-02", "SILVER", 45513, 372.53),
    ("2026-12-02", "SILVERM", 731095, 1291.00),
    ("2026-12-03", "GOLD", 58481, 679.18),
    ("2026-12-03", "GOLDM", 1484157, 2948.87),
    ("2026-12-03", "SILVER", 46262, 389.41),
    ("2026-12-03", "SILVERM", 693157, 1229.07),
    ("2026-12-04", "GOLD", 78669, 889.34),
    ("2026-12-04", "GOLDM", 1754928, 3276.09),
    ("2026-12-04", "SILVER", 73004, 689.63),
    ("2026-12-04", "SILVERM", 957332, 1773.39),
    ("2026-12-07", "GOLD", 45009, 481.99),
    ("2026-12-07", "GOLDM", 1209283, 2231.52),
    ("2026-12-07", "SILVER", 39394, 339.44),
    ("2026-12-07", "SILVERM", 661933, 1207.03),
    ("2026-12-08", "GOLD", 24789, 265.91),
    ("2026-12-08", "GOLDM", 637569, 1171.91),
    ("2026-12-08", "SILVER", 27757, 226.10),
    ("2026-12-08", "SILVERM", 448681, 795.02),
    ("2026-12-09", "GOLD", 33931, 399.75),
    ("2026-12-09", "GOLDM", 808555, 1506.44),
    ("2026-12-09", "SILVER", 32212, 273.48),
    ("2026-12-09", "SILVERM", 518014, 910.50),
    ("2026-12-10", "GOLD", 54825, 582.85),
    ("2026-12-10", "GOLDM", 1313751, 2342.19),
    ("2026-12-10", "SILVER", 50660, 408.75),
    ("2026-12-10", "SILVERM", 775858, 1341.91),
]


def as_rows(src):
    return [{"trading_date": d, "commodity": s, "instrument_type": "OPTFUT", "contracts": c,
             "premium_turnover_cr": p} for d, s, c, p in src]


print("Reproduces the handover's Nov -> Dec 2026 bridge")
v = bullion_bridge_view(as_rows(ROWS))
ms = {m["month"]: m for m in v["months"]}
check("two months, eight sessions each", sorted(ms) == ["2026-11", "2026-12"]
      and ms["2026-11"]["sessions"] == 8 and ms["2026-12"]["sessions"] == 8)
dec = ms["2026-12"]
check("Dec gold kg/session 163,448.5", dec["gold_kg"] == 163448.5, dec["gold_kg"])
check("Dec gold premium per kg 170,522.6", abs(dec["gold_inr_kg"] - 170522.6) < 0.1, dec["gold_inr_kg"])
check("Nov gold kg/session 180,160.4", abs(ms["2026-11"]["gold_kg"] - 180160.4) < 0.1, ms["2026-11"]["gold_kg"])
e = dec["vs_prev_month"]
check("quantity effect -0.1351 cr", abs(e["quantity_cr"] + 0.1351) < 1e-4, e)
check("premium effect +0.8061 cr", abs(e["premium_cr"] - 0.8061) < 1e-4, e)
check("effects add to the fee change", abs(dec["fee_cr"] - ms["2026-11"]["fee_cr"] - e["quantity_cr"] - e["premium_cr"]) < 2e-4)
check("no year-ago month, no comparison", dec["vs_year_ago"] is None)
check("first month has no previous month", ms["2026-11"]["vs_prev_month"] is None)

print("Missing premium drops the day, never zero")
bad = as_rows(ROWS)
for r in bad:
    if r["trading_date"] == "2026-12-10" and r["commodity"] == "SILVER":
        r["premium_turnover_cr"] = None
days = daily_bullion(bad)
check("the day is left out", "2026-12-10" not in days and "2026-12-09" in days)
v2 = {m["month"]: m for m in bullion_bridge_view(bad)["months"]}
check("a month short of eight sessions gets no comparison",
      v2["2026-12"]["sessions"] == 7 and v2["2026-12"]["vs_prev_month"] is None)

print("Part-day and weekend sessions are left out")
extra = as_rows(ROWS) + [
    {"trading_date": "2026-11-10", "commodity": s, "instrument_type": "OPTFUT", "contracts": 1, "premium_turnover_cr": 1.0}
    for s in ("GOLD", "GOLDM", "SILVER", "SILVERM")]
check("evening-only 10 Nov is not counted", "2026-11-10" not in daily_bullion(extra))

if FAILED:
    print(f"\n{len(FAILED)} FAILED: {FAILED}")
    sys.exit(1)
print("\nAll bullion bridge checks passed.")
