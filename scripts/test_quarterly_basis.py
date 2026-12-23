#!/usr/bin/env python3
"""Offline tests for the quarterly revenue basis: F&O sums per quarter, the non-F&O share
guard, and the walk-forward backtest (api/quarterly.py). No network.
Run:  python3 scripts/test_quarterly_basis.py"""
import importlib.util
import os
import sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
spec = importlib.util.spec_from_file_location("quarterly", os.path.join(ROOT, "api", "quarterly.py"))
q = importlib.util.module_from_spec(spec)
spec.loader.exec_module(q)

failed = 0


def check(name, got, want):
    global failed
    ok = got == want
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": got {got!r}, want {want!r}"))
    if not ok:
        failed += 1


def daily(start, end, per_day, skip=0):
    """Daily rows on trading days between start and end, dropping the last `skip` sessions."""
    d, rows = date.fromisoformat(start), []
    while d <= date.fromisoformat(end):
        if q._is_trading_day(d):
            rows.append({"trading_date": d.isoformat(), "total_rev_cr": per_day})
        d += timedelta(days=1)
    return rows[:len(rows) - skip] if skip else rows


# Six synthetic quarters in 2026 (holiday calendar known), F&O ₹10/session, reported revenue +10%
QS = []
for i, (s, e) in enumerate([("2025-04-01", "2025-06-30"), ("2025-07-01", "2025-09-30"), ("2025-10-01", "2025-12-31"),
                            ("2026-01-01", "2026-03-31"), ("2026-04-01", "2026-06-30"), ("2026-07-01", "2026-09-30")]):
    n = len(daily(s, e, 10))
    fo = 10 * n
    QS.append({"quarter": f"Q{i}", "label": "", "fy": "FY", "q_num": (i % 4) + 1, "start": s, "end": e,
               "revenue_cr": round(fo * 1.10), "expenses_cr": round(40 + 0.2 * fo * 1.10), "pat_cr": round((fo * 1.10 - (40 + 0.2 * fo * 1.10)) * 0.8)})
rows = [r for a in QS for r in daily(a["start"], a["end"], 10)]
# The generate_quarterly scenario below is dated 30 Oct 2026, before Q2 FY27
# was reported (3 Nov): use the actuals known then.
ACTUALS = [a for a in q.QUARTERLY_ACTUALS if a["end"] <= "2026-06-30"]
q.QUARTERLY_ACTUALS = QS

fo = q._fo_by_quarter(rows)
check("F&O summed per quarter", fo["Q5"]["fo_cr"], 10.0 * len(daily("2026-07-01", "2026-09-30", 10)))
check("non-F&O share is (reported − F&O) / F&O", round(fo["Q5"]["share"], 2), 0.10)

# Too few sessions in the daily table: no share
short = [r for a in QS for r in daily(a["start"], a["end"], 10, skip=20 if a["quarter"] == "Q4" else 0)]
check("a quarter missing a third of its sessions has no share", q._fo_by_quarter(short)["Q4"]["share"], None)

# Share above 20% (bad data) or negative (F&O above reported): no share
QS2 = [dict(a) for a in QS]
QS2[3]["revenue_cr"] = round(QS2[3]["revenue_cr"] * 1.3)
QS2[2]["revenue_cr"] = round(QS2[2]["revenue_cr"] * 0.8)
q.QUARTERLY_ACTUALS = QS2
fo2 = q._fo_by_quarter(rows)
check("share above 20% is rejected", fo2["Q3"]["share"], None)
check("negative share is rejected", fo2["Q2"]["share"], None)

# Walk-forward backtest: each quarter uses only earlier quarters
q.QUARTERLY_ACTUALS = QS
bt = q._backtest(q._fo_by_quarter(rows))
check("backtest starts once four earlier quarters exist", [r["quarter"] for r in bt["rows"]], ["Q4", "Q5"])
check("share used is the previous quarter's", round(bt["rows"][0]["share_used"], 2), 0.10)
check("with a stable business, including non-F&O lands close to reported PAT",
      all(abs(r["miss_all_cr"]) < abs(r["miss_fo_cr"]) for r in bt["rows"]), True)
check("F&O only comes in below reported PAT", all(r["miss_fo_cr"] < 0 for r in bt["rows"]), True)
check("summary averages", (bt["miss_fo_avg_cr"] is not None, bt["abs_miss_all_avg_cr"] is not None), (True, True))

# A quarter whose F&O sum exceeds reported revenue is excluded from the backtest with a reason
QS3 = [dict(a) for a in QS]
QS3[5]["revenue_cr"] = round(QS3[5]["revenue_cr"] * 0.85)
q.QUARTERLY_ACTUALS = QS3
bt3 = q._backtest(q._fo_by_quarter(rows))
check("bad-data quarter excluded, with its reason", ([r["quarter"] for r in bt3["rows"]], bt3["excluded"][0]["quarter"]), (["Q4"], "Q5"))

# The PAT model applies the expense floor and the Q4 seasonal addition
check("expense floor of ₹80 Cr", q._pat_model(100, 10, 0.1, (0, 0.8), 1)[0], 80)
check("Q4 adds the seasonal expense", q._pat_model(1000, 50, 0.2, (0, 0.8), 4)[0], 50 + 200 + q.Q4_EXPENSE_ADJ_CR)
check("PAT = c + m × (revenue − expenses)", round(q._pat_model(1000, 50, 0.2, (10, 0.75), 1)[1], 6), 10 + 0.75 * 750)
LINE = [{"revenue_cr": r, "expenses_cr": 50 + 0.2 * r, "pat_cr": 12 + 0.75 * (0.8 * r - 50)} for r in (200, 400, 700, 900)]
check("PAT fit recovers an exact line", q._fit_pat_model(LINE), (12.0, 0.75))
check("PAT fit skips loss quarters", q._fit_pat_model(LINE + [{"revenue_cr": 60, "expenses_cr": 90, "pat_cr": -20}]), (12.0, 0.75))

# generate_quarterly on the real actuals: F&O history at 90% of reported revenue in every
# quarter, Q2 FY27 at ₹11/session. The model's projection (non_fo) is F&O ÷ 0.9, and the
# full-year total adds that projection, not the F&O-only one, to the reported quarters. On
# 30 Oct 2026 Q2 FY27 had finished but was not reported: it counts too (until 23 Dec 2026 the
# total left it out).
q.QUARTERLY_ACTUALS = ACTUALS
hist = []
for a in ACTUALS:
    days = daily(a["start"], a["end"], 0)
    hist += [dict(r, total_rev_cr=0.9 * a["revenue_cr"] / len(days)) for r in days]
q2 = [dict(r, source="mcx_relay_eod") for r in daily("2026-07-01", "2026-09-30", 11.0)]
q.supabase_read = lambda table, params, **kw: q2
q.supabase_read_all = lambda table, params, **kw: hist
res = q.generate_quarterly(today=date(2026, 10, 30))
cq, nf, fy = res["current_quarter"], res["non_fo"], res["fy_projection"]
check("non-F&O share from Q1 FY27 = reported/F&O − 1", (nf["share"], nf["share_from"]), (round(1 / 0.9 - 1, 4), "Q1 FY27"))
check("model revenue = F&O sum ÷ the F&O-to-reported ratio", round(nf["revenue_projected_cr"], 1), round(cq["revenue_projected_cr"] / 0.9, 1))
check("model PAT above F&O-only PAT", nf["pat_projected_cr"] > cq["pat_projected_cr"], True)
check("full year adds the quarter including non-F&O",
      (fy["projected_quarter"]["basis"], fy["projected_quarter"]["pat_cr"], fy["fy_pat_cr"]),
      ("all", nf["pat_projected_cr"], round(413 + res["awaiting"]["non_fo"]["pat_projected_cr"] + nf["pat_projected_cr"], 1)))

# ── A finished quarter stays until its results are entered ──
aw = res["awaiting"]
check("the finished quarter, every session done", (aw["current_quarter"]["quarter"], aw["current_quarter"]["label"], aw["current_quarter"]["completion_pct"], aw["current_quarter"]["trading_days_remaining"]),
      ("Q2 FY27", "Sep 2026", 100.0, 0))
check("its F&O revenue is the sum of its rows", round(aw["current_quarter"]["revenue_projected_cr"], 1), round(11.0 * len(q2), 1))
check("results due by SEBI's 45 days, 60 after March", (aw["current_quarter"]["results_due"], q._results_due(4, date(2027, 3, 31)).isoformat()), ("2026-11-14", "2027-05-30"))
check("the year lists it apart from reported and running quarters",
      ([x["quarter"] for x in fy["quarters_actual"]], fy["awaiting_quarter"]["quarter"], fy["projected_quarter"]["quarter"]), (["Q1 FY27"], "Q2 FY27", "Q3 FY27"))

by_quarter = lambda rows: (lambda table, params, **kw: [r for r in rows if params.split("trading_date=gte.")[1][:10] <= r["trading_date"] <= params.split("trading_date=lte.")[1][:10]]
                           if "trading_date=gte." in params else [r for r in rows if r["trading_date"] < params.split("trading_date=lt.")[1][:10]][::-1][:10])
year = [dict(r, source="mcx_relay_eod") for r in daily("2026-07-01", "2027-04-09", 11.0)]
q.supabase_read = by_quarter(year)
last = q.generate_quarterly(now=q.datetime(2026, 9, 30, 23, 59))
next_ = q.generate_quarterly(now=q.datetime(2026, 10, 5, 12))
check("nothing awaits results on the quarter's last day", (last["awaiting"], last["fy_projection"]["awaiting_quarter"]), (None, None))
same = ("revenue_projected_cr", "pat_projected_cr", "pat_low_cr", "pat_high_cr")
check("overnight the finished quarter keeps its figures", [next_["awaiting"]["non_fo"][k] for k in same], [last["non_fo"][k] for k in same])
check("...and stays in the year", next_["fy_projection"]["fy_pat_cr"], round(last["fy_projection"]["fy_pat_cr"] + next_["non_fo"]["pat_projected_cr"], 1))
R = lambda quarter, n, start, end: {"quarter": quarter, "label": "", "fy": "FY27", "q_num": n, "start": start, "end": end, "revenue_cr": 800, "expenses_cr": 189, "pat_cr": 455}
q.QUARTERLY_ACTUALS = ACTUALS + [R("Q2 FY27", 2, "2026-07-01", "2026-09-30")]
got = q.generate_quarterly(now=q.datetime(2026, 11, 3, 12))
check("once its results are entered, nothing awaits", (got["awaiting"], got["fy_projection"]["fy_pat_cr"]), (None, round(413 + 455 + got["non_fo"]["pat_projected_cr"], 1)))
q.QUARTERLY_ACTUALS = q.QUARTERLY_ACTUALS + [R("Q3 FY27", 3, "2026-10-01", "2026-12-31")]
apr = q.generate_quarterly(now=q.datetime(2027, 4, 9, 12))
f27 = apr["fy_projection"]
check("April: Q4 awaits, and the year is still FY27 with all four quarters",
      (apr["current_quarter"]["quarter"], apr["awaiting"]["current_quarter"]["quarter"], apr["awaiting"]["current_quarter"]["seasonal_adj_cr"], apr["expense_model"]["seasonal_adj_cr"],
       f27["fy"], f27["projected_quarter"], f27["is_complete"], f27["fy_pat_cr"]),
      ("Q1 FY28", "Q4 FY27", q.Q4_EXPENSE_ADJ_CR, 0, "FY27", None, False, round(413 + 455 + 455 + apr["awaiting"]["non_fo"]["pat_projected_cr"], 1)))
q.supabase_read = lambda table, params, **kw: by_quarter(year)(table, params) if "gte.2027-04" in params else []
none = q.generate_quarterly(now=q.datetime(2027, 4, 9, 12))
check("a finished quarter with no rows is reported as a problem", (none["awaiting"], [e for e in none["errors"] if "awaits" in e]), (None, ["Q4 FY27 awaits results but has no daily rows"]))
q.QUARTERLY_ACTUALS = ACTUALS
q.supabase_read = lambda table, params, **kw: q2
check("no basis error when the share is sound", [e for e in res["errors"] if "non-F&O" in e], [])

def no_history(table, params, **kw):
    raise RuntimeError("offline")
q.supabase_read_all = no_history
res = q.generate_quarterly(today=date(2026, 10, 30))
check("without history the full year falls back to F&O only, and says so",
      (res["non_fo"], res["fy_projection"]["projected_quarter"]["basis"], res["fy_projection"]["projected_quarter"]["pat_cr"],
       any("full-year projection uses F&O revenue only" in e for e in res["errors"])),
      (None, "fo", res["current_quarter"]["pat_projected_cr"], True))

print(f"\n{failed} FAILED" if failed else "\nAll quarterly basis tests passed.")
sys.exit(1 if failed else 0)
