#!/usr/bin/env python3
"""Run-rate backtest of the Quarter P&L projection (api/quarterly.py), and why its PAT ran high.

1. Run-rate backtest. For every past quarter with actual daily rows (Q3 FY25 on; earlier rows
   are modelled from the reported quarter, lib/revenue_pit.py), the page's own projection
   (api.quarterly._project) is re-run as of 06:00 IST on the morning after 0, 25, 50, 75 and
   100% of the quarter's sessions, from what was known then: first-printed daily rows
   (mcx_daily_revenue_first_print) before that day, and only the quarters whose results were
   out by then (their "reported" date, else SEBI's 45/60-day deadline). Error = projection ÷
   outcome − 1, where the outcome is reported revenue / PAT, or the quarter's F&O daily sum
   as stored now for the F&O run-rate alone. The page's ranges are the 10th-90th percentiles
   of these errors (api.quarterly._band_at).

2. Over-projection. Walk-forward on each quarter's actual F&O revenue (the page's "backtest"),
   the PAT miss including non-F&O split into the non-F&O share, the expense model and the step
   from operating profit to PAT; the old step (one median tax-and-depreciation rate) beside the
   least-squares fit the page uses since Dec 2026. Then the Q4 expense adjustment.

Reads Supabase (read-only). Run:
    scripts/mcx_uv.sh python -I research/quarterly_runrate_backtest.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import api.quarterly as q                       # noqa: E402
from lib.mcx_config import supabase_read_all    # noqa: E402

A = q.QUARTERLY_ACTUALS
NAMES = {"fo_revenue": "F&O revenue (run-rate alone)", "revenue": "Revenue incl. non-F&O vs reported",
         "pat": "PAT incl. non-F&O vs reported", "pat_fo": "PAT, F&O only, vs reported"}


def pct(x):
    return "" if x is None else f"{x * 100:+.1f}%"


def load():
    return supabase_read_all(
        "mcx_daily_revenue_first_print",
        f"?select=trading_date,total_rev_cr,current_total_rev_cr,source&trading_date=gte.{A[0]['start']}"
        f"&trading_date=lte.{A[-1]['end']}&order=trading_date.asc", max_rows=3000)


def runrate(fp):
    rb = q._runrate_backtest(fp, A)
    pts = q.BAND_POINTS
    head = "| Quarter | " + " | ".join(f"{int(p * 100)}%" for p in pts) + " |"
    rule = "|---|" + "---:|" * len(pts)
    for key, name in NAMES.items():
        print(f"\n### {name}: projection ÷ outcome − 1\n\n{head}\n{rule}")
        for qq in rb["quarters"]:
            cells = {r["point"]: r["err"][key] for r in rb["rows"] if r["quarter"] == qq}
            print(f"| {qq} | " + " | ".join(pct(cells.get(p)) for p in pts) + " |")
        for label, f in (("n quarters", lambda p: str(p[key]["n"])), ("mean", lambda p: pct(p[key]["mean"])),
                         ("q10", lambda p: pct(p[key]["q10"])), ("q90", lambda p: pct(p[key]["q90"]))):
            print(f"| **{label}** | " + " | ".join(f(p) for p in rb["points"]) + " |")
    print("\nAs of (sessions done / total, results known through, non-F&O share from):")
    for r in rb["rows"]:
        print(f"  {r['quarter']} {int(r['point'] * 100):>3}%  {r['as_of']}  {r['sessions_done']:>2}/{r['sessions']}  "
              f"{r['known_through']:8}  {r['share_from']}")
    for e in rb["excluded"]:
        print(f"  left out {e['quarter']}: {e['reason']}")
    return rb


def median_rate(acts):
    """The PAT step until Dec 2026: median of 1 − PAT / (revenue − expenses)."""
    rates = sorted(1 - a["pat_cr"] / (a["revenue_cr"] - a["expenses_cr"]) for a in acts
                   if a["revenue_cr"] - a["expenses_cr"] > 0 and a["pat_cr"] > 0)
    return rates[len(rates) // 2]


def over_projection(fp):
    stored = [{"trading_date": r["trading_date"], "total_rev_cr": r["current_total_rev_cr"]} for r in fp
              if (r.get("current_total_rev_cr") or 0) > 0]
    fo = q._fo_by_quarter(stored)
    print("\n### Walk-forward PAT miss incl. non-F&O, at the quarter's actual F&O revenue (Cr)\n")
    print("| Quarter | Share used → actual | Share part | Expense part | Step to PAT (old median) | Miss, old | "
          "Step to PAT (fit) | Miss, now | Rate used → actual |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---|")
    old_m, new_m = [], []
    for k in range(4, len(A)):
        a, p = A[k], A[k - 1]
        f, fpv = fo[a["quarter"]], fo[p["quarter"]]
        if fpv["share"] is None or not f["complete"]:
            continue
        al, be, _ = q._fit_expense_model(A[:k])
        adj = q.Q4_EXPENSE_ADJ_CR if a["q_num"] == 4 else 0
        exp = lambda r: max(al + be * r + adj, 80)
        td = median_rate(A[:k])
        c, m = q._fit_pat_model(A[:k])
        r_proj, r_act = f["fo_cr"] * (1 + fpv["share"]), a["revenue_cr"]
        op_act = r_act - a["expenses_cr"]
        share_part = ((r_proj - exp(r_proj)) - (r_act - exp(r_act))) * (1 - td)
        exp_part = ((r_act - exp(r_act)) - op_act) * (1 - td)
        step_old = op_act * (1 - td) - a["pat_cr"]
        miss_old = (r_proj - exp(r_proj)) * (1 - td) - a["pat_cr"]
        miss_new = c + m * (r_proj - exp(r_proj)) - a["pat_cr"]
        step_new = c + m * op_act - a["pat_cr"]
        old_m.append(miss_old)
        new_m.append(miss_new)
        print(f"| {a['quarter']} | {fpv['share']:.3f} → {(r_act - f['fo_cr']) / f['fo_cr']:.3f} | {share_part:+.1f} | "
              f"{exp_part:+.1f} | {step_old:+.1f} | **{miss_old:+.1f}** | {step_new:+.1f} | **{miss_new:+.1f}** | "
              f"{td:.3f} → {1 - a['pat_cr'] / op_act:.3f} |")
    n = len(old_m)
    print(f"\nOld median rate: bias {sum(old_m) / n:+.1f} Cr, mean absolute miss {sum(map(abs, old_m)) / n:.1f} Cr; "
          f"least-squares fit: bias {sum(new_m) / n:+.1f}, mean absolute {sum(map(abs, new_m)) / n:.1f} (n={n}).")
    c, m = q._fit_pat_model(A)
    print(f"Fit on all {len(A)} quarters: PAT = {c:.2f} + {m:.4f} × (revenue − expenses); "
          f"old median rate {median_rate(A):.4f}.")

    print("\n### Q4 expense adjustment (+{} Cr)\n".format(q.Q4_EXPENSE_ADJ_CR))
    al, be, _ = q._fit_expense_model(A)
    print("In-sample residual (actual − fit, no adjustment), all quarters: " + ", ".join(
        f"{a['quarter']} {a['expenses_cr'] - (al + be * a['revenue_cr']):+.1f}" for a in A))
    for k in range(4, len(A)):
        a = A[k]
        if a["q_num"] != 4:
            continue
        al, be, _ = q._fit_expense_model(A[:k])
        print(f"Walk-forward {a['quarter']}: fit {al + be * a['revenue_cr']:.1f} Cr at reported revenue, actual "
              f"{a['expenses_cr']}, so {a['expenses_cr'] - (al + be * a['revenue_cr']):+.1f} Cr without the adjustment")


if __name__ == "__main__":
    rows = load()
    print("## Run-rate backtest\n")
    runrate(rows)
    print("\n## Over-projection")
    over_projection(rows)
