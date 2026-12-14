#!/usr/bin/env python3
"""Offline tests for lib/adr_bridge.py (Revenue > Drivers). No network.

Synthetic sessions with known volumes: every split must add up exactly (no residual) on every
grain and comparison, the commodity groups must add up to the totals, and the sessions the
bridge must leave out (modelled, special, no report) stay out.
Run:  python3 scripts/test_adr_bridge.py"""
import math
import os
import random
import sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib import adr_bridge as ab
from lib.calendar import MCX_SPECIAL_SESSIONS

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


def close(a, b, tol=1e-9):
    return abs(a - b) <= tol * max(1.0, abs(a), abs(b))


# ── Helpers ──
check("group_of: minis go with their parent", [ab.group_of(s) for s in ("GOLDM", "SILVERMIC", "CRUDEOILM", "NATGASMINI", "ZINCMINI", "COPPER", "COTTON", "MCXBULLDEX")]
      == ["GOLD", "SILVER", "CRUDEOIL", "NATURALGAS", "BASE", "BASE", "OTHER", "OTHER"])
check("log_mean", close(ab.log_mean(2.0, 2.0), 2.0) and close(ab.log_mean(1.0, math.e), (math.e - 1)) and ab.log_mean(0.0, 1.0) is None)
check("period keys", [ab.period_key("2026-12-11", g) for g in ab.GRAINS] == ["2026-12-07", "2026-12-01", "2026-10-01"])
check("period ends", [ab.period_end("2026-12-07", "week"), ab.period_end("2026-12-01", "month"), ab.period_end("2026-10-01", "quarter"), ab.period_end("2027-01-01", "quarter")]
      == ["2026-12-13", "2026-12-31", "2026-12-31", "2027-03-31"])
check("compare keys", [ab.compare_key("2026-12-07", "week", "prev"), ab.compare_key("2026-12-07", "week", "yoy"),
                       ab.compare_key("2026-01-01", "month", "prev"), ab.compare_key("2026-01-01", "quarter", "prev"),
                       ab.compare_key("2026-10-01", "quarter", "yoy")]
      == ["2026-11-30", "2025-12-08", "2025-12-01", "2025-10-01", "2025-10-01"])
check("last sessions: Friday ends the week; a holiday Friday, Thursday; a Saturday month end, its Friday",
      [ab.period_last_session("2026-12-07", "week"), ab.period_last_session("2026-12-21", "week"),
       ab.period_last_session("2026-10-01", "month"), ab.period_last_session("2026-10-01", "quarter")]
      == ["2026-12-11", "2026-12-24", "2026-10-30", "2026-12-31"])
ss_w = [{"date": f"2026-12-{d:02d}", "rev": 1.0, "g": {k: {"f": 1.0, "n": 1.0, "p": 0.01} for k in ab._GROUP_KEYS}} for d in (7, 8, 9, 10, 11)]
check("a week is complete once its Friday has reported, to date before",
      [ab.build_periods(ss_w, "week", "2026-12-11")[0]["partial"], ab.build_periods(ss_w[:4], "week", "2026-12-10")[0]["partial"]] == [False, True])
check("week a year earlier is a Monday", date.fromisoformat(ab.compare_key("2026-12-07", "week", "yoy")).weekday() == 0)
check("labels", [ab.period_label("2026-12-07", "week"), ab.period_label("2026-11-01", "month"), ab.period_label("2026-10-01", "quarter")]
      == ["w/c 7 Dec 2026", "Nov 2026", "Q3 FY27"])

# ── Synthetic data: 2024-08-01 .. 2026-12-11, weekdays ──
rnd = random.Random(7)
SYMS = [("GOLD", 1.0), ("GOLDM", 0.3), ("SILVER", 0.8), ("SILVERMIC", 0.2), ("CRUDEOIL", 1.5), ("CRUDEOILM", 0.4),
        ("NATURALGAS", 0.9), ("COPPER", 0.3), ("ZINC", 0.2), ("COTTON", 0.01)]
comm, rev = [], []
d = date(2024, 8, 1)
special = sorted(x for x in MCX_SPECIAL_SESSIONS if "2024-09-02" <= x <= "2026-12-11")
no_report = {"2025-03-12", "2026-12-11"}       # the last session waits for its report
while d <= date(2026, 12, 11):
    iso = d.isoformat()
    if d.weekday() < 5 or iso in special:
        growth = 1 + (d - date(2024, 8, 1)).days / 600
        fut_n = opt_p = 0.0
        for sym, w in SYMS:
            f = w * 20000 * growth * rnd.uniform(0.6, 1.4)
            n = w * 150000 * growth * rnd.uniform(0.5, 1.6) if sym != "COTTON" else (0.0 if d.year == 2025 else 5.0)
            p = n * rnd.uniform(0.006, 0.02)
            if iso not in no_report:
                comm.append({"trading_date": iso, "commodity": sym, "instrument_type": "FUTCOM", "turnover_cr": f, "premium_turnover_cr": None})
                comm.append({"trading_date": iso, "commodity": sym, "instrument_type": "OPTFUT", "turnover_cr": n, "premium_turnover_cr": p or None})
            fut_n += f
            opt_p += p
        fr, orv = ab.fut_rev(fut_n), ab.opt_rev(opt_p)
        noise = rnd.uniform(-0.03, 0.03)          # reported differs from the report a little
        rev.append({"trading_date": iso, "fut_rev_cr": fr + noise, "opt_rev_cr": orv,
                    "day_type": "MUHURAT" if iso in special else "MEDIUM", "source": "bhav_reconcile"})
    d += timedelta(days=1)

sessions, info = ab.build_sessions(comm, rev, "2026-12-12")
dates = [s["date"] for s in sessions]
check("modelled rows (before 2 Sep 2024) left out", dates[0] >= "2024-09-02", dates[0])
check("special sessions left out", not set(dates) & set(special))
check("sessions without a report are skipped, not bridged", info["skipped"] == sorted(no_report) and not set(dates) & no_report, info["skipped"])
check("last revenue vs last report", (info["last_revenue"], info["last_report"]) == ("2026-12-11", "2026-12-10"))
s0 = sessions[0]
want = sum(r["fut_rev_cr"] + r["opt_rev_cr"] for r in rev if r["trading_date"] == s0["date"])
check("session revenue is reported fut + opt", close(s0["rev"], want))

# Today's provisional row is out until final
rev_today = rev + [{"trading_date": "2026-12-12", "fut_rev_cr": 5, "opt_rev_cr": 9, "day_type": "MEDIUM", "source": "relay_eod"}]
s2, i2 = ab.build_sessions(comm, rev_today, "2026-12-12")
check("today's non-final row left out", i2["last_revenue"] == "2026-12-11")

m = ab.model(sessions, info)
check("rates carried", m["rates"] == {"futures": 210.0, "options": 4180.0})
worst = 0.0
nrows = 0
for grain in ab.GRAINS:
    g = m["grains"][grain]
    per = {p["key"]: p for p in g["periods"]}
    for p in g["periods"]:
        worst = max(worst, abs(p["fut"] + p["opt"] + p["recon"] - p["adr"]))
        worst = max(worst, abs(sum(x["fut"] for x in p["g"].values()) - p["fut"]))
    for cmp in ab.COMPARE:
        for row in g[cmp]:
            nrows += 1
            b = row["b"]
            p1, p0 = per[row["key"]], row.get("base") or per[row["vs"]]
            worst = max(worst, abs(b["fut"] + b["vol"] + b["price"] + b["recon"] - b["total"]),
                        abs(b["total"] - (p1["adr"] - p0["adr"])),
                        abs(b["vol"] + b["price"] - b["opt"]),
                        abs(sum(x["fut"] for x in b["g"].values()) - b["fut"]),
                        abs(sum(x["vol"] + x["price"] for x in b["g"].values()) - b["opt"]),
                        abs(sum(x["vol"] for x in b["g"].values()) - b["vol"] - b["mix"]))
# The payload is rounded to 4 dp, so the sums agree to a few 1e-4
check(f"every split adds up ({nrows} bridges, every grain and comparison)", nrows > 200 and worst < 5e-4, worst)

# Unrounded, the identity is exact
P = ab.build_periods(sessions, "month", info["last_revenue"], info["skipped"])
b = ab.bridge(P[-13], P[-1])
check("exact: fut + vol + price + recon = total", close(b["fut"] + b["vol"] + b["price"] + b["recon"], b["total"], 1e-12))
check("exact: groups add to the totals", close(sum(x["total"] for x in b["g"].values()), b["fut"] + b["opt"], 1e-12))
# Volume effect = L ln(N1/N0) by hand
L = (P[-1]["opt"] - P[-13]["opt"]) / math.log(P[-1]["opt"] / P[-13]["opt"])
check("volume effect is the log-mean weight on notional", close(b["vol"], L * math.log(P[-1]["notl"] / P[-13]["notl"]), 1e-12))
# A group with no options in one period: its whole options change is volume
cot = [p for p in ab.build_periods(sessions, "quarter") if p["key"] in ("2024-10-01", "2025-10-01", "2026-10-01")]
bc = ab.bridge(cot[0], cot[1])["g"]["OTHER"]
check("a group that stopped trading options: all volume, no price", bc["price"] == 0.0 and close(bc["vol"], cot[1]["g"]["OTHER"]["opt"] - cot[0]["g"]["OTHER"]["opt"]))

# Periods: partial flag, skipped count, labels, newest first
wk = m["grains"]["week"]
check("the latest week is to date", wk["periods"][-1]["partial"] is True and wk["periods"][-2]["partial"] is False)
check("skipped counted in its period", wk["periods"][-1]["skipped"] == 1)
check("bridges newest first", wk["prev"][0]["key"] == wk["periods"][-1]["key"])
check("yoy rows only where a year earlier exists", m["grains"]["quarter"]["yoy"][-1]["vs"] >= "2024-07-01")

# A period still trading is compared like for like: with the first as many sessions of the other
for grain in ab.GRAINS:
    for cmp in ab.COMPARE:
        g = m["grains"][grain]
        per = {p["key"]: p for p in g["periods"]}
        rows = g[cmp]
        if not rows:
            continue
        row, p = rows[0], per[rows[0]["key"]]
        full = [s for s in sessions if ab.period_key(s["date"], grain) == row["vs"]]
        base = row.get("base")
        check(f"{grain} {cmp}: the period to date has a like-for-like base",
              p["partial"] and base is not None and base["like_for_like"] is True and base["key"] == row["vs"], row.get("base"))
        if not base:
            continue
        n = p["sessions"]
        check(f"{grain} {cmp}: base = the first {n} of the {len(full)} sessions",
              base["sessions"] == n and base["of"] == len(full) and base["from"] == full[0]["date"] and base["to"] == full[n - 1]["date"],
              (base["sessions"], base["of"], base["to"]))
        check(f"{grain} {cmp}: base ADR is those sessions' average",
              abs(base["adr"] - round(sum(s["rev"] for s in full[:n]) / n, 4)) < 1e-9, base["adr"])
        check(f"{grain} {cmp}: bridged from the base, not the whole period",
              abs(row["b"]["total"] - (p["adr"] - base["adr"])) < 5e-4, row["b"]["total"])
        check(f"{grain} {cmp}: complete periods have no base", all("base" not in r for r in rows[1:]))

# like_for_like: none for a complete period, or when the other has no more sessions
P = ab.build_periods(sessions, "month", info["last_revenue"], info["skipped"])
by_m = {k: v for k, v in ab._by_period(sessions, "month").items()}
check("like_for_like: none for a complete period", ab.like_for_like(P[-2], P[-3], by_m[P[-3]["key"]], "month") is None)
short = dict(P[-1], sessions=len(by_m[P[-2]["key"]]))
check("like_for_like: none when the other period is no longer", ab.like_for_like(short, P[-2], by_m[P[-2]["key"]], "month") is None)

print(f"\n{failed} FAILED" if failed else "\nAll ADR bridge tests passed.")
sys.exit(1 if failed else 0)
