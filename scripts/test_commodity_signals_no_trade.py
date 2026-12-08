#!/usr/bin/env python3
"""
Commodity signals leave out mcx_commodity_daily rows with no turnover (a
contract that did not trade: MCX's historical report lists it with zeros, and
the old Dhan OI job wrote OI-only rows). Counted as 0 observations they turned
an illiquid complex's z-scores into noise (COTTON read STRONG_BUY at z 7.7 on
Rs 0.16 Cr, 3 Dec 2026). Also: recent / latest write only the table's last 30
sessions / last session, so a commodity whose trades stopped years ago is not
rewritten every night. Pure: the Supabase read and write are stubbed.
"""
import os, sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import lib.cron_commodity_signals as ccs   # noqa: E402
from lib.calendar import is_full_session  # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


def sessions(n, start=date(2026, 1, 5)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5 and is_full_session(d.isoformat()):
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


DATES = sessions(120)


def row(d, commodity, i, turnover, itype="FUTCOM", head="BASE METALS"):
    return {"trading_date": d, "commodity": commodity, "commodity_head": head,
            "instrument_type": itype, "contracts": 100 if turnover else 0,
            "volume_lots": (1000 + 7 * (i % 11)) if turnover else 0,
            "turnover_cr": turnover, "premium_turnover_cr": 0,
            "open_interest": 1000 + i, "oi_value_cr": 500 + 9 * (i % 13)}


def zinc(i, d):
    return row(d, "ZINC", i, 500 + 13 * (i % 17))


def run(data, mode="backfill"):
    """Run with a fake fetch_all that records its params and returns `data`
    unfiltered, so the module's own turnover > 0 guard is what is tested."""
    written, calls = [], []

    def fake_fetch(table, select, params="", **k):
        calls.append(params)
        return list(data)
    real_fetch, real_up = ccs.fetch_all, ccs.upsert_batches
    ccs.fetch_all = fake_fetch
    ccs.upsert_batches = lambda table, rs, **k: (written.extend(rs), [])[1]
    try:
        ccs.compute_commodity_signals(mode=mode)
    finally:
        ccs.fetch_all, ccs.upsert_batches = real_fetch, real_up
    return {(r["trading_date"], r["commodity"]): r for r in written}, calls


print("[1] the read asks PostgREST for turnover > 0")
_, calls = run([zinc(i, d) for i, d in enumerate(DATES)])
check("params carry turnover_cr=gt.0", any("turnover_cr=gt.0" in c for c in calls), str(calls))

print("[2] a no-trade row does not change any signal")
clean = [zinc(i, d) for i, d in enumerate(DATES)]
# COTTON: an illiquid complex, trading Rs 60-90 Cr on 2 sessions in 3 (80
# rows, enough for the 60-row filter), with a zero row or a NULL-turnover row
# on the others.
cotton_trades = [row(d, "COTTON", i, 60 + (i % 7) * 5, head="AGRI COMMODITIES")
                 for i, d in enumerate(DATES) if i % 3 != 1]
zeros = [row(d, "COTTON", i, 0, head="AGRI COMMODITIES")
         for i, d in enumerate(DATES) if i % 3 == 1 and i % 2 == 0]
nulls = [row(d, "COTTON", i, None, head="AGRI COMMODITIES")
         for i, d in enumerate(DATES) if i % 3 == 1 and i % 2 == 1]
zinc_zero_legs = [row(d, "ZINC", i, 0, itype="OPTFUT") for i, d in enumerate(DATES)]
with_zero, _ = run(clean + cotton_trades + zeros + nulls + zinc_zero_legs)
without, _ = run(clean + cotton_trades)
check("same keys with and without no-trade rows", set(with_zero) == set(without),
      f"{len(with_zero)} vs {len(without)}")
same = all(with_zero[k][f] == without[k][f] for k in set(without) & set(with_zero)
           for f in ("turnover_zscore", "volume_zscore", "oi_zscore", "composite_z", "commodity_signal"))
check("z-scores and signals identical", same)
cot = sorted(k for k in with_zero if k[1] == "COTTON")
check("COTTON gets rows only on its trading days",
      {k[0] for k in cot} == {r["trading_date"] for r in cotton_trades}, f"{len(cot)} rows")
zero_sig = [k for k in with_zero if with_zero[k]["total_turnover_cr"] <= 0]
check("no signal row with zero turnover", not zero_sig, str(zero_sig[:3]))
# A zero OPTFUT leg must not reach the OI-missing rule either (FUTCOM only).
last = max(k for k in with_zero if k[1] == "ZINC")
check("ZINC OI z unaffected by zero legs", with_zero[last]["oi_zscore"] == without[last]["oi_zscore"])

print("[3] recent / latest write only the table's last sessions")
# OLDIDX traded 70 sessions at the start, then nothing: it passes the 60-row and
# turnover filters, but its rows are far older than the table's last 30 sessions.
old_idx = [row(d, "OLDIDX", i, 200 + 11 * (i % 9), itype="FUTIDX", head="INDEX")
           for i, d in enumerate(DATES[:70])]
rec, _ = run(clean + old_idx, mode="recent")
check("recent: nothing written for a commodity that stopped trading",
      not any(k[1] == "OLDIDX" for k in rec))
check("recent: ZINC gets exactly the last 30 sessions",
      sorted(k[0] for k in rec if k[1] == "ZINC") == DATES[-30:])
lat, _ = run(clean + old_idx, mode="latest")
check("latest: only the last session", sorted(lat) == [(DATES[-1], "ZINC")], str(sorted(lat)))
bf, _ = run(clean + old_idx, mode="backfill")
check("backfill still writes the old commodity's history",
      sum(1 for k in bf if k[1] == "OLDIDX") == 70)

print()
if FAILED:
    print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
    sys.exit(1)
print("All tests passed.")
