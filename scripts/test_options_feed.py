#!/usr/bin/env python3
"""Offline tests for the options feed view in api/models.py: the paper record summary and the
trade rows the Signals → Options page reads. No network.
Run:  python3 scripts/test_options_feed.py"""
import importlib.util
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
spec = importlib.util.spec_from_file_location("models", os.path.join(ROOT, "api", "models.py"))
md = importlib.util.module_from_spec(spec)
spec.loader.exec_module(md)

failed = 0


def check(name, got, want):
    global failed
    ok = got == want
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": got {got!r}, want {want!r}"))
    if not ok:
        failed += 1


trades = [
    {"variant": "v45_20", "book": "PCS", "shadow": False, "status": "closed", "ret": 0.30, "pnl_per_lot": 6000},
    {"variant": "v45_20", "book": "PCS", "shadow": False, "status": "closed", "ret": -0.10, "pnl_per_lot": -2000},
    {"variant": "v45_20", "book": "PCS", "shadow": False, "status": "open", "ret": None},
    {"variant": "v45_20", "book": "PCS", "shadow": True, "status": "closed", "ret": -0.50, "pnl_per_lot": -9000},
    {"variant": None, "book": "EVT_IFLY", "shadow": False, "event": True, "status": "closed", "ret": 0.12, "pnl_per_lot": 2400},
    {"id": "2026-11-23|missed", "status": "missed"},
]
s = md.summarise_trades(trades)
check("open, missed and unclosed trades are left out", sum(r["n"] for r in s), 4)
pcs = next(r for r in s if r["book"] == "PCS" and not r["shadow"])
check("mean return per trade", pcs["mean_ret"], 0.1)
check("hit rate", pcs["hit"], 0.5)
check("P&L per lot is summed", pcs["pnl_per_lot"], 4000)
check("worst and best", (pcs["worst"], pcs["best"]), (-0.1, 0.3))
check("shadow trades kept apart", [r["shadow"] for r in s if r["book"] == "PCS"], [False, True])
check("event trades grouped under 'event'", [r["variant"] for r in s if r["book"] == "EVT_IFLY"], ["event"])

row = md._trade_row({"id": "x", "status": "closed", "ret": 0.2, "record": {
    "legs": [{"strike": 3150.0, "type": "PE", "qty": -1, "entry_fill": 117.15, "exit_fill": 60.0, "security_id": 1}],
    "flags": ["late_exit"]}})
check("trade row keeps legs without broker ids", row["legs"], [{"strike": 3150.0, "type": "PE", "qty": -1, "fill": 117.15, "exit": 60.0}])
check("trade row keeps flags", row["flags"], ["late_exit"])
check("backtest references are Schedule B, signal > 0", (md.OPTIONS_BACKTEST["PCS"]["mean"], md.OPTIONS_BACKTEST["CDS"]["mean"]), (0.146, 0.235))

# ── The daily note counts a trade both trend variants took once (scripts/options_paper.py) ──
# options_paper imports pandas and lib.dhan_client at the top; skip where the local deps are missing.
try:
    import datetime as _dt
    op_spec = importlib.util.spec_from_file_location("options_paper", os.path.join(ROOT, "scripts", "options_paper.py"))
    op = importlib.util.module_from_spec(op_spec)
    op_spec.loader.exec_module(op)
except ImportError as e:
    op = None
    print(f"SKIP note tests: {e}")
if op:
    leg = lambda k, typ, q, f: {"strike": k, "type": typ, "qty": q, "entry_fill": f}
    pcs = [leg(3500.0, "PE", -1, 120.0), leg(3350.0, "PE", 1, 60.0)]
    cds = [leg(3500.0, "CE", 1, 110.0), leg(3700.0, "CE", -1, 40.0)]
    base = {"status": "closed", "shadow": False, "expiry": "2026-11-23", "entry_date": "2026-11-06"}
    closed = [{**base, "variant": v, "book": b, "legs": l, "ret": r}
              for v in ("v45_20", "v60_40") for b, l, r in (("CDS", cds, 0.3627), ("PCS", pcs, 0.4302))]
    check("identical trades under both variants count once", len(op.distinct_trades(closed)), 2)
    diff = closed[:2] + [{**closed[2], "legs": [leg(3600.0, "CE", 1, 80.0), leg(3800.0, "CE", -1, 30.0)], "ret": -0.2}]
    check("different strikes stay separate trades", len(op.distinct_trades(diff)), 3)
    sig = {v: {"signal": 0.1, "z": 0.8} for v in op.VARIANTS}
    note = op.note_text(_dt.datetime(2026, 11, 30, 15, 10), 3984.2, sig, "before_entry", "2026-12-29",
                        _dt.date(2026, 12, 14), _dt.date(2026, 12, 24), [], [], None, None, closed)
    check("note: 2 trades, counted once, 2/2 winners", note.splitlines()[-1],
          "Paper record: 2 closed trades (a trade both signals took counts once), mean +39.6% per trade, 2/2 winners.")

print(f"\n{failed} FAILED" if failed else "\nAll options feed tests passed.")
sys.exit(1 if failed else 0)
