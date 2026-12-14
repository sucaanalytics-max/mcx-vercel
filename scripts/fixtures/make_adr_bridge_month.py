#!/usr/bin/env python3
"""Writes scripts/fixtures/adr_bridge_month.json, the payload scripts/test_drivers_js.js reads:
lib/adr_bridge.py's month grain on synthetic sessions, 1 Jun - 10 Dec 2026 (weekdays, special
sessions left out), so Dec 2026 is a month to date compared like for like. Deterministic.
Run:  python3 scripts/fixtures/make_adr_bridge_month.py"""
import json
import os
import random
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(os.path.dirname(HERE)))
from lib import adr_bridge as ab
from lib.calendar import MCX_SPECIAL_SESSIONS

SYMS = [("GOLD", 1.0), ("SILVER", 0.8), ("CRUDEOIL", 1.5), ("NATURALGAS", 0.9), ("COPPER", 0.3), ("COTTON", 0.01)]


def main():
    rnd = random.Random(11)
    comm, rev = [], []
    d = date(2026, 6, 1)
    while d <= date(2026, 12, 10):
        iso = d.isoformat()
        if d.weekday() < 5 and iso not in MCX_SPECIAL_SESSIONS:
            fut_n = opt_p = 0.0
            for sym, w in SYMS:
                f = w * 20000 * rnd.uniform(0.6, 1.4)
                n = w * 150000 * rnd.uniform(0.5, 1.6)
                p = n * rnd.uniform(0.006, 0.02)
                comm.append({"trading_date": iso, "commodity": sym, "instrument_type": "FUTCOM", "turnover_cr": f})
                comm.append({"trading_date": iso, "commodity": sym, "instrument_type": "OPTFUT", "turnover_cr": n, "premium_turnover_cr": p})
                fut_n += f
                opt_p += p
            rev.append({"trading_date": iso, "fut_rev_cr": ab.fut_rev(fut_n) + rnd.uniform(-0.03, 0.03),
                        "opt_rev_cr": ab.opt_rev(opt_p), "day_type": "MEDIUM", "source": "bhav_reconcile"})
        d += timedelta(days=1)
    sessions, info = ab.build_sessions(comm, rev, "2026-12-11")
    out = {"success": True, "grain": "month", **ab.model(sessions, info, ("month",))}
    with open(os.path.join(HERE, "adr_bridge_month.json"), "w") as f:
        json.dump(out, f, separators=(",", ":"))


if __name__ == "__main__":
    main()
