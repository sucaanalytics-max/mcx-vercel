#!/usr/bin/env python3
"""
/api/mcxprice's change_pct is measured from NSE's official previous close.
yfinance's fast_info.previous_close is the prior day's last hourly bar
(4100.30 on 8 Dec 2026, when NSE closed at 4116.00), which put the Fair value
page's "% today" about 0.4 points too high. regular_market_previous_close comes
from the daily series. yfinance is stubbed: no network.
"""
import os, sys, types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import api.mcxprice as mcxprice  # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


class FakeTicker:
    """fast_info as yfinance 1.2 returned it at 14:50 IST on 9 Dec 2026."""
    def __init__(self, _sym):
        self.fast_info = {"last_price": 4115.2, "previous_close": 4100.3,
                          "regular_market_previous_close": 4116.0}


sys.modules["yfinance"] = types.SimpleNamespace(Ticker=FakeTicker)
got = mcxprice._fetch_yfinance()
check("price is the last price", got[0] == 4115.2, str(got))
check("change is against the official close (4116.00): -0.02%, not +0.36%", got[1] == -0.02, str(got))

print()
if FAILED:
    print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
    sys.exit(1)
print("All tests passed.")
