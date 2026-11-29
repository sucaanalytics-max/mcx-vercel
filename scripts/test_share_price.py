#!/usr/bin/env python3
"""
Offline tests for the mcx_share_price stale-row guard (lib/share_price.py) and
its two writers: lib/cron_valuation._refresh_recent_prices and
scripts/price_refresh.fetch_prices.

yfinance sometimes returns a placeholder bar on NSE holidays (and once, on
2025-03-18, on a real session): volume 0 and open = high = low = close = the
previous close. Eight such rows were found in mcx_share_price on 29 Nov 2026
and fixed by hand; the guard skips them so the 7-day upsert can't put one back.

yfinance and Supabase are faked; no network.
Run:  python3 scripts/test_share_price.py
"""
import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
from lib.share_price import yf_price_rows, is_stale_yf_row
import lib.cron_valuation as cv
import scripts.price_refresh as pr

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


COLS = ["Adj Close", "Close", "High", "Low", "Open", "Volume"]
# The pattern (illustrative prices): a session, then the Gandhi Jayanti NSE
# holiday as a placeholder copying its close with no volume.
BARS = [
    ("2026-10-01", [1921.5, 1921.5, 1934.0, 1898.25, 1902.0, 812345]),   # normal session
    ("2026-10-02", [1921.5, 1921.5, 1921.5, 1921.5, 1921.5, 0]),         # stale placeholder
]


def frame(bars, multi=False):
    idx = pd.DatetimeIndex([d for d, _ in bars])
    df = pd.DataFrame([v for _, v in bars], index=idx, columns=COLS)
    df["Volume"] = df["Volume"].astype("int64")
    if multi:   # newer yfinance: (Price, Ticker) columns even for one ticker
        df.columns = pd.MultiIndex.from_tuples([(c, "MCX.NS") for c in COLS], names=["Price", "Ticker"])
    return df


def dates(rows):
    return [r["trading_date"] for r in rows]


# 1. The rule needs both conditions.
check("stale: volume 0 and a flat bar", is_stale_yf_row(992.0, 992.0, 992.0, 992.0, 0))
check("kept: volume 0 but the price moved", not is_stale_yf_row(990.0, 995.0, 988.0, 992.0, 0))
check("kept: flat bar that traded (genuine quiet day)", not is_stale_yf_row(992.0, 992.0, 992.0, 992.0, 150))

# 2. One stale row and one normal row through the shared row builder, both column shapes.
for multi in (False, True):
    tag = "MultiIndex" if multi else "flat"
    rows, skipped = yf_price_rows(frame(BARS, multi))
    check(f"[{tag}] normal row kept, stale row dropped", dates(rows) == ["2026-10-01"], dates(rows))
    check(f"[{tag}] normal row values", rows and rows[0] == {
        "trading_date": "2026-10-01", "open": 1902.0, "high": 1934.0, "low": 1898.25,
        "close": 1921.5, "adj_close": 1921.5, "volume": 812345, "source": "yfinance"}, rows)
    check(f"[{tag}] stale row logged", len(skipped) == 1 and skipped[0].startswith("2026-10-02")
          and "stale yfinance row skipped" in skipped[0], skipped)

# 3. Genuine thin days survive; the existing price bounds still apply.
edge = [
    ("2026-11-02", [1000.0, 1000.0, 1004.0, 998.0, 1001.0, 0]),     # volume 0, price moved -> kept
    ("2026-11-03", [1000.0, 1000.0, 1000.0, 1000.0, 1000.0, 37]),   # flat bar, some volume -> kept
    ("2026-11-04", [450.0, 450.0, 450.0, 450.0, 450.0, 5000]),      # below PRICE_MIN -> skipped
]
rows, skipped = yf_price_rows(frame(edge))
check("thin genuine days kept", dates(rows) == ["2026-11-02", "2026-11-03"], dates(rows))
check("out-of-bounds close still skipped (not as stale)",
      len(skipped) == 1 and "outside bounds" in skipped[0] and "stale" not in skipped[0], skipped)


# 4. Both writers use the guard (fake yfinance module + fake Supabase upsert).
def fake_yfinance(df):
    mod = types.ModuleType("yfinance")
    mod.download = lambda *a, **k: df
    return mod


real_yf = sys.modules.get("yfinance")
sys.modules["yfinance"] = fake_yfinance(frame(BARS, multi=True))
try:
    upserted = []
    real_upsert = cv.upsert_batches
    cv.upsert_batches = lambda table, rows: (upserted.append((table, list(rows))), [])[1]
    try:
        log = []
        cv._refresh_recent_prices(log)
    finally:
        cv.upsert_batches = real_upsert
    got = [(t, dates(r)) for t, r in upserted]
    check("valuation cron upserts only the normal row", got == [("mcx_share_price", ["2026-10-01"])], got)
    check("valuation cron logs the skip (non-fatal)",
          any("stale yfinance row skipped" in m for m in log)
          and not any("failed" in m for m in log), log)

    prices = pr.fetch_prices("2026-10-01", "2026-10-03", max_retries=1)
    check("price_refresh.fetch_prices returns only the normal row", dates(prices) == ["2026-10-01"], prices)
finally:
    if real_yf is not None:
        sys.modules["yfinance"] = real_yf
    else:
        sys.modules.pop("yfinance", None)

print(f"\n{'ALL PASSED' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
