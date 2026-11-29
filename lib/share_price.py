"""
MCX Ltd share-price rows (NSE: MCX.NS) from a yfinance download, for
mcx_share_price.

Both writers build their rows here, so they keep and skip the same rows:
  - lib/cron_valuation._refresh_recent_prices (last 7 days, every valuation
    cron: Vercel 19:30 IST and the local 07:00 recompute; upserts, so it
    overwrites stored rows)
  - scripts/price_refresh.fetch_prices (manual / price-updater agent; inserts
    dates not yet stored)

Stale rows: yfinance sometimes returns a placeholder bar with no trades whose
open = high = low = close = the previous session's close. It does this on NSE
holidays (2026-01-15, 05-01, 05-28, 06-26, 09-14, 10-02) and once on a real
session (2025-03-18: true close Rs 1,022.79, yfinance gave 17 Mar's Rs 992.0).
Those rows were cleaned by hand on 29 Nov 2026; this guard keeps them out.
The rule needs BOTH conditions: a thin but genuine day trades some volume, and
a flat bar with volume is a real (if quiet) session.
"""

PRICE_MIN = 500     # sanity bounds (INR); MCX dipped to ~904 in Mar 2025
PRICE_MAX = 20000


def _cell(row, col):
    """One value from a yfinance row. Newer yfinance returns (Price, Ticker)
    MultiIndex columns even for one ticker, so row[col] is a 1-item Series."""
    v = row[col]
    return float(v.iloc[0]) if hasattr(v, "iloc") else float(v)


def is_stale_yf_row(open_, high, low, close, volume):
    """yfinance's placeholder bar: volume 0 and open = high = low = close."""
    return volume == 0 and open_ == high == low == close


def yf_price_rows(df):
    """(rows, skipped) from a yfinance OHLCV frame.

    rows: mcx_share_price dicts (prices rounded to 2 dp, source 'yfinance').
    skipped: one message per dropped row (close out of bounds, or a stale
    yfinance placeholder), for the caller to log. Skips never raise.
    """
    rows, skipped = [], []
    for idx, row in df.iterrows():
        d = idx.strftime("%Y-%m-%d") if hasattr(idx, "strftime") else str(idx)[:10]
        close = _cell(row, "Close")
        if close < PRICE_MIN or close > PRICE_MAX:
            skipped.append(f"{d}: close ₹{close:.2f} outside bounds — skipped")
            continue
        r = {
            "trading_date": d,
            "open": round(_cell(row, "Open"), 2),
            "high": round(_cell(row, "High"), 2),
            "low": round(_cell(row, "Low"), 2),
            "close": round(close, 2),
            "adj_close": round(_cell(row, "Adj Close"), 2),
            "volume": int(_cell(row, "Volume")),
            "source": "yfinance",
        }
        if is_stale_yf_row(r["open"], r["high"], r["low"], r["close"], r["volume"]):
            skipped.append(f"{d}: stale yfinance row skipped "
                           f"(volume 0, open = high = low = close = ₹{r['close']:.2f})")
            continue
        rows.append(r)
    return rows, skipped
