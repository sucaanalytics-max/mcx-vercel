#!/usr/bin/env python3
"""
MCX Share Price Refresh — yfinance → Supabase
Fetches MCX Ltd (NSE: MCX) daily OHLCV from Yahoo Finance and upserts to Supabase.

Usage:
  python3 scripts/price_refresh.py                # refresh last 7 days
  python3 scripts/price_refresh.py --backfill 400 # backfill N calendar days
  python3 scripts/price_refresh.py 2026-02-20     # refresh specific date
"""
import sys, os, time, urllib.error
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib.calendar import now_ist  # noqa: E402  (naive IST wall clock)
from lib.supabase import get_rows, post_rows, patch_rows  # noqa: E402
# Row building, price bounds and the stale-row guard (shared with the cron).
from lib.share_price import yf_price_rows  # noqa: E402
TICKER = "MCX.NS"
TABLE = "mcx_share_price"


# ── Supabase helpers ────────────────────────────────────────────────────────
def supabase_get(date_iso):
    """The stored price row for this date, or None (also on a read error)."""
    try:
        rows = get_rows(TABLE, f"?trading_date=eq.{date_iso}&limit=1", timeout=10)
        return rows[0] if rows else None
    except Exception:
        return None


def supabase_upsert(row):
    """Upsert one price row: POST merge-duplicates, PATCH when it already exists (409)."""
    try:
        post_rows(TABLE, row, timeout=10)
        return True
    except urllib.error.HTTPError as e:
        if e.code == 409:
            patch_rows(TABLE, f"?trading_date=eq.{row['trading_date']}", row, timeout=10,
                       prefer="resolution=merge-duplicates")
            return True
        raise


# ── yfinance fetch ──────────────────────────────────────────────────────────
def fetch_prices(start_date, end_date, max_retries=3):
    """Fetch MCX.NS OHLCV data from yfinance for the given date range.
    Returns list of dicts with trading_date, open, high, low, close, adj_close, volume."""
    import yfinance as yf

    for attempt in range(max_retries):
        try:
            df = yf.download(
                TICKER,
                start=start_date,
                end=end_date,
                auto_adjust=False,
                progress=False,
            )
            if df is None or df.empty:
                print(f"  ⚠ yfinance returned no data (attempt {attempt+1}/{max_retries})")
                time.sleep(3 * (attempt + 1))
                continue

            # Shared with the valuation cron: bounds + the stale-row guard.
            results, skipped = yf_price_rows(df)
            for msg in skipped:
                print(f"  ⚠ {msg}")
            return results

        except Exception as e:
            print(f"  ✗ yfinance error (attempt {attempt+1}/{max_retries}): {e}")
            time.sleep(3 * (attempt + 1))

    return []


# ── Main logic ──────────────────────────────────────────────────────────────
def refresh_prices(start_date, end_date):
    """Fetch prices and upsert to Supabase, skipping dates we already have."""
    prices = fetch_prices(start_date, end_date)
    if not prices:
        print("  ✗ No prices fetched from yfinance")
        return 0

    inserted = 0
    for p in prices:
        date_iso = p["trading_date"]
        existing = supabase_get(date_iso)
        if existing:
            print(f"  · {date_iso}: ₹{p['close']:.2f} — already in DB, skipping")
            continue

        try:
            supabase_upsert(p)
            print(f"  ✓ {date_iso}: ₹{p['close']:.2f} (vol: {p['volume']:,})")
            inserted += 1
        except Exception as e:
            print(f"  ✗ {date_iso}: upsert failed — {e}")

    return inserted


def main():
    print(f"═══ MCX Share Price Refresh ({TICKER}) ═══")
    print(f"    Time: {now_ist().strftime('%Y-%m-%d %H:%M IST')}")

    if len(sys.argv) > 1 and sys.argv[1] == "--backfill":
        days = int(sys.argv[2]) if len(sys.argv) > 2 else 400
        end_date = now_ist().strftime("%Y-%m-%d")
        start_date = (now_ist() - timedelta(days=days)).strftime("%Y-%m-%d")
        print(f"    Mode: backfill {days} days ({start_date} → {end_date})")
    elif len(sys.argv) > 1:
        # Specific date
        target = sys.argv[1]
        start_date = target
        end_date = (datetime.strptime(target, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
        print(f"    Mode: single date {target}")
    else:
        # Default: last 7 days
        end_date = (now_ist() + timedelta(days=1)).strftime("%Y-%m-%d")
        start_date = (now_ist() - timedelta(days=7)).strftime("%Y-%m-%d")
        print(f"    Mode: last 7 days ({start_date} → {end_date})")

    count = refresh_prices(start_date, end_date)
    print(f"\n    Done — {count} new rows inserted")


if __name__ == "__main__":
    main()
