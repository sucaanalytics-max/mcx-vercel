#!/usr/bin/env python3
"""
Gold and silver options: did fee growth come from more metal traded or a higher
premium per kg? Every month since Sep 2024 (12 Dec 2026).

Extends the 12 Dec 2026 handover's mcx.bridge (one comparison: the first eight
full sessions of Nov 2026 against those of Dec 2026) to every month for which
mcx_commodity_daily has premium (from 2 Sep 2024). Same method, so the
handover's numbers reproduce exactly for Nov -> Dec 2026:

  quantity effect   = (kg/day b - kg/day a) x premium per kg a x 0.000836
  premium/mix effect = kg/day b x (premium per kg b - premium per kg a) x 0.000836

per metal, summed. kg = contracts (lots) x 1 / 0.1 / 30 / 5 for GOLD / GOLDM /
SILVER / SILVERM. `volume_lots` is NOT lots (it is quantity: kg for gold,
tonnes for silver) and is not used.

Sessions: weekdays that are full sessions (lib.calendar.is_full_session: no
part-day, special or weekend session) with premium on all four symbols. A day
with a missing premium is dropped, never read as zero.

Comparisons: month on month and year on year on the first eight such sessions
(same phase of the monthly options cycle), year on year on full months, and the
first eight sessions against the rest of each month.

Not pre-registered and descriptive: it says what moved, not why. Option volume
is a flow for the whole market, not commercial exposure or a client count.

The method lives in lib/bullion_bridge.py (also behind Revenue > Commodities).

Read-only (Supabase reads). Usage:
  scripts/mcx_uv.sh python -I research/bullion_bridge_history.py [--to 2026-12-10]
"""
import os, sys, argparse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib.mcx_config import supabase_read_all  # noqa: E402
from lib.bullion_bridge import daily_bullion, month_windows, bridge, shift_month as shift, FEE  # noqa: E402


def load(start, end):
    rows = supabase_read_all(
        "mcx_commodity_daily",
        "select=trading_date,commodity,instrument_type,contracts,premium_turnover_cr"
        "&instrument_type=eq.OPTFUT&commodity=in.(GOLD,GOLDM,SILVER,SILVERM)"
        f"&trading_date=gte.{start}&trading_date=lte.{end}&order=trading_date.asc",
        max_rows=20000)
    days = daily_bullion(rows)
    dropped = sorted({r["trading_date"] for r in rows} - set(days))
    return days, dropped


def windows(days):
    return month_windows(days)


def table(title, pairs, ph, w):
    print(f"\n## {title}")
    print("from     to        qty      prem     net   gold kg  gold/kg  silv kg  silv/kg  larger")
    res = []
    for a, b in pairs:
        if (a, ph) not in w or (b, ph) not in w:
            continue
        if ph == "all" and w[b, ph]["n"] < 15:      # skip a month still in progress
            continue
        q, p, o = bridge(w[a, ph], w[b, ph])
        res.append((q, p))
        print(f"{a}  {b}  {q:+7.3f}  {p:+7.3f}  {q + p:+6.3f}  {o['gold'][0]:+6.0%}  {o['gold'][1]:+6.0%}"
              f"  {o['silver'][0]:+6.0%}  {o['silver'][1]:+6.0%}  {'premium' if abs(p) > abs(q) else 'quantity'}")
    n = len(res)
    print(f"-> {n} comparisons: premium effect larger in {sum(abs(p) > abs(q) for q, p in res)}, "
          f"quantity effect positive in {sum(q > 0 for q, p in res)}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="start", default="2024-09-02")
    ap.add_argument("--to", dest="end", default="2026-12-10")
    a = ap.parse_args()
    days, dropped = load(a.start, a.end)
    print(f"{len(days)} full weekday sessions with premium on all four symbols; "
          f"{len(dropped)} dates dropped (part-day, special, weekend or missing premium): "
          f"{', '.join(dropped)}")
    w, months = windows(days)
    table("Month on month, first eight sessions", [(shift(m, -1), m) for m in months], "early", w)
    table("Year on year, first eight sessions", [(shift(m, -12), m) for m in months], "early", w)
    table("Year on year, full months", [(shift(m, -12), m) for m in months], "all", w)

    print("\n## Premium per kg, first eight sessions vs the rest of the month")
    g = s = n = 0
    for m in months:
        if (m, "rest") not in w:
            continue
        e, r = w[m, "early"], w[m, "rest"]
        n += 1
        g += e["gold"][0] / e["gold"][1] > r["gold"][0] / r["gold"][1]
        s += e["silver"][0] / e["silver"][1] > r["silver"][0] / r["silver"][1]
    print(f"{n} months: early higher for gold in {g}, for silver in {s}")

    def pool(ms):
        t = {"n": 0, "gold": [0.0, 0.0], "silver": [0.0, 0.0]}
        for m in ms:
            t["n"] += w[m, "all"]["n"]
            for met in ("gold", "silver"):
                t[met][0] += w[m, "all"][met][0]
                t[met][1] += w[m, "all"][met][1]
        return t
    A = pool(["2024-10", "2024-11", "2024-12", "2025-01", "2025-02", "2025-03"])
    B = pool(["2026-06", "2026-07", "2026-08", "2026-09", "2026-10", "2026-11"])
    q, p, o = bridge(A, B)
    fee = lambda t: (t["gold"][0] + t["silver"][0]) / t["n"] * FEE  # noqa: E731
    print(f"\n## Oct 2024-Mar 2025 -> Jun-Nov 2026, full months\nbullion option fees "
          f"{fee(A):.3f} -> {fee(B):.3f} cr/session: quantity {q:+.3f}, premium/mix {p:+.3f}; "
          f"gold kg {o['gold'][0]:+.0%}, gold premium/kg {o['gold'][1]:+.0%}; "
          f"silver kg {o['silver'][0]:+.0%}, silver premium/kg {o['silver'][1]:+.0%}")


if __name__ == "__main__":
    main()
