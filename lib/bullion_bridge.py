"""
lib/bullion_bridge — gold and silver options: did fees move because more metal
traded, or because each kilogram carried more premium?

For two windows a -> b, per metal:
  quantity effect    = (kg/session b - kg/session a) x premium per kg a x fee rate
  premium/mix effect = kg/session b x (premium per kg b - premium per kg a) x fee rate
summed over gold (GOLD, GOLDM) and silver (SILVER, SILVERM). The two add up to the
change in bullion option fees per session. The method is the 12 Dec 2026 research
handover's (record mcx.bridge), which this reproduces exactly for Nov -> Dec 2026.

Windows are the first eight full sessions of each month (lib.calendar.
is_full_session, with premium on all four symbols): premium per kg is higher
early in the month than later in 27 of 27 months for gold and 26 of 27 for silver
(Sep 2024 - Nov 2026), so only the same phase of the monthly options cycle is
comparable. A day with a missing premium is left out, never read as zero.

kg = contracts (lots) x 1 / 0.1 / 30 / 5. mcx_commodity_daily.volume_lots is
quantity (kg for gold, tonnes for silver), not lots, and is not used.

Volume is a market-wide flow: it says nothing about who trades, commercial
exposure, or any category's share of premium.

Used by /api/commodity_dashboard (Revenue > Commodities) and
research/bullion_bridge_history.py.
"""
from collections import defaultdict

from lib.calendar import is_full_session
from lib.mcx_config import OPTIONS_RATE

FEE = 2 * OPTIONS_RATE / 1e7          # 0.000836 per crore of option premium
KG_PER_LOT = {"GOLD": 1.0, "GOLDM": 0.1, "SILVER": 30.0, "SILVERM": 5.0}
METAL = {"GOLD": "gold", "GOLDM": "gold", "SILVER": "silver", "SILVERM": "silver"}
METALS = ("gold", "silver")
EARLY = 8


def daily_bullion(rows):
    """{date: {"gold": [premium_cr, kg], "silver": [...]}} for full sessions with
    premium on all four bullion option symbols. rows: mcx_commodity_daily rows."""
    days = defaultdict(lambda: {"n": 0, "gold": [0.0, 0.0], "silver": [0.0, 0.0]})
    for r in rows:
        sym = r.get("commodity")
        if sym not in KG_PER_LOT or not str(r.get("instrument_type", "")).startswith("OPT"):
            continue
        d = days[r["trading_date"]]
        if r.get("premium_turnover_cr") is None:
            continue
        d["n"] += 1
        m = METAL[sym]
        d[m][0] += float(r["premium_turnover_cr"])
        d[m][1] += float(r.get("contracts") or 0) * KG_PER_LOT[sym]
    return {k: {m: v[m] for m in METALS} for k, v in days.items()
            if v["n"] == 4 and v["gold"][1] > 0 and v["silver"][1] > 0 and is_full_session(k)}


def month_windows(days):
    """{(month, phase): {"n", "gold": [prem, kg], "silver": [...]}} for phases
    'all', 'early' (first EIGHT sessions) and 'rest'; plus the sorted months."""
    by_month = defaultdict(list)
    for k in sorted(days):
        by_month[k[:7]].append(k)
    out = {}
    for m, ds in by_month.items():
        for ph, sel in (("all", ds), ("early", ds[:EARLY]), ("rest", ds[EARLY:])):
            if sel:
                out[m, ph] = {"n": len(sel), **{met: [sum(days[d][met][i] for d in sel) for i in (0, 1)]
                                                 for met in METALS}}
    return out, sorted(by_month)


def bridge(a, b):
    """(quantity effect, premium/mix effect, {metal: (kg change, premium-per-kg change)})
    in INR crore per session, a -> b."""
    q = p = 0.0
    detail = {}
    for met in METALS:
        (pa, ka), (pb, kb) = a[met], b[met]
        kda, kdb, ra, rb = ka / a["n"], kb / b["n"], pa / ka, pb / kb
        q += (kdb - kda) * ra * FEE
        p += kdb * (rb - ra) * FEE
        detail[met] = (kdb / kda - 1, rb / ra - 1)
    return q, p, detail


def shift_month(m, k):
    y, mo = map(int, m.split("-"))
    t = y * 12 + mo - 1 + k
    return f"{t // 12}-{t % 12 + 1:02d}"


def _window(w):
    out = {"sessions": w["n"],
           "fee_cr": round(sum(w[m][0] for m in METALS) / w["n"] * FEE, 4)}
    for met in METALS:
        prem, kg = w[met]
        out[f"{met}_kg"] = round(kg / w["n"], 1)
        out[f"{met}_inr_kg"] = round(prem * 1e7 / kg, 1)
    return out


def _effects(a, b):
    if a is None or b is None or a["n"] < EARLY or b["n"] < EARLY:
        return None
    q, p, _ = bridge(a, b)
    return {"quantity_cr": round(q, 4), "premium_cr": round(p, 4)}


def bullion_bridge_view(rows, months=13):
    """The last `months` months, newest last: each month's first eight full
    sessions (fees, kg and premium per kg by metal) and the quantity and premium
    effects against the month before and the same month a year earlier. A
    month with fewer than eight sessions so far is shown without comparisons."""
    w, ms = month_windows(daily_bullion(rows))
    out = []
    for m in ms[-months:]:
        e = w.get((m, "early"))
        if not e:
            continue
        out.append({
            "month": m,
            **_window(e),
            "vs_prev_month": _effects(w.get((shift_month(m, -1), "early")), e),
            "vs_year_ago": _effects(w.get((shift_month(m, -12), "early")), e),
        })
    return {"basis": "first eight full sessions of each month; INR crore per session",
            "fee_rate": FEE, "months": out}
