"""
lib/options_yield — did options revenue move because more was traded, or because
each rupee of contracts carried more premium?

MCX charges on options premium, so its fee per rupee of contract value rises and
falls with the premium rate (premium / contract value). For two windows a -> b and
each commodity (the page's five and OTHERS):
  trading effect = (value/session b - value/session a) x premium rate a x fee rate
  premium effect = value/session b x (premium rate b - premium rate a) x fee rate
They add up to the change in that commodity's options revenue per session; the
totals are the sums over commodities, so a move of trading towards a commodity
with thinner premium counts as trading, not as a fall in premium. The method is
lib/bullion_bridge.py's, on contract value instead of kilograms.

Windows: the last WINDOW sessions against the WINDOW ending LAG sessions earlier
(the Signals page's revenue link), and the WINDOW ending a year before. Premium
decays into expiry, so each window carries how many crude, gold and silver
options expiries it holds, and any special session (Muhurat, Budget day) in it.
Contract value and premium both follow prices: this is not a count of contracts.

Used by /api/commodity_dashboard (Commodities).
"""
from collections import defaultdict

from lib.calendar import (CRUDE_OPTIONS_EXPIRIES, GOLD_OPTIONS_EXPIRIES, MCX_SPECIAL_SESSIONS,
                          SILVER_OPTIONS_EXPIRIES)
from lib.mcx_config import OPTIONS_RATE

FEE = 2 * OPTIONS_RATE / 1e7          # per crore of option premium, both sides
WINDOW, LAG = 45, 20
EXPIRIES = {"CRUDEOIL": CRUDE_OPTIONS_EXPIRIES, "GOLD": GOLD_OPTIONS_EXPIRIES,
            "SILVER": SILVER_OPTIONS_EXPIRIES}


def daily_options(rows, bucket):
    """{date: {commodity: [contract value, premium]}} in INR crore, with every session
    in rows present (a session with no options is an empty day, not a missing one)."""
    days = {}
    for r in rows:
        inst = r.get("instrument_type")
        if inst not in ("FUTCOM", "FUTIDX", "OPTFUT", "OPTIDX"):
            continue
        d = days.setdefault(r["trading_date"], defaultdict(lambda: [0.0, 0.0]))
        if inst.startswith("OPT"):
            cell = d[bucket(r["commodity"])]
            cell[0] += float(r.get("turnover_cr") or 0)
            cell[1] += float(r.get("premium_turnover_cr") or 0)
    return days


def _window(days, dates):
    """Per-session [contract value, premium] by commodity, or None when a day traded
    options with no premium stored (before Sep 2024): that is missing, not zero."""
    out = defaultdict(lambda: [0.0, 0.0])
    for dt in dates:
        cells = days[dt].values()
        if sum(c[0] for c in cells) > 0 and sum(c[1] for c in cells) <= 0:
            return None
        for k, (value, prem) in days[dt].items():
            out[k][0] += value / len(dates)
            out[k][1] += prem / len(dates)
    return {"from": dates[0], "to": dates[-1], "by": dict(out),
            "expiries": {k: sum(dates[0] <= e <= dates[-1] for e in ex) for k, ex in EXPIRIES.items()},
            "special": [d for d in dates if d in MCX_SPECIAL_SESSIONS]}


def _rate(cell):
    return cell[1] / cell[0] if cell and cell[0] > 0 else None


def _pct(cell):
    r = _rate(cell)
    return None if r is None else round(r * 100, 4)


def effects(a, b):
    """(trading effect, premium effect) in INR crore a session, for [value, premium] a -> b.
    A commodity new to options, or gone from them, is all trading: it has one rate only."""
    ra, rb = _rate(a), _rate(b)
    if ra is None or rb is None:
        return ((b[1] if b else 0.0) - (a[1] if a else 0.0)) * FEE, 0.0
    return (b[0] - a[0]) * ra * FEE, b[0] * (rb - ra) * FEE


def options_yield_view(rows, bucket, window=WINDOW, lag=LAG):
    """The page's options split, or None with fewer than window + lag sessions of premium."""
    days = daily_options(rows, bucket)
    dates = sorted(days)
    if len(dates) < window + lag:
        return None
    now, before = _window(days, dates[-window:]), _window(days, dates[-window - lag:-lag])
    if now is None or before is None:
        return None
    last = dates[-1]
    ago_last = f"{int(last[:4]) - 1}{last[4:]}"          # text compare: 29 Feb needs no special case
    ago_dates = [d for d in dates if d <= ago_last][-window:]
    ago = _window(days, ago_dates) if len(ago_dates) == window else None

    out, trading, premium = {}, 0.0, 0.0
    for k in sorted(set(now["by"]) | set(before["by"])):
        a, b = before["by"].get(k), now["by"].get(k)
        t, p = effects(a, b)
        trading, premium = trading + t, premium + p
        out[k] = {"trading_cr": round(t, 4), "premium_cr": round(p, 4),
                  "rate_pct": _pct(b), "rate_before_pct": _pct(a),
                  "rate_year_ago_pct": _pct(ago["by"].get(k)) if ago else None}

    def total(w):
        return [sum(c[i] for c in w["by"].values()) for i in (0, 1)] if w else None

    def meta(w):
        return {k: w[k] for k in ("from", "to", "expiries", "special")} if w else None

    return {
        "window": window, "lag": lag, "fee_rate": FEE,
        "now": meta(now), "before": meta(before), "year_ago": meta(ago),
        "commodities": out,
        "total": {"trading_cr": round(trading, 4), "premium_cr": round(premium, 4),
                  "rate_pct": _pct(total(now)), "rate_before_pct": _pct(total(before)),
                  "rate_year_ago_pct": _pct(total(ago))},
        "next_expiries": {k: min((e for e in ex if e > last), default=None) for k, ex in EXPIRIES.items()},
    }
