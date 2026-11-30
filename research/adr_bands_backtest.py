#!/usr/bin/env python3
"""ADR bands: what each signal would have made if traded (descriptive, not pre-registered).

Run:
  scripts/mcx_uv.sh --extra research python -I research/adr_bands_backtest.py [OUT_JSON]
Write-up: docs/ADR_Bands_Backtest_Results.md.

Same data, sample, bands (M45 = actual / predicted, fitted on prior days only) and timing as
research/adr_bands_followup.py: a signal on revenue day i is known after 23:30, so a trade
enters at the close of day i+1. MCX share, cash earns nothing, costs 0.125% per side
(0.25% per round trip, delivery STT + charges, rounded up).

Also prints a sensitivity table (trades 1 or 2 days later, higher costs).

Strategies, fixed before the run:
  BH  Buy and hold over the sample.
  TU  Turning up (ADR10 > ADR45 and M45 z <= -1): buy on a new signal, hold 20 trading days,
      then cash. Signals while in a trade are ignored.
  TR  Logic tree (turning up + R45 z <= -1 + close <= house base case): same holding rule.
  RT  Revenue trend: hold the share on every day after ADR10 > ADR45, cash otherwise.
  ST  Trim when stretched: hold the share except on days after ADR10 < ADR45 and M45 z >= +1.
  SH  Bet on a fall: short for 20 trading days after a new "stretched and slowing" signal.
"""
from __future__ import annotations
import sys, json, math
from datetime import date
from pathlib import Path
REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO)); sys.path.insert(0, str(REPO / "research"))
import numpy as np
import adr_bands_followup as F
from lib import strategy_bands as sb, house_model as hm
from lib.mcx_config import DILUTED_SHARES_CR

COST = 0.00125   # per side
HOLD = 20


def main():
    rev_rows, price_rows = F.load()
    dates = [d for d, _ in rev_rows]
    rev = [v for _, v in rev_rows]
    close = sb.align_close(dates, price_rows)
    adr = {w: sb.rolling_mean(rev, w) for w in (10, 20, 45)}
    N = len(dates)
    V = {f"{f}{w}": F.fit_variant(f, adr[w], close) for w in F.WINDOWS for f in F.FORMS}
    common = [i for i in range(N) if all(V[k][i] for k in V) and adr[10][i] is not None]
    assert common == list(range(common[0], common[-1] + 1)), "common sample has holes"
    first, last = common[0], common[-1]

    ratio10 = lambda i: adr[10][i] / adr[45][i]
    z = lambda k, i: V[k][i][1]
    inp0 = hm.default_inputs()
    base_case = lambda i: hm.house_calc({**inp0, "adr_fy28": adr[45][i]}, DILUTED_SHARES_CR,
                                        date.fromisoformat(dates[i]))["today"]["base"]
    sig = {
        "TU": lambda i: ratio10(i) > 1 and z("M45", i) <= -1,
        "TR": lambda i: ratio10(i) > 1 and z("M45", i) <= -1 and z("R45", i) <= -1 and close[i] <= base_case(i),
        "RT": lambda i: ratio10(i) > 1,
        "STR": lambda i: ratio10(i) < 1 and z("M45", i) >= 1,
    }
    on = {k: {i: bool(f(i)) for i in common} for k, f in sig.items()}

    # Position held over the interval (close k -> close k+1), for k = first+1 .. last-1.
    # It is decided by the signal on day k-1 (entry at close k).
    ks = list(range(first + 1, last))

    def fixed_hold(key, side):
        pos, trades, until, prev = {}, [], -1, False
        for k in ks:
            i = k - 1
            start = on[key][i] and not prev
            prev = on[key][i]
            if k >= until and start:
                exit_k = k + HOLD
                trades.append({"signal": dates[i], "entry": dates[k], "exit": dates[min(exit_k, last)],
                               "entry_px": close[k], "exit_px": close[min(exit_k, last)],
                               "open": exit_k > last})
                until = exit_k
            pos[k] = side if k < until else 0
        return pos, trades

    def state_hold(key, invert):
        return {k: (0 if on[key][k - 1] else 1) if invert else (1 if on[key][k - 1] else 0) for k in ks}, None

    strategies = {
        "BH": ({k: 1 for k in ks}, None),
        "TU": fixed_hold("TU", 1),
        "TR": fixed_hold("TR", 1),
        "RT": state_hold("RT", False),
        "ST": state_hold("STR", True),
        "SH": fixed_hold("STR", -1),
    }

    out = {"sample": [dates[first], dates[last]], "days": len(ks), "cost_per_side": COST, "strategies": {}}
    for name, (pos, trades) in strategies.items():
        eq, peak, mdd, prevp, ncost = 1.0, 1.0, 0.0, 0, 0
        curve = []
        for k in ks:
            p = pos[k]
            if p != prevp:
                eq *= 1 - COST * abs(p - prevp); ncost += abs(p - prevp)
            eq *= 1 + p * (close[k + 1] / close[k] - 1)
            peak = max(peak, eq); mdd = min(mdd, eq / peak - 1)
            prevp = p
            curve.append([dates[k + 1], eq])
        if prevp:
            eq *= 1 - COST * abs(prevp); ncost += abs(prevp)
            curve[-1][1] = eq
        # Round trips from position changes (state strategies)
        rt = []
        if trades is None:
            cur = None
            for k in ks:
                if pos[k] and cur is None:
                    cur = k
                if not pos[k] and cur is not None:
                    rt.append((cur, k)); cur = None
            if cur is not None:
                rt.append((cur, last))
            trades = [{"entry": dates[a], "exit": dates[b], "entry_px": close[a], "exit_px": close[b],
                       "open": b == last and pos[last - 1] != 0} for a, b in rt]
            side = 1
        else:
            side = -1 if name == "SH" else 1
        for t in trades:
            gross = t["exit_px"] / t["entry_px"] - 1
            t["gross"] = side * gross
            t["net"] = (1 - COST) * (1 + side * gross) * (1 - COST) - 1 if side == 1 else \
                (1 - COST) * (1 - gross) * (1 - COST) - 1
            t["bh_same_days"] = gross
        closed = [t for t in trades if not t["open"]]
        nets = [t["net"] for t in closed]
        out["strategies"][name] = {
            "total": eq - 1, "max_drawdown": mdd, "days_in": sum(1 for k in ks if pos[k]),
            "trades": len(trades), "closed": len(closed),
            "wins": sum(1 for x in nets if x > 0), "avg_net": float(np.mean(nets)) if nets else None,
            "best": max(nets) if nets else None, "worst": min(nets) if nets else None,
            "trade_list": trades, "curve": curve,
        }

    # Check against the follow-up's episode returns (gross, 20 days, counted episodes)
    for key in ("TU", "TR"):
        _, counted = F.episodes(sig[key], common, close, HOLD)
        ep = [F.fwd(close, i, HOLD) for i in counted]
        mine = [t["gross"] for t in out["strategies"][key]["trade_list"] if not t["open"]]
        print(f"check {key}: follow-up episodes {[f'{x:+.4f}' for x in ep]} vs trades {[f'{x:+.4f}' for x in mine]}")

    # Luck check: slide each strategy's position pattern to every other start date (circular
    # shift, same days in, same spell lengths); share of shifts that did at least as well (gross).
    R = np.array([close[k + 1] / close[k] - 1 for k in ks])
    for name, (pos, _) in strategies.items():
        if name == "BH":
            continue
        P = np.array([pos[k] for k in ks], dtype=float)
        act = float(np.sum(np.log1p(P * R)))
        sh = [float(np.sum(np.log1p(np.roll(P, s) * R))) for s in range(1, len(ks))]
        out["strategies"][name]["gross_total"] = math.exp(act) - 1
        out["strategies"][name]["p_shift"] = float(np.mean(np.array(sh) >= act - 1e-12))
        out["strategies"][name]["shift_median"] = math.exp(float(np.median(sh))) - 1
        print(f"luck check {name}: gross {math.exp(act) - 1:+.1%}, median shifted {math.exp(np.median(sh)) - 1:+.1%}, "
              f"share of {len(sh)} shifts >= actual {out['strategies'][name]['p_shift']:.1%}")

    # Sensitivity: trade 1 or 2 days later than the next close (every position shifted later),
    # and higher costs. Each cell is what ₹100 became.
    def total(P, cost):
        eq, prev = 1.0, 0.0
        for p, r in zip(P, R):
            eq *= (1 - cost * abs(p - prev)) * (1 + p * r)
            prev = p
        return eq * (1 - cost * abs(prev)) - 1

    print("\nSensitivity (₹100 became):\n")
    print("| Strategy | As run | 1 day later | 2 days later | Cost 0.25%/side | Cost 0.5%/side |")
    print("|---|---|---|---|---|---|")
    for name, (pos, _) in strategies.items():
        P = np.array([pos[k] for k in ks], dtype=float)
        cells = {"as_run": total(P, COST)}
        for n in (1, 2):
            cells[f"delay_{n}"] = total(np.concatenate([np.zeros(n), P[:-n]]), COST)
        for c in (0.0025, 0.005):
            cells[f"cost_{c}"] = total(P, c)
        assert abs(cells["as_run"] - out["strategies"][name]["total"]) < 1e-12
        out["strategies"][name]["sensitivity"] = cells
        print(f"| {name} | " + " | ".join(f"₹{100 * (1 + v):.1f}" for v in cells.values()) + " |")

    bh = out["strategies"]["BH"]
    print(f"\nSample {out['sample'][0]} -> {out['sample'][1]}, {out['days']} trading days; "
          f"cost {COST:.3%} per side\n")
    print("| Strategy | Total return | Buy & hold | Max drawdown | Days in | Trades (closed) | Wins | Avg trade (net) | Best | Worst |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    for name, s in out["strategies"].items():
        f = lambda v: "–" if v is None else f"{v:+.1%}"
        print(f"| {name} | {f(s['total'])} | {f(bh['total'])} | {s['max_drawdown']:.1%} | {s['days_in']}/{out['days']} | "
              f"{s['trades']} ({s['closed']}) | {s['wins']}/{s['closed']} | {f(s['avg_net'])} | {f(s['best'])} | {f(s['worst'])} |")
    for name in ("TU", "TR", "SH"):
        print(f"\n{name} trades:")
        for t in out["strategies"][name]["trade_list"]:
            print(f"  signal {t['signal']} entry {t['entry']} ₹{t['entry_px']:,.0f} exit {t['exit']} ₹{t['exit_px']:,.0f}"
                  f" gross {t['gross']:+.2%} net {t['net']:+.2%} share same days {t['bh_same_days']:+.2%}"
                  f"{' OPEN' if t['open'] else ''}")
    for name in ("RT", "ST"):
        tl = out["strategies"][name]["trade_list"]
        print(f"\n{name}: {len(tl)} spells in the share; nets " + ", ".join(f"{t['net']:+.1%}" for t in tl))

    if len(sys.argv) > 1:
        Path(sys.argv[1]).write_text(json.dumps(out, default=float, indent=0))


if __name__ == "__main__":
    main()
