#!/usr/bin/env python3
"""
P2-14 "plain labels" (tasks/dashboard-review-2026-12-08.md): the API payloads
say no more than the evidence supports.

- /api/models?view=momentum: the study's figures carry their source and are
  marked in-sample; the out-of-sample record is stated beside them.
- /api/models: no "reversion expected" claims, the ensemble is marked
  in-sample, and the "half-life" (a fixed formula of |z|, not an estimate) is
  not served.
- /api/mcxprice: each price carries market_time, so the page can say "close"
  outside an NSE session. The price sources are stubbed: no network.
"""
import os, re, sys, types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import api.models as models     # noqa: E402
import api.mcxprice as mcxprice  # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


# ── Momentum ────────────────────────────────────────────────────────────────
regime = models.MOMENTUM_META["revenue_regime"]
check("momentum: no unsourced 'backtested' block", "backtested" not in regime)
study = regime.get("study_reported") or {}
check("momentum: study figures name their source", "Vanshika Gupta" in study.get("source", ""), study.get("source"))
check("momentum: study figures are marked in-sample", study.get("in_sample") is True)
check("momentum: the out-of-sample record sits beside them",
      "11 Mar 2026" in regime.get("out_of_sample", "") and "not a trade" in regime.get("out_of_sample", ""))

# ── Ensemble / Model B ─────────────────────────────────────────────────────
def texts(o):
    if isinstance(o, dict):
        for v in o.values():
            yield from texts(v)
    elif isinstance(o, str):
        yield o

promise = re.compile(r"reversion (expected|likely)|likely to mean-revert|extension likely|actionable|genuine", re.I)
bad = [t for t in texts(models.MODEL_META) if promise.search(t)] + [t for t in texts(models.MOMENTUM_META) if promise.search(t)]
check("models: no text promises a reversion or an actionable call", not bad, bad)
check("ensemble: marked in-sample", "in_sample" in models.MODEL_META["ensemble"])

src = open(os.path.join(ROOT, "api", "models.py")).read()
check("models: the half-life column is not read or served", "half_life" not in src)

# ── Share price ────────────────────────────────────────────────────────────
check("market_time: epoch → UTC ISO", mcxprice._iso_from_epoch(1796807747) == "2026-12-09T09:15:47+00:00",
      mcxprice._iso_from_epoch(1796807747))
check("market_time: missing or bad → None", [mcxprice._iso_from_epoch(None), mcxprice._iso_from_epoch("x")] == [None, None])


class FakeTicker:
    def __init__(self, _sym):
        self.fast_info = {"last_price": 4113.0, "previous_close": 4116.0,
                          "regular_market_previous_close": 4116.0}

    def get_history_metadata(self):
        return {"regularMarketTime": 1796807747}


sys.modules["yfinance"] = types.SimpleNamespace(Ticker=FakeTicker)
got = mcxprice._get_price()
check("yfinance: the price carries its market time", got.get("market_time") == "2026-12-09T09:15:47+00:00", str(got))


def boom():
    raise RuntimeError("down")


mcxprice._fetch_yfinance = boom
mcxprice._fetch_yahoo = boom
mcxprice._fetch_indianapi = lambda: (4100.0, None, "indianapi", None)
got = mcxprice._get_price()
check("indianapi fallback: market_time is null, not made up", got.get("source") == "indianapi" and got.get("market_time") is None, str(got))

print()
if FAILED:
    print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
    sys.exit(1)
print("All tests passed.")
