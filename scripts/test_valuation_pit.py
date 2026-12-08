#!/usr/bin/env python3
"""
The fair-value P/E band is point in time (8 Dec 2026 review).

Until 8 Dec 2026 compute_valuations built one band from the last 252 implied
P/Es at run time and stamped it on every row: a 2023 fair value used 2026's
~42x, a look-ahead. Now each row's band comes from the PE_LOOKBACK implied
P/Es before it.

  1. robust_pe_band: median + 1.4826 x MAD; plain SD when the MAD is <= 0.5;
     None with fewer than 30 values.
  2. No look-ahead: changing later prices leaves every earlier row unchanged,
     and a row's band equals robust_pe_band of the P/Es before it.
  3. Rows with fewer than 30 earlier P/Es use the default band; a fixed
     pe_mean / pe_sd still applies to every row.

Pure: no Supabase.
"""
import os, sys, math, random
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib.cron_valuation as cv

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


def _series(n=500, seed=7, bump_from=None):
    rnd = random.Random(seed)
    d, rev, px = date(2024, 1, 1), [], []
    i = 0
    while len(rev) < n:
        d += timedelta(days=1)
        if d.weekday() >= 5:
            continue
        iso = d.isoformat()
        rev.append({"trading_date": iso, "total_rev_cr": 8 + rnd.random() * 6})
        p = 1500 + 6 * i + rnd.random() * 200
        if bump_from is not None and i >= bump_from:
            p *= 0.5
        px.append({"trading_date": iso, "close": round(p, 2)})
        i += 1
    return rev, px


def test_band():
    print("\n[1] robust_pe_band")
    check("fewer than 30 -> None", cv.robust_pe_band([30.0] * 29) is None)
    pes = [20 + (k % 10) for k in range(50)]
    med = sorted(pes)[25] if len(pes) % 2 else (sorted(pes)[24] + sorted(pes)[25]) / 2
    mad = sorted(abs(p - med) for p in pes)
    mad = (mad[24] + mad[25]) / 2 * 1.4826
    check("median + scaled MAD", cv.robust_pe_band(pes) == (round(med, 2), round(mad, 2)),
          str(cv.robust_pe_band(pes)))
    flat = [40.0] * 40 + [41.0] * 2
    sd = math.sqrt(sum((p - 40.0) ** 2 for p in flat) / len(flat))
    check("MAD <= 0.5: plain SD around the median", cv.robust_pe_band(flat) == (40.0, round(sd, 2)),
          str(cv.robust_pe_band(flat)))


def test_no_lookahead():
    print("\n[2] no look-ahead")
    rev, px = _series()
    base, _ = cv.compute_valuations(rev, px)
    rev2, px2 = _series(bump_from=300)            # prices from row 300 on halve
    bumped, _ = cv.compute_valuations(rev2, px2)
    cut = px[300]["trading_date"]
    early = [(a, b) for a, b in zip(base, bumped) if a["trading_date"] < cut]
    check("every row before the change is identical", early and all(a == b for a, b in early),
          f"{sum(a != b for a, b in early)} rows differ")
    late = [(a, b) for a, b in zip(base, bumped) if a["trading_date"] > cut]
    check("later bands follow the new prices", late and late[-1][1]["pe_mean_used"] < late[-1][0]["pe_mean_used"],
          f"{late[-1][0]['pe_mean_used']} -> {late[-1][1]['pe_mean_used']}" if late else "no rows")

    pes = [v["implied_pe"] for v in base]
    k = 250
    want = cv.robust_pe_band([p for p in pes[:k] if p is not None][-cv.PE_LOOKBACK:])
    check("row k's band = robust_pe_band of the P/Es before it",
          (base[k]["pe_mean_used"], base[k]["pe_sd_used"]) == want,
          f"{base[k]['pe_mean_used']}±{base[k]['pe_sd_used']} vs {want}")
    v = base[k]   # eps is stored to 2 dp, fair values from the unrounded eps
    check("bear/base/bull use that row's band",
          abs(v["fair_value_base"] / want[0] - v["eps"]) < 0.006
          and abs(v["fair_value_bull"] / (want[0] + want[1]) - v["eps"]) < 0.006
          and abs(v["fair_value_bear"] / max(want[0] - want[1], 5.0) - v["eps"]) < 0.006, str(v))


def test_defaults_and_fixed():
    print("\n[3] default and fixed bands")
    rev, px = _series()
    vals, _ = cv.compute_valuations(rev, px)
    check("first 30 rows: default band",
          all((v["pe_mean_used"], v["pe_sd_used"]) == (round(cv.PE_MEAN_DEFAULT, 2), round(cv.PE_SD_DEFAULT, 2))
              for v in vals[:30]))
    check("row 31 has its own band", (vals[30]["pe_mean_used"], vals[30]["pe_sd_used"])
          != (round(cv.PE_MEAN_DEFAULT, 2), round(cv.PE_SD_DEFAULT, 2)))
    fixed, _ = cv.compute_valuations(rev, px, pe_mean=40, pe_sd=5)
    check("fixed pe_mean / pe_sd on every row",
          all((v["pe_mean_used"], v["pe_sd_used"]) == (40, 5) for v in fixed))


if __name__ == "__main__":
    print("=" * 72)
    print("valuation P/E band: point in time")
    print("=" * 72)
    test_band()
    test_no_lookahead()
    test_defaults_and_fixed()
    print("\n" + "=" * 72)
    if FAILED:
        print(f"{len(FAILED)} FAILED: {', '.join(FAILED)}")
        sys.exit(1)
    print("All tests passed.")
