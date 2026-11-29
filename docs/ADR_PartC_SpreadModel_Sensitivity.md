# ADR stress test, Part C: spread-model sensitivity

Research only. Re-prices Part C of `docs/ADR_Edge_StressTest_Results.md` (point-in-time revenue, 20 Nov 2026 correction) with a per-leg half-spread taken from our own live Dhan quotes, instead of one flat half-spread for every leg. The flat grid (`HALF_SPREADS`: 0, 1, 2.5, 5, 10%) is kept. Nothing in `api/models.py` `OPTIONS_BACKTEST` or in Supabase changes.

## Pre-registration (written 29 Nov 2026, before any model result was computed)

### Inputs

Half-spread medians from `tasks/option_quote_history.md`, "What we already have" (`data/options_paper/spreads.csv`: 20 near-month snapshots, 28 Oct – 20 Nov 2026, Nov series; expiry day excluded). Each value is the median of (ask − bid) / 2 / mid over the out-of-the-money strikes in a moneyness bucket. Moneyness = strike / underlying − 1.

| Days to expiry (NSE trading days) | ATM (<1.5%) | Near (1.5–3.5%) | OTM (3.5–6.5%) | Far (6.5–10%) |
|---|---|---|---|---|
| 5 or more (entry window) | 0.37% | 0.37% | 0.44% | 0.56% |
| 1–4 (exit window) | 0.88% | 0.87% | 1.29% | 2.54% |

### Spread model ("model")

For each option leg at entry and at exit:

1. **Moneyness** m = strike / F − 1, with F the near-month MCX futures close on that day from the same bhavcopy (the reference Part C already uses to pick strikes).
2. **Out-of-the-money distance** d = |m| for an OTM leg (call with m > 0, put with m < 0). An **in-the-money leg gets the ATM value**. The quote buckets only cover the OTM side; the one ITM leg in the ledger (3500 CE at exit, 3.6% ITM) had 0.71% against 0.82% ATM that day, so the ATM value is the conservative choice.
3. **Interpolation in moneyness**: piecewise linear in d between the bucket midpoints (ATM 0.75%, near 2.5%, OTM 5%, far 8.25%), flat below 0.75% and above 8.25%. No extrapolation past the far bucket: legs more than 10% OTM get the far value, and their count is reported.
4. **Days to expiry** = NSE trading days from the trade day to expiry. 5+ uses the entry row, 1–4 the exit row. In Part C every entry is 5+ (Schedule A ≈ 18, Schedule B = 10) and every exit is 2, so no interpolation across rows is needed. Expiry day is never traded.
5. Cost per leg trade is unchanged otherwise: slippage = max(price × half-spread, one tick ₹0.05) plus the same fees (`lib/options_costs.leg_fees`). Futures (S0) carry no spread in any variant, as before.

### Liquidity scaling for older years ("model × liquidity")

Stated before looking at any contract counts or results.

- **Proxy**: contracts traded, summed over all MCX near-month `OPTSTK` strikes (calls and puts) on a day, from the bhavcopy. NSE sets lot sizes to keep a contract's value in a band, so contract counts track tradeable units through share-price changes and the 2 Jan 2026 1:5 split.
- **Series liquidity** L = median of that daily count over the series' fetched days (Schedule A entry, Schedule B entry, exit), for that series' expiry.
- **Reference** L_ref = median daily count over the 15 calibration days of the quote table (28, 29, 30 Oct; 2, 3, 4, 5, 6, 9, 11, 12, 17, 18, 19, 20 Nov 2026), for the 23 Nov 2026 expiry. These bhavcopies are fetched for this purpose only; the Nov 2026 series is not added to the trades.
- **Factor** = clip(√(L_ref / L), 1, 4), applied to every option leg of every trade in the series (entry and exit). The square root follows the usual finding that relative spreads fall less than one-for-one with volume. The floor of 1 means no series is priced tighter than Nov 2026; the cap of 4 stops a single dead day from dominating.
- Known bias: SEBI raised the minimum derivative contract value (≈ ₹5 → ₹15 lakh) from late 2024, so post-2024 contracts are bigger and fewer for the same notional. That lowers L_ref against older years, so the factor understates how much thinner 2022–24 trading was. The scaled model is therefore a lower bound on older-year spreads, not a fair estimate.

### What is reported

The Part C point-in-time tables at a flat 2.5% half-spread next to the two model variants: Schedule A/B × S0–S3 under R1, R2, the always-bull benchmark and R1 bull/bear trades; the post-hoc bullish filter on Schedule B; the model's implied average half-spread per leg; the liquidity factors by year. The verdict text in the Results doc changes only if the numbers require it. Criterion 1 (stock IC) already fails independently of option prices.

## Results (run 29 Nov 2026)

```
python3 -I research/fetch_nse_fo_bhav.py OUT MCX                    # 56 series, no missing days
python3 -I research/fetch_nse_fo_bhav.py OUT MCX --days 2026-10-28,...,2026-11-20   # 15 calibration days
scripts/mcx_uv.sh --extra research python -I research/adr_stress_test.py C OUT --rev pit
```

`nse_days.json` = MCX.NS daily history, 1 Dec 2021 – 30 Oct 2026. **Check: the 2.5% column reproduces every point-in-time Part C figure in the Results doc** (R1, R2, benchmarks, R2 bear trades, bullish-filter means, t and hit rates).

### Summary

- **The model is cheaper than the flat 2.5% on average.** Unscaled, it averages about 0.4% per leg at entry and 1.2–1.5% at exit. Scaled, 2025–26 series get factors of 1.3–1.75. With liquidity scaling, 2022–23 series hit the cap of 4: about 1.5–2.2% at entry and 3.5–10% at exit. Those years come out close to the flat 2.5% (e.g. B·S3 R1 2023: −9.1% flat, −7.4% scaled model).
- **Every option mean rises, and the benchmark rises by about as much.** Spread costs move every cell by a similar amount, so the comparisons that matter (signal vs always-bull, taken vs skipped) barely move. The cost model can neither rescue the edge nor sink it.
- **Criterion 4 is unchanged.** The same two cells pass by the letter (A·S2·R2 and B·S3·R2) and no others. No R1/R2 mean reaches t 2: the best is B·S3·R2 at t 1.71 on the model and 1.55 scaled.
- **The verdict text does not change.** It already fails on criterion 1, the stock IC, which does not depend on option prices.

### Spread levels the model implies

Mean half-spread per option leg, averaged over all trades (both directions, both rules):

| | Entry, model | Exit, model | Entry, × liquidity | Exit, × liquidity |
|---|---|---|---|---|
| A·S1 long option | 0.37% | 1.38% | 0.79% | 2.85% |
| A·S2 / A·S3 spreads | 0.41% | 1.49–1.50% | 0.87% | 3.13–3.14% |
| B·S1 long option | 0.37% | 1.16% | 0.79% | 2.36% |
| B·S2 / B·S3 spreads | 0.41% | 1.39% | 0.86% | 2.88% |

149 of 919 exit leg-quotes were more than 10% OTM at exit and took the far-bucket value (2.54%, or up to 10.2% scaled) without extrapolation. Those are cheap options where the ₹0.05 tick floor often binds anyway.

Liquidity factor by year (Schedule B series that produced trades; reference = 98,543 contracts a day, median, Nov 2026 series):

| Year | Series | Median near-month contracts/day | Median factor | Max factor |
|---|---|---|---|---|
| 2022 | 3 | 1,925 | 4.00 (cap) | 4.00 |
| 2023 | 10 | 3,717 | 4.00 (cap) | 4.00 |
| 2024 | 12 | 22,069 | 2.11 | 4.00 |
| 2025 | 12 | 56,905 | 1.32 | 1.75 |
| 2026 | 10 | 61,147 | 1.27 | 1.65 |

Unscaled, 2022–23 near-month volume was 25–50× below Nov 2026, so √ would give 5–7×. The cap of 4 binds for every 2022–23 series. With the contract-size bias noted in the pre-registration, the scaled model is a lower bound for those years.

### Part C on point-in-time revenue: 2.5% flat vs model vs model × liquidity

Mean return per trade on capital at risk. R2 shows t in brackets. Futures (S0) carry no spread in any variant, so they are identical across the three: A·S0 R1 +1.8%, R2 +2.6%, benchmark +3.3%; B·S0 R1 +0.5%, R2 +0.6%, benchmark +2.1%.

| Cell | Spread | R1 | R2 (t) | Always-bull benchmark | R1 bull | R1 bear | R2 bear (n) |
|---|---|---|---|---|---|---|---|
| A·S1 long option | 2.5% | +18.6% | +28.7% (0.86) | +34.5% | +49.2% | −24.7% | −11.1% (16) |
| | model | +22.8% | +33.0% (0.98) | +38.9% | +53.8% | −21.3% | −7.4% |
| | × liq | +21.2% | +31.5% (0.94) | +37.6% | +52.3% | −22.9% | −9.3% |
| **A·S2 debit spread** | 2.5% | +10.6% | **+31.9% (0.96)** | +2.0% | −3.1% | +31.1% | +57.7% (15) |
| | model | +26.4% | **+48.5% (1.38)** | +17.9% | +14.0% | +45.1% | +72.9% |
| | × liq | +19.8% | **+41.8% (1.25)** | +12.7% | +8.2% | +37.1% | +63.4% |
| A·S3 credit spread | 2.5% | −1.4% | +9.8% (0.68) | +14.5% | +23.2% | −35.1% | −23.3% (16) |
| | model | +6.5% | +17.1% (1.22) | +21.7% | +30.6% | −26.6% | −16.2% |
| | × liq | +4.2% | +14.7% (1.05) | +19.2% | +28.4% | −29.0% | −18.7% |
| B·S1 long option | 2.5% | +2.9% | −26.9% (−2.00) | +15.4% | +32.8% | −43.7% | −40.7% (10) |
| | model | +6.7% | −23.6% (−1.72) | +19.4% | +37.2% | −40.6% | −37.6% |
| | × liq | +5.6% | −24.7% (−1.80) | +18.1% | +36.0% | −41.7% | −39.0% |
| B·S2 debit spread | 2.5% | +2.1% | −11.8% (−0.80) | +11.0% | +23.5% | −31.2% | −21.5% (10) |
| | model | +11.2% | −4.1% (−0.27) | +21.3% | +34.0% | −24.3% | −14.6% |
| | × liq | +8.6% | −6.5% (−0.43) | +18.1% | +31.1% | −26.5% | −17.6% |
| **B·S3 credit spread** | 2.5% | +1.8% | **+13.2% (1.27)** | +10.7% | +14.6% | −17.1% | +11.7% (10) |
| | model | +6.7% | **+17.1% (1.71)** | +14.6% | +18.6% | −11.0% | +15.4% |
| | × liq | +5.1% | **+15.8% (1.55)** | +13.5% | +17.4% | −13.0% | +13.7% |

n per cell: Schedule A R1 45–46, R2 32–33; Schedule B R1 46–47, R2 24.

Criterion 4 (mean > 0, above the always-bull benchmark, bear trades ≥ −10%):

| Cell | 2.5% | Model | × liquidity |
|---|---|---|---|
| A·S2·R2 | ✅ +31.9% vs +2.0%, bear +57.7% | ✅ +48.5% vs +17.9%, bear +72.9% | ✅ +41.8% vs +12.7%, bear +63.4% |
| B·S3·R2 | ✅ +13.2% vs +10.7%, bear +11.7% | ✅ +17.1% vs +14.6%, bear +15.4% | ✅ +15.8% vs +13.5%, bear +13.7% |
| Any other cell | ❌ | ❌ | ❌ |

The margin over the benchmark is the same under all three: A·S2·R2 +29.9 / +30.6 / +29.1 points, B·S3·R2 +2.5 / +2.5 / +2.3 points. As before, A·S2's R2 result rests on 15 bear trades with a few large winners.

### Post-hoc bullish filter, Schedule B (signal > 0 → bullish trade, otherwise flat)

| Structure | Spread | Signal > 0, taken (t, hit), n 28 | Signal ≤ 0, skipped | Always bullish | Taken − always |
|---|---|---|---|---|---|
| S1 long call | 2.5% | +32.8% (1.34, 57%) | −10.4% | +15.4% | +17.4 pts |
| | model | +37.2% (1.49, 57%) | −6.7% | +19.4% | +17.8 pts |
| | × liq | +36.0% (1.45, 57%) | −8.3% | +18.1% | +17.9 pts |
| S2 call debit spread | 2.5% | +23.5% (1.27, 61%) | −7.5% | +11.0% | +12.5 pts |
| | model | +34.0% (1.75, 61%) | **+2.7%** | +21.3% | +12.7 pts |
| | × liq | +31.1% (1.62, 61%) | −1.2% | +18.1% | +13.0 pts |
| S3 put credit spread | 2.5% | +14.6% (1.38, 68%) | +4.6% | +10.7% | +3.9 pts |
| | model | +18.6% (1.83, 68%) | +8.4% | +14.6% | +4.0 pts |
| | × liq | +17.4% (1.68, 68%) | +7.3% | +13.5% | +3.9 pts |

No taken-trade mean reaches t 2 under any spread. On the model, the skipped call debit spreads also turn positive (+2.7%), joining the skipped put credit spreads (+8.4%). "The signal keeps us out of losing bullish trades" weakens further for S2 and S3. The filter's edge over always-bullish is unchanged (S3 ≈ +4 points, S2 ≈ +13).

### Breakeven half-spreads on point-in-time revenue

The flat grid gives these, interpolated linearly. `tasks/option_quote_history.md` quotes the 28 Oct reported-series values (4.3–8.3%). On point-in-time revenue they are:

| Cell | Breakeven |
|---|---|
| A·S2·R2 | 6.0% |
| B·S3·R2 | 9.0% |
| A·S2·R1 | 3.7% |
| B·S2·R1 | 2.9% |
| B·S3·R1 | 3.2% |
| A·S3·R2 | 5.1% |
| A·S3·R1 | 2.2% |
| B·S1·R1 | 3.9% |
| B·S1·R2, B·S2·R2 | negative even at zero spread |

A breakeven applies one half-spread to entry and exit alike. The model averages about 0.9% over entry and exit legs (≈ 1.9% scaled), below every positive breakeven. The scaled model sits close to the lowest ones (A·S3·R1 2.2%, B·S2·R1 2.9%).

### What this changes

- Nothing in the verdict. Criterion 1 fails on the stock, and criterion 4's result is the same under realistic spreads as at 2.5%.
- The flat 2.5% overstated costs for 2025–26 by about 2–3× (scaled or unscaled); for 2024 by about 1.3× scaled (median factor 2.1). For 2022–23 it is about right once those years' thin trading is allowed for.
- The paper-trading benchmark in `OPTIONS_BACKTEST` (`api/models.py`) is not changed. On the model, its Schedule B figures would be put credit spread +18.6% (68% winners) and call debit spread +34.0% (61%), against +14.6% and +23.5% at 2.5% on point-in-time revenue.
- Caveats: the model comes from one month and one completed series of live quotes (Nov 2026). Mid prices are still bhavcopy closes and settlement prices, which can be stale on thin strikes, and the model does nothing about that. The liquidity scaling is a pre-stated rule, not a fitted one.
