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

## Results

(Filled in after the run.)
