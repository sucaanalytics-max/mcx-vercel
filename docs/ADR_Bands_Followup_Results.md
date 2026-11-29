# ADR Bands Follow-up: Results

Run 29 Nov 2026 on data through 27 Nov 2026, following `docs/ADR_Bands_Followup_Preregistration.md` (committed before the run, 4c580b1). Script: `research/adr_bands_followup.py`. MCX only. Common sample: 412 revenue days, 23 Apr 2025 → 27 Nov 2026.

## Answers to the meetings' questions

| Question (meeting) | Answer | Basis |
|---|---|---|
| Are the bands too narrow? (4 Nov) | **Yes.** The live ₹-SD band is ±9.6% of the line today, and only 37% of days fall inside ±1σ (should be 68%). | Section 2 |
| Mean ± SD of actual ÷ predicted (25 Nov) | **Use it.** Same line; ±1σ ≈ **±14%** today (−24% / +32% at ±2σ). Calibration error falls from 0.257 to 0.136 (best of all 8 variants). Out-of-sample error 3.9% worse, inside the 5% allowance. | Rule D1: **M45 qualifies, recommended** |
| A non-linear fit? (4 Nov) | **No gain.** The power-law (log-log) curve is almost identical to the straight line: RMSE 0.5% worse at 45 days, 4% better at 20 days. Neither clears the 5% bar. | Rule D2: keep the straight line |
| 20-day or 45-day ADR? (26 Nov) | **Keep 45.** The 20-day line is 23% worse out of sample and its bias is double (+11.9% vs +6.7%). It chases the latest revenue, and price lags. | Rule D3: keep ADR45 |
| The ratio view, price ÷ ADR45 | **Descriptive only.** Worst error of the 45-day variants (0.171). Its calibration flips by price level (87–100% inside at high prices, 23% in the middle tercile), because a fixed ratio can't follow operating leverage. | Report only |
| The logic tree with the earnings model (25 Nov) | **No evidence it adds anything.** 5 episode starts in 19 months; 20-day excess +2.4% (t 0.94, n 4). Most of the conditions overlap: when price is 1σ below the line, it is already below the house base. | Report only |

The signal results are small-sample and **not significant** (no |t| > 2 on the bull side). Today's reading on the recommended bands: **z = +0.96**, inside the ±1σ band. The live page shows +1.53, partly because of the bug in Deviation 1.

## Main findings

1. **Every line lags a rising price.** Out-of-sample bias is +6% to +13% for the line forms. In the top price tercile (above ₹2,791) only 17–36% of days sit within ±1σ on any line form. This matches the earlier verdict (price does not revert to the line; half-life ≈ 86 days). The bands describe where price sits against revenue. They are not a mean-reversion target.
2. **The ratio band (M) fixes the scale problem.** A ₹ band is the same width at ₹1,300 and ₹3,900. Measured on actual ÷ predicted, the ±2σ hit rate is 92/100/82% across the price terciles, against 77/91/59% for the ₹ band.
3. **Turning up under M45:** n 4, +4.0% excess at 20 days (t 1.49); L45 gives +2.5% (t 0.88). That is direction only, not proof. **ADR20/45 > 1.10** gives +4.7% at 20 days (t 1.01, n 5). No short-to-long threshold works alone. The revenue trend alone (10d > 45d) shows −0.7% excess at 20 days over this window (t −0.30).
   - This does not contradict the earlier verdict's "passes on MCX". That verdict was measured as long-only Sharpe against cash; this is excess over the average day in a strong rising market (+6.1% per 20 days).
4. **Bear side (reported, not acted on).** ADR10 < ADR45 with z ≥ +1 is followed by below-average returns: −4.7% excess at 5 days under M45 (t −2.70, n 11), fading to −2.0% at 20 days. This matches the verdict: an exit flag, not a short.

## Deviations from the pre-registration

1. **Muhurat sessions excluded (data fix, applies to all variants).** Section A said "identical to the tracker". The tracker drops Muhurat rows by checking `day_type` for "muhurat", but those rows are labelled EXPIRY/HIGH/LOW/MEDIUM like any other day, so nothing is dropped. The three sessions in `lib/calendar.MCX_SPECIAL_SESSIONS` (1 Nov 2024 ₹0.50 Cr, 21 Oct 2025 ₹1.26 Cr, 8 Nov 2026) stay in the averages. That pulls ADR45 about 2–3% low for 45 sessions and ADR10 about 10% low for 10. Today the tracker reads ADR45 ₹13.95 Cr; the valuation cron, which excludes them, reads ₹14.31 Cr.
   - Found during the spot check, after the first run. The study was rerun with the special sessions dropped, as `lib/cron_valuation.py` does. The as-live run (`--as-live`) is kept for comparison.
   - **No decision changes.** Calibration error L45 0.252 → 0.257, M45 0.142 → 0.136. L45 RMSE 0.1459 → 0.1471. Today's L45 z +1.53 → +1.32, M45 +1.11 → +0.96.
2. **One added check.** L45 is verified against `strategy_bands.compute` on every fitted day (largest z gap 0.005, from the tracker's rounding).
3. **Degenerate t-statistics.** Cells with n = 2 can show extreme t (e.g. 104 for ADR10/45 > 1.30 at 5 days, two near-identical returns). Treat n < 5 as anecdote.

Spot checks: z for M45, R45 and P45 on 15 Oct 2025 and 27 Nov 2026 were recomputed independently from the raw REST rows with plain numpy (prior rows only), and match to 3 decimals.

## Recommendation for the page (for the user to confirm)

1. **Fix the Muhurat exclusion** in the tracker (`api/models._mcx_band_inputs`: also skip `MCX_SPECIAL_SESSIONS`). Any day inside a Muhurat window currently has a wrong ADR, and possibly a wrong state.
2. **Switch the MCX bands to actual ÷ predicted (M45):** the same line, bands at line × exp(μ ± kσ), z measured in log space. Keep the state thresholds (±1, ±2). The ⓘ panel should say the earlier verdict was tested on the ₹ bands.
3. Keep the straight line and ADR45.
4. Optional: a **Ratio** toggle (price ÷ ADR45 with its mean ± SD), since the team reads that chart. Labelled descriptive.
5. No change to the trading rules; the tree is not supported by this sample.

---

## Full tables (the script output)

Rows: 576 revenue days 2024-09-02 → 2026-11-27. Common sample: 412 days, 2025-04-23 → 2026-11-27. Price terciles: ≤ ₹1,886 / ≤ ₹2,791 / above.

L45 matches strategy_bands.compute on all 412 fitted days (largest z gap 4.94e-03).

### 1–3. Out-of-sample error, band calibration and width

| Variant | RMSE (log) | Bias | ±1σ hit | ±2σ hit | ±1σ hit by price tercile (low/mid/high) | ±2σ by tercile | Calibration error | ±1σ width, avg | ±1σ width, latest |
|---|---|---|---|---|---|---|---|---|---|
| L45 | 0.1471 | +6.7% | 37% | 75% | 46% / 47% / 17% | 77% / 91% / 59% | 0.257 | 8.9% | 9.6% |
| M45 | 0.1529 | +7.6% | 50% | 91% | 53% / 71% / 26% | 92% / 100% / 82% | 0.136 | 11.6% | 14.0% |
| P45 | 0.1478 | +5.9% | 47% | 90% | 49% / 64% / 28% | 86% / 100% / 83% | 0.152 | 11.2% | 13.6% |
| R45 | 0.1706 | -3.6% | 53% | 86% | 49% / 23% / 87% | 90% / 67% / 100% | 0.202 | 13.7% | 15.7% |
| L20 | 0.1813 | +11.9% | 39% | 75% | 36% / 53% / 27% | 78% / 82% / 67% | 0.247 | 11.1% | 10.1% |
| M20 | 0.1911 | +13.1% | 49% | 86% | 46% / 66% / 34% | 83% / 97% / 78% | 0.150 | 13.6% | 16.2% |
| P20 | 0.1741 | +11.4% | 50% | 87% | 43% / 70% / 36% | 83% / 98% / 80% | 0.148 | 13.1% | 15.8% |
| R20 | 0.2042 | -4.7% | 54% | 91% | 36% / 36% / 91% | 88% / 84% / 100% | 0.183 | 17.0% | 18.6% |

### Decision rules applied

- Band method M45 vs L45: calibration 0.136 vs 0.257, RMSE 0.1529 vs 0.1471 → qualifies
- Band method P45 vs L45: calibration 0.152 vs 0.257, RMSE 0.1478 vs 0.1471 → qualifies
- Band method R45 vs L45: calibration 0.202 vs 0.257, RMSE 0.1706 vs 0.1471 → does not qualify
- Non-linear P45 vs L45: RMSE -0.5% lower → keep the straight line
- Non-linear P20 vs L20: RMSE +4.0% lower → keep the straight line

### 4. Episode tests

Mean h-day return over all common-sample days (the excess baseline): 5d +1.5%, 10d +3.0%, 20d +6.1%.

Each cell: non-overlapping episodes n · mean excess · hit rate (raw return > 0) · t. Starts = all episode starts.

| Condition | Starts | 5d | 10d | 20d |
|---|---|---|---|---|
| a. Turning up, L45 | 6 | 6 · +1.1% · 50% · 0.39 | 4 · +1.9% · 75% · 0.44 | 4 · +2.5% · 100% · 0.88 |
| a. Turning up, M45 | 7 | 5 · +2.5% · 60% · 0.78 | 4 · +1.3% · 75% · 0.33 | 4 · +4.0% · 100% · 1.49 |
| a. Turning up, P45 | 5 | 4 · +4.8% · 100% · 1.65 | 4 · +1.5% · 75% · 0.37 | 4 · +4.3% · 100% · 0.93 |
| a. Turning up, R45 | 6 | 6 · +1.8% · 83% · 1.89 | 5 · -0.3% · 80% · -0.18 | 4 · +0.9% · 100% · 0.42 |
| a. Turning up, L20 | 4 | 4 · +1.7% · 50% · 0.42 | 3 · +6.4% · 100% · 1.73 | 3 · +5.8% · 100% · 1.67 |
| a. Turning up, M20 | 6 | 4 · -1.0% · 50% · -0.35 | 3 · -3.4% · 67% · -0.97 | 2 · -3.6% · 50% · -0.62 |
| a. Turning up, P20 | 5 | 3 · +1.3% · 67% · 0.59 | 2 · -4.4% · 50% · -0.92 | 2 · -0.6% · 100% · -0.21 |
| a. Turning up, R20 | 7 | 6 · -0.2% · 67% · -0.10 | 5 · +0.5% · 60% · 0.10 | 5 · +1.1% · 100% · 0.41 |
| b. At lower (z ≤ −2), L45 | 6 | 4 · -2.5% · 25% · -2.49 | 3 · -2.2% · 67% · -0.55 | 3 · +1.5% · 100% · 0.41 |
| b. At lower (z ≤ −2), M45 | 1 | 1 · +0.9% · 100% · – | 1 · -0.6% · 100% · – | 1 · -0.1% · 100% · – |
| b. At lower (z ≤ −2), P45 | 1 | 1 · -1.6% · 0% · – | 1 · -1.5% · 100% · – | 1 · +0.5% · 100% · – |
| b. At lower (z ≤ −2), R45 | 11 | 8 · -0.1% · 62% · -0.05 | 5 · -0.7% · 60% · -0.47 | 4 · +0.5% · 100% · 0.53 |
| b. At lower (z ≤ −2), L20 | 4 | 3 · -4.6% · 0% · -2.77 | 3 · -2.7% · 67% · -0.64 | 2 · -4.5% · 50% · -0.89 |
| b. At lower (z ≤ −2), M20 | 0 | – | – | – |
| b. At lower (z ≤ −2), P20 | 0 | – | – | – |
| b. At lower (z ≤ −2), R20 | 6 | 5 · -0.6% · 40% · -0.24 | 4 · -0.1% · 75% · -0.03 | 4 · +0.3% · 100% · 0.11 |
| c. ADR10/45 > 1.00 | 14 | 13 · +1.4% · 69% · 1.22 | 13 · +0.1% · 54% · 0.03 | 10 · -3.9% · 70% · -1.42 |
| c. ADR10/45 > 1.00 and M45 z ≤ −1 | 7 | 5 · +2.5% · 60% · 0.78 | 4 · +1.3% · 75% · 0.33 | 4 · +4.0% · 100% · 1.49 |
| c. ADR10/45 > 1.05 | 13 | 13 · -0.1% · 54% · -0.04 | 12 · -0.6% · 67% · -0.23 | 10 · -3.9% · 80% · -1.51 |
| c. ADR10/45 > 1.05 and M45 z ≤ −1 | 7 | 5 · +2.5% · 60% · 0.78 | 4 · +1.3% · 75% · 0.33 | 4 · +4.0% · 100% · 1.49 |
| c. ADR10/45 > 1.10 | 14 | 11 · -1.1% · 55% · -0.77 | 10 · -0.4% · 70% · -0.17 | 7 · -1.1% · 71% · -0.52 |
| c. ADR10/45 > 1.10 and M45 z ≤ −1 | 5 | 3 · +4.4% · 67% · 0.83 | 2 · +0.4% · 50% · 0.04 | 2 · +1.7% · 100% · 0.34 |
| c. ADR10/45 > 1.15 | 8 | 7 · +1.9% · 71% · 1.06 | 7 · -1.5% · 57% · -0.70 | 5 · +1.0% · 80% · 0.21 |
| c. ADR10/45 > 1.15 and M45 z ≤ −1 | 5 | 3 · +4.4% · 67% · 0.83 | 2 · +0.4% · 50% · 0.04 | 2 · +1.7% · 100% · 0.34 |
| c. ADR10/45 > 1.30 | 3 | 2 · +7.7% · 100% · 104.09 | 2 · +5.2% · 100% · 1.28 | 2 · +1.8% · 100% · 0.31 |
| c. ADR10/45 > 1.30 and M45 z ≤ −1 | 5 | 3 · +4.4% · 67% · 0.83 | 2 · +0.4% · 50% · 0.04 | 2 · +1.7% · 100% · 0.34 |
| c. ADR20/45 > 1.10 | 8 | 7 · +2.4% · 86% · 1.47 | 7 · +1.2% · 71% · 0.43 | 5 · +4.7% · 80% · 1.01 |
| c. ADR10 > ADR20 > ADR45 | 15 | 12 · +1.9% · 75% · 1.39 | 12 · +1.1% · 67% · 0.63 | 10 · +0.8% · 70% · 0.25 |
| d. Tree: 10>45, M45 & R45 z ≤ −1, close ≤ house base | 5 | 4 · -0.6% · 50% · -0.56 | 4 · -1.6% · 75% · -0.55 | 4 · +2.4% · 100% · 0.94 |
| d. Same, house base with FY27/28 growth on ADR45 | 5 | 4 · -0.6% · 50% · -0.56 | 4 · -1.6% · 75% · -0.55 | 4 · +2.4% · 100% · 0.94 |
| d. Close ≤ house base alone | 6 | 6 · +3.0% · 67% · 1.56 | 5 · +6.2% · 80% · 1.44 | 4 · +1.9% · 75% · 0.45 |
| e. Bear mirror, L45 (10<45, z ≥ +1) | 11 | 10 · -3.8% · 20% · -1.44 | 8 · -5.2% · 38% · -1.74 | 7 · -1.7% · 71% · -0.35 |
| e. Bear mirror, M45 (10<45, z ≥ +1) | 12 | 11 · -4.7% · 18% · -2.70 | 8 · -5.1% · 38% · -1.89 | 8 · -2.0% · 62% · -0.45 |
| e. Bear mirror, P45 (10<45, z ≥ +1) | 10 | 10 · -4.6% · 30% · -2.59 | 8 · -4.7% · 38% · -1.58 | 7 · -2.4% · 71% · -0.54 |
| e. Bear mirror, R45 (10<45, z ≥ +1) | 6 | 6 · -5.5% · 33% · -2.18 | 5 · -6.8% · 40% · -1.85 | 3 · -9.1% · 33% · -1.42 |

**Revenue trend alone (ADR10 > ADR45), every row in the condition:**

- 5d: all rows n 229, mean excess -0.4%; non-overlapping n 51, mean excess -0.3%, t -0.39
- 10d: all rows n 224, mean excess -1.1%; non-overlapping n 28, mean excess -0.6%, t -0.40
- 20d: all rows n 214, mean excess -0.6%; non-overlapping n 16, mean excess -0.7%, t -0.30

### Latest reading (2026-11-27, close ₹3,900, ADR45 ₹14.31 Cr, ADR20 ₹16.69 Cr, ADR10 ₹18.92 Cr)

| Variant | Centre | z | −2σ | −1σ | +1σ | +2σ |
|---|---|---|---|---|---|---|
| L45 | ₹3,459 | +1.32 | ₹2,793 | ₹3,126 | ₹3,792 | ₹4,125 |
| M45 | ₹3,413 | +0.96 | ₹2,583 | ₹2,969 | ₹3,923 | ₹4,509 |
| P45 | ₹3,417 | +0.97 | ₹2,604 | ₹2,983 | ₹3,914 | ₹4,484 |
| R45 | ₹3,841 | +0.10 | ₹2,812 | ₹3,286 | ₹4,489 | ₹5,246 |
| L20 | ₹3,758 | +0.37 | ₹2,996 | ₹3,377 | ₹4,139 | ₹4,521 |
| M20 | ₹3,689 | +0.35 | ₹2,670 | ₹3,138 | ₹4,335 | ₹5,095 |
| P20 | ₹3,680 | +0.37 | ₹2,688 | ₹3,145 | ₹4,305 | ₹5,038 |
| R20 | ₹4,392 | -0.64 | ₹3,035 | ₹3,651 | ₹5,283 | ₹6,355 |

House base case at today's ADR45 (no growth): ₹3,501; with FY27/28 growth: ₹4,683.

---

## Addendum A results: window grid (60-day and other combinations)

Run 29 Nov 2026 under Addendum A of the pre-registration (committed first, e7f8e72). Script: `research/adr_bands_windows.py`. Primary sample: 367 days, 25 Jun 2025 → 27 Nov 2026. It starts later than the main study because the 90-day line needs 90 + 120 days of history.

### Answer
**Keep ADR45 and the 10-day fast window.** No window clears the pre-registered rule. The pattern, though, is clear and worth tracking: **longer windows fit better.**

| Slow window | In-sample R² (linear) | Out-of-sample RMSE, M form | vs M45 | Calibration error (M) | Turning up 10/w, 20d excess | Rule |
|---|---|---|---|---|---|---|
| 20 | 0.546 | 0.1975 | −24% | 0.148 | −2.3% (n 2) | keep 45 |
| 30 | 0.600 | 0.1758 | −11% | 0.164 | +1.2% (n 2) | keep 45 |
| **45** | 0.652 | 0.1590 | — | **0.142** | +5.3% (n 4, t 1.97) | current |
| 60 | 0.700 | 0.1435 | +9.8% | 0.172 | +7.0% (n 4, t 1.59) | misses: error gain just under 10%, calibration worse |
| 90 | **0.784** | **0.1210** | **+23.9%** | 0.145 | +5.4% (n 6, t 1.18) | misses: calibration 0.145 vs 0.142 |

(In-sample R² is descriptive: it uses later days to draw the line. The R² of about 0.78 heard in the 25 Nov meeting, unconfirmed and possibly on a different sample, is nearer the 90-day line here than the 45-day.)

### What it shows
1. **R² and out-of-sample error both improve steadily from 20 to 90 days.** Bias falls with the window too: M45 runs +8.2% above its line, M90 +1.6%. The price follows a slow revenue trend, which fits the earlier finding that price takes about 86 trading days to close half its gap to the line. A 90-day average lags the way the price does.
2. **M90 failed on one of three tests, and narrowly:** calibration 0.145 against 0.142. Its ±2σ hit rate is 95%, the best of the grid, and its band is narrower (±12% at 1σ, against ±14%).
3. **The 20-day window is the worst.** That answers the 26 Nov question: a 20-day line "fits" only next to a 10-day one. Against 45 and longer windows it is 24% worse out of sample.
4. **Signals.**
   - No fast/slow pair clears the bar (t ≥ 2.5 at 20 days with at least 6 episodes).
   - The best 20-day result is 20/90 under M90: +9.2%, t 2.35, but only 5 episodes.
   - 5/90 under M90 at 5 days gives +2.8% (t 2.81, n 12). With about 30 comparisons, one of that size is expected by chance.
   - The revenue trend alone (fast > slow, every pair) shows nothing: every |t| < 1.1.
5. **The ₹ bands (L form) get worse as the window lengthens:** calibration 0.278 → 0.328. Longer windows need the ratio bands.

### Recommendation
- Under the fixed rule, **keep ADR45**.
- Treat **M90 as the leading candidate**. Score it forward, on data it has not seen, from 1 Dec 2026, and re-run this grid at the end of Feb 2027 (about 60 new days).
- Switch only if M90 still leads on out-of-sample error and calibration then.
- Changing the window now, after seeing these results, would be fitting to the sample.

### Addendum A tables (the script's output)

Rows: 576 revenue days 2024-09-02 → 2026-11-27. Primary sample (every variant fitted): 367 days, 2025-06-25 → 2026-11-27.

#### In-sample R² on the primary sample (descriptive: uses later days to draw the line)

| Window | R², price on ADR (linear) | R², log price on log ADR (power) |
|---|---|---|
| ADR20 | 0.546 | 0.646 |
| ADR30 | 0.600 | 0.689 |
| ADR45 | 0.652 | 0.737 |
| ADR60 | 0.700 | 0.780 |
| ADR90 | 0.784 | 0.847 |

#### Out-of-sample error, calibration and width — primary sample

| Variant | RMSE (log) | Bias | ±1σ hit | ±2σ hit | Calibration error | ±1σ width, latest |
|---|---|---|---|---|---|---|
| L20 | 0.1870 | +12.4% | 36% | 76% | 0.257 | 10.1% |
| M20 | 0.1975 | +13.7% | 47% | 87% | 0.148 | 16.2% |
| P20 | 0.1791 | +11.9% | 48% | 88% | 0.138 | 15.8% |
| R20 | 0.2112 | -4.9% | 54% | 90% | 0.184 | 18.6% |
| L30 | 0.1679 | +9.9% | 34% | 78% | 0.263 | 9.8% |
| M30 | 0.1758 | +10.9% | 45% | 89% | 0.164 | 14.9% |
| P30 | 0.1652 | +9.2% | 46% | 90% | 0.155 | 14.6% |
| R30 | 0.1952 | -4.7% | 49% | 85% | 0.228 | 17.1% |
| L45 | 0.1528 | +7.2% | 33% | 75% | 0.278 | 9.6% |
| M45 | 0.1590 | +8.2% | 48% | 91% | 0.142 | 14.0% |
| P45 | 0.1535 | +6.3% | 44% | 89% | 0.169 | 13.6% |
| R45 | 0.1782 | -3.9% | 52% | 84% | 0.212 | 15.7% |
| L60 | 0.1387 | +4.6% | 29% | 71% | 0.320 | 9.0% |
| M60 | 0.1435 | +5.4% | 44% | 89% | 0.172 | 13.0% |
| P60 | 0.1438 | +3.0% | 40% | 84% | 0.214 | 12.6% |
| R60 | 0.1624 | -3.4% | 53% | 82% | 0.220 | 14.3% |
| L90 | 0.1187 | +0.8% | 28% | 71% | 0.328 | 8.2% |
| M90 | 0.1210 | +1.6% | 53% | 95% | 0.145 | 12.2% |
| P90 | 0.1319 | -1.4% | 44% | 88% | 0.169 | 11.8% |
| R90 | 0.1383 | -2.0% | 64% | 89% | 0.130 | 12.9% |

#### Secondary: each window on its own longest sample

| Window | Days | From | M RMSE | M calibration | L RMSE | L calibration |
|---|---|---|---|---|---|---|
| ADR20 | 437 | 2025-03-18 | 0.1875 | 0.156 | 0.1782 | 0.239 |
| ADR30 | 427 | 2025-04-01 | 0.1697 | 0.182 | 0.1625 | 0.258 |
| ADR45 | 412 | 2025-04-23 | 0.1529 | 0.136 | 0.1471 | 0.257 |
| ADR60 | 397 | 2025-05-14 | 0.1390 | 0.155 | 0.1344 | 0.300 |
| ADR90 | 367 | 2025-06-25 | 0.1210 | 0.145 | 0.1187 | 0.328 |

#### Episodes — primary sample

Baseline mean h-day return: 5d +1.1%, 10d +2.3%, 20d +4.8%. Cell: non-overlapping n · mean excess · hit rate · t.

| Condition | Starts | 5d | 10d | 20d |
|---|---|---|---|---|
| Turning up 5/20, M20 | 5 | 3 · -1.0% · 33% · -0.26 | 2 · -4.3% · 50% · -0.80 | 2 · -2.3% · 50% · -0.40 |
| Turning up 5/20, L20 | 4 | 4 · +2.0% · 50% · 0.50 | 3 · +7.1% · 100% · 1.91 | 3 · +7.1% · 100% · 2.05 |
| Turning up 10/20, M20 | 6 | 4 · -0.6% · 50% · -0.22 | 3 · -2.7% · 67% · -0.77 | 2 · -2.3% · 50% · -0.40 |
| Turning up 10/20, L20 | 4 | 4 · +2.0% · 50% · 0.50 | 3 · +7.1% · 100% · 1.91 | 3 · +7.1% · 100% · 2.05 |
| Turning up 5/30, M30 | 4 | 4 · +2.8% · 75% · 0.63 | 3 · +4.1% · 100% · 1.13 | 2 · +1.2% · 50% · 0.18 |
| Turning up 5/30, L30 | 4 | 4 · +2.3% · 75% · 0.66 | 3 · +6.4% · 100% · 1.62 | 2 · +4.0% · 100% · 0.59 |
| Turning up 10/30, M30 | 4 | 3 · +3.5% · 67% · 0.58 | 2 · +4.6% · 100% · 0.74 | 2 · +1.2% · 50% · 0.18 |
| Turning up 10/30, L30 | 3 | 3 · +3.0% · 67% · 0.60 | 2 · +8.1% · 100% · 1.30 | 2 · +4.0% · 100% · 0.59 |
| Turning up 20/30, M30 | 5 | 4 · +3.0% · 75% · 0.68 | 3 · +4.6% · 100% · 1.28 | 2 · +1.2% · 50% · 0.18 |
| Turning up 20/30, L30 | 3 | 3 · +3.0% · 67% · 0.60 | 2 · +8.1% · 100% · 1.30 | 2 · +4.0% · 100% · 0.59 |
| Turning up 5/45, M45 | 8 | 6 · +2.2% · 67% · 0.83 | 4 · +2.3% · 75% · 0.56 | 4 · +4.2% · 100% · 1.40 |
| Turning up 5/45, L45 | 6 | 6 · +0.4% · 50% · 0.16 | 4 · +3.0% · 75% · 0.70 | 4 · +4.3% · 100% · 1.69 |
| Turning up 10/45, M45 | 7 | 5 · +2.9% · 60% · 0.89 | 4 · +2.0% · 75% · 0.50 | 4 · +5.3% · 100% · 1.97 |
| Turning up 10/45, L45 | 6 | 6 · +1.5% · 50% · 0.52 | 4 · +2.6% · 75% · 0.60 | 4 · +3.8% · 100% · 1.35 |
| Turning up 20/45, M45 | 7 | 4 · +2.5% · 50% · 0.56 | 2 · +1.1% · 50% · 0.12 | 2 · +3.0% · 100% · 0.60 |
| Turning up 20/45, L45 | 4 | 4 · +2.4% · 75% · 0.61 | 3 · +7.3% · 100% · 1.98 | 3 · +6.5% · 100% · 2.01 |
| Turning up 5/60, M60 | 7 | 6 · +1.5% · 83% · 1.08 | 5 · +3.4% · 60% · 0.84 | 5 · +6.0% · 100% · 1.63 |
| Turning up 5/60, L60 | 10 | 9 · +0.4% · 67% · 0.23 | 6 · +3.6% · 67% · 0.99 | 5 · +3.4% · 100% · 1.41 |
| Turning up 10/60, M60 | 7 | 6 · +0.8% · 67% · 0.47 | 4 · +2.7% · 50% · 0.53 | 4 · +7.0% · 100% · 1.59 |
| Turning up 10/60, L60 | 8 | 7 · +0.6% · 71% · 0.33 | 5 · +5.1% · 80% · 1.25 | 4 · +4.5% · 100% · 1.68 |
| Turning up 20/60, M60 | 10 | 6 · -0.5% · 33% · -0.29 | 4 · +2.1% · 50% · 0.42 | 4 · +5.2% · 100% · 1.64 |
| Turning up 20/60, L60 | 6 | 5 · +0.9% · 60% · 0.33 | 4 · +6.9% · 100% · 1.56 | 4 · +6.1% · 100% · 2.09 |
| Turning up 5/90, M90 | 16 | 12 · +2.8% · 83% · 2.81 | 9 · +3.2% · 89% · 1.67 | 6 · +6.1% · 83% · 1.93 |
| Turning up 5/90, L90 | 9 | 9 · +2.9% · 78% · 1.29 | 7 · -0.4% · 71% · -0.21 | 5 · +2.5% · 80% · 0.97 |
| Turning up 10/90, M90 | 17 | 12 · +1.8% · 75% · 1.64 | 8 · +2.4% · 75% · 0.94 | 6 · +5.4% · 83% · 1.18 |
| Turning up 10/90, L90 | 7 | 7 · +1.1% · 71% · 0.45 | 5 · +0.5% · 60% · 0.18 | 4 · -1.2% · 75% · -0.28 |
| Turning up 20/90, M90 | 15 | 11 · +1.7% · 73% · 1.37 | 6 · +1.7% · 83% · 0.95 | 5 · +9.2% · 100% · 2.35 |
| Turning up 20/90, L90 | 7 | 7 · +1.4% · 57% · 0.48 | 4 · +1.1% · 75% · 0.37 | 3 · +5.0% · 100% · 1.02 |

**Revenue trend alone (ADR_f > ADR_w), every row in the condition; t on a non-overlapping subsample:**

| Pair | Rows (20d) | 5d mean excess (t) | 10d | 20d |
|---|---|---|---|---|
| 5/20 | 187 | +0.3% (1.01, n 49) | -0.3% (0.67, n 28) | -0.2% (0.21, n 15) |
| 10/20 | 186 | -0.3% (0.31, n 47) | -1.2% (-0.10, n 26) | -0.4% (-0.04, n 15) |
| 5/30 | 188 | +0.4% (1.03, n 48) | +0.1% (0.70, n 27) | +0.1% (0.18, n 14) |
| 10/30 | 195 | +0.0% (0.24, n 48) | -0.6% (-0.42, n 27) | -0.1% (-0.81, n 14) |
| 20/30 | 204 | -0.5% (-0.23, n 50) | -0.4% (-0.25, n 27) | -0.3% (-0.44, n 14) |
| 5/45 | 185 | +0.4% (0.06, n 47) | -0.2% (0.38, n 27) | +0.1% (-0.09, n 14) |
| 10/45 | 185 | -0.3% (-0.25, n 45) | -1.0% (-0.22, n 25) | -0.2% (-0.51, n 14) |
| 20/45 | 191 | +0.3% (0.13, n 47) | +0.4% (0.17, n 26) | +0.5% (0.04, n 13) |
| 5/60 | 201 | +0.3% (0.41, n 49) | +0.0% (-0.06, n 28) | +0.6% (-0.51, n 15) |
| 10/60 | 203 | +0.2% (0.17, n 49) | +0.0% (-0.19, n 26) | +1.1% (-0.73, n 15) |
| 20/60 | 202 | +0.5% (0.82, n 46) | +1.1% (0.87, n 24) | +1.3% (0.67, n 12) |
| 5/90 | 211 | +0.3% (0.41, n 50) | +0.5% (-0.41, n 28) | +1.6% (-0.52, n 14) |
| 10/90 | 210 | +0.2% (0.26, n 48) | +0.2% (0.01, n 25) | +1.5% (-0.21, n 14) |
| 20/90 | 205 | +0.6% (1.00, n 46) | +1.3% (0.91, n 24) | +2.0% (0.95, n 12) |

#### Decision rules applied (Addendum A)

- M20 vs M45: RMSE -24.2% lower (needs ≥ +10%), calibration 0.148 vs 0.142, turning-up 20d -2.3% vs +5.3% → keep ADR45
- M30 vs M45: RMSE -10.6% lower (needs ≥ +10%), calibration 0.164 vs 0.142, turning-up 20d +1.2% vs +5.3% → keep ADR45
- M60 vs M45: RMSE +9.8% lower (needs ≥ +10%), calibration 0.172 vs 0.142, turning-up 20d +7.0% vs +5.3% → keep ADR45
- M90 vs M45: RMSE +23.9% lower (needs ≥ +10%), calibration 0.145 vs 0.142, turning-up 20d +5.4% vs +5.3% → keep ADR45
- Fast window: no other fast window reaches t ≥ 2.5 with ≥ 6 episodes → keep 10
