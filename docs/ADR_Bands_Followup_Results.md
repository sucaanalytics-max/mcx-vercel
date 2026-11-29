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
