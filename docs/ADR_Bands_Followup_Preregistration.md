# ADR Bands Follow-up: Pre-registration

Written 29 Nov 2026, **before** any result below was computed. Every variant listed is reported, and nothing is added or dropped after seeing outcomes. Any deviation goes in a "Deviations" section of the results, with the reason.

**Why this study.** The live ADR band tracker (`lib/strategy_bands.py`) fits price = a + b·ADR45 on prior days and draws bands at ±1 and ±2 residual SD **in rupees**. Its verdict comes from a pre-registered test of 20–21 Nov (private tusk-strategy-research repo). The internal meetings of 4, 25 and 26 Nov asked for five things that test did not cover:
1. bands on the **ratio of actual to predicted price** (mean ± SD), instead of a fixed rupee width;
2. a **non-linear** fit;
3. **20-day vs 45-day** ADR for the line;
4. the **ratio view**, price ÷ ADR;
5. an **earnings-model condition** in the logic tree, compared against the revenue-trend rule alone.

**What has already been seen (disclosure).**
- The tracker's verdict figures for the current method: MCX R² 0.88; price does not revert to the line (half-life ≈ 86 trading days); "turning up" on MCX alone +1.5% excess at 20 days (t 0.9); revenue trend 10d > 45d long-only passes on MCX (Sharpe 2.3, from Apr 2025).
- Two raw rows: 27 Nov 2026 (ADR45 ₹14.31 Cr, close ₹3,900) and late Dec 2025 (≈ ₹2,200, ADR45 ≈ ₹9.3 Cr).
- The meetings' claim that price varies about 18% around the line, against the ~10% band then in use.
- None of the variants below, their errors, hit rates or episode returns have been computed or seen.

---

## A. Data and timing (identical to the tracker)

- Revenue: `mcx_daily_revenue.total_rev_cr` from 2024-09-01. Positive values only. Muhurat sessions dropped. Today's row only if its source is final (`_mcx_band_inputs` in `api/models.py`).
- Price: `mcx_share_price.close` (split-adjusted), aligned as of each revenue date (last close on or before it, as `strategy_bands.align_close` does).
- ADR_w(t) = mean revenue of the last w revenue rows ending t. ADR10, ADR20, ADR45 as needed.
- Every fit for day t uses only the rows **before** t (expanding window, at least 120 pairs, same as `MIN_OBS`).
- Evaluation set: the days on which **all** variants have a fit (common sample), so every variant is scored on the same days.

## B. Variants (all reported): 4 forms × 2 windows = 8

The line's x is ADR_w, with w ∈ {45, 20}.

| Form | Centre for day t | z for day t |
|---|---|---|
| **L** (current) | OLS ŷ = a + b·x | (y − ŷ) / s, s = residual SD in ₹ |
| **M** (actual ÷ predicted) | same OLS line, times exp(μ) | (ln(y/ŷ) − μ) / σ, μ and σ = mean and SD of ln(y/ŷ) over prior days, under the current fit |
| **P** (power law) | exp(α + β·ln x) from OLS of ln y on ln x | log residual / its SD |
| **R** (ratio) | x · exp(μ) | (ln(y/x) − μ) / σ, μ and σ over prior days |

L45 must reproduce `strategy_bands.compute` (same a, b, s, z); this is checked in the script.

## C. Metrics

1. **Out-of-sample error.** e_t = ln(y_t) − ln(centre_t). Report the RMSE and the mean (bias) over the common sample. L and M share a line, so they differ only in their bands.
2. **Band calibration.** Share of days with |z| ≤ 1 and |z| ≤ 2: overall, and within each tercile of the closing price (terciles over the common sample). **Calibration error** = mean of |hit − 68%| and |hit − 95%| across the three terciles.
3. **Band width.** ±1σ as % of the centre: today, and the average over the sample. Compared with the old ~10% and the 15–16% the meeting asked for.
4. **Episode tests** (bull-only primary; bear side reported, not acted on):
   - Signal known after 23:30 on revenue day i. Entry at the close of row i+1, exit at the close of row i+1+h, h ∈ {5, 10, 20}.
   - Excess = episode return minus the mean h-day return over all common-sample rows.
   - Episodes are run starts (the condition was false the row before). For the t-statistic, an episode counts only if it starts at least h rows after the last counted one, so the windows don't overlap. Report n, mean excess, hit rate, and t.
   - Conditions:
     - a. **Turning up**, per variant: ADR10/ADR45 > 1 and z ≤ −1 (all 8 variants).
     - b. **At lower**, per variant: z ≤ −2.
     - c. **Short ÷ long thresholds**, alone and combined with M45 z ≤ −1: ADR10/ADR45 > {1.00, 1.05, 1.10, 1.15, 1.30}; ADR20/ADR45 > 1.10; the structure ADR10 > ADR20 > ADR45.
     - d. **Earnings condition** (Pranay's tree): ADR10 > ADR45, z ≤ −1 on **both** the M45 line and R45, and close ≤ the house model's base case. Base case = `house_model.house_calc` at default inputs, with `adr_fy28` = that day's ADR45 and val_date = that day (fixed base, no ADR growth, as agreed 25 Nov). Also reported: the same with the default FY27/FY28 growth applied to ADR45. Caveat: the house model's FY26 inputs were only known after the FY26 results (May 2026), so before then this condition carries mild look-ahead.
     - e. **Bear mirror** of a (ADR10/ADR45 < 1 and z ≥ +1), for each form at w = 45.
   - Baselines: all days; the revenue trend alone (ADR10 > ADR45, every row in the condition); the current tracker rule (a under L45).

## D. Decision rules (fixed now)

- **Band method on the page.** Recommend replacing L with M, P or R if that variant has (i) a lower calibration error than L and (ii) an out-of-sample RMSE no more than 5% worse than L's. When several qualify, pick the one with the lowest calibration error.
- **Non-linear fit.** P replaces the straight line only if its RMSE is at least 5% lower than L's at the same window.
- **Window.** ADR20 replaces ADR45 only if its RMSE is at least 10% lower **and** its turning-up 20-day mean excess is not lower than ADR45's.
- **Signals.** Report only. No trading rule on the page changes on the strength of this study. The episode counts are small, and the earlier test found MCX-only results not significant.
- **Ratio view.** Report only. Whether it goes on the page is the user's call at the checkpoint.

The recommendation goes to the user. The page changes only after they confirm it.

---

## Addendum A: window grid (written 29 Nov 2026, before any of it was computed)

**Why.** The user asked whether a 60-day ADR or another window and fast/slow combination gives a better R² or better backtests than the 45-day line.

**Already seen (disclosure).** All results in `docs/ADR_Bands_Followup_Results.md`: ADR20 vs ADR45 under every form; M45 adopted for MCX; the turning-up and revenue-trend numbers for the 10/45 and 20/45 pairs. Windows 30, 60 and 90, and fast windows 5 and 20 against a slow line, have not been computed.

**Grid.**
- Slow window (the line's x) w ∈ {20, 30, 45, 60, 90}, each under forms L, M, P, R (as in section B): 20 variants.
- Fast window f ∈ {5, 10, 20} with f < w, used for the turning-up condition and the revenue-trend rule (ADR_f > ADR_w).

**Samples.**
- Primary: the days on which **every** variant in the grid has a fit (set by w = 90, so it starts later than the main study). All windows are scored on the same days.
- Secondary: each window on its own longest sample, for the error table only.

**Metrics.**
- **In-sample R²**: price on ADR_w over the primary sample. This is what the team's sheet shows. It is descriptive only, because it uses every day, including later ones, to draw the line.
- Out-of-sample error, bias, calibration error and ±1σ width, as in section C.
- Episodes at 5/10/20 days, as in section C4:
  - turning up (ADR_f / ADR_w > 1 and z ≤ −1) under M_w and L_w, for every (f, w) pair;
  - the revenue trend alone (ADR_f > ADR_w, every row in the condition, non-overlapping subsample for t), for every pair.

**Decision rules (fixed now).**
- A window w replaces 45 on the page only if, on the primary sample, M_w has all of:
  - an out-of-sample RMSE at least **10%** lower than M45;
  - a calibration error **no higher** than M45's;
  - a 20-day turning-up mean excess (f = 10) **no lower** than M45's.
- In-sample R² decides nothing.
- The fast window stays at 10 unless another f gives a 20-day turning-up excess with **t ≥ 2.5** on non-overlapping episodes and at least 6 episodes. The bar is set high because the grid makes about 30 signal comparisons; at 5%, one or two would pass by chance.
- Signal results otherwise remain report-only.
