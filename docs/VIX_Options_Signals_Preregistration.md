# India VIX & Options Signals for MCX Ltd: Pre-registration

Written 29 Nov 2026, **before** any feature in this study was compared with any return. Every variant listed is reported, and nothing is added or dropped after seeing outcomes. Any deviation goes in a "Deviations" section of the results, with the reason and whether results had been seen at the time.

**Question.** Does India VIX, or MCX Ltd's own stock options (IV, IV − realised vol, put/call ratio, OI change, contracts traded), give a usable **leading indicator of trend reversals**, or **entry/exit signals**, for the MCX Ltd share price (NSE: MCX)? Which lookback and which band works best for each indicator? And does any of it add anything on top of the ADR10 > ADR45 revenue trend and the live ADR-band "turning up" state?

**What has already been seen (disclosure).**
- **Earlier work (memory and docs):**
  - the options agent found no intraday edge (28 Oct);
  - the 45-day ADR trend predicted 1–4 week returns (IC 0.15–0.27, t ≈ 2), on the bull side only;
  - the momentum composite inverted out of sample after Mar 2026;
  - ADR bands follow-up (29 Nov): turning up under M45 gave n 4, +4.0% excess at 20 days (t 1.49); the revenue trend alone gave −0.7% excess at 20 days over Apr 2025 – Nov 2026; the bear mirror gave −4.7% at 5 days (t −2.70).
- **The data inventory below** (sources, date ranges, row counts, cross-source agreement, coverage, units). It contains no returns.
- **Individual values seen:**
  - India VIX on the last three sessions (17.67, 16.84, 16.55) and on ten sampled dates in the cross-check;
  - MCX closes around the split and on three disputed days;
  - MCX live option closes and OI for four contracts on Dhan (Dec/Jan 3900 CE/PE).
- **General knowledge.** The equity-market literature reads high VIX as contrarian-bullish for the index. That is why **no direction is assigned in advance**: both sides of every band are reported.
- **Not computed or seen:** any feature in this study against any forward return, episode, IC or reversal event.

---

## A. Data (from the inventory, `research/vix_options_signals.py inventory`)

Run 29 Nov 2026 on data through Fri 27 Nov 2026. The cache lives outside git (`~/.cache/mcx-vercel/vix_options/`); the SHA-256 of each input is in the results doc.

| Source | Holds | Checked against | Result |
|---|---|---|---|
| **Dhan India VIX** (IDX_I 21) | 4,706 daily bars from 2007-11-01. The 85 bars before the Mar 2008 launch are zero and treated as missing | yfinance `^INDIAVIX` | Since 2015, 99.97% of 2,916 common days agree within 0.5%; the largest gap is 0.90%, on 2018-11-07, a Muhurat session that is dropped. Ten sampled dates match to the cent. Three axis days with no Dhan bar (2020-05-04, 2021-02-12, 2021-03-30, plus 15 in 2009) take the yfinance value |
| **Dhan Nifty 50** (IDX_I 13) | 5,182 bars from 2006 | yfinance `^NSEI` | Identical on all 4,709 common days |
| **Dhan MCX Ltd** (NSE_EQ 31181) | 3,647 bars from listing (2012-03-09), split-adjusted (÷ 5 before 2 Jan 2026), not dividend-adjusted | yfinance `MCX.NS`, `mcx_share_price`, NSE bhavcopies | Three days are off by more than 0.2%: 2019-03-18, 2025-03-18 and 2025-05-02. The **NSE equity bhavcopy ÷ 5 gives 156.81, 1,022.79 and 1,253.30, which are Dhan's values**, so no overrides. UDiFF `UndrlygPric` (÷ 5 before the split) agrees on all 594 days. *Aside:* `mcx_share_price` carries the two wrong 2025 values and six rows on NSE holidays (not used here) |
| **NSE F&O bhavcopy**, MCX `OPTSTK`/`FUTSTK` | 400,825 rows on 1,899 days. All 2,950 NSE days from 2015 were requested; NSE has no file for 2021-03-30 and 2022-06-29 | – | MCX was in F&O from **Apr 2017 to Sep 2019** and from **Aug 2021 to now** |
| Dhan MCX options | Live contracts only, each from its first trade (e.g. Dec 3900 CE from 11 Nov 2026). The expired-options endpoint gives DH-905 (retested 29 Nov) | – | Too short (≤ 3 months), so the bhavcopy is used. Dhan's live contracts are the cross-check |
| Dhan MCX futures (NSE_FNO) | **Stitched by expiry position**: the Dec 2026 id returns bars from Jan 2025, the same quirk as MCX commodity futures. Option ids are not stitched | bhavcopy | Checked in H |
| Repo: `mcx_options_feed`, `mcx_options_paper` | 16 rows (28 Oct – 27 Nov 2026) and 5 rows | – | Too short; descriptive only |

**Units (checked).**
- **OI** is in shares in both bhavcopy formats. It is continuous across the format switch on 8 Jul 2024 (option OI 2.39 M → 2.76 M shares).
- **Old `CONTRACTS` and UDiFF `TtlTradgVol` are both contract counts.** Published turnover ÷ (count × lot × close) has a median of 1.0006 (old, n 3,347) and 0.9999 (UDiFF, n 1,774).
- **Lot:**
  - UDiFF's published `NewBrdLotQty` where it exists; otherwise the gcd of the contract's OI over its life, pre- and post-split separately. (A one-day gcd failed for thin far months.)
  - The life-gcd agrees with the published lot on 88,174 of 90,522 UDiFF rows. The rest are two expiries (Nov and Dec 2024) whose lot changed mid-life (200 → 100); there the published per-row lot is used.
  - Lot history: 500 (2017) → 700 (2018) → 350 (2021) → 400 (2022) → 200 (2024) → 100 (Nov 2024) → 125 (2025) → 625 at the split (125 × 5) → 225 (2026).
- **The split on 2 Jan 2026** multiplied option OI in shares by 5 (3.12 M → 15.83 M), so it is the one **OI unit break**. The same-expiry future went from 11,063 to 2,223.

**Options sample start (coverage rule).** The first month from which at least 80% of NSE days, in every month to the end, have a traded near-month ATM option is **September 2021**. The 2017–2019 stretch is not used: it ended when MCX left F&O, and a 23-month gap follows.

**Feature coverage** (days with a value, 2017–2026):
- IV30: 1,854 days;
- skew: 1,358 days;
- IV term: 689 days. The next-month ATM option often doesn't trade, so expect "not scored";
- PCR: 1,888 days.

**Axis.**
- 4,709 NSE sessions from 2007-11-01 to 2026-11-27, of which 2,935 are from 2015.
- Dropped: 12 NSE Muhurat sessions (2015–2026) and the 3 DR-drill Saturdays of 2024 (20 Jan, 2 Mar, 18 May).
- Budget-day weekend sessions are kept (2015-02-28, 2020-02-01, 2025-02-01, 2026-02-01).
- Since Sep 2024, every NSE session has an MCX revenue row, and 23 MCX sessions fall on NSE holidays.

## B. Axis and timing

- **One row per NSE trading day:** the Dhan Nifty 50 calendar from 1 Nov 2007, minus the sessions listed in A, which come off the axis.
- **Price:** Dhan NSE_EQ 31181 daily close (split-adjusted; not dividend-adjusted, as `mcx_share_price`).
- **Features:**
  - VIX and option features for day t use day t's close (published by 15:30, the bhavcopy by the evening);
  - ADR features for day t use the last MCX revenue row dated **on or before t** (known 23:30). The mapping never goes forward.
- **Entry and exit.** A signal on row t is entered at the **close of row t+1** and exited at the close of row t+1+h, h ∈ {5, 10, 20} trading days. That is one day later than a VIX signal strictly needs, kept so every family follows the same rule.
- **No look-ahead in the normalisers:**
  - every percentile, z-score and rank for day t uses the **L rows before t** (t excluded), and needs at least 80% of that window valid;
  - "expanding" uses every prior row and needs at least 250;
  - no fit or threshold uses any later row.

## C. Features

**VIX families.** VIX = Dhan India VIX close; on the days listed in A where Dhan has no bar, yfinance `^INDIAVIX`.
- VIX percentile.
- VIX z = (VIX_t − mean) ÷ SD over the window (SD with ddof 1).
- VIX k-day change = ln(VIX_t ÷ VIX_{t−k}).
- **Nifty IV − RV** = VIX − 100 × HV20(Nifty), where HV_m = SD (ddof 1) of the m daily log returns ending t, × √252. India VIX has no traded term structure, so this implied-minus-realised spread is the proxy.

**Option families** (from the NSE F&O bhavcopy, MCX `OPTSTK`/`FUTSTK` rows only):
- **Forward per expiry:** F_e = that expiry's futures close (the settle price if the close is missing or zero). This is the stress-test convention, and it handles the 1:5 split.
- **Option price:** the close if the leg traded that day (contract count > 0); otherwise the settle price, and the leg counts as **untraded**.
- **IV:** Black-76 with r = 6.5% flat (discount factor only), T = calendar days to expiry ÷ 365, solved by Brent on [0.0001, 5]. NaN outside the no-arbitrage bounds.
- **ATM IV per expiry (T ≥ 1 day):**
  - take the strikes just below and just above F_e; at each, the mean of the valid call and put IVs;
  - interpolate linearly in strike to F_e, or use the one strike that has a value;
  - **at least one of the four legs must have traded**, or the expiry has no ATM IV.
- **IV30:**
  - take expiries with T ≥ 7 days and an ATM IV;
  - interpolate total variance (σ²T) between the last expiry with T ≤ 30 days and the first with T > 30 days;
  - if 30 days isn't bracketed, use the nearest eligible expiry (no extrapolation).
- **IV term** = ATM IV of the first eligible expiry ÷ ATM IV of the second.
- **Skew:**
  - per expiry, put IV at the strike nearest 0.95·F (below F) minus call IV at the strike nearest 1.05·F (above F), **both legs traded**;
  - interpolated linearly in T to 30 days between the same two expiries as IV30, or whichever of the two exists.
- **IV − RV** = IV30 − HV_m(MCX close), m ∈ {10, 20}.
- **PCR (OI)** = Σ put OI ÷ Σ call OI, all strikes and expiries. **PCR (volume)** = the same on shares traded.
- **Shares traded** = contract count (old `CONTRACTS`, UDiFF `TtlTradgVol`) × lot, with the lot as in A.
  - A leg **traded** if its count > 0.
  - The lot is a contract specification fixed at listing, so inferring it from the contract's whole-life OI is not market look-ahead.
- **OI k-day change (like-for-like):**
  - Σ OI_t ÷ Σ OI_{t−k} − 1 over the expiries that are alive after day t **and** present on both days, separately for options and futures;
  - missing when the window crosses an OI unit break listed in A (the split).
- **Build-up (k = 5):** the sign of the 5-day price change × the sign of the futures OI 5-day change.
  - Long build-up: up, up.
  - Short build-up: down, up.
  - Short covering: up, down.
  - Long unwinding: down, down.
- **Contracts traded (volume):**
  - lot-adjusted **notional** = shares traded × F of the row's expiry, separately for options and futures;
  - raw contract counts aren't comparable across lot revisions and the split, so they are reported only as a check.

## D. Conditions (286; every one reported at 5, 10 and 20 days)

| Family | Indicator | Lookbacks L | Bands | n |
|---|---|---|---|---|
| V1 | VIX percentile | 60 / 120 / 250 / expanding | ≤ 10, ≤ 20, ≥ 80, ≥ 90th | 16 |
| V2 | VIX z **state** (in the band) | 10 / 20 / 45 / 60 / 90 / 120 | z ≥ +1, +1.5, +2; z ≤ −1, −1.5, −2 | 36 |
| V2 | VIX z **re-entry** (back inside: z_{t−1} ≥ k and z_t < k, or the mirror) | same | k = 1, 1.5, 2, both sides | 36 |
| V3 | VIX k-day change, k = 5 / 10 / 20 | expanding | ≤ 10, ≥ 90th | 6 |
| V3 | Nifty IV − RV | 120 / 250 | ≤ 10, ≤ 20, ≥ 80, ≥ 90th | 8 |
| O1 | IV30 rank ((x − min) ÷ (max − min)) | 45 / 60 / 90 / 120 / 250 | ≤ 0.1, ≤ 0.2, ≥ 0.8, ≥ 0.9 | 20 |
| O1 | IV30 percentile | 45 / 60 / 90 / 120 / 250 | ≤ 10, ≤ 20, ≥ 80, ≥ 90th | 20 |
| O2 | IV30 − HV10, IV30 − HV20 | 60 / 120 / 250 | ≤ 10, ≤ 20, ≥ 80, ≥ 90th | 24 |
| O3 | IV term; skew | 60 / 120 / 250 | ≤ 10, ≤ 20, ≥ 80, ≥ 90th | 24 |
| O4 | PCR (OI); PCR (volume) | 20 / 45 / 60 / 90 / 120 | ≤ 10, ≤ 20, ≥ 80, ≥ 90th | 40 |
| O5 | Option OI and futures OI change, k = 5 / 10 | 120 / 250 | ≤ 10, ≥ 90th | 16 |
| O5 | Futures build-up quadrants (k = 5) | – | the four quadrants | 4 |
| O6 | Option volume, futures volume (notional) | 20 / 60 / 120 / 250 | ≤ 10, ≤ 20, ≥ 80, ≥ 90th | 32 |
| O6 | Volume × direction: volume percentile (L = 60) ≥ 80 on an up day / a down day, options and futures | – | – | 4 |

Percentiles count ties as half.

## E. Samples

- **V families (V1–V3):** NSE days from **1 Jan 2015** to the latest day. Normalisers may use VIX and Nifty history from Nov 2007 (prior rows only).
- **O families (O1–O6):** from **1 Sep 2021** (the coverage rule in A) to the latest day.
- **Indicator sample:** each indicator (a row group in D, e.g. "VIX z state", "PCR (OI)") is scored on the rows from its family's start where **every** condition of that indicator is defined and the price exists. The excess baseline is that sample's mean h-day return.
  - Scoring per indicator rather than per family is needed because option indicators differ in coverage: the IV term and skew need liquid next-month or OTM legs.
  - An indicator with fewer than **250** scoreable rows is reported as "not scored".
- **ADR overlap sample:** rows where ADR10/ADR45 exists on point-in-time revenue, i.e. `mcx_daily_revenue` from **1 Sep 2024**, loaded exactly as `research/adr_bands_followup.load()` (Muhurat sessions dropped). The stored Jan 2022 – Aug 2024 series was scaled to quarterly reports, which is look-ahead, so it is not used. The band state (`strategy_bands.compute(method="ratio")`, the live page's MCX method) exists from its first fitted day.

## F. Targets and metrics

1. **Episodes**, as in `research/adr_bands_followup.py`, whose `episodes`, `fwd` and `stats_of` are reused:
   - an episode is a run start (the condition false on the previous row of the indicator sample);
   - for the t-statistic, an episode counts only if it starts at least h rows after the last counted one and its exit is inside the data;
   - report starts, n, the mean excess over the indicator baseline, the hit rate (raw return > 0) and t.
2. **Both sides.** Each condition's mean excess is reported with its sign. A positive excess is a bull (entry) signal, a negative one a bear (exit) signal.
3. **Split sample.** Each indicator sample is cut at its middle row. Per half: n and mean excess (full-sample baseline) at every horizon.
4. **Permutation (single-step max-T):**
   - 1,000 circular shifts of each condition series within its indicator sample, against the fixed returns, seed 20261129;
   - one uniform draw u per shuffle, **shared by every condition in the grid**, with offset = 60 + ⌊u · (n_min − 120)⌋, where n_min is the shortest indicator sample in the family. Conditions keep their correlation within and across families;
   - each shuffle records the largest |t| among conditions with n ≥ 6, per horizon, both per family and over the whole grid;
   - **p_fw** = (1 + #(family max ≥ |t|)) ÷ 1,001;
   - **global p** = the same against the whole-grid max.
5. **Reversal events (leading-indicator test):**
   - a 10% zig-zag on the MCX close, each trough or peak dated at the extreme; only confirmed pivots count, and rows within 10 days of the last confirmation are dropped;
   - for each condition: trough-lift = P(trough in [t, t+10] | episode start at t) ÷ P(trough in [t, t+10]) over the indicator sample, and the same for peaks;
   - p = the share of 1,000 circular shifts with lift ≥ observed. This is per condition, not family-wise, and supporting evidence only.
6. **IC (correlation):**
   - for every normalised feature (63), the Spearman IC with the 5/10/20-day forward return, averaged over the h non-overlapping subsamples of the rows where the feature exists (from the family start), with t from the mean IC and mean n (as `research/adr_stress_test.ic_nonoverlap`);
   - on the ADR overlap sample, the raw IC and the **partial** IC controlling for ADR10/ADR45 (ranks, linear residuals);
   - report only.
7. **Baselines (every results table):**
   - all days (mean h-day return);
   - ADR10 > ADR45, every row in the condition, with the non-overlapping subsample for t;
   - band "turning up" episodes on the overlap sample.
8. **Incremental test.** On the overlap sample, OLS of the h-day return on [1, trend_on, signal_on] over every row, with Newey–West standard errors (Bartlett, lag h − 1). Also reported: the number of non-overlapping signal episodes inside the overlap sample, and the episodes of trend ∧ signal against the trend alone.
   - signal_on is the condition's daily value (in the band, or the re-entry day).
   - It is run for the best condition per indicator and for every condition that passes.
9. **Costs.** Passers are also shown net of a 0.25% round trip (equity delivery: STT both sides, exchange and stamp charges).

## G. Decision rules (fixed now)

- **Pass** (per condition and horizon) requires **all** of:
  1. non-overlapping n ≥ 6;
  2. |t| ≥ 2.5;
  3. the mean excess has the same sign in both halves as in the full sample, with at least 3 counted episodes in each half;
  4. family-wise p_fw < 0.05;
  5. **global p < 0.05**.
- **Why rule 5.** Before writing these rules, the full pipeline was run on **synthetic random-walk prices** (real features, fake MCX close: daily drift 0.05%, vol 2.2%; `vix_options_signals.py size 10`), so no real outcome was involved. Every pass in these runs is false by construction.
  - **First, with option data through 2019 only** (the download was still running):
    - rules 1–2 alone (the bar in the brief) passed 1–15 cells per run;
    - rules 1–4 passed something in 4 of 10 runs;
    - adding rule 5 passed nothing in all 10.
  - **Then, on the final data (options from Sep 2021):**

    | Run | Cells with n ≥ 6 and abs(t) ≥ 2.5 | Pass, rules 1–4 | Pass, all rules |
    |---|---|---|---|
    | 0 | 8 | 1 | 0 |
    | 1 | 12 | 4 | 0 |
    | 2 | 4 | 1 | 0 |
    | 3 | 7 | 1 | 0 |
    | 4 | 2 | 1 | 0 |
    | 5 | 13 | 2 | 0 |
    | 6 | 4 | 2 | 0 |
    | 7 | 5 | 0 | 0 |
    | 8 | 3 | 0 | 0 |
    | 9 | 1 | 0 | 0 |

  - **So the per-family rule alone gives a false pass in 7 of 10 noise runs; with rule 5, none.** In those runs the 95th percentile of the global max |t| was about 3.6–3.9.
- **Best interval and band per indicator** = the condition with the highest |t| at 20 days among those with n ≥ 6. It is labelled "best of grid" unless it passes.
- **Adds on top of the ADR trend:** the signal's HAC |t| ≥ 2.5 at 20 days, with the same sign as its standalone mean excess, **and** at least 6 non-overlapping signal episodes inside the overlap sample.
  - The episode floor is there because, on synthetic prices, a single cluster of signal days gave a HAC t of 7.
- **Verdict per indicator:**
  - **usable** means it passes (and, for a claim on top of the ADR trend, adds);
  - **suggestive** means |t| ≥ 2 at 20 days but it fails another rule. Noise produces this routinely (see rule 5), so it is direction only;
  - otherwise **no edge**.
  - A passing bull signal whose trough-lift p ≥ 0.05 is an entry signal, not a reversal *leading* indicator. The same goes for bear signals and peaks.
- **Report only.** Nothing on the site, in the paper trader or in the house model changes on the strength of this study. The user decides what to do with any pass.

## H. Verification (in `research/vix_options_check.py`, an independent code path)

1. **Hand recompute** of one VIX day, one IV-rank day, one PCR day and one volume day from the raw cached rows:
   - its own CSV/JSON parsing, a **bisection** Black-76 solver, plain loops;
   - print the raw rows and intermediate values;
   - assert agreement (IV to 1e-4, other values to 1e-6).
2. **Episode returns:** every counted episode return is recomputed from the raw Dhan closes by date, and n, mean excess and t are compared for every condition.
3. **Look-ahead:**
   - for 50 random days, the features recomputed on inputs truncated at t must equal the full run;
   - replacing all inputs after t with noise must change nothing at or before t;
   - the as-of revenue date must never be after t.
4. **Alignment:**
   - NSE vs MCX holidays (counts of each kind);
   - bhav dates vs the axis;
   - no IV30 uses an expiry with T < 7 days, and IV30 jumps on roll days vs other days;
   - the split (adjusted-close ratio vs the futures ratio × 5; OI windows across it missing);
   - the UDiFF unit switch;
   - Dhan NSE_FNO stitching: futures ids are stitched by expiry position like MCX's, options are not; bhav vs Dhan closes and OI on live contracts;
   - Dhan vs yfinance VIX.
5. **Determinism:** two runs give an identical output hash.
