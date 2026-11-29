# India VIX & Options Signals for MCX Ltd: Results

Run 29 Nov 2026 on data through Fri 27 Nov 2026, following `docs/VIX_Options_Signals_Preregistration.md`. The pre-registration and study code were committed before any result (2f4207f).

- **Scripts:** `research/vix_options_signals.py` (`fetch`, `inventory`, `run`, `size`, and the post-hoc `explore`) and `research/vix_options_check.py` (independent checks).
- **Every variant:** `docs/VIX_Options_Signals_Tables.md`.
- **Samples:**
  - VIX: 2,929 NSE sessions, Jan 2015 → Nov 2026;
  - MCX options (NSE bhavcopy): Sep 2021 → Nov 2026, with each indicator's own warm-up;
  - ADR overlap: Nov 2024 → Nov 2026 (503 sessions).

## Verdict

**No India VIX or MCX-option indicator is a usable leading indicator of MCX trend reversals, or a usable entry/exit signal, at any of the 286 pre-registered lookback/band combinations or the 5/10/20-day horizons.**

- **Nothing passes the pre-registered rules.** Of the 819 condition × horizon cells with at least 6 non-overlapping episodes, 5 reach |t| ≥ 2.5. Random-walk prices fed through the same pipeline give 1–13 such cells per run (size check, prereg G). On this test the real data look like noise.
- **No correlation either.** No feature's rank IC with 5/10/20-day forward returns reaches |t| ≥ 2.5. The largest is IV30 rank (250-day) against 20-day returns: IC +0.21, t 1.48.
- **Nothing adds to the revenue trend.** No signal adds anything reliable on top of ADR10 > ADR45 or the band "turning up" state (section 4).
- **Reversal timing is mostly price action.** VIX and option conditions do sit near swing highs and lows more often than chance. But plain price moves do it more strongly, and the strongest option effect (put skew) flags both tops and bottoms: turbulence, not direction (section 5).

**For the site and the paper trader: change nothing.** The ADR trend and band work remain the only revenue-linked signals with any support, and that support is itself weak (section 4 baselines).

## Answers

| Question | Answer |
|---|---|
| Which lookback and band works best as a **leading indicator of reversals**? | **None leads.** The best "lifts" come from price itself (troughs within 10 days after a bottom-decile 10-day return: 3.5× the base rate). The VIX and option lifts are smaller and shrink once recent price and volatility are matched. |
| Which works best as an **entry/exit signal**? | **None passes.** The best of the grid is two bear-side readings, both "suggestive" only: **put skew in its top 20% of 250 days** → −8.3% excess at 20 days (n 11, t −3.16, global p 0.20); **VIX z(120) ≥ +2** → −4.4% at 20 days (n 28, t −2.72, global p 0.40). |
| India VIX: level / percentile, z-bands, change, IV − RV | No edge at any window (10–250 days, expanding) or band (±1/1.5/2 SD; 10/20/80/90th pct). Best |t| at 20 days: 1.73 (percentile), 2.72 (z state), 1.44 (z re-entry), 1.05 (change), 0.98 (Nifty IV − RV). |
| MCX IV rank / percentile, IV − RV | No edge. Best |t| 1.29. Dropping settle-priced legs changes nothing (best |t| 1.15). |
| IV term structure | **Not testable:** the next-month ATM option trades too rarely (73 scoreable sessions; the bar is 250). |
| Put/call ratio (OI and volume) | No edge. Best: PCR(OI) 45-day pct ≥ 80 → −1.7% at 5 days (t −2.48, global p 0.78). |
| OI change, build-up quadrants | No edge. Best |t| 1.21. |
| **Contracts traded** (lot-adjusted notional, options and futures; high volume on up/down days) | No edge. Best |t| 1.62. Volume tells us nothing about the next 1–4 weeks of MCX returns. |
| Do VIX / options add anything on top of the ADR trend? | **Nothing reliable.** 2 of 18 incremental tests cross the pre-registered bar (HAC t 2.71 and 3.50), but neither signal works on its own, the overlap sample is two years, and 18 tests aren't corrected for multiplicity. Treat both as chance. |

## 1. Best interval and band per indicator

Each cell: non-overlapping episodes n · mean excess over the indicator sample's h-day mean · hit rate (raw return > 0) · t.
- **p_fw** = family-wise permutation p; **global p** = against the max |t| over the whole grid (1,000 shared circular shifts).
- **Halves** = 20-day mean excess in the first / second half of the sample.

| Family | Indicator | Best condition | 5d | 10d | 20d | p_fw 20d | Global p 20d | Halves 20d | Verdict |
|---|---|---|---|---|---|---|---|---|---|
| O1 | IV30 rank | IV30 rank45 ≥ 0.8 | 42 · +0.2% · 60% · 0.21 | 33 · -0.5% · 55% · -0.44 | 23 · -1.7% · 57% · -0.95 | 0.984 | 1.000 | -2.1% / -0.8% | no edge |
| O1 | IV30 percentile | IV30 pct90 ≥ 80 | 55 · +0.7% · 67% · 1.19 | 41 · +0.0% · 63% · 0.02 | 28 · -2.2% · 57% · -1.29 | 0.879 | 1.000 | -1.1% / -4.0% | no edge |
| O2 | IV30 − HV10 | IV30 − HV10 pct250 ≥ 90 | 30 · +1.0% · 67% · 0.98 | 27 · +0.4% · 70% · 0.31 | 22 · +2.9% · 59% · 1.09 | 0.886 | 1.000 | +0.3% / +6.0% | no edge |
| O2 | IV30 − HV20 | IV30 − HV20 pct120 ≤ 10 | 21 · +3.1% · 76% · 2.62 | 16 · +2.0% · 81% · 0.95 | 13 · +2.8% · 77% · 0.90 | 0.975 | 1.000 | +7.4% / -4.4% | no edge |
| O3 | Skew (95P − 105C) | Skew pct250 ≥ 80 | 21 · -2.2% · 48% · -1.41 | 16 · -3.2% · 44% · -1.54 | 11 · -8.3% · 27% · -3.16 | 0.002 | 0.201 | -8.8% / -7.7% | suggestive |
| O3 | IV term (near/next) | – | – | – | – | – | – | – | not scored (73 rows) |
| O4 | PCR (OI) | PCR (OI) pct45 ≥ 80 | 64 · -1.7% · 44% · -2.48 | 51 · -1.8% · 55% · -1.67 | 35 · -3.3% · 49% · -1.50 | 0.534 | 1.000 | -4.8% / -1.6% | no edge |
| O4 | PCR (volume) | PCR (volume) pct60 ≤ 10 | 69 · +0.7% · 64% · 1.03 | 53 · +0.8% · 64% · 0.80 | 34 · +1.7% · 68% · 0.92 | 0.980 | 1.000 | +0.3% / +2.9% | no edge |
| O5 | Option OI change | Option OI 5d change pct250 ≤ 10 | 42 · +0.3% · 67% · 0.32 | 36 · +1.5% · 64% · 1.00 | 33 · +2.5% · 76% · 1.21 | 0.724 | 1.000 | +2.9% / +2.1% | no edge |
| O5 | Futures OI change | Futures OI 10d change pct250 ≤ 10 | 33 · +0.3% · 61% · 0.36 | 30 · -0.3% · 57% · -0.24 | 22 · -2.6% · 64% · -1.19 | 0.741 | 1.000 | -2.5% / -2.7% | no edge |
| O5 | Build-up (5d) | Futures long unwinding (5d) | 70 · -0.3% · 53% · -0.49 | 57 · +0.1% · 58% · 0.05 | 37 · -2.3% · 57% · -1.19 | 0.744 | 1.000 | -3.8% / -0.7% | no edge |
| O6 | Option volume | Option volume pct20 ≤ 10 | 69 · -0.5% · 54% · -0.87 | 53 · -0.1% · 58% · -0.07 | 36 · -2.5% · 64% · -1.62 | 0.313 | 0.998 | -1.2% / -3.7% | no edge |
| O6 | Volume × direction | Option volume pct60 ≥ 80 on an up day | 95 · -0.7% · 56% · -1.17 | 66 · -0.8% · 62% · -0.89 | 44 · -1.6% · 50% · -0.98 | 0.966 | 1.000 | -3.0% / +0.0% | no edge |
| O6 | Futures volume | Futures volume pct20 ≥ 90 | 72 · +0.1% · 53% · 0.20 | 56 · +0.9% · 70% · 0.84 | 39 · +2.0% · 69% · 1.06 | 0.938 | 1.000 | +3.3% / +0.7% | no edge |
| V1 | VIX percentile | VIX pct-exp ≤ 20 | 86 · -0.9% · 45% · -1.67 | 64 · -0.9% · 48% · -1.16 | 48 · -2.3% · 52% · -1.73 | 0.521 | 0.995 | -3.9% / -0.4% | no edge |
| V2 | VIX z state | VIX z120 ≥ +2 | 44 · +0.1% · 50% · 0.07 | 35 · -0.9% · 57% · -0.70 | 28 · -4.4% · 46% · -2.72 | 0.147 | 0.400 | -4.4% / -4.4% | suggestive |
| V2 | VIX z re-entry | VIX z45 back above −2 | 32 · +0.6% · 56% · 0.85 | 24 · +1.3% · 75% · 1.12 | 23 · +3.2% · 65% · 1.44 | 0.972 | 1.000 | +3.5% / +3.0% | no edge |
| V3 | VIX change | VIX 5d change pct-exp ≥ 90 | 93 · +0.4% · 54% · 0.61 | 80 · +0.4% · 59% · 0.42 | 63 · +1.6% · 63% · 1.05 | 0.917 | 1.000 | -0.4% / +3.0% | no edge |
| V3 | Nifty IV − RV | VIX − Nifty HV20 pct120 ≤ 20 | 92 · +1.2% · 57% · 1.78 | 73 · +0.8% · 60% · 0.83 | 50 · +1.5% · 62% · 0.98 | 0.951 | 1.000 | -2.1% / +5.1% | no edge |

Baselines (the average day the excess is measured against):
- VIX sample: +0.7% / +1.3% / +2.6% at 5/10/20 days;
- option sample: about +1.4% / +2.8% / +5.5%.
MCX rose strongly over 2022–2026, so a "bear" reading here means *below-average* returns, not falls.

## 2. The two "suggestive" readings, in detail

- **Put skew high (skew pct250 ≥ 80):**
  - 20 days: −8.3% excess, hit 27% (3 of 11 episodes up), t −3.16.
  - It is the same sign in both halves (−8.8%, n 6; −7.7%, n 5). It passes the family-wise test (p 0.002), but **fails the global test (p 0.20)**.
  - It has only 11 episodes, all since Jan 2025: the skew needs two-sided traded OTM legs, which became regular only then.
  - At 5 and 10 days it is weaker (t −1.4, −1.5).
  - In the ADR overlap it adds nothing (β −0.8% at 20 days, t −0.23).
  - Read: a possible exit flag worth watching as data accumulate; not a rule.
- **VIX z(120) ≥ +2:**
  - −4.4% at 20 days (n 28, every year 2015–2026, both halves −4.4%), t −2.72, global p 0.40.
  - In the Nov 2024 – Nov 2026 overlap the sign flips (β +4.5%, t 1.42).
  - Read: not stable.

## 3. Correlation (IC)

All 187 IC cells (63 features × 3 horizons, less those with too little data) have |t| < 2.5. The highest are:
- IV30 rank (250 d) vs 20-day return: IC +0.21 (t 1.48);
- IV30 rank (90 d): +0.18 (t 1.40).

On the ADR overlap sample (24 non-overlapping 20-day observations), the partial ICs controlling for ADR10/ADR45 peak at |t| 1.76. Two features show it:
- IV30 rank 90: +0.35;
- VIX − Nifty HV20 pct120: −0.36.

Full table: Tables, Part I §4.

## 4. ADR baselines and incremental tests (point-in-time revenue, Nov 2024 → Nov 2026)

| Baseline | 5d | 10d | 20d |
|---|---|---|---|
| All days, mean h-day return | +1.2% | +2.5% | +5.0% |
| ADR10 > ADR45, every row in the condition | all rows 258, +0.1%; non-overlap 61 · +0.4% · t 0.47 | all rows 253, -0.3%; non-overlap 34 · +0.3% · t 0.16 | all rows 245, +0.8%; non-overlap 20 · +1.7% · t 0.77 |
| Band "turning up" (ratio method, from 2025-04-23), episodes | 5 · +2.8% · 80% · 0.87 | 4 · +1.8% · 75% · 0.47 | 4 · +6.2% · 100% · 1.76 |

**Incremental tests:** the best condition per indicator, 18 in all. OLS of the h-day return on 1 + trend_on + signal_on, with Newey–West standard errors.
- Two meet the "adds" rule (HAC |t| ≥ 2.5 at 20 days, same sign as standalone, ≥ 6 signal episodes):
  - **IV30 − HV10 pct250 ≥ 90:** β +7.0%, t 2.71, 10 episodes;
  - **VIX − Nifty HV20 pct120 ≤ 20:** β +8.8%, t 3.50, 7 episodes.
- **Neither is a finding.**
  - Neither signal does anything on its own (standalone 20-day t 1.09 and 0.98).
  - The 18 incremental tests have no multiplicity control.
  - Two years of overlapping daily returns with 7–10 episodes give fragile HAC errors. The synthetic run showed how far one cluster can push them.

Full table: Tables, Part I §5.

## 5. Reversal events (zig-zag 10%: 62 troughs, 62 peaks, 2012–2026)

**Pre-registered:**
- 63 of 548 condition × event lifts have p < 0.05, against about 27 expected by chance. That looks like an excess, but per the pre-registration this is supporting evidence only and has no family-wise control.

**Post-hoc controls (`explore`, not pre-registered).** A fixed-% zig-zag puts a trough right after a decline and puts more pivots wherever volatility is high, so a condition can "lead" pivots just by encoding the recent move.
- **Price alone beats every VIX and option condition:**
  - a bottom-decile 10-day return has a trough within 10 days at **3.5×** the base rate (V sample; 3.6× O sample);
  - a top-decile 5-day return has a peak within 10 days at 2.2× (V sample) and 1.8× (O sample).
  - VIX conditions with a reasonable number of episodes reach 1.3–1.8×. Expanding-percentile VIX ≥ 80 reaches 3.2×, but on only 9 episodes, and 1.8× after price matching.
- **Matching each episode start to its 10-day-return quintile × HV20 tercile** leaves 24 of the 63 below p 0.05.
  - The strongest survivor, put skew high, lifts **both troughs and peaks** (about 2× each). That says "a big swing is near", not which way, so it can't be traded on its own.
  - The VIX "back below +1" re-entries lift peaks (about 1.5–1.7×, and they hold after matching), yet their forward returns are flat: 20-day excess −1.2% to +0.7%, |t| ≤ 0.7, n 38–60.
  - None of the reversal effects shows up in forward returns, which is the test that matters for entries and exits.

## 6. Sensitivity (post-hoc)

- **Option legs that traded only.** On 21% of IV30 days at least one of the four ATM legs is settle-priced. On the IV-rank check day (5 Aug 2022), the settle-priced calls implied 0.53 against 0.37 for the traded put.
  - Re-running with untraded legs dropped (`run --traded-legs-only`) leaves O1/O2 with no edge (best |t| 1.15) and skew unchanged.
  - Nothing passes (Tables, Part III).
- **Determinism.** Two runs give identical output (JSON SHA-256 `d9ad398c5c861efd`, markdown `b8bf3662062ada0c`). The post-hoc flags leave the pre-registered output byte-identical.

## 7. Today's reading (27 Nov 2026; for context, not a signal)

- India VIX 16.55: 250-day percentile 74, z(60) +1.07.
- MCX IV30 37.1%: 250-day rank 0.24. IV30 − HV20 is in its bottom decile.
- PCR(OI) 0.90: above its 90th percentile at every window. Futures show a 5-day "long build-up".
- None of these has a tested edge (above).

## Verification (`research/vix_options_check.py`, independent code path; all checks passed)

```
0. Axis rebuilt from raw Dhan Nifty (4,709 sessions) — PASS; closes = raw Dhan NSE_EQ — PASS; VIX = raw Dhan (+18 listed yfinance days) — PASS
1. Hand recomputation from raw rows (own parsing, bisection Black-76, plain loops):
   VIX z120 on 2015-01-06: 17.42 vs prior-120 mean 13.9473, SD 1.2926 → z 2.686731 = run — PASS (pct250 70.8 = run)
   IV30 on 2022-08-05 from the 12 ATM legs (3 expiries) → 0.466848 = run; rank45 0.93216 = run; IV30 equal on all 45 prior rows — PASS
   PCR(OI) on 2022-01-27: puts 300,650 / calls 619,150 = 0.48559; pct45 84.444 = run — PASS
   Option / futures notional on 2022-08-10: ₹55.9 Cr / ₹33.2 Cr = run — PASS
2. All 822 condition×horizon cells: base, n, run starts, non-overlap selection, mean excess and t recomputed from raw closes by date — PASS (largest gap 1.4e-17)
3. Look-ahead: features rebuilt = run bit for bit — PASS; 50 random days with inputs truncated at t — every feature and condition at t unchanged — PASS;
   noise injected after t on 3 days — nothing at or before t changes — PASS; as-of revenue date never after the NSE date — PASS
4. Alignment:
   MCX vs NSE holidays: 23 MCX revenue days are NSE holidays; 0 NSE sessions lack an MCX revenue row (Sep 2024 →) — those mappings use the prior date — PASS
   Bhav dates off the axis are only dropped special sessions (Muhurat, DR drills) — PASS; options-sample axis days without bhav rows: 1 (2022-06-29, file missing at NSE)
   No IV30 uses an expiry with T < 7 days — PASS; |ΔIV30| median 0.0255 on roll days vs 0.0169 otherwise
   Split 2026-01-02: adjusted close ratio 1.0083 vs same-expiry future 11,063 → 2,223 (× 5 = 1.0047) — PASS; futures OI windows across it are missing (5 rows) — PASS
   Shares traded (count × lot) reproduce published turnover: UDiFF 0.9999, old format 1.0006 — PASS
   Dhan NSE_FNO futures are stitched by expiry position (each live id returns 331–366 bars from before its listing); they equal the bhav contract
     at that position on 360/371, 359/371 and 352/353 days — the misses are expiry days (Dhan keeps the expiring contract at position 0) plus one
     Dhan glitch on 2026-02-27, when all three ids match no bhav contract
   Dhan live options (Dec/Jan 3900 CE/PE) are not stitched and equal the bhav close and OI on every overlapping day (37/37)
   Dhan vs yfinance India VIX since 2015: 100% of 2,910 days within 0.5% — PASS
5. Determinism: identical output hashes over two runs
```

## Deviations from the pre-registration

1. **No change to any pre-registered definition, sample, metric or rule.** The tables in sections 1–4 are the pre-registered run.
2. **Added after the run (post-hoc, labelled as such; not used in any verdict rule):**
   - `explore`: the price-only and price + volatility-matched reversal controls (section 5);
   - `run --traded-legs-only`: the stale-price sensitivity (section 6).
   - Both are code additions behind a mode or flag. The pre-registered output is byte-identical with them in place.
3. **Checker detail.** The Dhan stitching check maps "position" using expiries after the date. The expiry-day misses it reports come from that convention, not from data errors (except 2026-02-27).
4. **Data.** NSE has no F&O bhavcopy for 2022-06-29. That session has no option features, as the rules provide. The IV term structure is "not scored" (73 rows < 250), as pre-registered.

## Data snapshot (cache `~/.cache/mcx-vercel/vix_options/`, SHA-256, first 16)

| File | Rows | SHA-256 |
|---|---|---|
| dhan/vix.json (IDX_I 21) | 4,706 | 48ad71928021fc0a |
| dhan/nifty.json (IDX_I 13) | 5,182 | fe5f90107510e44e |
| dhan/mcx_eq.json (NSE_EQ 31181) | 3,647 | 3b6a48ed616fb29d |
| yf/vix.csv, nifty.csv, mcx.csv | 4,590 / 4,709 / 3,630 | eea5ded8009f5a4d / 2c2941816dce599d / ccc0e499f43e184e |
| bhav/mcx_fo.csv (NSE F&O, MCX rows, 2015-01-01 → 2026-11-27) | 400,825 | 473afd5e455ea699 |

Reproduce:

```bash
scripts/mcx_uv.sh --extra research python -I research/vix_options_signals.py fetch          # Dhan, yfinance, bhavcopy (~1.5 h)
scripts/mcx_uv.sh --extra research python -I research/vix_options_signals.py run OUT.json
scripts/mcx_uv.sh --extra research python -I research/vix_options_check.py OUT.json
```

## Found on the way (not fixed here; production data)

- **`mcx_share_price`** has two wrong closes (NSE bhavcopy ÷ 5 in brackets):
  - 2025-03-18: 992.0 (1,022.79);
  - 2025-05-02: 1,256.6 (1,253.30).
- It also has six rows dated on NSE holidays, stale yfinance copies: 2026-01-15, 05-01, 05-28, 06-26, 09-14, 10-02.
- These feed the ADR band tracker's price alignment. They are worth a correction with the user's go-ahead.
