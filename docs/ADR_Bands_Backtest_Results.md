# ADR bands: what the signals would have made if traded

Run 30 Nov 2026 on data through 27 Nov 2026. Script: `research/adr_bands_backtest.py`.
**Descriptive, not pre-registered.** The rules were written after the follow-up study
(`docs/ADR_Bands_Followup_Results.md`) had already been run on the same days, so this is
not an independent test of any of them.

A second implementation, written from the rule definitions alone without the script, reproduced
every figure below: totals, drawdowns, days invested, wins, the trade lists and the luck-check shares.
The turning-up and logic-tree trades also equal the follow-up study's 20-day episodes exactly.

## Setup

- **Data, bands and sample:** the same as the follow-up. The MCX share, M45 bands (actual ÷ predicted,
  fitted on prior days only) and R45, over 410 trading intervals from close 24 Apr 2025 to close 27 Nov 2026.
  The common sample starts 23 Apr 2025.
- **Timing:** a signal on revenue day *i* is known after 23:30, so the trade happens at the close of day *i*+1.
- **Costs:** 0.125% per side (0.25% per round trip). Cash earns nothing. Shorts carry the same cost and no borrow fee.
- **Luck check:** slide each rule's position series (gross, no costs) to every other start
  date (409 circular shifts) and record the share of shifts whose total return is at least the actual one.

| Rule | Definition |
|---|---|
| BH | Buy and hold |
| ST, trim when stretched | Hold, except on days after ADR10 < ADR45 and M45 z ≥ +1 |
| RT, revenue trend | Hold on days after ADR10 > ADR45; cash otherwise |
| TU, turning up | New signal ADR10 > ADR45 and M45 z ≤ −1 → hold 20 trading days; signals during a trade are ignored |
| TR, logic tree | TU, plus R45 z ≤ −1 and close ≤ house base case (ADR45, no growth); same holding rule |
| SH, bet on a fall | New signal ADR10 < ADR45 and M45 z ≥ +1 → short for 20 trading days |

## Results

| Rule | Total (net) | Max drawdown | Days in | Trades (closed) | Closed wins | Avg trade (net) | Shifts ≥ actual |
|---|---|---|---|---|---|---|---|
| BH | +212.4% | −24.5% | 410 | – | – | – | – |
| ST | **+304.1%** | −16.9% | 325 | 13 (12) | 9/12 | +12.2% | **0.2%** |
| RT | +136.7% | −18.4% | 233 | 14 (13) | 8/13 | +5.8% | 15.9% |
| TU | +52.0% | −10.2% | 80 | 4 (4) | 4/4 | +11.1% | 10.3% |
| TR | +43.6% | −10.2% | 80 | 4 (4) | 4/4 | +9.5% | 17.8% |
| SH | −31.1% | −34.8% | 160 | 8 (8) | 3/8 | −4.3% | 22.5% |

Each cell in "Shifts ≥ actual" is the share of the 409 shifts that did at least as well as the actual rule.

**TU trades:** signal day → buy at the close → sell at the close, with the gross return:
- 7 Oct 2025 → 8 Oct → 6 Nov: +12.96%
- 21 Nov 2025 → 24 Nov → 22 Dec: +9.69%
- 1 Feb 2026 → 2 Feb → 2 Mar: +7.73%
- 23 Mar 2026 → 24 Mar → 22 Apr: +15.06%

**TR trades:**
- Its first trade is 20 Oct 2025 → 22 Oct → 19 Nov: +6.66%.
- On 7 Oct 2025 the R45 or house-base test failed, so TR waited for the next signal.
- It entered on 22 Oct, because 21 Oct (Muhurat) is not a revenue row.
- Its other three trades are TU's last three.

**ST, the spells out of the share (12):**
- In those spells the share fell 9 times, and by −25.0% in total.
- The one large miss was 10 Apr 2026: out at ₹2,669, back in at ₹3,391 on 15 May 2026 (+27.0%).

**SH:** 5 of 8 shorts lost. The worst ran from 29 Jul to 26 Aug 2026: the share rose 23.3% against the short.

## Timing and costs (added 30 Nov 2026)

Each cell shows what ₹100 became.
- **"1 day later":** every position is shifted one trading day later, so trades happen at the close two days after the signal.
- **Higher costs:** the same trades priced at 0.25% and 0.5% per side.

| Rule | As run | 1 day later | 2 days later | Cost 0.25%/side | Cost 0.5%/side |
|---|---|---|---|---|---|
| BH | ₹312.4 | ₹321.4 | ₹315.2 | ₹311.7 | ₹310.1 |
| ST | ₹404.1 | ₹371.9 | **₹290.0** | ₹391.2 | ₹366.5 |
| RT | ₹236.7 | ₹170.1 | ₹170.6 | ₹228.5 | ₹213.0 |
| TU | ₹152.0 | ₹136.9 | ₹124.8 | ₹150.5 | ₹147.5 |
| TR | ₹143.6 | ₹134.6 | ₹122.3 | ₹142.1 | ₹139.3 |
| SH | ₹68.9 | ₹65.4 | ₹58.6 | ₹67.7 | ₹65.4 |

- **ST's lead depends on trading at the next close.**
  - It leads buy and hold by about ₹92 at the next close.
  - One day later the lead is about ₹50.
  - Two days later ST trails by ₹25.
  - Most of the edge comes in the first day or two after the signal, which fits the follow-up's strongest result being at 5 days.
- **Costs hardly matter.** Even at 0.5% per side, ST ends at ₹367.

## Data checks (30 Nov 2026)

- **Share prices against Yahoo Finance (MCX.NS):** our closes match on the 396 days both sources have. The largest gap is 0.26%, on 2 May 2025.
  - Re-running every rule on Yahoo closes gives the same ₹100 results; only TR changes, ₹143.4 against ₹143.6.
  - The 1:5 split of 2 Jan 2026 is already adjusted in our series.
- **Sunday 1 Feb 2026, Budget-day special session (−11.7%):** this session is in our table but missing from Yahoo.
  - It is consistent with Yahoo's −8.2% from 30 Jan to 2 Feb.
- **Buy and hold by hand:** ₹1,245.10 (close 24 Apr 2025) to ₹3,900.00 (close 27 Nov 2026), after two 0.125% costs, gives ₹312.45.
- **Dividends are excluded:** ₹6 went ex on 8 Aug 2025 and ₹8 on 28 Aug 2026.
  - Including them gives BH ₹314.4 and ST ₹406.7; the other rules move by under ₹1.
- **Revenue as stored today:** the revenue series is the stored one, after `daily_verify` reconciliation.
  - The late-night figure known at the time may have differed slightly.
  - This was not checked.

## Reading

- **ST is the only rule that beat buy and hold, and the only one to pass the luck check (1 of 409 shifts).**
  - It is the follow-up's "stretched" result (−4.7% at 5 days, t −2.70) turned into an exit rule, on the same 19 months.
  - It therefore restates that evidence and does not confirm it.
  - It rests on 12 spells in one rising market.
  - Its lead over buy and hold disappears if trades come two days after the signal instead of one (see Timing and costs).
- **TU and TR won every trade, but they held the share for only 80 of 410 days while it tripled.**
  - Random timings matched them 10–18% of the time.
  - This is consistent with the follow-up's t of 1.49 and 0.94.
- **RT lagged buy and hold:** it was out 43% of the days.
  - The earlier "passes on MCX" verdict (Sharpe 2.3) measured RT against cash, not against holding.
- **SH lost money, as the earlier stress test found for bearish trades.**
  - Dips during the stretched state recovered within the month.

## Caveats

- **Stale prices:** on 15 days in the sample MCX traded while NSE was shut, so the share close is carried forward.
  - Those days are zero-return intervals.
  - A signal on one of them uses the stale close: for example 1 May 2025, 5 Nov 2025, 10 Nov 2026 and 24 Nov 2026.
  - SH's last exit falls on 10 Nov 2026.
- **Missing costs:** no slippage beyond the 0.125% per side, no short-borrow cost, and no interest on cash.

## Next

If ST is to be taken further:
- Write the rule down as a pre-registration now.
- Score it on days from 1 Dec 2026, alongside the 90-day average challenger.
- No trading or dashboard change until then.
