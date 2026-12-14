# MCX research handover (12 Dec 2026): what it means for this dashboard

The handover `MCX_ML_Handover_2026-12-12` came from another research agent. It covers
584 sessions, a ten-session fee-direction forecast study, a frozen 9 Dec forecast and
a valuation scenario. This note records what we checked against our own Supabase,
what we can already run, and what is missing. The handover itself is not committed
here: it holds internal forecasts and third-party series. Its `verify.py` passed on
12 Dec (69 files, all tables, split boundaries, open case).

Nothing in production was written. The frozen forecast, the handover's valuation
inputs and its source records are unchanged.

## 1. Observations (checked against OctoTusk + MCX, 12 Dec, read-only)

| Item | Handover | Supabase today |
|---|---|---|
| Fee multipliers | futures 0.000042, option premium 0.000836 | Same: `2 × FUTURES_RATE / 1e7`, `2 × OPTIONS_RATE / 1e7` in `lib/mcx_config.py` |
| Source tables | `mcx_daily_revenue`, `_first_print`, `mcx_commodity_daily`, `mcx_oi_participants`, `mcx_icomdex_daily`, `mcx_share_price` | All present. The handover was built from this project |
| Contract fee on 10 Dec (frozen case input) | ₹15.04622134 cr | Recomputed from `mcx_commodity_daily`: ₹15.0462 cr ✔ |
| Dec first eight sessions, gold | 163,448.5 kg/day, ₹170,523/kg | Same ✔ |
| Nov → Dec bullion bridge | −0.1351 / +0.8061 / +0.6710 cr | Same to 10 decimals ✔ (`research/bullion_bridge_history.py`) |
| 11 Dec | Relay fee ₹18.7361 cr; no product or participant file | Still none on 12 Dec: 0 product rows, 0 participant rows |
| Product premium | From 2 Sep 2024 | `premium_turnover_cr` is null for every row before 2 Sep 2024. Lots and turnover go back to Jan 2022 |
| 23 Jun 2026 premium | Missing | Still null on all 41 rows (source `mcx_historical`) |
| Participant dates | 552 of 584 | 552 distinct dates, the same gap |
| Participant fields | Counts **plus** VCP OI and turnover (24 workbooks only) | **Counts only.** `lib/cron_oi_participants.py` parses Part A and discards Part B (OI and turnover by category) |
| `codex_mcx_daily` (timing.sql) | Used for `source_observed_at` | 0 rows |
| Valuation | PAT 0.57, P/E 46, 258 sessions, two price anchors | Dashboard: PAT 0.558, P/E mean 34.79, 256 sessions. These are separate models: keep both, do not merge |

Of the 32 missing participant dates, 9 are part-day sessions in `lib/calendar.py`.
MCX may not publish a report on those. The other 23 are ordinary sessions, so they
are probably fetch failures that `scripts/backfill_oi_participants.py` can retry.

Naming hazard: in `mcx_commodity_daily`, `contracts` is lots and `volume_lots` is
quantity. For GOLD/GOLDM it is in kg, and for SILVER/SILVERM it is in tonnes (SILVER on
1 Oct 2026: 15,338 contracts × 30 kg = 460 t, and `volume_lots` = 460). Commodity signals add it
up only within one metal, where the units agree, so no displayed number is wrong.

## 2. Calculations: the bullion bridge over 27 months

`research/bullion_bridge_history.py` uses the handover's method. The sample is full
weekday sessions with premium on all four symbols, from Sep 2024 to 10 Dec 2026.

| Comparison | n | Premium effect larger | Quantity effect positive |
|---|---:|---:|---:|
| Month on month, first eight sessions | 27 | 12 | 17 |
| Year on year, first eight sessions | 16 | 10 | 14 |
| Year on year, full months | 15 | 3 | 15 |

- **Nov → Dec 2026 is not unusual.** A premium-led month happened in 12 of 27 months.
  The month before it, Oct → Nov 2026, had the largest quantity effect in the sample:
  +₹1.631 cr/session, with gold kg/day +127% and silver +112%.
- **The year-on-year trend is quantity-led.** Same-month comparisons show a positive
  quantity effect in all 15 cases. From Oct 2024–Mar 2025 to Jun–Nov 2026, bullion
  option fees rose from ₹0.25 to ₹3.11 cr/session. The quantity effect was +₹2.96 cr
  and premium/mix −₹0.10 cr. Gold kg/day rose 732% and silver 1,961%. Gold premium per
  kg rose 39%; silver premium per kg fell 32%.
- **The monthly cycle is strong.** Premium per kg in the first eight sessions was
  higher than in the rest of the month in 27 of 27 months for gold and 26 of 27 for silver.
  Kilograms traded cluster late in the month. Only same-phase windows are comparable.
  The handover used the same phase in both months, which was right. Comparing other phases
  would mostly measure option maturity.

**Negative result kept:** the handover's statement that bullion growth is
"premium-led" holds only for its single early-month window. It does not describe the two-year
trend. Equally, this study cannot show who is trading. Volume is a market-wide flow.
It is not commercial exposure, a count of clients or the VCP share of premium.

## 3. Hypotheses (not established)

- H1, structural adoption: bullion option quantity growth is persistent. The test is
  quantity at constant premium per kg, same-phase, year on year, after the next two
  rolls. Rising quantity alone is not enough; it must persist when premiums normalise.
- H2, commercial depth: VCP short counts are rising but OI per count is falling
  (`mcx.depth`). Testing this needs Part B history, which we do not store (see 4.1).
- H3, the AI-credit → gold → MCX channel (`mcx.thesis`): no issuer-level data and
  no causal estimate. Leave it as a hypothesis.

## 4. Assumptions behind any use of this work

- The fee multipliers are model conventions. Reported revenue also includes
  other income and accounting effects.
- kg per lot is 1, 0.1, 30 and 5. The per-row ratio of `volume_lots` to `contracts`
  has stayed within those values every year since 2022.
- 09:00 IST the next day is the handover's availability rule. It is a convention,
  not a certified point-in-time record (`mcx.timing`).

## 5. Proposed actions, in priority order

**Data gaps** (each step writes to production or runs on the relay Mac, so each
needs the user's approval):

1. **Store Part B of the participant report.** Extend `_parse_participants` to read
   VCP and total OI and turnover by category. Store them in a new table or new
   columns (DDL: approval first). Then backfill from 2 Sep 2024 through the Sitefinity
   archive. Keep `<10` as censored and missing as null. This closes the main gap
   behind `mcx.depth`: OI per count and OI share over the full history, not 22 sessions.
2. **Retry the 23 ordinary-session participant gaps:** run
   `backfill_oi_participants.py --from … --to …` per date on the relay Mac. Record
   non-publication separately from failure.
3. **Refetch the 23 Jun 2026 product file** (`bhav_refresh.py` for that date) and
   confirm the premium fills.
4. **Probe how far back the MCX archive goes** before Sep 2024, for both participant
   reports and product premium. The 2022–Aug 2024 premium is the limit on extending
   the forecast study. Those revenue rows are modelled and must stay out of it.
5. **Record when we first saw each file.** `codex_mcx_daily` is empty and
   `mcx_daily_revenue_revisions` holds only Jul–Aug 2024 rows. Without a record of
   acquisition time, point-in-time claims remain unprovable.

**Prospective evidence** (writes nothing to production):

6. **Settle the frozen 9 Dec case after its tenth session.** If no session is lost,
   the window is 10, 11, 14–18 and 21–23 Dec. Write the result as a new dated record;
   never overwrite the original. The 2027 MCX calendar is not loaded yet (the calendar
   check is warning), so confirm the sessions first.
7. **Log forecasts in advance.** Before each new ten-session window, log baseline,
   frequency and breadth probabilities (the handover's 13-field allowlist). Freeze the
   inputs, and score only once the window has closed.

**Dashboard** (`/revenue/commodities`, `/lab/positioning`):

8. Add a bullion "quantity vs premium per kg" panel, monthly and same-phase, from
   `mcx_commodity_daily`. No new data or API function is needed; it can go in
   `commodity_dashboard`.
9. Once action 1 lands, add VCP OI per count and VCP OI share to Positioning next to
   the counts.
10. Optionally, show the handover's "required ADR at today's price" on Scenarios
    beside our own model, clearly labelled as a separate set of assumptions.

Adoption (sections 2 and 3), earnings and valuation are kept separate.
None of this changes the house forecast.

## 6. Status (14 Dec 2026)

| Action | State |
|---|---|
| 1. Part B storage | Done for 2 Apr–11 Dec 2026. The table exists; the relay adds each day after the counts. The reference check passed (960 values over 24 workbooks, 0 mismatches) and the backfill from 2 Sep 2024 stored 177 dates (6,508 rows). MCX's workbooks before 2 Apr 2026, and for 27–29 May 2026, return 404, and the Sitefinity archive now returns 401 to every query, so the earlier history cannot be fetched. |
| 2. Participant gaps | Root cause found: the old backfill's hand-written 2024–25 holiday list held 15 days MCX traded. It now uses `lib.calendar.session_weight`. The 14 Dec backfill retried every date; the gaps are all before 2 Apr 2026, where MCX's files are gone (`not_published`). |
| 3. 23 Jun 2026 product file | Done 14 Dec: options premium filled (₹7,368.50 Cr over 10 traded option rows); contracts, lots and turnover unchanged. `bhav_refresh.py --commodity` skips a stored date, so the refetch called `commodity_breakdown(date)` directly. |
| 4. Archive depth | Answered: no participant workbooks before 2 Apr 2026 are reachable. Product premium not probed. |
| 8. Bullion panel | Done: `lib/bullion_bridge.py` → `commodity_dashboard.bullion_bridge` → the Commodities table. It reproduces the handover's Nov → Dec 2026 bridge in `scripts/test_bullion_bridge.py`. |
| 9. VCP depth on Positioning | Done: `vcp_depth` in `lib/oi_participants_dashboard.py` → Lab › Positioning, "Hedgers' open interest per participant": VCP count, OI per participant and share of OI, long and short, against 63 disclosures earlier. History from 2 Apr 2026 only, so H2 is testable over months, not years. |
| 5–7, 10 | Open. |
