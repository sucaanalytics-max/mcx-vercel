# Open tasks (tidied 2026-12-23)

Open items first, then the evidence behind them. Finished sections were cut on
23 Dec 2026; `git log -p -- tasks/todo.md` has them.

## Needs you

- [ ] Relay Mac, outside market hours: pull `main`, then
      `scripts/launchd/install.sh relay`. **Before 1 Jan 2027** for MCX's 2027
      holidays (PR #143; 1 Jan is itself a part day), and again **before 27 Jan**
      once the 2027 macro dates (PR #145) are merged.
- [ ] JVB's MacBook: pull `main` **before 1 Jan 15:10**, for NSE's 2027 holidays
      in `scripts/options_paper.py` (PR #140).
- [ ] Once PR #144 is merged, on each Mac: `python3 scripts/git_cleanup.py`, read
      the list, then add `--apply`. It keeps `wip/partial-session-may-2026` (never
      merged); 167c231 replaced that prototype, so delete it by hand if you agree.
- [ ] HUMAN: in the Vercel dashboard, check every team / account for a second
      project with `/api/cron` crons (likely linked to an old branch or fork,
      with the old `SUPABASE_ANON_KEY` env var); delete it or its crons.
      (8 Dec: still firing on 7 Dec, POST mcx_model_signals 20:01:50 and
      mcx_valuation 20:27:08 UTC, both 401 / 42501. It is not in the team the
      Vercel connector reaches, "Jay Tusk's projects": all 12 of its projects
      checked, none deploys this code or has crons in the 20:00 UTC hour; nor
      gold-vercel, whose one cron is 18:45 UTC. GitHub shows no deployment
      environment for this repo but our own Preview / Production. So it is in
      another Vercel account, e.g. whoever first deployed mcx-vercel before
      this team's project was created on 20 Feb 2026.)
- [ ] Unrelated caller seen 27 Nov 21:33 UTC: AWS, `Python-urllib/3.12`,
      **legacy service_role JWT**, reading `mcx_commodity_daily` and
      `mcx_daily_revenue`. It only read, but that key can write anything. If
      it is not recognised, find it and rotate the legacy service_role key.

## Dated

- [ ] **By 1 Feb 2027:** the Budget date is assumed (1 Feb, a Monday). Check it is
      announced and whether MCX changes that day's hours; else fix
      `_MACRO_EVENTS_BY_YEAR[2027]` in `lib/mcx_config.py`.
- [ ] **Early Feb 2027 (~40 winter sessions):** re-run
      `research/calibrate_bucket_shape.py --from 2026-11-02` and replace the
      `SESSION_END_US_STD` table. Before switching, score it out of sample
      (fit on Nov-Dec, replay Jan) against the current one.
- [ ] **End of Feb 2027 (~60 new sessions):** re-run
      `research/adr_bands_windows.py` (and `adr_bands_followup.py`), and score
      M45 vs M90 on the days from 1 Dec only. Switch `/signals/bands` to M90
      (`lib/strategy_bands.WINDOW` and the page text) only if M90 still leads on
      BOTH out-of-sample error and calibration over that window. Record the
      result as Addendum B in the results doc either way.
- [ ] Check the geometric options curve by end of Feb 2027 (~50 more days):
      replay Dec-Feb with `OPTIONS_CURVE_AVERAGE` "mean" and "geometric". If the
      late over-projection grows (total median above ~+1.5% at 70-85%) or
      options MAE at 10% is clearly worse than the replay's +0.3, set it back
      to "mean".
- [ ] **About March 2027:** when RBI's and MoSPI's FY28 calendars are out, add the
      `rbi`, `gdp` and `cpi` dates from April to `_MACRO_EVENTS_BY_YEAR[2027]`, and
      the NatGas expiries from June (`mcx_margin_daily.expiry`). Leave out a NatGas,
      CPI or US jobs date that is also a gold / silver options expiry: MEDIUM would
      take away its 1.10x.
- [ ] **Each spring / autumn (US clock change):** re-run
      `research/calibrate_bucket_shape.py` for the season just ended; US events move an hour in IST, so 17:00-19:30 and 19:30-22:00
      change shape between seasons.
- [ ] Re-run `research/calibrate_day_types.py` by mid-2027. The HIGH effect is
      fading: Jan-Jul 2026 HIGH days averaged 1.15x their month's LOW mean,
      Aug-Nov 1.02x (9 days). Replay the projection on HIGH days before
      changing it: the multiplier also scales the curve, so the day level is not
      automatically the right value.
- [ ] **Mid-2027 (~15 expiry days with full snapshots):** re-test the evening-heavier
      expiry curve with the same leave-one-out replay (see "Day-type multipliers").

## Decide

- [ ] Correct the stored **2026** macro dates? Found 23 Dec against the official
      calendars: Fed 6 May (actual 29 Apr); RBI 9 Apr, 7 Aug, 9 Oct (actual 8 Apr,
      5 Aug, 7 Oct); GDP 29 May (actual 5 Jun). The Fed list also mixes US dates with
      one India date (29 Jan). All are past, so no live projection moves, but they fed
      the 1.11x HIGH calibration: correct them together with a re-run of
      `research/calibrate_day_types.py`.

## Standing

- **The ADR bands' forward window started 1 Dec 2026.** Nothing to build: every
  variant is point-in-time from stored rows, so the re-run scores the new days.
  Keep `mcx_daily_revenue` and `mcx_share_price` clean for those days (no rewrites
  without a note here), so the window stays genuinely unseen.
- Keep anon read-only on `mcx_valuation`, `mcx_model_signals` and
  `mcx_commodity_signals`: granting anon INSERT / UPDATE would let the old Vercel
  deployment ("20:27 UTC writer") write again.

---

# Evidence and background

## ADR bands: M90 forward test (from 2026-11-29)

From `docs/ADR_Bands_Followup_Results.md`, Addendum A (PR #63). The live page
keeps ADR45 under the pre-registered rule; the 90-day ratio band (M90) is the
leading candidate (out-of-sample error 0.1210 vs 0.1590 for M45, calibration
0.145 vs 0.142). Switching now, after seeing those results, would be fitting to
the sample.

## 20:27 UTC writer: identified (2026-11-29)

Read-only check of Supabase edge logs (`avqwpebveqetwwzkmtux`) and
`mcx_valuation.created_at`.

**What it is.** A Vercel function in a deployment that is not this repo's
production project. Its requests have the same TLS fingerprint
(ja4 `t13d1815h1_5103eae14fdb_91f4699cda3e`), user agent (`Python-urllib/3.12`)
and AWS us-east-1 (Ashburn) addresses as our own Vercel cron at 14:00 UTC, but
authenticate with the **legacy anon JWT** (issued 18 Feb 2026) where ours
uses the `sb_secret_…` key. It runs pre-29-Sep code (252 days, Rs 527 Cr).

**What it does, weekdays (UTC):** reads valuation / revenue / share price,
then POSTs `mcx_model_signals` ~20:01, `mcx_valuation` ~20:27,
`mcx_commodity_signals` ~20:46 (13 POSTs). Key-less GETs at 19:55 and
20:19–20:21 also 401 and may be a sibling deployment. No version of this
repo's `vercel.json` schedules these jobs in the 20:00 UTC hour (before March
they ran at 19:30–19:50 UTC); Hobby crons fire within their scheduled hour,
so it is another project's cron config.

**Status.** Its POSTs succeeded until 16 Nov (last 20:27:10 row: trading date
2026-11-16) and overwrote all three tables nightly; daily_verify's 07:00
recompute put them back. Since 17 Nov every POST gets **401 / PostgREST
42501**: those tables now have only SELECT policies for anon. Since 18 Nov
new valuation rows are created at ~01:31 UTC by daily_verify. Not pg_cron /
pg_net (neither installed) and no Edge Function logs.

## Within-bucket shape (BUCKET_SHAPE) — 2026-12-07

`lib/mcx_config.BUCKET_SHAPE` gives the share of each intraday bucket's volume
traded by each fifth of its span, per season and leg, measured by
`research/calibrate_bucket_shape.py`. The summer table rests on 119 sessions;
the winter (23:55) one on only 11 (Nov-Dec 2026: earlier winter days'
snapshots stop at 23:30), so it was checked in-sample only.

- Done 2026-12-08: the Today page's `doneBy` ("a typical day has done X%
      by now") and the session profile's median-day line follow the shape.
      `view=intraday_curve` sends `bucket_shape`: the futures and options knots
      mixed by each leg's share of the bucket's turnover in the window
      (futures 77-92%, Nov-Dec 2026), plus the opening bend. It used to spread
      each bucket evenly; on the 30-day winter profile the figure moves by up
      to +1.7 points at 09:15-09:45, -2.6 at 18:30 and +1.4 at 21:00, and not
      at bucket edges. Display only.
- Tested, not changed (2026-12-07); changed 2026-12-08, see below:
      options run low in the daytime. On the
      curve alone the 10:00-16:00 median is 1.5-6% low; in the full projection
      (with the prior) it is about 3% low at 25-40% of the session. Replay from
      Apr 2026 (145 days; Feb-Mar left out because their stored fut/opt split
      doesn't match the relay's). Two causes:
      - Skew, about half: a few days do far more early, so the share done by
        10:30-12:30 has its median 3-5% below its mean. Futures have the same
        skew (median 9% below the mean at 10:30), so it is not an options quirk.
      - Drift, the rest: Apr-May (-6 to -16%) and Sep (-8%) ran low, Jun-Aug
        ran high. The curve lags when options trading moves within the day.
      What was tried, each against the current options curve (mean, half-life 10):
      - Geometric mean of each day's cumulative share at the bucket ends:
        median at 25/40% goes -3.0/-2.9% -> -1.3/-1.1%, but MAE does not
        improve (-0.07/+0.02). It gets worse at 10% (+0.33 +/- 0.17) and 70%
        (+0.08 +/- 0.04); on total revenue +0.06 to +0.14.
      - Weighted median (both legs): +1.1 MAE at 10%.
      - Half-life 5 or 20: the median does not move; half-life 5 is worse at 70%.
      Why centring can't help: the error is projection / actual - 1, and the
      share that minimises its absolute value is the share-weighted median of the
      days' shares. That sits at or slightly above the mean for both legs at every
      bucket end (opt 10:30: 0.0547 vs mean 0.0531, median 0.0504). So the
      mean curve is already near the MAE optimum, and a typical day comes out a
      few % low because of the skew. Centring the median costs accuracy. Revisit
      only if the target changes (e.g. median-unbiased rather than lowest MAE),
      or with an input that predicts a heavy-morning day before it happens.
      **Changed 2026-12-08: the target changed.** The geometric-mean options
      curve is on (`OPTIONS_CURVE_AVERAGE = "geometric"`), chosen for a Today
      number that is right on a typical day over the smallest average miss.
      Futures and the combined curve keep the mean. Replay with HIGH 1.11 /
      MEDIUM 1.00 (Apr-Dec 2026, ~145 days), median at 10 / 25 / 40%: options
      -1.1/-3.4/-4.2% -> +0.3/-1.3/-2.6%, total revenue -1.7/-2.3/-1.8% ->
      -1.4/-1.2/-0.7%. Total MAE -0.11 to +0.12 at 10-55% (noise), +0.07 +/-
      0.03 at 70%, +0.02 +/- 0.01 at 85%, where the median was already high
      (+0.6 / +1.1% -> +0.9 / +1.2%). On 8 Dec's curve the same traded volume
      projects +1.6% total revenue at 10:30, +1.4% at 15:00, +0.8% at 17:00,
      ~0 after 20:00.

## Day-type multipliers (HIGH 1.15 -> 1.11, MEDIUM 1.02 -> 1.00, EXPIRY held) — 2026-12-07

- Tested, not adopted (2026-12-08): an evening-heavier expiry curve
      (`us_holiday_curve`'s rule with a factor above 1). On the 6 expiry days
      with snapshots to the close, the evening's pace against the morning's
      was 1.02 / 1.20 / 1.73 / 0.73 / 0.98 / 1.01 (geometric mean 1.07): two
      heavy evenings, one light, three flat. Replayed on the 8 expiry days
      since Feb 2026, fitted leaving each day out, MAE rose at every point
      (+0.1 to +2.1). Fixed 1.1 / 1.2 / 1.3 helped nowhere consistently. The
      expiry-day misses (-44% to +23% at 25% of the session) are day-level
      surprises, not a shared shape. Re-test once ~15 expiry days have full
      snapshots (mid-2027), using the same leave-one-out replay.

## ExchangesDash parity (Tusk model, Drivers, Competition) — 2026-12-12

Branch `claude/hopeful-hypatia-u3z5vc` (here and in ExchangesDash). Set-up, done 12 Dec 2026:
- `scripts/sql/create_nse_commodity_daily.sql` run in the MCX project's SQL editor (user).
- ExchangesDash secret `MCX_SUPABASE_WRITE_KEY` and variable `ENABLE_NSE_COMMODITY_SUPABASE`
      = `true` set (user); its mirror merged to its `main` (810e31c); run 48949481262 upserted
      3,021 rows for 589 days (2024-09-02 → 2026-12-11). Checked: every day equals
      ExchangesDash's `nse_commodity_daily.json`, and the competition windows (day, 20d,
      MTD, QTD) match its tab to rounding.

Found in ExchangesDash while porting; reported there, not fixed (its owner's call):
- `scripts/signal_tree_backtest.py` still uses the ₹ ∓ SE regression band; the
  dashboard's valuation uses the % band (base × A/B mean ∓ σ).
- Out-of-date header comments: `dashboard/js/14-valuation.js:102`, `00-core.js:664`.
- The "today's rates" label is shown on MCX figures, which are not re-priced.
- The published share fit (`mcx_share_analysis.json`) starts 1 Jan 2025; the
  valuation re-fits from 1 Nov 2024 (`regression_from`), so the two R²s differ.
- The holdout check reports `beats_naive: false`, yet the fair-value gate passes.
- Its MCX calendar counts the Budget-day sessions of 1 Feb 2025 and 1 Feb 2026 as
  ordinary days in the competition averages; `lib/calendar.py` leaves them out.

## Options recommendation agent — planning (2026-10-28)

Plan: `Docs/Options_Agent_Plan.md`. Nothing built yet.
Decided: MCX Ltd stock options only; Tusk book, human places every order; defined-risk only; POSITIONAL 2–4 weeks (intraday dropped as primary after edge test; kept as data/research capability).
Next: answer §10 open questions (Dhan data plan, intraday history budget, sizing, success metric, alerts), then Phase 0 audit + start the 1-min option-chain collector.
Edge test 28 Oct (`research/options_edge_test.py`): intraday revenue pace IC ≈ 0 at all times (n≈105–127); nightly surprise → next day ≈ 0; 45-day ADR trend → 5/10/20d IC 0.15/0.19/0.27 (t≈2, borderline, weak in last 8 months). Build positional first.
Stress test 28 Oct (`Docs/ADR_Edge_StressTest_Results.md`, pre-reg + 3 logged deviations): CONDITIONAL PASS — **corrected 20 Nov to FAIL on criterion 1** (point-in-time revenue: 20d IC 0.26 t1.80; PCS filter +14.6%/68%). As first written: Walk-forward OOS 20d IC 0.29 t2.04, 3/4 yrs (2026 ≈ 0), 9/9 variants (v60/40 strongest). Options: works as a bull-only filter (B·S3 put credit spread when trend > 0: +22%/trade, 75% hit vs +10.7% always-bull — post-hoc). Bear trades lose. No other MCX feature significant. Next: refresh Dhan token → live bid/ask calibration (need half-spread < ~4–8%), then paper-trade ≥6 series bull-only, tracking v45/20 and v60/40.
Paper trading set up 28 Oct (`Docs/Options_Paper_Trading_Rules.md`, `scripts/options_paper.py`, ledger `data/options_paper/`). Dhan live spreads: near-month half-spread ~0.4% (ATM–5% OTM), next month 8–19% (untradeable) → crossing cost 0.8% (PCS) / 1.6% (CDS) of risk per side vs 4–8% breakeven. First series: expiry 23 Nov, entry 6 Nov 15:10, exit 19 Nov. launchd job `scripts/launchd/com.mcx.options-paper.plist` loaded (runs ok 28 + 29 Oct 15:10). TODO: add 2027 NSE holidays before Jan series; Dhan token expiry will raise an ERROR notification.
Results-day study (H3) 28 Oct (`Docs/Results_Event_Study_Q2FY27.md`, pre-reg + 4 deviations): direction NEUTRAL (our model −10.7% biased, consensus MAPE 4.8% vs ours 10.7%; sign hit 3/7), vol RICH (live implied ~5.5% vs median realised 3.9%; hist realised/implied median 0.87, mean 1.07; long straddle −3.8%/event). Rule → iron butterfly, paper only, re-measure on pre-day. Results date 3 Nov — board-meeting intimation dated 13 Oct (via Screener, matches Simply Wall St) confirms the board meets 3 Nov 2026; event.json left armed. Follow-up: Quarterly tab under-projects (fee sum = 87–92% of reported revenue).
Results-day paper trade wired 28 Oct: `options_paper.py set-results-date YYYY-MM-DD` arms it; 15:10 pre-day re-measure → iron butterfly only if neutral + rich (implied > 4.67%); exits 15:10 reaction day. Dry run today: 5.38% → rich. Needs: confirmed date + fresh Dhan token (current one expires 29 Oct 09:44).
Options feed 28 Oct (branch options-feed): Signals → Options page (/api/models?view=options) fed by options_paper.py after each 15:10 run → Supabase mcx_options_feed / mcx_options_paper. SETUP NEEDED: run scripts/sql/create_options_feed.sql in Supabase SQL editor (Claude was blocked from applying it); add SUPABASE_SERVICE_KEY to .env on the job's Mac; after merge, switch the job's checkout to main (reconcile local bhav_refresh.py edits first). DONE 29 Oct ~19:00: the 29 Oct 15:10 run published nothing because the checkout (options-agent-research) lacked the publisher; checkout now on main, edits saved as local commit 14802ee (wip/options-checkout-2026-10-29). Verify the feed row is dated 30 Oct after 15:10.
Dhan Pro data probe 29 Oct (`Docs/Dhan_Pro_Data_Opportunities.md`): token renewed (valid to 30 Oct 10:51; data plan to 30 Oct 2027). Commodity OI history from 2020 VALIDATED (sum of stitched contract IDs; 27 May within 0.1% for 6/8) — note `refresh_dhan_oi.py` never scheduled, OI = 0 since 28 May. 200-depth works for MCX Ltd stock/options. Expired options endpoint DH-905 (support ticket drafted, §4). Pro APIs (News/Movers/Technical/CAS) undocumented. Token auto-renew DONE 29 Oct: `lib/dhan_client.py` reads/renews the Demat project's `~/.dhan/credentials.json` (PIN+TOTP; 1 mint per 2 min; race → re-read file). Next: P1 OI backfill + nightly job, option-contract collector, depth at paper entry.

## Not issues (verified 2026-09-23, do not "fix")
- /api/backtest 404s by design; loadBacktest() guards on content-type.
- /api/mcxprice has no date fields (live price snapshot) — not staleness.
- OI at 09-21 is MCX's own publication lag; stored history has no holes.
