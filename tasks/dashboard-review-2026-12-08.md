# MCX dashboard — forensic review & action plan (8 Dec 2026)

## Scope
A full review of the MCX dashboard: its data pipelines, how fresh each tab is, how accurate and useful each tab is, and where to take it next. The review was read-only:
- 3 code audits (pipelines, tabs and caching, models and signals);
- the data freshness scan;
- calls to the production endpoints and their payloads.

Findings re-checked in the code or against live data are marked **[V]**. The rest come from the audits, with file:line references.

**Bottom line:**
- The plumbing is healthy today. All 14 data domains are OK. The relay snapshot was 7.7 min old at 12:23 IST. Uncached calls take 1–4 s and CDN hits about 0.2 s.
- The risks lie elsewhere:
  - a single Mac with no outside alerting;
  - a 2027 calendar that is 24 days from going stale;
  - a few silent data-loss paths;
  - a refresh model that leaves open tabs on old data;
  - several signals whose labels claim more than their evidence supports.

---

## 1. Pipeline forensics

**Topology.**
- **Relay Mac:** all MCX, Sharekhan and MCXCCL fetches; `daily_verify` at 07:00; commodity end-of-day at 05:30–06:55; the freshness alert.
- **JVB MacBook:** `options_paper` at 15:10.
- **Vercel crons:**

  | Job | IST |
  |---|---|
  | valuation | 19:30 |
  | models | 19:45 |
  | commodity_signals | 19:50 |
  | momentum | 08:00, Tue–Sat |

- **Old unknown Vercel project:** tries writes at 20:01, 20:27 and 20:46 UTC. They get 401 and change nothing.

**Single points of failure.**
- **The relay Mac.** When it sleeps or dies, snapshots are lost for good, and EOD revenue, commodity, margins and OI data stop. All alerting runs on the same Mac, so **nothing alerts**. Nothing polls `/api/refresh?health=1`, and nothing reads the heartbeat.
- **Akamai impersonation through curl_cffi.** One break stops every MCX source.
- **`SUPABASE_SECRET_KEY`.** Without it, the code silently falls back to anon, which is now read-only, so every write returns 401.

**Silent data-loss paths, worst first.**
1. **[V] Margins and OI lose whole batches.** They write with `upsert_batches(on_409="skip")` (`lib/supabase.py:333-372`). One existing row drops the whole batch of 50, new rows included. The run reports "already stored", and the first write is never corrected.
2. **[V] Margin rows can be dated today when the file is older.** If Sharekhan's Last-Modified HEAD fails, rows are dated today (`scripts/mcx_relay.py:518-531`). The MCXCCL backfill then treats that date as done forever. `cron_margins` dates the same file by its own date column, so the two paths can disagree.
3. **The reconcile window is finite.** `daily_verify` re-checks a day on about 3 mornings only (`daily_verify.py:58,76-82,368-381`). A short relay EOD row whose options leg is still unsettled after that is never reconciled.
4. **Failures are soft.** `daily_verify` steps 5–10 can fail softly, and the quarter-coverage result goes only to the log. Nothing reads the exit code, the ISSUES lines or the log.
5. **Other quiet failures.**
   - The guard trigger skips overwrites with only a WARNING; `bhav_refresh` doesn't check what was written.
   - The revisions trigger swallows its own errors.
   - `cron_commodity_signals` reads every row with no turnover>0 filter, so leftover stubs feed its z-scores.
6. **Monitoring checks only `max(date)`.** Missing days in the middle of a series, half-written days and wrong values are all invisible. Tables with no checks at all: heartbeat, revisions, options feed and paper, contract CSVs.

**Calendar edge cases.**
- **[V]** `MCX_CALENDAR_YEARS` ends in 2026. Status becomes DUE on 11 Dec and STALE on 1 Jan. Once STALE, holidays count as trading days, and the relay could store a snapshot or an EOD row for a holiday. That part is inferred; MarketWatch's behaviour on holidays hasn't been checked.
- `options_paper` stops trading on 1 Jan: its NSE holidays end on 31 Dec.
- `backfill_oi_participants` keeps a third, separate holiday set.
- **[V]** There is no 2027 macro-event block, so from 1 Jan no day can be HIGH or MEDIUM.
- Special (weekend) sessions are never checked for freshness.
- `daily_verify`'s "relay died early" check uses a fixed `<800` minute cut-off in every season.

**Naming hazard [V].** In `mcx_snapshots`, `fut_rev_cr`, `opt_rev_cr` and `total_rev_cr` hold *projected* full-day revenue, not revenue booked so far (`mcx_relay.py:227-271`). The health endpoint shows it as `total_rev_cr`. Anyone using this table for research can misread it.

## 2. Refresh rate by tab (worst-case staleness a user sees)

**Cache settings.**

| Setting | Browser max-age | CDN s-maxage | Stale-while-revalidate |
|---|---|---|---|
| SNAPSHOT | 0 | 30 s | none |
| INTRADAY | 120 s | 120 s | 600 s |
| DAILY | 300 s | 1,800 s | 3,600 s |

The frontend keeps responses for 30 min. It polls `/api/refresh` every 2 min, Mon–Fri 08:55–23:35, and each poll clears only `exchange_dashboard` views.

| Tab | Upstream cadence | Worst lag seen |
|---|---|---|
| Today | relay every 15 min | about 17 min live. The final row can sit up to 40 min at the CDN, and Today re-fetches only once, at the close |
| Trends / Seasonality | daily (close + 07:00) | 12 min CDN. An open tab misses the close until about 09:15 the next day |
| Commodities | written T+1 05:30–07:00 | visible about 08:30–09:00; an open tab needs a refresh and re-navigation |
| Quarter P&L | close | about 6 min |
| Fair value / Scenarios | 07:00 + 19:30 | about 2 h. Scenarios never expires its copy of the quarterly data |
| Momentum / Ensemble | 07:00 (+ 08:00 / 19:45) | by about 09:30; no warning when the date is old |
| Options | 15:10 | about 15:40–16:45 |
| Bands | computed on request | live yfinance call under a 30 s limit (risk of timeouts) |
| Diagnostics / Positioning / Margins | daily | about 2 h. Margins' "Max" history is silently cut at the 20k-row cap |

**Refresh bugs.**
- **[V] The auto-refresh stops at 23:35** (`assets/js/shell.js:150`, `t.min <= 1415`). The winter close has been 23:55 since 2 Nov, so an open Today tab never sees the close this winter.
- **The refresh button fails off-hours.** On weekends, holidays and before the first snapshot it clears nothing and shows a developer message: "Run the local relay script."
- **A successful refresh redraws only Today** (and the Scenarios revenue slider). Every other page keeps its old figures until you navigate away and back.
- **The header "as of HH:MM IST" is the live snapshot time.** It appears on daily pages too, so it overstates how fresh they are. The share price says "live" even when it is the end-of-day close.
- **Wasted work.**
  - The 19:50 commodity_signals cron has no new inputs, and it reads the whole table.
  - The 08:00 momentum cron repeats the 07:00 run.
  - The crons rely on fixed clock gaps rather than waiting for the previous step to finish.
  - `mcx_commodity_prices` is written daily and read by nothing.

## 3. Accuracy

**Live intraday projection [V], from the Today payload: 90 sessions, 24 Jul – 7 Dec.**

| IST | 80% band (q10 … q90) | median error |
|---|---|---|
| 10:00 | −21% … +71% | +22% |
| 12:00 | −20% … +45% | +10% |
| 15:00 | −22% … +27% | 0% |
| 17:00 | −20% … +17% | −2.5% |
| 19:00 | −18% … +8% | −2.8% |
| 21:00 | −7.6% … +7.5% | +1.8% |
| 23:00 | −2.3% … +1.7% | −0.3% |

- The projection is useful only after the US session opens, around 19:30–20:00.
- The band mixes model versions: the 18–19 Nov rework and the 7–8 Dec changes.
- The same band is applied on every day type, including EXPIRY and HIGH days.
- The roughly 10 tuned parameters were all fitted on the same ~100–180 days of 2026.
- Day-type calibration really uses 2026 only: 2024–25 days all count as LOW, and HIGH has n=26.

**Quarterly projection [V].**
- The walk-forward PAT miss on the "all revenue" basis was −10.9, +22.3, +23.4 and +40.7 Cr for Q3 FY26 to Q2 FY27. That is **an over-projection that is growing**: +8.9% in Q2 FY27.
- The backtest feeds in each quarter's **actual** full F&O revenue (`api/quarterly.py:216-237`). It tests only the revenue-to-PAT conversion. The run-rate error mid-quarter is never measured.
- The ±band (`0.02 + 0.18·(1−completion)`) and the ×1.05/×0.95 expense band are not calibrated.
- `Q4_EXPENSE_ADJ_CR=15` has no stated origin.
- Q3 FY27 now projects revenue of ₹1,034 Cr (range 964–1,103) and PAT of ₹657 Cr. Results are due around early February. That is the next real test.

**Fair value [V].**
- `cron_valuation` computes one P/E band from the trailing 252 values at run time and stamps it on every row it writes (`lib/cron_valuation.py:77-106`). Historical fair values therefore use today's band: look-ahead.
- The daily run rewrites only the last 30 rows, so the series mixes bands. Model B in the ensemble reads that series.
- "Fair value" is the price compared against its own trailing multiple, which makes it circular.
- `NON_FO_REV_ANNUAL_CR=374.5` and `PAT_MARGIN=0.55` were last set on 29 Sep, before Q2 FY27 was reported.

**Signals.**
- **ADR bands [V].** `VERDICT` (`lib/strategy_bands.py:51-53`) still shows "Revenue trend … Passes on MCX, Sharpe 2.3". The page marks it "Live". The 30 Nov follow-up found it lagged buy-and-hold (+137% against +212%), and the Sharpe was measured against cash. Confirm against the memo before changing the text.
- **Momentum.**
  - Today's composite is STRONG_BUY [V], but the out-of-sample record has been inverted since 11 Mar (memory note). The page shows that record, which is good.
  - The API payload still carries unsourced in-sample claims (`api/models.py:214-215`).
- **Ensemble.** Weights and smoothing are in-sample. The "half-life" is not an estimate but a fixed formula, `60/(1+|z|)` (`cron_models.py:188`). The page says the gap is expected to close, which contradicts the finding that the price does not revert.
- **Commodity signals.** BUY/SELL labels sit on a measure of activity, not price. Their only measured skill is future activity (rank IC 0.41 → 0.22).
- **Macro-event dates [V].**
  - FOMC "2026-05-06" doesn't match the Fed's late-April meeting (unverified).
  - The list mixes decision days and next days.
  - NFP is missing Feb, May–Jun, Aug and Dec.
  - HIGH days (×1.11) depend on these dates, and tomorrow, 9 Dec, is tagged FOMC.
- **Scenarios.** Defaults are hard-coded in JS (`value.js:710-714`): P/E 36/42/48 and 55/42/55, margins 51.5/60. They disagree with the house model (42/48/54, 57%) and break the constants-in-`mcx_config` rule.

## 4. How useful is each tab?

| Tab | Value | Verdict |
|---|---|---|
| Today | High | Core page. Fix the winter refresh; show the band by day type |
| Revenue trends | High | Keep. Add `?fields=page` |
| Seasonality | Medium | Fold into Trends, or keep but load less data |
| Commodities | High | Keep. It is the heaviest endpoint (about 23k rows on every range change) |
| Quarter P&L | **Highest** for an investor | Invest here: run-rate backtest, calibrated band |
| Fair value | Medium | State that it is circular and that the price doesn't revert to the line |
| Scenarios | Medium | Take its defaults from the backend |
| Momentum | Low (out of sample it is negative) | Demote the labels, or retire it |
| Ensemble | Low–Medium | Label it in-sample; drop the "expects the gap to close" wording |
| Options | Experimental | Keep as paper trading; fix the 2027 calendar |
| Bands | Medium (descriptive) | Correct the verdict |
| Diagnostics | High (trust) | Show an error when it fails to load |
| Positioning / Margins | Low–Medium | Keep. Fix margins data integrity |

---

## 5. Action plan

Rules for every step:
- One PR per change, and you merge.
- Displayed-number changes go in the PR as before → after, with the reason.
- **No production writes, SQL or backfills without your OK.**

### P0: this week (before the 2027 rollover)
1. **2027 calendars.**
   - When MCX's circular is out (around mid-December): MCX holidays, morning-closed and evening-closed days, and `MCX_CALENDAR_YEARS` in `lib/calendar.py`.
   - 2027 `_MACRO_EVENTS_BY_YEAR` in `lib/mcx_config.py`, from official FOMC, RBI, CPI and NFP calendars. Correct the 2026 FOMC and NFP dates as well.
   - `NSE_HOLIDAYS` and `HOLIDAY_COVERAGE_END` in `scripts/options_paper.py`; the OI holiday set in `backfill_oi_participants.py`.
   - Add a test that fails when the next year's macro block is missing in December.
2. **Winter auto-refresh.** In `shell.js:150`, end the window at `MCX.market` session end + 10 min, not a fixed 1415. Re-fetch `view=home` until `today_final` is true. Make the refresh button clear the cache even when `/api/refresh` answers `success:false`, and use plain wording for that message.
3. **Off-Mac monitoring.** A scheduled GitHub Actions workflow, free and not on the Mac:
   - every 30 min, Mon–Fri 09:30–00:15 IST: call `/api/refresh?health=1`, and add heartbeat `last_error` and status to `healthy`;
   - daily at 09:15: call a new freshness summary (`/api/refresh?health=1&full=1`, reusing the `freshness_scan` logic; no new function needed).
   - Open or close a GitHub issue so you get an email. This covers a dead Mac.
4. **Bands verdict.** Update `VERDICT` and the "Live" badge in `signals.js:468` to match the 30 Nov memo.

### P1: data integrity (next 2 weeks)
5. **Margins and OI writes.** Replace `on_409="skip"` with a real `on_conflict` upsert on the tables' unique keys. You'd first run a read-only SQL query in Supabase to confirm the keys. Any change to a constraint is your call.
6. **Margin dating.**
   - If Last-Modified can't be read, skip the write rather than dating it today.
   - Make the relay and `cron_margins` use the same date source.
   - Make the MCXCCL backfill check how many symbols each date has, not only that the date exists.
7. **Reconcile until settled.** `daily_verify` keeps re-checking every `mcx_relay_eod` row from the last 30 days until it is reconciled, not just for 3 mornings.
8. **Gap and outcome monitoring.**
   - Extend `freshness_scan` with interior-gap checks: missing trading dates in the last 60 days per table, and per-date row counts for margins and OI.
   - `daily_verify` writes a one-row run status (Supabase `relay_heartbeat` with `relay_id='daily_verify'`; no new table). The P0-3 monitor reads it.
9. **Point-in-time P/E band.** Compute each row's band from the 252 values before it, in `lib/cron_valuation.py`. Showing the change needs a valuation and models backfill: **before → after table first, then your OK**.
10. **Small hardening.**
    - Add a turnover>0 filter in `cron_commodity_signals`.
    - Make `bhav_refresh` check what the guard trigger did.
    - Document in CLAUDE.md that the snapshot revenue columns are projected.

### P2: accuracy and honesty (Dec–Jan, ahead of Q3 results)
11. **Quarterly run-rate backtest.**
    - For each past quarter, project from day k (25%, 50%, 75% through it) using only the data known then.
    - Measure the error and replace the arbitrary uncertainty formula with the measured percentiles.
    - Look at the growing over-projection: the non-F&O share and the tax-plus-depreciation median.
    - Document or remove `Q4_EXPENSE_ADJ_CR`.
    - **Status 8 Dec: done on branch `feat/quarterly-runrate-backtest`** (`research/quarterly_runrate_backtest.py`, `_runrate_backtest` in `api/quarterly.py`). Ranges are now the 10th-90th percentile of measured errors (6-8 quarters per point). The over-projection was the tax-plus-depreciation step (+29 and +56 Cr in Q4 FY26 and Q2 FY27), not the non-F&O share (+4 Cr). PAT is now a least-squares fit on operating profit: walk-forward bias +12.1 → +2.2 Cr. `Q4_EXPENSE_ADJ_CR` stays, documented (weak support: two testable Q4s, +23 and +6 Cr). Q3 FY27 incl. non-F&O: PAT 656.6 → 617.0 Cr; next real test is the Q3 FY27 results in early February.
12. **Today band.** Measure it only on sessions since the last model change (fall back to all 90 when n<40). Split it by day type, or at least flag EXPIRY and HIGH days.
13. **Constants refresh.**
    - `NON_FO_REV_ANNUAL_CR` and `PAT_MARGIN` from Q2 FY27.
    - Add them to the `quarterly-updater` checklist.
    - Move the Scenarios defaults to the backend (house-model constants in `lib/mcx_config.py`).
14. **Plain labels.**
    - Commodity signals: rename "BUY/SELL" to "Activity rising/falling".
    - Momentum: show the out-of-sample inversion beside the composite.
    - Ensemble: label it in-sample and remove the half-life wording.
    - Remove the unsourced claims from `api/models.py:214-215`.
    - Share price: say "close" outside NSE hours.
    - **Status 9 Dec: done on branch `claude/p2-14-plain-labels-f8a3fd`** (labels and wording only; no model, constant or stored value changed). Commodity pills read Much busier / Busier / Usual / Quieter / Much quieter (column "Activity vs usual"), not Buy/Sell; the stored `commodity_signal` names are unchanged. Momentum's composite card carries the out-of-sample line from every signal day since 11 Mar (on 9 Dec: strong-buy days +0.7% over 10 days, all days +3.1%), whatever range is shown. Ensemble: an in-sample note under the headline, no "expects the gap to close", `half_life_days` no longer served. `/api/models` momentum figures carry their source and an in-sample flag. Share price: "live, HH:MM IST" only during that day's NSE session (by the price's new `market_time`), else "close <date>".

### P3: performance and cleanup
15. **Lighter loads.**
    - `?fields=page` for `exchange_dashboard` (Trends and Seasonality).
    - Read `commodity_dashboard` once and filter by range afterwards.
    - Cache the Bands result and take yfinance out of the request.
    - Raise or paginate the margins 20k cap.
16. **Jobs and dead code.**
    - Drop the 19:50 commodity_signals and 08:00 momentum crons, or keep them as fallbacks that stand down when 07:00 already ran.
    - Remove the unused `/api/refresh` fields and `avg_45d`/`weekly`.
    - Remove the no-op rewrites in `vercel.json`.
    - Stop writing `mcx_commodity_prices`, or show it somewhere.
17. **UI consistency.**
    - A single freshness label on every page: "data to DATE", in amber when the date is old.
    - Redraw the current page after a refresh.
    - Plain error messages.
    - Diagnostics shows an error when it fails to load.

### Needs you (not code)
- Delete the old Vercel project and its crons (20:01, 20:27 and 20:46 UTC).
- Rotate the legacy service_role key (unknown reader on 27 Nov).
- Decide which Mac is canonical for each job. Consider keeping the relay Mac on mains power, set never to sleep.
