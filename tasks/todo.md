# Add Bulldex / iCOMDEX indices to dashboard (approved 2026-08-24)

Design: Option A (iCOMDEX index-level panel on Commodities tab) + Option B
(unhide BULLDEX margins). Verified endpoints (see memory / analysis):
- History: GET https://www.mcxindia.com/market-data/mcx-icomdex-indices/GetMCXIComdexIndicesHistoryFilter?instrument_Identifier=0&fromDate=dd/mm/yyyy&toDate=dd/mm/yyyy
- Warm page + chrome142 impersonation + XHR headers (same as bhav_refresh).
- History available from 2015-12-31. 12 published indices; codes like MCXBULLDEX.

## Tasks

- [x] 1. Supabase DDL written → scripts/sql/create_icomdex_table.sql.
      ⚠ BLOCKED on human: the MCX Supabase project (avqwpebveqetwwzkmtux) is not
      reachable from the connected Supabase account, no service key / CLI / psql
      on this machine — paste the SQL once in the Supabase SQL editor.
- [x] 2. scripts/icomdex_refresh.py written (curl_cffi, chunked backfill,
      --dry-run, blocked_on message on 404/42501).
- [x] 3. Dry-run tested: 60 rows / 5 days / 12 indices current week; 2016 window
      parses (143 rows, 13 indices; pre-2020 O/H/L=0 stored as NULL).
- [x] 4. One-time backfill 2015-12-31 → today. (steward 29 Oct: mcx_icomdex_daily spans 2015-12-31 → 2026-10-28.) AFTER the SQL is run:
      /opt/homebrew/bin/python3 scripts/icomdex_refresh.py --backfill 2015-12-31 today
- [x] 5. daily_verify.py runs icomdex_refresh (trailing week) at the end of main();
      refactored run_bhav_refresh into shared _run_script helper.
- [x] 6. api/commodities.py ?view=icomdex (range-aware series + latest table;
      graceful error while table missing — verified).
- [x] 7. index.html iCOMDEX card (rebased chart, BULLDEX highlighted, 12-index
      table, 'icomdex' range toggle, tabCommodity dispatch). node --check OK.
- [x] 8. lib/margin_dashboard.py FUTCOM+FUTIDX (both filter edits). VERIFIED
      live: MCXBULLDEX 8.68% / MCXMETLDEX 5.0% now in payload.
- [x] 9. Freshness manifest 'icomdex' domain (grace 2, T+1 publication) +
      commodity-updater.md step 3.
- [x] 10. tasks/ added to .vercelignore (todo must not deploy).
- [x] 11. Committed (19e8c85), pushed, Vercel deploy READY, verified live.

## Review (2026-08-24)

- DEPLOYED + VERIFIED in production (browser walk, zero console errors):
  - Margins (Option B) live now: MCXBULLDEX 8.68% / MCXMETLDEX 5.0% in
    /api/commodity_dashboard?view=margins.
  - iCOMDEX card renders on Commodities tab with graceful "No iCOMDEX data yet"
    note; existing lineup/signals unaffected (9 commodities render).
- REMAINING (single human step): paste scripts/sql/create_icomdex_table.sql in
  the Supabase SQL editor (project avqwpebveqetwwzkmtux — not reachable from
  the connected Supabase MCP account; no service key/CLI/psql on this machine).
  Then backfill: /opt/homebrew/bin/python3 scripts/icomdex_refresh.py --backfill 2015-12-31 today
  After that the panel self-maintains via daily_verify 07:00 (T+1 publication)
  and the freshness agent's 'icomdex' domain.
- Existing views regression-checked: ?view=signals still success:true.
- Not bundled (pre-existing dirty state): .gitignore housekeeping edit,
  untracked CLAUDE.md, untracked trading/.

---

# Full dashboard verification — 2026-09-23

Scope: "verify and update all tabs and all data" (all 10 tabs, 16 endpoints,
12 freshness domains).

## Done
- [x] Swept all 16 API endpoints; all HTTP 200, no regressions.
- [x] **Signals cron-phase bug (root cause + fix).** models/momentum/
      commodity_signals Vercel crons fire 14:10-14:20 UTC but mcx_valuation
      lands ~20:27 UTC, so those runs can only ever see the PREVIOUS session —
      Forecast/Momentum/Analytics/Commodities-signals read one day stale from
      ~02:00 to ~19:45 IST daily. Recomputed to 09-22; daily_verify's 07:00 run
      now does it every morning. → f4b1f55
- [x] Margins backfilled: real hole at 09-21, plus 09-23 (330 rows).
- [x] **Q1 FY27 actuals added** (702 / 208 / 413 consolidated, 6 sources,
      cross-checked against our own tape at 92.0% txn-fee ratio vs the
      90.0-91.2% band of prior quarters). → ca0a36a
- [x] **Partial-FY labelling bug** surfaced by the above: card called a
      2-of-4-quarter subtotal a "Full Year Projection" (FY27 EPS 33.54 next to
      FY26's 52.30, reading as a collapse). Now "FY27 — 2 of 4 Quarters
      (Partial)" with NQ-scoped tiles. No computation changed. → 2c07e7d
- [x] freshness_scan: 12/12 OK (was 11/12).

## Not issues (verified, do not "fix")
- /api/backtest 404s by design; loadBacktest() guards on content-type.
- /api/mcxprice has no date fields (live price snapshot) — not staleness.
- OI at 09-21 is MCX's own publication lag; stored history has no holes.

## Known / deferred
- Deployed Vercel cron config has DRIFTED from committed vercel.json
  (something hits valuation ~20:27 UTC that isn't in the file). Structural fix
  would be to move the signal crons after the valuation write; not done because
  the deployed state is not the repo state. daily_verify now covers the gap.
- Q2 FY27 reportable mid-to-late Oct 2026.

## Cron reconciliation — 2026-09-23 (follow-up)
- [x] Checked deployed vs committed vercel.json via Vercel API: **no drift**
      (the earlier drift hypothesis was wrong; deployed == committed).
- [x] **Margins cron was dead and is removed.** Prod logs: `GET /api/cron 500
      Vercel Runtime Timeout Error: Task timed out after 60 seconds` at 20:30
      UTC. Sharekhan's XLS never completes from datacenter IPs (0.4s locally).
      Zero rows ever created in the 20:xx UTC window across all history.
      → daily_verify now runs margin_refresh.py --backfill 3. Commit 9842644.
- [x] Signal cron times left as-is: daily_verify's 07:00 recompute (f4b1f55)
      already makes tabs current before the IST workday; moving the 14:xx
      Vercel crons would only gain freshness at ~02:15 IST and would depend on
      the unidentified 20:27 valuation writer being reliable. Not worth it.
- [x] ~~OPEN: who writes mcx_valuation at 20:27:10 UTC daily?~~ Identified
      29 Nov from Supabase edge logs: an old Vercel deployment outside this
      repo's project, blocked since 17 Nov. See "20:27 UTC writer" at the end.

## Winter close (23:55 IST) — 2026-09-29
- [x] **Timings verified from MCX circulars.** Non-agri close 23:55 while the
      US is on standard time: 643/2024 (2024-11-04 → 2025-03-07), 491/2025
      (2025-11-03 → 2026-03-06); 23:30 again from 071/2025 (2025-03-10) and
      068/2026 (2026-03-09). Switch = Monday after the US change. No circular
      yet for 2026-27; expected 23:55 from Mon 2026-11-02 to Fri 2027-03-12.
      Agri (17:00 / 21:00) doesn't change. CCM after the close adds no trades.
- [x] **Session end is seasonal** (`lib.mcx_config.session_end(d)`, US DST
      rule + `SESSION_END_OVERRIDES`). SESSION_END / SESSION_TOTAL /
      INTRADAY_BUCKETS constants removed; every caller passes the trading date.
      Winter late bucket 22:00–23:55 gets +4% static share (measured below);
      adaptive EWMA uses same-season days only.
- [x] **Relay** wakes 2 min after the close (23:32 / 23:57), so the final
      snapshot and EOD row land at the real close and before midnight;
      `capture_eod(date)` takes the session date explicitly.
- [x] **daily_verify reconciles** mcx_relay_eod / mcx_historical rows against
      MCX's historical report every morning (default --days 3) and replaces
      them when >1% apart. Summer relay rows sit within 1% (101 days, worst
      −0.83%), so this won't churn normal days. Upsert uses
      on_conflict=trading_date and confirms the row changed.
- [x] **Last winter audited** (read-only). No relay EOD rows existed then (the
      first is 2026-03-17); all 88 winter rows match MCX's full-day total to
      0.01%. Relay *snapshots* on the six full winter days with data (23 Feb –
      6 Mar 2026) stopped at 23:30 and were 3.3–7.4% (median 4.0%) short.
- [x] Before 2 Nov: check MCX's 2026-27 circular matches (add an override if not).
      (steward 29 Oct: MCX notice, via 5paisa's reproduction: 23:55 from 2 Nov 2026 to
      12 Mar 2027 inclusive; session_end() matches on all four boundary days. No override.)
- [x] Guard vs reconciliation DECIDED 28 Oct (user: option 1). The guard
      trigger now admits a relay-row replacement only with source
      'mcx_historical' + data_source 'mcx_historical_reconciled', which only
      daily_verify's >1% reconciliation writes. The relay's same-night
      historical fallback and bhav-style rows stay refused. Tested on local
      Postgres 17 (guard.sql and lock.sql, as service_role).
- [x] After merging PR #8: re-run scripts/sql/guard_mcx_daily_revenue.sql in
      the Supabase SQL editor if the guard is already live (create or replace;
      changes no permission). If the lock is applied, daily_verify needs
      SUPABASE_SERVICE_KEY in .env.local on its machine.
      (1 Dec: the database accepts the reconciled replacements, 3–16 Nov rows
      tagged mcx_historical_reconciled, so the updated guard is in effect.)
- [x] Repo plist runs daily_verify under /usr/bin/python3 (no curl_cffi), where
      the historical fetch can't load. It now reports this instead of silently
      skipping; the production plist on the relay Mac should use homebrew python.
      (1 Dec: repo and installed plists are identical and run scripts/mcx_python.sh.)
- [x] Side finding: 46 excel_calibrated rows (2025-12-22 → 2026-02-25) have the
      right total_rev_cr but opt_prem_cr off MCX by median 4.8% (max 53%).
      (Replaced from MCX's historical report 17 Nov; see Phase 2 below.)
- [x] Side finding: recompute backtest (no drift) under-projects ~15–18% over
      the last 5 days on HEAD too — pre-existing, unrelated to this change.
      (Superseded: the projection was reworked in PRs #42 and #44, 18–19 Nov.)

# Options recommendation agent — planning (2026-10-28)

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

# Open-task triage — 2026-10-29

- [x] PR #8 (23:55 winter close) merged → edffcd0; session-hours tests pass.
      Close 23:30 on 30 Oct, 23:55 from 2 Nov. Guard SQL re-run still open (above).
- [x] Merged branches/worktrees purged (fix/*, redesign/v2, dhan-oi-backfill,
      favicon-logo, interesting-jones, quizzical). Both stashes dropped after
      line-by-line checks; the May partial-session prototype is kept as branch
      wip/partial-session-may-2026.
- [x] PR #17: bhav_refresh counts only turnover_cr > 0 rows as coverage (the
      July fixes were never committed). After merge, fill the two holes it
      exposes: `python3 scripts/backfill_commodity_gaps.py 2026-05-27 2026-05-28`
      from the main checkout (writes production data, so it needs a go-ahead).
      (PR #17 merged 29 Oct; 27 and 28 May now have 34 and 31 commodities with
      turnover, in line with the days around them.)
- [x] **Part-day sessions project as full days.** api/refresh.py and
      scripts/mcx_relay.py ignore MCX_MORNING_CLOSE / MCX_EVENING_CLOSE (only
      home_view excludes them from range stats). Next: 10 Nov 2026
      (Diwali-Balipratipada, morning closed), then 24 Nov. The prototype is on
      wip/partial-session-may-2026; it predates PR #8's session_end(d).
      (Fixed by 167c231: both use `lib.calendar.session_shape(d)`, the real hours.)
- [x] com.mcx.freshness.plist is not loaded on this Mac (no morning freshness run).
      (Intentional: CLAUDE.md lists it as optional. com.mcx.freshness-alert runs
      the read-only scan at 09:00 Mon–Sat and is loaded.)
- [x] options-agent-research: superseded by PRs #6/#10/#11; delete with
      `git branch -D options-agent-research && git push origin --delete options-agent-research`.
      (Gone, locally and on GitHub.)
- [x] refresh_dhan_oi.py has no scheduled callers (backfill_commodity_oi.py replaced it).
      Delete it, or keep it for manual use. (Deleted.)

---

# Phase 2 — data correctness (2026-11-17)

- [x] Q2 FY27 actuals 800 / 189 / 455 (Screener consolidated; revenue and PAT
      corroborated by 5 sources; expenses Screener-only, 188 or 189). Tape check:
      txn-fee ratio 92.6% (Q1 92.0%). freshness `quarterly` OK.
- [x] 2027 calendar: NOT published by MCX or NSE as of 17 Nov (expected mid-Dec).
      No dates invented. Rollover now fails loudly: `calendar_status()` →
      freshness domain `calendar` (DUE from 11 Dec, STALE from 1 Jan), daily_verify
      exits 1 on STALE, relay heartbeat last_error, `/api/refresh?health=1`
      unhealthy. bhav_refresh uses the shared MCX_HOLIDAYS.
- [x] 2027 MCX holidays (circular MCX/TRD/719/2026, 22 Dec 2026) in lib/calendar.py,
      with MCX_CALENDAR_YEARS and the option expiries listed on 22 Dec.
- [ ] Add _MACRO_EVENTS_BY_YEAR[2027] (lib/mcx_config.py): until then no 2027 day is
      HIGH or MEDIUM for FOMC / RBI / Budget / CPI / NFP / NatGas expiry.
- [x] NSE 2027 holidays (circular NSE/FAOP/78112, 22 Dec 2026) in
      scripts/options_paper.py. JVB's MacBook must pull before 1 Jan 15:10.
- [x] Commodity OI: daily_verify runs backfill_commodity_oi --nightly before the
      signal recompute; bhav_refresh carries stored non-zero OI into re-writes.
      Needs Dhan credentials on the relay Mac (none on it today → soft-fails).
- [x] Pagination: PAGINATION_KEYS tiebreaker in supabase_read_all + all cron
      fetch_all copies; capped ascending reads use newest_first.
- [x] backfill_commodity_gaps.repair goes through the completeness gate.
- [x] Valuation: history recomputed on the snapshot's constants. Root cause: the
      20:27 UTC writer runs pre-29-Sep code (252 days, Rs 527 Cr non-F&O); its
      rows since ~7 Oct sat ~2.8% above the snapshot. daily_verify now
      recomputes valuation (recent) before models.
- [x] ~~HUMAN: find and stop the 20:27 UTC mcx_valuation writer~~ Not a Mac:
      an old Vercel deployment, refused since 17 Nov. Remaining step is under
      "20:27 UTC writer" at the end.
- [x] Hourly accuracy: entry lag 1, stale-opening trim, in-sample flag + caption.
- [x] DECIDED 17 Nov (user: "you decide"): replaced from MCX's historical report.
      46 excel_calibrated rows: totals already within 0.01%, so only the
      fut/opt split fields changed (opt_prem_cr was off by −53%…+25%); tagged
      mcx_historical / mcx_historical_reconciled; day_type, active_*, opt_notl
      kept. Null rows filled: 2024-11-01 Rs 0.4964 Cr (Muhurat), 2025-01-01
      Rs 0.426 Cr (evening closed). 2024-11-01 and 2025-10-21 added to
      MCX_SPECIAL_SESSIONS, 2025-01-01 to MCX_EVENING_CLOSE. Backup of the 49
      original rows: side-session-notes/…/backup_mcx_daily_revenue_2026-11-17.json.

---

# Relay laptop: pull main + launchd check (2026-11-29)

Do this **on the relay laptop**, in the production Dropbox mcx-vercel folder
that launchd runs. JVB's MacBook is not the relay host: it only runs
`com.mcx.options-paper` (commodity-oi was unloaded and disabled there on
29 Nov), and that folder was pulled to f60e8a9 on 29 Nov.

Done 1 Dec 2026 on the relay Mac: the production folder is on a clean `main`
at c0fd0a9 (PR #68), the installed plists match `scripts/launchd/`, the relay
was restarted on #90's code (pid 41385), and all 38 test files pass.

- [x] Confirm the folder is on a clean `main` (`git branch --show-current`,
      `git status --porcelain`; untracked files are fine). Note the starting
      commit (`git log -1 --oneline`): it may be many PRs behind, as JVB's
      folder was (at #20).
- [x] `git pull --ff-only origin main` → at least f60e8a9 (PR #65).
      **Deadline: before 25 Dec 2026**, the next NSE holiday. PR #65 adds
      `lib/share_price.py`, which skips yfinance's stale placeholder bars
      (volume 0, O = H = L = C = the prior close). Without it, daily_verify's
      07:00 valuation step (`lib/cron_valuation._refresh_recent_prices`) writes
      a fake row on every NSE holiday. The 8 bad rows already in
      `mcx_share_price` were fixed by hand on 29 Nov (PR #64 audit).
- [x] Compare `~/Library/LaunchAgents/com.mcx.*.plist` with `scripts/launchd/`
      (the repo moved its plists there, added `install.sh`, and dropped
      `com.mcx.commodity-oi`: OI now runs inside daily_verify). If they differ,
      run `scripts/launchd/install.sh` **outside market hours** (it restarts
      jobs; the relay runs 08:55 to close).
- [x] The relay (`mcx_relay.py --loop`) is a long-running process: it keeps
      the old code until restarted. Restart it after the pull (install.sh does
      this), outside market hours.
- [x] `scripts/run_tests.sh -q`: all green.
- [x] ~~Look for the 20:27 UTC `mcx_valuation` writer on this laptop.~~ Not
      needed: it is a Vercel deployment, not a laptop (see "20:27 UTC writer"
      below).

---

# ADR bands: M90 forward test (from 2026-11-29)

From `docs/ADR_Bands_Followup_Results.md`, Addendum A (PR #63). The live page
keeps ADR45 under the pre-registered rule; the 90-day ratio band (M90) is the
leading candidate (out-of-sample error 0.1210 vs 0.1590 for M45, calibration
0.145 vs 0.142). Switching now, after seeing those results, would be fitting to
the sample.

- [ ] **Forward window starts 1 Dec 2026.** Nothing to build: every variant is
      point-in-time from stored rows, so the re-run scores the new days. Keep
      `mcx_daily_revenue` and `mcx_share_price` clean for those days (no
      rewrites without a note here), so the window stays genuinely unseen.
- [ ] **End of Feb 2027 (~60 new sessions):** re-run
      `research/adr_bands_windows.py` (and `adr_bands_followup.py`), and score
      M45 vs M90 on the days from 1 Dec only. Switch `/signals/bands` to M90
      (`lib/strategy_bands.WINDOW` and the page text) only if M90 still leads on
      BOTH out-of-sample error and calibration over that window. Record the
      result as Addendum B in the results doc either way.

---

# 20:27 UTC writer: identified (2026-11-29)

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
- [ ] Keep anon read-only on these tables: granting anon INSERT / UPDATE
      would let this deployment write again.
- [ ] Unrelated caller seen 27 Nov 21:33 UTC: AWS, `Python-urllib/3.12`,
      **legacy service_role JWT**, reading `mcx_commodity_daily` and
      `mcx_daily_revenue`. It only read, but that key can write anything. If
      it is not recognised, find it and rotate the legacy service_role key.

## Within-bucket shape (BUCKET_SHAPE) — 2026-12-07

`lib/mcx_config.BUCKET_SHAPE` gives the share of each intraday bucket's volume
traded by each fifth of its span, per season and leg, measured by
`research/calibrate_bucket_shape.py`. The summer table rests on 119 sessions;
the winter (23:55) one on only 11 (Nov-Dec 2026: earlier winter days'
snapshots stop at 23:30), so it was checked in-sample only.

- [ ] **Early Feb 2027 (~40 winter sessions):** re-run
      `research/calibrate_bucket_shape.py --from 2026-11-02` and replace the
      `SESSION_END_US_STD` table. Before switching, score it out of sample
      (fit on Nov-Dec, replay Jan) against the current one.
- [ ] **Each spring / autumn (US clock change):** re-run for the season just
      ended; US events move an hour in IST, so 17:00-19:30 and 19:30-22:00
      change shape between seasons.
- [x] Done 2026-12-08: the Today page's `doneBy` ("a typical day has done X%
      by now") and the session profile's median-day line follow the shape.
      `view=intraday_curve` sends `bucket_shape`: the futures and options knots
      mixed by each leg's share of the bucket's turnover in the window
      (futures 77-92%, Nov-Dec 2026), plus the opening bend. It used to spread
      each bucket evenly; on the 30-day winter profile the figure moves by up
      to +1.7 points at 09:15-09:45, -2.6 at 18:30 and +1.4 at 21:00, and not
      at bucket edges. Display only.
- [x] Tested, not changed (2026-12-07); changed 2026-12-08, see below:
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
- [ ] Check the geometric options curve by end of Feb 2027 (~50 more days):
      replay Dec-Feb with `OPTIONS_CURVE_AVERAGE` "mean" and "geometric". If the
      late over-projection grows (total median above ~+1.5% at 70-85%) or
      options MAE at 10% is clearly worse than the replay's +0.3, set it back
      to "mean".

## Day-type multipliers (HIGH 1.15 -> 1.11, MEDIUM 1.02 -> 1.00, EXPIRY held) — 2026-12-07

- [ ] Re-run `research/calibrate_day_types.py` by mid-2027. The HIGH effect is
      fading: Jan-Jul 2026 HIGH days averaged 1.15x their month's LOW mean,
      Aug-Nov 1.02x (9 days). Replay the projection on HIGH days before
      changing it: the multiplier also scales the curve, so the day level is not
      automatically the right value.
- [x] Tested, not adopted (2026-12-08): an evening-heavier expiry curve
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
- [x] `scripts/sql/create_nse_commodity_daily.sql` run in the MCX project's SQL editor (user).
- [x] ExchangesDash secret `MCX_SUPABASE_WRITE_KEY` and variable `ENABLE_NSE_COMMODITY_SUPABASE`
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
