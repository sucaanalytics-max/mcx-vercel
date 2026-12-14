# CLAUDE.md

Guidance for Claude Code here; keep it true when you change the layout.

## What this is

MCX (Multi Commodity Exchange of India) revenue analytics. A local relay on the
production Mac scrapes MCX every 15 minutes and writes Supabase; Vercel Python
functions read Supabase; a static single-page frontend (`index.html` +
`assets/js/*.js`, hand-built SVG charts, no build step) renders 16 pages:

| Section | Pages (route) |
|---|---|
| Today | `/today` |
| Revenue | `/revenue/` + `trends`, `seasonality`, `commodities`, `drivers`, `competition` |
| Earnings & value | `/value/quarter`, `/value/fair-value`, `/value/scenarios` |
| Signals | `/signals/momentum`, `/signals/ensemble`, `/signals/options`, `/signals/bands` |
| Lab | `/lab/diagnostics`, `/lab/positioning`, `/lab/margins` |

Routes live in `assets/js/shell.js`. MCX's Akamai front end blocks Vercel and
other cloud IPs, so **every MCX fetch runs locally** (relay / scripts). Vercel
reads Supabase (plus yfinance for the share price); its only writer is
`/api/cron`. `/api/refresh` is GET-only: the header's refresh button re-reads
the relay's latest snapshot; `?health=1` is the health check (`healthy` +
`reasons`: snapshot age and heartbeat status / `last_error` while MCX trades,
calendar; `&full=1` adds data freshness per domain), polled off-machine by
GitHub Actions because everything else that watches runs on the relay Mac.

## Layout

```
api/            Vercel functions (10 of the Hobby plan's 12). Each defines
                `class handler(JSONHandler)`; maxDuration in vercel.json.
lib/            Shared code, imported by api/ and scripts/
  mcx_config.py   fee schedule, intraday curve, projection, day types,
                  valuation constants; re-exports lib.supabase + lib.calendar
  supabase.py     the only Supabase REST client (keys, reads, paginated reads,
                  upserts, upsert_batches, fetch_all; raw get_rows / post_rows /
                  patch_rows for callers that branch on the HTTP status)
  calendar.py     session hours, holidays, part-day / special sessions, US market
                  holidays (rule-based; the US_HOLIDAY day type), session_weight
                  (a remaining day's share of a full day, for the quarter),
                  is_ordinary_session (the days the live curve, prior and the
                  quarter's run-rate learn from), CRUDE_OPTIONS_EXPIRIES,
                  GOLD_ / SILVER_OPTIONS_EXPIRIES (the BULLION_EXPIRY day type)
                  (from MCX's Bhavcopy), calendar_status, now_ist, FY / quarter labels
  month_profile.py  volume within the month (each session / its month's median or
                  mean; by calendar range and sessions to the crude options expiry):
                  Seasonality's "Within the month"; study in research/month_profile.py
  bullion_bridge.py gold / silver options fees split into more metal vs premium per kg
                  (first eight full sessions of each month): Commodities' bullion table
  curl_session.py curl_cffi session with Chrome impersonation (local only)
  api_handler.py  JSONHandler: JSON + CORS + OPTIONS + no-cache-on-error
  share_price.py  yfinance → mcx_share_price rows for both price writers;
                  skips yfinance's stale holiday rows (volume 0, O=H=L=C)
  cron_*.py       signal / valuation / margin / OI jobs (Vercel cron + local)
  revenue_pit.py  point-in-time revenue for the Jan 2022 - Aug 2024 backfill rows
                  (scaled to quarterly results published ~45 days later); used by
                  cron_models + cron_momentum, never by the revenue pages
  home_view.py, intraday_curves.py, hourly_analysis.py, margin_dashboard.py,
  oi_participants_dashboard.py, house_model.py, strategy_bands.py (ADR band tracker), options_costs.py, dhan_client.py,
  tusk_valuation, adr_bridge, commodity_vix, competition (ExchangesDash ports, docs/),
  freshness.py (freshness scan rules + logic, relay_verdict for ?health=1;
  DOMAINS must match .claude/state/freshness-manifest.json, tested),
  mcx_bhavcopy.py (futures OI from MCX's daily Bhavcopy; local only),
  contract_eod.py (per-contract EOD CSVs from the Bhavcopy for a separate local project)
scripts/        Local jobs, never deployed (.vercelignore)
  mcx_relay.py      15-min snapshots, EOD revenue, margins, OI participants
  daily_verify.py   07:00 reconcile + backfills + signal recompute (see below)
  bhav_refresh.py   per-commodity breakdown from MCX's historical report
  launchd/          plists + install.sh (logs: ~/Library/Logs/mcx/)
  run_tests.sh, mcx_uv.sh, mcx_python.sh, freshness_scan.py, project_sweep.py,
  health_monitor.py (run by .github/workflows/health-monitor.yml, stdlib only)
  test_*.py / test_*_js.js   self-checking tests (run_tests.sh runs them all)
research/       one-off studies (not scheduled, not deployed)
docs/           write-ups (not deployed); tasks/  todo + reports (not deployed)
.claude/        agents, commands (freshness-check, project-steward), manifest
.github/        workflows/health-monitor.yml (the only GitHub Action)
```

## Commands

```bash
scripts/run_tests.sh -q                       # all tests; must be green before a push (hook)
scripts/mcx_uv.sh python scripts/<job>.py     # any script with the locked deps
scripts/mcx_uv.sh --extra research python -I research/<study>.py
python3 scripts/freshness_scan.py             # freshness + 60-day gaps per domain (read-only)
scripts/run_cron.py valuation|models|momentum|commodity_signals|margins|oi [recent|latest|backfill]
vercel deploy                                 # preview; previews are behind Vercel auth:
vercel curl /api/quarterly --deployment <preview-url>
scripts/launchd/install.sh [job ...]          # (re)install launchd jobs; restarts them
```

Dependencies: `pyproject.toml` + `uv.lock` is the only manifest. `dependencies`
is what Vercel installs (yfinance); the `local` extra is for the Mac jobs and
tests (curl_cffi, pandas, xlrd, openpyxl, dhanhq<2.1); `research` for studies.
`scripts/mcx_uv.sh` keeps the venv in `~/.cache/mcx-vercel/venv`, outside
Dropbox. The launchd relay / daily_verify use `scripts/mcx_python.sh` (first
interpreter that can import curl_cffi + pandas).

## Data flow and schedule (IST)

| When | Job | Writes |
|---|---|---|
| 08:55–close, every 15 min | `com.mcx.relay` → `mcx_relay.py --loop` | `mcx_snapshots`, `relay_heartbeat`; at the close `mcx_daily_revenue` (EOD), `mcx_margin_daily`, `mcx_oi_participants` |
| 05:30–06:55 | `com.mcx.commodity-eod` → `bhav_refresh.py --commodity-recent 4` | `mcx_commodity_daily` (only complete reports) |
| 07:00 | `com.mcx.daily-verify` → `daily_verify.py --days 3` | reconciles revenue vs MCX's report (>1% → replace; older relay rows re-checked each morning up to 30 days back until a check settles them, settled dates in `.claude/state/reconcile-state.json`), commodity breakdown, iCOMDEX, margins (MCXCCL), OI participants, futures OI from MCX's Bhavcopy (`backfill_commodity_oi.py --nightly`), per-contract futures EOD CSVs from the same Bhavcopy (`backfill_contract_eod.py --recent 10`; files in `$MCX_CONTRACT_EOD_DIR`, not Supabase), the reported-quarter coverage check (`lib/quarter_check.py`, report only: each quarter's stored F&O revenue must be 80–97% of reported), then valuation → models → momentum → commodity_signals; last, its outcome to `relay_heartbeat` (relay_id `daily_verify`: ok / issues / failed) |
| 07:30 | `com.mcx.backtest` → `backtest_projection.py --days 30` | nothing in Supabase; a CSV of projection errors (`logs/backtest_<date>.csv` in the checkout) |
| Mon–Fri hourly 08:20–22:20 | `com.mcx.dhan-token` → `dhan_token_pull.py` | nothing in Supabase; copies the Dhan token from `dhan_token_handoff` (written by OctoTusk on JVB's Mac, the only minter; RLS, secret key only) into `.env.local`, for `lib/dhan_client.py` and tlab |
| 15:10 Mon–Fri | `com.mcx.options-paper` → `options_paper.py run` (JVB's MacBook, main folder; not the relay Mac) | `mcx_options_paper`, `mcx_options_feed` |
| 19:30 / 19:45 Mon–Fri | Vercel crons: valuation (refreshes `mcx_share_price` with the day's NSE close first), models | `mcx_share_price`, `mcx_valuation`, `mcx_model_signals` |
| 08:00 / 08:10 Tue–Sat (Hobby: any time in that hour) | Vercel crons: momentum, commodity_signals. Fallbacks for the 07:00 recompute: each stands down after one read per table when its table already reaches the latest date its inputs allow (`lib/cron_guard.py`; `&force=1` recomputes) | `mcx_momentum_signals`, `mcx_commodity_signals` (only when 07:00 did not) |
| 09:00 Mon–Sat | `com.mcx.freshness-alert` → `freshness_alert.py` (read-only scan) | nothing; a macOS notification when any domain is not OK |
| 09:00 (optional) | `com.mcx.freshness` → headless `/freshness-check` (also repairs data) | `.claude/state/freshness-status.json` |
| every 30 min Mon–Fri 09:30–00:15; daily 09:15 (`&full=1`) | GitHub Actions `health-monitor` → `scripts/health_monitor.py` → `/api/refresh?health=1` | one GitHub issue labelled `health-alert`, opened on failure (HTTP after one retry, relay, calendar, freshness), closed when every failed check passes again |

In `mcx_snapshots`, `fut_rev_cr`, `opt_rev_cr`, `total_rev_cr` and
`proj_total_rev` are the **projected full-day** revenue at capture time
(`calc_revenue(proj_fut, proj_opt)` in `mcx_relay.py`), not revenue booked so
far; `total_rev_cr` is transaction revenue, `proj_total_rev` adds the daily
non-transaction revenue. The booked-so-far volumes are `fut_notl_cr` /
`opt_prem_cr`.

The session closes 23:30, or 23:55 while the US is on standard time
(`lib.calendar.session_end`). A second, old Vercel deployment (not in this
repo's `vercel.json`; legacy anon JWT, pre-29-Sep-2026 constants) still POSTs
`mcx_model_signals` ~20:01, `mcx_valuation` ~20:27 and
`mcx_commodity_signals` ~20:46 UTC on weekdays. Since 17 Nov 2026 anon has
SELECT-only policies, so every write gets 401 (42501) and changes nothing;
rows before that were overwritten nightly and put back by the 07:00
recompute. Never grant anon writes again; delete that Vercel project's crons
when found (details: `tasks/todo.md`, "20:27 UTC writer").

Other tables: `nse_commodity_daily` (ExchangesDash writes it), `mcx_share_price` (price_refresh / valuation cron),
`mcx_icomdex_daily`, `mcx_commodity_prices` (WTI / natural gas / USD-INR;
unused since Dec 2026, left in place), `mcx_options_paper`,
`mcx_options_feed` (options_paper), `mcx_daily_revenue_revisions` (a trigger keeps
the old row on every real change or delete of `mcx_daily_revenue`; the view
`mcx_daily_revenue_first_print` gives each day's first value: use it, not the
table, for backtests; `scripts/sql/create_revenue_revisions.sql`; history starts
when that was run). Quarterly actuals are **code**, not a table:
`QUARTERLY_ACTUALS` in `api/quarterly.py` (process: `.claude/agents/quarterly-updater.md`).

## Rules

- **Fee schedule and valuation constants** only in `lib/mcx_config.py`; so are
  the range chips (`RANGE_DAYS`, `BOUNDED_RANGE_DAYS` for endpoints without
  Max, `DEFAULT_RANGE`; keep them in step with `RANGE_TRADING_DAYS` in
  `assets/js/core.js`), `FINAL_ROW_SOURCES` and `safe_float`. `PAT_MARGIN` and
  `NON_FO_REV_ANNUAL_CR` come from the last four reported quarters: refresh them
  with every new quarter (`scripts/test_valuation_constants.py` fails until you
  do). The Scenarios page's starting inputs are `SCENARIO_DEFAULTS`, served by
  `/api/valuation`; `assets/js/value.js` keeps none of its own.
- **ExchangesDash parity**: `TUSK_INPUTS`, `ANALYST_TARGETS`, `DILUTED_SHARES_CR`
  are its copies; change both (`check_exchangesdash_parity.py`).
- **Projection changes**: a change that alters `proj_total_rev` moves
  `PROJECTION_MODEL_SINCE` (`lib/mcx_config.py`) to the first full session
  after it goes live on the relay. The Today page's likely range uses only
  sessions from that date once 40 have closed, else the last 90 of any
  model (`band_sessions` in `lib/home_view.py`; study: `research/today_band_by_model.py`).
- **Calendar** only in `lib/calendar.py`. When MCX publishes a year's holiday
  circular (mid-December), add its full-day, morning-closed and evening-closed
  dates **and** the year to `MCX_CALENDAR_YEARS`; the freshness `calendar`
  domain, `daily_verify` and `/api/refresh?health=1` go red until you do.
  Extend `CRUDE_OPTIONS_EXPIRIES`, `CRUDE_FUTURES_EXPIRIES` and
  `GOLD_` / `SILVER_OPTIONS_EXPIRIES` at the same time from MCX's Bhavcopy
  (OPTFUT / FUTCOM `ExpiryDate`): the crude futures expiry is not "the 19th or
  the day before" in about a third of months, so never derive it from that rule.
  `options_paper.py` keeps its own NSE calendar (the stock trades on NSE).
- **Supabase** only through `lib/supabase.py`. PostgREST returns at most 1,000
  rows per request whatever `limit=` says: page with `supabase_read_all` (it
  adds each table's unique key via `PAGINATION_KEYS`, reads the row count on
  the first page and fetches the rest `PAGE_WORKERS` at a time, in offset
  order); a capped ascending read of a growing table needs `newest_first=True`.
- **No MCX fetches from Vercel.** No new `api/*.py` without retiring one (Hobby
  plan: 12 functions; 10 used).
- **api handlers** subclass `lib.api_handler.JSONHandler`; pass `cache=` (or
  set `default_cache`) for a CDN-cacheable 200, one of `CACHE_SNAPSHOT` /
  `CACHE_INTRADAY` / `CACHE_DAILY` by how often the data changes (`s-maxage`
  is the CDN's, `max-age` the browser's). Errors are never cached. A page that reads a
  fraction of a big payload asks for `?fields=page` (OI participants,
  analytics, `exchange_dashboard` for Trends and Seasonality); the full payload
  stays the default. Commodities reads `commodity_dashboard?range=2Y` once and
  its chips slice it in the browser.
- **Frontend fetches**: `fetchRanged` caches per URL; the 2-minute refresh
  drops only `exchange_dashboard` views (and anything over 30 min old).
  `view=home` loads on Today (off Today only before the open, for the header);
  `/api/mcxprice` only on Fair value and Scenarios. A refresh redraws the page
  on screen if it dropped a view that page reads (`MCX.router.refreshed`).
- **Freshness labels**: each page but Today ends its kicker with "data to
  <date>" (`MCX.fresh` in `core.js`), amber when behind; `MCX.fresh.GRACE`
  mirrors `grace_days` in `lib/freshness.py` (tested). Errors on screen are
  plain (`MCX.ui.fail`); details go to the console.
- The **production checkout is the Dropbox folder** that launchd runs. Never
  switch branches there; work in a worktree. One PR per change; the user merges.
- **Do not write production data** (backfills, deletes, SQL) without asking.
  Reads are fine. Every change to a displayed number goes in the PR as
  before → after with the reason.

## Environment

`.env.local` on the relay Mac (gitignored) and Vercel env:

| Variable | Purpose |
|---|---|
| `SUPABASE_PUBLISHABLE_KEY` / `SUPABASE_SECRET_KEY` | new Supabase keys (reads / writes); legacy `SUPABASE_ANON_KEY` / `SUPABASE_SERVICE_KEY` still work |
| `SUPABASE_URL` | project URL (has a default) |
| `CRON_SECRET` | auth for `/api/cron` |
| `ALLOWED_ORIGINS` | CORS override |
| `MCX_TRADING_DAYS`, `MCX_PAT_MARGIN`, `MCX_NON_FO_REV`, `MCX_DILUTED_SHARES`, `MCX_PE_MEAN`, `MCX_PE_SD`, `MCX_NONTX_DAILY` | valuation / fee overrides |
| `MCX_IMPERSONATE` | curl_cffi target (default chrome142) |
| `MCX_PYTHON` | interpreter override for the launchd jobs |
| `MCX_CONTRACT_EOD_DIR` | folder for the per-contract EOD CSVs (default `~/tradingone/data/mcx_contract_eod`) |
| `MCX_TESTS_SKIP_LIVE` | `1` skips `test_bhav_refresh.py`'s live MCX sections, for machines MCX refuses (cloud sessions get HTTP 403). Set it in the cloud environment, **never on the relay Mac** |

Dhan (options paper trading only; futures OI comes from MCX's Bhavcopy,
`lib/mcx_bhavcopy.py`, no login): `~/.dhan/credentials.json`, else
`DHAN_CLIENT_ID` / `DHAN_ACCESS_TOKEN` in `.env`. On the relay Mac `DHAN_ACCESS_TOKEN` in `.env.local`
is written by `com.mcx.dhan-token`; never mint there (a second minter revokes
JVB's token).
