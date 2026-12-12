# ExchangesDash parity

ExchangesDash (sucaanalytics-max/ExchangesDash) runs the house's exchange revenue
analytics for NSE, BSE and MCX. Four of its MCX pieces are ported here, each pinned to
its own outputs by a test on a fixture of its data (12 Dec 2026):

| Here | ExchangesDash | Page | Test |
|---|---|---|---|
| `lib/tusk_valuation.py` (`api/valuation.py`'s `tusk` block, `assets/js/value_tusk.js`) | `dashboard/js/14-valuation.js`, `13-regression.js`, `scripts/share_regression.py` | Fair value: the Tusk model (regression 20 / ratio 40 / ADR model 40) beside the house model | `test_tusk_valuation.py`, `test_value_js.js` |
| `lib/adr_bridge.py` (`/api/commodity_dashboard?view=adr_bridge&grain=`) | its ADR bridge tab does NSE / BSE only; this is MCX's, built new | Revenue > Drivers | `test_adr_bridge.py`, `test_drivers_js.js` |
| `lib/commodity_vix.py` (`/api/commodities?view=vix`) | `scripts/commodity_vix.py`, `dashboard/js/21-vix.js`, `25-vix-history.js` | Revenue > Drivers, the volatility section | `test_commodity_vix.py` |
| `lib/competition.py` (`/api/commodity_dashboard?view=competition`) | `dashboard/js/19-mcx-competition.js`, `scripts/nse_commodity_pipeline.py` | Revenue > Competition | `test_competition.py`, `test_competition_js.js` |

## Copied inputs

- `TUSK_INPUTS` (`lib/mcx_config.py`) = ExchangesDash's `dashboard/data/valuation_inputs.json`,
  `exchanges.mcx` (FY, discounts, ADR estimate and growth, P/E, weights, regression start,
  other income, margin, sessions, competition substitution shares).
- `ANALYST_TARGETS` = its `dashboard/data/analyst_targets.json`, `exchanges.mcx`.
- `DILUTED_SHARES_CR` = its `SHARES_OUTSTANDING_CR.mcx` (25.4992 Cr, 30 Sep 2026 filing).

Change them in both repos in the same piece of work. `scripts/check_exchangesdash_parity.py`
(local, read-only; reads `$EXCHANGESDASH_DIR`, default `../ExchangesDash`, else GitHub;
also a project-sweep source) exits 1 on any difference.

## nse_commodity_daily

The one table here another repo writes. ExchangesDash's NSE commodity pipeline upserts
NSE's commodity derivatives per trading date, underlying and segment after each of its
daily runs, when its repository variable `ENABLE_NSE_COMMODITY_SUPABASE` is `true` and its
secret `MCX_SUPABASE_WRITE_KEY` holds this project's secret key. DDL and set-up steps:
`scripts/sql/create_nse_commodity_daily.sql`. Freshness domain `nse_commodity` is
report-only (monitor false, grace 2): there is no fixer here.

The writer runs in ExchangesDash's `mcx-update` job, which always checks out `main`: only
code on ExchangesDash's `main` writes the table, so a workflow run started from a branch
does not test a change to the writer. Set up and loaded on 12 Dec 2026 (3,021 rows, 589 days).

## Known differences

- Special sessions follow `lib/calendar.py`, which also leaves out the Budget-day sessions
  of 1 Feb 2025 and 1 Feb 2026; ExchangesDash counts them in the competition averages.
- Commodity VIX reads CBOE's own CSV (cdn.cboe.com), with FRED, ExchangesDash's source, as
  the fallback: FRED timed out from Vercel (12 Dec 2026). The closes are identical (all 593
  days of the fixture), but CBOE can be one US session ahead of FRED.
- The competition page omits NSE's own commodity revenue (its fee rates live only in
  ExchangesDash's `fee_register.py`).
