# research/

One-off studies and their data fetchers. Nothing here is scheduled, imported by
the site or deployed (`.vercelignore`). Each script puts the repo root on
`sys.path` and reads Supabase through `lib.mcx_config`.

Run with the `research` extra on top of the project lock:

    scripts/mcx_uv.sh --extra research python -I research/<script>.py …

The write-ups live in `docs/` (event studies, ADR stress test, options agent plan).

`vix_options_signals.py` (India VIX and MCX stock-option signals; `fetch`, `inventory`, `run`, `size`) and its
independent checker `vix_options_check.py` cache raw Dhan, yfinance and NSE bhavcopy data in
`~/.cache/mcx-vercel/vix_options/`; see `docs/VIX_Options_Signals_*`.

`adr_bands_backtest.py` trades the ADR band signals on the MCX share (descriptive, not
pre-registered; reuses `adr_bands_followup.py`'s data and bands); see
`docs/ADR_Bands_Backtest_Results.md`.
