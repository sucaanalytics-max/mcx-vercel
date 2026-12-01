# research/

One-off studies and their data fetchers. Nothing here is scheduled, imported by
the site or deployed (`.vercelignore`). Each script puts the repo root on
`sys.path` and reads Supabase through `lib.mcx_config`.

Run with the `research` extra on top of the project lock:

    scripts/mcx_uv.sh --extra research python -I research/<script>.py …

The trading-strategy studies (ADR bands, the ADR edge stress test, VIX and options
signals, the results-day event study, the OI z-score study) and their write-ups
moved out of this repo on 1 Dec 2026. The live code they informed stays here:
`lib/strategy_bands.py`, `/api/models?view=bands`, `scripts/options_paper.py`,
`lib/cron_commodity_signals.py`.
