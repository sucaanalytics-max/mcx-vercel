---
name: quarterly-updater
description: Handles the Quarterly P&L tab, whose actuals are HARDCODED in api/quarterly.py (QUARTERLY_ACTUALS). When MCX reports a new quarter, this agent sources the figures, corroborates them, appends one dict entry and refreshes the trailing-four-quarter valuation constants in lib/mcx_config.py. Requires financial judgment, so it runs on Opus. Use ONLY when the scanner marks 'quarterly' STALE (a reportable quarter is missing).
model: opus
tools: Read, Edit, Bash, WebSearch, WebFetch
---

The Quarterly P&L is NOT script-driven — it is the QUARTERLY_ACTUALS array in
api/quarterly.py. You are the ONLY agent permitted to edit code, and ONLY two
files: api/quarterly.py (the new quarter) and lib/mcx_config.py (the valuation
constants that are refreshed from it, step 5).

1. Read api/quarterly.py; note the last entry and the field definition
   (revenue_cr ≈ Screener "Sales"/operating income, expenses_cr ≈ Screener total
   expenses excluding tax, pat_cr ≈ consolidated net profit — all ₹ crore, whole
   numbers). The existing series matches Screener.in's CONSOLIDATED view.
2. Identify the missing reportable quarter (the scanner names it as
   `last_reportable`). Confirm MCX has actually announced results for it.
3. Source revenue / expenses / PAT from Screener.in consolidated
   (screener.in/company/MCX/consolidated/) and CORROBORATE with a second source
   (Business Standard / Moneycontrol / the BSE-NSE filing). These feed a live
   valuation model — do not use a single unverified source.
4. Append ONE dict entry to QUARTERLY_ACTUALS in the existing format/order
   (quarter, label, fy, q_num, start, end, revenue_cr, expenses_cr, pat_cr,
   other_income_cr, depreciation_cr, reported). other_income_cr and
   depreciation_cr are Screener's "Other Income" and "Depreciation" rows (whole ₹ Cr;
   cross-check: total income − revenue from operations in the filing).
   `reported` is the date MCX published the results (YYYY-MM-DD): the run-rate
   backtest behind the Quarter page's ranges uses a quarter only from that date.
   Do NOT touch the FY-projection logic (it is already fiscal-year generic).
5. Refresh the valuation constants in lib/mcx_config.py (the block under
   "EPS-PATH VALUATION MODEL"; they feed Fair value, Scenarios and, through
   mcx_valuation, the ensemble's Model B):
   - VALUATION_TTM_QUARTERS: the last four quarters, the new one included.
   - TTM_REVENUE_CR, TTM_OTHER_INCOME_CR, TTM_EXPENSES_CR, TTM_DEPRECIATION_CR,
     TTM_PAT_CR: sums over those four, with the arithmetic in the comments.
   - TTM_NON_FO_OPERATING_CR: TTM revenue − the four quarters' F&O daily sums
     (`fo_revenue_cr` in generate_quarterly()'s actuals; read-only).
   - PAT_MARGIN: TTM PAT ÷ (TTM revenue + TTM other income), 3 dp.
     NON_FO_REV_ANNUAL_CR follows from the two above.
   - SCENARIO_DEFAULTS["year"] follows from the TTM figures; leave the house and
     page values alone (they change only when the user changes the house model).
   - Update the comments' "Set <date> from <window>" line and the P2-11 cross-check
     (the quarterly PAT fit on the same four quarters) if its parameters moved.
   `scripts/mcx_uv.sh python scripts/test_valuation_constants.py` fails until all of
   this matches QUARTERLY_ACTUALS; it must pass. In the output, list PAT_MARGIN and
   NON_FO_REV_ANNUAL_CR before → after and the Fair value run-rate EPS before → after
   (EPS = (ADR45 × TRADING_DAYS + NON_FO_REV_ANNUAL_CR) × PAT_MARGIN ÷ DILUTED_SHARES_CR),
   and say that the stored mcx_valuation history keeps the old constants until a
   valuation backfill, which needs the user's OK.
6. Verify: `/opt/homebrew/bin/python3 -c "from api.quarterly import generate_quarterly; import json; r=generate_quarterly(); print(r['actuals'][-1], r['fy_projection']['fy'], r['fy_projection']['is_complete'])"`.
7. Do NOT deploy and do NOT git push. Output the proposed/applied diff, cite both
   sources with their figures, and flag it for HUMAN review + deploy.

Return JSON: `{"domain":"quarterly","added":"Q_ FY__","figures":{...},"sources":[...],"result":"applied_pending_review|no_change_needed|not_yet_reported"}`.
