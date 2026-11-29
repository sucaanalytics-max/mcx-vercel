# Historical option quotes for MCX Ltd (NSE: MCX), Dec 2021 – Oct 2026

29 Nov 2026. Research only: nothing was bought, signed up for or downloaded. The question was whether Part C of `Docs/ADR_Edge_StressTest_Results.md` (code `research/adr_stress_test.py`, data `research/fetch_nse_fo_bhav.py`) can be re-priced on real bid/ask quotes instead of bhavcopy closes, settlement prices and a flat 2.5% half-spread.

## Answer

- **Only NSE has real quotes for this period, and only as its full F&O order log.** It costs about ₹12.5 lakh a year (₹6.25 lakh at the researcher rate), comes 90 days late, and the top of book has to be rebuilt from raw order messages.
- **Dhan has no historical bid/ask at all.** No retail vendor confirms bid/ask history for expired NSE stock options.
- **Recommendation: don't buy.** Real quotes would not change the verdict. The corrected test already fails on criterion 1, which is about the stock and doesn't depend on option prices. On point-in-time revenue, Part C's two passing cells break even at half-spreads of 6.0% (A·S2·R2) and 9.0% (B·S3·R2). The always-in cells break even lower, at 2.2–3.9%. Live spreads average about 0.9% across entry and exit. The cheap next step is to re-price Part C with a spread model built from our own Dhan snapshots, and to let paper trading build real-quote history.

## Sources

"Re-priceable" counts Part C's ~279 option trades: 46 Schedule A and 47 Schedule B series × S1/S2/S3, about 465 legs and 930 leg-quotes counting entry and exit.

| Source | What it gives | Period | Granularity | Cost | Lead time / effort | Re-priceable trades |
|---|---|---|---|---|---|---|
| **Dhan** `/charts/rollingoption` (expired options) | OHLC, volume, IV, OI, spot, strike. **No bid/ask** | Up to 5 years back; NSE_FNO, OPTSTK accepted | 1–60 min | In our Pro plan (₹799/month) | **Broken for us**: DH-905 on every payload (29 Oct, retested 29 Nov). Needs a Dhan ticket. If fixed, it gives 15:10 trade prices, not quotes | 0 on quotes (would improve timing of all ~279) |
| **Dhan** `/charts/historical`, `/charts/intraday` | OHLC, volume, OI. No bid/ask | Live contracts only | Daily / 1 min | In plan | Works | 0 |
| **Dhan** quote, 20- and 200-level depth | Bid/ask and depth | **Live only**; no historical endpoint | Snapshot / stream | In plan | Already logged by `options_paper.py` | 0 (after the window) |
| **NSE Historical Order & Trade Data, F&O** (NDAL) | Every order event (add/modify/cancel, price, qty, side), so the full book can be rebuilt | 2007 on; covers Dec 2021 – Oct 2026 | Every event (1/65,536 s) | ₹12.5 lakh/site/year; researchers ₹6.25 lakh (USD 20k / 10k). Apr 2025 list: ₹10 / 5 lakh. **Unconfirmed** whether "per year" means a year of data (≈5× for our window) or a year of access | Order files 90 days after T. SFTP / S3 Mumbai. Whole segment, not per symbol: TBs to filter and an order-book rebuild. **High effort** | ~279 (all) |
| NSE Historical Trade Data, F&O | Trades only | Same | Every trade | ₹1.1 lakh/year (researchers ₹22,000) | 30 days after T | 0 on quotes (better last-trade times) |
| NSE 1-/5-min snapshot, F&O | Best bid/ask price and qty | Real-time product. **Unconfirmed** that past data is sold; untraded contracts may be missing | 1, 2, 5, 15 min | ₹16 lakh (1-min) / ₹4.2 lakh (5-min) a year | SFTP | ~279 if history is sold |
| NSE "Level 1 Bid/Ask Consolidated (FO)", EOD catalogue | Possibly a closing best bid/ask per contract | **Unconfirmed** | EOD | **Unconfirmed** (likely far cheaper) | One email to NDAL settles it | ~279 at the close if it exists for past dates |
| NSE Data Room / SEBI research data-sharing | Tick orders and trades ≥ 6 months old | – | Tick | Grant-based; academics only | Committee review; probably not open to Tusk | – |
| TrueData | Bid/ask ticks via API (`bidask=True`) | Ticks: last 5 days. Bars: 6 months | Tick / 1 min | No public price | Can't reach 2021–26 | 0 |
| Global Datafeeds | Tick/minute/EOD history; bid/ask **unconfirmed** | **Unconfirmed** | – | **Unconfirmed** | Site refused automated access | ? |
| AlgoTest, Stockmock, Opstra, Sensibull | 1-min OHLC / EOD; backtests assume LTP fills | – | 1 min / EOD | Subscription | No quote data | 0 |
| ICICI Breeze, Zerodha Kite, Fyers, Upstox | OHLC (+OI/Greeks); Kite has no expired contracts | Breeze ~3 years, Fyers from Oct 2018 | 1 s – daily | Free / plan | No bid/ask documented | 0 |
| LSEG Tick History | BID/ASK seen for `.NS` option RICs on forums | **Unconfirmed** for expired MCX options | Tick | Enterprise licence (**unconfirmed**) | Expired-RIC mapping is unclear | ? |
| Databento | Lists NSE as a venue | Options dataset **unconfirmed** | – | – | – | ? |
| NiftyTrader | Claims F&O bid/ask history | **Unverified** | Probably EOD | **Unconfirmed** | – | ? |

## What we already have: live Dhan quotes

`data/options_paper/spreads.csv` holds 21 snapshots from 28 Oct to 27 Nov 2026, near-month series (23 Nov and 29 Dec expiries). Most snapshots are at 15:10, plus three intraday readings on 28 Oct. Each value is the median half-spread, (ask − bid) / 2 / mid, over the out-of-the-money side. Days to expiry are counted in NSE trading days.

| Window | ATM (<1.5%) | Near (1.5–3.5%) | OTM (3.5–6.5%) | Far (6.5–10%) | Snapshots |
|---|---|---|---|---|---|
| 5+ days to expiry (entry window) | **0.37%** | 0.37% | 0.44% | 0.56% | 16 |
| 1–4 days to expiry (exit window) | **0.88%** | 0.87% | 1.29% | 2.54% | 4 |
| All, excluding expiry day | 0.39% | 0.39% | 0.46% | 0.57% | 20 |
| Expiry day (23 Nov, shown for reference) | 49% | 84% | 60% | 51% | 1 |

Real fills in the ledger (`ledger.json`, Nov series; both variants used the same legs):

| Leg | Entry 6 Nov (bid/ask, half-spread) | Exit 19 Nov, 2 days left |
|---|---|---|
| 3500 PE (short) | 95.50 / 96.15 · 0.34% | 10.85 / 11.15 · 1.36% |
| 3350 PE (long) | 42.90 / 43.40 · 0.58% | 1.75 / 1.85 · 2.78% |
| 3500 CE (long) | 130.30 / 130.95 · 0.25% | 130.00 / 131.85 · 0.71% |
| 3700 CE (short) | 54.30 / 54.85 · 0.50% | 24.50 / 24.80 · 0.61% |

How this compares with the backtest: the flat 2.5% is about 6× the entry-window spread and 2–3× the exit-window spread for ATM to 5% OTM strikes. It is about right only for far-OTM legs in the last week, and it is far too low on expiry day, which neither schedule trades.

Caveats:
- This is one month and one completed series.
- Nov 2026 liquidity may be better than in 2022–23 (not measured here). Older OTM strikes were thinly traded: 4–29% of Part C spread trades had a leg with no trades that day.
- Only near-month contracts are covered; next-month spreads on 28 Oct were 8–19%.

## Why buying quotes wouldn't change the decision

1. **The verdict doesn't depend on option prices.** The 20 Nov point-in-time correction fails criterion 1 (pooled out-of-sample IC on the stock). Option pricing only enters criterion 4.
2. **Spreads aren't the binding constraint for the cells that matter.** Breakeven half-spreads on point-in-time revenue, with one half-spread applied at entry and exit (from `docs/ADR_PartC_SpreadModel_Sensitivity.md`):
   - The two cells that pass criterion 4: A·S2·R2 6.0%, B·S3·R2 9.0%. Both are far above our live spreads.
   - Always-in (R1) cells: A·S3 2.2%, B·S2 2.9%, B·S3 3.2%, A·S2 3.7%, B·S1 3.9%. These sit closer to the scaled model's ~1.9%.
   - B·S1·R2 and B·S2·R2 lose money even at zero spread.

   The 28 Oct figures quoted here earlier (4.3–8.3%) came from the reported, pre-correction revenue series. For comparison, the live-quote spread model averages about 0.9% per leg over entry and exit, or about 1.9% with older years scaled for thinner trading. Tighter real spreads raise every mean, and the always-bull benchmark rises by about as much. None of the means is significant now (best t 1.38 on point-in-time data), and real quotes would not create significance from 28 trades.
3. **What real quotes would fix is the mid, not the width.** Closes on thin strikes can be hours stale, and settlement prices are model values. That bias runs both ways and is concentrated in Schedule A and in 2022–23. It is a reason for care, not for a ₹6–60 lakh purchase.

## Recommendation

1. **Don't buy anything now.** The only real source (NSE order log) costs ₹6.25–12.5 lakh a year, possibly multiplied by five years of data. It also needs an order-book rebuild, for a test whose verdict it cannot change.
2. **Cheap follow-up (separate task, no new data):** re-run Part C with a half-spread taken from the table above instead of the flat grid. Interpolate by moneyness and days to expiry, scaled up for older years using bhavcopy contract counts as a liquidity proxy. Report it next to the 2.5% figures as a sensitivity. All ~279 trades can be re-run this way, but it is a cost model, not real quotes. **Done 29 Nov in PR #70** (`docs/ADR_PartC_SpreadModel_Sensitivity.md`): every mean rises, the margin over always-bullish doesn't move, and criterion 4 and the verdict are unchanged.
3. **Keep collecting.** `options_paper.py` already logs live bid/ask at every entry and exit. By the 6-series review (~Apr 2027) that gives about 12 live trades and ~100 daily spread snapshots. Optional cheap addition: save the full 15:10 chain (every strike's bid/ask) to a dated file each day. That builds a true quote history for any future re-test, at no data cost.
4. **If you still want historical quotes:** first ask NSE's data team (marketdata@nse.co.in) about the EOD "Level 1 Bid/Ask Consolidated (FO)" file, whether it exists for past dates, its price, and whether "per year" in the order-data tariff means a year of data or of access. That is your email to send; I haven't contacted anyone. Revisit at the April 2027 paper-trading review.
5. **Dhan ticket (still open from `Docs/Dhan_Pro_Data_Opportunities.md` §4):** worth sending for the DH-905 fix, which would give 15:10 one-minute prices for expired contracts. Those are still trades, not quotes.

## Sources

- Dhan docs (export of docs.dhanhq.co, generated 25 Nov 2026): https://docs.dhanhq.co/docs-export.md (expired options, historical data, market quote, full depth). Our probes: `Docs/Dhan_Pro_Data_Opportunities.md` §1 (29 Oct); DH-905 retest 29 Nov in `docs/VIX_Options_Signals_Preregistration.md`.
- NSE order and trade data spec v1.19: https://nsearchives.nseindia.com//web/mediaattachment/2026-08/NSE_Hist_Order_Trade_Data_1.19_20260801125146.pdf
- NSE price list, domestic (Mar 2026): https://nsearchives.nseindia.com//web/mediaattachment/2026-03/NSE_Pricing_file_-_Domestic_clients_20260309171343.pdf ; international: https://nsearchives.nseindia.com//web/mediaattachment/2026-03/NSE_Pricing_file_-_International_clients_20260309171502.pdf ; Apr 2025 tariff: https://nsearchives.nseindia.com/web/sites/default/files/inline-files/Other_Products_Tariff_01042025_.pdf
- NSE F&O snapshot spec: https://nsearchives.nseindia.com//web/mediaattachment/2026-08/Snapshot_MDR_RT_FAO_V1.7.pdf ; legacy F&O data details: https://nsearchives.nseindia.com/content/press/Data_Details_F_n_O.pdf
- NSE research data-sharing list: https://nsearchives.nseindia.com/web/sites/default/files/inline-files/Data%20list%20under%20NSE%20Data%20Sharing%20Policy%20for%20Research%20and%20Analysis_20250728.pdf
- TrueData: https://pypi.org/project/truedata/ , https://feedback.truedata.in/knowledge-base/article/historical-real-time-data-availability-through-market-data-api
- Global Datafeeds: https://pypi.org/project/gfdl-rest/
- AlgoTest: https://algotest.in/blog/why-is-there-is-difference-between-my-live-trade-vs-forward-test-vs-backtest-results/
- ICICI Breeze: https://icicidirect.com/faqs/f-and-o/breeze-api ; Zerodha: https://support.zerodha.com/category/trading-and-markets/charts-and-orders/charts/articles/historical-data-for-expired-f-o-contract ; Fyers: https://fyers.in/api-docs/v3/api/market-data/expired-fo-data/get-expired-fo-data/ ; Upstox: https://upstox.com/developer/api-documentation/get-expired-historical-candle-data
- LSEG forum: https://community.developers.lseg.com/discussion/132993/i-want-historical-option-data-for-nse-bse-related-index-options ; Databento venues: https://databento.com/venues ; NiftyTrader: https://www.niftytrader.in/nse-option-historical-data

Vendor and NSE claims came from a web search of the pages above on 29 Nov 2026. Anything marked unconfirmed was not verified on a primary page.
