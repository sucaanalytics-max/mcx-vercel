# Early vs late in the month, and the Jun–Nov 2026 shift (10 Dec 2026)

**Study:** `research/month_split.py`. It is a follow-up to `research/month_profile.py` (`docs/Month_Profile_Results.md`) and uses the same data and frame.
**Data:** cached Supabase rows to 8 Dec 2026, complete months to Nov 2026. Ordinary sessions only.
**Not pre-registered.** The questions came from the user, and the Jun–Nov 2026 shift was found by looking. Read every interval and p-value as descriptive.

**Measures:**

- **ADR:** revenue at today's fees (`calc_revenue`), Sep 2024 – Nov 2026, 27 months.
- **Options premium:** over the same span. Earlier rows have no premium.
- **Futures and options notional:** Jan 2022 – Nov 2026, 59 months.
- **"Vs month":** a group of sessions against its own month's average session. This removes the trend and the regime.
- **"Gap":** days 11–end against days 1–10 in the same month. It is the geometric mean across months, with a 95% interval.

## Answer

1. **Over the full 27 months, days 1–10 and days 11–end trade about the same.** The typical month's gap is +1.9% for revenue, with a 95% range of −7% to +11%, and days 11–end were higher in only 15 of 27 months. Futures, at +3.7% over 59 months, and options premium, at −0.3%, are flat as well.
2. **What does move inside the month is the crude options expiry cycle,** as `Month_Profile_Results.md` found. Week 2 (days 8–14) and days 11–15 are the busy stretch, and the two sessions after the expiry are the quietest. Days 11–end hold both the busy run-up and the quiet sessions after it, so a split at day 10 cancels them out.
3. **From Jun to Nov 2026, days 11–end ran above days 1–10 in every month,** by +7% to +25% (+17% typical). It is not a trend artefact: revenue steps up late in the month and falls back at the next month's start.
4. **About two-thirds of that shift is options expiry days, above all gold and silver.** Their options expire late in the month (gold on the 23rd–31st, silver on the 24th–28th), and each expiry day now brings in about 4× a normal session's options revenue for that metal. With every options expiry session left out, the Jun–Nov gap falls from +17% to +6%.
5. **It has happened before and reversed.** The 6 months to Jan 2026 ran +21% (5 of 6 months), and the 6 months to Jul 2026 ran −7%. Treat the current run as a regime, not a rule.

## 1. Days 1–10 vs days 11–end

| Measure | Days 1–10, per session | Days 11–end, per session | Gap, typical month (95%) | Months 11–end higher |
|---|---|---|---|---|
| ADR (₹ Cr) | 8.00 | 8.45 | +1.9% (−6.8% … +11.4%) | 15/27 |
| Futures notional (₹ Cr) | 36,420 | 38,868 | +3.7% (−1.2% … +8.9%) | 33/59 |
| Options premium (₹ Cr) | 6,959 | 7,237 | −0.3% (−9.6% … +10.0%) | 14/27 |
| Options notional (₹ Cr) | 188,349 | 409,139 | +34.7% (+18.4% … +53.4%) | 39/59 |

- **Leaving out the crude options expiry window** (3 sessions before to 2 after) barely changes revenue: +1.0%.
- **Options notional is the exception,** and it says little about revenue. Expiring options are cheap and are counted at full notional, so the gold and silver expiries late in the month swell the notional. Revenue follows premium, not notional.
- **In thirds (revenue),** days 11–20 run +3.5% and days 21–end +0.1% against days 1–10.

### Month by month (revenue at today's fees, ₹ Cr per session)

| Window | Typical gap | Median gap | Months 11–end higher |
|---|---|---|---|
| All 27 months | +1.9% | +5.4% | 15/27 |
| Sep 2024 – Oct 2025 (14) | −6.5% | −4.2% | 6/14 |
| Nov 2025 – Nov 2026 (13) | +11.9% | +17.6% | 9/13 |
| **Jun – Nov 2026 (6)** | **+17.1%** | **+18.1%** | **6/6** |

| Month | 1–10 | 11–end | Gap |
|---|---|---|---|
| Jan 2026 | 10.15 | 17.99 | +77% |
| Feb 2026 | 12.47 | 8.87 | −29% |
| Mar 2026 | 15.74 | 13.06 | −17% |
| Apr 2026 | 10.74 | 9.74 | −9% |
| May 2026 | 10.57 | 10.38 | −2% |
| Jun 2026 | 9.92 | 10.57 | +7% |
| Jul 2026 | 8.74 | 10.20 | +17% |
| Aug 2026 | 10.01 | 11.88 | +19% |
| Sep 2026 | 11.78 | 13.97 | +19% |
| Oct 2026 | 11.06 | 13.00 | +18% |
| Nov 2026 | 14.59 | 18.28 | +25% |

The script prints every month from Sep 2024, for futures and premium as well as revenue.

## 2. Week of the month

Each cell shows the week against its month's average session, then against week 1 of the same month.

| Week | Revenue | Options premium | Futures notional |
|---|---|---|---|
| W1 (1–7) | −2.5% | −1.7% | −0.9% |
| **W2 (8–14)** | **+6.2%** (+1.0 … +11.5); +9.7% vs W1, higher in 21/27 months | **+9.3%**; +12.2% vs W1, 21/27 | −0.5%; +0.7% vs W1 |
| W3 (15–21) | −3.1% | −2.4% | −2.1% |
| W4 (22–28) | −0.9% | −4.1% | +2.9% |
| W5 (29–31) | −0.3% | −3.6% | +1.2% |

Week 2 is the only week whose 95% range excludes zero, and it is the run-up to the crude options expiry. Futures show no week effect.

## 3. Smaller breakdowns (revenue, against the month's average session)

| 5-day block | 1–5 | 6–10 | **11–15** | 16–20 | 21–25 | 26–end |
|---|---|---|---|---|---|---|
| Revenue | −4.2% | +0.6% | **+8.2%** (+2.9 … +13.5) | −4.3% (−8.3 … −0.3) | +0.8% | −3.4% |
| Options premium | −3.5% | +3.3% | **+11.8%** | −4.1% | −1.3% | −7.5% |

- **By trading day of the month:** the 9th and 10th sessions run +11% and +14%, and the 13th runs −8%. Those sessions sit just before and just after a crude options expiry that falls on the 14th–17th in every one of the 27 months.
- **The first and last sessions of the month don't stand out:** D1 is −5% (95% range −17% … +7%) and the last session is +1%.

| Sessions to the crude options expiry | E−3 | E−2 | E−1 | E0 | **E+1** | **E+2** |
|---|---|---|---|---|---|---|
| Revenue vs month | +8% | +11% | +11% | +4% | **−12%** | **−9.5%** |

## 4. The Jun–Nov 2026 shift

### Not a trend

If revenue were simply rising, days 11–end would sit between this month's start and next month's start. Instead, days 11–end beat the average of the two month starts around them by **+14.7% in Jun–Nov 2026 (6 of 6 months)**, against −1.9% in Sep 2024 – May 2026 (8 of 21). Revenue steps up late in the month and falls back at the next month's start. December 2026's first six sessions averaged ₹12.81 Cr, against ₹18.28 Cr for Nov 11–end.

### Not a few spikes

Medians give the same sign: days 11–end run +3% to +26% above days 1–10 in each month. Most days 11–end sessions beat the 1–10 average, for example 14 of 15 in August and 10 of 12 in November.

### Where it comes from

The table shows days 11–end minus days 1–10, in ₹ Cr per session, from `mcx_commodity_daily` at today's fees.

| Period | Crude options | Natgas options | Gold options | Silver options | Gold + silver futures | Total |
|---|---|---|---|---|---|---|
| Sep 2024 – May 2026 | −0.71 | +0.08 | +0.27 | +0.18 | +0.28 | **+0.08** |
| Jun – Nov 2026 | −0.47 | +0.32 | **+0.99** | **+0.82** | +0.23 | **+1.89** |

- **Crude options always pull the other way.** The run-up to their expiry falls partly in days 1–10, and the quiet weeks after it fall in days 11–end.
- **All the other options expiries fall in days 11–end:** natgas on the 20th–24th, silver on the 24th–28th and gold on the 23rd–31st.

### Expiry days have grown

| Options | Expiry day vs month, Sep 2024 – May 2026 | Expiry day vs month, Jun – Nov 2026 | Expiry day, ₹ Cr (Jun – Nov 2026) | Average session, ₹ Cr |
|---|---|---|---|---|
| Crude | +20% | +90% | 9.80 | 5.14 |
| Natgas | +33% | +156% | 3.59 | 1.32 |
| **Gold** | +71% | **+326%** | **7.82** (was 1.33) | 1.80 (was 0.69) |
| **Silver** | +78% | **+313%** | **4.93** (was 1.40) | 1.26 (was 0.51) |

Each row is that commodity's own options revenue on its own expiry day.

| Gap, days 11–end vs 1–10 | All sessions | Options expiry sessions (E−1, E0) left out |
|---|---|---|
| Sep 2024 – May 2026 | −2.0% | −3.2% |
| Jun – Nov 2026 | +17.1% | +6.3% (still positive in 5 of 6 months) |

Commodity shares of revenue barely moved. Gold and silver are 43% of days 11–end revenue in both periods. What changed is how much of that revenue lands on the expiry day itself.

### How unusual

- **Rolling 6-month windows** have swung between −14% (to Mar 2025) and +21% (to Jan 2026). They flipped to −7% by Jul 2026, then reached +17% by Nov 2026.
- **The shuffle test overstates it:** shuffling sessions within each month gives p < 0.001 for Jun–Nov 2026, but it treats sessions as independent, and the window was chosen after looking.

## What it changed

**The live projection.** The model treated gold and silver expiry days as ordinary (LOW) and ran 11% to 26% low until 70% of the session. A point-in-time replay (`research/bullion_expiry_replay.py`) chose a BULLION_EXPIRY day type at 1.10 (PR #124).

## Checks

- **Same frame as the month profile:** `month_profile.build_frame` and its cache. The days 1–10 vs 11–end tables were checked against an independent first pass of the same analysis and agree to the figure.
- **Commodity data covers revenue:** `mcx_commodity_daily` revenue matches `mcx_daily_revenue` with a median difference of 0.00%. The exceptions are 26 May 2026 (−2%) and **23 Jun 2026 (−72%: that day's commodity rows are incomplete)**. 23 Jun is a natgas options expiry, so June's natgas figure is understated.
- **Expiry dates:** from MCX's Bhavcopy (`month_profile.fetch_expiries`). The crude options expiry fell on the 14th–17th in all 27 months.

## Caveats

- **Short revenue history:** 27 months, and the shift rests on 6 of them.
- **Exploratory:** many cuts were looked at. Intervals are per table and not corrected for that.
- **Each month weighs the same:** the "typical month" figures give every month equal weight. The per-session averages in section 1 pool sessions, so busy 2026 months weigh more there.
