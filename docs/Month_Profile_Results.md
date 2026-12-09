# When in the month MCX volume runs high or low (9 Dec 2026)

**Study:** `research/month_profile.py`, which states its pass rule in the docstring before any result.
**Page:** Seasonality → "Within the month", built by `lib/month_profile.page_profile`.
**Scope:** descriptive only. The study looks at exchange volume. It does not look at the MCX share price or options on it.

## Answer

The pattern inside the month follows the **CRUDEOIL options expiry**, not the calendar as such. Crude options expire mid-month, between the 14th and the 17th, always 2 MCX business days before crude futures.

- **Busiest:** the three sessions before crude options expire.
- **Quietest:** the two sessions after.
- **Calendar view:** days 11–15 are the busiest calendar range because they contain that run-up.
- **Month start and month end:** neither stands out once crude expiry is accounted for.

Revenue at today's fees, Sep 2024 – Nov 2026 (27 complete months). Each session is compared with the **average** session of its own month (the page's basis):

| Sessions to crude options expiry | vs month's average session | 95% range across months |
|---|---|---|
| 3 before | +8% | +1% … +15% |
| 2 before | +11% | +2% … +19% |
| 1 before | +11% | +2% … +20% |
| Expiry day | +4% | −3% … +12% |
| 1 after | **−12%** | −19% … −5% |
| 2 after | **−9%** | −14% … −5% |

| Days of the month | vs month's average session | 95% range |
|---|---|---|
| 1–5 | −4% | −12% … +4% |
| 6–10 | +1% | −7% … +8% |
| **11–15** | **+8%** | +3% … +14% |
| 16–20 | −4% | −8% … 0% |
| 21–25 | +1% | −6% … +7% |
| 26–end | −3% | −10% … +3% |

Share of a month's revenue by calendar range: 11–15 brings in 17.6% of the revenue in 16.1% of the sessions (1.09×). 1–5 brings in 15.3% in 16.4% (0.94×).

## What passed the pre-registered test

**The test.** Each session's volume is taken as a log ratio to its month's median session. The family is 340 buckets: 4 metrics × 8 axes (calendar range, week of month, first and last 5 sessions, and sessions to the crude and natgas options and futures expiries). Under a within-month shuffle repeated 2,000 times, the 95th percentile of the family's largest |t| is **4.32**. A bucket passes only if it also has the same sign in both halves of its sample.

**Options premium** (what options revenue is charged on) passes:

| Bucket | t | Family-wise p | First half | Second half |
|---|---|---|---|---|
| Days 11–15, +12% | 5.41 | 0.004 | +13% | +11% |
| Session before crude options expiry, +17% | 4.74 | 0.017 | +16% | +17% |
| Session after crude options expiry, −15% | −4.77 | 0.015 | −13% | −17% |

**Options notional** (2022–26, 59 months) passes on 27 buckets, all with the same shape. Volume builds from about 5 sessions before crude options expiry and peaks the session before, at +87% over the median session. It drops to −20% the session after. Days 1–5 run −24% and the first two sessions of the month about −27%.

**Revenue** shows the same shape (E−1 +11%, E+1 −12% in log terms, t ≈ 3–3.8). It does **not** clear the family-wise line (best p = 0.19), because it only has 27 months; options premium carries the signal. The signs agree in both halves: E+1 is −12.3% in each half. That is why the page shows revenue, with 95% ranges, and does not call it significant.

**Futures notional** has no bucket that passes (|t| ≤ 3.6, p ≥ 0.25). Futures volume is close to flat through the month.

**Not artefacts of other expiries.** The natural-gas "peaks" (6–9 sessions before natgas expiry) fall on the crude options expiry, about 6 sessions earlier, so they are its shadow. Week-of-month W2 (days 8–14) is the same effect.

## Per commodity (descriptive, options notional around each one's own options expiry)

Every options book shows the same expiry cycle: notional climbs into the expiry, then falls by 40–60% the session after.

| Options | 1 before | Expiry day | 1 after |
|---|---|---|---|
| Crude oil | +190% | +240% | −49% |
| Natural gas | +207% | +239% | −42% |
| Gold | +434% | +1,022% | −39% |
| Silver | +439% | +1,526% | −60% |

These are notional figures. Expiring options are cheap, so notional overstates the spike compared with premium, which is what revenue follows.

## Checks

- **Self-test on patternless data:** 1 run in 20 passed anything, which is the expected 5% (`--selftest`).
- **Robustness:** with a centred 21-session median instead of the calendar-month median, the shape is unchanged. Days 11–15 are +13%, E−1 +17%, E+1 −8%.
- **Reproducibility:** re-running from `--cache` gives byte-identical output.
- **Hand check, October 2026:**

  | Session | Revenue | Ratio to month median |
  |---|---|---|
  | 14 Oct | ₹15.28 Cr | 1.351 |
  | 15 Oct, expiry | ₹16.25 Cr | 1.437 |
  | 16 Oct | ₹10.05 Cr | 0.889 |
  | 19 Oct | ₹8.75 Cr | 0.774 |

  `lib.month_profile` gives the same to 4 decimals.
- **Expiry dates:** taken from MCX's Bhavcopy, one FUTCOM and one OPTFUT report per month. They are stored as `lib/calendar.CRUDE_OPTIONS_EXPIRIES` and match the Bhavcopy list exactly.

## Side finding: the crude expiry rule in `lib/mcx_config.py` is wrong a third of the time

`_get_mcx_crude_expiry` assumes "the 19th, or the trading day before". MCX's actual CRUDEOIL futures expiry differs in **24 of 70 months**, 2022–2028. Examples: 21 Mar 2022, 16 Jun 2023, 16 Jan 2026, 20 Jul 2026. The live projection's EXPIRY, MEDIUM and HIGH day types come from that rule, so some sessions get the wrong day type. Fixing that changes `proj_total_rev`, so it is a separate change (see the PR).

## Caveats

- **Short revenue history.** True revenue and options premium start in Sep 2024, because the 2022 – Aug 2024 backfill rows have no premium. That gives 27 months. The 2022–26 notional series has 59.
- **Normalisation.** A month's average session is pulled up by spikes. The page uses the average so that the bars net out; the study uses the median, which is robust to spikes.
- **2022–23 sessions.** Ordinary sessions in these years come from a rule (weekday, not a US holiday, not under 0.4× the month's median). No MCX holiday calendar for those years is in the repo. Only 2 Jan 2023 fell under the 0.4× floor.
