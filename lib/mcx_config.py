"""
MCX Revenue Model — Shared Configuration (F-02, F-22)
Single source of truth for all fee rates, day classifications, volume curves,
and projection logic. Imported by all API endpoints.
"""
import os, math, time as _time
from datetime import datetime, timedelta
from collections import defaultdict

from lib.supabase import _load_project_env  # noqa: F401  (loads .env.local keys on import)



# ─── FEE SCHEDULE (SEBI Oct 2024 flat rate) ──────────────────────────────────
FUTURES_RATE = 210.0        # ₹ per crore, both sides
OPTIONS_RATE = 4180.0       # ₹ per crore of premium, both sides
NONTX_DAILY  = float(os.environ.get("MCX_NONTX_DAILY", "0.00"))  # removed from daily predictor
TRADING_DAYS = int(os.environ.get("MCX_TRADING_DAYS", "256"))      # FY27 MCX sessions: 261 weekdays − 5 full closures (FY28: 258, the workbook's count). Annualises daily revenue for valuation and the Annualized KPI.

# ─── Supabase ────────────────────────────────────────────────────────────────
# The REST client, keys and pagination live in lib/supabase.py. Re-exported
# here because ~40 modules import them from lib.mcx_config.
from lib.supabase import (  # noqa: E402,F401
    SUPABASE_URL, SUPABASE_ANON_KEY, SUPABASE_SERVICE_KEY, SUPABASE_WRITE_KEY,
    SUPABASE_WRITE_ROLE, _LEGACY_ANON_KEY, _is_jwt, supabase_key_kind, supabase_headers,
    _supabase_request, supabase_read, PAGINATION_KEYS, paginated_order,
    supabase_read_all, supabase_upsert, upsert_batches, fetch_all,
)

# ─── Commodity normalization ─────────────────────────────────────────────────
# Groups MCX mini/micro/petal variants under their parent commodity so all
# downstream stats (revenue dashboard, signals z-scores, OI) reflect the
# *complex* rather than fragmenting silver/gold across multiple symbols.
COMMODITY_MAP = {
    "CRUDEOILM": "CRUDEOIL", "NATGASMINI": "NATURALGAS",
    "GOLDM": "GOLD", "GOLDGUINEA": "GOLD", "GOLDPETAL": "GOLD", "GOLDTEN": "GOLD",
    "SILVERM": "SILVER", "SILVERMIC": "SILVER",
    "LEADMINI": "LEAD", "ZINCMINI": "ZINC", "ALUMINI": "ALUMINIUM",
    "ELECDMBL": "NATURALGAS",  # Electric daily bilateral — group under energy
}


def consolidate_commodity(sym: str) -> str:
    """Return the parent commodity for a mini/micro/petal variant (else sym)."""
    return COMMODITY_MAP.get(sym, sym)


# MCX commodity_head taxonomy (used as fallback when upstream data lacks it,
# e.g. live-OI rows from Dhan that don't carry the segment field).
COMMODITY_HEAD = {
    # Bullion
    "SILVER": "BULLION", "SILVERM": "BULLION", "SILVERMIC": "BULLION",
    "GOLD": "BULLION", "GOLDM": "BULLION", "GOLDGUINEA": "BULLION",
    "GOLDPETAL": "BULLION", "GOLDTEN": "BULLION",
    # Energy
    "CRUDEOIL": "ENERGY", "CRUDEOILM": "ENERGY",
    "NATURALGAS": "ENERGY", "NATGASMINI": "ENERGY", "ELECDMBL": "ENERGY",
    # Base metals
    "COPPER": "BASE METALS",
    "ZINC": "BASE METALS", "ZINCMINI": "BASE METALS",
    "ALUMINIUM": "BASE METALS", "ALUMINI": "BASE METALS",
    "LEAD": "BASE METALS", "LEADMINI": "BASE METALS",
    "NICKEL": "BASE METALS",
    # Agri
    "COTTON": "AGRI COMMODITIES", "COTTONOIL": "AGRI COMMODITIES",
    "KAPAS": "AGRI COMMODITIES", "MENTHAOIL": "AGRI COMMODITIES",
    "CARDAMOM": "AGRI COMMODITIES",
    # Index
    "MCXBULLDEX": "INDEX", "MCXMETLDEX": "INDEX",
}


# ─── CORS (F-13: restricted to deployment domains) ───────────────────────────
ALLOWED_ORIGINS = os.environ.get(
    "ALLOWED_ORIGINS",
    "https://mcx-vercel.vercel.app,http://localhost:8765,http://localhost:3000"
).split(",")

# ─── RANGE CHIPS (30D / 60D / Q / 1Y / 2Y / Max) ─────────────────────────────
# Trading days behind each range chip; mirrors RANGE_TRADING_DAYS in
# assets/js/core.js. Max = every row. Endpoints that cannot serve all history
# use BOUNDED_RANGE_DAYS, so ?range=Max falls back to DEFAULT_RANGE there.
RANGE_DAYS = {"30D": 30, "60D": 60, "Q": 63, "1Y": 252, "2Y": 504, "Max": None}
BOUNDED_RANGE_DAYS = {k: v for k, v in RANGE_DAYS.items() if v is not None}
DEFAULT_RANGE = "60D"

# mcx_daily_revenue.source values whose row is the final figure for its day:
# the relay's end-of-day capture and MCX's historical report. A row for today
# counts as a finished session only with one of these and after the close.
FINAL_ROW_SOURCES = {"mcx_relay_eod", "mcx_historical"}

# ─── Calendar ────────────────────────────────────────────────────────────────
# Session hours, holidays, part-day and special sessions, now_ist and the
# FY / quarter labels live in lib/calendar.py; re-exported for existing importers.
from lib.calendar import (  # noqa: E402,F401
    SESSION_START, SESSION_END_US_DST, SESSION_END_US_STD, SESSION_END_OVERRIDES,
    _as_date, _nth_sunday, us_on_standard_time, session_end, session_total, fmt_ist_minutes,
    us_market_holidays, is_us_market_holiday, is_us_holiday_session, US_HOLIDAY_REVENUE_WEIGHT,
    MCX_HOLIDAYS, MCX_MORNING_CLOSE, MCX_EVENING_CLOSE, MCX_SPECIAL_SESSIONS,
    MCX_CALENDAR_YEARS, CALENDAR_LEAD_DAYS, calendar_status,
    MCX_HOLIDAYS_2026, MCX_MORNING_CLOSE_2026, MCX_EVENING_CLOSE_2026,
    EVENING_SESSION_START, SESSION_FULL, SESSION_EVENING_ONLY, SESSION_MORNING_ONLY,
    SESSION_CLOSED, session_shape, PART_DAY_REVENUE_WEIGHT, session_weight, is_full_session,
    is_ordinary_session, CRUDE_FUTURES_EXPIRIES, crude_futures_expiry, BULLION_OPTIONS_EXPIRIES,
    session_clock,
    traded_minutes, now_ist, is_trading_day, has_session, is_market_open,
    fy_label, fy_start, quarter_label, quarter_start, prev_quarter, yoy_quarter,
)

# ─── INTRADAY VOLUME CURVE (calibrated MCX energy-heavy session) ─────────────
# MCX evening session (17:00–close) = ~67% of daily turnover.
# Weights sum to 1.0 exactly. The last bucket runs from 22:00 to the day's
# close, so it is 90 min in summer and 115 min in winter.
_BUCKETS_BEFORE_LATE = [
    ( 540,  630, 0.06),   # 09:00–10:30  Opening + metals
    ( 630,  750, 0.10),   # 10:30–12:30  Mid-morning
    ( 750,  900, 0.07),   # 12:30–15:00  Post-lunch lull
    ( 900, 1020, 0.10),   # 15:00–17:00  Pre-evening
    (1020, 1170, 0.18),   # 17:00–19:30  Europe open
    (1170, 1320, 0.34),   # 19:30–22:00  ★ PRIME: NYMEX open
]
LATE_BUCKET_START = 1320  # 22:00
_LATE_WEIGHT = 0.15       # 22:00–23:30 in a summer session
# Share of a winter day's turnover traded 23:30–23:55. The static curve gives
# it to the late bucket and scales the rest down so the weights still sum to 1.
# Measured on the six full winter days with relay snapshots (23 Feb – 6 Mar
# 2026): the 23:30 cumulative was 3.3–7.4% (median 4.0%) short of MCX's
# full-day historical report. The adaptive curve replaces this once enough
# 23:55 days have snapshots.
WINTER_EXTENSION_SHARE = 0.04


def intraday_buckets(d=None):
    """[(start_min, end_min, weight), ...] for trading date d. Seven buckets."""
    end = session_end(d)
    if end == SESSION_END_US_DST:
        return _BUCKETS_BEFORE_LATE + [(LATE_BUCKET_START, end, _LATE_WEIGHT)]
    # Winter (or an override): the extension's share goes to the late bucket.
    ext = WINTER_EXTENSION_SHARE if end > SESSION_END_US_DST else 0.0
    scale = 1.0 - ext
    return ([(s, e, w * scale) for s, e, w in _BUCKETS_BEFORE_LATE]
            + [(LATE_BUCKET_START, end, _LATE_WEIGHT * scale + ext)])


def bucket_labels(d=None):
    """['09:00–10:30', ..., '22:00–23:55'] for trading date d."""
    return [f"{fmt_ist_minutes(s)}–{fmt_ist_minutes(e)}" for s, e, _ in intraday_buckets(d)]

# ─── DAY-TYPE CLASSIFICATION (F-21: algorithmic + manual overrides) ──────────
# Volume multipliers. Each scales the trailing-mean prior and, fading to 1 at the
# close, the curve projection (_multiplier_from_curve), so the right value is
# the one that projects the day best, which need not be the day's level.
# research/calibrate_day_types.py, re-run 7 Dec 2026 over 553 days
# (Oct 2024 - Nov 2026), revenue / the month's LOW mean:
#   LOW    n=463  1.000 (baseline)
#   MEDIUM n=40   1.044 (95% CI 0.975-1.112)
#   HIGH   n=26   1.108 (0.981-1.234); Jan-Jul 2026 1.15 (17 days), Aug-Nov 1.02 (9)
#   EXPIRY n=9    0.906 (0.795-1.017); 7 of 9 below their LOW neighbours
# Point-in-time replay of the live projection since Feb 2026, total-revenue MAE
# at 10 / 25 / 40 / 55 / 70 / 85% of the session (every HIGH or EXPIRY day with
# snapshots at that point):
#   HIGH (22 days): 1.15 -> 1.11 gives 10.8 / 11.5 / 12.0 / 9.7 / 6.0 / 3.3 ->
#     9.1 / 11.3 / 11.1 / 9.1 / 5.9 / 3.0, median error +8 / +1 / +3 / +2 / +1
#     / +3% -> +5 / -2 / 0 / 0 / 0 / +2%; better in Aug-Dec at every point, in
#     Feb-Jul at four of six. Applied to the prior only, 25-55% ran 4-8% low:
#     an event day's extra volume comes later in the day, so the curve needs it
#     too. 1.11 applied; re-run by mid-2027, as the effect is fading.
#   EXPIRY (8 days): median error -7 / -13 / -6% at 25 / 40 / 55% with 1.00,
#     but single days run from -44% (17 Apr) to +23% (17 Jul) at 25%: day-level
#     surprises, not a shared shape. 0.906 made MAE worse (+0.3 to +1.5); 0.906
#     on the prior alone was neutral. Held at 1.00.
#     An evening-heavier expiry curve (us_holiday_curve's rule, factor > 1) was
#     tested 8 Dec 2026 and not adopted. On the 6 expiry days with snapshots to
#     the close, the evening's pace against the morning's (vs each day's fitted
#     curve, both legs) was 1.02 / 1.20 / 1.73 / 0.73 / 0.98 / 1.01 (Mar, May,
#     Aug, Sep, Oct, Nov; geometric mean 1.07). Fitted leaving each day out,
#     it raised MAE at every point (+0.1 to +2.1); fitted on earlier days only,
#     also worse; fixed 1.1 / 1.2 / 1.3 helped nowhere consistently.
#   MEDIUM (31 days): 1.02 -> 1.00 gives 12.2 / 13.2 / 13.8 / 13.0 / 5.3 / 3.9
#     -> 12.4 / 13.1 / 13.6 / 12.8 / 5.2 / 3.8 (each within about 1 se), median
#     error -2 / 0 / 0 / 0 / +2 / +2% -> -4 / -2 / -1 / -1 / +1 / +1%; 1.044
#     was worse than both. The type stays for the label and calc_uncertainty.
# Those figures used the 19th-or-before rule for the CrudeOil expiry, which put
# the HIGH / MEDIUM / EXPIRY days a session or two off in 6 of the 12 months of
# 2026. Re-fitted 9 Dec 2026 on MCX's dates (lib.calendar.CRUDE_FUTURES_EXPIRIES;
# HIGH's CrudeOil day is then the options expiry). Level, same window:
#   LOW    n=465  1.000
#   MEDIUM n=39   1.004 (0.938-1.070)
#   HIGH   n=29   1.145 (1.036-1.253)
#   EXPIRY n=11   0.894 (0.812-0.976)
# Point-in-time replay (each day sees only the snapshots and finals before it),
# Feb-Dec 2026, total-revenue MAE / median error at 10 / 25 / 40 / 55 / 70 / 85%:
#   EXPIRY (9 days): 1.00 gives 19.2 / 12.7 / 9.4 / 9.6 / 5.7 / 2.7, median
#     +13 / +9 / +3 / +3 / +4 / +2.5%; 0.92 gives 13.8 / 10.1 / 8.8 / 8.8 / 4.4
#     / 2.0, median +4.5 / +1.6 / -2.4 / -0.8 / +1.5 / +1.2% (MAE -5.4 +- 2.3,
#     -2.6 +- 2.1, then -0.6 to -1.3). 0.894 has the lowest MAE at 10 and 25%
#     and runs -4% at 40%; best on Feb-Jul (5 days) was 0.85-0.89, and 0.92
#     scored on Aug-Nov (4 days) gave -5.0 / -1.0 / +0.6 / -0.5 / +0.2 / 0.0
#     against 1.00. 0.92 applied, shrunk toward 1 for the small sample.
#   HIGH (23 days): 1.11 still best or tied. 1.08 is within 0.3 points
#     everywhere (better at 85%, -0.29 +- 0.10, worse at 25%); 1.145, the level,
#     is worse at every point (+0.2 to +0.8). Median error with 1.11: +0.3 /
#     -1.0 / -0.2 / -0.4 / +0.1 / +2.5%. Held at 1.11.
#   MEDIUM (30 days, then including the session after the options expiry):
#     ran +4 / +3% at 40 / 55% (Aug-Nov +9%). That came from two kinds of day
#     with opposite levels, so the session after the options expiry became
#     its own type, AFTER_OPT_EXPIRY (CrudeOil futures expiry T-1):
#   AFTER_OPT_EXPIRY: level n=9 0.839 (0.732-0.946); against its month's median
#     ordinary session 0.85 (log se 0.045, 10 of 11 below 1), as PR #113 found
#     over 2022-26 (-15%). Replay (6 days with snapshots, 7 in all): 1.00 gave
#     median +7.5 / +15 / +9 / +9 / +5% at 10-70%; 0.92 cuts MAE by 3.6 +- 2.8 /
#     3.9 +- 2.8 / 3.1 +- 2.1 / 1.2 +- 2.2 / 0.2 / 0.1 (0.88 about the same, 0.84
#     worse at 10%). 0.92 applied, shrunk toward 1 for the small sample.
#   MEDIUM without it (NatGas expiry, CPI, NFP; 23 days): level n=30 1.053
#     (0.982-1.125). No multiplier helps: 1.05 is +0.9 / +1.2 / +0.8 worse at
#     25 / 40 / 55% and 0.92 is +3.1 worse at 10%. Median error -4.7 / -0.6 /
#     +3.4 / +3.1% at 10-55% with mean within about 1 se of 0 and single days
#     at +-25%: day-level noise, not level. Held at 1.00.
# Only 2026 and later carry event labels at all (the calendar is built for
# 2026, this year and next), so 2024-25 count as LOW in the level figures.
#
# BULLION_EXPIRY (Dec 2026): a GOLD or SILVER options expiry (lib.calendar.
# GOLD_OPTIONS_EXPIRIES / SILVER_OPTIONS_EXPIRIES, from MCX's Bhavcopy) that
# would otherwise be LOW. These expire late in the month, and their expiry
# days grew: in Jun-Nov 2026 gold options revenue on its expiry day averaged
# Rs 7.82 Cr against Rs 1.78 Cr on an average session (Sep 2024-May 2026: 1.33
# vs 0.69), silver 4.93 vs 1.25 (1.40 vs 0.51). Point-in-time replay of
# project_full_day (research/bullion_expiry_replay.py: each day sees only the
# snapshots and finals before it), Feb-Nov 2026, the 10 such days with full
# snapshots, total-revenue MAE / median error at 10 / 25 / 40 / 55 / 70 / 85%:
#   as LOW (1.00): 25.0 / 18.4 / 14.5 / 13.8 / 12.1 / 5.2, median -26 / -21 /
#     -16 / -14 / -11 / 0% (the other 136 days: 12.7 / 12.7 / 11.7 / 11.2 /
#     6.8 / 3.8, median -1 / -1 / 0 / +1 / +1 / +1%).
#   1.10: 22.6 / 15.6 / 10.5 / 12.5 / 11.8 / 5.5, median -19 / -14 / -10 / -9
#     / -8 / +2%; MAE change per day -2.4 +- 2.6 / -2.8 +- 2.5 / -4.0 +- 1.6 /
#     -1.3 +- 1.5 / -0.2 +- 1.0 / +0.3 +- 0.6.
#   By half: Feb-Jul (5 days) ran -6 to -12% before 70% and 1.05 scored best
#     (1.10 is +0.9 / +1.0 worse at 10 / 25%); Aug-Nov (5 days) ran -15 to
#     -32% and every value up to 1.20 helped (1.10: 32.5 / 22.5 / 15.3 / 15.2
#     / 16.7 / 7.4 -> 26.1 / 15.8 / 9.1 / 13.0 / 15.4 / 7.2).
#   1.20 on the options leg alone was about the same as 1.10 on both legs; an
#     evening-heavier curve (us_holiday_curve's rule, factor 1.2-1.6) was no
#     better and ran +8 to +17% high at 55% in Feb-Jul.
# 1.10 applied, shrunk toward 1 for the small sample; it still leaves these
# days 8-19% low before 85%. Re-run as expiry days accumulate. A day already
# HIGH / EXPIRY / AFTER_OPT_EXPIRY / US_HOLIDAY keeps that type; MEDIUM kept it
# too until 23 Dec 2026 (next note). Of the 19 gold / silver expiry dates in
# Feb-Nov 2026, 3 were HIGH and 3 MEDIUM; 10 of the other 13 had snapshots
# through the session.
#
# 23 Dec 2026: the 2026 macro dates corrected (_MACRO_EVENTS_BY_YEAR; the figures
# above used the old ones) and everything re-fitted. Every multiplier is unchanged.
# Level, 569 days (Oct 2024 - 22 Dec 2026), old dates -> corrected:
#   HIGH   n=31 1.153 -> n=30 1.112 (95% CI 1.017-1.206); Jan-Jul 2026 1.13, Aug-Dec 1.09
#   MEDIUM n=31 1.071 -> n=24 0.976 (0.901-1.051)
#   EXPIRY n=12 0.894 -> 0.880 (0.797-0.962)
#   AFTER_OPT_EXPIRY n=10 0.851 -> 0.832 (0.740-0.925)
#   BULLION_EXPIRY n=36 1.038 -> n=39 1.042 (0.955-1.128); LOW n=439
# Point-in-time replay (research/macro_dates_replay.py), 22 corrected HIGH days,
# total-revenue MAE averaged over 10 / 25 / 40 / 55 / 70 / 85% of the session:
#   1.00 8.87, 1.05 7.69, 1.08 7.35, 1.11 7.27, 1.15 7.59, 1.20 8.45. 1.08 and 1.11
#   are within 1 se nearly everywhere (1.08 better in Aug-Dec by 0.04, 1.11 in
#   Feb-Jul by 0.26). Held at 1.11. The four replayed days that stopped being HIGH
#   scored 7.66 with 1.00 and 11.33 with 1.11.
# BULLION_EXPIRY now outranks MEDIUM: seven of the corrected NatGas expiries would
# otherwise have lost its 1.10 (28 Dec 2026 among them). On the three such days with
# usable snapshots 1.00 scored 12.4 and 1.11 9.2: few days, but the same way as above.
#
# US_HOLIDAY (Dec 2026): a full or evening-only MCX session on a day the NYSE is
# shut (lib.calendar.us_market_holidays: MLK, Presidents', Memorial, Juneteenth,
# July 4, Labor Day, Thanksgiving). COMEX / NYMEX are shut or halt early, so the
# evening is thin. On the 15 such days Oct 2024 - Nov 2026, revenue / the mean
# of the ten full sessions either side: mean 0.71, median 0.63, range 0.49-1.19,
# 14 of 15 below 1 (95% CI of the mean 0.60-0.82); 0.70 applied
# (US_HOLIDAY_REVENUE_WEIGHT, lib.calendar, which also weights the quarter's
# remaining US holidays in api/quarterly.py). It scales the trailing-mean
# prior. The intraday curve carries the rest: on the three with full relay
# snapshots (19 Jun, 3 Jul, 26 Nov 2026), against the day's fitted
# curve, the evening buckets traded at 0.56 / 0.54 / 0.45x the morning's pace
# (futures and options alike; 0.42-0.63 a day and leg, mean 0.52), so
# us_holiday_curve() takes US_HOLIDAY_EVENING_FACTOR (0.55, trimmed toward 1)
# of each evening bucket and renormalises, and the curve projection is not
# scaled by the day multiplier as well. Replayed point-in-time over the four
# with snapshots since March (19 Jun, 3 Jul, 7 Sep from 25% of the session,
# 26 Nov; 25 May has none), mean error at 25 / 40 / 55 / 70 / 85% of the
# session went from +30 / +34 / +34 / +15 / +8% to -7 / -4 / -4 / -2 / +2%
# (MAE 13 / 9 / 4 / 3 / 3%); the other 180 days are unchanged. 7 Sep, the
# one day not used for the evening factor, now runs low (-19 to -8% up to 70%).
# US holidays are also left out of what the projection learns from, the
# adaptive curve and the trailing prior (lib.calendar.is_ordinary_session).
# Replayed on the 180 other days since March: mean error at 25 / 40 / 55% went
# from -3.8 / -3.2 / -2.0% to -2.9 / -2.3 / -1.3%, MAE from 13.6 / 12.4 / 10.9%
# to 13.7 / 12.6 / 11.1% (+0.1 to +0.25 points, ~1-2 se); the curve does
# nearly all of both, the prior alone is neutral. The late over-projection
# (median +2% at 85%) came from the shape inside the 17:00-22:00 buckets, not
# the last bucket; BUCKET_SHAPE fixes most of it.
DAY_MULTIPLIER = {"HIGH": 1.11, "MEDIUM": 1.00, "EXPIRY": 0.92, "AFTER_OPT_EXPIRY": 0.92, "LOW": 1.00,
                  "BULLION_EXPIRY": 1.10, "US_HOLIDAY": US_HOLIDAY_REVENUE_WEIGHT}   # 0.70, lib.calendar
US_HOLIDAY_EVENING_FACTOR = 0.55
DAY_DESCRIPTION = {
    "HIGH":   "High-event — major macro (RBI/FOMC/Budget/GDP) or CrudeOil options expiry. Observed +11% vs baseline (n=30); 1.11x applied, which projected best.",
    "MEDIUM": "Medium — NatGas expiry · CPI · NFP. Observed -2% (n=24, not significant); held at 1.0x, as 1.05x projected worse.",
    "AFTER_OPT_EXPIRY": "First session after the CrudeOil options expiry, usually about 15% below an ordinary day. Observed -17% vs baseline (n=10); 0.92x applied.",
    "EXPIRY": "CrudeOil futures expiry, usually about 10% below an ordinary day. Observed -12% vs baseline (n=12); 0.92x applied.",
    "BULLION_EXPIRY": "Gold or silver options expiry, when their options revenue runs about 4x a normal session's. The projection ran 14-26% low until mid-session on these days (n=10); 1.10x applied.",
    "LOW":    "No scheduled catalyst — baseline (n=439).",
    "US_HOLIDAY": "COMEX / NYMEX shut or closing early for a US market holiday, so the evening session runs thin. Observed -29% vs nearby days (n=15); 0.70x applied, evening buckets at 0.55x.",
}

# ─── EXPIRY CALENDAR (F-21) ──────────────────────────────────────────────────
# A month missing from lib.calendar.CRUDE_FUTURES_EXPIRIES falls back to the
# old rule; the fallback is reported on stderr once the rule's date is within
# this many days (MCX lists monthly contracts ~6 months ahead, so a month this
# close that is still missing means the list was not extended).
CRUDE_EXPIRY_WARN_DAYS = 90
CRUDE_EXPIRY_FALLBACKS = set()   # (year, month) that used the rule in this process


def _crude_expiry_rule(year: int, month: int) -> datetime:
    """The old approximation: the 19th, or the trading day before. Wrong in 24
    of 70 months, 2022-2028; used only for months MCX has not listed yet."""
    d = datetime(year, month, 19)
    ds = d.strftime("%Y-%m-%d")
    while d.weekday() >= 5 or ds in MCX_HOLIDAYS_2026:
        d -= timedelta(days=1)
        ds = d.strftime("%Y-%m-%d")
    return d


def _get_mcx_crude_expiry(year: int, month: int, today=None) -> datetime:
    """MCX CrudeOil futures expiry for the contract month: MCX's own date from
    CRUDE_FUTURES_EXPIRIES, else the rule (with a warning when it is near)."""
    listed = crude_futures_expiry(year, month)
    if listed:
        return datetime.strptime(listed, "%Y-%m-%d")
    d = _crude_expiry_rule(year, month)
    if (year, month) not in CRUDE_EXPIRY_FALLBACKS:
        CRUDE_EXPIRY_FALLBACKS.add((year, month))
        today = today or now_ist().date()
        if (d.date() - today).days <= CRUDE_EXPIRY_WARN_DAYS:
            import sys as _sys
            print(f"⚠ CRUDEOIL futures expiry for {year}-{month:02d} is not in "
                  f"lib.calendar.CRUDE_FUTURES_EXPIRIES: using the 19th-or-before rule "
                  f"({d:%Y-%m-%d}), which missed 24 of 70 months. Add MCX's date from the "
                  f"Bhavcopy (CRUDEOIL FUTCOM ExpiryDate).", file=_sys.stderr)
    return d

def _get_trading_day_before(d: datetime, n: int = 1) -> datetime:
    """Get the nth trading day before date d."""
    count = 0
    cur = d - timedelta(days=1)
    while count < n:
        ds = cur.strftime("%Y-%m-%d")
        if cur.weekday() < 5 and ds not in MCX_HOLIDAYS_2026:
            count += 1
            if count == n:
                return cur
        cur -= timedelta(days=1)
    return cur

# Macro / scheduled-event dates that can't be derived algorithmically (central-bank
# decisions, data releases, NatGas expiry). Listed per year — add a new year's entry
# when its schedule is published. Years absent here get no macro HIGH/MEDIUM tags
# (those days fall back to LOW), but the CrudeOil expiry cycle still applies.
_MACRO_EVENTS_BY_YEAR = {
    # Corrected 23 Dec 2026 against the official calendars: 11 of the 12 NatGas
    # expiries ("4th Friday or nearby") and 12 other dates were wrong, 3 were missing.
    2026: {
        # MCXCCL's daily margin file (mcx_margin_daily.expiry) from March; Jan and
        # Feb from broker contract lists, Feb also MCXCCL's due-date-rate circular
        "natgas": ["2026-01-27", "2026-02-24", "2026-03-26", "2026-04-27",
                   "2026-05-26", "2026-06-25", "2026-07-28", "2026-08-26",
                   "2026-09-25", "2026-10-27", "2026-11-24", "2026-12-28"],
        # The Fed's calendar: the decision day, US date
        "fomc":   ["2026-01-28", "2026-03-18", "2026-04-29", "2026-06-17",
                   "2026-07-29", "2026-09-16", "2026-10-28", "2026-12-09"],
        "rbi":    ["2026-02-06", "2026-04-08", "2026-06-05", "2026-08-05",
                   "2026-10-07", "2026-12-04"],
        "budget": ["2026-02-02"],   # presented Sun 1 Feb (a special session): the next full one
        "gdp":    ["2026-02-27", "2026-06-05", "2026-08-31", "2026-11-30"],
        "cpi":    ["2026-01-12", "2026-02-12", "2026-03-12", "2026-04-13",
                   "2026-05-12", "2026-06-12", "2026-07-13", "2026-08-12",
                   "2026-09-14", "2026-10-12", "2026-11-12", "2026-12-14"],
        # US jobs report, BLS schedule. Left out: 3 Apr and 2 Oct, MCX holidays
        "nfp":    ["2026-01-09", "2026-02-11", "2026-03-06", "2026-05-08",
                   "2026-06-05", "2026-07-02", "2026-08-07", "2026-09-04",
                   "2026-11-06", "2026-12-04"],
    },
    # As published on 23 Dec 2026. Still to come: RBI's and MoSPI's FY28 calendars
    # (about March 2027), for rbi / gdp / cpi from April, and natgas from June.
    2027: {
        # MCXCCL's daily margin file (mcx_margin_daily.expiry). 25 Jan and 25 Mar are
        # also silver options expiries, so they stay BULLION_EXPIRY.
        "natgas": ["2027-01-25", "2027-02-23", "2027-03-25", "2027-04-27", "2027-05-25"],
        # The Fed's calendar: the decision day, US date. Each is tentative until the
        # meeting before it.
        "fomc":   ["2027-01-27", "2027-03-17", "2027-04-28", "2027-06-09",
                   "2027-07-28", "2027-09-15", "2027-10-27", "2027-11-17"],
        "rbi":    ["2027-02-05"],
        "budget": ["2027-02-01"],   # the fixed date since 2017; not yet announced
        "gdp":    ["2027-02-26"],
        "cpi":    ["2027-01-12", "2027-02-12", "2027-03-12"],
        # US jobs report, BLS schedule
        "nfp":    ["2027-01-08", "2027-02-05", "2027-03-05", "2027-04-02",
                   "2027-05-07", "2027-06-04", "2027-07-02", "2027-08-06",
                   "2027-09-03", "2027-10-08", "2027-11-05", "2027-12-03"],
    },
}

def _build_event_calendar(year: int) -> tuple:
    """
    Generate HIGH/AFTER_OPT_EXPIRY/MEDIUM/EXPIRY events for a given year.
    CrudeOil futures expiry is MCX's listed date (the rule for a month not yet
    listed): EXPIRY on it, AFTER_OPT_EXPIRY the session before (the first after
    the CrudeOil options expiry), HIGH two before (the options expiry). Macro
    events come from _MACRO_EVENTS_BY_YEAR (empty for years not yet catalogued).
    Returns (high_set, medium_set, expiry_set, after_opt_set) of date strings.
    """
    high = set()
    medium = set()
    expiry = set()
    after_opt = set()

    for month in range(1, 13):
        # CrudeOil futures expiry cycle
        exp_date = _get_mcx_crude_expiry(year, month)
        expiry.add(exp_date.strftime("%Y-%m-%d"))
        after_opt.add(_get_trading_day_before(exp_date, 1).strftime("%Y-%m-%d"))
        high.add(_get_trading_day_before(exp_date, 2).strftime("%Y-%m-%d"))

    macro = _MACRO_EVENTS_BY_YEAR.get(year, {})
    for d in macro.get("natgas", []):
        medium.add(d)
    for d in macro.get("fomc", []):
        high.add(d)
    for d in macro.get("rbi", []):
        high.add(d)
    for d in macro.get("budget", []):
        high.add(d)
    for d in macro.get("gdp", []):
        high.add(d)
    for d in macro.get("cpi", []):
        if d not in high:
            medium.add(d)
    for d in macro.get("nfp", []):
        if d not in high:
            medium.add(d)

    # Precedence HIGH > AFTER_OPT_EXPIRY > MEDIUM > EXPIRY.
    after_opt -= high
    medium -= high | after_opt
    expiry -= high | after_opt | medium
    return high, medium, expiry, after_opt


def _current_ist_year() -> int:
    from datetime import timezone
    return (datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=5, minutes=30)).year


def _warn_if_calendar_stale() -> None:
    """Warn (at import) if the running year has no holiday data, so a year
    rollover doesn't silently turn holidays into normal trading days. This is
    only the stderr echo; calendar_status() is what the freshness scan,
    daily_verify, the relay heartbeat and the health endpoint act on."""
    st = calendar_status()
    if st["status"] != "OK":
        import sys as _sys
        print(f"⚠ MCX calendar {st['status']}: {st['message']} "
              f"Also add _MACRO_EVENTS_BY_YEAR[{st['year'] + (st['status'] == 'DUE')}].",
              file=_sys.stderr)


# Build event sets for 2026 (always) plus the current and next year, so the
# classifier keeps working across a year rollover. 2026 values are unchanged.
_HIGH_EVENTS, _MEDIUM_EVENTS, _EXPIRY_EVENTS, _AFTER_OPT_EVENTS = set(), set(), set(), set()
for _yr in sorted({2026, _current_ist_year(), _current_ist_year() + 1}):
    _h, _m, _e, _a = _build_event_calendar(_yr)
    _HIGH_EVENTS |= _h
    _MEDIUM_EVENTS |= _m
    _EXPIRY_EVENTS |= _e
    _AFTER_OPT_EVENTS |= _a
# First session whose live projections all came from the projection model now
# running. The Today page's likely range (lib.home_view.band_sessions) is measured
# only on sessions from here on once BAND_MIN_SESSIONS of them have closed; until
# then on the last 90 sessions of any model, and the page says which. mcx_snapshots
# carries no model version, so this is a date: move it to the first full session
# after any change that alters proj_total_rev (the relay starts at 08:55 and runs
# that day on the code it started with). Changes so far:
#   18-20 Nov 2026  curve only, no drift; front-loaded opening; heavy-morning shrink (#42, #44, #46)
#   8 Dec 2026      US holidays, within-bucket shape, day multipliers, geometric
#                   options curve (#97, merged 09:37 IST, so 9 Dec is the first full session)
#   9 Dec 2026      CRUDEOIL futures expiry from MCX's dates, not the 19th-or-before
#                   rule, for the HIGH / MEDIUM / EXPIRY day types (no live session's
#                   HIGH changes before 16 Jun 2027); EXPIRY multiplier 1.00 -> 0.92
#                   (first live: 18 Dec 2026); the session after the CrudeOil options
#                   expiry split from MEDIUM as AFTER_OPT_EXPIRY at 0.92 (17 Dec 2026)
#   10 Dec 2026     gold / silver options expiry days as BULLION_EXPIRY at 1.10
#                   (first live: 28 Dec 2026). Set to the first full session after
#                   the merge; move it if the merge is later than 10 Dec.
#   23 Dec 2026     2026 macro dates corrected, BULLION_EXPIRY above MEDIUM. No session
#                   from 11 Dec on changes multiplier, so the date stays.
PROJECTION_MODEL_SINCE = "2026-12-11"

_warn_if_calendar_stale()


def get_day_type(dt: datetime) -> str:
    """Classify a trading day: US_HOLIDAY, HIGH, AFTER_OPT_EXPIRY, EXPIRY,
    BULLION_EXPIRY, MEDIUM or LOW (a CrudeOil expiry on a MEDIUM date is MEDIUM)."""
    date_str = dt.strftime("%Y-%m-%d")
    # A US holiday thins the evening whatever else is scheduled (19 Jun 2026
    # was also a CrudeOil expiry); a morning-only session has no evening.
    if is_us_holiday_session(dt):
        return "US_HOLIDAY"
    if date_str in _HIGH_EVENTS:
        return "HIGH"
    if date_str in _AFTER_OPT_EVENTS:
        return "AFTER_OPT_EXPIRY"
    # Above MEDIUM: NatGas futures often expire with silver options, and MEDIUM
    # carries no multiplier while a gold / silver options expiry does.
    if date_str in BULLION_OPTIONS_EXPIRIES and date_str not in _EXPIRY_EVENTS:
        return "BULLION_EXPIRY"
    if date_str in _MEDIUM_EVENTS:
        return "MEDIUM"
    if date_str in _EXPIRY_EVENTS:
        return "EXPIRY"
    return "LOW"


# ─── SHARED FUNCTIONS ────────────────────────────────────────────────────────

# Shape of the opening bucket's first minutes (09:00-10:30): the share of its
# volume traded by fraction x of the bucket is x ** OPEN_BUCKET_ALPHA, not x.
# The open is a burst: on 54 days (Jun-Nov 2026) with a snapshot by 09:15, the
# median share of the bucket's volume done at 10 / 25 / 40 / 55 / 70 min was
# 0.25 / 0.46 / 0.62 / 0.75 / 0.88 for futures and 0.28 / 0.52 / 0.66 / 0.77 /
# 0.88 for options premium, against 0.11 / 0.28 / 0.44 / 0.61 / 0.78 if it
# traded evenly; x ** 0.55 fits both. Interpolating linearly put the curve's
# share at 10 min at less than half the real one, so the first hour's
# projections ran about 2x high (walk-forward median error +65% under 60 min,
# Jun-Nov 2026). Since Dec 2026 BUCKET_SHAPE gives the measured shape of every
# bucket; this exponent still bends the opening bucket's first segment (before
# its first knot, 18 min), which 15-minute snapshots can't resolve.
OPEN_BUCKET_ALPHA = 0.55

# Shape inside each bucket: the share of the bucket's volume traded by each
# fraction BUCKET_SHAPE_KNOTS of its span (linear between knots), per season
# (the session's close) and leg. Trading is not even inside a bucket: 19:30-
# 22:00 is front-loaded (the NYMEX open and US data at its start) and 17:00-
# 19:30 back-loaded (in winter US data lands at 19:00 IST), so interpolating
# linearly ran the projection +2-3% high through 19:00-22:00 and low through
# 17:00-19:00. The bucket shares themselves (the adaptive curve) are unbiased,
# within +-0.3 points of what traded. Measured by
# research/calibrate_bucket_shape.py (mean over ordinary sessions that ran to
# their close; knot sd 0.02-0.11 a day): 119 summer (23:30) sessions, Jan-Nov
# 2026, and only 11 winter (23:55) ones, Nov-Dec 2026 (earlier winter days'
# snapshots stop at 23:30) - re-run it once ~40 winter sessions exist (Feb
# 2027). Replayed point-in-time against linear interpolation: at 85% of the
# session (~21:30) the median error went from +2.1% to +1.5% and the MAE from
# 4.20% to 3.88% (-0.32 +- 0.08 points, 165 ordinary days, Feb-Dec 2026);
# fitted on Mar-Jul only and scored on Aug-Oct, +1.6% -> +0.3% and 4.18% ->
# 3.85%. 10-55% within +-0.04 points; 70% (~19:10, late in the back-loaded
# 17:00-19:30 bucket) +0.06 +- 0.05, its median +0.6% -> +1.2%. A season
# without a table falls back to the old rule.
BUCKET_SHAPE_KNOTS = (0.2, 0.4, 0.6, 0.8)
BUCKET_SHAPE = {
    SESSION_END_US_DST: {
        "fut": [
            (0.342, 0.553, 0.719, 0.87),
            (0.18, 0.404, 0.616, 0.815),
            (0.202, 0.401, 0.617, 0.812),
            (0.189, 0.389, 0.579, 0.78),
            (0.153, 0.337, 0.557, 0.771),
            (0.256, 0.481, 0.673, 0.846),
            (0.176, 0.342, 0.514, 0.704),
        ],
        "opt": [
            (0.373, 0.59, 0.743, 0.878),
            (0.169, 0.378, 0.589, 0.795),
            (0.184, 0.363, 0.579, 0.789),
            (0.128, 0.346, 0.556, 0.771),
            (0.159, 0.349, 0.563, 0.779),
            (0.22, 0.434, 0.633, 0.824),
            (0.204, 0.398, 0.591, 0.779),
        ],
    },
    SESSION_END_US_STD: {
        "fut": [
            (0.334, 0.559, 0.73, 0.866),
            (0.169, 0.436, 0.637, 0.808),
            (0.204, 0.387, 0.613, 0.824),
            (0.198, 0.421, 0.616, 0.793),
            (0.129, 0.295, 0.473, 0.697),
            (0.223, 0.454, 0.666, 0.838),
            (0.21, 0.422, 0.62, 0.794),
        ],
        "opt": [
            (0.372, 0.596, 0.752, 0.878),
            (0.161, 0.424, 0.639, 0.822),
            (0.182, 0.356, 0.569, 0.786),
            (0.137, 0.359, 0.588, 0.784),
            (0.136, 0.3, 0.481, 0.721),
            (0.218, 0.441, 0.644, 0.822),
            (0.251, 0.48, 0.674, 0.843),
        ],
    },
}


def bucket_shape(trading_date=None, leg=None):
    """Knots per bucket for trading_date's season: leg "fut" or "opt", or the
    mean of the two (None), or None when the season has no table."""
    close = session_end(trading_date)
    table = BUCKET_SHAPE.get(close) or BUCKET_SHAPE.get(
        SESSION_END_US_STD if close > SESSION_END_US_DST else SESSION_END_US_DST)
    if not table:
        return None
    if leg in table:
        return table[leg]
    return [tuple((a + b) / 2 for a, b in zip(f, o)) for f, o in zip(table["fut"], table["opt"])]


def _bucket_progress(i, x, shape=None):
    """Share of bucket i's volume traded by fraction x (0-1) of its span:
    through the bucket's knots (shape[i]), with the opening bucket's first
    segment bent by OPEN_BUCKET_ALPHA; without a shape, the old rule (x **
    OPEN_BUCKET_ALPHA for the opening bucket, linear for the rest)."""
    if shape is None:
        return x ** OPEN_BUCKET_ALPHA if i == 0 else x
    xs = (0.0,) + tuple(BUCKET_SHAPE_KNOTS) + (1.0,)
    ys = (0.0,) + tuple(shape[i]) + (1.0,)
    if i == 0 and x < xs[1]:
        return ys[1] * (x / xs[1]) ** OPEN_BUCKET_ALPHA
    for j in range(1, len(xs)):
        if x <= xs[j]:
            return ys[j - 1] + (ys[j] - ys[j - 1]) * (x - xs[j - 1]) / (xs[j] - xs[j - 1])
    return 1.0


def get_intraday_weight(elapsed_minutes: int, trading_date=None) -> float:
    """Return cumulative volume fraction completed at elapsed_minutes into session."""
    e = min(elapsed_minutes, session_total(trading_date))
    shape = bucket_shape(trading_date)
    cumulative = 0.0
    for i, (start, end, share) in enumerate(intraday_buckets(trading_date)):
        s  = start - SESSION_START
        en = end   - SESSION_START
        if e >= en:
            cumulative += share
        elif e > s:
            cumulative += share * _bucket_progress(i, (e - s) / (en - s), shape)
        else:
            break
    return min(cumulative, 1.0)


def get_intraday_weight_dynamic(elapsed_minutes: int, bucket_weights: list = None,
                                trading_date=None, leg=None) -> float:
    """Return cumulative volume fraction using custom bucket weights.
    If bucket_weights is None, falls back to the static intraday_buckets().
    bucket_weights should be a list of 7 floats summing to ~1.0; leg ("fut",
    "opt" or None for both) picks the within-bucket shape (BUCKET_SHAPE)."""
    if bucket_weights is None:
        return get_intraday_weight(elapsed_minutes, trading_date)
    e = min(elapsed_minutes, session_total(trading_date))
    shape = bucket_shape(trading_date, leg)
    cumulative = 0.0
    for i, (start, end, _) in enumerate(intraday_buckets(trading_date)):
        w = bucket_weights[i] if i < len(bucket_weights) else 0
        s = start - SESSION_START
        en = end - SESSION_START
        if e >= en:
            cumulative += w
        elif e > s:
            cumulative += w * _bucket_progress(i, (e - s) / (en - s), shape)
        else:
            break
    return min(cumulative, 1.0)


# ─── ADAPTIVE CURVE (EWMA) ──────────────────────────────────────────────────
# VWAP-style exponentially weighted moving average of intraday bucket weights.
# Halflife=10 trading days — adapts to regime shifts in ~5 days.
_adaptive_cache = {}   # keyed by session close (minutes since midnight IST)
ADAPTIVE_HALFLIFE = 10   # trading days
ADAPTIVE_MIN_DAYS = 3    # minimum clean days (MCX API data quality limits availability)
ADAPTIVE_TTL = 900       # cache for 15 min (aligned with relay cycle)


def _rolling_median_outlier(vols):
    """Detect non-monotonic outliers using rolling median of 3.
    Returns True if any value < 0.4 × rolling_median (window=3, centered)."""
    if len(vols) < 4:
        return False
    for j in range(1, len(vols) - 1):
        window = sorted([vols[j-1], vols[j], vols[j+1]])
        med = window[1]
        if med > 0 and vols[j] < 0.4 * med:
            return True
    return False


def _bucket_volumes(snaps, vol_fn=None, trading_date=None):
    """Compute (vol, completion) per bucket. Used for both Phase 2 (EWMA) and
    Phase 4 (regime drift). Only fully-completed buckets contribute meaningful
    shares — partial-bucket data can't be normalized without knowing the day's
    full total."""
    if vol_fn is None:
        def vol_fn(s):
            return (s.get("fut_notl_cr") or 0) + (s.get("opt_prem_cr") or 0)
    last_elapsed = max(s["elapsed_min"] for s in snaps)
    out = []
    prev_cum = 0.0
    for start, end, _share in intraday_buckets(trading_date):
        bucket_start = max(0, start - SESSION_START)
        bucket_end = end - SESSION_START
        bucket_width = bucket_end - bucket_start
        if last_elapsed <= bucket_start:
            out.append((0.0, 0.0))
            continue
        clip_end = min(bucket_end, last_elapsed)
        cum = _interpolate_vol_at(snaps, clip_end, vol_fn)
        bucket_vol = max(0.0, cum - prev_cum)
        completion = (clip_end - bucket_start) / bucket_width if bucket_width > 0 else 0.0
        out.append((bucket_vol, max(0.0, min(1.0, completion))))
        prev_cum = cum
    return out


def _interpolate_vol_at(snaps, target_elapsed, vol_fn=None):
    """Linear interpolation of cumulative volume at target_elapsed."""
    if vol_fn is None:
        def vol_fn(s):
            return (s.get("fut_notl_cr") or 0) + (s.get("opt_prem_cr") or 0)
    if not snaps or target_elapsed <= 0:
        return 0.0
    if target_elapsed <= snaps[0]["elapsed_min"]:
        return vol_fn(snaps[0]) * (target_elapsed / max(1, snaps[0]["elapsed_min"]))
    if target_elapsed >= snaps[-1]["elapsed_min"]:
        return vol_fn(snaps[-1])
    for i in range(1, len(snaps)):
        a, b = snaps[i - 1], snaps[i]
        if a["elapsed_min"] <= target_elapsed <= b["elapsed_min"]:
            span = b["elapsed_min"] - a["elapsed_min"]
            if span <= 0:
                return vol_fn(b)
            frac = (target_elapsed - a["elapsed_min"]) / span
            return vol_fn(a) + (vol_fn(b) - vol_fn(a)) * frac
    return vol_fn(snaps[-1])


# A day trains the intraday curves only if its last snapshot reached that
# day's own close (within ADAPTIVE_CLOSE_TOLERANCE_MIN). A partial day's shares
# can't be normalized without the full-day total: the volume after its last
# snapshot is missing, so the late bucket reads low and the early ones high.
# The old fixed floor (800 elapsed min) let in winter days whose relay stopped
# at 23:30, 870 of 895 min: 2-16 Nov 2026, when the relay Mac still ran code
# from before the 23:55 close. Those days lack 23:30-23:55 (~2.6% of the day),
# which put the winter late bucket at ~10.6% instead of ~13% and ran live
# winter projections ~2.6% low. The tolerance must stay under 25 min, the gap
# between the two closes, or a 23:30 cut-off would pass for a 23:55 day.
ADAPTIVE_CLOSE_TOLERANCE_MIN = 10


def reached_close(last_elapsed, trading_date) -> bool:
    """True if a day whose last snapshot is at last_elapsed minutes covers its
    whole session (23:30 or 23:55 close), so it can train the curves."""
    return last_elapsed >= session_total(trading_date) - ADAPTIVE_CLOSE_TOLERANCE_MIN


ADAPTIVE_LOOKBACK_DAYS = 60   # calendar days of snapshots the adaptive curve is fitted on

# How the options curve averages its days (_compute_adaptive_weights): the
# EWMA-weighted geometric mean of each day's cumulative share at the end of
# buckets 1-6, instead of the mean of the bucket shares (still used for the
# futures and combined curves). A few days trade far more options early, which
# lifts the mean cumulative share above a typical day's, so a typical day
# projected low in the daytime. Replay Apr-Dec 2026 (~145 days, the data each
# day had at the time, HIGH 1.11 / MEDIUM 1.00), median error at 10 / 25 / 40%
# of the session: options -1.1/-3.4/-4.2% -> +0.3/-1.3/-2.6%, total
# revenue -1.7/-2.3/-1.8% -> -1.4/-1.2/-0.7%. The cost: MAE does not improve
# (total -0.11 to +0.12 at 10-55%, within noise; options +0.30 +/- 0.17 at
# 10%) and is a little worse late, total +0.07 +/- 0.03 at 70% and +0.02 +/-
# 0.01 at 85%, where the median was already +0.6 / +1.1% (now +0.9 / +1.2%).
# The share that minimises |projection / actual - 1| is the share-weighted
# median, at or above the mean, so centring a typical day can't also lower
# MAE. Chosen on 8 Dec 2026 for a typical-day-accurate Today number over the
# smallest average miss (tasks/todo.md). "mean" restores the old curve.
OPTIONS_CURVE_AVERAGE = "geometric"


def trim_stale_open(snaps, vol_fn=None):
    """Drop stale opening snapshots: the MCX API can carry the prior day's
    cumulative into the first poll(s) of a session, so the first snapshot is
    larger than the next. A snapshot in the first 30 minutes whose successor is
    under half its volume is dropped (repeatedly), keeping at least 4.
    `snaps` must be sorted by elapsed_min; vol_fn defaults to fut + opt."""
    if vol_fn is None:
        def vol_fn(s):
            return (s.get("fut_notl_cr") or 0) + (s.get("opt_prem_cr") or 0)
    while len(snaps) > 4:
        v0, v1 = vol_fn(snaps[0]), vol_fn(snaps[1])
        if v0 > 0 and v1 < v0 * 0.5 and snaps[0]["elapsed_min"] < 30:
            snaps = snaps[1:]
        else:
            break
    return snaps


# The snapshots every adaptive curve is fitted on: one read per lookback window
# for ADAPTIVE_TTL, shared by the combined, futures and options curves of both
# seasons (six identical ~2,400-row reads per cold request before Phase 4;
# rows before today never change intraday). Keyed by the reader too, so a test
# that swaps supabase_read_all never sees another's rows.
_adaptive_rows_cache = {}


def _adaptive_snapshots(start_date, today_str):
    key = (start_date, today_str, supabase_read_all)
    hit = _adaptive_rows_cache.get(key)
    if hit and (_time.time() - hit["ts"]) < ADAPTIVE_TTL:
        return hit["rows"]
    rows = supabase_read_all(
        "mcx_snapshots",
        f"?select=trading_date,elapsed_min,fut_notl_cr,opt_prem_cr"
        f"&trading_date=gte.{start_date}&trading_date=lt.{today_str}"
        f"&order=trading_date.asc,elapsed_min.asc",
        max_rows=5000,
        newest_first=True,   # a cap drops the oldest days, never the latest
    )
    _adaptive_rows_cache.clear()          # one window at a time
    _adaptive_rows_cache[key] = {"rows": rows, "ts": _time.time()}
    return rows


def _ewma_curve(days, average="mean"):
    """Average (decay, day_shares) pairs into one 7-bucket curve summing to 1.

    "mean": the weighted mean of each bucket's share. "geometric": the
    weighted geometric mean of each day's cumulative share at the end of
    buckets 1-6 (the close is 1), differenced back into shares; it stays
    increasing because every day's cumulative share does, and by AM-GM it
    puts each bucket end at or below the mean curve's. Every day's cumulative
    shares must be > 0 for "geometric"."""
    total = sum(w for w, _ in days)
    if average == "geometric":
        cum = [math.exp(sum(w * math.log(sum(sh[:k + 1])) for w, sh in days) / total)
               for k in range(6)] + [1.0]
        return [cum[0]] + [cum[k] - cum[k - 1] for k in range(1, 7)]
    return [sum(w * sh[b] for w, sh in days) / total for b in range(7)]


def _compute_adaptive_weights(vol_fn=None, close_min=None, average="mean"):
    """Generic adaptive bucket-weight EWMA over recent ordinary sessions
    (lib.calendar.is_ordinary_session: no part days, special sessions or US
    market holidays, whose thin evening would flatten the curve).

    Returns list of 7 floats (sums to 1.0) or None if insufficient data.
    Caller can pass a vol_fn to compute Fut-only or Opt-only curves, and
    average="geometric" for the options curve (OPTIONS_CURVE_AVERAGE; a day
    with no volume by the end of the first bucket is skipped, as log(0) is
    undefined).

    Only days whose session closed at close_min (default: today's close) are
    used. A 23:30 day and a 23:55 day give the late bucket different shares, so
    mixing them would bias the curve for the first weeks after each switch;
    until ADAPTIVE_MIN_DAYS same-season days exist this returns None and the
    caller falls back to the static curve for that season.
    """
    if close_min is None:
        close_min = session_end()
    try:
        ist = now_ist()
        start_date = (ist - timedelta(days=ADAPTIVE_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
        today_str = ist.strftime("%Y-%m-%d")

        snapshots = _adaptive_snapshots(start_date, today_str)
        if not snapshots:
            return None

        by_date = defaultdict(list)
        for s in snapshots:
            if (s.get("elapsed_min") is not None and session_end(s["trading_date"]) == close_min
                    and is_ordinary_session(s["trading_date"])):
                by_date[s["trading_date"]].append(s)

        if vol_fn is None:
            def vol_fn(s):
                return (s.get("fut_notl_cr") or 0) + (s.get("opt_prem_cr") or 0)

        lam = math.log(2) / ADAPTIVE_HALFLIFE
        days = []   # (decay weight, the day's 7 bucket shares)

        sorted_dates = sorted(by_date.keys(), reverse=True)
        for age, dt_str in enumerate(sorted_dates):
            snaps = sorted(by_date[dt_str], key=lambda s: s["elapsed_min"])
            if len(snaps) < 4:
                continue
            # Only full sessions contribute to bucket-share EWMA
            if not reached_close(snaps[-1]["elapsed_min"], dt_str):
                continue
            snaps = trim_stale_open(snaps, vol_fn)
            # Rolling-median outlier detection — replaces the arbitrary 30% threshold
            vols = [vol_fn(s) for s in snaps]
            if _rolling_median_outlier(vols):
                continue

            buckets = _bucket_volumes(snaps, vol_fn, dt_str)
            day_total = sum(v for v, _ in buckets)
            if day_total <= 0:
                continue
            day_shares = [v / day_total for v, _ in buckets]
            if max(day_shares) > 0.50:
                continue
            if average == "geometric" and min(sum(day_shares[:k + 1]) for k in range(6)) <= 0:
                continue

            days.append((math.exp(-lam * age), day_shares))

        if len(days) < ADAPTIVE_MIN_DAYS:
            return None
        return _ewma_curve(days, average)
    except Exception:
        return None


def _other_season_close(close):
    """The other standard close (23:30 <-> 23:55), or None for an override close."""
    return {SESSION_END_US_DST: SESSION_END_US_STD,
            SESSION_END_US_STD: SESSION_END_US_DST}.get(close)


def season_transfer(weights, from_close, to_close):
    """Map a fitted 7-bucket curve from one season's close to the other's.

    The first six buckets cover the same clock times in both seasons; only the
    late bucket (22:00 to the close) differs, by 23:30-23:55, which carries
    WINTER_EXTENSION_SHARE of a winter day (the static curve's rule). Summer
    -> winter scales the six down and gives the extension to the late bucket;
    winter -> summer reverses it. Used for the first days after each switch,
    before ADAPTIVE_MIN_DAYS same-season days exist. Walk-forward on 2-17 Nov
    2026 (10-11 days, curve-only projection), median / MAE at 75% elapsed:
    static winter curve +11.5% / 12.6, summer curve moved to winter hours
    +1.4% / 8.2; at 50%: -6.4% / 9.3 vs -4.4% / 9.4."""
    if not weights or from_close == to_close:
        return weights
    ext = WINTER_EXTENSION_SHARE
    if from_close == SESSION_END_US_DST and to_close == SESSION_END_US_STD:
        return [w * (1 - ext) for w in weights[:-1]] + [weights[-1] * (1 - ext) + ext]
    if from_close == SESSION_END_US_STD and to_close == SESSION_END_US_DST:
        late = max(0.0, weights[-1] - ext)
        out = list(weights[:-1]) + [late]
        tot = sum(out)
        return [w / tot for w in out] if tot > 0 else None
    return None


def get_adaptive_bucket_weights(trading_date=None):
    """Return EWMA-weighted bucket weights from recent snapshots (combined Fut+Opt)
    for trading_date's season. Returns list of 7 floats summing to ~1.0, or None
    (falls back to static)."""
    close = session_end(trading_date)
    hit = _adaptive_cache.get(close)
    if hit and (_time.time() - hit["ts"]) < ADAPTIVE_TTL:
        return hit["weights"]
    result = _compute_adaptive_weights(vol_fn=None, close_min=close)
    other = _other_season_close(close)
    if result is None and other:
        result = season_transfer(_compute_adaptive_weights(vol_fn=None, close_min=other),
                                 other, close)
    _adaptive_cache[close] = {"weights": result, "ts": _time.time()}
    return result


# Cache for split (Fut, Opt) curves — Phase 3. Keyed by session close.
_adaptive_split_cache = {}


def get_adaptive_bucket_weights_split(trading_date=None):
    """Return (fut_weights, opt_weights) — separate EWMA curves for Fut and Opt
    (options averaged per OPTIONS_CURVE_AVERAGE). Each is a list of 7 floats
    summing to ~1.0, or None if insufficient data."""
    close = session_end(trading_date)
    hit = _adaptive_split_cache.get(close)
    if hit and (_time.time() - hit["ts"]) < ADAPTIVE_TTL:
        return hit["weights"]
    fut_w = _compute_adaptive_weights(vol_fn=lambda s: s.get("fut_notl_cr") or 0, close_min=close)
    opt_w = _compute_adaptive_weights(vol_fn=lambda s: s.get("opt_prem_cr") or 0, close_min=close,
                                      average=OPTIONS_CURVE_AVERAGE)
    result = (fut_w, opt_w) if (fut_w and opt_w) else None
    other = _other_season_close(close)
    if result is None and other:
        fut_o = _compute_adaptive_weights(vol_fn=lambda s: s.get("fut_notl_cr") or 0, close_min=other)
        opt_o = _compute_adaptive_weights(vol_fn=lambda s: s.get("opt_prem_cr") or 0, close_min=other,
                                          average=OPTIONS_CURVE_AVERAGE)
        if fut_o and opt_o:
            fut_t, opt_t = season_transfer(fut_o, other, close), season_transfer(opt_o, other, close)
            result = (fut_t, opt_t) if (fut_t and opt_t) else None
    _adaptive_split_cache[close] = {"weights": result, "ts": _time.time()}
    return result


def _interpolate_vol(snapshots, target_elapsed):
    """Interpolate cumulative volume (fut_notl + opt_prem) at target elapsed."""
    if not snapshots or target_elapsed <= 0:
        return 0.0
    def _vol(s):
        return (s.get("fut_notl_cr") or 0) + (s.get("opt_prem_cr") or 0)
    if target_elapsed <= snapshots[0]["elapsed_min"]:
        v0 = _vol(snapshots[0])
        em0 = snapshots[0]["elapsed_min"]
        return v0 * (target_elapsed / em0) if em0 > 0 else 0.0
    if target_elapsed >= snapshots[-1]["elapsed_min"]:
        return _vol(snapshots[-1])
    for i in range(len(snapshots) - 1):
        s1, s2 = snapshots[i], snapshots[i + 1]
        if s1["elapsed_min"] <= target_elapsed <= s2["elapsed_min"]:
            span = s2["elapsed_min"] - s1["elapsed_min"]
            if span == 0:
                return _vol(s1)
            frac = (target_elapsed - s1["elapsed_min"]) / span
            return _vol(s1) + frac * (_vol(s2) - _vol(s1))
    return _vol(snapshots[-1])


def _multiplier_from_curve(time_pct, hist_wt, day_type):
    """Projection multiplier at time_pct of the session: 1 / the curve's
    cumulative share, times the day-type prior faded by elapsed time.

    Until Nov 2026 this blended toward linear extrapolation (1 / time_pct,
    weight time_pct ** 1.5) and scaled the curve by a regime-drift ratio. The
    split curves are accurate (Sep-Oct 2026, 50% elapsed: futures 0.425 vs
    0.427 actual, options 0.246 vs 0.242), but options trade late, so the
    linear term pulled projections ~19% low at mid-session. The drift ratio
    compared today's partial-day bucket shares with full-day shares, so it
    sat above 1 almost every day and roughly cancelled the blend in summer;
    in winter, with no same-season curve, both were off and live projections
    ran ~20% low. Walk-forward MAE, new vs old (25% / 50% / 75% elapsed):
    35 summer days 16.1 / 12.2 / 6.4 vs 20.2 / 12.2 / 6.2; 10 winter days
    (with season_transfer) 15.5 / 9.4 / 8.2 vs 19.5 / 17.4 / 8.6.
    """
    if time_pct <= 0:
        return 1.0
    mult = (1.0 / hist_wt) if hist_wt > 0 else (1.0 / time_pct)
    # A US holiday's effect is in its reshaped curve (us_holiday_curve), so the
    # curve projection is not scaled again; its multiplier still scales the prior.
    raw_day_mult = 1.0 if day_type == "US_HOLIDAY" else DAY_MULTIPLIER.get(day_type, 1.0)
    effective_day_mult = 1.0 + (raw_day_mult - 1.0) * (1.0 - time_pct)
    return mult * effective_day_mult


# ─── EARLY-SESSION PRIOR ────────────────────────────────────────────────────
# Early in the day the realized volume is a few percent of the day and its
# share is noisy (at 10 min the futures share of the day ran 1.8-4.9%, p10-p90),
# so the curve projection alone swings +-30%. project_full_day blends it with
# the mean of the last PRIOR_DAYS full sessions (times the day-type multiplier):
#   weight on the prior = k / (curve share + k),  k = PRIOR_STRENGTH * (1 - t) ** PRIOR_FADE_POWER
# so the prior dominates in the first minutes and fades as volume comes in
# (curve share 0.10 at ~90 min: prior weight ~0.26; at 50% elapsed ~0.05;
# at 75% ~0.02). Walk-forward, 100 days Jun-Nov 2026, with the opening shape
# above, MAE % without -> with the prior at 5 / 10 / 25 / 50 / 75% elapsed:
# 21.6 / 21.6 / 17.2 / 12.4 / 6.1 -> 15.2 / 15.7 / 14.9 / 11.9 / 6.1; under
# 60 min 23.6 -> 15.7. The grid (N 5-20, k 0.03-0.06, fade power 1-3) was flat
# within ~2 points; 20 days, k 0.04, linear fade sit mid-grid.
#
# Heavy mornings revert. When the curve projects above the prior, k grows
# with how far above:  k *= 1 + PRIOR_HEAVY_GAIN * ln(curve / prior).
# A busy open (a price shock, an event) front-loads the day, so the curve's
# usual share understates how much has already traded. Walk-forward, 117 days
# Jun-19 Nov 2026, 8-35% elapsed, median error by curve / prior ratio, before
# -> after: 1.0-1.3x +0.6 -> -1.2%; 1.3-1.6x +8.5 -> +2.4%; 1.6-2x +29 -> +4%;
# >2x +65 -> +16% (4 days). MAE % at 10 / 17 / 25 / 50 / 75% elapsed, all
# days: 15.8 / 15.4 / 14.9 / 11.8 / 6.1 -> 13.7 / 13.0 / 12.7 / 11.3 / 6.1,
# better in each of Jun-Aug, Sep-Oct and Nov; the 1-sigma band now covers
# 72-78% before 40% elapsed (was 68-74%). Light days (curve below the prior)
# keep the plain blend: shrinking them harder raised their error. Gain 4 / 8 / 12 gave
# 13.3 / 12.7 / 12.4 MAE at 25%; 12 still improved but only 4 days sit above
# 2x, so 8. 20 Nov 2026 (gold -4%, silver -5.6%) read Rs 38.5 Cr at 11:30
# with the plain blend, Rs 21.6 Cr with this.
PRIOR_DAYS = 20
PRIOR_MIN_DAYS = 5
PRIOR_STRENGTH = 0.04
PRIOR_FADE_POWER = 1
PRIOR_HEAVY_GAIN = 8
PRIOR_HISTORY_DAYS = 400   # calendar days of mcx_daily_revenue read (one read, cached)

_eod_history_cache = {}


def _eod_history():
    """{trading_date: (fut_notl_cr, opt_prem_cr)} of final rows of ordinary
    sessions (is_ordinary_session: a US market holiday's ~0.70 day would pull
    the prior down for the next PRIOR_DAYS sessions), one read of
    mcx_daily_revenue per ADAPTIVE_TTL."""
    start = (now_ist() - timedelta(days=PRIOR_HISTORY_DAYS)).strftime("%Y-%m-%d")
    hit = _eod_history_cache.get(start)
    if hit and (_time.time() - hit["ts"]) < ADAPTIVE_TTL:
        return hit["rows"]
    rows = supabase_read_all(
        "mcx_daily_revenue",
        f"?select=trading_date,fut_notl_cr,opt_prem_cr,source"
        f"&trading_date=gte.{start}&order=trading_date.asc",
        max_rows=2000,
    )
    out = {}
    for r in rows or []:
        f, o = safe_float(r.get("fut_notl_cr")), safe_float(r.get("opt_prem_cr"))
        if (r.get("source") in FINAL_ROW_SOURCES and f and o and f > 0 and o > 0
                and is_ordinary_session(r["trading_date"])):
            out[r["trading_date"]] = (f, o)
    _eod_history_cache.clear()
    _eod_history_cache[start] = {"rows": out, "ts": _time.time()}
    return out


def eod_prior(trading_date=None):
    """(fut_notl_cr, opt_prem_cr): mean of the last PRIOR_DAYS ordinary sessions
    before trading_date, or None (fewer than PRIOR_MIN_DAYS, or the read failed)."""
    d = (_as_date(trading_date) if trading_date is not None else now_ist().date()).isoformat()
    try:
        hist = _eod_history()
    except Exception:
        return None
    prev = [hist[k] for k in sorted(hist) if k < d][-PRIOR_DAYS:]
    if len(prev) < PRIOR_MIN_DAYS:
        return None
    return (sum(f for f, _ in prev) / len(prev), sum(o for _, o in prev) / len(prev))


def _blend_with_prior(curve_proj, prior, hist_wt, time_pct, day_type):
    """Shrink a curve projection toward the trailing-mean prior; the prior's
    weight is k / (hist_wt + k) with k fading to 0 at the close, and larger
    the further the curve runs above the prior (PRIOR_HEAVY_GAIN)."""
    if not prior or prior <= 0:
        return curve_proj
    k = PRIOR_STRENGTH * (1.0 - time_pct) ** PRIOR_FADE_POWER
    if k <= 0:
        return curve_proj
    target = prior * DAY_MULTIPLIER.get(day_type, 1.0)
    if curve_proj > target:
        k *= 1.0 + PRIOR_HEAVY_GAIN * math.log(curve_proj / target)
    w = k / (max(hist_wt, 0.0) + k)
    return (1.0 - w) * curve_proj + w * target


def us_holiday_curve(weights, trading_date=None):
    """The day's bucket weights for a US holiday: each evening bucket (17:00 to
    the close) at US_HOLIDAY_EVENING_FACTOR of its usual volume relative to the
    morning, renormalised to sum to 1. weights None means the static curve."""
    buckets = intraday_buckets(trading_date)
    if weights is None:
        weights = [w for _, _, w in buckets]
    scaled = [w * (US_HOLIDAY_EVENING_FACTOR if start >= EVENING_SESSION_START else 1.0)
              for w, (start, _, _) in zip(weights, buckets)]
    total = sum(scaled)
    return [w / total for w in scaled] if total > 0 else list(weights)


def project_full_day(realized_fut, realized_opt, elapsed_min, day_type="LOW",
                     trading_date=None):
    """Project full-day Fut/Opt notionals using separate adaptive curves.

    Returns (proj_fut, proj_opt, confidence_label).

    trading_date (optional, default today IST) picks the session length and
    curve: 870 min to 23:30 in summer, 895 min to 23:55 in winter.

    elapsed_min counts from 09:00 on every day. On a part-day session (see
    session_shape) the intraday buckets describe a day that isn't happening, so
    the projection is time-only: realized / share of the day's real hours gone,
    with the same fading day-type prior.
    """
    shape = session_shape(trading_date)
    if shape["type"] in (SESSION_EVENING_ONLY, SESSION_MORNING_ONLY):
        traded = traded_minutes(elapsed_min, trading_date)
        if traded <= 0:
            return realized_fut, realized_opt, "LOW"
        if traded >= shape["total"]:
            return realized_fut, realized_opt, "CERTAIN"
        time_pct = traded / shape["total"]
        raw_day_mult = DAY_MULTIPLIER.get(day_type, 1.0)
        mult = (1.0 / time_pct) * (1.0 + (raw_day_mult - 1.0) * (1.0 - time_pct))
        conf_label = ("HIGH" if time_pct > 0.70
                      else "MEDIUM" if time_pct > 0.35
                      else "LOW")
        return realized_fut * mult, realized_opt * mult, conf_label

    total = session_total(trading_date)
    if elapsed_min <= 0:
        return realized_fut, realized_opt, "LOW"
    if elapsed_min >= total:
        return realized_fut, realized_opt, "CERTAIN"

    time_pct = elapsed_min / total

    # Try split Fut/Opt curves first; fall back to combined or static.
    split = get_adaptive_bucket_weights_split(trading_date)
    combined = get_adaptive_bucket_weights(trading_date)
    fut_wts = split[0] if split else combined
    opt_wts = split[1] if split else combined
    if day_type == "US_HOLIDAY":
        fut_wts = us_holiday_curve(fut_wts, trading_date)
        opt_wts = us_holiday_curve(opt_wts, trading_date)

    fut_hist_wt = get_intraday_weight_dynamic(elapsed_min, fut_wts, trading_date, leg="fut")
    opt_hist_wt = get_intraday_weight_dynamic(elapsed_min, opt_wts, trading_date, leg="opt")

    mult_fut = _multiplier_from_curve(time_pct, fut_hist_wt, day_type)
    mult_opt = _multiplier_from_curve(time_pct, opt_hist_wt, day_type)
    proj_fut, proj_opt = realized_fut * mult_fut, realized_opt * mult_opt

    prior = eod_prior(trading_date)
    if prior:
        proj_fut = _blend_with_prior(proj_fut, prior[0], fut_hist_wt, time_pct, day_type)
        proj_opt = _blend_with_prior(proj_opt, prior[1], opt_hist_wt, time_pct, day_type)
        # never below what has already traded
        proj_fut, proj_opt = max(proj_fut, realized_fut), max(proj_opt, realized_opt)

    conf_label = ("HIGH" if time_pct > 0.70
                  else "MEDIUM" if time_pct > 0.35
                  else "LOW")
    return proj_fut, proj_opt, conf_label


def check_regime_drift(today_snapshots, threshold_z=2.0, trading_date=None):
    """Compare today's developing volume shape against the adaptive baseline.
    Returns list of bucket alerts where z-score > threshold, or empty list.

    Diagnostic only (the relay logs it); it no longer scales the projection.
    Each completed bucket's share of today's volume so far is compared with
    the curve's share of the same partial day (its weight / the curve's
    cumulative share at max_elapsed), not with its share of a full day."""
    if not today_snapshots or len(today_snapshots) < 3:
        return []
    adaptive_wts = get_adaptive_bucket_weights(trading_date)
    if not adaptive_wts:
        return []
    # Derive today's completed bucket weights
    max_elapsed = max(s["elapsed_min"] for s in today_snapshots)
    total_vol = _interpolate_vol(today_snapshots, max_elapsed)
    cum_curve = get_intraday_weight_dynamic(max_elapsed, adaptive_wts, trading_date)
    if total_vol <= 0 or cum_curve <= 0:
        return []
    alerts = []
    buckets = intraday_buckets(trading_date)
    labels = bucket_labels(trading_date)
    prev_cum = 0.0
    for i in range(len(buckets)):
        edge_end = buckets[i][1] - SESSION_START
        completed = max_elapsed >= edge_end
        if not completed:
            break  # bucket not yet complete (Phase 4 only acts on completed buckets)
        cum = _interpolate_vol(today_snapshots, edge_end)
        today_w = max(0, cum - prev_cum) / total_vol
        prev_cum = cum
        adapt_w = adaptive_wts[i] / cum_curve
        # Use 15% of adaptive weight as approximate σ (robust estimate)
        sigma = max(adapt_w * 0.15, 0.005)
        z = abs(today_w - adapt_w) / sigma
        if z > threshold_z:
            ratio = (today_w / adapt_w) if adapt_w > 0 else 1.0
            alerts.append({
                "bucket": labels[i],
                "today_weight": round(today_w, 4),
                "adaptive_weight": round(adapt_w, 4),
                "z_score": round(z, 1),
                "direction": "higher" if today_w > adapt_w else "lower",
                "ratio": ratio,            # today/baseline; <1 means slow, >1 fast
                "completed": completed,
            })
    return alerts


def safe_float(v):
    """Convert a value to float, returning None on failure. Shared across all modules."""
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def pearson(xs, ys):
    """Pearson correlation for two lists (skipping None pairs). Shared across all modules."""
    pairs = [(x, y) for x, y in zip(xs, ys) if x is not None and y is not None]
    n = len(pairs)
    if n < 10:
        return None
    mx = sum(p[0] for p in pairs) / n
    my = sum(p[1] for p in pairs) / n
    num = sum((p[0] - mx) * (p[1] - my) for p in pairs)
    dx = math.sqrt(sum((p[0] - mx) ** 2 for p in pairs))
    dy = math.sqrt(sum((p[1] - my) ** 2 for p in pairs))
    if dx == 0 or dy == 0:
        return None
    return round(num / (dx * dy), 4)


def calc_revenue(fut_notl_cr, opt_prem_cr):
    """Compute revenue breakdown from notional/premium volumes."""
    fut_rev = 2 * fut_notl_cr * FUTURES_RATE / 1e7
    opt_rev = 2 * opt_prem_cr * OPTIONS_RATE / 1e7
    tx_rev  = fut_rev + opt_rev
    return fut_rev, opt_rev, tx_rev, tx_rev + NONTX_DAILY


def calc_uncertainty(time_pct, day_type, dual_call=False):
    """Combined 1-sigma uncertainty band, calibrated to backtest residuals.

    Tuned 2026-04-27 against 30-day backtest of post-rebuild model:
      observed 1-sigma at t=0.25 ~18%, at t=0.50 ~13%, at t=0.75 ~8%.
    Components (sum of squares): base + intraday + day-type + snapshot risk.
    """
    base_unc     = 0.04 + 0.16 * (1 - time_pct)        # 20%->4% across session
    intraday_unc = (1 - time_pct) * 0.06               # shape risk fades
    _day_unc_full = {"HIGH": 0.06, "MEDIUM": 0.05, "EXPIRY": 0.05, "AFTER_OPT_EXPIRY": 0.05, "LOW": 0.04,
                     "BULLION_EXPIRY": 0.06, "US_HOLIDAY": 0.06}.get(day_type, 0.04)
    day_unc       = _day_unc_full * (1 - time_pct)
    snapshot_unc  = 0.03 if dual_call else 0.04
    return math.sqrt(base_unc**2 + intraday_unc**2 + day_unc**2 + snapshot_unc**2)


def make_cors_headers(origin: str = "") -> dict:
    """Generate CORS headers, restricting to allowed origins (F-13)."""
    if origin in ALLOWED_ORIGINS:
        return {"Access-Control-Allow-Origin": origin}
    # This project's own Vercel previews and local dev only. Matching on the parsed
    # host — a substring test also admitted evil.vercel.app / evil-localhost.com.
    if origin and _is_dev_or_preview_origin(origin):
        return {"Access-Control-Allow-Origin": origin}
    return {"Access-Control-Allow-Origin": ALLOWED_ORIGINS[0] if ALLOWED_ORIGINS else "*"}


def _is_dev_or_preview_origin(origin: str) -> bool:
    from urllib.parse import urlparse
    try:
        u = urlparse(origin)
        host = (u.hostname or "").lower()
    except ValueError:
        return False
    if host in ("localhost", "127.0.0.1"):
        return u.scheme in ("http", "https")
    return u.scheme == "https" and host.startswith("mcx-vercel") and host.endswith(".vercel.app")


def int_param(qs: dict, name: str, default: int, lo: int, hi: int) -> int:
    """Integer query param clamped to [lo, hi]; garbage falls back to the default
    instead of a 500 (?days=abc used to surface a Python error)."""
    try:
        v = int(qs.get(name, [default])[0])
    except (TypeError, ValueError):
        v = default
    return max(lo, min(hi, v))


def cache_header(result, ok_value: str) -> str:
    """Cache-Control for a JSON payload: never let the CDN or browser hold a
    {success: false} body — a transient Supabase error would otherwise be served
    for the whole max-age / stale-while-revalidate window."""
    if isinstance(result, dict) and result.get("success") is False:
        return "no-store"
    return ok_value


# ─── EPS-PATH VALUATION MODEL (Model A) ────────────────────────────────────
# Economic chain: 45DMA F&O Rev → Annualized → (+Non-F&O) → PAT → EPS → Fair Value
#
# Trailing four reported quarters (QUARTERLY_ACTUALS in api/quarterly.py, Screener consolidated).
# Refresh everything in this block each time a quarter is added (quarterly-updater checklist);
# scripts/test_valuation_constants.py recomputes it from QUARTERLY_ACTUALS and fails until the
# window names the latest quarter and the figures match. Set 8 Dec 2026 from Q3 FY26–Q2 FY27
# (was Q2 FY26–Q1 FY27: 374.5 and 0.55, set 29 Sep 2026).
VALUATION_TTM_QUARTERS = ("Q3 FY26", "Q4 FY26", "Q1 FY27", "Q2 FY27")
TTM_REVENUE_CR       = 3057.0   # revenue from operations: 666 + 889 + 702 + 800
TTM_OTHER_INCOME_CR  = 169.0    # other income: 31 + 36 + 50 + 52
TTM_EXPENSES_CR      = 793.0    # operating expenses excl. depreciation: 172 + 224 + 208 + 189
TTM_DEPRECIATION_CR  = 85.0     # 22 + 19 + 21 + 23
TTM_PAT_CR           = 1799.0   # consolidated PAT: 401 + 530 + 413 + 455
# Non-F&O operating revenue: reported revenue 3,057 − the daily F&O sums in mcx_daily_revenue
# (607.15 + 811.10 + 645.66 + 741.13 = 2,805.04 Cr on 8 Dec 2026): 58.85 + 77.90 + 56.34 + 58.87 = 251.96.
# The one input not in QUARTERLY_ACTUALS (it needs the daily table); /api/quarterly's
# actuals carry fo_revenue_cr per quarter for the refresh.
TTM_NON_FO_OPERATING_CR = 252.0
# PAT ÷ total income (revenue + other income): 1,799 ÷ 3,226 = 0.558. P2-11's quarterly PAT fit
# (PAT = 13.21 + 0.7688 × (revenue − expenses), api/quarterly.py) gives 1,793 on the same four
# quarters, 0.556 of total income, so the two agree on the window. The fit's margin rises with
# revenue (expenses are partly fixed): 0.57 at the Q3 FY27 projection (617.0 ÷ (1,033.8 + ~52
# other income)), so at today's run rate this flat margin is the more conservative of the two.
PAT_MARGIN           = float(os.environ.get("MCX_PAT_MARGIN", "0.558"))
# ₹ Cr/yr outside F&O fees: non-F&O operating revenue 252.0 + other income 169.0 = 421.0.
NON_FO_REV_ANNUAL_CR = float(os.environ.get("MCX_NON_FO_REV", str(TTM_NON_FO_OPERATING_CR + TTM_OTHER_INCOME_CR)))
# 25,49,91,845 shares issued (shareholding pattern for 30 Sep 2026, filed on BSE; face value Rs 2), including
# the 4,77,755 the employee welfare trust holds. MCX's own EPS basis: in the Q2 FY27 results basic and
# diluted EPS are equal and PAT / EPS gives 25.4975-25.4997 Cr in every column (Q2 454.57 / 17.83).
# Same figure as ExchangesDash's SHARES_OUTSTANDING_CR.mcx (set 12 Dec 2026; was 25.451, unsourced).
DILUTED_SHARES_CR    = float(os.environ.get("MCX_DILUTED_SHARES", "25.4992"))
PE_MEAN_DEFAULT      = float(os.environ.get("MCX_PE_MEAN", "34.79"))          # Dynamic PE median (trailing 252 obs)
PE_SD_DEFAULT        = float(os.environ.get("MCX_PE_SD", "3.49"))             # Scaled MAD (robust PE dispersion)

# ─── Scenarios page defaults (served by /api/valuation as `scenario_defaults`) ───────────
# The page's editable inputs start here; assets/js/value.js keeps no numbers of its own
# (scripts/test_value_js.js fails if they come back). Each value is one of:
#   measured  the trailing four quarters above (refresh with them);
#   actual    FY26 as reported (fixed);
#   house     the Tusk house model, lib/house_model.py (scripts/test_valuation_constants.py
#             checks they match it): FY28 ₹15 Cr/day × 258, non-F&O and other income
#             338.11 (FY26) +20% to FY27 = 405.7 and +15% to FY28 = 466.6, PAT 57%, base 48×;
#   page      a page input with no source in the house model, kept from before 8 Dec 2026.
# Shares, sessions (FY27 / FY28: house_model.HOUSE_DAYS) and the price come from the API's
# live figures; revenue per day starts at today's projection (the 45-day ADR until it loads).
_TTM_PBT_CR = TTM_REVENUE_CR - TTM_EXPENSES_CR - TTM_DEPRECIATION_CR + TTM_OTHER_INCOME_CR   # 2,348
SCENARIO_DEFAULTS = {
    # One year at a revenue per day: revenue − costs + other income = PBT, − tax = PAT
    "year": {
        "pe": 42,                                                          # page
        "opex": TTM_EXPENSES_CR + TTM_DEPRECIATION_CR,                     # measured: 793 + 85 = 878
        "other": TTM_OTHER_INCOME_CR,                                      # measured: 169
        "tax": round((1 - TTM_PAT_CR / _TTM_PBT_CR) * 100, 1),             # measured: 1 − 1,799 ÷ 2,348 = 23.4%
    },
    "adj": {"bearRev": -15, "bearPe": -10, "bullRev": 15, "bullPe": 10},  # page
    # The FY table ("Based on the latest trend": the Tusk sheet's layout)
    "trend": {
        # actual: F&O daily sum 2,090.95 over 257 sessions (8.136 a day); non-F&O 211.06 + other income 127.05;
        # PAT 1,332 ÷ total 2,429.05 = 54.8%. P/E: page.
        "26": {"adr": 8.136, "days": 257, "other": 338.1, "margin": 54.8, "pe": 55},
        # FY27: other and margin house; revenue per day and P/E page
        "27": {"adr": 11.2, "days": 256, "other": 405.7, "margin": 57, "pe": 42},
        # FY28: all house (base case P/E)
        "28": {"adr": 15.0, "days": 258, "other": 466.6, "margin": 57, "pe": 48},
    },
    # FY27 bear / base / bull: other and margin house (FY27), P/Es page, discount = the house hurdle
    "cases": {
        "bear": {"growth": 0, "adr": 11.2, "other": 405.7, "margin": 57, "pe": 36},
        "base": {"growth": 0, "adr": 11.2, "other": 405.7, "margin": 57, "pe": 42},
        "bull": {"growth": 0, "adr": 11.2, "other": 405.7, "margin": 57, "pe": 48},
    },
    "disc": 18,
}


# ─── TUSK MODEL: ExchangesDash's Valuation Model for MCX (lib/tusk_valuation.py) ──────────
# A copy of the MCX block of ExchangesDash's dashboard/data/valuation_inputs.json (hand-edited
# by the desk from workbook 20261027_Exchanges_Dashboard.xlsx), so both dashboards give the
# same targets. Edit THAT file first, then this one: scripts/check_exchangesdash_parity.py
# exits 1 while the two differ (run by scripts/project_sweep.py). fy: the target year;
# discount_to_fy_end_pct (d1) from that year's end to the end of the one before;
# discount_to_today_pct (d2) from there to today (6% from 11 Dec 2026; it shrinks as March
# nears, and resets when the target year rolls in April). adr_estimate_cr: the current
# quarter's ADR estimate (the "Tusk Input" block; None = the 45 DMA table only).
# other_income_cr: other operating revenue 291.2605 + other income 175.329 (FY28), the PAT
# margin applied to both. competition: the assumed shares of NSE's commodity volume that
# would otherwise trade on MCX, ordinary days / NSE's options expiry window (lib/competition.py).
TUSK_INPUTS = {
    "source": "ExchangesDash dashboard/data/valuation_inputs.json, exchanges.mcx (workbook of 25 Nov 2026)",
    "as_of": "2026-12-11",
    "fy": 2028,
    "discount_to_fy_end_pct": 18,
    "discount_to_today_pct": 6,
    "adr_estimate_cr": 13.8,
    "qoq_growth_pct": 7,
    "pe": {"bear": 41, "base": 46, "bull": 51},
    "weights_pct": {"regression": 20, "ratio": 40, "adr_model": 40},
    "regression_from": "2024-11-01",
    "other_income_cr": 466.5895,
    "pat_margin_pct": 57,
    "sessions": 258,
    "regression_band": "pct",
    "competition": {"sub_ordinary_pct": 100, "sub_expiry_pct": 30},
}

# Sell-side 12-month targets, display only (not in any model): a copy of ExchangesDash's
# dashboard/data/analyst_targets.json exchanges.mcx (checked by the same script). Notes older
# than ANALYST_TARGET_STALE_DAYS are flagged on the page, as ExchangesDash flags them.
ANALYST_TARGET_STALE_DAYS = 90
ANALYST_TARGETS = [
    {"broker": "Jefferies", "date": "2026-12-01", "rating": "BUY", "target_price": 4715,
     "methodology": "46x Mar-29E (FY29) EPS \u20b9102.5; prev PT \u20b94,300 (Capital Market Monitor, Nov'26)", "source_url": None},
    {"broker": "UBS", "date": "2026-05-29", "rating": "Neutral", "target_price": 3600,
     "methodology": "50x FY28E EPS \u20b972.3 (Tusk workbook, sheet 'MCX Analyst')", "source_url": None},
    {"broker": "Haitong", "date": "2026-05-12", "rating": "Outperform", "target_price": 3500,
     "methodology": "40x FY28E EPS \u20b991.9 (Tusk workbook, sheet 'MCX Analyst')", "source_url": None},
    {"broker": "IIFL Capital", "date": "2026-05-12", "rating": "Buy", "target_price": 3500,
     "methodology": "45x FY28E EPS \u20b982.0 (Tusk workbook, sheet 'MCX Analyst')", "source_url": None},
    {"broker": "ICICI Securities", "date": "2026-05-12", "rating": "Hold", "target_price": 3150,
     "methodology": "40x FY28E EPS \u20b979.8 (Tusk workbook, sheet 'MCX Analyst')", "source_url": None},
    {"broker": "Motilal Oswal", "date": "2026-05-11", "rating": "Neutral", "target_price": 2850,
     "methodology": "40x FY28E EPS \u20b971.3 (Tusk workbook, sheet 'MCX Analyst')", "source_url": None},
    {"broker": "HDFC Securities", "date": "2026-03-24", "rating": "Buy", "target_price": 2950,
     "methodology": "43x FY28E EPS \u20b972.0 (Tusk workbook, sheet 'MCX Analyst')", "source_url": None},
]
