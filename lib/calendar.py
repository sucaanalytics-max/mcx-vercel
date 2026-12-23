"""
MCX trading calendar: session hours (seasonal close), holidays, part-day and
special sessions, the IST clock, and fiscal-year / quarter labels.

One copy for api/, lib/ and scripts/ (Phase 3 removed the holiday and
is_trading_day copies in api/quarterly, bhav_refresh and the relay, the
now_ist copies in four scripts, and three sets of FY / quarter helpers).
lib.mcx_config re-exports every public name.
"""
from datetime import date, datetime, timedelta


# ─── SESSION TIMING ──────────────────────────────────────────────────────────
# Non-agri commodities (bullion, energy, base metals — ~all of MCX turnover)
# open at 09:00 IST year-round but close with the US clock:
#   23:30 IST while the US is on daylight time
#   23:55 IST while the US is on standard time
# MCX announces each switch by circular. It takes effect on the first trading
# day after the US change and the old hours run to the Friday before it:
#   MCX/TRD/643/2024  23:55 from 2024-11-04 to 2025-03-07
#   MCX/TRD/071/2025  23:30 from 2025-03-10
#   MCX/TRD/491/2025  23:55 from 2025-11-03 to 2026-03-06
#   MCX/TRD/068/2026  23:30 from 2026-03-09
# The US rule (DST from the 2nd Sunday of March to the 1st Sunday of November)
# reproduces every date above, so it is computed rather than listed. If a
# circular ever departs from it, put the exception in SESSION_END_OVERRIDES.
# Agri contracts close at 17:00 or 21:00 all year; their turnover is too small
# to move the exchange total, so the session model ignores them.
SESSION_START      = 540    # 09:00 IST in minutes since midnight
SESSION_END_US_DST = 1410   # 23:30 IST, US on daylight time (Mar–Nov)
SESSION_END_US_STD = 1435   # 23:55 IST, US on standard time (Nov–Mar)
SESSION_END_OVERRIDES = {}  # {"YYYY-MM-DD": close in minutes since midnight IST}


def _as_date(d=None):
    """Coerce None (today, IST) / date / datetime / 'YYYY-MM-DD' to a date."""
    if d is None:
        return now_ist().date()
    if isinstance(d, str):
        return datetime.strptime(d[:10], "%Y-%m-%d").date()
    if isinstance(d, datetime):
        return d.date()
    return d


def _nth_sunday(year, month, n):
    first = datetime(year, month, 1).date()
    return first + timedelta(days=(6 - first.weekday()) % 7 + 7 * (n - 1))


def us_on_standard_time(d=None) -> bool:
    """True if US clocks are on standard time on trading date d."""
    d = _as_date(d)
    return not (_nth_sunday(d.year, 3, 2) <= d < _nth_sunday(d.year, 11, 1))


def session_end(d=None) -> int:
    """MCX close for trading date d, in minutes since midnight IST."""
    d = _as_date(d)
    override = SESSION_END_OVERRIDES.get(d.strftime("%Y-%m-%d"))
    if override is not None:
        return override
    return SESSION_END_US_STD if us_on_standard_time(d) else SESSION_END_US_DST


def session_total(d=None) -> int:
    """Session length for trading date d in minutes (870 summer, 895 winter)."""
    return session_end(d) - SESSION_START


def fmt_ist_minutes(m: int) -> str:
    """1435 -> '23:55'."""
    return f"{m // 60:02d}:{m % 60:02d}"


# ─── US MARKET HOLIDAYS ──────────────────────────────────────────────────────
# Days the NYSE is shut. CME's metals and energy (COMEX / NYMEX), which MCX's
# evening session trades against, are shut or halt early with no settlement,
# so MCX trades a thin evening: on the 15 such days MCX traded from Oct 2024
# to Nov 2026 its revenue was 0.49-1.19x the ten full sessions either side
# (mean 0.71, 14 of 15 below 1). get_day_type() tags them US_HOLIDAY.
# Computed from the NYSE's rules, so nothing to add each year: a holiday on a
# Saturday is kept on the Friday before and one on a Sunday on the Monday
# after, except New Year's Day on a Saturday, which is not kept at all (the
# NYSE trades the year's last day). One-off closures (national days of
# mourning) are not covered. Christmas and Good Friday shut MCX as well, and
# MCX closes its evening session on 1 January (MCX_EVENING_CLOSE).
def _nth_weekday(year, month, weekday, n):
    """The nth (1-based) given weekday (Mon=0) of the month; n=-1 for the last."""
    if n > 0:
        first = date(year, month, 1)
        return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))
    last = date(year + month // 12, month % 12 + 1, 1) - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)


def _easter(year):
    """Gregorian Easter Sunday (anonymous Gregorian algorithm)."""
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    g = (8 * b + 13) // 25
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l_ = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l_) // 451
    month = (h + l_ - 7 * m + 114) // 31
    return date(year, month, (h + l_ - 7 * m + 114) % 31 + 1)


def _observed(d):
    """Saturday -> the Friday before, Sunday -> the Monday after."""
    return d - timedelta(days=1) if d.weekday() == 5 else d + timedelta(days=1) if d.weekday() == 6 else d


_US_HOLIDAY_CACHE = {}


def us_market_holidays(year) -> dict:
    """{'YYYY-MM-DD': name} of the NYSE's full-day holidays in year."""
    if year not in _US_HOLIDAY_CACHE:
        new_year = date(year, 1, 1)
        days = {
            "New Year's Day": None if new_year.weekday() == 5 else _observed(new_year),
            "Martin Luther King Jr. Day": _nth_weekday(year, 1, 0, 3),
            "Washington's Birthday": _nth_weekday(year, 2, 0, 3),
            "Good Friday": _easter(year) - timedelta(days=2),
            "Memorial Day": _nth_weekday(year, 5, 0, -1),
            "Juneteenth": _observed(date(year, 6, 19)) if year >= 2022 else None,
            "Independence Day": _observed(date(year, 7, 4)),
            "Labor Day": _nth_weekday(year, 9, 0, 1),
            "Thanksgiving": _nth_weekday(year, 11, 3, 4),
            "Christmas": _observed(date(year, 12, 25)),
        }
        _US_HOLIDAY_CACHE[year] = {d.isoformat(): name for name, d in days.items() if d}
    return _US_HOLIDAY_CACHE[year]


def is_us_market_holiday(d=None) -> bool:
    """True if the NYSE is shut all day on date d (see us_market_holidays)."""
    d = _as_date(d)
    return d.isoformat() in us_market_holidays(d.year)


# ─── MCX HOLIDAYS — Official calendar (2026 verified Feb 25, 2026) ────────────
# Source: mcxindia.com / 5paisa.com / ICICI Direct
# 2024 and 2025 added 1 Dec 2026 from chittorgarh.com's MCX holiday tables (session-level),
# plus 1 Jan 2024 (evening closed) and 20 Nov 2024 (Maharashtra election, morning closed)
# from Zerodha's bulletins. Cross-checked against mcx_daily_revenue: no row on any full-day
# closure; Sep 2024 - Dec 2025 morning-closed days printed 0.54-0.78x of nearby full days.
# FULL-DAY = both sessions closed (zero revenue)
# MORNING-ONLY = morning closed, evening session OPEN (~67% revenue)
# EVENING-ONLY = morning open, evening closed (~33% revenue)
# Dates are fully-qualified (YYYY-MM-DD), so each set spans MULTIPLE years.
# ⚠ When MCX publishes a new year's calendar, ADD its dates here AND to
#   _MACRO_EVENTS_BY_YEAR below. _warn_if_calendar_stale() prints a startup
#   warning if the current year has no holiday data, so a year rollover never
#   silently turns a holiday into a normal trading day.
MCX_HOLIDAYS = {
    # ── 2024 FULL-DAY closures ──
    "2024-01-26",  # Republic Day
    "2024-03-29",  # Good Friday
    "2024-08-15",  # Independence Day
    "2024-10-02",  # Gandhi Jayanti
    "2024-12-25",  # Christmas
    # ── 2025 FULL-DAY closures ──
    "2025-04-18",  # Good Friday
    "2025-08-15",  # Independence Day
    "2025-10-02",  # Gandhi Jayanti / Dussehra
    "2025-10-21",  # Diwali Laxmi Pujan (Muhurat only: MCX_SPECIAL_SESSIONS)
    "2025-12-25",  # Christmas
    # ── 2026 FULL-DAY closures ──
    "2026-01-26",  # Republic Day
    "2026-04-03",  # Good Friday
    "2026-10-02",  # Gandhi Jayanti
    "2026-12-25",  # Christmas
    # ── 2027 FULL-DAY closures (circular MCX/TRD/719/2026, 22 Dec 2026) ──
    "2027-01-26",  # Republic Day
    "2027-03-26",  # Good Friday
    "2027-10-29",  # Diwali Laxmi Pujan (Muhurat only: MCX_SPECIAL_SESSIONS)
}
# Morning-only closures (evening session trades — partial revenue day)
MCX_MORNING_CLOSE = {
    "2024-03-08",  # Maha Shivratri
    "2024-03-25",  # Holi
    "2024-04-11",  # Id-ul-Fitr
    "2024-04-17",  # Ram Navami
    "2024-05-01",  # Maharashtra Day
    "2024-05-20",  # Lok Sabha election (Mumbai)
    "2024-06-17",  # Bakri Id
    "2024-07-17",  # Moharram
    "2024-11-01",  # Diwali Laxmi Pujan (evening Muhurat: MCX_SPECIAL_SESSIONS)
    "2024-11-15",  # Guru Nanak Jayanti
    "2024-11-20",  # Maharashtra Assembly election
    "2025-02-26",  # Maha Shivratri
    "2025-03-14",  # Holi
    "2025-03-31",  # Id-ul-Fitr
    "2025-04-10",  # Mahavir Jayanti
    "2025-04-14",  # Ambedkar Jayanti
    "2025-05-01",  # Maharashtra Day
    "2025-08-27",  # Ganesh Chaturthi
    "2025-10-22",  # Diwali-Balipratipada
    "2025-11-05",  # Guru Nanak Jayanti
    "2026-03-03",  # Holi (2nd day)
    "2026-03-26",  # Shri Ram Navmi
    "2026-03-31",  # Mahavir Jayanti
    "2026-04-14",  # Ambedkar Jayanti
    "2026-05-01",  # Maharashtra Day
    "2026-05-28",  # Bakri Id
    "2026-06-26",  # Moharram
    "2026-09-14",  # Ganesh Chaturthi
    "2026-10-20",  # Dassera
    "2026-11-10",  # Diwali-Balipratipada
    "2026-11-24",  # Guru Nanak Jayanti
    "2027-03-10",  # Id-ul-Fitr
    "2027-03-22",  # Holi (2nd day)
    "2027-04-14",  # Ambedkar Jayanti
    "2027-04-15",  # Shri Ram Navami
    "2027-04-19",  # Mahavir Jayanti
    "2027-05-17",  # Bakri Id
    "2027-06-16",  # Moharram
}
# Evening-only closure
MCX_EVENING_CLOSE = {
    "2024-01-01",  # New Year Day
    "2025-01-01",  # New Year Day (MCX revenue Rs 0.426 Cr, morning only)
    "2026-01-01",  # New Year Day
    "2027-01-01",  # New Year Day
}
# Special sessions on days that are otherwise closed (Muhurat trading on a
# weekend). Capture-only: daily_verify and bhav_refresh backfill the day's row
# from MCX's historical report, api/quarterly.py counts its revenue but keeps it
# out of the run-rate, and is_trading_day() stays False so the day is never
# projected as a full session. MCX's historical report covers these sessions
# (2025-10-21 Muhurat reproduces the stored Rs 1.2612 Cr exactly).
MCX_SPECIAL_SESSIONS = {
    # Past Muhurat sessions fell on weekdays with the morning session closed;
    # listed so they stay out of averages like the 2026 one (MCX's historical
    # report: 2024 Rs 0.4964 Cr, 2025 Rs 1.2612 Cr).
    "2024-11-01": "Muhurat trading (Diwali, Friday; morning closed)",
    "2025-10-21": "Muhurat trading (Diwali, Tuesday; regular sessions closed)",
    "2026-11-08": "Muhurat trading (Diwali, Sunday) — timings not yet notified",
    "2027-10-29": "Muhurat trading (Diwali, Friday; regular sessions closed) — timings not yet notified",
    # Union Budget weekend sessions: Rs 0.86 Cr (Sat 2025) and Rs 6.93 Cr (Sun
    # 2026), 0.23x and 0.43x of nearby full days, so kept out of averages too.
    "2025-02-01": "Union Budget special session (Saturday)",
    "2026-02-01": "Union Budget special session (Sunday)",
}
# Years whose MCX holiday circular has been entered IN FULL above (full-day,
# morning-closed and evening-closed dates). A year that is missing here is
# "uncovered": its holidays would be treated as normal trading days. Add the
# year here in the same commit that adds its dates. MCX issued the 2026 circular
# on 15 Dec 2025 and the 2027 one (MCX/TRD/719/2026) on 22 Dec 2026.
MCX_CALENDAR_YEARS = {2024, 2025, 2026, 2027}
# Days before 1 January from which a missing next-year calendar is reported as
# DUE (MCX normally publishes in mid-December).
CALENDAR_LEAD_DAYS = 21

# CRUDEOIL options expiry dates, from MCX's own Bhavcopy (ExpiryDate of the
# CRUDEOIL OPTFUT contracts; research/month_profile.py fetched them on 9 Dec 2026).
# Each is 2 MCX business days before the CRUDEOIL futures expiry. That futures
# date is NOT reliably "the 19th or the trading day before": it differed from the
# rule in 24 of 70 months, 2022-2028 (e.g. 21 Mar 2022, 16 Jun 2023). Options
# premium, and so revenue, peaks in the three sessions before this date and is
# lowest in the two after it (the Seasonality page's "Within the month" panel).
# MCX lists about three months ahead: extend this from the Bhavcopy (or MCX's
# contract launch calendar) when adding a year's holidays.
CRUDE_OPTIONS_EXPIRIES = (
    "2022-01-17", "2022-02-16", "2022-03-17", "2022-04-14", "2022-05-17", "2022-06-15",
    "2022-07-15", "2022-08-17", "2022-09-15", "2022-10-17", "2022-11-16", "2022-12-15",
    "2023-01-17", "2023-02-15", "2023-03-16", "2023-04-17", "2023-05-17", "2023-06-14",
    "2023-07-17", "2023-08-17", "2023-09-15", "2023-10-17", "2023-11-15", "2023-12-14",
    "2024-01-17", "2024-02-14", "2024-03-15", "2024-04-17", "2024-05-16", "2024-06-14",
    "2024-07-17", "2024-08-14", "2024-09-17", "2024-10-17", "2024-11-15", "2024-12-16",
    "2025-01-15", "2025-02-17", "2025-03-17", "2025-04-16", "2025-05-15", "2025-06-16",
    "2025-07-17", "2025-08-14", "2025-09-17", "2025-10-16", "2025-11-17", "2025-12-16",
    "2026-01-14", "2026-02-17", "2026-03-17", "2026-04-16", "2026-05-14", "2026-06-16",
    "2026-07-16", "2026-08-17", "2026-09-17", "2026-10-15", "2026-11-17", "2026-12-16",
    "2027-01-15", "2027-02-17", "2027-03-17",
)

# GOLD and SILVER options expiry dates, from MCX's Bhavcopy (ExpiryDate of the GOLD
# and SILVER OPTFUT contracts; read 9 Dec 2026 for research/month_profile.py and
# checked against the 9 Dec 2026 report). Gold options went monthly in Dec 2024,
# silver in Jun 2025 (every other month before). They expire late in the month
# (gold 23rd-31st, silver 24th-28th), and in Jun-Nov 2026 each brought in about
# 4x a normal session's gold / silver options revenue. lib.mcx_config's
# BULLION_EXPIRY day type uses them. The mini contracts (GOLDM, SILVERM) sometimes
# expire on other days and are not listed. MCX lists about nine months ahead:
# extend these from the Bhavcopy when adding a year's holidays.
GOLD_OPTIONS_EXPIRIES = (
    "2022-01-25", "2022-03-25", "2022-05-25", "2022-07-27", "2022-09-26", "2022-11-24",
    "2023-01-24", "2023-03-27", "2023-05-25", "2023-07-26", "2023-09-26", "2023-11-24",
    "2024-01-24", "2024-03-26", "2024-05-27", "2024-07-25", "2024-09-24", "2024-11-26",
    "2024-12-31", "2025-01-27", "2025-02-28", "2025-03-26", "2025-04-30", "2025-05-27",
    "2025-06-30", "2025-07-25", "2025-08-29", "2025-09-23", "2025-10-31", "2025-11-26",
    "2025-12-31", "2026-01-27", "2026-02-27", "2026-03-24", "2026-04-30", "2026-05-27",
    "2026-06-30", "2026-07-29", "2026-08-31", "2026-09-25", "2026-10-30", "2026-11-27",
    "2026-12-31", "2027-01-29", "2027-02-26", "2027-03-29", "2027-04-30", "2027-05-28",
    "2027-06-30", "2027-07-29", "2027-08-31", "2027-09-28",
    "2027-10-28", "2027-11-26",
)
SILVER_OPTIONS_EXPIRIES = (
    "2022-02-23", "2022-04-26", "2022-06-24", "2022-08-25", "2022-11-24", "2023-02-22",
    "2023-04-26", "2023-06-26", "2023-08-25", "2023-11-24", "2024-02-23", "2024-04-24",
    "2024-06-26", "2024-08-27", "2024-11-26", "2025-02-24", "2025-04-24", "2025-06-25",
    "2025-07-28", "2025-08-27", "2025-09-25", "2025-10-28", "2025-11-26", "2025-12-24",
    "2026-01-27", "2026-02-24", "2026-03-26", "2026-04-24", "2026-05-26", "2026-06-24",
    "2026-07-28", "2026-08-28", "2026-09-24", "2026-10-27", "2026-11-27", "2026-12-28",
    "2027-01-25", "2027-02-26", "2027-03-25", "2027-04-28", "2027-05-26", "2027-06-28",
    "2027-07-27", "2027-08-27", "2027-09-27", "2027-10-25", "2027-11-26",
)
BULLION_OPTIONS_EXPIRIES = frozenset(GOLD_OPTIONS_EXPIRIES) | frozenset(SILVER_OPTIONS_EXPIRIES)


def calendar_status(today=None) -> dict:
    """Is the MCX holiday calendar loaded for the year we are trading in?

    status: "OK"    — current year covered (and next year too, or not yet due)
            "DUE"   — current year covered, but 1 Jan is within
                      CALENDAR_LEAD_DAYS and next year's calendar is missing
            "STALE" — the current year is not covered: every holiday is being
                      treated as a trading day right now
    Callers surface this loudly (freshness scan, daily_verify exit code, relay
    heartbeat, /api/refresh?health=1) instead of only printing to stderr."""
    if today is None:
        from datetime import timezone   # now_ist() is defined further down
        today = (datetime.now(timezone.utc).replace(tzinfo=None)
                 + timedelta(hours=5, minutes=30)).date()
    elif isinstance(today, datetime):
        today = today.date()
    yr = today.year
    days_to_rollover = (type(today)(yr + 1, 1, 1) - today).days
    if yr not in MCX_CALENDAR_YEARS:
        status, msg = "STALE", (f"MCX holiday calendar for {yr} is not loaded: holidays are "
                                f"being treated as trading days. Add {yr} to MCX_HOLIDAYS / "
                                f"MCX_MORNING_CLOSE / MCX_EVENING_CLOSE and MCX_CALENDAR_YEARS "
                                f"in lib/mcx_config.py.")
    elif yr + 1 not in MCX_CALENDAR_YEARS and days_to_rollover <= CALENDAR_LEAD_DAYS:
        status, msg = "DUE", (f"MCX holiday calendar for {yr + 1} is not loaded and the year "
                              f"rolls over in {days_to_rollover} day(s). Add it from MCX's "
                              f"circular before 1 Jan.")
    else:
        status, msg = "OK", None
    return {"status": status, "year": yr, "covered_years": sorted(MCX_CALENDAR_YEARS),
            "days_to_rollover": days_to_rollover, "message": msg}


# Backward-compat aliases — several modules import the *_2026 names.
MCX_HOLIDAYS_2026 = MCX_HOLIDAYS
MCX_MORNING_CLOSE_2026 = MCX_MORNING_CLOSE
MCX_EVENING_CLOSE_2026 = MCX_EVENING_CLOSE

# ─── CRUDEOIL FUTURES EXPIRY ─────────────────────────────────────────────────
# CRUDEOIL futures expiry dates, from MCX's own Bhavcopy (ExpiryDate of the
# CRUDEOIL FUTCOM contracts, lib.mcx_bhavcopy.fetch_day; read 9 Dec 2026 for
# research/month_profile.py, checked against the live report for 14 Jan, 16 Jul
# and 8 Dec 2026). The old rule, "the 19th or the trading day before", missed
# 24 of these 70 months (21 Mar 2022, 16 Jun 2023, 16 Jan 2026, 20 Jul 2026...).
# lib.mcx_config's day types (EXPIRY on this date, MEDIUM the session before,
# HIGH two before) use it; a month not listed falls back to the rule with a
# warning. MCX lists monthly contracts about six months ahead plus a few
# quarterly ones further out, so Jul, Aug, Oct and Nov 2027 are not out yet:
# extend this from the Bhavcopy when adding a year's holidays.
CRUDE_FUTURES_EXPIRIES = (
    "2021-12-17",
    "2022-01-19", "2022-02-18", "2022-03-21", "2022-04-19", "2022-05-19", "2022-06-17",
    "2022-07-19", "2022-08-19", "2022-09-19", "2022-10-19", "2022-11-18", "2022-12-19",
    "2023-01-19", "2023-02-17", "2023-03-20", "2023-04-19", "2023-05-19", "2023-06-16",
    "2023-07-19", "2023-08-21", "2023-09-19", "2023-10-19", "2023-11-17", "2023-12-18",
    "2024-01-19", "2024-02-16", "2024-03-19", "2024-04-19", "2024-05-20", "2024-06-18",
    "2024-07-19", "2024-08-19", "2024-09-19", "2024-10-21", "2024-11-19", "2024-12-18",
    "2025-01-17", "2025-02-19", "2025-03-19", "2025-04-21", "2025-05-19", "2025-06-18",
    "2025-07-21", "2025-08-19", "2025-09-19", "2025-10-20", "2025-11-19", "2025-12-18",
    "2026-01-16", "2026-02-19", "2026-03-19", "2026-04-20", "2026-05-18", "2026-06-18",
    "2026-07-20", "2026-08-19", "2026-09-21", "2026-10-19", "2026-11-19", "2026-12-18",
    "2027-01-19", "2027-02-19", "2027-03-19", "2027-04-19", "2027-05-19", "2027-06-21",
    "2027-09-20", "2027-12-17",
    "2028-03-20",
)
_CRUDE_FUTURES_BY_MONTH = {(int(d[:4]), int(d[5:7])): d for d in CRUDE_FUTURES_EXPIRIES}


def crude_futures_expiry(year: int, month: int):
    """MCX's CRUDEOIL futures expiry for the contract month (year, month) as
    "YYYY-MM-DD", or None when CRUDE_FUTURES_EXPIRIES does not list it."""
    return _CRUDE_FUTURES_BY_MONTH.get((year, month))


# ─── SESSION SHAPE (part-day sessions) ───────────────────────────────────────
# On a morning-closed holiday MCX trades only the evening session, 17:00 to the
# day's seasonal close; on an evening-closed one only the morning, 09:00–17:00.
# session_shape() gives the hours actually traded on a date. The close of a
# full or evening-only day is always session_end(d), so the 23:30 / 23:55 rule
# and SESSION_END_OVERRIDES keep applying.
#
# Stored elapsed_min stays "minutes since 09:00, capped at the day's close" on
# every day, because the frontend clock, the curves and the range statistics all
# read it that way. session_clock() also returns traded_min, the minutes the
# market has actually been open, which is what the projection and the share of
# the session gone are based on.
EVENING_SESSION_START = 1020   # 17:00 IST
SESSION_FULL = "full"
SESSION_EVENING_ONLY = "evening_only"   # morning closed
SESSION_MORNING_ONLY = "morning_only"   # evening closed
SESSION_CLOSED = "closed"


def session_shape(d=None) -> dict:
    """Trading hours on date d: {"start", "end", "total", "type"}, in minutes
    since midnight IST. "closed" (total 0) for weekends, full-day holidays and
    special sessions such as Muhurat, which are never projected live."""
    d = _as_date(d)
    ds = d.strftime("%Y-%m-%d")
    if d.weekday() >= 5 or ds in MCX_HOLIDAYS:
        return {"start": SESSION_START, "end": SESSION_START, "total": 0, "type": SESSION_CLOSED}
    if ds in MCX_EVENING_CLOSE:
        start, end, kind = SESSION_START, EVENING_SESSION_START, SESSION_MORNING_ONLY
    elif ds in MCX_MORNING_CLOSE:
        start, end, kind = EVENING_SESSION_START, session_end(d), SESSION_EVENING_ONLY
    else:
        start, end, kind = SESSION_START, session_end(d), SESSION_FULL
    return {"start": start, "end": end, "total": end - start, "type": kind}


# Revenue of a part-day session relative to a normal day, for counting the
# quarter's remaining days. Measured on 2026's part days against the median of
# the ten nearest full days: morning-closed (evening-only) median 0.79, mean
# 0.83, n=11 (3 Mar - 24 Nov 2026), range 0.62-1.15, 0.80 rounds the two
# (re-measured 25 Nov 2026; was 0.82 on n=10); evening-closed (morning-only)
# 0.14, n=1 (1 Jan 2026). Re-measure as more part days accumulate.
PART_DAY_REVENUE_WEIGHT = {"evening_only": 0.80, "morning_only": 0.15}

# Revenue of an MCX session on a US market holiday relative to a normal day:
# mean 0.71 on the 15 such days Oct 2024 - Nov 2026 (median 0.63, range
# 0.49-1.19, 95% CI 0.60-0.82; see the US MARKET HOLIDAYS note above). Both
# the live projection's prior (DAY_MULTIPLIER["US_HOLIDAY"]) and the quarter's
# remaining days use it. A part-day session on a US holiday takes both weights
# (evening-only: 0.80 x 0.70); MCX has not had one yet.
US_HOLIDAY_REVENUE_WEIGHT = 0.70


def is_us_holiday_session(d) -> bool:
    """True for an MCX session with an evening (full or evening-only) on a US
    market holiday: the thin-evening day (day type US_HOLIDAY). A morning-only
    session such as 1 January has no evening and is not one."""
    return (is_us_market_holiday(d)
            and session_shape(d)["type"] in (SESSION_FULL, SESSION_EVENING_ONLY))


def session_weight(d) -> float:
    """Expected revenue on date d as a share of a full session (0 when closed):
    part-day sessions at PART_DAY_REVENUE_WEIGHT, US-holiday sessions at
    US_HOLIDAY_REVENUE_WEIGHT."""
    shape = session_shape(d)
    if shape["type"] == SESSION_CLOSED:
        return 0.0
    w = PART_DAY_REVENUE_WEIGHT.get(shape["type"], 1.0)
    if is_us_holiday_session(d):
        w = round(w * US_HOLIDAY_REVENUE_WEIGHT, 4)
    return w


def is_full_session(d) -> bool:
    """True for an ordinary full trading day: not a part-day session, not a
    weekend or holiday, not a special session such as Muhurat or a Budget-day
    weekend session. Signal z-scores use full sessions only."""
    d = _as_date(d)
    return (session_shape(d)["type"] == SESSION_FULL
            and d.strftime("%Y-%m-%d") not in MCX_SPECIAL_SESSIONS)


def is_ordinary_session(d) -> bool:
    """A full session whose volume says what a normal day looks like: not a
    part day, a special session or a US market holiday (~0.70 of a day, with a
    thin evening). The live projection's adaptive intraday curve and trailing
    prior, the intraday-curve view and the quarter's run-rate learn from these
    only; the others still count as revenue."""
    return is_full_session(d) and not is_us_holiday_session(d)


def session_clock(t, d=None):
    """(elapsed_min, traded_min, shape) at IST time t on trading date d
    (default: t's date). elapsed_min counts from 09:00, capped at the day's
    close; traded_min counts from the day's real open, capped at its length."""
    shape = session_shape(t if d is None else d)
    now = t.hour * 60 + t.minute
    elapsed = max(0, min(now, shape["end"]) - SESSION_START)
    traded = max(0, min(now, shape["end"]) - shape["start"])
    return elapsed, traded, shape


def traded_minutes(elapsed_min, d) -> int:
    """Minutes traded on date d by a stored elapsed_min (minutes since 09:00)."""
    shape = session_shape(d)
    return max(0, min(SESSION_START + elapsed_min, shape["end"]) - shape["start"])

def now_ist() -> datetime:
    """Return current time in IST."""
    from datetime import timezone
    return datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=5, minutes=30)


def is_trading_day(d) -> bool:
    """Check if date is a weekday and not a full-closure MCX holiday."""
    return d.weekday() < 5 and d.strftime("%Y-%m-%d") not in MCX_HOLIDAYS_2026


def has_session(d) -> bool:
    """True if MCX trades at all on d: a regular trading day or a special session."""
    return is_trading_day(d) or d.strftime("%Y-%m-%d") in MCX_SPECIAL_SESSIONS


def is_market_open(dt=None) -> bool:
    """Check if MCX is currently in trading hours (part-day sessions aware)."""
    if dt is None:
        dt = now_ist()
    mins = dt.hour * 60 + dt.minute
    shape = session_shape(dt)
    return shape["type"] != SESSION_CLOSED and shape["start"] <= mins <= shape["end"]


# ─── Fiscal year and quarter labels (MCX's year runs April to March) ────────

def fy_label(d) -> str:
    """'FY27' for any date from 1 Apr 2026 to 31 Mar 2027."""
    return f"FY{(d.year + 1 if d.month >= 4 else d.year) % 100:02d}"


def fy_start(d) -> date:
    """1 April of the fiscal year containing d."""
    return date(d.year if d.month >= 4 else d.year - 1, 4, 1)


def quarter_start(d) -> date:
    """First day of the fiscal quarter containing d."""
    return date(d.year, (d.month - 1) // 3 * 3 + 1, 1)


def quarter_label(d) -> str:
    """'Q3 FY27' for any date in Oct–Dec 2026 (Q1 = Apr–Jun)."""
    return f"Q{(d.month - 4) % 12 // 3 + 1} {fy_label(d)}"


def prev_quarter(label: str) -> str:
    """'Q1 FY27' -> 'Q4 FY26'; 'Q3 FY27' -> 'Q2 FY27'."""
    q, fy = int(label[1]), int(label[-2:])
    return f"Q4 FY{fy - 1:02d}" if q == 1 else f"Q{q - 1} FY{fy:02d}"


def yoy_quarter(label: str) -> str:
    """Same quarter a year earlier: 'Q3 FY27' -> 'Q3 FY26'."""
    return f"{label[:2]} FY{int(label[-2:]) - 1:02d}"
