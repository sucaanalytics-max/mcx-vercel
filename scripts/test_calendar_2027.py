#!/usr/bin/env python3
"""
MCX's 2027 holiday circular (MCX/TRD/719/2026, 22 Dec 2026) in lib/calendar.py:
every weekday holiday is in its bucket, with the hours it trades.

Pure. Run: scripts/run_tests.sh
"""
import os, sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lib.calendar as cal

FAILED = []


def check(name, got, want):
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"  (got {got}, want {want})"))
    if not ok:
        FAILED.append(name)


def shape(d):
    s = cal.session_shape(d)
    return s["type"], cal.fmt_ist_minutes(s["start"]), cal.fmt_ist_minutes(s["end"])


FULL_CLOSURES = ["2027-01-26", "2027-03-26", "2027-10-29"]
MORNING_CLOSED = ["2027-03-10", "2027-03-22", "2027-04-14", "2027-04-15", "2027-04-19", "2027-05-17", "2027-06-16"]
EVENING_CLOSED = ["2027-01-01"]

year = [date(2027, 1, 1) + timedelta(days=i) for i in range(365)]
weekdays = [d for d in year if d.weekday() < 5]


def of_type(kind):
    return [d.isoformat() for d in weekdays if cal.session_shape(d)["type"] == kind]


check("full-day closures are the circular's three", of_type("closed"), FULL_CLOSURES)
check("morning-closed days are the circular's seven", of_type("evening_only"), MORNING_CLOSED)
check("evening-closed days are the circular's one", of_type("morning_only"), EVENING_CLOSED)
check("trading days: every weekday but the three closures",
      [d for d in year if cal.is_trading_day(d)], [d for d in weekdays if d.isoformat() not in FULL_CLOSURES])

check("1 Jan trades the morning only", shape("2027-01-01"), ("morning_only", "09:00", "17:00"))
check("Id-ul-Fitr trades the evening, to the winter close", shape("2027-03-10"), ("evening_only", "17:00", "23:55"))
check("Holi trades the evening, to the summer close", shape("2027-03-22"), ("evening_only", "17:00", "23:30"))
check("Diwali is a Muhurat special session, never a full day",
      ("2027-10-29" in cal.MCX_SPECIAL_SESSIONS, cal.is_trading_day(date(2027, 10, 29)), cal.is_full_session("2027-10-29")),
      (True, False, False))
check("the year is loaded: OK on 23 Dec 2026 and 1 Jan 2027",
      [cal.calendar_status(d)["status"] for d in (date(2026, 12, 23), date(2027, 1, 1))], ["OK", "OK"])

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
