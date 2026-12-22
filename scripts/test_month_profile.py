#!/usr/bin/env python3
"""Offline tests for lib/month_profile.py: buckets, trading-day-of-month labels, sessions
to expiry, the month-median normalisation and the per-bucket summary. No network.
Run:  python3 scripts/test_month_profile.py"""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib import month_profile as mp

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


def weekdays(a, b):
    d, out = a, []
    while d <= b:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


# calendar buckets
check("day 1 and 5 are 1-5", mp.cal_bucket("2026-12-01") == "1-5" and mp.cal_bucket(date(2026, 12, 5)) == "1-5")
check("day 25 is 21-25, 26 and 31 are 26-end",
      (mp.cal_bucket(date(2026, 12, 25)), mp.cal_bucket(date(2026, 12, 26)), mp.cal_bucket(date(2026, 12, 31)))
      == ("21-25", "26-end", "26-end"))
check("week of month by date", [mp.wom_bucket(date(2026, 12, d)) for d in (1, 7, 8, 28, 29, 31)]
      == ["W1", "W1", "W2", "W4", "W5", "W5"])

# trading day of the month
nov = weekdays(date(2026, 11, 2), date(2026, 11, 30))            # 21 weekdays
lab = mp.tdom_labels(nov + [date(2026, 11, 8)])                    # + the Sunday Muhurat
check("first session is D1 and the month's last is L1", lab[date(2026, 11, 2)][0] == "D1" and lab[date(2026, 11, 30)][1] == "L1")
check("a special session uses up a day of the month", lab[date(2026, 11, 9)] == ("D7", "L16"), lab[date(2026, 11, 9)])

# sessions to expiry
sess = weekdays(date(2026, 1, 1), date(2026, 3, 31))
off = mp.expiry_offsets(sess, ["2026-01-19", "2026-02-19"])
check("the expiry session is offset 0", off[date(2026, 1, 19)] == 0)
check("two sessions before is -2 (skips the weekend)", off[date(2026, 1, 15)] == -2)
check("five sessions after is +5, six is out", off[date(2026, 1, 26)] == 5 and date(2026, 1, 27) not in off)
check("ten before is -10, eleven is out", off[date(2026, 2, 5)] == -10 and date(2026, 2, 4) not in off)
off2 = mp.expiry_offsets(sess, ["2026-01-19", "2026-01-23"])
check("between two expiries the nearer wins, a tie goes to the coming one",
      off2[date(2026, 1, 20)] == 1 and off2[date(2026, 1, 21)] == -2, (off2[date(2026, 1, 20)], off2[date(2026, 1, 21)]))
off3 = mp.expiry_offsets([d for d in sess if d != date(2026, 1, 19)], ["2026-01-19"])
check("an expiry with no session row still anchors (the next session is 0)", off3[date(2026, 1, 20)] == 0 and off3[date(2026, 1, 16)] == -1)
off4 = mp.expiry_offsets(weekdays(date(2026, 1, 5), date(2026, 1, 30)), ["2025-12-16", "2026-02-17"])
check("expiries before the first or after the last session label nothing", off4 == {}, off4)
check("labels",[mp.exp_label(x) for x in (-3, 0, 2)] == ["E-3", "E0", "E+2"])

# normalisation
dec = weekdays(date(2025, 12, 1), date(2025, 12, 31))             # 23 weekdays
vals = {d: 10.0 for d in dec}
vals[dec[0]] = 20.0
vals[dec[1]] = 1.0                                                 # a part day: not ordinary
ordinary = set(dec) - {dec[1]}
r = mp.month_ratios(vals, ordinary)
check("ratio to the month's median of ordinary sessions", r[dec[0]] == 2.0 and r[dec[5]] == 1.0)
check("non-ordinary sessions get no ratio", dec[1] not in r)
short = {d: 10.0 for d in dec[:11]}
check("a month with fewer than 12 ordinary sessions is left out", mp.month_ratios(short, set(dec)) == {})

# summary: per-month means, then across months
ratios = {}
for y, m, early, late in ((2025, 10, 1.2, 0.9), (2025, 11, 1.4, 0.8), (2025, 12, 1.0, 1.0)):
    for d in weekdays(date(y, m, 1), date(y, m, 28)):
        ratios[d] = early if d.day <= 5 else late
rows = {x["bucket"]: x for x in mp.summarise(ratios, mp.cal_bucket, mp.CAL_BUCKETS)}
check("1-5 mean is the mean of month means", rows["1-5"]["mean"] == 1.2 and rows["1-5"]["n_months"] == 3, rows["1-5"])
check("95% interval = mean ± t(2) × sd / √3", abs(rows["1-5"]["lo"] - (1.2 - 4.303 * 0.2 / 3 ** 0.5)) < 1e-3, rows["1-5"])
check("buckets with no days are skipped", "26-end" in rows and len(mp.summarise(ratios, lambda d: None)) == 0)
check("t quantiles", mp.t975(2) == 4.303 and mp.t975(13) == 2.179 and mp.t975(500) == 1.96)

# mean centring (the page)
rm = mp.month_ratios({d: (20.0 if i == 0 else 10.0) for i, d in enumerate(dec)}, set(dec), center="mean")
avg = (20 + 10 * 22) / 23
check("mean centring divides by the month's average session", abs(rm[dec[0]] - 20 / avg) < 1e-12 and abs(sum(rm.values()) / len(rm) - 1) < 1e-12)

# the page's profile: revenue at today's fees, Sep 2024 on, complete months only
from lib.calendar import is_trading_day
days = [d for d in weekdays(date(2024, 8, 1), date(2026, 12, 9)) if is_trading_day(d)]
exps = ["2026-11-17", "2026-12-16", "2027-01-15"] + [f"{y}-{m:02d}-15" for y in (2024, 2025) for m in range(1, 13)] \
    + [f"2026-{m:02d}-15" for m in range(1, 11)]
rows_ = [{"trading_date": d.isoformat(), "fut_notl_cr": 50000.0, "opt_prem_cr": 12000.0 if d.day <= 15 else 9000.0} for d in days]
p = mp.page_profile(rows_, date(2026, 12, 9), exps)
check("page profile starts at Sep 2024 and stops before the current month", p["since"] >= "2024-09-01" and p["to"] < "2026-12-01", (p["since"], p["to"]))
c = {r["bucket"]: r for r in p["cal"]}
check("days 1-15 sit above the month's average and 16-end below", c["11-15"]["mean"] > 1 > c["16-20"]["mean"], c)
check("today's calendar range", p["today_cal"] == "6-10")
# 9 Dec 2026 (Wed) to the 16 Dec expiry: 10, 11, 14, 15, 16 -> five sessions ahead
check("today's offset counts the coming sessions to the next expiry", p["today_expiry"] == "E-5", p["today_expiry"])
check("next expiry", p["next_expiry"] == "2026-12-16")
check("expiry axis spans E-5 .. E+3", [r["bucket"] for r in p["expiry"]][0] == "E-5" and [r["bucket"] for r in p["expiry"]][-1] == "E+3")
# the window the page labels with dates: today's (9 Dec is E-5 of 16 Dec), session by session
w = p["window"]
check("window: E-5 .. E+3 of the 16 Dec expiry, dated", [x["bucket"] for x in w][:1] == ["E-5"] and w[0]["date"] == "2026-12-09"
      and next(x["date"] for x in w if x["bucket"] == "E0") == "2026-12-16" and w[-1]["bucket"] == "E+3", w)
# 21 Dec is 16 Dec's E+3 (17, 18, 21 = E+1..E+3), so 22 Dec looks to January; rows run to the day before
late = [{"trading_date": d.isoformat(), "fut_notl_cr": 50000.0, "opt_prem_cr": 9000.0}
        for d in weekdays(date(2026, 12, 10), date(2026, 12, 21)) if is_trading_day(d)]
w2 = mp.page_profile(rows_ + late, date(2026, 12, 22), exps)["window"]
check("after a window closes, the next expiry's window", next(x["date"] for x in w2 if x["bucket"] == "E0") == "2027-01-15", w2)
w3 = mp.page_profile(rows_ + late[:-1], date(2026, 12, 21), exps)["window"]
check("on E+3 the window is still the current one", w3[-1] == {"bucket": "E+3", "date": "2026-12-21"}, w3[-2:])
check("under 6 complete months gives None", mp.page_profile(rows_[-90:], date(2026, 12, 9), exps) is None)

# the calendar's own gap between the last 10 sessions and the last 45 (the Revenue page)
prof = {"expiry": [{"bucket": "E-1", "mean": 1.2}, {"bucket": "E0", "mean": 1.1}],
        "cal": [{"bucket": b, "mean": 1.0} for b in mp.CAL_BUCKETS]}
stored = [d for d in weekdays(date(2026, 9, 1), date(2026, 12, 18)) if is_trading_day(d)]
nov = [x for x in stored if x <= date(2026, 11, 30)]
g = mp.calendar_gap(stored, stored, prof, date(2026, 12, 21), expiries=["2026-12-16"])
# 15 Dec (1.2) and 16 Dec (1.1) are in both windows: (10.3 / 10) / (45.3 / 45) - 1
check("calendar gap by hand", g == round((1.03 / (45.3 / 45) - 1) * 100, 1), g)
check("an even month explains nothing", mp.calendar_gap(nov, nov, prof, date(2026, 12, 1), expiries=["2027-01-15"]) == 0)
# 14 and 15 Dec: the 16 Dec expiry is still to come, and is counted from the calendar
up = [x for x in stored if x <= date(2026, 12, 15)]
check("an expiry still to come is placed", mp.calendar_gap(up, up, prof, date(2026, 12, 16), expiries=["2026-12-16"]) == round((1.02 / (45.2 / 45) - 1) * 100, 1))
check("a skipped session keeps its place but not its weight", mp.calendar_gap([x for x in stored if x != date(2026, 12, 15)], stored, prof, date(2026, 12, 21), expiries=["2026-12-16"])
      == round((1.01 / (45.1 / 45) - 1) * 100, 1))
check("no profile, or under 45 sessions: None", mp.calendar_gap(stored, stored, None, date(2026, 12, 21)) is None
      and mp.calendar_gap(stored[-44:], stored, prof, date(2026, 12, 21)) is None)

print(f"\n{'ALL PASS' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
