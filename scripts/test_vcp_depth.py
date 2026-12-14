#!/usr/bin/env python3
"""
Hedgers' open interest per participant (lib.oi_participants_dashboard.vcp_depth):
value-chain participants' (VCP) OI from mcx_oi_participants_detail divided by
their count from mcx_oi_participants, and their share of the contract's OI, at
the latest disclosure and a quarter earlier. Lab › Positioning shows it (the
handover's H2: VCP short counts rising while OI per count falls). Pure: no
network, no Supabase.
"""
import os, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import lib.oi_participants_dashboard as oi  # noqa: E402
from lib.oi_participants_dashboard import vcp_depth, page_fields  # noqa: E402

FAILED = []


def check(name, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


def count(d, c, inst, vl, vs):
    return {"report_date": d, "commodity": c, "instrument": inst, "vcp_long": vl, "vcp_short": vs}


def det(d, c, inst, unit, total, vl, vs, censored=()):
    return {"report_date": d, "commodity": c, "instrument": inst, "unit": unit, "total": total,
            "vcp_long": vl, "vcp_short": vs, "censored": list(censored)}


def test_basic():
    print("\n[1] per participant and share, now and a quarter earlier")
    counts = [count("2026-09-01", "GOLD", "Futures", 500, 160), count("2026-12-11", "GOLD", "Futures", 568, 208)]
    detail = [det("2026-09-01", "GOLD", "Futures", "KGS", 20000.0, 3000.0, 8000.0),
              det("2026-12-11", "GOLD", "Futures", "KGS", 21943.73, 3207.2, 6882.66)]
    out = vcp_depth(counts, detail, lookback=1)
    check("dates", (out["as_of"], out["prev_date"], out["since"]) == ("2026-12-11", "2026-09-01", "2026-09-01"), out)
    r = out["rows"][0]
    check("one row, keyed by contract", len(out["rows"]) == 1 and (r["commodity"], r["instrument"], r["unit"]) == ("GOLD", "Futures", "KGS"), r)
    s = r["now"]["short"]
    check("short: count and OI", (s["n"], s["oi"]) == (208, 6882.66), s)
    check("short: OI per participant", s["per"] == round(6882.66 / 208, 2), s)
    check("short: share of the contract's OI, %", s["share"] == round(6882.66 / 21943.73 * 100, 2), s)
    lg = r["now"]["long"]
    check("long side", (lg["n"], lg["per"], lg["share"]) == (568, round(3207.2 / 568, 2), round(3207.2 / 21943.73 * 100, 2)), lg)
    p = r["prev"]["short"]
    check("a quarter earlier", (p["n"], p["per"], p["share"]) == (160, 50.0, 40.0), p)


def test_gaps():
    print("\n[2] withheld counts, censored OI, missing rows")
    counts = [count("2026-12-11", "ZINC", "Options", -1, 12), count("2026-12-11", "LEAD", "Futures", 0, 15)]
    detail = [det("2026-12-11", "ZINC", "Options", "KGS", 1000.0, 50.0, None, censored=["vcp_short"]),
              det("2026-12-11", "LEAD", "Futures", "KGS", 0.0, 0.0, 30.0),
              det("2026-12-11", "COPPER", "Futures", "KGS", 500.0, 10.0, 20.0)]
    rows = {(r["commodity"], r["instrument"]): r for r in vcp_depth(counts, detail, lookback=63)["rows"]}
    z = rows[("ZINC", "Options")]["now"]
    check("count under 10 (−1): no count, flagged, share still shown",
          (z["long"]["n"], z["long"]["suppressed"], z["long"]["per"], z["long"]["share"]) == (None, True, None, 5.0), z["long"])
    check("censored OI: no OI, no per participant, no share",
          (z["short"]["oi"], z["short"]["per"], z["short"]["share"], z["short"]["n"]) == (None, None, None, 12), z["short"])
    lf = rows[("LEAD", "Futures")]["now"]
    check("zero count or zero total: no division", (lf["long"]["per"], lf["long"]["share"], lf["short"]["share"]) == (None, None, None), lf)
    c = rows[("COPPER", "Futures")]["now"]["short"]
    check("no counts row: OI and share, no count", (c["n"], c["suppressed"], c["per"], c["share"]) == (None, False, None, 4.0), c)
    check("short history: no quarter-earlier values", rows[("COPPER", "Futures")]["prev"] is None)


def test_edges():
    print("\n[3] renames, empty input, only the latest date's contracts")
    counts = [count("2026-12-11", "COTTONCNDY", "Futures", 20, 40)]
    detail = [det("2026-12-10", "SUNOIL", "Futures", "KGS", 10.0, 1.0, 1.0),
              det("2026-12-11", "COTTON", "Futures", "BALES", 100.0, 10.0, 20.0)]
    out = vcp_depth(counts, detail, lookback=63)
    check("COTTONCNDY counts join COTTON", out["rows"][0]["now"]["short"]["per"] == 0.5, out["rows"])
    check("contracts gone by the latest date are left out", [r["commodity"] for r in out["rows"]] == ["COTTON"])
    check("prev_date None when history is shorter than the lookback", out["prev_date"] is None and out["since"] == "2026-12-10")
    check("no detail rows: None", vcp_depth(counts, []) is None)


def test_dashboard_wiring():
    print("\n[4] the dashboard reads the detail and the page payload carries it")
    calls = []
    counts = [dict(count("2026-12-11", "GOLD", "Futures", 568, 208), total_participation=45735, unit="KGS",
                   fpo_long=0, fpo_short=0, prop_long=1, prop_short=1, dfi_long=0, dfi_short=0,
                   foreign_long=0, foreign_short=0, others_long=1, others_short=1)]
    detail = [det("2026-12-11", "GOLD", "Futures", "KGS", 21943.73, 3207.2, 6882.66)]
    real = oi.supabase_read_all

    def fake(table, params="", **kw):
        calls.append((table, params, kw))
        return detail if table == "mcx_oi_participants_detail" else counts
    try:
        oi.supabase_read_all = fake
        full = oi.generate_oi_participants_dashboard()
        dread = [c for c in calls if c[0] == "mcx_oi_participants_detail"]
        check("detail read once, OI rows only", len(dread) == 1 and "measure=eq.oi" in dread[0][1], dread)
        check("capped ascending read keeps the newest", dread and dread[0][2].get("newest_first") is True, dread)
        check("full payload has vcp_depth", (full.get("vcp_depth") or {}).get("as_of") == "2026-12-11", full.get("vcp_depth"))
        slim = page_fields(full)
        check("?fields=page carries vcp_depth unchanged", slim.get("vcp_depth") == full["vcp_depth"])

        def boom(table, params="", **kw):
            if table == "mcx_oi_participants_detail":
                raise RuntimeError("Supabase 500")
            return counts
        oi.supabase_read_all = boom
        out = oi.generate_oi_participants_dashboard()
        check("a detail read error leaves the page working, vcp_depth None",
              out.get("success") is True and out.get("vcp_depth") is None, str(out)[:200])
    finally:
        oi.supabase_read_all = real


if __name__ == "__main__":
    test_basic()
    test_gaps()
    test_edges()
    test_dashboard_wiring()
    print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED: ' + ', '.join(FAILED)}")
    sys.exit(1 if FAILED else 0)
