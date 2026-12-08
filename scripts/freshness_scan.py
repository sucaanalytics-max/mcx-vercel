#!/usr/bin/env python3
"""
freshness_scan.py — deterministic MCX data-freshness scan (read-only).

Reads .claude/state/freshness-manifest.json, computes the expected latest
completed trading day, and queries max(date) for each DB-backed domain (the
logic is lib/freshness.py, shared with /api/refresh?health=1&full=1). The
Quarterly P&L domain is code-backed (api/quarterly.py) and checked separately.
Emits a single JSON object to stdout. Writes/mutates nothing.

Used by the `freshness-scanner` subagent and directly by /freshness-check.

Usage:
  python3 scripts/freshness_scan.py           # human + JSON
  python3 scripts/freshness_scan.py --json     # JSON only
"""
import sys, os, json

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from lib import freshness  # noqa: E402
# Re-exported for callers and tests that used this module's names.
from lib.freshness import (  # noqa: E402,F401
    expected_trading_day, check_quarterly as _check_quarterly,
    check_calendar as _check_calendar, check_relay_coverage as _check_relay_coverage,
)

MANIFEST = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        ".claude", "state", "freshness-manifest.json")


def scan():
    """The scan logic lives in lib/freshness.py (shared with /api/refresh
    ?health=1&full=1); the manifest adds each domain's fixer and depends_on."""
    with open(MANIFEST) as f:
        manifest = json.load(f)
    return freshness.scan(manifest["domains"])


def main():
    result = scan()
    if "--json" in sys.argv:
        print(json.dumps(result))
        return
    print(f"Expected latest trading day: {result['expected_trading_day']}")
    print(f"Overall: {result['overall']}   Stale: {result['stale_domains'] or 'none'}\n")
    for d in result["domains"]:
        mark = {"OK": "✓", "STALE": "✗", "GAPS": "◌", "ISSUES": "✗", "FAILED": "✗", "DUE": "⏰", "EMPTY": "∅", "ERROR": "!", None: "?"}.get(d.get("status"), "?")
        latest = d.get("latest") or d.get("latest_present") or "-"
        print(f"  {mark} {d['domain']:18s} latest={str(latest):12s} status={d.get('status')}")
    print("\n" + json.dumps(result))


if __name__ == "__main__":
    main()
