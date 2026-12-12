#!/usr/bin/env python3
"""
check_exchangesdash_parity.py: read-only check that the Tusk model's inputs and the broker list
are still ExchangesDash's (lib.mcx_config.TUSK_INPUTS / ANALYST_TARGETS against ExchangesDash's
dashboard/data/valuation_inputs.json exchanges.mcx and analyst_targets.json exchanges.mcx), and
that both repos use the same share count. Exit 0 = in step, 1 = drift (each difference printed),
2 = ExchangesDash not readable.

Where ExchangesDash is read from, first that works:
  --dir PATH / $EXCHANGESDASH_DIR   a checkout (default: ../ExchangesDash beside this repo)
  --gh                              GitHub through `gh api` (sucaanalytics-max/exchangesdash, main)

When the desk edits valuation_inputs.json, copy the MCX block into TUSK_INPUTS (and bump its
as_of); when a broker note lands in analyst_targets.json, add it to ANALYST_TARGETS.

Usage:  python3 scripts/check_exchangesdash_parity.py [--dir PATH | --gh] [--json]
"""
import argparse
import base64
import json
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lib.mcx_config import TUSK_INPUTS, ANALYST_TARGETS, DILUTED_SHARES_CR  # noqa: E402

REPO = "sucaanalytics-max/exchangesdash"
FILES = {"inputs": "dashboard/data/valuation_inputs.json", "targets": "dashboard/data/analyst_targets.json",
         "valuation_js": "dashboard/js/14-valuation.js"}


def read_dir(d):
    out = {}
    for k, rel in FILES.items():
        with open(os.path.join(d, rel), encoding="utf-8") as f:
            out[k] = f.read()
    return out


def read_gh():
    out = {}
    for k, rel in FILES.items():
        r = subprocess.run(["gh", "api", f"repos/{REPO}/contents/{rel}?ref=main", "--jq", ".content"],
                           capture_output=True, text=True, timeout=60)
        if r.returncode:
            raise OSError(r.stderr.strip() or f"gh api failed for {rel}")
        out[k] = base64.b64decode(r.stdout).decode("utf-8")
    return out


def expected_inputs(vi):
    """ExchangesDash's MCX block in TUSK_INPUTS' shape."""
    e, ed, fx = vi["exchanges"]["mcx"], vi["exchanges"]["mcx"]["editable"], vi["exchanges"]["mcx"]["fixed"]
    return {
        "fy": vi["fy"], "discount_to_fy_end_pct": vi["discount_to_fy_end_pct"],
        "discount_to_today_pct": vi["discount_to_today_pct"],
        "adr_estimate_cr": ed.get("adr_estimate_cr"), "qoq_growth_pct": ed["qoq_growth_pct"], "pe": ed["pe"],
        "weights_pct": ed["weights_pct"], "regression_from": ed.get("regression_from"),
        "other_income_cr": fx["other_income_cr"], "pat_margin_pct": fx["pat_margin_pct"], "sessions": fx["sessions"],
        "regression_band": fx.get("regression_band", "pct"), "competition": e.get("competition", {}),
    }


def diff(a, b, path=""):
    """Differences between two JSON-like values, as 'path: ours != theirs' lines."""
    if isinstance(a, dict) and isinstance(b, dict):
        out = []
        for k in sorted(set(a) | set(b)):
            out += diff(a.get(k), b.get(k), f"{path}.{k}" if path else k)
        return out
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool):
        return [] if abs(a - b) < 1e-9 else [f"{path}: {a!r} here, {b!r} in ExchangesDash"]
    return [] if a == b else [f"{path}: {a!r} here, {b!r} in ExchangesDash"]


def check(src):
    problems = []
    vi = json.loads(src["inputs"])
    ours = {k: v for k, v in TUSK_INPUTS.items() if k not in ("source", "as_of")}
    problems += [f"TUSK_INPUTS.{x}" for x in diff(ours, expected_inputs(vi))]
    theirs = json.loads(src["targets"]).get("exchanges", {}).get("mcx", [])
    key = lambda a: (a.get("broker"), a.get("date"))
    tk, ok_ = {key(a): a for a in theirs}, {key(a): a for a in ANALYST_TARGETS}
    for k in sorted(set(tk) - set(ok_), key=str):
        problems.append(f"ANALYST_TARGETS: missing {k[0]} {k[1]} (in ExchangesDash)")
    for k in sorted(set(ok_) - set(tk), key=str):
        problems.append(f"ANALYST_TARGETS: {k[0]} {k[1]} is not in ExchangesDash's analyst_targets.json")
    for k in sorted(set(ok_) & set(tk), key=str):
        problems += [f"ANALYST_TARGETS[{k[0]} {k[1]}].{x}" for x in diff(
            {f: ok_[k].get(f) for f in ("rating", "target_price", "methodology")},
            {f: tk[k].get(f) for f in ("rating", "target_price", "methodology")})]
    m = re.search(r"mcx:\s*\{\s*value:\s*([\d.]+)", src["valuation_js"])
    if not m:
        problems.append("shares: SHARES_OUTSTANDING_CR.mcx not found in ExchangesDash's 14-valuation.js")
    elif abs(float(m.group(1)) - DILUTED_SHARES_CR) > 1e-9:
        problems.append(f"shares: DILUTED_SHARES_CR {DILUTED_SHARES_CR} here, {m.group(1)} in ExchangesDash")
    return problems


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default=os.environ.get("EXCHANGESDASH_DIR", os.path.join(os.path.dirname(ROOT), "ExchangesDash")))
    ap.add_argument("--gh", action="store_true", help="read ExchangesDash from GitHub with gh api")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    try:
        src = read_gh() if a.gh else read_dir(a.dir)
    except (OSError, ValueError, subprocess.SubprocessError) as e:
        msg = f"ExchangesDash not readable ({'gh api' if a.gh else a.dir}): {e}"
        print(json.dumps({"ok": None, "error": msg}) if a.json else msg)
        return 2
    problems = check(src)
    if a.json:
        print(json.dumps({"ok": not problems, "problems": problems}))
    else:
        print("\n".join(problems) if problems else "In step with ExchangesDash: Tusk inputs, broker targets and share count.")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
