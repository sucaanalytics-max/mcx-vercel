#!/usr/bin/env python3
"""CLAUDE.md stays short and its paths stay real. It is loaded whole by every Claude Code
session, so it has a size budget (detail goes in docs/), and every repo path it names in
backticks must be tracked, so a rename can't leave it pointing at nothing. No network.
Run:  python3 scripts/test_claude_md_budget.py"""
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUDGET_BYTES = 16_000
# Runtime files the doc names but git never tracks.
UNTRACKED_OK = (".claude/state/",)
PATH_RE = re.compile(r"`((?:api|lib|scripts|assets|docs|tasks|research|\.claude)/[A-Za-z0-9_./-]+)`")

failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failed += 1


text = open(os.path.join(ROOT, "CLAUDE.md"), encoding="utf-8").read()
size = len(text.encode("utf-8"))
check("CLAUDE.md under budget", size <= BUDGET_BYTES,
      f"{size} bytes, budget {BUDGET_BYTES}: move detail into docs/")

tracked = set(subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True,
                             check=True).stdout.splitlines())
tracked_dirs = {p.rsplit("/", i)[0] + "/" for p in tracked for i in range(1, p.count("/") + 1)}
for ref in sorted(set(PATH_RE.findall(text))):
    if ref.startswith(UNTRACKED_OK):
        continue
    ok = ref in tracked or (ref.endswith("/") and ref in tracked_dirs)
    check(f"cited path {ref} is tracked", ok, "not in git ls-files")

print(f"\n{'OK' if not failed else f'{failed} FAILED'}")
sys.exit(1 if failed else 0)
