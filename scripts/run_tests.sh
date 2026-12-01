#!/bin/bash
# Run every self-checking test in scripts/ (test_*.py and test_*_js.js) and exit
# non-zero if any fails. Single entry point for humans, the project steward and
# the .claude/settings.json test-gate hook (blocks `gh pr create` / `git push`
# while anything is red).
#
# Python tests run under scripts/mcx_uv.sh (`uv run --frozen --extra local`): the deps come from
# pyproject.toml + uv.lock (the only manifest), the same on every Mac. The venv
# lives outside the repo (UV_PROJECT_ENVIRONMENT), so it never lands in Dropbox.
# Falls back to python3 when uv is absent.
#
# Usage: scripts/run_tests.sh [-q]     (-q: print only failures + the summary)

cd "$(dirname "$0")/.." || exit 2
QUIET=0; [ "$1" = "-q" ] && QUIET=1

UV="$(command -v uv || echo "$HOME/.local/bin/uv")"
if [ -x "$UV" ]; then
  PY=(bash scripts/mcx_uv.sh python)
else
  PY=(python3)
fi

# An explicit template works with both BSD (macOS) and GNU (Linux) mktemp;
# `mktemp -t name` is BSD-only and fails on Linux, which made every test "fail".
LOG="$(mktemp "${TMPDIR:-/tmp}/mcx_tests.XXXXXX")" || exit 2
trap 'rm -f "$LOG"' EXIT
FAILED=(); N=0
# Only git-tracked tests gate: an untracked local test (work in progress) must
# not block every push. project_sweep.py reports untracked tests separately.
for t in $(git ls-files 'scripts/test_*.py' 'scripts/test_*_js.js'); do
  N=$((N + 1))
  case "$t" in
    *.js) node "$t" >"$LOG" 2>&1 ;;
    *)    "${PY[@]}" "$t" >"$LOG" 2>&1 ;;
  esac
  rc=$?
  if [ $rc -ne 0 ]; then
    FAILED+=("$t")
    echo "FAIL $t (exit $rc)"
    tail -15 "$LOG" | sed 's/^/    /'
  elif [ $QUIET -eq 0 ]; then
    echo "ok   $t"
  fi
done

if [ ${#FAILED[@]} -gt 0 ]; then
  echo "${#FAILED[@]} of $N test files FAILED: ${FAILED[*]}"
  exit 1
fi
echo "All $N test files passed."
