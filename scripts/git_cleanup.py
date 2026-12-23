#!/usr/bin/env python3
"""
git_cleanup.py — remove local worktrees and branches whose work is already in main.

Lists what it would do; deletes only with --apply. Run it from the main checkout
on each Mac. It never switches branches and never uses `--force`.

A commit has LANDED when it is an ancestor of origin/main, or when GitHub says
that exact commit was part of a PR merged into main. The second test is the one
that matters: PRs are squash-merged, so `git branch --merged` never sees them.
The commit is matched, never the branch name: names are reused, and a branch can
gain commits after its PR merged.

  worktree  removed if its commit landed and it has no changes, no untracked
            files, no ignored files but caches (`git worktree remove` deletes
            .env.local or data without a word), no lock, no launchd job, and
            nothing happened in it for MIN_AGE_HOURS
  branch    deleted if its tip landed and no worktree that stays has it out
  the rest  kept, with the reason: main, this checkout, stashes, worktrees whose
            folder is missing, and whatever GitHub could not confirm

Usage:
  python3 scripts/git_cleanup.py            # list
  python3 scripts/git_cleanup.py --apply    # delete what the list marks REMOVE
"""
import argparse
import glob
import json
import os
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE = "main"
MIN_AGE_HOURS = 24
# Ignored files that can be rebuilt; anything else ignored keeps the worktree.
CACHE = re.compile(r"(^|/)(__pycache__|node_modules|\.pytest_cache|\.ruff_cache|\.venv)/|\.pyc$|(^|/)\.DS_Store$")
LAUNCH_AGENTS = os.path.expanduser("~/Library/LaunchAgents")


def run(cmd, cwd):
    """(rc, stdout, stderr). Never raises."""
    try:
        p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=120)
        return p.returncode, p.stdout, p.stderr.strip()
    except Exception as e:  # missing binary or folder, timeout
        return 127, "", f"{type(e).__name__}: {e}"


def git(root, *args):
    # --no-optional-locks: `git status` must not rewrite a worktree's index.
    return run(["git", "--no-optional-locks", *args], root)


def parse_worktrees(porcelain):
    wts, cur = [], {}
    for line in porcelain.splitlines() + [""]:
        if not line:
            if cur:
                wts.append(cur)
            cur = {}
            continue
        k, _, v = line.partition(" ")
        cur[k] = v or True
    return wts


def repo_slug(root):
    _, url, _ = git(root, "remote", "get-url", "origin")
    m = re.search(r"([^/:]+/[^/]+?)(?:\.git)?/?$", url.strip())
    return m.group(1) if m else None


def merged_pr(root, sha):
    """(number, "") of the PR merged into BASE that contained this exact commit, else (None, why)."""
    slug = repo_slug(root)
    if not slug:
        return None, "no GitHub remote to ask"
    rc, out, err = run(["gh", "api", f"repos/{slug}/commits/{sha}/pulls"], root)
    if rc != 0:
        if "No commit found" in out + err:
            return None, "has commits that were never pushed to GitHub"
        return None, f"GitHub could not be asked ({(err or 'gh failed')[:120]})"
    try:
        prs = json.loads(out)
        landed = [p["number"] for p in prs if p.get("merged_at") and p["base"]["ref"] == BASE]
    except (ValueError, KeyError, TypeError):
        return None, "GitHub's answer could not be read"
    if landed:
        return landed[0], ""
    still_open = [str(p["number"]) for p in prs if p.get("state") == "open"]
    return None, f"PR {', '.join(still_open)} is still open" if still_open else "its last commit is in no merged PR"


def landed(root, sha):
    """(True, how) or (False, why not)."""
    for base in (f"origin/{BASE}", BASE):
        if git(root, "merge-base", "--is-ancestor", sha, base)[0] == 0:
            return True, f"in {base}"
    number, why = merged_pr(root, sha)
    return (True, f"merged in PR {number}") if number else (False, why)


def last_activity(path):
    """Latest time the worktree was created, committed to or switched."""
    rc, gitdir, _ = git(path, "rev-parse", "--absolute-git-dir")
    if rc != 0:
        return time.time()
    files = [os.path.join(gitdir.strip(), f) for f in ("gitdir", "HEAD", os.path.join("logs", "HEAD"))]
    return max([os.path.getmtime(f) for f in files if os.path.exists(f)] or [time.time()])


def launchd_uses(path):
    for plist in glob.glob(os.path.join(LAUNCH_AGENTS, "*.plist")):
        try:
            with open(plist, "rb") as f:
                if os.path.realpath(path).encode() in f.read():
                    return os.path.basename(plist)
        except OSError:
            pass
    return None


def keep_worktree(root, wt):
    """Why a worktree whose commit landed must stay, or ""."""
    path = wt["worktree"]
    here = os.path.realpath(path)
    if here == os.path.realpath(root) or (os.path.realpath(os.getcwd()) + os.sep).startswith(here + os.sep):
        return "you are in it"
    if "locked" in wt:
        return "locked (a session may be using it)"
    job = launchd_uses(path)
    if job:
        return f"launchd runs it ({job})"
    rc, status, err = git(path, "status", "--porcelain", "-z", "--ignored", "--untracked-files=all")
    if rc != 0:
        return f"git status failed ({err[:120]})"
    entries = [e for e in status.split("\0") if e]
    if any(not e.startswith("!! ") for e in entries):
        return "has uncommitted or untracked files"
    ignored = [e[3:] for e in entries if not CACHE.search(e[3:])]
    if ignored:
        return "holds ignored files: " + ", ".join(ignored[:3]) + (" ..." if len(ignored) > 3 else "")
    if time.time() - last_activity(path) < MIN_AGE_HOURS * 3600:
        return f"used in the last {MIN_AGE_HOURS} hours"
    return ""


def scan(root=ROOT):
    """Every worktree but the main checkout and every branch but BASE, as
    {kind, name, sha, landed, remove, why, worktree}. Reads only."""
    items, cache = [], {}

    def check(sha):
        if sha not in cache:
            cache[sha] = landed(root, sha)
        return cache[sha]

    _, porcelain, _ = git(root, "worktree", "list", "--porcelain")
    worktrees = parse_worktrees(porcelain)
    staying = {}   # branch -> the worktree that keeps it checked out
    leaving = set()
    for i, wt in enumerate(worktrees):
        branch = wt["branch"][len("refs/heads/"):] if isinstance(wt.get("branch"), str) else None
        if i == 0:
            if branch:
                staying[branch] = "the main checkout"
            continue
        path, sha = wt["worktree"], wt.get("HEAD", "")
        ok, why = check(sha)
        # A missing folder may be another Mac's worktree or an unmounted disk.
        blocked = "its folder is missing" if not os.path.isdir(path) else (keep_worktree(root, wt) if ok else "")
        remove = ok and not blocked
        items.append({"kind": "worktree", "name": path, "sha": sha, "landed": ok, "remove": remove,
                      "why": blocked or why, "worktree": path})
        if branch:
            if remove:
                leaving.add(branch)
            else:
                staying[branch] = path

    _, refs, _ = git(root, "for-each-ref", "refs/heads", "--format=%(refname:short) %(objectname)")
    for name, sha in (line.rsplit(" ", 1) for line in refs.splitlines()):
        if name == BASE:
            continue
        ok, why = check(sha)
        held = staying.get(name)
        items.append({"kind": "branch", "name": name, "sha": sha, "landed": ok, "remove": ok and not held,
                      "why": f"checked out in {held}" if ok and held else why,
                      "worktree": held or (name if name in leaving else None)})
    return items


def changed_since(root, it):
    """Why an item scan() marked must stay after all, or "". scan() can spend minutes
    asking GitHub, and git deletes ignored files without a word, so look again."""
    if it["kind"] == "branch":
        moved = git(root, "rev-parse", f"refs/heads/{it['name']}")[1].strip() != it["sha"]
        return "it moved since it was checked" if moved else ""
    now = {w["worktree"]: w for w in parse_worktrees(git(root, "worktree", "list", "--porcelain")[1])}
    wt = now.get(it["name"])
    if not wt:
        return "it is no longer a worktree"
    return "it moved since it was checked" if wt.get("HEAD") != it["sha"] else keep_worktree(root, wt)


def apply(root, items):
    """Remove what scan() marked, worktrees first (they hold branches). Returns the failures."""
    failed = 0
    for kind, cmd in (("worktree", ["worktree", "remove"]), ("branch", ["branch", "-D"])):
        for it in items:
            if it["kind"] != kind or not it["remove"]:
                continue
            err = changed_since(root, it)
            rc = 1
            if not err:
                rc, _, err = git(root, *cmd, it["name"])
            if rc != 0:
                failed += 1
                print(f"FAILED   {kind} {it['name']}: {err}")
            elif kind == "branch":
                print(f"removed  branch {it['name']}   (undo: git branch '{it['name']}' {it['sha']})")
            else:
                print(f"removed  worktree {it['name']}")
    return failed


def main():
    ap = argparse.ArgumentParser(description="Remove worktrees and branches whose work is already in main.")
    ap.add_argument("--apply", action="store_true", help="delete what the list marks REMOVE")
    args = ap.parse_args()

    rc, _, err = git(ROOT, "fetch", "--quiet", "origin", BASE)
    if rc != 0:
        print(f"Could not fetch origin/{BASE} ({err[:120]}); using the last copy.")
    items = scan(ROOT)
    for it in sorted(items, key=lambda i: (not i["remove"], i["kind"] != "worktree", i["name"])):
        print(f"{'REMOVE' if it['remove'] else 'keep  '}   {it['kind']:<8} {it['name']}  [{it['sha'][:8]}]  {it['why']}")
    for line in git(ROOT, "stash", "list")[1].splitlines():
        print(f"keep     stash    {line[:100]}")

    todo = [i for i in items if i["remove"]]
    print(f"\n{len(todo)} to remove, {len(items) - len(todo)} kept.")
    if not todo:
        return 0
    if not args.apply:
        print("Nothing was changed. Run again with --apply to remove them.")
        return 0
    print()
    return 1 if apply(ROOT, items) else 0


if __name__ == "__main__":
    sys.exit(main())
