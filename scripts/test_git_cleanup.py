#!/usr/bin/env python3
"""
scripts/git_cleanup.py on throwaway repos: what it removes, what it keeps and why.
GitHub's answer is stubbed; no network. Run: python3 scripts/test_git_cleanup.py
"""
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import git_cleanup as gc

FAILED = []


def check(name, got, want):
    ok = got == want
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"  (got {got!r}, want {want!r})"))
    if not ok:
        FAILED.append(name)


def write(path, text="x"):
    with open(path, "w") as f:
        f.write(text)


real_run, real_merged_pr = gc.run, gc.merged_pr

with tempfile.TemporaryDirectory() as tmp:
    repo = os.path.join(tmp, "repo")
    os.mkdir(repo)

    def git(*a, cwd=repo):
        return subprocess.run(["git", *a], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()

    git("init", "-q", "-b", "main")
    git("config", "user.email", "t@t"); git("config", "user.name", "t")
    write(os.path.join(repo, ".gitignore"), ".env*.local\n__pycache__/\n")
    git("add", "."); git("commit", "-qm", "base")

    merged = set()   # tips whose PR was merged (squashed, so not in main)

    def branch(name, squash_merged, worktree=True):
        """A branch with one commit of its own, in a worktree or not."""
        path = os.path.join(tmp, name)
        git("worktree", "add", "-q", "-b", name, path)
        write(os.path.join(path, name))
        git("add", name, cwd=path); git("commit", "-qm", name, cwd=path)
        if squash_merged:
            merged.add(git("rev-parse", "HEAD", cwd=path))
        if not worktree:
            git("worktree", "remove", path)
        return path

    branch("squashed", True, worktree=False)
    branch("unmerged", False, worktree=False)
    extra = branch("extra", True)              # one more commit after the merge
    write(os.path.join(extra, "later")); git("add", "later", cwd=extra); git("commit", "-qm", "later", cwd=extra)
    clean = branch("clean", True)
    os.mkdir(os.path.join(clean, "__pycache__")); write(os.path.join(clean, "__pycache__", "m.pyc"))
    dirty = branch("dirty", True); write(os.path.join(dirty, "dirty"), "changed")
    untracked = branch("untracked", True); write(os.path.join(untracked, "notes.md"))
    secret = branch("secret", True); write(os.path.join(secret, ".env.local"))
    locked = branch("locked", True); git("worktree", "lock", locked)
    fresh = branch("fresh", True)
    job = branch("job", True)
    gone = branch("gone", True); os.rename(gone, gone + "-moved")
    git("branch", "in-main")

    # Everything but `fresh` was last used two days ago.
    old = time.time() - 48 * 3600
    for name in os.listdir(os.path.join(repo, ".git", "worktrees")):
        if name != "fresh":
            for f in ("gitdir", "HEAD", os.path.join("logs", "HEAD")):
                os.utime(os.path.join(repo, ".git", "worktrees", name, f), (old, old))

    agents = os.path.join(tmp, "LaunchAgents")
    os.mkdir(agents)
    write(os.path.join(agents, "com.mcx.x.plist"), f"<string>{os.path.realpath(job)}/run.sh</string>")
    gc.LAUNCH_AGENTS = agents

    print("[1] what is marked")
    gc.merged_pr = lambda root, sha: (7, "") if sha in merged else (None, "its last commit is in no merged PR")
    items = {(i["kind"], os.path.basename(i["name"])): i for i in gc.scan(repo)}
    check("only landed, clean, idle work is removed",
          sorted(k for k, i in items.items() if i["remove"]),
          [("branch", "clean"), ("branch", "in-main"), ("branch", "squashed"), ("worktree", "clean")])
    for name, why in [("extra", "in no merged PR"), ("dirty", "uncommitted"), ("untracked", "untracked"),
                      ("secret", ".env.local"), ("locked", "locked"), ("fresh", "24 hours"),
                      ("job", "com.mcx.x.plist"), ("gone", "folder is missing")]:
        w, b = items[("worktree", name)], items[("branch", name)]
        check(f"{name}: worktree and branch stay, and it says why", (w["remove"], b["remove"], why in w["why"]), (False, False, True))
    check("an unmerged branch stays", items[("branch", "unmerged")]["remove"], False)
    check("main and the main checkout are never listed", [k for k in items if k[1] in ("main", "repo")], [])

    print("[2] GitHub cannot be asked: only what git itself proves is removed")
    gc.merged_pr = lambda root, sha: (None, "GitHub could not be asked")
    check("only the branch that is in main", [i["name"] for i in gc.scan(repo) if i["remove"]], ["in-main"])

    print("[3] running it")
    gc.merged_pr = lambda root, sha: (7, "") if sha in merged else (None, "its last commit is in no merged PR")
    gc.ROOT = repo

    def state():
        return git("for-each-ref", "refs/heads"), git("worktree", "list")

    def main(*argv):
        sys.argv = ["git_cleanup.py", *argv]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = gc.main()
        return rc, out.getvalue()

    marked = gc.scan(repo)                     # then something happens before the removal

    def late(change, undo):
        change()
        with contextlib.redirect_stdout(io.StringIO()) as out:
            gc.apply(repo, [i for i in marked if i["name"].endswith("clean")])
        kept = os.path.exists(clean) and "clean" in git("branch", "--format=%(refname:short)").split()
        undo()
        return kept, out.getvalue().splitlines()[0].split(": ", 1)[1]

    env = os.path.join(clean, ".env.local")
    check("a .env.local written after the scan is not deleted", late(lambda: write(env), lambda: os.remove(env)),
          (True, "holds ignored files: .env.local"))
    check("nor a worktree locked after the scan",
          late(lambda: git("worktree", "lock", clean), lambda: git("worktree", "unlock", clean)),
          (True, "locked (a session may be using it)"))
    check("nor one with a new commit", late(lambda: git("commit", "-q", "--allow-empty", "-m", "new", cwd=clean),
                                            lambda: git("reset", "-q", "--hard", "HEAD~1", cwd=clean)),
          (True, "it moved since it was checked"))
    for f in ("HEAD", os.path.join("logs", "HEAD")):
        os.utime(os.path.join(repo, ".git", "worktrees", "clean", f), (old, old))

    before = state()
    rc, out = main()
    check("a plain run changes nothing", (rc, state() == before, "Nothing was changed" in out), (0, True, True))
    tip = git("rev-parse", "squashed")
    rc, out = main("--apply")
    check("--apply removes exactly the marked ones", (rc, sorted(git("branch", "--format=%(refname:short)").split())),
          (0, ["dirty", "extra", "fresh", "gone", "job", "locked", "main", "secret", "unmerged", "untracked"]))
    check("and the clean worktree only", (os.path.exists(clean), all(map(os.path.exists, (extra, dirty, untracked, secret, locked, fresh, job)))), (False, True))
    check("it prints how to undo", f"git branch 'squashed' {tip}" in out, True)
    git("branch", "squashed", tip)
    check("and that works", git("rev-parse", "squashed"), tip)
    stale = [dict(i, sha="0" * 40) for i in gc.scan(repo) if i["name"] == "squashed"]
    with contextlib.redirect_stdout(io.StringIO()):
        n = gc.apply(repo, stale)
    check("a branch that moved since the scan is left", (n, git("rev-parse", "squashed")), (1, tip))

print("[4] reading GitHub's answer")
gc.merged_pr = real_merged_pr


def answer(rc, out="", err=""):
    gc.run = lambda cmd, cwd: (0, "https://github.com/o/r.git\n", "") if cmd[0] == "git" else (rc, out, err)
    return gc.merged_pr("/", "abc")


def pr(n, merged_at, base="main", state="closed"):
    return {"number": n, "merged_at": merged_at, "base": {"ref": base}, "state": state}


check("merged into main", answer(0, json.dumps([pr(5, "2026-12-01")])), (5, ""))
check("merged into another branch does not count", answer(0, json.dumps([pr(5, "2026-12-01", "feat/x")]))[0], None)
check("closed without merging does not count", answer(0, json.dumps([pr(5, None)]))[0], None)
check("still open", answer(0, json.dumps([pr(5, None, state="open")])), (None, "PR 5 is still open"))
check("never pushed", "never pushed" in answer(1, err="gh: No commit found for SHA: abc (HTTP 422)")[1], True)
check("offline", answer(1, err="dial tcp: no route")[0], None)
check("gibberish", answer(0, "<html>")[0], None)
gc.run = real_run

print(f"\n{'ALL PASS' if not FAILED else f'{len(FAILED)} FAILED'}")
sys.exit(1 if FAILED else 0)
