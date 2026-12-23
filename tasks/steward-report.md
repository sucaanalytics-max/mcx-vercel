# Project steward report

_2026-12-23 · checked by hand from a cloud session, not a full `/project-steward` run_

**Status: healthy; waiting on you.** Tests green · 14/14 endpoints healthy · 15/15 freshness domains OK · relay live (snapshot 1 minute old at 10:58 IST).

## PRs awaiting your merge

- [#144](https://github.com/sucaanalytics-max/mcx-vercel/pull/144): `scripts/git_cleanup.py`, which clears merged branches and worktrees on the Macs
- [#145](https://github.com/sucaanalytics-max/mcx-vercel/pull/145): 2027 macro event dates (merge and restart the relay before 27 Jan)

## Needs you / Decisions

See "Needs you" and "Decide" at the top of `tasks/todo.md`.

## Checked

| Check | Result |
|---|---|
| Tests | All pass (MCX's live sections skipped: MCX blocks cloud IPs) |
| Production API | All 14 swept endpoints healthy |
| Freshness | All 15 domains OK, including the 2027 calendar |
| GitHub branches | `main` and the open PRs' branches only |
| Issue [#126](https://github.com/sucaanalytics-max/mcx-vercel/issues/126) (health alert) | Its cause, the missing 2027 calendar, is fixed by #143; it closes itself at the next monitor run |

## Not checked (needs the Macs)

- Local branches, worktrees, stashes and untracked files
- launchd jobs
- ExchangesDash parity (`scripts/check_exchangesdash_parity.py`)
- Vercel runtime errors

The previous report, from 29 Oct 2026, is in git history.
