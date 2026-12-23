#!/usr/bin/env python3
"""
health_monitor.py — the off-machine health check, run by GitHub Actions
(.github/workflows/health-monitor.yml), not by the relay Mac.

Fetches /api/refresh?health=1 (with &full=1 for the daily freshness check),
retrying once, and keeps ONE open GitHub issue labelled `health-alert` in step
with the result through `gh`: opens it on the first failure, edits it on every
failing check (a comment only when a new kind of failure appears), comments and
closes it once every kind of failure it records has been checked again and
found healthy.

Kinds of failure, by the prefix of each reason the endpoint gives:
  endpoint   HTTP / network failure after one retry, or {success: false}
  relay      snapshot age, heartbeat status, last_error (judged only while MCX
             trades: a check with market_open false says nothing about it)
  calendar   a STALE holiday calendar (judged by every check)
  freshness  a stale data domain (judged only by a full check)
  trigger    Supabase has stopped starting this workflow on time (not from the
             endpoint: GitHub's list of past runs; see judge_trigger)
A check clears only the kinds it judged, so the 30-min check never closes an
issue the daily freshness check opened; while such an issue is open, the
30-min checks run full so that it closes once the data is fixed. Outside
market hours a plain check acts only on endpoint and calendar failures.

Stdlib only (runs on a bare GitHub runner). Usage:
  python3 scripts/health_monitor.py [--url URL] [--full] [--dry-run]
Env: GH_TOKEN / GITHUB_TOKEN and GITHUB_REPOSITORY for gh; HEALTH_URL.
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

DEFAULT_URL = "https://mcx-vercel.vercel.app/api/refresh?health=1"
LABEL = "health-alert"
TITLE = "MCX health alert"
STATE_RE = re.compile(r"<!-- health-state: (\{.*?\}) -->", re.S)
KINDS = ("endpoint", "relay", "calendar", "freshness", "trigger")
# Runs started by scripts/sql/create_health_trigger.sql, by the workflow's run-name.
WORKFLOW = "health-monitor.yml"
TRIGGER_RUN = "health-monitor (supabase-cron)"
TRIGGER_LIMIT_MIN = 100            # three 30-min runs missed
TRIGGER_FROM_IST = 11 * 60 + 15    # the day's first run is due 09:30: judge from 11:15
IST = timedelta(hours=5, minutes=30)


def with_full(url, full):
    if not full or re.search(r"[?&]full=1\b", url):
        return url
    return url + ("&" if "?" in url else "?") + "full=1"


def fetch(url, timeout=45, retries=1, wait=20, opener=urllib.request.urlopen, sleep=time.sleep):
    """(payload dict, None) or (None, error text) after `retries` retries."""
    err = None
    for attempt in range(retries + 1):
        if attempt:
            sleep(wait)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "mcx-health-monitor/1",
                                                       "Cache-Control": "no-cache"})
            with opener(req, timeout=timeout) as r:
                body = r.read()
                code = getattr(r, "status", 200)
            if code != 200:
                err = f"HTTP {code}"
                continue
            try:
                js = json.loads(body)
            except ValueError:
                err = "non-JSON body: " + body[:150].decode("utf-8", "replace")
                continue
            if not isinstance(js, dict):
                err = "unexpected JSON: " + str(js)[:150]
                continue
            return js, None
        except urllib.error.HTTPError as e:
            err = f"HTTP {e.code}"
        except Exception as e:   # noqa: BLE001 — any network failure is the alert
            err = f"{type(e).__name__}: {str(e)[:150]}"
    return None, err


def kind_of(reason):
    head = reason.split(":", 1)[0].strip()
    return head if head in KINDS else "endpoint"


def evaluate(payload, err, full):
    """(judged kinds, {kind: [reasons]} failing now) for one check."""
    if payload is None:
        return {"endpoint"}, {"endpoint": [f"endpoint: {err}"]}
    if payload.get("success") is False:
        msg = payload.get("error") or "; ".join(payload.get("reasons") or []) or "success=false"
        return {"endpoint"}, {"endpoint": [f"endpoint: {msg}"]}
    judged = {"endpoint", "calendar"}
    if payload.get("market_open"):
        judged.add("relay")
    if full and "freshness" in payload:
        judged.add("freshness")
    failing = {}
    for r in payload.get("reasons") or []:
        failing.setdefault(kind_of(r), []).append(r)
    if payload.get("healthy") is False and not failing:
        failing["endpoint"] = ["endpoint: healthy=false with no reasons"]
    # A kind this check did not judge cannot fail here (defensive).
    failing = {k: v for k, v in failing.items() if k in judged}
    return judged, failing


def judge_trigger(last, now):
    """(judged, reason or None) from when Supabase last started a run.

    Never seen (`last` None): not set up, so not judged. A recent run clears the
    alert at any time; an old one is a failure only while runs are due, Mon-Fri
    11:15-24:00 IST."""
    if last is None:
        return False, None
    age = (now - last).total_seconds() / 60
    if age <= TRIGGER_LIMIT_MIN:
        return True, None
    ist = now + IST
    if ist.weekday() >= 5 or ist.hour * 60 + ist.minute < TRIGGER_FROM_IST:
        return False, None
    return True, (f"trigger: Supabase last started this check at {last:%Y-%m-%d %H:%M} UTC (due every "
                  "30 min), so checks run only when GitHub's own schedule does. Usual cause: the GitHub "
                  "token in Supabase Vault (github_health_monitor_token) has expired")


def merge(old_state, judged, failing):
    """The issue's new state: kinds not judged now keep their old reasons."""
    new = {k: v for k, v in (old_state or {}).items() if k not in judged}
    new.update(failing)
    return new


def parse_state(body):
    m = STATE_RE.search(body or "")
    if not m:
        return {}
    try:
        st = json.loads(m.group(1))
        return st if isinstance(st, dict) else {}
    except ValueError:
        return {}


def render_body(state, url, checked_at, run_url):
    lines = [f"The off-machine health monitor found a problem with the MCX dashboard "
             f"(`{url}`).", "", f"Last checked: {checked_at}"]
    if run_url:
        lines.append(f"Run: {run_url}")
    lines.append("")
    for k in KINDS:
        for r in state.get(k, []):
            lines.append(f"- {r}")
    lines += ["", "This issue closes itself once every failure above has been checked "
              "again and found healthy (relay checks only while MCX trades; freshness "
              "checks once a day at 09:15 IST, and every 30 min while this is open).",
              "", f"<!-- health-state: {json.dumps(state, sort_keys=True)} -->"]
    return "\n".join(lines)


class GH:
    """The few gh calls the monitor makes; stubbed in the tests."""

    def __init__(self, repo=None, run=subprocess.run):
        self.repo, self.run = repo, run

    def _gh(self, *args, scoped=True):
        cmd = ["gh", *args] + (["--repo", self.repo] if self.repo and scoped else [])
        p = self.run(cmd, capture_output=True, text=True)
        if p.returncode != 0:
            raise RuntimeError(f"{' '.join(cmd[:3])}: {p.stderr.strip()[:300]}")
        return p.stdout

    def open_issue(self):
        out = self._gh("issue", "list", "--label", LABEL, "--state", "open",
                       "--json", "number,body", "--limit", "1")
        items = json.loads(out or "[]")
        return items[0] if items else None

    def last_trigger(self):
        """When Supabase last started a run, or None if it is not among the last 100
        runs started through the API."""
        out = self._gh("api", f"repos/{self.repo}/actions/workflows/{WORKFLOW}/runs"
                       "?event=workflow_dispatch&per_page=100", scoped=False)
        at = [r["created_at"] for r in json.loads(out).get("workflow_runs") or []
              if r.get("display_title") == TRIGGER_RUN]
        return datetime.fromisoformat(max(at).replace("Z", "+00:00")) if at else None

    def ensure_label(self):
        self._gh("label", "create", LABEL, "--color", "B60205", "--force",
                 "--description", "Opened and closed by the health-monitor workflow")

    def create(self, body):
        self._gh("issue", "create", "--title", TITLE, "--label", LABEL, "--body", body)

    def edit(self, number, body):
        self._gh("issue", "edit", str(number), "--body", body)

    def comment(self, number, body):
        self._gh("issue", "comment", str(number), "--body", body)

    def close(self, number, body):
        self._gh("issue", "close", str(number), "--comment", body)


def run(url, full, gh, fetch_fn=fetch, now=None, run_url=None, dry=False, log=print):
    """One check. Returns 0 healthy / nothing to do, 1 when an alert is open."""
    now = now or datetime.now(timezone.utc)
    issue = gh.open_issue()
    old = parse_state(issue["body"]) if issue else {}
    # Keep checking freshness while an issue says it is stale.
    full = full or "freshness" in old
    target = with_full(url, full)
    payload, err = fetch_fn(target)
    judged, failing = evaluate(payload, err, full)
    market_open = bool(payload and payload.get("market_open"))
    log(f"checked {target}: market_open={market_open} judged={sorted(judged)} "
        f"failing={json.dumps(failing)}")

    # Outside market hours a plain check speaks only for the endpoint and the calendar.
    if payload is not None and payload.get("success") is not False and not market_open and not full:
        judged &= {"endpoint", "calendar"}
        failing = {k: v for k, v in failing.items() if k in judged}

    try:
        on, late = judge_trigger(gh.last_trigger(), now)
    except Exception as e:   # noqa: BLE001 — never lose the health check over this
        on, late = False, None
        log(f"trigger not judged: {type(e).__name__}: {str(e)[:200]}")
    if on:
        judged.add("trigger")
        if late:
            failing["trigger"] = [late]

    new = merge(old, judged, failing)
    checked_at = now.strftime("%Y-%m-%d %H:%M UTC")
    if dry:
        log(f"dry run: issue={issue and issue['number']} new state={json.dumps(new)}")
        return 1 if new else 0

    if not new:
        if issue:
            gh.close(issue["number"], f"Healthy again at {checked_at}; closing."
                     + (f" Run: {run_url}" if run_url else ""))
            log(f"closed #{issue['number']}")
        return 0

    body = render_body(new, url, checked_at, run_url)
    if issue is None:
        gh.ensure_label()
        gh.create(body)
        log("opened a health-alert issue")
    else:
        gh.edit(issue["number"], body)
        added = sorted(set(new) - set(old))
        if added:
            gh.comment(issue["number"], "New failure: " + "; ".join(
                r for k in added for r in new[k]))
        log(f"updated #{issue['number']}" + (f" (new: {added})" if added else ""))
    return 1


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    url = os.environ.get("HEALTH_URL") or DEFAULT_URL
    if "--url" in argv:
        url = argv[argv.index("--url") + 1]
    full = "--full" in argv
    run_url = None
    if os.environ.get("GITHUB_RUN_ID"):
        run_url = (f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/"
                   f"{os.environ.get('GITHUB_REPOSITORY')}/actions/runs/{os.environ['GITHUB_RUN_ID']}")
    gh = GH(repo=os.environ.get("GITHUB_REPOSITORY"))
    run(url, full, gh, run_url=run_url, dry="--dry-run" in argv)
    # Exit 0 either way: the issue is the alert; a red run would only add noise.
    return 0


if __name__ == "__main__":
    sys.exit(main())
