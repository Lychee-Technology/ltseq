"""Collect and summarise a baseline of this repository's GitHub Actions runs (#434).

Two steps, so that the numbers in a report can be recomputed from the data
they came from. `collect` reads its token from the `GH_TOKEN` (or
`GITHUB_TOKEN`) environment variable, for example the output of
`gh auth token`:

    python tools/ci_baseline.py collect \\
        --repo seqframe/seqframe --runs 10 --out ci-baseline/
    python tools/ci_baseline.py report ci-baseline/ > ci-baseline/report.md

`collect` writes into a new or empty directory and refuses any other, so
that one directory holds one collection; `meta.json` lists its runs, and
`report` reads those and no others. It reads, through the GitHub REST API,
the latest completed runs of every workflow, `--runs` of each kind (push to
the default branch, pull request, push to a tag, push to another branch, a
push whose ref type is unknown, manual, and any other event) where that
many exist. The run record names a push's ref but not whether it is a
tag or a branch, and today's refs cannot say what it was then, so a push's
kind comes from what the run's own logs state about the ref that
triggered it, its event ref (`event_ref_evidence`), and from nothing
else: a checkout of some other ref is no evidence. `collect` reads every
job log of each push it looks at, before the run counts against any kind,
and records the result in the run's file (`push_evidence`); `report` takes
the kind from the same record, so a run is sampled as the kind it is
reported as. A push the logs do not show (expired logs, say), or show
inconsistently, is "push-unknown" (`run_kind`). Each kind is paged through on
its own query, with its own `--max-scan` budget, so a busy kind cannot
crowd out a quiet one; `scan.json` records per workflow and kind how many
runs were kept and seen, how many the API holds, how many runs of other
kinds each query read, and whether the budget ran out before `--runs`
were found. It saves each run's jobs, steps, artifacts and, unless
`--no-logs`, each job's log (with it, only the logs read for a push's evidence).
With `--junit` it also downloads the pytest JUnit reports the runs
uploaded. It records the repository's Actions caches, rulesets and branch
protection as far as the token may read them. Everything is written as raw
JSON (and logs as text) under the output directory; nothing is summarised
yet.

`report` reads that directory and prints Markdown: per workflow, run kind
and matrix identity (the sorted full names of the run's jobs, which carry
their matrix values; see `matrix_shape`), the queue time, execution time, wall time, time to first
useful feedback and runner minutes, as P50 and P95; per job, the same for
each step, the cargo cache state (cold, partial or exact hit) and the bytes
it restored and saved, and how many crates each cargo invocation compiled;
and from the JUnit reports the slowest test node IDs and every skip and
xfail reason. Each group lists its runs with their exact head commits, so
every figure can be traced to the commits it was measured on. A figure that
the data does not contain is reported as unavailable, never estimated.
`report --json` prints the same as JSON; `report --provenance` prints only
the coverage, each group's runs and commits, and the rules.

Definitions (all in seconds unless the name says otherwise):

- queue: a job's `started_at` minus its `created_at`, the wait for a runner.
- execution: a job's `completed_at` minus its `started_at`.
- attempt: a run is measured by its latest attempt, the jobs
  `filter=latest` lists. It starts at the run's `created_at` for a first
  attempt and at `run_started_at` for a re-run (`attempt_start`). A re-run
  of only some jobs lists the others too, carried over from an earlier
  attempt with their first timings (`carried_over`); such a "partial"
  attempt has no wall time, first feedback or runner minutes.
- wall: the attempt's last job `completed_at` minus the attempt's start.
- first feedback: when the first job of the attempt failed, its
  `completed_at` minus the attempt's start; otherwise the wall time, the
  moment the whole run is known green. That is the first moment an author
  can act.
- runner minutes: each job's execution rounded up to a whole minute, as
  GitHub bills it, summed per runner OS. No OS multiplier is applied.
- P50 and P95 interpolate linearly between the closest ranks (the
  "linear" method of numpy and of Python's `statistics.quantiles`).

Only the standard library is used.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

API = "https://api.github.com"

# --------------------------------------------------------------------------
# Pure helpers (tested in py-seqframe/tests/test_ci_baseline.py)
# --------------------------------------------------------------------------


def parse_time(value: str | None) -> datetime | None:
    """A GitHub API timestamp ("2026-11-30T12:00:00Z"), or None."""
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def seconds(start: str | None, end: str | None) -> float | None:
    """The seconds from one API timestamp to another, or None if either is missing."""
    a, b = parse_time(start), parse_time(end)
    if a is None or b is None:
        return None
    return (b - a).total_seconds()


def percentile(values: Iterable[float], p: float) -> float | None:
    """The p-th percentile (0..100) by linear interpolation, or None for no values."""
    xs = sorted(values)
    if not xs:
        return None
    rank = (len(xs) - 1) * p / 100
    lo, hi = math.floor(rank), math.ceil(rank)
    return xs[lo] + (xs[hi] - xs[lo]) * (rank - lo)


# The kinds a push can be besides "main". GitHub's run record names the ref
# (`head_branch`) but not whether it is a tag or a branch, and neither the
# name nor the repository's refs today say what it was when the run started
# (a branch can be deleted and a tag of its name created later). So a push's
# kind comes only from what the run's own logs state about its event ref
# (`event_ref_evidence`). Without such a statement, or with statements that
# disagree, the push is "push-unknown", whatever its name, the default
# branch's included.
PUSH_KINDS = ("tag", "branch", "push-unknown")


def run_kind(run: dict[str, Any], default_branch: str = "main", ref_evidence: str | None = None) -> str:
    """What triggered a run: "main", "pr", "tag", "branch", "push-unknown", "dispatch", or the raw event.

    A push's kind is decided by `ref_evidence` alone, the type of the ref
    that triggered the run as the run's own logs state it ("tag" or
    "branch", see `event_ref_evidence`): a branch push named like the default branch is
    "main", any other branch push "branch", a tag push "tag" (even one named
    like the default branch). Without evidence it is "push-unknown".
    """
    event = run.get("event", "")
    if event == "pull_request":
        return "pr"
    if event == "workflow_dispatch":
        return "dispatch"
    if event == "push":
        if ref_evidence == "branch":
            return "main" if run.get("head_branch") == default_branch else "branch"
        if ref_evidence == "tag":
            return "tag"
        return "push-unknown"
    return event


def job_family(name: str) -> str:
    """A job's name without its matrix suffix: "macos (3.13)" -> "macos"."""
    return re.sub(r"\s*\(.*\)\s*$", "", name)


def matrix_shape(jobs: list[dict[str, Any]]) -> str:
    """The run's matrix identity, so runs of an older or newer matrix are not pooled.

    It is every job's full name, sorted: "build-and-test (3.13) +
    build-and-test (3.14) + memory-harness". GitHub names a matrix job
    after its job id and all of its matrix values unless the workflow sets
    `name:`, so two runs share an identity only when they ran the same
    entries: a matrix that swaps 3.13 for 3.15 keeps its size but not its
    identity. A name that occurs more than once in a run (a `name:` that
    leaves a matrix value out) is marked "×n"; such entries cannot be told
    apart from the API, which `ambiguous_jobs` reports.
    """
    counts: dict[str, int] = defaultdict(int)
    for job in jobs:
        counts[job["name"]] += 1
    return " + ".join(f"{name}×{n}" if n > 1 else name for name, n in sorted(counts.items()))


def ambiguous_jobs(jobs: list[dict[str, Any]]) -> list[str]:
    """Job names a run holds more than once: matrix entries its identity cannot separate."""
    counts: dict[str, int] = defaultdict(int)
    for job in jobs:
        counts[job["name"]] += 1
    return sorted(name for name, n in counts.items() if n > 1)


def runner_os(job: dict[str, Any]) -> str:
    """The OS the job ran on, from its labels: "linux", "macos", "windows" or "unknown"."""
    labels = " ".join(job.get("labels") or []).lower()
    for os_name in ("macos", "windows", "ubuntu"):
        if os_name in labels:
            return "linux" if os_name == "ubuntu" else os_name
    return "unknown"


def attempt_start(run: dict[str, Any]) -> str | None:
    """When the attempt the run record describes began, or None when the record cannot say.

    The run record and the jobs `collect` reads (`filter=latest`) are its
    latest attempt (`run_attempt`). A first attempt starts when the run was
    created; a re-run starts at `run_started_at`, which GitHub resets on
    each re-run, not at `created_at`, which stays the first attempt's. A
    record without `run_attempt` is taken as a first attempt (the jobs are
    still checked for ones carried over, `carried_over`).
    """
    if run.get("run_attempt") in (None, 1):
        return run.get("created_at")
    return run.get("run_started_at")


def carried_over(job: dict[str, Any], start: str | None) -> bool:
    """Whether a job of the latest attempt was not run by it but carried over from an earlier one.

    A re-run of only the failed jobs lists every job under the new attempt:
    the ones it did not re-run keep their first `started_at` and
    `completed_at`, while their `created_at` is when the re-run copied them.
    So a job that started before it was created, or before its attempt
    began, ran in an earlier attempt.
    """
    started = job.get("started_at")
    if not started:
        return False
    before_created = (seconds(job.get("created_at"), started) or 0) < 0
    before_attempt = start is not None and (seconds(start, started) or 0) < 0
    return before_created or before_attempt


def run_metrics(run: dict[str, Any], jobs: list[dict[str, Any]], default_branch: str = "main", ref_evidence: str | None = None) -> dict[str, Any]:
    """Wall time, first feedback, runner minutes and per-job timings of one run's latest attempt.

    `ref_evidence` tells a tag push from a branch push (`run_kind`).

    The run-level figures (wall, first feedback, runner minutes) describe
    one attempt, timed from its own start (`attempt_start`) over the jobs it
    ran. `attempt_scope` says whether they could be: "full" when the attempt
    ran every job, "partial" when it re-ran only some and the others were
    carried over from an earlier attempt (`carried_over`), "unknown" when
    the record does not say when a re-run started. A partial or unknown
    attempt has no run-level figures (None): the jobs it did not run were
    timed in another attempt, and the interval between the two is idle time,
    not CI time. Each job keeps its own execution and step times, which are
    a real run of that job; a carried-over job has no queue time, since its
    `created_at` is the copy's.
    """
    start = attempt_start(run)
    carried = {id(j) for j in jobs if carried_over(j, start)}
    scope = "unknown" if start is None else ("partial" if carried else "full")
    wall = first_failure = None
    minutes: dict[str, int] | None = None
    if scope == "full":
        finished = [j for j in jobs if j.get("completed_at") and j.get("started_at")]
        # A job that never started (skipped, or cancelled while queued) ends nothing.
        ends = [s for s in (seconds(start, j["completed_at"]) for j in finished) if s is not None]
        wall = max(ends, default=None)
        failures = [seconds(start, j["completed_at"]) for j in finished if j.get("conclusion") == "failure"]
        first_failure = min((s for s in failures if s is not None), default=None)
        minutes = defaultdict(int)
    job_rows = []
    for job in jobs:
        execution = seconds(job.get("started_at"), job.get("completed_at"))
        # A job GitHub skipped (an `if:` that was false) has no runner time.
        if minutes is not None and execution is not None and job.get("conclusion") != "skipped":
            minutes[runner_os(job)] += math.ceil(execution / 60) if execution > 0 else 0
        job_rows.append(
            {
                "id": job.get("id"),
                "name": job["name"],
                "family": job_family(job["name"]),
                "os": runner_os(job),
                "conclusion": job.get("conclusion"),
                "carried_over": id(job) in carried,
                "queue_s": None if id(job) in carried else seconds(job.get("created_at"), job.get("started_at")),
                "execution_s": execution,
                "steps": [
                    {
                        "name": s["name"],
                        "conclusion": s.get("conclusion"),
                        "seconds": seconds(s.get("started_at"), s.get("completed_at")),
                    }
                    for s in job.get("steps") or []
                ],
            }
        )
    return {
        "id": run.get("id"),
        "kind": run_kind(run, default_branch, ref_evidence),
        "event": run.get("event"),
        "head_branch": run.get("head_branch"),
        "head_sha": run.get("head_sha"),
        "created_at": run.get("created_at"),
        "attempt_start": start,
        "attempt_scope": scope,
        "carried_jobs": len(carried),
        "conclusion": run.get("conclusion"),
        "run_attempt": run.get("run_attempt"),
        "shape": matrix_shape(jobs),
        "ambiguous_jobs": ambiguous_jobs(jobs),
        "wall_s": wall,
        "first_feedback_s": first_failure if first_failure is not None else wall,
        "first_failure_s": first_failure,
        "runner_minutes": dict(minutes) if minutes is not None else None,
        "jobs": job_rows,
    }


# Lines of a job log start with an ISO timestamp; GitHub writes it, the step does not.
_STAMP = re.compile(r"^\d{4}-\d\d-\d\dT[\d:.]+Z ")
_STEP = re.compile(r"^##\[group\]Run (.*)$")
_CACHE_KEY = re.compile(r"^\s+key: (\S+)\s*$")
_CACHE_SIZE = re.compile(r"Cache Size: ~[\d.]+ MB \((\d+) B\)")
_RESTORED = re.compile(r"Cache restored from key: (\S+)")
_NOT_FOUND = re.compile(r"Cache not found for input keys")
_SAVED = re.compile(r"Cache saved (?:with key|successfully)")
_HIT_NOT_SAVING = re.compile(r"Cache hit occurred on the primary key")
_COMPILING = re.compile(r"^\s*Compiling (\S+) v")
_CHECKING = re.compile(r"^\s*Checking (\S+) v")
_FINISHED = re.compile(r"^\s*Finished `(\w+)` profile .* in (.+?)\s*$")
_METRICS = re.compile(r"^ci-metrics: (.*)$")
# actions/checkout fetches a branch as `+SHA:refs/remotes/origin/NAME` and a
# tag as `+SHA:refs/tags/NAME`.
_FETCH = re.compile(r"\bfetch\b.* origin \+([0-9a-f]{40}):refs/(remotes/origin|tags)/(\S+)\s*$")
# An action step's header lists its inputs under `with:` (and its
# environment under `env:`), one `  name: value` line each, before the
# group ends. An input left empty is not listed.
_INPUT = re.compile(r"^\s+([\w-]+): ?(.*?)\s*$")
_PYTEST = re.compile(r"^=+ (.*\b(?:passed|failed|error|errors)\b.*) in ([\d.]+)s\b")


def parse_job_log(text: str) -> dict[str, Any]:
    """What a job log says about its cargo cache, its compiles and its pytest runs.

    The log is split into steps at each `##[group]Run` header. For the
    cache, the state is "cold" when no key matched, "exact" when the
    primary key was restored, "partial" when a restore key was, and None
    when the log shows no cache step; the `ci-metrics:` line ci.yml's jobs
    print, when present, decides the state and adds the size of `target/`
    and of cargo's registry at the end of the job. That line can also say
    "unattempted" (the cache step was skipped, as after a failed checkout)
    or "unknown" (the cache step itself failed or was cancelled): neither
    is a cold cache, and neither is counted as one. Each step reports how many crates it
    compiled (a build) and checked (clippy or check), and cargo's own
    `Finished` lines.

    `fetched` lists the refs a checkout fetched (`+SHA:refs/...`), each
    with `inputs`: the `with:` inputs of the `actions/checkout` step that
    fetched it, or None when the fetch was made by any other step.
    `event_ref_evidence` decides which of them name the run's event ref.
    """
    steps: list[dict[str, Any]] = []
    current: dict[str, Any] = {"step": "(setup)", "compiled": 0, "checked": 0, "compiled_crates": [], "finished": [], "pytest": []}
    steps.append(current)
    cache: dict[str, Any] = {"state": None, "primary_key": None, "restored_key": None, "restored_bytes": None, "saved_bytes": None, "saved": None}
    metrics: dict[str, str] = {}
    fetched: list[dict[str, str]] = []
    in_cache_header = False
    # The header of an actions/checkout step: its `with:` inputs are read
    # into `checkout`, which the step's fetches then carry.
    in_checkout_header = False
    section: str | None = None
    checkout: dict[str, str] | None = None
    last_size: int | None = None
    for raw in text.splitlines():
        line = _STAMP.sub("", raw.lstrip("﻿"))
        step = _STEP.match(line)
        if step:
            current = {"step": step.group(1).strip(), "compiled": 0, "checked": 0, "compiled_crates": [], "finished": [], "pytest": []}
            steps.append(current)
            in_cache_header = step.group(1).startswith("actions/cache@")
            in_checkout_header = step.group(1).startswith("actions/checkout@")
            checkout = {} if in_checkout_header else None
            section = None
            continue
        if in_checkout_header and checkout is not None:
            if line.startswith("##[endgroup]"):
                in_checkout_header = False
            elif line.rstrip() in ("with:", "env:"):
                section = line.rstrip()[:-1]
            elif section == "with":
                given = _INPUT.match(line)
                if given:
                    checkout[given.group(1)] = given.group(2)
        if in_cache_header:
            key = _CACHE_KEY.match(line)
            if key and cache["primary_key"] is None:
                cache["primary_key"] = key.group(1)
            if line.startswith("##[endgroup]"):
                in_cache_header = False
        size = _CACHE_SIZE.search(line)
        if size:
            last_size = int(size.group(1))
        if _NOT_FOUND.search(line):
            cache["state"] = "cold"
        restored = _RESTORED.search(line)
        if restored:
            cache["restored_key"] = restored.group(1)
            cache["restored_bytes"] = last_size
            cache["state"] = "exact" if restored.group(1) == cache["primary_key"] else "partial"
            last_size = None
        if _HIT_NOT_SAVING.search(line):
            cache["saved"] = False
        if _SAVED.search(line):
            cache["saved"] = True
            if last_size is not None:
                cache["saved_bytes"] = last_size
            last_size = None
        compiling = _COMPILING.match(line)
        if compiling:
            current["compiled"] += 1
            current["compiled_crates"].append(compiling.group(1))
        if _CHECKING.match(line):
            current["checked"] += 1
        finished = _FINISHED.match(line)
        if finished:
            current["finished"].append({"profile": finished.group(1), "took": finished.group(2)})
        recorded = _METRICS.match(line)
        if recorded:
            for pair in recorded.group(1).split():
                key, sep, value = pair.partition("=")
                if sep:
                    metrics[key] = value
        fetch = _FETCH.search(line)
        if fetch:
            ref = {
                "sha": fetch.group(1),
                "type": "branch" if fetch.group(2) == "remotes/origin" else "tag",
                "name": fetch.group(3),
                "inputs": dict(checkout) if checkout is not None else None,
            }
            if ref not in fetched:
                fetched.append(ref)
        summary = _PYTEST.match(line)
        if summary:
            current["pytest"].append({"summary": summary.group(1).strip(), "seconds": float(summary.group(2))})
    cargo_steps = [
        {k: s[k] for k in ("step", "compiled", "checked", "finished")}
        for s in steps
        if s["compiled"] or s["checked"] or s["finished"]
    ]
    pytest_runs = [dict(step=s["step"], **p) for s in steps for p in s["pytest"]]
    # ci.yml's last step states the cache result from actions/cache's own
    # `cache-hit` output (#434), which outranks reading the action's log.
    if metrics.get("cargo-cache"):
        cache["state"] = metrics["cargo-cache"]
    return {"cache": cache, "cargo": cargo_steps, "pytest": pytest_runs, "metrics": metrics, "fetched": fetched}


# The version of the rule that turns logs into a push's evidence, recorded
# with it. A record of an earlier rule (which took any checkout of the run's
# head as evidence) is not trusted: `record_evidence` reads such a run's
# saved logs again under this one.
EVIDENCE_RULE = "event-ref/2"


def _ref_type(ref: str) -> tuple[str, str] | None:
    """("branch" or "tag", short name) of a full ref name, or None for any other ref."""
    for prefix, kind in (("refs/heads/", "branch"), ("refs/tags/", "tag")):
        if ref.startswith(prefix) and len(ref) > len(prefix):
            return kind, ref[len(prefix) :]
    return None


def event_ref_statements(run: dict[str, Any], parsed_log: dict[str, Any]) -> list[dict[str, Any]]:
    """What one job log states about the ref that triggered the run, its event ref.

    Two things in a log name the event ref, and nothing else is read as
    naming it:

    - the `ci-metrics:` line of ci.yml's jobs, which states the runner's
      `GITHUB_REF` and `GITHUB_SHA` (`ref=` and `sha=`): the event ref and
      commit themselves;
    - a fetch by an `actions/checkout` step whose inputs name no `ref`, in
      the run's own repository (no `repository` input, or the run's). By
      that action's contract such a step checks out the event's ref and
      commit (`github.ref`, `github.sha`), so the ref it fetched, and
      whether it fetched it as a branch or a tag, is the event ref.

    A checkout given a `ref`, or of another repository, may fetch any ref,
    a branch of the same name as a tag that triggered the run included, and
    a fetch outside actions/checkout (a `git fetch` of a later step) may
    too; neither states anything about the event ref, so neither is
    returned. Each statement is {"source": "ci-metrics" or "checkout",
    "type": "branch", "tag" or None (another kind of ref), "name", "sha",
    "head": whether it names the run's own `head_branch` and `head_sha`}.
    """
    out: list[dict[str, Any]] = []
    metrics = parsed_log.get("metrics") or {}
    if metrics.get("ref"):
        typed = _ref_type(metrics["ref"])
        kind, name = typed if typed else (None, metrics["ref"])
        sha = metrics.get("sha")
        out.append({"source": "ci-metrics", "type": kind, "name": name, "sha": sha})
    repository = ((run.get("repository") or {}).get("full_name") or "").lower()
    for ref in parsed_log.get("fetched") or []:
        inputs = ref.get("inputs")
        if inputs is None or inputs.get("ref"):
            continue
        named = inputs.get("repository")
        if named is not None and (not repository or named.lower() != repository):
            continue
        out.append({"source": "checkout", "type": ref["type"], "name": ref["name"], "sha": ref["sha"]})
    for statement in out:
        statement["head"] = (
            statement["type"] is not None
            and statement["name"] == run.get("head_branch")
            and statement["sha"] == run.get("head_sha")
        )
    return out


def event_ref_evidence(run: dict[str, Any], parsed_logs: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """The type of the ref that triggered the run, from every statement of it in the given logs.

    The event ref is one ref for the whole run, so every true statement of
    it (`event_ref_statements`) names the same ref, the run's head, as the
    same type. The result is that type only when there is at least one
    statement and all of them agree on it and name the run's head; a
    statement of another ref, of another commit, or of the other type
    makes the evidence a conflict, and a conflict is never resolved by a
    majority or by the order of the jobs. Returns {"type": "tag", "branch"
    or None, "statements": how many, "conflict": bool}.
    """
    statements = [st for log in parsed_logs for st in event_ref_statements(run, log)]
    types = {st["type"] for st in statements}
    conflict = bool(statements) and (len(types) != 1 or not all(st["head"] for st in statements))
    found = types.pop() if statements and not conflict else None
    return {"type": found, "statements": len(statements), "conflict": conflict}


def ref_type_from_logs(run: dict[str, Any], parsed_logs: Iterable[dict[str, Any]]) -> str | None:
    """The type of the run's event ref, "tag" or "branch", from the logs' consistent statements of it (`event_ref_evidence`); else None."""
    return event_ref_evidence(run, parsed_logs)["type"]


def push_evidence(run: dict[str, Any], jobs: list[dict[str, Any]], read_log: Any) -> dict[str, Any]:
    """The evidence that decides a push's kind, as `collect` records it in the run's file.

    `read_log(job)` returns the job's log text, or None when it cannot be
    read (expired, or never written). The log of every job that ran is
    read (shortest job first), not only the first that states the event
    ref, since a later one may contradict it; reading stops early only at
    a conflict, which no further log can resolve. The type is then
    `event_ref_evidence` over all the logs read. Returns {"rule":
    `EVIDENCE_RULE`, "type": "tag", "branch" or None, "conflict": bool,
    "jobs": the ids of the jobs whose logs state the event ref, "read": the
    ids of the logs read, "unread": the ids of jobs that ran but whose log
    could not be read}. Selection (`select_runs`) and `report` both take a
    push's kind from this one record, so a run is sampled as the kind it is
    reported as.
    """
    empty = {"rule": EVIDENCE_RULE, "type": None, "conflict": False, "jobs": [], "read": [], "unread": []}
    if run.get("event") != "push":
        return empty
    ran = [j for j in jobs if j.get("started_at") and j.get("completed_at") and j.get("conclusion") != "skipped"]
    ran.sort(key=lambda j: (seconds(j["started_at"], j["completed_at"]) or 0, j.get("id") or 0))
    parsed: list[dict[str, Any]] = []
    out = dict(empty, jobs=[], read=[], unread=[])
    for job in ran:
        text = read_log(job)
        if text is None:
            out["unread"].append(job.get("id"))
            continue
        out["read"].append(job.get("id"))
        log = parse_job_log(text)
        parsed.append(log)
        if event_ref_statements(run, log):
            out["jobs"].append(job.get("id"))
        if event_ref_evidence(run, parsed)["conflict"]:
            break
    found = event_ref_evidence(run, parsed)
    out["type"], out["conflict"] = found["type"], found["conflict"]
    return out


def junit_summary(xml_text: str, slowest: int = 25) -> dict[str, Any]:
    """Test counts, total time, per-file time, the slowest node IDs, and skip/xfail reasons.

    A node ID is rebuilt from the JUnit class name and test name as pytest
    writes them ("py-seqframe.tests.test_x.TestY" + "test_z[p]" ->
    "py-seqframe/tests/test_x.py::TestY::test_z[p]"), which is close enough
    to select the test again; a class name pytest could not map to a file
    is kept as it is.
    """
    root = ET.fromstring(xml_text)
    cases = []
    for case in root.iter("testcase"):
        node = node_id(case.get("classname", ""), case.get("name", ""))
        status, reason = "passed", None
        for child in case:
            if child.tag == "skipped":
                kind = child.get("type", "")
                status = "xfail" if "xfail" in kind else "skipped"
                reason = child.get("message", "")
            elif child.tag in ("failure", "error"):
                status = child.tag
        cases.append({"node": node, "seconds": float(case.get("time") or 0), "status": status, "reason": reason})
    per_file: dict[str, float] = defaultdict(float)
    for c in cases:
        per_file[c["node"].split("::", 1)[0]] += c["seconds"]
    counts: dict[str, int] = defaultdict(int)
    for c in cases:
        counts[c["status"]] += 1
    reasons: dict[tuple[str, str], list[str]] = defaultdict(list)
    for c in cases:
        if c["status"] in ("skipped", "xfail"):
            reasons[(c["status"], c["reason"] or "(no reason)")].append(c["node"])
    return {
        "tests": len(cases),
        "counts": dict(counts),
        "total_s": sum(c["seconds"] for c in cases),
        "slowest": sorted(({"node": c["node"], "seconds": c["seconds"]} for c in cases), key=lambda c: -c["seconds"])[:slowest],
        "files": sorted(({"file": f, "seconds": s} for f, s in per_file.items()), key=lambda f: -f["seconds"]),
        "skips": [
            {"status": status, "reason": reason, "count": len(nodes), "nodes": sorted(nodes)}
            for (status, reason), nodes in sorted(reasons.items(), key=lambda kv: (-len(kv[1]), kv[0]))
        ],
    }


def node_id(classname: str, name: str) -> str:
    """A pytest node ID from a JUnit class name and test name."""
    parts = classname.split(".")
    # A notebook item (tutorials/conftest.py) is named after its file.
    if len(parts) > 1 and parts[-1] == "ipynb":
        return f"{'/'.join(parts[:-1])}.ipynb::{name}"
    # The module is the last part that starts with "test_" (or "conftest");
    # what follows it is a class nesting.
    for i in range(len(parts) - 1, -1, -1):
        if parts[i].startswith("test_") or parts[i].endswith("_test"):
            path = "/".join(parts[: i + 1]) + ".py"
            return "::".join([path, *parts[i + 1 :], name])
    return f"{classname}::{name}" if classname else name


# The kinds `collect` reads on a query of its own. The API filters pushes by
# ref name, not by ref type, so `event=push&branch=<default>` reads the
# pushes named like the default branch and keeps the "main" ones, and one
# query of every push keeps `--runs` of each of `PUSH_KINDS`. Each candidate
# push is classified from its own evidence (`classify`, see
# `push_evidence`) before it counts against any kind's quota. Any other
# event is its own kind (`run_kind` returns the event's name): each event
# GitHub documents as able to trigger a workflow is read on an `event=`
# query of its own, but only when the API's counts show runs that none of
# the named queries covers; a last unfiltered query looks for events
# missing from this list.
NAMED_KINDS = ("main", "pr", *PUSH_KINDS, "dispatch")
OTHER_EVENTS = (
    "branch_protection_rule", "check_run", "check_suite", "create", "delete", "deployment",
    "deployment_status", "discussion", "discussion_comment", "fork", "gollum", "issue_comment",
    "issues", "label", "merge_group", "milestone", "page_build", "public", "pull_request_review",
    "pull_request_review_comment", "pull_request_target", "registry_package", "release",
    "repository_dispatch", "schedule", "status", "watch", "workflow_run",
)  # fmt: skip


def select_runs(
    list_runs: Any, default_branch: str, runs: int, max_scan: int, per_page: int = 100, classify: Any = None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The latest `runs` completed runs of each kind of one workflow, and how far each kind was read.

    `list_runs(params, page)` returns one page of the API's run list for
    the query `params` ({"total_count": ..., "workflow_runs": [...]}). Each
    kind is paged through on its own query, reading at most `max_scan` runs,
    so that many pull-request runs cannot hide the runs of `main`.
    `classify(run)` returns the ref type ("tag", "branch" or None) the
    run's own evidence shows (`push_evidence`); it is asked once per push
    read, before the run counts against a kind, so a push is selected as
    the kind `report` will give it (`run_kind`). Without `classify` every
    push is "push-unknown".

    Each coverage record says, for one query: `available`, how many
    completed runs the API counts for the query (None where it cannot
    tell); `scanned`, how many runs it read; `seen`, how many of those were
    of its kinds; `kept`; `others_seen`, the runs it read of kinds it does
    not keep, per kind (a push named like the default branch whose ref type
    no evidence shows is "push-unknown", not "main"); and `stopped`, why
    reading stopped: "found" (`runs` kept of each kind, or every counted run
    seen), "end" (the history ended), "max_scan" (the budget ran out first)
    or "api_limit" (the API stopped listing before its own `total_count`; a
    filtered list returns at most 1000 runs). `truncated` is true for the
    last two: runs of the kind may exist that were not read. The query of
    every push ("push") and the unfiltered query ("other": events missing
    from `OTHER_EVENTS`) read several kinds; each kind they read is given a
    record of its own too, marked `part_of` the query, with `available`
    unknown (None), since the API counts none of them apart, and `seen` the
    runs of that kind the query read.
    """
    selected: dict[Any, dict[str, Any]] = {}
    coverage: list[dict[str, Any]] = []
    evidence: dict[Any, str | None] = {}

    def kind_of(run: dict[str, Any]) -> str:
        if run.get("event") == "push" and classify is not None:
            if run["id"] not in evidence:
                evidence[run["id"]] = classify(run)
            return run_kind(run, default_branch, evidence[run["id"]])
        return run_kind(run, default_branch)

    def read(name: str, params: dict[str, str], available: int | None, accepts: Any, total: int | None = None, wanted: tuple[str, ...] | None = None) -> dict[str, Any]:
        # `wanted`: the kinds of which `runs` each end the read. A query of
        # several kinds (or of unnamed ones, None) also ends once it has seen
        # every run of them the API counts.
        kept: dict[str, int] = defaultdict(int)
        seen_by_kind: dict[str, int] = defaultdict(int)
        others: dict[str, int] = defaultdict(int)
        scanned = seen = 0
        stopped = "end" if available == 0 else None
        page = 1
        while stopped is None:
            resp = list_runs(params, page)
            batch = resp.get("workflow_runs") or []
            if total is None:
                total = resp.get("total_count")
            for run in batch:
                if scanned >= max_scan:
                    stopped = "max_scan"
                    break
                scanned += 1
                kind = kind_of(run)
                if not accepts(kind):
                    others[kind] += 1
                    continue
                seen += 1
                seen_by_kind[kind] += 1
                if kept[kind] < runs and run["id"] not in selected:
                    kept[kind] += 1
                    selected[run["id"]] = run
                all_kept = wanted is not None and all(kept[k] >= runs for k in wanted)
                all_seen = (wanted is None or len(wanted) > 1) and available is not None and seen >= available
                if all_kept or all_seen:
                    stopped = "found"
                    break
            if stopped is not None:
                break
            if len(batch) < per_page:
                # A short page ends the list. It ended early when the API
                # counted more runs than it listed (a filtered list stops at 1000).
                stopped = "api_limit" if total is not None and scanned < total else "end"
            elif scanned >= max_scan:
                stopped = "end" if total is not None and scanned >= total else "max_scan"
            page += 1
        record = {
            "kind": name, "query": params, "available": available, "scanned": scanned, "seen": seen,
            "kept": sum(kept.values()), "others_seen": dict(sorted(others.items())), "stopped": stopped,
            "truncated": stopped in ("max_scan", "api_limit"),
        }  # fmt: skip
        coverage.append(record)
        # A query of several kinds keeps each under the kind's own name.
        parts = set(kept) | set(seen_by_kind) | (set(wanted) if wanted is not None and len(wanted) > 1 else set())
        for kind in sorted(parts - {name}):
            coverage.append({**record, "kind": kind, "available": None, "seen": seen_by_kind.get(kind, 0), "kept": kept.get(kind, 0), "others_seen": {}, "part_of": name})
        return record

    def count(params: dict[str, str]) -> int | None:
        return list_runs(params, 1).get("total_count")

    main_q, push_q, pr_q, dispatch_q = {"event": "push", "branch": default_branch}, {"event": "push"}, {"event": "pull_request"}, {"event": "workflow_dispatch"}
    totals = {name: count(q) for name, q in (("main", main_q), ("push", push_q), ("pr", pr_q), ("dispatch", dispatch_q), ("all", {}))}
    # The main query counts pushes by name; which of them are "main" only
    # their evidence says, so it is never ended by having seen them all.
    read("main", main_q, totals["main"], lambda k: k == "main", totals["main"], ("main",))
    read("pr", pr_q, totals["pr"], lambda k: k == "pr", totals["pr"], ("pr",))
    # Every push is read: a push named like the default branch can be a
    # tag or of unknown type. The API counts none of the kinds apart.
    read("push", push_q, 0 if totals["push"] == 0 else None, lambda k: k in PUSH_KINDS, totals["push"], PUSH_KINDS)
    read("dispatch", dispatch_q, totals["dispatch"], lambda k: k == "dispatch", totals["dispatch"], ("dispatch",))
    others = _minus(totals["all"], totals["push"], totals["pr"], totals["dispatch"])
    if others != 0:
        for event in OTHER_EVENTS:
            n = count({"event": event})
            if n:
                read(event, {"event": event}, n, lambda k, e=event: k == e, n, (event,))
                others = _minus(others, n)
    known = (*NAMED_KINDS, *OTHER_EVENTS)
    read("other", {}, others, lambda k: k not in known, totals["all"])
    return list(selected.values()), coverage


def _minus(total: int | None, *parts: int | None) -> int | None:
    """`total` less `parts`, never below zero, or None when any count is unknown."""
    if total is None or any(p is None for p in parts):
        return None
    return max(total - sum(p for p in parts if p is not None), 0)


# --------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------


def _fmt(value: float | None, unit: str = "s") -> str:
    if value is None:
        return "n/a"
    if unit == "s":
        return f"{value / 60:.1f} min" if value >= 120 else f"{value:.0f} s"
    return f"{value:.0f}"


def _p(values: list[float]) -> tuple[float | None, float | None]:
    return percentile(values, 50), percentile(values, 95)


def load(data_dir: Path) -> dict[str, Any]:
    """The raw data `collect` wrote.

    Only the runs `meta.json` lists (`run_ids`) are read, so a file left in
    `runs/` by anything else never enters the report; a listed run whose
    file is missing is an error. A collection from before `run_ids` was
    recorded is read whole.
    """
    meta = json.loads((data_dir / "meta.json").read_text())
    if "run_ids" in meta:
        paths = [data_dir / "runs" / f"{run_id}.json" for run_id in meta["run_ids"]]
        missing = [str(p) for p in paths if not p.exists()]
        if missing:
            raise FileNotFoundError(f"meta.json lists runs whose files are missing: {', '.join(missing)}")
    else:
        paths = sorted((data_dir / "runs").glob("*.json"))
    runs = []
    for path in paths:
        record = json.loads(path.read_text())
        log_dir = data_dir / "logs" / str(record["run"]["id"])
        logs = {}
        for job in record["jobs"]:
            log = log_dir / f"{job['id']}.txt"
            if log.exists():
                logs[job["id"]] = parse_job_log(log.read_text(errors="replace"))
        record["parsed_logs"] = logs
        junit = {}
        for xml in sorted((data_dir / "junit" / str(record["run"]["id"])).glob("**/*.xml")):
            junit[str(xml.relative_to(data_dir / "junit" / str(record["run"]["id"])))] = junit_summary(xml.read_text())
        record["junit"] = junit
        runs.append(record)
    extra = {}
    for name in ("scan", "caches", "cache_usage", "rulesets", "branch_rules", "branch_protection"):
        path = data_dir / f"{name}.json"
        if path.exists():
            extra[name] = json.loads(path.read_text())
    return {"meta": meta, "runs": runs, **extra}


def record_evidence(record: dict[str, Any]) -> str | None:
    """A collected run's push evidence: what `collect` recorded when it selected the run, the same that decided its kind then.

    Only a record made under the current rule (`EVIDENCE_RULE`) is taken
    as it is. A collection from before `collect` recorded evidence, or one
    recorded under an earlier rule (which took any checkout of the run's
    head as evidence, see `event_ref_statements`), is read again from all
    of the run's saved logs under the current rule. A collection's
    `refs.json`, written by an earlier collector, is never evidence:
    today's refs do not say what a ref was.
    """
    recorded = record.get("ref_evidence")
    if isinstance(recorded, dict) and recorded.get("rule") == EVIDENCE_RULE:
        return recorded.get("type")
    return ref_type_from_logs(record["run"], record["parsed_logs"].values())


def summarise(data: dict[str, Any]) -> dict[str, Any]:
    """Every figure of the report, computed from the raw data."""
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for record in data["runs"]:
        evidence = record_evidence(record)
        metrics = run_metrics(record["run"], record["jobs"], data["meta"].get("default_branch", "main"), evidence)
        metrics["ref_evidence"] = "log" if evidence else None
        metrics["logs"] = record["parsed_logs"]
        metrics["junit"] = record["junit"]
        groups[(record["run"].get("name") or str(record["run"].get("workflow_id")), metrics["kind"], metrics["shape"])].append(metrics)
    out = []
    for (workflow, kind, shape), runs in sorted(groups.items()):
        # A cancelled run stopped early; its times describe the cancellation.
        timed = [r for r in runs if r["conclusion"] in ("success", "failure")]
        # Run-level figures only from an attempt that ran every job (`run_metrics`).
        whole = [r for r in timed if r["attempt_scope"] == "full"]
        group: dict[str, Any] = {
            "workflow": workflow,
            "kind": kind,
            "shape": shape,
            "runs": len(runs),
            "timed_runs": len(timed),
            "whole_attempts": len(whole),
            "attempt_scopes": dict(_count(r["attempt_scope"] for r in timed)),
            "conclusions": dict(_count(r["conclusion"] for r in runs)),
            "first_run": min(r["created_at"] for r in runs),
            "last_run": max(r["created_at"] for r in runs),
            "head_shas": sorted({r["head_sha"] for r in runs}),
            # Which run, at which commit, each figure of the group comes from.
            "provenance": [
                {k: r[k] for k in ("id", "run_attempt", "attempt_scope", "attempt_start", "carried_jobs", "event", "head_branch", "head_sha", "created_at", "conclusion", "ref_evidence")}
                for r in sorted(runs, key=lambda r: (r["created_at"] or "", r["id"] or 0))
            ],
            "ambiguous_jobs": sorted({name for r in runs for name in r["ambiguous_jobs"]}),
        }
        for key in ("wall_s", "first_feedback_s"):
            group[key] = _p([r[key] for r in whole if r[key] is not None])
        minutes: dict[str, list[float]] = defaultdict(list)
        for r in whole:
            for os_name, m in (r["runner_minutes"] or {}).items():
                minutes[os_name].append(m)
        group["runner_minutes"] = {os_name: _p(v) for os_name, v in sorted(minutes.items())}
        jobs: dict[str, dict[str, Any]] = {}
        for r in timed:
            for job in r["jobs"]:
                if job["conclusion"] == "skipped":
                    continue
                j = jobs.setdefault(job["name"], {"queue": [], "execution": [], "steps": defaultdict(list), "cache": defaultdict(list), "cargo": defaultdict(list), "pytest": defaultdict(list)})
                if job["queue_s"] is not None:
                    j["queue"].append(job["queue_s"])
                if job["execution_s"] is not None:
                    j["execution"].append(job["execution_s"])
                for step in job["steps"]:
                    if step["seconds"] is not None and step["conclusion"] != "skipped":
                        j["steps"][step["name"]].append(step["seconds"])
                log = r["logs"].get(job["id"])
                if log:
                    c = log["cache"]
                    j["cache"]["state"].append(c["state"] or "none")
                    if c["restored_bytes"] is not None:
                        j["cache"]["restored_bytes"].append(c["restored_bytes"])
                    if c["saved_bytes"] is not None:
                        j["cache"]["saved_bytes"].append(c["saved_bytes"])
                    if "target_kib" in log["metrics"]:
                        j["cache"]["target_bytes"].append(int(log["metrics"]["target_kib"]) * 1024)
                    for cargo in log["cargo"]:
                        j["cargo"][cargo["step"]].append(cargo["compiled"] + cargo["checked"])
                    for p in log["pytest"]:
                        j["pytest"][p["step"]].append(p["seconds"])
                    # Execution split by cache state: a cold build is the slow case.
                    if job["execution_s"] is not None:
                        j.setdefault("by_cache", defaultdict(list))[c["state"] or "none"].append(job["execution_s"])
        group["jobs"] = {
            name: {
                "n": len(j["execution"]),
                "queue_s": _p(j["queue"]),
                "execution_s": _p(j["execution"]),
                "execution_by_cache_s": {k: (len(v), *_p(v)) for k, v in sorted(j.get("by_cache", {}).items())},
                "cache_states": dict(_count(j["cache"]["state"])),
                "cache_restored_bytes": _p(j["cache"]["restored_bytes"]),
                "cache_saved_bytes": _p(j["cache"]["saved_bytes"]),
                "target_bytes": _p(j["cache"]["target_bytes"]),
                "steps": {s: _p(v) for s, v in j["steps"].items()},
                "crates_built": {s: _p(v) for s, v in j["cargo"].items()},
                "pytest_s": {s: _p(v) for s, v in j["pytest"].items()},
            }
            for name, j in sorted(jobs.items())
        }
        # The newest run that has JUnit reports stands for the group.
        reported = [r for r in runs if r["junit"]]
        newest = max(reported, key=lambda r: (r["created_at"], r["id"])) if reported else None
        group["junit_run"] = newest["id"] if newest else None
        group["junit"] = newest["junit"] if newest else {}
        out.append(group)
    return {
        "meta": data["meta"],
        "groups": out,
        "scan": data.get("scan"),
        "caches": _cache_summary(data.get("caches"), data.get("cache_usage")),
        "rules": {k: data.get(k) for k in ("rulesets", "branch_rules", "branch_protection")},
    }


def _count(items: Iterable[Any]) -> dict[Any, int]:
    counts: dict[Any, int] = defaultdict(int)
    for item in items:
        counts[item] += 1
    return counts


def _unavailable(response: Any) -> str | None:
    """Why a response `GitHub.optional` saved could not be read, or None when it was read."""
    if isinstance(response, dict) and "unavailable" in response:
        return str(response["unavailable"])
    return None


def _cache_summary(caches: Any, usage: Any) -> dict[str, Any] | None:
    """The cache inventory as collected: its entries when GitHub listed them, else why it did not.

    A list that could not be read (`GitHub.optional`'s record of an HTTP
    error) or that does not hold an `actions_caches` list is reported as
    unavailable, with `entries` None, never as an empty inventory: only a
    list GitHub returned is evidence of how many caches there were. Cache
    usage is reported the same way, apart from the list.
    """
    if caches is None:
        return None
    reason = _unavailable(caches)
    if reason is None and not (isinstance(caches, dict) and isinstance(caches.get("actions_caches"), list)):
        reason = "unexpected response: no `actions_caches` list"
    usage_reason = _unavailable(usage)
    summary: dict[str, Any] = {
        "available": reason is None,
        "unavailable": reason,
        "total_count": None,
        "entries": None,
        "usage": None if usage_reason else usage,
        "usage_unavailable": usage_reason,
    }
    if reason is None:
        entries = caches["actions_caches"]
        summary["total_count"] = caches.get("total_count")
        summary["entries"] = [
            {k: e.get(k) for k in ("key", "ref", "size_in_bytes", "created_at", "last_accessed_at")}
            for e in sorted(entries, key=lambda e: -(e.get("size_in_bytes") or 0))
        ]
    return summary


def _mb(value: float | None) -> str:
    return "n/a" if value is None else f"{value / 1e6:.0f} MB"


def markdown(summary: dict[str, Any], slowest: int = 15, provenance_only: bool = False) -> str:
    """The report as Markdown; with `provenance_only`, only which runs and commits it covers.

    Each group lists its runs: the run (linked), its attempt, event, ref,
    full head commit, creation time and conclusion, so that every figure can
    be traced to the exact commits it was measured on.
    """
    meta = summary["meta"]
    repo = meta["repo"]
    lines = [
        f"# CI baseline: {repo}" + (" (run provenance)" if provenance_only else ""),
        "",
        f"Collected {meta['collected_at']} by `tools/ci_baseline.py collect` "
        f"(at most {meta['runs_per_kind']} completed runs per workflow and kind; logs: {meta['logs']}, JUnit: {meta['junit']}).",
        "P50 / P95 per group; `n/a` means the data does not contain the figure." if not provenance_only else "Each group lists the runs it is computed from, with their exact head commits; the figures are in the full report.",
        "",
        "Run kinds: `pr`, `dispatch`, an event's own name, and for a push `main`, `branch` or `tag` only on the run's own evidence "
        "of the ref that triggered it: the `ref=` of ci.yml's `ci-metrics:` line, or a fetch by an `actions/checkout` step given "
        "no `ref` in the run's own repository, which by that action's contract checks out the triggering ref (a branch named like "
        "the default branch is `main`). A checkout given a `ref`, of another repository, or a fetch by any other step is no evidence. "
        "Without evidence, as when the logs have expired, or when the logs' statements disagree, a push is `push-unknown`, whatever its ref's name; "
        "the repository's refs today are not evidence of what a ref was when the run started.",
        "",
        "Attempts: a run is measured by its latest attempt. Its wall time and first feedback count from that attempt's start "
        "(`created_at` for a first attempt, `run_started_at` for a re-run). A re-run of only some jobs carries the others over "
        "from an earlier attempt, so it has no wall time, first feedback or runner minutes (`partial`); its jobs keep their own "
        "execution and step times, and a carried-over job has no queue time.",
        "",
        "## Collection coverage",
        "",
    ]
    scan = summary.get("scan")
    if scan is None:
        lines += ["Not recorded (`scan.json` is missing): whether each kind's history was read to the end is unknown.", ""]
    else:
        truncated = [(wf, c) for wf, cs in scan.items() for c in cs if c["truncated"] and not c.get("part_of")]
        lines += [
            "Each kind was read on its own query. *Available* is the API's count of completed runs (`?` where it cannot tell); "
            "a truncated kind stopped before its history ended, so it may hold runs that were not read. "
            "A kind shown as part of a query (`push`: every push) was read by that query. *Seen* is how many runs of the kind the query read, "
            "each push classified by its own evidence before it counted; *other kinds read* are the runs a query read but does not keep "
            "(for `main`, pushes named like the default branch whose evidence shows a tag or nothing).",
            "",
            "| Workflow | Kind | Kept | Seen | Available | Scanned | Stopped | Other kinds read |",
            "| --- | --- | --- | --- | --- | --- | --- | --- |",
        ]
        for wf, cs in sorted(scan.items()):
            for c in cs:
                avail = "?" if c["available"] is None else str(c["available"])
                stop = f"**{c['stopped']} (truncated)**" if c["truncated"] else str(c["stopped"])
                kind = f"{c['kind']} (of {c['part_of']})" if c.get("part_of") else c["kind"]
                if c["kind"] == "tag" and c.get("query") == {"event": "push"} and not c.get("part_of"):
                    # A collector before R2-F2 named its query of every push "tag".
                    kind = "push (recorded as `tag` by an older collector)"
                seen = "?" if c.get("seen") is None else str(c["seen"])
                others = ", ".join(f"{k} {n}" for k, n in (c.get("others_seen") or {}).items()) or "-"
                lines.append(f"| {wf} | {kind} | {c['kept']} | {seen} | {avail} | {c['scanned']} | {stop} | {others} |")
        lines += ["", f"{len(truncated)} truncated kind(s)." if truncated else "No kind was truncated.", ""]
        unknown = {wf: c["seen"] for wf, cs in sorted(scan.items()) for c in cs if c["kind"] == "push-unknown" and c.get("part_of") and c.get("seen")}
        if unknown:
            lines += [
                "Pushes whose ref type no evidence shows: "
                + ", ".join(f"{wf} {n}" for wf, n in unknown.items())
                + ". Each may have been a push to the default branch, another branch or a tag, so those kinds could not be sampled among them.",
                "",
            ]
    for g in summary["groups"]:
        lines += [
            f"## {g['workflow']} · {g['kind']} · {g['shape']}",
            "",
            f"{g['runs']} runs ({', '.join(f'{k}: {v}' for k, v in sorted(g['conclusions'].items(), key=lambda kv: str(kv[0])))}), "
            f"{g['first_run']} to {g['last_run']}; {g['timed_runs']} succeeded or failed and are timed"
            + _attempts_note(g)
            + ".",
            "",
        ]
        if g["ambiguous_jobs"]:
            lines += [
                "Ambiguous: a run of this group holds more than one job named "
                + ", ".join(f"`{n}`" for n in g["ambiguous_jobs"])
                + "; the API does not tell those matrix entries apart, so a change to them would not split the group.",
                "",
            ]
        lines += ["| Run | Attempt | Event | Ref | Ref type from | Head commit | Created | Conclusion |", "| --- | --- | --- | --- | --- | --- | --- | --- |"]
        for r in g.get("provenance", []):
            link = f"[{r['id']}](https://github.com/{repo}/actions/runs/{r['id']})"
            lines.append(
                f"| {link} | {_attempt_cell(r)} | {r['event']} | `{r['head_branch']}` | "
                f"{r['ref_evidence'] or '-'} | `{r['head_sha']}` | {r['created_at']} | {r['conclusion']} |"
            )
        lines.append("")
        if provenance_only:
            continue
        lines += [
            "| Figure | P50 | P95 |",
            "| --- | --- | --- |",
            f"| Wall time (attempt start → last job done) | {_fmt(g['wall_s'][0])} | {_fmt(g['wall_s'][1])} |",
            f"| First useful feedback | {_fmt(g['first_feedback_s'][0])} | {_fmt(g['first_feedback_s'][1])} |",
        ]
        for os_name, (p50, p95) in g["runner_minutes"].items():
            lines.append(f"| Runner minutes, {os_name} | {_fmt(p50, '')} | {_fmt(p95, '')} |")
        lines += ["", "| Job | n | Queue P50 / P95 | Execution P50 / P95 | Cache states | Restored / saved P50 | target/ at end P50 |", "| --- | --- | --- | --- | --- | --- | --- |"]
        for name, j in g["jobs"].items():
            states = ", ".join(f"{k} {v}" for k, v in sorted(j["cache_states"].items())) or "no log"
            lines.append(
                f"| {name} | {j['n']} | {_fmt(j['queue_s'][0])} / {_fmt(j['queue_s'][1])} | "
                f"{_fmt(j['execution_s'][0])} / {_fmt(j['execution_s'][1])} | {states} | "
                f"{_mb(j['cache_restored_bytes'][0])} / {_mb(j['cache_saved_bytes'][0])} | {_mb(j['target_bytes'][0])} |"
            )
        for name, j in g["jobs"].items():
            lines += ["", f"### {name}", "", "| Step | P50 | P95 |", "| --- | --- | --- |"]
            for step, (p50, p95) in sorted(j["steps"].items(), key=lambda kv: -(kv[1][1] or 0)):
                lines.append(f"| {step} | {_fmt(p50)} | {_fmt(p95)} |")
            if j["execution_by_cache_s"]:
                lines += ["", "Execution by cargo cache state: " + "; ".join(f"{k}: n={n}, P50 {_fmt(p50)}, P95 {_fmt(p95)}" for k, (n, p50, p95) in j["execution_by_cache_s"].items()) + "."]
            if j["crates_built"]:
                lines += ["", "Crates compiled or checked per cargo invocation (P50 / P95):", ""]
                lines += [f"- `{step}`: {_fmt(p50, '')} / {_fmt(p95, '')}" for step, (p50, p95) in j["crates_built"].items()]
            if j["pytest_s"]:
                lines += ["", "pytest's own duration (P50 / P95):", ""]
                lines += [f"- `{step}`: {_fmt(p50)} / {_fmt(p95)}" for step, (p50, p95) in j["pytest_s"].items()]
        if g["junit"]:
            lines += ["", f"### Tests (JUnit of run {g['junit_run']})"]
            for name, ju in sorted(g["junit"].items()):
                lines += ["", f"`{name}`: {ju['tests']} tests ({', '.join(f'{k} {v}' for k, v in sorted(ju['counts'].items()))}), {_fmt(ju['total_s'])} in total.", "", "| Slowest node ID | Time |", "| --- | --- |"]
                lines += [f"| `{t['node']}` | {t['seconds']:.1f} s |" for t in ju["slowest"][:slowest]]
                if ju["skips"]:
                    lines += ["", "| Skip / xfail | Reason | Tests |", "| --- | --- | --- |"]
                    lines += [f"| {s['status']} | {s['reason']} | {s['count']} |" for s in ju["skips"]]
        lines.append("")
    if not provenance_only:
        caches = summary["caches"]
        lines += ["## Actions caches", ""]
        if caches is None:
            lines.append("Not collected.")
        else:
            if caches.get("usage_unavailable"):
                lines.append(f"Usage: unavailable ({caches['usage_unavailable']}).")
            elif caches["usage"] is None:
                lines.append("Usage: not collected.")
            else:
                lines.append(f"Usage: `{json.dumps(caches['usage'])}`.")
            lines.append("")
            if not caches.get("available", True):
                lines.append(
                    f"Cache inventory unavailable ({caches['unavailable']}): the cache list could not be read, "
                    "so this report does not say which caches existed. This is not an empty inventory."
                )
            elif not caches["entries"]:
                lines.append("GitHub listed no Actions caches: the inventory was read and was empty.")
            else:
                total = caches.get("total_count")
                if isinstance(total, int) and total > len(caches["entries"]):
                    lines += [f"{len(caches['entries'])} of the {total} caches GitHub holds were listed (`collect` reads one page of the list), so the table is not the whole inventory.", ""]
                lines += ["| Key | Ref | Size | Last accessed |", "| --- | --- | --- | --- |"]
                lines += [f"| `{e['key']}` | {e['ref']} | {_mb(e['size_in_bytes'])} | {e['last_accessed_at']} |" for e in caches["entries"]]
        lines.append("")
    lines += ["## Rulesets and branch protection", ""]
    for key, value in summary["rules"].items():
        lines.append(f"- {key}: `{json.dumps(value)}`" if value is not None else f"- {key}: not collected")
    protection = summary["rules"].get("branch_protection")
    if isinstance(protection, dict) and str(protection.get("unavailable", "")).startswith("HTTP 404"):
        lines += [
            "",
            "GitHub answers HTTP 404 for the branch protection both when the branch is not protected and when the token "
            "may not read its protection (that needs admin rights), so this response does not say which.",
        ]
    lines.append("")
    return "\n".join(lines)


def _attempts_note(g: dict[str, Any]) -> str:
    """How many of a group's timed runs give its run-level figures, when not all do."""
    scopes = g.get("attempt_scopes") or {}
    left_out = {k: n for k, n in sorted(scopes.items()) if k != "full"}
    if not left_out:
        return ""
    labels = {"partial": ("partial re-run", "partial re-runs"), "unknown": ("re-run whose start is unknown", "re-runs whose start is unknown")}
    what = " or ".join(f"{n} {labels.get(k, (k, k))[n != 1]}" for k, n in left_out.items())
    return (
        f"; wall time, first feedback and runner minutes come from the {g['whole_attempts']} whose latest attempt ran every job, "
        f"not from {what} (see Attempts above)"
    )


def _attempt_cell(r: dict[str, Any]) -> str:
    attempt = "?" if r.get("run_attempt") is None else str(r["run_attempt"])
    scope = r.get("attempt_scope")
    if scope == "partial":
        return f"{attempt} (partial: {r.get('carried_jobs')} jobs carried over)"
    if scope == "unknown":
        return f"{attempt} (start unknown)"
    if r.get("run_attempt") not in (None, 1):
        return f"{attempt} (from {r.get('attempt_start')})"
    return attempt


# --------------------------------------------------------------------------
# Collection (network)
# --------------------------------------------------------------------------


class GitHub:
    def __init__(self, token: str | None):
        self.token = token

    def request(self, url: str, raw: bool = False) -> Any:
        if not url.startswith("http"):
            url = API + url
        req = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "ci-baseline"})
        if self.token:
            # Not forwarded on redirect: log and artifact downloads redirect
            # to signed storage URLs that refuse a second credential.
            req.add_unredirected_header("Authorization", f"Bearer {self.token}")
        with urllib.request.urlopen(req, timeout=120) as resp:
            body = resp.read()
        return body if raw else json.loads(body)

    def optional(self, url: str) -> Any:
        """The response, or a record of why it could not be read (403, 404, ...)."""
        try:
            return self.request(url)
        except urllib.error.HTTPError as e:
            return {"unavailable": f"HTTP {e.code} {e.reason}"}


class _RunFiles:
    """A run's jobs and job logs, each read from GitHub at most once."""

    def __init__(self, gh: GitHub, repo: str):
        self.gh, self.repo = gh, repo
        self._jobs: dict[Any, list[dict[str, Any]]] = {}
        self._logs: dict[tuple[Any, Any], bytes | None] = {}

    def jobs(self, run_id: Any) -> list[dict[str, Any]]:
        if run_id not in self._jobs:
            jobs: list[dict[str, Any]] = []
            page = 1
            while True:
                batch = self.gh.request(f"/repos/{self.repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100&page={page}")["jobs"]
                jobs += batch
                if len(batch) < 100:
                    break
                page += 1
            self._jobs[run_id] = jobs
        return self._jobs[run_id]

    def forget(self, run_id: Any) -> None:
        """Drop a run's logs once they are saved (its jobs stay, for a later query)."""
        for key in [k for k in self._logs if k[0] == run_id]:
            del self._logs[key]

    def has_log(self, run_id: Any, job_id: Any) -> bool:
        return self._logs.get((run_id, job_id)) is not None

    def log(self, run_id: Any, job_id: Any) -> bytes | None:
        if (run_id, job_id) not in self._logs:
            try:
                self._logs[(run_id, job_id)] = self.gh.request(f"/repos/{self.repo}/actions/jobs/{job_id}/logs", raw=True)
            except urllib.error.HTTPError as e:
                # Logs expire (90 days by default) and need a token.
                print(f"no log for job {job_id} of run {run_id}: HTTP {e.code}", file=sys.stderr)
                self._logs[(run_id, job_id)] = None
        return self._logs[(run_id, job_id)]

    def log_text(self, run_id: Any, job_id: Any) -> str | None:
        data = self.log(run_id, job_id)
        return None if data is None else data.decode("utf-8", errors="replace")


def collect(args: argparse.Namespace) -> int:
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token:
        print("warning: no GH_TOKEN or GITHUB_TOKEN; unauthenticated requests are limited to 60 an hour, and logs need a token", file=sys.stderr)
    out = Path(args.out)
    # One collection per directory: `report` reads what is there, so runs,
    # logs or JUnit reports of an earlier collection would join this one's.
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        print(f"error: {out} exists and is not an empty directory; collect into a new one", file=sys.stderr)
        return 2
    gh = GitHub(token)
    (out / "runs").mkdir(parents=True, exist_ok=True)
    repo = args.repo
    info = gh.request(f"/repos/{repo}")
    default_branch = info["default_branch"]
    workflows = gh.request(f"/repos/{repo}/actions/workflows?per_page=100")["workflows"]
    scan: dict[str, list[dict[str, Any]]] = {}
    run_ids: list[Any] = []
    for wf in workflows:

        def list_runs(params: dict[str, str], page: int, wf_id: Any = wf["id"]) -> Any:
            query = urllib.parse.urlencode({**params, "status": "completed", "per_page": 100, "page": page})
            return gh.request(f"/repos/{repo}/actions/workflows/{wf_id}/runs?{query}")

        # A push's kind comes from its own logs (`push_evidence`), read while
        # selecting, before the run counts against a kind; the jobs and
        # logs read for it are kept and saved with the run if it is selected.
        files = _RunFiles(gh, repo)
        evidence: dict[Any, dict[str, Any]] = {}

        def classify(run: dict[str, Any]) -> str | None:
            evidence[run["id"]] = push_evidence(run, files.jobs(run["id"]), lambda job, rid=run["id"]: files.log_text(rid, job["id"]))
            return evidence[run["id"]]["type"]

        selected, coverage = select_runs(list_runs, default_branch, args.runs, args.max_scan, classify=classify)
        scan[wf["name"]] = coverage
        for run in selected:
            run_ids.append(run["id"])
            jobs = files.jobs(run["id"])
            artifacts = gh.optional(f"/repos/{repo}/actions/runs/{run['id']}/artifacts?per_page=100")
            record: dict[str, Any] = {"run": run, "jobs": jobs, "artifacts": artifacts}
            if run["id"] in evidence:
                # The evidence that selected the run as its kind; `report` reads its kind from it.
                record["ref_evidence"] = evidence[run["id"]]
            (out / "runs" / f"{run['id']}.json").write_text(json.dumps(record, indent=1))
            log_dir = out / "logs" / str(run["id"])
            for job in jobs:
                # With --no-logs only the logs read as evidence are kept.
                if args.no_logs and not files.has_log(run["id"], job["id"]):
                    continue
                data = files.log(run["id"], job["id"])
                if data is not None:
                    log_dir.mkdir(parents=True, exist_ok=True)
                    (log_dir / f"{job['id']}.txt").write_bytes(data)
            files.forget(run["id"])
            if args.junit and isinstance(artifacts, dict):
                for art in artifacts.get("artifacts", []):
                    if not art["name"].startswith("pytest-") or art.get("expired"):
                        continue
                    try:
                        blob = gh.request(art["archive_download_url"], raw=True)
                    except urllib.error.HTTPError as e:
                        print(f"no artifact {art['name']} of run {run['id']}: HTTP {e.code}", file=sys.stderr)
                        continue
                    dest = out / "junit" / str(run["id"]) / art["name"]
                    dest.mkdir(parents=True, exist_ok=True)
                    with zipfile.ZipFile(io.BytesIO(blob)) as z:
                        for member in z.namelist():
                            # Only the reports, and never outside dest.
                            if member.endswith(".xml") and "/" not in member and ".." not in member:
                                (dest / member).write_bytes(z.read(member))
        for c in coverage:
            note = " TRUNCATED" if c["truncated"] else ""
            print(f"{wf['name']}: {c['kind']}: kept {c['kept']} of {c['available'] if c['available'] is not None else '?'} available, {c['scanned']} scanned, stopped: {c['stopped']}{note}", file=sys.stderr)
    (out / "scan.json").write_text(json.dumps(scan, indent=1))
    (out / "caches.json").write_text(json.dumps(gh.optional(f"/repos/{repo}/actions/caches?per_page=100"), indent=1))
    (out / "cache_usage.json").write_text(json.dumps(gh.optional(f"/repos/{repo}/actions/cache/usage"), indent=1))
    (out / "rulesets.json").write_text(json.dumps(gh.optional(f"/repos/{repo}/rulesets?includes_parents=true"), indent=1))
    (out / "branch_rules.json").write_text(json.dumps(gh.optional(f"/repos/{repo}/rules/branches/{urllib.parse.quote(default_branch)}"), indent=1))
    (out / "branch_protection.json").write_text(json.dumps(gh.optional(f"/repos/{repo}/branches/{urllib.parse.quote(default_branch)}/protection"), indent=1))
    meta = {
        "repo": repo,
        "default_branch": default_branch,
        "collected_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "runs_per_kind": args.runs,
        "max_scan": args.max_scan,
        "logs": not args.no_logs,
        "junit": args.junit,
        "workflows": [{"id": w["id"], "name": w["name"], "path": w["path"], "state": w["state"]} for w in workflows],
        # The runs this collection holds; `report` reads these and no others.
        "run_ids": run_ids,
    }
    (out / "meta.json").write_text(json.dumps(meta, indent=1))
    return 0


def report(args: argparse.Namespace) -> int:
    summary = summarise(load(Path(args.data)))
    if args.json:
        print(json.dumps(summary, indent=1, default=str))
    else:
        print(markdown(summary, slowest=args.slowest, provenance_only=args.provenance))
    return 0


def junit(args: argparse.Namespace) -> int:
    """Summarise local JUnit reports, as `report` does a run's."""
    for path in args.xml:
        s = junit_summary(Path(path).read_text(), slowest=args.slowest)
        if args.json:
            print(json.dumps({"file": path, **s}, indent=1))
            continue
        print(f"## {path}\n\n{s['tests']} tests ({', '.join(f'{k} {v}' for k, v in sorted(s['counts'].items()))}), {_fmt(s['total_s'])} in total.\n")
        print("| Slowest node ID | Time |\n| --- | --- |")
        for t in s["slowest"]:
            print(f"| `{t['node']}` | {t['seconds']:.1f} s |")
        print("\n| File | Time |\n| --- | --- |")
        for f in s["files"][: args.slowest]:
            print(f"| `{f['file']}` | {_fmt(f['seconds'])} |")
        if s["skips"]:
            print("\n| Skip / xfail | Reason | Tests |\n| --- | --- | --- |")
            for k in s["skips"]:
                print(f"| {k['status']} | {k['reason']} | {k['count']} |")
        print()
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    c = sub.add_parser("collect", help="read runs, jobs, logs, caches and rules from GitHub into a directory")
    c.add_argument("--repo", required=True, help="OWNER/NAME")
    c.add_argument("--out", required=True, help="a new or empty directory")
    c.add_argument("--runs", type=int, default=10, help="completed runs to keep per workflow and kind (default 10)")
    c.add_argument("--max-scan", type=int, default=300, help="completed runs to look through per workflow and kind (default 300); scan.json says where it ran out")
    c.add_argument("--no-logs", action="store_true", help="skip job logs (no cache, compile or pytest figures)")
    c.add_argument("--junit", action="store_true", help="download the pytest-* JUnit artifacts")
    c.set_defaults(func=collect)
    r = sub.add_parser("report", help="summarise a collected directory as Markdown")
    r.add_argument("data")
    r.add_argument("--json", action="store_true")
    r.add_argument("--slowest", type=int, default=15)
    r.add_argument("--provenance", action="store_true", help="only the coverage, each group's runs with their exact head commits, and the rules")
    r.set_defaults(func=report)
    j = sub.add_parser("junit", help="summarise local JUnit reports")
    j.add_argument("xml", nargs="+")
    j.add_argument("--json", action="store_true")
    j.add_argument("--slowest", type=int, default=25)
    j.set_defaults(func=junit)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
