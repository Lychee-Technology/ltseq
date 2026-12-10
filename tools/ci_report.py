"""Summarise each CI run and compare it with earlier runs of its cohort (#445).

`ci.yml`'s `ci-report` job runs this after `ci-gate`, on every run that was
not cancelled:

    python3 tools/ci_report.py run --repo OWNER/NAME --run-id ID --attempt N \\
        --default-branch main --workflow-file .github/workflows/ci.yml --out ci-report/

`run` reads the run's attempt, its jobs, their logs and its `pytest-*`
JUnit artifacts through the GitHub API with the job's read-only token, and
writes into `--out`:

- `run.json`, the run's machine-readable summary (`SCHEMA`): wall time,
  first useful feedback, the measured critical path, queue times, runner
  minutes, each job's cargo cache state and runner CPUs, every step's
  duration, each pytest suite's test time, failures and test inventory, and
  the cohort the run belongs to. The job uploads it as the `ci-run-summary`
  artifact, which is where the history of later runs comes from.
- `trend.md` and `trend.json`: the same run beside the earlier runs of its
  cohort, read back from their `ci-run-summary` artifacts, with each figure
  compared against the cohort's recent median (`compare`) and the test
  inventory against the latest `main` run. `trend.md` is also appended to
  the job summary.

A regression is flagged in the trend, never failed on: the exit status says
only whether the run could be summarised. The thresholds (`RULES`) are
advisory, a starting point for the owner to tune; docs/CI_REPORTING.md says
how they were chosen and what they cannot detect.

`trend` builds the same comparison offline from summaries on disk (for
example a directory `fetch` filled, or artifacts downloaded by hand):

    python tools/ci_report.py fetch --repo OWNER/NAME --out summaries/ --limit 100
    python tools/ci_report.py trend summaries/ --current summaries/RUN/run.json

Comparable runs, a cohort (`cohort_key`), share the workflow, the run kind
(push to `main`, pull request, ...), the matrix identity (the sorted names
of the jobs, `ci_baseline.matrix_shape`) and the cargo cache class
(`cache_class`): a cold-cache run is not compared with warm ones, and a run
of a changed matrix starts a cohort of its own.

The history only ever holds summaries uploaded by runs of this repository's
own branches (`_untrusted`): a pull request from a fork can upload any
`ci-run-summary` it likes, so its summaries are read by no other run. It is
searched newest first until it holds the cohort's baseline, a complete
`main` inventory and the failure rate's window, within a bounded number of
requests (`scan_history`); the trend says when that bound, not the history,
left it short.

Figures are defined as in tools/ci_baseline.py, whose functions compute
them; the critical path and the inventory are this module's. Only the
standard library is used, and the code runs on the runner image's Python
(3.12 on ubuntu-24.04), so the job needs no setup step.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import io
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

_spec = importlib.util.spec_from_file_location("ci_baseline", Path(__file__).with_name("ci_baseline.py"))
assert _spec is not None and _spec.loader is not None
cb = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cb)

SCHEMA = "ci-run-summary/1"
ARTIFACT = "ci-run-summary"
# What `run` reads of a run's artifacts and keeps of a suite, so that a
# summary stays small (well under a megabyte for ci.yml's runs).
JUNIT_PREFIX = "pytest-"
MAX_MEMBER_BYTES = 256 * 1024 * 1024
MAX_FAILED_NODES = 50
SLOWEST = 10

# Advisory regression rules, per kind of figure: (relative, absolute). A
# figure is flagged "slower" only when it exceeds the cohort's median by
# more than both, so neither a small figure's jitter (a 10 s step taking
# 20 s) nor a long figure's noise (a 40 min job taking 42 min) is flagged.
# ci.yml notes that runs of the same commit have differed by 20 minutes;
# these are a first setting, to be tuned against the history.
RULES: dict[str, tuple[float, float]] = {
    "seconds": (0.25, 120.0),
    "queue": (0.50, 300.0),
    "minutes": (0.25, 10.0),
}
BASELINE_RUNS = 10
MIN_BASELINE = 5
# The failure rate's window: the run and the latest earlier runs of its workflow and kind.
FAILURE_WINDOW = 20
# How far `run` looks for history (`scan_history`): at most this many
# summaries downloaded (`--history`) and this many pages of the artifact
# list, each one request. It stops sooner once it holds what the trend needs.
HISTORY_READS = 60
HISTORY_PAGES = 10
PAGE = 100


# --------------------------------------------------------------------------
# Pure helpers (tested in py-ltseq/tests/test_ci_report.py)
# --------------------------------------------------------------------------


def workflow_needs(text: str) -> dict[str, list[str]]:
    """Each job id of a workflow file and the job ids it `needs`.

    A minimal reader for this repository's workflows, which put jobs at
    indent 2 under a top-level `jobs:` and job keys at indent 4. `needs` may
    be a scalar (`needs: build`), a flow list (`needs: [a, b]`) or a block
    list (`- a` lines under it). Comments are dropped. A job without
    `needs` maps to an empty list.
    """
    found: dict[str, list[str]] = {}
    job: str | None = None
    in_jobs = False
    block: list[str] | None = None
    for raw in text.splitlines():
        line = raw.split(" #", 1)[0].rstrip() if not raw.lstrip().startswith("#") else ""
        stripped = line.strip()
        if not stripped:
            continue
        depth = len(line) - len(line.lstrip())
        if block is not None:
            if depth > 4 and stripped.startswith("- "):
                block.append(stripped[2:].strip().strip("'\""))
                continue
            block = None
        if depth == 0:
            in_jobs = stripped == "jobs:"
            job = None
        elif in_jobs and depth == 2 and stripped.endswith(":"):
            job = stripped[:-1].strip().strip("'\"")
            found[job] = []
        elif in_jobs and depth == 4 and job is not None:
            key, _, value = stripped.partition(":")
            if key.strip() != "needs":
                continue
            value = value.strip()
            if not value:
                block = found[job]
            elif value.startswith("["):
                found[job] = [v.strip().strip("'\"") for v in value.strip("[]").split(",") if v.strip()]
            else:
                found[job] = [value.strip("'\"")]
    return found


def _offsets(job: dict[str, Any], start: str | None) -> tuple[float | None, float | None]:
    return cb.seconds(start, job.get("started_at")), cb.seconds(start, job.get("completed_at"))


def critical_path(jobs: list[dict[str, Any]], needs: dict[str, list[str]] | None, start: str | None) -> dict[str, Any]:
    """The chain of jobs the run's end waited for, as measured.

    It starts at the job that finished last and walks back through `needs`:
    each job's predecessor is the needed job (any matrix entry of it) that
    finished last, the one it actually waited for. Each link records
    `wait_s`, from its predecessor's end (or the attempt's start) to its own
    start, which holds the queue for a runner and GitHub's scheduling, and
    `execution_s`; together they add up to `total_s`, the run's wall time.
    Jobs are matched to the workflow's job ids by their name without the
    matrix suffix (`ci_baseline.job_family`), which holds for a workflow
    whose jobs set no `name:`. Without the needs, or with a job they do not
    name, the path is unknown and `reason` says why.
    """
    if needs is None:
        return {"jobs": None, "total_s": None, "reason": "the workflow's needs were not read"}
    if start is None:
        return {"jobs": None, "total_s": None, "reason": "the attempt's start is unknown"}
    finished = [j for j in jobs if j.get("started_at") and j.get("completed_at") and j.get("conclusion") != "skipped"]
    if not finished:
        return {"jobs": None, "total_s": None, "reason": "no job ran"}
    unknown = sorted({cb.job_family(j["name"]) for j in finished} - set(needs))
    if unknown:
        return {"jobs": None, "total_s": None, "reason": f"jobs the workflow file does not name: {', '.join(unknown)}"}

    def end(job: dict[str, Any]) -> float:
        return _offsets(job, start)[1] or 0.0

    chain = [max(finished, key=end)]
    while True:
        wanted = set(needs.get(cb.job_family(chain[0]["name"]), []))
        before = [j for j in finished if cb.job_family(j["name"]) in wanted]
        if not before:
            break
        chain.insert(0, max(before, key=end))
    links = []
    previous_end = 0.0
    for job in chain:
        began, ended = _offsets(job, start)
        assert began is not None and ended is not None
        links.append(
            {
                "name": job["name"],
                "wait_s": began - previous_end,
                "execution_s": ended - began,
                "start_s": began,
                "end_s": ended,
            }
        )
        previous_end = ended
    return {"jobs": links, "total_s": links[-1]["end_s"], "reason": None}


_CACHE_ORDER = {"exact": 0, "partial": 1, "cold": 2}


def cache_class(states: Iterable[str | None]) -> str:
    """The run's cargo cache class from its jobs' states: the worst of them.

    "cold" when any job built without a cache, else "partial" when any
    restored only a restore key, else "exact" when every job restored its
    primary key. A job whose state is unknown or unattempted (or a run with
    no cache step) makes the class "unknown", unless another job was cold.
    """
    seen = list(states)
    if not seen:
        return "unknown"
    if "cold" in seen:
        return "cold"
    if any(s not in _CACHE_ORDER for s in seen):
        return "unknown"
    return max(seen, key=lambda s: _CACHE_ORDER[str(s)]) or "unknown"


def cohort_key(summary: dict[str, Any]) -> str:
    """The identity of the runs a run is compared with (see the module docstring)."""
    c = summary["cohort"]
    return f"{c['workflow']} · {c['kind']} · cache {c['cache']} · {c['shape']}"


_DOCTYPE = re.compile(rb"<!\s*(DOCTYPE|ENTITY)", re.IGNORECASE)


def suite_summary(xml: bytes | str) -> dict[str, Any]:
    """One pytest JUnit report as counts, test time, failures, skips and inventory.

    `files` maps each test file to its number of tests, their summed time
    and `digest`, a hash of its sorted node IDs, so that two runs' inventories
    compare file by file without keeping 25,000 node IDs. A report holding a
    DOCTYPE or an entity declaration is refused: pytest writes neither, and
    the report of a pull request's run is untrusted input here.
    """
    data = xml.encode() if isinstance(xml, str) else xml
    if _DOCTYPE.search(data):
        raise ValueError("a JUnit report with a DOCTYPE or ENTITY declaration")
    root = ET.fromstring(data)
    counts: dict[str, int] = defaultdict(int)
    files: dict[str, dict[str, Any]] = {}
    nodes: dict[str, list[str]] = defaultdict(list)
    failed: list[str] = []
    reasons: dict[tuple[str, str], int] = defaultdict(int)
    cases = []
    for case in root.iter("testcase"):
        node = cb.node_id(case.get("classname", ""), case.get("name", ""))
        status, reason = "passed", None
        for child in case:
            if child.tag == "skipped":
                status = "xfail" if "xfail" in child.get("type", "") else "skipped"
                reason = child.get("message", "") or "(no reason)"
            elif child.tag in ("failure", "error"):
                status = child.tag
        try:
            took = float(case.get("time") or 0)
        except ValueError:
            took = 0.0
        counts[status] += 1
        path = node.split("::", 1)[0]
        entry = files.setdefault(path, {"tests": 0, "seconds": 0.0})
        entry["tests"] += 1
        entry["seconds"] += took
        nodes[path].append(node)
        if status in ("failure", "error"):
            failed.append(node)
        if reason is not None:
            reasons[(status, reason)] += 1
        cases.append((took, node))
    for path, entry in files.items():
        entry["seconds"] = round(entry["seconds"], 3)
        entry["digest"] = hashlib.sha256("\n".join(sorted(nodes[path])).encode()).hexdigest()[:16]
    cases.sort(key=lambda c: (-c[0], c[1]))
    return {
        "tests": sum(counts.values()),
        "counts": dict(sorted(counts.items())),
        "test_time_s": round(sum(c[0] for c in cases), 3),
        "failed": sorted(failed)[:MAX_FAILED_NODES],
        "failed_total": len(failed),
        "slowest": [{"node": n, "seconds": t} for t, n in cases[:SLOWEST]],
        "skips": [
            {"status": s, "reason": r, "count": n}
            for (s, r), n in sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))
        ],
        "files": dict(sorted(files.items())),
    }


_RUNNER_CPUS = re.compile(r"^runner-cpus: (\d+)\s*(.*?)\s*$")


def runner_cpus(log: str | None) -> dict[str, Any] | None:
    """The `runner-cpus:` line ci.yml's test jobs print: {"count", "model"}, or None."""
    for raw in (log or "").splitlines():
        line = cb._STAMP.sub("", raw.lstrip("﻿"))
        found = _RUNNER_CPUS.match(line)
        if found:
            return {"count": int(found.group(1)), "model": found.group(2) or None}
    return None


def missing_jobs(
    jobs: list[dict[str, Any]], needs: dict[str, list[str]] | None, run_jobs: list[dict[str, Any]] | None, attempt: Any
) -> list[str] | None:
    """The workflow's jobs an attempt's job list lacks, or None when that cannot be told.

    The attempt's own job list may hold only the jobs it ran: a re-run of
    the failed jobs need not list the ones it carried over. So the list is
    checked against evidence that covers every job of the run. Every job id
    the workflow file names (`needs`, read from the same commit) must have
    a job of that family in the list, and, for a re-run, every job name of
    the run's earlier attempts (`run_jobs`, the run's jobs with
    `filter=all`) must be in it too. A re-run without `run_jobs` cannot be
    checked, so it gives None.
    """
    names = {j["name"] for j in jobs}
    families = {cb.job_family(n) for n in names}
    missing = {f for f in needs or {} if f not in families}
    if attempt not in (None, 1):
        if run_jobs is None:
            return None
        missing |= {j["name"] for j in run_jobs if j.get("run_attempt") != attempt and j.get("name") not in names}
    return sorted(missing)


def summarise_run(
    run: dict[str, Any],
    jobs: list[dict[str, Any]],
    logs: dict[Any, str | None],
    suites: dict[str, dict[str, Any]],
    needs: dict[str, list[str]] | None,
    default_branch: str = "main",
    workflow: str | None = None,
    run_jobs: list[dict[str, Any]] | None = None,
    unavailable_suites: Iterable[str] = (),
) -> dict[str, Any]:
    """The machine-readable summary of one run's attempt (`SCHEMA`).

    `jobs` are the attempt's jobs; those not completed yet (the reporting
    job itself, which runs inside the run it reports) are left out and
    listed in `excluded_jobs`, so every figure covers the jobs up to and
    including the gate. `logs` maps a job id to its log text (None when it
    could not be read), `suites` maps a JUnit artifact's name to its
    `suite_summary`, and `unavailable_suites` names the JUnit artifacts
    that could not be read. Without a conclusion on the run record (the run is
    still in progress while it reports itself) the conclusion is the jobs':
    "failure" when one failed, timed out or was cancelled, else "success".

    `attempt_scope` is "full" only when the attempt ran every job of the
    run: no job of its list was carried over (`ci_baseline.run_metrics`)
    and the list lacks none of the run's jobs (`missing_jobs`, given
    `run_jobs` for a re-run). Otherwise it is "partial", or "unknown" when
    a re-run's earlier jobs could not be read, and the attempt has no
    run-level figures. `inventory` says whether the run's test inventory is
    complete: only a successful full attempt whose reports were all read
    has every suite it should, so only its missing suite means removed tests.
    """
    done = [j for j in jobs if j.get("status") == "completed"]
    excluded = [{"name": j["name"], "status": j.get("status")} for j in jobs if j.get("status") != "completed"]
    parsed = {j.get("id"): cb.parse_job_log(logs[j.get("id")] or "") for j in done if logs.get(j.get("id"))}
    evidence = cb.event_ref_evidence(run, parsed.values())["type"] if run.get("event") == "push" else None
    metrics = cb.run_metrics(run, done, default_branch, evidence)
    missing = missing_jobs(jobs, needs, run_jobs, run.get("run_attempt"))
    scope, scope_note = metrics["attempt_scope"], None
    if metrics["carried_jobs"]:
        scope_note = f"{metrics['carried_jobs']} job(s) carried over from an earlier attempt"
    elif scope == "full" and missing is None:
        scope, scope_note = "unknown", "a re-run whose earlier attempts' jobs could not be read"
    elif scope == "full" and missing:
        scope, scope_note = "partial", f"the attempt's job list lacks {len(missing)} of the run's jobs"
    if scope != "full":
        # As run_metrics does for a carried-over job: the attempt did not run
        # every job, so it has no run-level figures.
        metrics.update(wall_s=None, first_feedback_s=None, runner_minutes=None)
    conclusion = run.get("conclusion")
    conclusion_source = "run"
    if not conclusion:
        bad = {"failure", "timed_out", "cancelled", "startup_failure"}
        conclusion = "failure" if any(j.get("conclusion") in bad for j in done) else "success"
        conclusion_source = "jobs"
    job_rows = []
    cache_states = []
    for job, row in zip(done, metrics["jobs"]):
        log = parsed.get(job.get("id"))
        cache = None
        if log is not None and log["cache"]["state"] is not None:
            m = log["metrics"]
            cache = {
                "state": log["cache"]["state"],
                "restored_bytes": log["cache"]["restored_bytes"],
                "saved": log["cache"]["saved"],
                "target_kib": _int(m.get("target_kib")),
                "registry_kib": _int(m.get("registry_kib")),
            }
            cache_states.append(cache["state"])
        elif _has_cache_step(job):
            # No log, or a log that states no cache result: unknown, not absent,
            # so that another job's exact hit cannot make the run's class exact.
            cache_states.append(None)
        job_rows.append(
            {
                **{k: row[k] for k in ("id", "name", "family", "os", "conclusion", "queue_s", "execution_s", "carried_over")},
                "log": log is not None,
                "cache": cache,
                "runner_cpus": runner_cpus(logs.get(job.get("id"))),
                "steps": row["steps"],
            }
        )
    queues = [r["queue_s"] for r in job_rows if r["queue_s"] is not None]
    path = critical_path(done, needs, metrics["attempt_start"]) if scope == "full" else {
        "jobs": None,
        "total_s": None,
        "reason": f"a {scope} attempt has no run-level figures" + (f" ({scope_note})" if scope_note else ""),
    }
    failed_jobs = [
        {
            "name": r["name"],
            "conclusion": r["conclusion"],
            "steps": [s["name"] for s in r["steps"] if s["conclusion"] in ("failure", "timed_out", "cancelled")],
        }
        for r in job_rows
        if r["conclusion"] not in ("success", "skipped", "neutral", None)
    ]
    repo = run.get("repository") or {}
    head_repo = run.get("head_repository") or {}
    summary = {
        "schema": SCHEMA,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "repository": repo.get("full_name"),
        "workflow": workflow or run.get("name"),
        "run_id": run.get("id"),
        "run_attempt": run.get("run_attempt"),
        "run_url": run.get("html_url"),
        "event": run.get("event"),
        "kind": metrics["kind"],
        "head_branch": run.get("head_branch"),
        "head_sha": run.get("head_sha"),
        "same_repository": bool(repo.get("id")) and repo.get("id") == head_repo.get("id"),
        "created_at": run.get("created_at"),
        "attempt_start": metrics["attempt_start"],
        "attempt_scope": scope,
        "attempt_note": scope_note,
        "missing_jobs": missing,
        "conclusion": conclusion,
        "conclusion_source": conclusion_source,
        "shape": metrics["shape"],
        "wall_s": metrics["wall_s"],
        "first_feedback_s": metrics["first_feedback_s"],
        "runner_minutes": metrics["runner_minutes"],
        "queue": {"total_s": sum(queues) if queues else None, "max_s": max(queues) if queues else None},
        "critical_path": path,
        "cache": cache_class(cache_states),
        "jobs": job_rows,
        "excluded_jobs": excluded,
        "suites": dict(sorted(suites.items())),
        "inventory": _inventory_state(scope, conclusion, unavailable_suites),
        "failures": {
            "jobs": failed_jobs,
            "tests": {name: s["failed"] for name, s in sorted(suites.items()) if s["failed"]},
        },
    }
    summary["cohort"] = {
        "workflow": summary["workflow"],
        "kind": summary["kind"],
        "shape": summary["shape"],
        "cache": summary["cache"],
    }
    return summary


def _inventory_state(scope: str, conclusion: str, unavailable: Iterable[str]) -> dict[str, Any]:
    """Whether a run's suites are all the suites it should have, and why not.

    A suite is missing from a run for many reasons other than removed tests:
    a build that failed before the tests ran, a report that could not be
    read, a re-run of some jobs only. So a run's inventory counts as
    complete only when its attempt ran every job (`attempt_scope` "full"),
    it succeeded (every test step ran and uploaded its report), and every
    report it uploaded was read.
    """
    unreadable = sorted(set(unavailable))
    reasons = []
    if scope != "full":
        reasons.append(f"a {scope} attempt")
    if conclusion != "success":
        reasons.append("the run did not succeed, so a suite may not have run")
    if unreadable:
        reasons.append(f"{len(unreadable)} report(s) could not be read")
    return {"complete": not reasons, "unavailable_suites": unreadable, "reasons": reasons}


def _complete(summary: dict[str, Any]) -> bool:
    return (summary.get("inventory") or {}).get("complete") is True


def _int(value: str | None) -> int | None:
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def _has_cache_step(job: dict[str, Any]) -> bool:
    return any(str(s.get("name", "")).lower().startswith("cache") for s in job.get("steps") or [])


def figures(summary: dict[str, Any]) -> dict[str, tuple[float, str]]:
    """Every comparable figure of a summary: name -> (value, rule kind).

    Run-level figures only for a successful attempt that ran every job, a
    job's only when it succeeded, a step's only when it succeeded, and a
    suite's test time only when none of its tests failed: a failure ends a
    run, a job or a step early, so its time is not comparable.
    """
    out: dict[str, tuple[float, str]] = {}
    green = summary.get("conclusion") == "success" and summary.get("attempt_scope") == "full"
    if green:
        for name, value in (("wall", summary.get("wall_s")), ("first feedback", summary.get("first_feedback_s"))):
            if value is not None:
                out[f"run: {name}"] = (value, "seconds")
        longest = (summary.get("queue") or {}).get("max_s")
        if longest is not None:
            out["run: longest queue"] = (longest, "queue")
        for os_name, minutes in sorted((summary.get("runner_minutes") or {}).items()):
            out[f"run: runner minutes, {os_name}"] = (minutes, "minutes")
    for job in summary.get("jobs", []):
        if job.get("conclusion") != "success" or job.get("carried_over"):
            continue
        if job.get("execution_s") is not None:
            out[f"job: {job['name']}"] = (job["execution_s"], "seconds")
        if job.get("queue_s") is not None:
            out[f"queue: {job['name']}"] = (job["queue_s"], "queue")
        for step in job.get("steps", []):
            if step.get("conclusion") == "success" and step.get("seconds") is not None:
                out[f"step: {job['name']} / {step['name']}"] = (step["seconds"], "seconds")
    for name, suite in (summary.get("suites") or {}).items():
        if not suite.get("failed_total"):
            out[f"suite: {name}, test time"] = (suite["test_time_s"], "seconds")
    return out


def _start(summary: dict[str, Any]) -> str:
    return summary.get("attempt_start") or summary.get("created_at") or ""


def baseline(current: dict[str, Any], history: Iterable[dict[str, Any]], runs: int = BASELINE_RUNS) -> list[dict[str, Any]]:
    """The cohort's most recent earlier runs, newest first, at most `runs` of them.

    Only attempts that ran every job (`attempt_scope` "full") are a
    baseline: a re-run of some jobs is neither the run's cost nor, when its
    job list holds only the jobs it re-ran, of the run's matrix and cache.
    """
    key = cohort_key(current)
    earlier = [
        h
        for h in history
        if h.get("run_id") != current.get("run_id")
        and h.get("attempt_scope") == "full"
        and cohort_key(h) == key
        and _start(h) < _start(current)
    ]
    return sorted(earlier, key=_start, reverse=True)[:runs]


def compare(
    current: dict[str, Any], history: Iterable[dict[str, Any]], runs: int = BASELINE_RUNS, min_runs: int = MIN_BASELINE
) -> list[dict[str, Any]]:
    """Each figure of the run against the same figure of its cohort's previous runs.

    The baseline is a rolling window: the cohort's latest `runs` earlier
    summaries (`baseline`), of which those that have the figure count (a
    failed run has no run-level figures, so it does not count). With fewer
    than `min_runs` the verdict is "insufficient history". Otherwise it is
    "slower" when the figure exceeds the baseline's median by more than both
    the relative and the absolute margin of its rule (`RULES`), "faster"
    when it is below the median by both, else "within".
    """
    earlier = baseline(current, history, runs)
    past = [figures(h) for h in earlier]
    rows = []
    for name, (value, rule) in figures(current).items():
        values = [f[name][0] for f in past if name in f]
        row: dict[str, Any] = {"figure": name, "rule": rule, "value": value, "n": len(values), "median": None, "p95": None}
        if len(values) < min_runs:
            row["verdict"] = "insufficient history"
        else:
            median = cb.percentile(values, 50)
            assert median is not None
            row["median"], row["p95"] = median, cb.percentile(values, 95)
            relative, absolute = RULES[rule]
            if value > median * (1 + relative) and value - median > absolute:
                row["verdict"] = "slower"
            elif value < median * (1 - relative) and median - value > absolute:
                row["verdict"] = "faster"
            else:
                row["verdict"] = "within"
        rows.append(row)
    return rows


def _earlier(current: dict[str, Any], history: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The other runs of the run's workflow that started before it, newest first."""
    return sorted(
        (
            h
            for h in history
            if h.get("run_id") != current.get("run_id") and h.get("workflow") == current.get("workflow") and _start(h) < _start(current)
        ),
        key=_start,
        reverse=True,
    )


def _main_reference(current: dict[str, Any], history: Iterable[dict[str, Any]], default_kind: str = "main") -> dict[str, Any] | None:
    return next((h for h in _earlier(current, history) if h.get("kind") == default_kind and _complete(h)), None)


def inventory_reference(current: dict[str, Any], history: Iterable[dict[str, Any]], default_kind: str = "main") -> dict[str, Any] | None:
    """The run whose test inventory the run's is compared with.

    The latest earlier `main` run of the same workflow whose inventory is
    complete (`_inventory_state`), which is what a pull request is about to
    change; without one, the latest earlier run of the run's own cohort
    with a complete inventory. A failed or partial run is never the
    reference: a suite it lacks says nothing about the tests.
    """
    found = _main_reference(current, history, default_kind)
    if found is None:
        key = cohort_key(current)
        found = next((h for h in _earlier(current, history) if cohort_key(h) == key and _complete(h)), None)
    return found


def inventory_unavailable(current: dict[str, Any], reference: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The reference's suites the run has no report of and cannot be said to have lost.

    When the run's inventory is incomplete (a failed or partial run, or a
    report that could not be read), a suite it lacks may simply not have
    run; such a suite is reported here, not as removed tests.
    """
    if reference is None:
        return []
    after_all = current.get("suites") or {}
    state = current.get("inventory") or {}
    unreadable = set(state.get("unavailable_suites") or [])
    reasons = "; ".join(state.get("reasons") or ["the run's inventory is not known to be complete"])
    return [
        {
            "suite": name,
            "tests_before": suite.get("tests"),
            "reason": "its report could not be read" if name in unreadable else reasons,
        }
        for name, suite in sorted((reference.get("suites") or {}).items())
        if name not in after_all and (name in unreadable or not _complete(current))
    ]


def inventory_changes(current: dict[str, Any], reference: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Per suite, how the run's tests differ from the reference run's.

    Each entry: the suite, its test counts before and after, the files added,
    removed and changed (same file, different node IDs), skip and xfail
    reasons that appeared or disappeared, and `dropped`: whether the suite
    lost tests or is missing altogether. A suite whose tests failed is
    compared too: its inventory is complete even when its time is not. A
    suite the run lacks counts as removed only when the run's inventory is
    complete; otherwise it is left to `inventory_unavailable`.
    """
    if reference is None:
        return []
    out = []
    before_all, after_all = reference.get("suites") or {}, current.get("suites") or {}
    unknown = {u["suite"] for u in inventory_unavailable(current, reference)}
    for name in sorted(set(before_all) | set(after_all)):
        if name in unknown:
            continue
        before, after = before_all.get(name), after_all.get(name)
        bf, af = (before or {}).get("files", {}), (after or {}).get("files", {})
        added = sorted(set(af) - set(bf))
        removed = sorted(set(bf) - set(af))
        changed = sorted(f for f in set(af) & set(bf) if af[f].get("digest") != bf[f].get("digest"))
        reasons_before = {(s["status"], s["reason"]): s["count"] for s in (before or {}).get("skips", [])}
        reasons_after = {(s["status"], s["reason"]): s["count"] for s in (after or {}).get("skips", [])}
        entry = {
            "suite": name,
            "tests_before": (before or {}).get("tests"),
            "tests_after": (after or {}).get("tests"),
            "files_added": added,
            "files_removed": removed,
            "files_changed": changed,
            "skips_new": sorted(f"{s}: {r}" for s, r in set(reasons_after) - set(reasons_before)),
            "skips_gone": sorted(f"{s}: {r}" for s, r in set(reasons_before) - set(reasons_after)),
        }
        entry["dropped"] = after is None or (before is not None and (after.get("tests") or 0) < (before.get("tests") or 0))
        if added or removed or changed or entry["skips_new"] or entry["skips_gone"] or entry["tests_before"] != entry["tests_after"]:
            out.append(entry)
    return out


def _same_kind(current: dict[str, Any], history: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    return [h for h in _earlier(current, history) if h.get("kind") == current.get("kind")]


def failure_rate(current: dict[str, Any], history: Iterable[dict[str, Any]], runs: int = FAILURE_WINDOW) -> dict[str, Any]:
    """How many of the latest runs of the same workflow and kind failed, the run itself included."""
    window = [current, *_same_kind(current, history)[: runs - 1]]
    failed = [h for h in window if h.get("conclusion") != "success"]
    return {"runs": len(window), "failed": len(failed)}


def history_wants(current: dict[str, Any], history: Iterable[dict[str, Any]]) -> dict[str, int]:
    """What the trend still lacks from the history read so far, as counts (only those above 0).

    "cohort runs": earlier full attempts of the run's cohort, up to
    `BASELINE_RUNS`; "main inventory": an earlier `main` run with a complete
    inventory (`inventory_reference`); "runs of the kind": earlier runs of
    the workflow and kind, for the failure rate's window.
    """
    history = list(history)
    wants = {
        "cohort runs": BASELINE_RUNS - len(baseline(current, history)),
        "main inventory": 0 if _main_reference(current, history) else 1,
        "runs of the kind": FAILURE_WINDOW - 1 - len(_same_kind(current, history)[: FAILURE_WINDOW - 1]),
    }
    return {k: v for k, v in wants.items() if v > 0}


def _untrusted(art: dict[str, Any], repository_id: Any, current_run_id: Any, seen: set[Any]) -> str | None:
    """Why an artifact may not be read as history, or None when it may.

    Not when it expired, is the current run's, or its run's head is not in
    this repository: a fork's pull request runs its own copy of ci.yml and
    could upload anything under the name. Only one per run is read.
    """
    wr = art.get("workflow_run") or {}
    if art.get("expired"):
        return "expired"
    if current_run_id is not None and wr.get("id") == current_run_id:
        return "current"
    if repository_id is None or wr.get("head_repository_id") != repository_id or wr.get("repository_id") != repository_id:
        return "fork"
    if wr.get("id") in seen:
        return "duplicate"
    return None


def scan_history(
    list_page: Any,
    read: Any,
    repository_id: Any,
    current: dict[str, Any] | None,
    limit: int = HISTORY_READS,
    default_branch: str = "main",
    max_pages: int = HISTORY_PAGES,
) -> tuple[list[dict[str, Any]], dict[str, int], dict[str, Any]]:
    """Earlier runs' summaries, read newest first until the trend has what it needs.

    `list_page(n)` returns page n (from 1) of the repository's
    `ci-run-summary` artifacts, newest first, `PAGE` per page; `read(art)`
    downloads one and returns its summary or None. Artifacts are taken in
    order and checked by `_untrusted`; summaries are downloaded only while
    `history_wants` names something still missing, so a burst of other
    cohorts' runs costs reads but cannot end the search early. An artifact
    whose branch cannot hold what is still wanted (a `main` run's cohort
    and kind are on the default branch, as is the main inventory) is
    skipped without a download. Without a `current` run every trusted
    artifact is read, up to `limit`.

    The search is bounded: at most `limit` downloads and `max_pages` list
    pages. The returned `scan` says how far it went, why it stopped
    ("satisfied", "listing ended", "read limit" or "page limit") and what
    was still missing (`short`), so a trend can say when the limit, not the
    history, is why it has too few runs.
    """
    history: list[dict[str, Any]] = []
    seen: set[Any] = set()
    tally = {"expired": 0, "fork": 0, "current": 0, "duplicate": 0, "not needed": 0, "unreadable": 0}
    scan: dict[str, Any] = {"limit": limit, "max_pages": max_pages, "read": 0, "listed": 0, "pages": 0, "stopped": "listing ended"}
    current_id = current.get("run_id") if current else None

    def wants() -> dict[str, int]:
        if current is None:
            return {"summaries": limit - scan["read"]} if scan["read"] < limit else {}
        return history_wants(current, history)

    stopped = None
    for number in range(1, max_pages + 1):
        if not wants():
            stopped = "satisfied"
            break
        page = list(list_page(number))
        scan["pages"] = number
        for art in sorted(page, key=lambda a: a.get("created_at") or "", reverse=True):
            wanted = wants()
            if not wanted:
                stopped = "satisfied"
                break
            scan["listed"] += 1
            why = _untrusted(art, repository_id, current_id, seen)
            if why:
                tally[why] += 1
                continue
            on_default = (art.get("workflow_run") or {}).get("head_branch") == default_branch
            off_default_useful = current is None or (
                current.get("kind") != "main" and ("cohort runs" in wanted or "runs of the kind" in wanted)
            )
            if not on_default and not off_default_useful:
                tally["not needed"] += 1
                continue
            if scan["read"] >= limit:
                stopped = "read limit"
                break
            seen.add((art.get("workflow_run") or {}).get("id"))
            scan["read"] += 1
            data = read(art)
            if data is None:
                tally["unreadable"] += 1
            else:
                history.append(data)
        if stopped:
            break
        if not wants():
            stopped = "satisfied"
            break
        if len(page) < PAGE:
            stopped = "listing ended"
            break
    else:
        stopped = "page limit"
    scan["stopped"] = stopped
    scan["short"] = wants() if current is not None else {}
    return history, tally, scan


def scan_note(scan: dict[str, Any] | None) -> str | None:
    """A sentence for the trend when the scan's limit, not the history, left it short."""
    if not scan or not scan.get("short") or scan.get("stopped") not in ("read limit", "page limit"):
        return None
    short = ", ".join(f"{n} {what}" if what != "main inventory" else "a complete main inventory" for what, n in scan["short"].items())
    limit = f"{scan['limit']} summaries read" if scan["stopped"] == "read limit" else f"{scan['max_pages']} pages listed"
    return (
        f"the search stopped at its limit ({limit}, {scan['listed']} artifacts listed) still lacking {short}; "
        "earlier runs may exist (raise --history to look further)"
    )


def accept_summary(data: Any, run_id: Any) -> dict[str, Any] | None:
    """A history summary when it is one of this schema for the run it was uploaded by, else None."""
    if not isinstance(data, dict) or data.get("schema") != SCHEMA or data.get("run_id") != run_id:
        return None
    if not isinstance(data.get("cohort"), dict) or not isinstance(data.get("jobs"), list):
        return None
    return data


# --------------------------------------------------------------------------
# Markdown
# --------------------------------------------------------------------------


def cell(value: Any, limit: int = 160) -> str:
    """Text safe in a Markdown table cell, from untrusted input (a job, step, test or branch name).

    Pipes, backticks, angle brackets and line breaks are escaped or
    replaced, a leading `::` (a runner workflow command) cannot start a
    line, and the text is cut to `limit` characters.
    """
    text = " ".join(str(value).split())
    if len(text) > limit:
        text = text[: limit - 1] + "…"
    for raw, safe in (("\\", "\\\\"), ("|", "\\|"), ("`", "'"), ("<", "&lt;"), (">", "&gt;"), ("*", "\\*"), ("_", "\\_"), ("[", "\\["), ("]", "\\]")):
        text = text.replace(raw, safe)
    if text.startswith(":"):
        text = "\\" + text
    return text


def _t(value: float | None) -> str:
    if value is None:
        return "n/a"
    if abs(value) < 60:
        return f"{value:.0f} s"
    return f"{value / 60:.1f} min"


def _v(value: float | None, rule: str) -> str:
    if value is None:
        return "n/a"
    return f"{value:.0f} min" if rule == "minutes" else _t(value)


def _minutes(summary: dict[str, Any]) -> str:
    m = summary.get("runner_minutes")
    if not m:
        return "n/a"
    return ", ".join(f"{os_name} {n}" for os_name, n in sorted(m.items()))


def _run_link(summary: dict[str, Any]) -> str:
    sha = (summary.get("head_sha") or "")[:7]
    rid = summary.get("run_id")
    url = summary.get("run_url")
    attempt = summary.get("run_attempt")
    label = f"{rid}" + (f" #{attempt}" if attempt not in (None, 1) else "")
    if url and re.fullmatch(r"https://github\.com/[\w.-]+/[\w.-]+/actions/runs/\d+", str(url)):
        return f"[{label}]({url}) `{sha}`"
    return f"{label} `{sha}`"


def trend(
    current: dict[str, Any],
    history: list[dict[str, Any]],
    tally: dict[str, int] | None = None,
    note: str | None = None,
    scan: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The comparison of a run with its history, as `trend.json` holds it."""
    rows = compare(current, history)
    reference = inventory_reference(current, history)
    return {
        "schema": "ci-trend/1",
        "run_id": current.get("run_id"),
        "cohort": cohort_key(current),
        "history_read": len(history),
        "history_skipped": tally or {},
        "history_note": note or scan_note(scan),
        "history_scan": scan,
        "baseline_runs": [h.get("run_id") for h in baseline(current, history)],
        "rules": {k: {"relative": r, "absolute": a} for k, (r, a) in RULES.items()},
        "min_baseline": MIN_BASELINE,
        "comparisons": rows,
        "flagged": [r for r in rows if r["verdict"] == "slower"],
        "inventory_reference": reference.get("run_id") if reference else None,
        "inventory": inventory_changes(current, reference),
        "inventory_unavailable": inventory_unavailable(current, reference),
        "failure_rate": failure_rate(current, history),
    }


def markdown(current: dict[str, Any], history: list[dict[str, Any]], result: dict[str, Any]) -> str:
    """The trend as the job summary shows it."""
    out: list[str] = []
    flagged = result["flagged"]
    verdict = f"{len(flagged)} figure(s) slower than the cohort's median" if flagged else "no figure flagged"
    out.append(f"### CI report: {verdict}\n")
    out.append(
        "Advisory only: nothing here fails the run (docs/CI\\_REPORTING.md). "
        f"Run {_run_link(current)}, {cell(current.get('kind'))}, {cell(current.get('conclusion'))}; "
        f"cohort: {cell(result['cohort'], 400)}.\n"
    )
    if result.get("history_note"):
        out.append(f"History: {cell(result['history_note'], 400)}\n")
    rate = result["failure_rate"]
    out.append(f"Failed or cancelled: {rate['failed']} of the latest {rate['runs']} runs of this workflow and kind.\n")
    path = current["critical_path"]
    out.append("#### Critical path\n")
    if path["jobs"]:
        out.append("| Job | Waited | Ran | Ended at |\n| --- | --- | --- | --- |")
        for link in path["jobs"]:
            out.append(f"| {cell(link['name'])} | {_t(link['wait_s'])} | {_t(link['execution_s'])} | {_t(link['end_s'])} |")
        out.append("")
    else:
        out.append(f"Unknown: {cell(path['reason'], 400)}.\n")
    earlier = baseline(current, history)
    out.append("#### Runs of this cohort\n")
    out.append("| Run | Started | Conclusion | Wall | First feedback | Longest queue | Runner minutes | Tests |\n| --- | --- | --- | --- | --- | --- | --- | --- |")
    for s in [current, *earlier]:
        tests = sum((x.get("tests") or 0) for x in (s.get("suites") or {}).values())
        out.append(
            f"| {_run_link(s)} | {cell((_start(s))[:16].replace('T', ' '))} | {cell(s.get('conclusion'))} | {_t(s.get('wall_s'))} | "
            f"{_t(s.get('first_feedback_s'))} | {_t((s.get('queue') or {}).get('max_s'))} | {cell(_minutes(s))} | {tests or 'n/a'} |"
        )
    out.append("")
    rows = result["comparisons"]
    shown = [r for r in rows if r["figure"].startswith(("run:", "job:")) or r["verdict"] in ("slower", "faster")]
    out.append(f"#### Against the cohort's previous {len(earlier)} run(s)\n")
    if rows and all(r["verdict"] == "insufficient history" for r in rows):
        out.append(f"Fewer than {MIN_BASELINE} earlier runs of this cohort hold each figure, so none is compared yet.\n")
    if shown:
        out.append("| Figure | This run | Median | P95 | Runs | Verdict |\n| --- | --- | --- | --- | --- | --- |")
        for r in sorted(shown, key=lambda r: (r["verdict"] != "slower", r["verdict"] != "faster", r["figure"])):
            mark = "**slower**" if r["verdict"] == "slower" else r["verdict"]
            out.append(
                f"| {cell(r['figure'], 200)} | {_v(r['value'], r['rule'])} | {_v(r['median'], r['rule'])} | {_v(r['p95'], r['rule'])} | {r['n']} | {mark} |"
            )
        hidden = len(rows) - len(shown)
        if hidden:
            out.append(f"\n{hidden} step, queue and suite figures are within their cohort's range or lack history; trend.json lists every one.")
        out.append("")
    out.append("#### Jobs\n")
    out.append("| Job | Conclusion | Queue | Ran | Cargo cache | CPUs |\n| --- | --- | --- | --- | --- | --- |")
    for job in current["jobs"]:
        cache = job.get("cache") or {}
        cpus = job.get("runner_cpus") or {}
        out.append(
            f"| {cell(job['name'])} | {cell(job['conclusion'])} | {_t(job['queue_s'])} | {_t(job['execution_s'])} | "
            f"{cell(cache.get('state') or 'n/a')} | {cell(cpus.get('count') or 'n/a')} |"
        )
    out.append("")
    if current["suites"]:
        out.append("#### Suites\n")
        out.append("| Suite | Tests | Failed | Skipped | Test time | Slowest test |\n| --- | --- | --- | --- | --- | --- |")
        for name, s in current["suites"].items():
            slow = s["slowest"][0] if s["slowest"] else None
            slowest = f"{cell(slow['node'], 120)} ({_t(slow['seconds'])})" if slow else "n/a"
            skipped = s["counts"].get("skipped", 0) + s["counts"].get("xfail", 0)
            out.append(f"| {cell(name)} | {s['tests']} | {s['failed_total']} | {skipped} | {_t(s['test_time_s'])} | {slowest} |")
        out.append("")
    failures = current["failures"]
    if failures["jobs"] or failures["tests"]:
        out.append("#### Failures\n")
        for job in failures["jobs"]:
            steps = ", ".join(cell(s) for s in job["steps"]) or "no step failed"
            out.append(f"- {cell(job['name'])}: {cell(job['conclusion'])} ({steps})")
        for suite, nodes in failures["tests"].items():
            total = current["suites"][suite]["failed_total"]
            out.append(f"- {cell(suite)}: {total} test(s) failed, e.g. {cell(nodes[0], 200)}")
        out.append("")
    ref = result["inventory_reference"]
    unavailable = result.get("inventory_unavailable") or []
    out.append("#### Test inventory\n")
    if ref is None:
        out.append("No earlier run with a complete inventory to compare with.\n")
    elif not result["inventory"] and not unavailable:
        out.append(f"Unchanged since run {cell(ref)}.\n")
    elif not result["inventory"]:
        out.append(f"No change found since run {cell(ref)} in the suites this run reported.\n")
    else:
        out.append(f"Compared with run {cell(ref)}.\n")
        out.append("| Suite | Tests | Files added / removed / changed | Skip reasons new / gone |\n| --- | --- | --- | --- |")
        for e in result["inventory"]:
            mark = " **fewer tests**" if e["dropped"] else ""
            files = f"{len(e['files_added'])} / {len(e['files_removed'])} / {len(e['files_changed'])}"
            out.append(
                f"| {cell(e['suite'])} | {e['tests_before'] if e['tests_before'] is not None else 'none'} → "
                f"{e['tests_after'] if e['tests_after'] is not None else 'none'}{mark} | {files} | {len(e['skips_new'])} / {len(e['skips_gone'])} |"
            )
        out.append("")
    if unavailable:
        out.append("Not compared: this run has no complete report of these suites, so whether they lost tests is unknown.\n")
        out.append("| Suite | Tests before | Why |\n| --- | --- | --- |")
        for u in unavailable:
            out.append(f"| {cell(u['suite'])} | {u['tests_before'] if u['tests_before'] is not None else 'n/a'} | {cell(u['reason'], 300)} |")
        out.append("")
    return "\n".join(out) + "\n"


# --------------------------------------------------------------------------
# Network and CLI
# --------------------------------------------------------------------------


def _read_zip(blob: bytes, suffix: str) -> dict[str, bytes]:
    """The members of an artifact's zip with the given suffix, at its top level only, size-checked."""
    found = {}
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        for info in z.infolist():
            name = info.filename
            if not name.endswith(suffix) or "/" in name or "\\" in name or ".." in name:
                continue
            if info.file_size > MAX_MEMBER_BYTES:
                raise ValueError(f"{name} is {info.file_size} bytes, more than {MAX_MEMBER_BYTES}")
            found[name] = z.read(info)
    return found


def _paged(gh: Any, url: str, key: str, max_pages: int = 10) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    sep = "&" if "?" in url else "?"
    for page in range(1, max_pages + 1):
        batch = gh.request(f"{url}{sep}per_page=100&page={page}")[key]
        items += batch
        if len(batch) < 100:
            break
    return items


def read_run(gh: Any, repo: str, run_id: int, attempt: int) -> dict[str, Any]:
    """The attempt's run record, jobs, completed jobs' logs and JUnit suites, and what could not be read.

    For a re-run it also reads the jobs of every attempt (`filter=all`),
    which `missing_jobs` checks the attempt's own list against.
    """
    problems: list[str] = []
    run = gh.request(f"/repos/{repo}/actions/runs/{run_id}/attempts/{attempt}")
    jobs = _paged(gh, f"/repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs", "jobs")
    run_jobs = None
    if attempt != 1:
        try:
            run_jobs = _paged(gh, f"/repos/{repo}/actions/runs/{run_id}/jobs?filter=all", "jobs")
        except urllib.error.HTTPError as e:
            problems.append(f"no job list of the run's earlier attempts: HTTP {e.code}")
    logs: dict[Any, str | None] = {}
    for job in jobs:
        if job.get("status") != "completed":
            continue
        try:
            logs[job["id"]] = gh.request(f"/repos/{repo}/actions/jobs/{job['id']}/logs", raw=True).decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:
            logs[job["id"]] = None
            problems.append(f"no log for job {job['name']}: HTTP {e.code}")
    suites: dict[str, dict[str, Any]] = {}
    unreadable: set[str] = set()
    # Oldest first, so that an artifact a later attempt uploaded again under the same name wins.
    artifacts = _paged(gh, f"/repos/{repo}/actions/runs/{run_id}/artifacts", "artifacts")
    for art in sorted(artifacts, key=lambda a: a.get("created_at") or ""):
        if not art["name"].startswith(JUNIT_PREFIX):
            continue
        if art.get("expired"):
            unreadable.add(art["name"])
            problems.append(f"artifact {art['name']} expired")
            continue
        try:
            members = _read_zip(gh.request(art["archive_download_url"], raw=True), ".xml")
            if len(members) != 1:
                raise ValueError(f"it holds {len(members)} XML reports, not one")
            suites[art["name"]] = suite_summary(next(iter(members.values())))
            unreadable.discard(art["name"])
        except (urllib.error.HTTPError, ValueError, ET.ParseError, zipfile.BadZipFile) as e:
            unreadable.add(art["name"])
            suites.pop(art["name"], None)
            problems.append(f"artifact {art['name']} unreadable: {type(e).__name__}: {e}")
    return {"run": run, "jobs": jobs, "run_jobs": run_jobs, "logs": logs, "suites": suites, "unavailable_suites": sorted(unreadable), "problems": problems}


def read_history(
    gh: Any, repo: str, repository_id: Any, current: dict[str, Any] | None, limit: int, default_branch: str = "main"
) -> tuple[list[dict[str, Any]], dict[str, int], dict[str, Any]]:
    """Earlier runs' summaries from their `ci-run-summary` artifacts (`scan_history`)."""

    def list_page(number: int) -> list[dict[str, Any]]:
        return gh.request(f"/repos/{repo}/actions/artifacts?name={urllib.parse.quote(ARTIFACT)}&per_page={PAGE}&page={number}")["artifacts"]

    def read(art: dict[str, Any]) -> dict[str, Any] | None:
        try:
            member = _read_zip(gh.request(art["archive_download_url"], raw=True), ".json").get("run.json")
            return accept_summary(json.loads(member) if member is not None else None, art["workflow_run"]["id"])
        except (urllib.error.HTTPError, ValueError, zipfile.BadZipFile):
            return None

    return scan_history(list_page, read, repository_id, current, limit, default_branch)


def _write(
    out: Path, current: dict[str, Any], history: list[dict[str, Any]], tally: dict[str, int] | None, note: str | None, scan: dict[str, Any] | None = None
) -> dict[str, Any]:
    result = trend(current, history, tally, note, scan)
    text = markdown(current, history, result)
    (out / "trend.json").write_text(json.dumps(result, indent=1, default=str))
    (out / "trend.md").write_text(text)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as f:
            f.write(text)
    return result


def run_command(args: argparse.Namespace, gh: Any = None) -> int:
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    gh = gh or cb.GitHub(token)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    read = read_run(gh, args.repo, args.run_id, args.attempt)
    run, problems = read["run"], read["problems"]
    needs = workflow_needs(Path(args.workflow_file).read_text()) if args.workflow_file else None
    current = summarise_run(
        run,
        read["jobs"],
        read["logs"],
        read["suites"],
        needs,
        args.default_branch,
        run_jobs=read["run_jobs"],
        unavailable_suites=read["unavailable_suites"],
    )
    current["problems"] = problems
    (out / "run.json").write_text(json.dumps(current, indent=1, default=str))
    history: list[dict[str, Any]] = []
    tally: dict[str, int] | None = None
    scan: dict[str, Any] | None = None
    note = None
    if args.history > 0:
        try:
            history, tally, scan = read_history(gh, args.repo, (run.get("repository") or {}).get("id"), current, args.history, args.default_branch)
        except (urllib.error.URLError, OSError, ValueError, KeyError) as e:
            # The run's own summary stands without a history; the trend says why it has none.
            note = f"could not be read ({type(e).__name__}: {e})"
    else:
        note = "not read (--history 0)"
    result = _write(out, current, history, tally, note, scan)
    # Only numbers and fixed words reach stdout: names from the run are
    # untrusted, and a line of them could read as a workflow command.
    print(
        f"ci-report: run {current['run_id']} {current['conclusion']}; {len(current['jobs'])} jobs, "
        f"{len(current['suites'])} suites, {len(history)} earlier summaries, {len(result['flagged'])} figure(s) flagged slower, "
        f"{len(problems)} problem(s) reading the run"
    )
    return 0


def trend_command(args: argparse.Namespace) -> int:
    history = []
    for root in args.summaries:
        for path in sorted(Path(root).rglob("run.json")):
            data = json.loads(path.read_text())
            if isinstance(data, dict) and data.get("schema") == SCHEMA:
                history.append(data)
    current = json.loads(Path(args.current).read_text()) if args.current else max(history, key=_start, default=None)
    if current is None:
        print("error: no summary found", file=sys.stderr)
        return 2
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    result = _write(out, current, history, None, None)
    print(json.dumps(result, indent=1, default=str) if args.json else (out / "trend.md").read_text())
    return 0


def fetch_command(args: argparse.Namespace, gh: Any = None) -> int:
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    gh = gh or cb.GitHub(token)
    out = Path(args.out)
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        print(f"error: {out} exists and is not an empty directory", file=sys.stderr)
        return 2
    repository_id = gh.request(f"/repos/{args.repo}")["id"]
    history, tally, _ = read_history(gh, args.repo, repository_id, None, args.limit)
    for summary in history:
        dest = out / str(summary["run_id"])
        dest.mkdir(parents=True, exist_ok=True)
        (dest / "run.json").write_text(json.dumps(summary, indent=1))
    print(f"fetched {len(history)} summaries; skipped {json.dumps(tally)}", file=sys.stderr)
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run", help="summarise one run's attempt and compare it with earlier runs")
    r.add_argument("--repo", required=True, help="OWNER/NAME")
    r.add_argument("--run-id", type=int, required=True)
    r.add_argument("--attempt", type=int, required=True)
    r.add_argument("--default-branch", default="main")
    r.add_argument("--workflow-file", help="the workflow file whose needs give the critical path")
    r.add_argument("--out", required=True)
    r.add_argument(
        "--history",
        type=int,
        default=HISTORY_READS,
        help=f"at most this many earlier summaries are downloaded while looking for the cohort's history (default {HISTORY_READS}; 0 reads none)",
    )
    r.set_defaults(func=run_command)
    t = sub.add_parser("trend", help="compare a summary with summaries on disk")
    t.add_argument("summaries", nargs="+", help="directories searched for run.json files")
    t.add_argument("--current", help="the run.json to compare (default: the latest found)")
    t.add_argument("--out", default=".", help="where trend.md and trend.json are written")
    t.add_argument("--json", action="store_true")
    t.set_defaults(func=trend_command)
    f = sub.add_parser("fetch", help="download the repository's ci-run-summary artifacts")
    f.add_argument("--repo", required=True)
    f.add_argument("--out", required=True, help="a new or empty directory")
    f.add_argument("--limit", type=int, default=100)
    f.set_defaults(func=fetch_command)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
