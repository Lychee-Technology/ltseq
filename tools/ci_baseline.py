"""Collect and summarise a baseline of this repository's GitHub Actions runs (#434).

Two steps, so that the numbers in a report can be recomputed from the data
they came from. `collect` reads its token from the `GH_TOKEN` (or
`GITHUB_TOKEN`) environment variable, for example the output of
`gh auth token`:

    python tools/ci_baseline.py collect \\
        --repo Lychee-Technology/ltseq --runs 10 --out ci-baseline/
    python tools/ci_baseline.py report ci-baseline/ > ci-baseline/report.md

`collect` reads, through the GitHub REST API, the latest completed runs of
every workflow, `--runs` of each kind (push to the default branch, pull
request, tag, manual, and any other event) where that many exist. Each kind
is paged through on its own query, with its own `--max-scan` budget, so a
busy kind cannot crowd out a quiet one; `scan.json` records per workflow
and kind how many runs were kept, how many the API holds, and whether the
budget ran out before `--runs` were found. It saves each run's jobs,
steps, artifacts and, unless `--no-logs`, each job's log. With `--junit` it
also downloads the pytest JUnit reports the runs uploaded. It records the
repository's Actions caches, rulesets and branch protection as far as the
token may read them. Everything is written as raw JSON (and logs as text)
under the output directory; nothing is summarised yet.

`report` reads that directory and prints Markdown: per workflow, run kind
and matrix identity (the sorted full names of the run's jobs, which carry
their matrix values; see `matrix_shape`), the queue time, execution time, wall time, time to first
useful feedback and runner minutes, as P50 and P95; per job, the same for
each step, the cargo cache state (cold, partial or exact hit) and the bytes
it restored and saved, and how many crates each cargo invocation compiled;
and from the JUnit reports the slowest test node IDs and every skip and
xfail reason. A figure that the data does not contain is reported as
unavailable, never estimated. `report --json` prints the same as JSON.

Definitions (all in seconds unless the name says otherwise):

- queue: a job's `started_at` minus its `created_at`, the wait for a runner.
- execution: a job's `completed_at` minus its `started_at`.
- wall: the run's last job `completed_at` minus the run's `created_at`.
- first feedback: when the first job of the run failed, its `completed_at`
  minus the run's `created_at`; otherwise the wall time, the moment the
  whole run is known green. That is the first moment an author can act.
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
# Pure helpers (tested in py-ltseq/tests/test_ci_baseline.py)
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


def run_kind(run: dict[str, Any], default_branch: str = "main") -> str:
    """What triggered a run: "main", "pr", "tag", "dispatch", or the raw event."""
    event = run.get("event", "")
    if event == "pull_request":
        return "pr"
    if event == "workflow_dispatch":
        return "dispatch"
    if event == "push":
        # A tag push carries the tag name as its head branch.
        if run.get("head_branch") == default_branch:
            return "main"
        return "tag"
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


def run_metrics(run: dict[str, Any], jobs: list[dict[str, Any]], default_branch: str = "main") -> dict[str, Any]:
    """Wall time, first feedback, runner minutes and per-job timings of one run."""
    finished = [j for j in jobs if j.get("completed_at") and j.get("started_at")]
    created = run.get("created_at")
    # A job that never started (skipped, or cancelled while queued) ends nothing.
    ends = [s for s in (seconds(created, j["completed_at"]) for j in finished) if s is not None]
    wall = max(ends, default=None)
    failures = [seconds(created, j["completed_at"]) for j in finished if j.get("conclusion") == "failure"]
    first_failure = min((s for s in failures if s is not None), default=None)
    minutes: dict[str, int] = defaultdict(int)
    job_rows = []
    for job in jobs:
        execution = seconds(job.get("started_at"), job.get("completed_at"))
        # A job GitHub skipped (an `if:` that was false) has no runner time.
        if execution is not None and job.get("conclusion") != "skipped":
            minutes[runner_os(job)] += math.ceil(execution / 60) if execution > 0 else 0
        job_rows.append(
            {
                "id": job.get("id"),
                "name": job["name"],
                "family": job_family(job["name"]),
                "os": runner_os(job),
                "conclusion": job.get("conclusion"),
                "queue_s": seconds(job.get("created_at"), job.get("started_at")),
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
        "kind": run_kind(run, default_branch),
        "event": run.get("event"),
        "head_sha": run.get("head_sha"),
        "created_at": created,
        "conclusion": run.get("conclusion"),
        "run_attempt": run.get("run_attempt"),
        "shape": matrix_shape(jobs),
        "ambiguous_jobs": ambiguous_jobs(jobs),
        "wall_s": wall,
        "first_feedback_s": first_failure if first_failure is not None else wall,
        "first_failure_s": first_failure,
        "runner_minutes": dict(minutes),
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
    """
    steps: list[dict[str, Any]] = []
    current: dict[str, Any] = {"step": "(setup)", "compiled": 0, "checked": 0, "compiled_crates": [], "finished": [], "pytest": []}
    steps.append(current)
    cache: dict[str, Any] = {"state": None, "primary_key": None, "restored_key": None, "restored_bytes": None, "saved_bytes": None, "saved": None}
    metrics: dict[str, str] = {}
    in_cache_header = False
    last_size: int | None = None
    for raw in text.splitlines():
        line = _STAMP.sub("", raw.lstrip("﻿"))
        step = _STEP.match(line)
        if step:
            current = {"step": step.group(1).strip(), "compiled": 0, "checked": 0, "compiled_crates": [], "finished": [], "pytest": []}
            steps.append(current)
            in_cache_header = step.group(1).startswith("actions/cache@")
            continue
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
    return {"cache": cache, "cargo": cargo_steps, "pytest": pytest_runs, "metrics": metrics}


def junit_summary(xml_text: str, slowest: int = 25) -> dict[str, Any]:
    """Test counts, total time, per-file time, the slowest node IDs, and skip/xfail reasons.

    A node ID is rebuilt from the JUnit class name and test name as pytest
    writes them ("py-ltseq.tests.test_x.TestY" + "test_z[p]" ->
    "py-ltseq/tests/test_x.py::TestY::test_z[p]"), which is close enough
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


# The kinds `collect` reads on a query of its own. A tag push has no
# filter of its own (its head branch is the tag), so "tag" reads every push
# and keeps the tags. Any other event is its own kind (`run_kind` returns
# the event's name): each event GitHub documents as able to trigger a
# workflow is read on an `event=` query of its own, but only when the
# API's counts show runs that none of the four named queries covers; a
# last unfiltered query looks for events missing from this list.
NAMED_KINDS = ("main", "pr", "tag", "dispatch")
OTHER_EVENTS = (
    "branch_protection_rule", "check_run", "check_suite", "create", "delete", "deployment",
    "deployment_status", "discussion", "discussion_comment", "fork", "gollum", "issue_comment",
    "issues", "label", "merge_group", "milestone", "page_build", "public", "pull_request_review",
    "pull_request_review_comment", "pull_request_target", "registry_package", "release",
    "repository_dispatch", "schedule", "status", "watch", "workflow_run",
)  # fmt: skip


def select_runs(
    list_runs: Any, default_branch: str, runs: int, max_scan: int, per_page: int = 100
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The latest `runs` completed runs of each kind of one workflow, and how far each kind was read.

    `list_runs(params, page)` returns one page of the API's run list for
    the query `params` ({"total_count": ..., "workflow_runs": [...]}). Each
    kind is paged through on its own query, reading at most `max_scan` runs,
    so that many pull-request runs cannot hide the runs of `main`.

    Each coverage record says, for one kind: `available`, how many completed
    runs of it the API counts; `scanned`, how many runs its query read;
    `kept`; and `stopped`, why reading stopped: "found" (`runs` kept, or for
    "other" every such run seen), "end" (the history ended), "max_scan" (the
    budget ran out first) or "api_limit" (the API stopped listing before its
    own `total_count`; a filtered list returns at most 1000 runs).
    `truncated` is true for the last two: runs of the kind may exist that
    were not read. "other" is the unfiltered query for events missing from
    `OTHER_EVENTS`; its `available` counts runs of such events.
    """
    selected: dict[Any, dict[str, Any]] = {}
    coverage: list[dict[str, Any]] = []

    def read(name: str, params: dict[str, str], available: int | None, accepts: Any, total: int | None = None) -> dict[str, Any]:
        kept: dict[str, int] = defaultdict(int)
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
                kind = run_kind(run, default_branch)
                if not accepts(kind):
                    continue
                seen += 1
                if kept[kind] < runs and run["id"] not in selected:
                    kept[kind] += 1
                    selected[run["id"]] = run
                if (name != "other" and kept[name] >= runs) or (name == "other" and available is not None and seen >= available):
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
        record = {"kind": name, "query": params, "available": available, "scanned": scanned, "kept": sum(kept.values()), "stopped": stopped, "truncated": stopped in ("max_scan", "api_limit")}
        coverage.append(record)
        # The unfiltered query keeps each event it found under that event's name.
        for kind, n in sorted(kept.items()):
            if kind != name:
                coverage.append({**record, "kind": kind, "available": None, "kept": n})
        return record

    def count(params: dict[str, str]) -> int | None:
        return list_runs(params, 1).get("total_count")

    main_q, push_q, pr_q, dispatch_q = {"event": "push", "branch": default_branch}, {"event": "push"}, {"event": "pull_request"}, {"event": "workflow_dispatch"}
    totals = {name: count(q) for name, q in (("main", main_q), ("push", push_q), ("pr", pr_q), ("dispatch", dispatch_q), ("all", {}))}
    read("main", main_q, totals["main"], lambda k: k == "main", totals["main"])
    read("pr", pr_q, totals["pr"], lambda k: k == "pr", totals["pr"])
    tags = _minus(totals["push"], totals["main"])
    read("tag", push_q, tags, lambda k: k == "tag", totals["push"])
    read("dispatch", dispatch_q, totals["dispatch"], lambda k: k == "dispatch", totals["dispatch"])
    others = _minus(totals["all"], totals["push"], totals["pr"], totals["dispatch"])
    if others != 0:
        for event in OTHER_EVENTS:
            n = count({"event": event})
            if n:
                read(event, {"event": event}, n, lambda k, e=event: k == e, n)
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
    """The raw data `collect` wrote."""
    meta = json.loads((data_dir / "meta.json").read_text())
    runs = []
    for path in sorted((data_dir / "runs").glob("*.json")):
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


def summarise(data: dict[str, Any]) -> dict[str, Any]:
    """Every figure of the report, computed from the raw data."""
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for record in data["runs"]:
        metrics = run_metrics(record["run"], record["jobs"], data["meta"].get("default_branch", "main"))
        metrics["logs"] = record["parsed_logs"]
        metrics["junit"] = record["junit"]
        groups[(record["run"].get("name") or str(record["run"].get("workflow_id")), metrics["kind"], metrics["shape"])].append(metrics)
    out = []
    for (workflow, kind, shape), runs in sorted(groups.items()):
        # A cancelled run stopped early; its times describe the cancellation.
        timed = [r for r in runs if r["conclusion"] in ("success", "failure")]
        group: dict[str, Any] = {
            "workflow": workflow,
            "kind": kind,
            "shape": shape,
            "runs": len(runs),
            "timed_runs": len(timed),
            "conclusions": dict(_count(r["conclusion"] for r in runs)),
            "first_run": min(r["created_at"] for r in runs),
            "last_run": max(r["created_at"] for r in runs),
            "head_shas": sorted({r["head_sha"] for r in runs}),
            "ambiguous_jobs": sorted({name for r in runs for name in r["ambiguous_jobs"]}),
        }
        for key in ("wall_s", "first_feedback_s"):
            group[key] = _p([r[key] for r in timed if r[key] is not None])
        minutes: dict[str, list[float]] = defaultdict(list)
        for r in timed:
            for os_name, m in r["runner_minutes"].items():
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


def _cache_summary(caches: Any, usage: Any) -> dict[str, Any] | None:
    if caches is None:
        return None
    entries = caches.get("actions_caches", []) if isinstance(caches, dict) else []
    return {
        "usage": usage,
        "entries": [
            {k: e.get(k) for k in ("key", "ref", "size_in_bytes", "created_at", "last_accessed_at")}
            for e in sorted(entries, key=lambda e: -(e.get("size_in_bytes") or 0))
        ],
    }


def _mb(value: float | None) -> str:
    return "n/a" if value is None else f"{value / 1e6:.0f} MB"


def markdown(summary: dict[str, Any], slowest: int = 15) -> str:
    """The report as Markdown."""
    meta = summary["meta"]
    lines = [
        f"# CI baseline: {meta['repo']}",
        "",
        f"Collected {meta['collected_at']} by `tools/ci_baseline.py collect` "
        f"(at most {meta['runs_per_kind']} completed runs per workflow and kind; logs: {meta['logs']}, JUnit: {meta['junit']}).",
        "P50 / P95 per group; `n/a` means the data does not contain the figure.",
        "",
        "## Collection coverage",
        "",
    ]
    scan = summary.get("scan")
    if scan is None:
        lines += ["Not recorded (`scan.json` is missing): whether each kind's history was read to the end is unknown.", ""]
    else:
        truncated = [(wf, c) for wf, cs in scan.items() for c in cs if c["truncated"]]
        lines += [
            "Each kind was read on its own query. *Available* is the API's count of completed runs (`?` where it cannot tell); "
            "a truncated kind stopped before its history ended, so it may hold runs that were not read.",
            "",
            "| Workflow | Kind | Kept | Available | Scanned | Stopped |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
        for wf, cs in sorted(scan.items()):
            for c in cs:
                avail = "?" if c["available"] is None else str(c["available"])
                stop = f"**{c['stopped']} (truncated)**" if c["truncated"] else str(c["stopped"])
                lines.append(f"| {wf} | {c['kind']} | {c['kept']} | {avail} | {c['scanned']} | {stop} |")
        lines += ["", f"{len(truncated)} truncated kind(s)." if truncated else "No kind was truncated.", ""]
    for g in summary["groups"]:
        lines += [
            f"## {g['workflow']} · {g['kind']} · {g['shape']}",
            "",
            f"{g['runs']} runs ({', '.join(f'{k}: {v}' for k, v in sorted(g['conclusions'].items(), key=lambda kv: str(kv[0])))}), "
            f"{g['first_run']} to {g['last_run']}; {g['timed_runs']} succeeded or failed and are timed.",
            "",
        ]
        if g["ambiguous_jobs"]:
            lines += [
                "Ambiguous: a run of this group holds more than one job named "
                + ", ".join(f"`{n}`" for n in g["ambiguous_jobs"])
                + "; the API does not tell those matrix entries apart, so a change to them would not split the group.",
                "",
            ]
        lines += [
            "| Figure | P50 | P95 |",
            "| --- | --- | --- |",
            f"| Wall time (created → last job done) | {_fmt(g['wall_s'][0])} | {_fmt(g['wall_s'][1])} |",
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
    caches = summary["caches"]
    lines += ["## Actions caches", ""]
    if caches is None:
        lines.append("Not collected.")
    else:
        lines.append(f"Usage: `{json.dumps(caches['usage'])}`.")
        lines += ["", "| Key | Ref | Size | Last accessed |", "| --- | --- | --- | --- |"]
        lines += [f"| `{e['key']}` | {e['ref']} | {_mb(e['size_in_bytes'])} | {e['last_accessed_at']} |" for e in caches["entries"]]
    lines += ["", "## Rulesets and branch protection", ""]
    for key, value in summary["rules"].items():
        lines.append(f"- {key}: `{json.dumps(value)}`" if value is not None else f"- {key}: not collected")
    lines.append("")
    return "\n".join(lines)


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


def collect(args: argparse.Namespace) -> int:
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token:
        print("warning: no GH_TOKEN or GITHUB_TOKEN; unauthenticated requests are limited to 60 an hour, and logs need a token", file=sys.stderr)
    gh = GitHub(token)
    out = Path(args.out)
    (out / "runs").mkdir(parents=True, exist_ok=True)
    repo = args.repo
    info = gh.request(f"/repos/{repo}")
    default_branch = info["default_branch"]
    workflows = gh.request(f"/repos/{repo}/actions/workflows?per_page=100")["workflows"]
    scan: dict[str, list[dict[str, Any]]] = {}
    for wf in workflows:

        def list_runs(params: dict[str, str], page: int, wf_id: Any = wf["id"]) -> Any:
            query = urllib.parse.urlencode({**params, "status": "completed", "per_page": 100, "page": page})
            return gh.request(f"/repos/{repo}/actions/workflows/{wf_id}/runs?{query}")

        selected, coverage = select_runs(list_runs, default_branch, args.runs, args.max_scan)
        scan[wf["name"]] = coverage
        for run in selected:
            jobs = []
            jpage = 1
            while True:
                batch = gh.request(f"/repos/{repo}/actions/runs/{run['id']}/jobs?filter=latest&per_page=100&page={jpage}")["jobs"]
                jobs += batch
                if len(batch) < 100:
                    break
                jpage += 1
            artifacts = gh.optional(f"/repos/{repo}/actions/runs/{run['id']}/artifacts?per_page=100")
            (out / "runs" / f"{run['id']}.json").write_text(json.dumps({"run": run, "jobs": jobs, "artifacts": artifacts}, indent=1))
            if not args.no_logs:
                log_dir = out / "logs" / str(run["id"])
                log_dir.mkdir(parents=True, exist_ok=True)
                for job in jobs:
                    try:
                        (log_dir / f"{job['id']}.txt").write_bytes(gh.request(f"/repos/{repo}/actions/jobs/{job['id']}/logs", raw=True))
                    except urllib.error.HTTPError as e:
                        # Logs expire (90 days by default) and need a token.
                        print(f"no log for job {job['id']} of run {run['id']}: HTTP {e.code}", file=sys.stderr)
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
    }
    (out / "meta.json").write_text(json.dumps(meta, indent=1))
    return 0


def report(args: argparse.Namespace) -> int:
    summary = summarise(load(Path(args.data)))
    if args.json:
        print(json.dumps(summary, indent=1, default=str))
    else:
        print(markdown(summary, slowest=args.slowest))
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
    c.add_argument("--out", required=True)
    c.add_argument("--runs", type=int, default=10, help="completed runs to keep per workflow and kind (default 10)")
    c.add_argument("--max-scan", type=int, default=300, help="completed runs to look through per workflow and kind (default 300); scan.json says where it ran out")
    c.add_argument("--no-logs", action="store_true", help="skip job logs (no cache, compile or pytest figures)")
    c.add_argument("--junit", action="store_true", help="download the pytest-* JUnit artifacts")
    c.set_defaults(func=collect)
    r = sub.add_parser("report", help="summarise a collected directory as Markdown")
    r.add_argument("data")
    r.add_argument("--json", action="store_true")
    r.add_argument("--slowest", type=int, default=15)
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
