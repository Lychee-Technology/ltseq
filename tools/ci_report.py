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
searched newest upload first until it holds the cohort's baseline, a
complete `main` inventory and the failure rate's window, and until no
summary not yet listed can belong to a run that started later than those
it holds, within a bounded number of requests (`scan_history`). A summary
it listed but could not read (unreadable or expired) is kept as unread
evidence, not dropped: the trend says when that bound or such a summary,
not the history, left it short or unsure it holds the latest runs
(`history_uncertainty`).

A suite's inventory is compared only on evidence that its report is
complete (`suite_evidence`): the suites a run should have come from the
workflow file's upload steps (`workflow_suites`), and each must have been
written by a test step that succeeded and uploaded by its job in this
attempt, then read without a collection error. A suite's test time is
compared on the same evidence (`unknown_suite_times`); without it the time
is unknown. JUnit reports are parsed by `parse_report`, which refuses any
DTD or entity declaration whatever the document's encoding.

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
import xml.parsers.expat as expat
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
# Pure helpers (tested in py-seqframe/tests/test_ci_report.py)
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



_MATRIX_REF = re.compile(r"\$\{\{\s*matrix\.([\w-]+)\s*\}\}")
_JUNIT_ARG = re.compile(r"--junitxml(?:=|\s+)(\S+)")


def _key_value(text: str) -> tuple[str, str]:
    key, _, value = text.partition(":")
    return key.strip(), value.strip().strip("'\"")


def workflow_suites(text: str) -> dict[str, dict[str, Any]]:
    """Each job id of a workflow file, its matrix keys and the JUnit reports it uploads.

    The expected suites of a run come from here, not from what the run
    happened to upload: every `actions/upload-artifact` step whose artifact
    name starts with `JUNIT_PREFIX` is a suite, with the step that writes
    its report (the step before it whose `run` passes `--junitxml` the
    uploaded path) and the upload step itself, by name, as the jobs API
    names them. A minimal reader for this repository's layout (as
    `workflow_needs`): jobs at indent 2, job keys at 4, matrix keys at 8,
    steps at 6, step keys at 8 and `with:` entries at 10. Each suite is
    `{"artifact", "report", "test_step", "upload_step"}`; `test_step` is
    None when no step writes the uploaded path.
    """
    jobs: dict[str, dict[str, Any]] = {}
    job: dict[str, Any] | None = None
    in_jobs = False
    section = None
    in_matrix = False
    step: dict[str, Any] | None = None
    key: str | None = None
    for raw in text.splitlines():
        if raw.lstrip().startswith("#"):
            continue
        line = raw.split(" #", 1)[0].rstrip()
        stripped = line.strip()
        if not stripped:
            continue
        depth = len(line) - len(line.lstrip())
        if depth == 0:
            in_jobs, job = stripped == "jobs:", None
            continue
        if not in_jobs:
            continue
        if depth == 2 and stripped.endswith(":"):
            job = {"matrix": [], "steps": []}
            jobs[stripped[:-1].strip().strip("'\"")] = job
            section, step = None, None
            continue
        if job is None:
            continue
        if depth == 4:
            section, in_matrix, step = _key_value(stripped)[0], False, None
            continue
        if section == "strategy":
            if depth == 6:
                in_matrix = _key_value(stripped)[0] == "matrix"
            elif depth == 8 and in_matrix and _key_value(stripped)[0] not in ("include", "exclude"):
                job["matrix"].append(_key_value(stripped)[0])
            continue
        if section != "steps":
            continue
        if depth == 6 and stripped.startswith("- "):
            step = {"with": {}}
            job["steps"].append(step)
            key, value = _key_value(stripped[2:])
            step[key] = value
        elif step is None:
            continue
        elif depth == 8:
            key, value = _key_value(stripped)
            if key != "with":
                step[key] = value
        elif key == "with":
            if depth == 10:
                k, value = _key_value(stripped)
                step["with"][k] = value
            elif step["with"]:
                # A block value (`path: |`) of the latest `with:` entry.
                last = list(step["with"])[-1]
                step["with"][last] = f"{step['with'][last]}\n{stripped}".strip()
        elif key is not None:
            step[key] = f"{step.get(key) or ''}\n{stripped}"
    out: dict[str, dict[str, Any]] = {}
    for name, found in jobs.items():
        suites = []
        for i, st in enumerate(found["steps"]):
            artifact = st["with"].get("name", "")
            if not str(st.get("uses", "")).startswith("actions/upload-artifact") or not artifact.startswith(JUNIT_PREFIX):
                continue
            report = st["with"].get("path", "")
            writer = next(
                (
                    w.get("name")
                    for w in reversed(found["steps"][:i])
                    if any(Path(m).name == Path(report).name for m in _JUNIT_ARG.findall(str(w.get("run", ""))))
                ),
                None,
            )
            suites.append({"artifact": artifact, "report": report, "test_step": writer, "upload_step": st.get("name")})
        out[name] = {"matrix": found["matrix"], "suites": suites}
    return out


def _render(template: str | None, values: dict[str, str]) -> str | None:
    """A workflow string with its `${{ matrix.KEY }}` expressions filled in, or None when one cannot be."""
    if template is None:
        return None
    try:
        text = _MATRIX_REF.sub(lambda m: values[m.group(1)], template)
    except KeyError:
        return None
    return None if "${{" in text else text


def expected_suites(jobs: list[dict[str, Any]], specs: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """The JUnit reports each job of an attempt should have uploaded (`workflow_suites`).

    A matrix job's API name is `family (v1, v2)`, its matrix values in the
    order the workflow declares the keys, which fill in the artifact's and
    the steps' names. Each entry: `suite` (None when the name cannot be
    filled in), `template`, `job` (the API job) and the two step names.
    """
    out = []
    for job in jobs:
        family = cb.job_family(job["name"])
        spec = specs.get(family)
        if not spec or not spec["suites"]:
            continue
        found = re.fullmatch(r".*? \((.*)\)", job["name"])
        given = found.group(1).split(", ") if found else []
        values = dict(zip(spec["matrix"], given)) if len(given) == len(spec["matrix"]) else {}
        for suite in spec["suites"]:
            out.append(
                {
                    "suite": _render(suite["artifact"], values),
                    "template": suite["artifact"],
                    "job": job,
                    "test_step": _render(suite["test_step"], values),
                    "upload_step": _render(suite["upload_step"], values),
                }
            )
    return out


def suite_evidence(
    jobs: list[dict[str, Any]],
    specs: dict[str, dict[str, Any]],
    suites: dict[str, dict[str, Any]],
    reports: dict[str, dict[str, Any]],
    carried: set[Any] = frozenset(),  # type: ignore[assignment]
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """For each suite, whether this attempt holds evidence that its report is complete, and why not.

    Every suite the workflow expects of the attempt's jobs (`expected_suites`)
    is checked, as is every report the run holds that no job of the attempt
    is expected to upload. A suite's report is complete only when all of
    this holds:

    - its job ran in this attempt (not carried over from an earlier one);
    - the step that writes the report succeeded: pytest exits 0 only when
      it collected every test and each passed, skipped or xfailed, so a
      failed step (failed tests, a collection error, a crash) leaves it
      unknown whether every test ran;
    - its upload step succeeded, and an artifact of that name exists (an
      upload that matched no file only warns, so success alone is not
      enough);
    - that artifact was uploaded after its job started, so it is not a
      report an earlier attempt left in the run;
    - it was read and parsed, and records no collection error.

    `reports` maps an artifact name to the newest artifact of that name
    (`created_at`, `state` "read", "expired" or "unreadable"). Returns the
    evidence per suite, `{"job", "complete", "reason"}`, and the problems
    that keep the expected set itself from being known (a name that cannot
    be filled in).
    """
    evidence: dict[str, dict[str, Any]] = {}
    problems: list[str] = []
    for exp in expected_suites(jobs, specs):
        job = exp["job"]
        name = exp["suite"]
        if name is None:
            problems.append(f"the name of a report of {job['name']} could not be worked out")
            continue
        if name in evidence:
            evidence[name].update(complete=False, reason="more than one job uploads a report of this name")
            continue
        steps = {s.get("name"): s for s in job.get("steps") or []}
        test, upload = steps.get(exp["test_step"]), steps.get(exp["upload_step"])
        report = reports.get(name)
        if job.get("status") != "completed":
            reason = "its job had not finished"
        elif job.get("id") in carried:
            reason = "its job ran in an earlier attempt"
        elif exp["test_step"] is None:
            reason = "the workflow names no step writing its report"
        elif test is None or test.get("conclusion") != "success":
            ended = "did not run" if test is None else f"ended {test.get('conclusion')}"
            reason = f"its test step {ended}, so whether every test ran is unknown"
        elif upload is None or upload.get("conclusion") != "success":
            reason = "its upload step " + ("did not run" if upload is None else f"ended {upload.get('conclusion')}")
        elif report is None:
            reason = "no report was uploaded"
        elif (lag := cb.seconds(job.get("started_at"), report.get("created_at"))) is None or lag < 0:
            reason = "its only report predates its job, left by an earlier attempt"
        elif report.get("state") != "read" or name not in suites:
            reason = f"its report {'expired' if report.get('state') == 'expired' else 'could not be read'}"
        elif suites[name].get("collection_errors"):
            reason = f"its report records {suites[name]['collection_errors']} collection error(s)"
        else:
            reason = None
        evidence[name] = {"job": job["name"], "complete": reason is None, "reason": reason}
    for name in sorted((set(suites) | set(reports)) - set(evidence)):
        evidence[name] = {
            "job": None,
            "complete": False,
            "reason": "no job of this attempt is expected to upload it (an earlier attempt's report, or one the workflow file does not name)",
        }
    return dict(sorted(evidence.items())), problems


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


class _Declaration(ValueError):
    """A JUnit report that declares a document type or an entity."""


def parse_report(data: bytes | str) -> ET.Element:
    """An untrusted XML report as an element tree, refusing any document type or entity declaration.

    The refusal is the parser's, not a pattern over the bytes: expat
    decodes the document first (UTF-8, UTF-16 with or without a byte order
    mark, or the encoding its declaration names), and a handler raises on
    the first `<!DOCTYPE` (before its internal subset declares anything) and
    on any entity declaration, so no entity is ever defined, let alone
    expanded, whatever the encoding. Without a DTD only XML's five
    predefined entities and character references exist. Anything that is
    not well-formed XML is a `ValueError` too.
    """

    def refuse(*_: Any) -> None:
        raise _Declaration("a JUnit report with a DOCTYPE or ENTITY declaration")

    builder = ET.TreeBuilder()
    parser = expat.ParserCreate()
    parser.StartDoctypeDeclHandler = refuse
    parser.EntityDeclHandler = refuse
    parser.UnparsedEntityDeclHandler = refuse
    parser.NotationDeclHandler = refuse
    parser.ExternalEntityRefHandler = refuse
    parser.buffer_text = True
    parser.StartElementHandler = builder.start
    parser.EndElementHandler = builder.end
    parser.CharacterDataHandler = builder.data
    try:
        # A str is parsed as already decoded (pyexpat hands expat its UTF-8), bytes as encoded.
        parser.Parse(data, True)
    except expat.ExpatError as e:
        raise ValueError(f"not well-formed XML: {e}") from None
    return builder.close()


def suite_summary(xml: bytes | str) -> dict[str, Any]:
    """One pytest JUnit report as counts, test time, failures, skips and inventory.

    `files` maps each test file to its number of tests, their summed time
    and `digest`, a hash of its sorted node IDs, so that two runs' inventories
    compare file by file without keeping 25,000 node IDs. `collection_errors`
    counts the files pytest could not collect, whose tests the report
    therefore lacks (`suite_evidence`). The report of a pull request's run
    is untrusted input here, so it is parsed by `parse_report`, which
    refuses a DOCTYPE or an entity declaration in any encoding (pytest
    writes neither).
    """
    root = parse_report(xml)
    counts: dict[str, int] = defaultdict(int)
    files: dict[str, dict[str, Any]] = {}
    nodes: dict[str, list[str]] = defaultdict(list)
    failed: list[str] = []
    reasons: dict[tuple[str, str], int] = defaultdict(int)
    collection_errors = 0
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
                # pytest records a file it could not collect as an error with this message.
                if child.tag == "error" and child.get("message") == "collection failure":
                    collection_errors += 1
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
        "collection_errors": collection_errors,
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
    reports: dict[str, dict[str, Any]] | None = None,
    specs: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """The machine-readable summary of one run's attempt (`SCHEMA`).

    `jobs` are the attempt's jobs; those not completed yet (the reporting
    job itself, which runs inside the run it reports) are left out and
    listed in `excluded_jobs`, so every figure covers the jobs up to and
    including the gate. `logs` maps a job id to its log text (None when it
    could not be read), `suites` maps a JUnit artifact's name to its
    `suite_summary`, `reports` maps each JUnit artifact's name to the
    newest artifact of that name the run holds (`suite_evidence`), and
    `specs` are the workflow's expected reports (`workflow_suites`). Without a conclusion on the run record (the run is
    still in progress while it reports itself) the conclusion is the jobs':
    "failure" when one failed, timed out or was cancelled, else "success".

    `attempt_scope` is "full" only when the attempt ran every job of the
    run: no job of its list was carried over (`ci_baseline.run_metrics`)
    and the list lacks none of the run's jobs (`missing_jobs`, given
    `run_jobs` for a re-run). Otherwise it is "partial", or "unknown" when
    a re-run's earlier jobs could not be read, and the attempt has no
    run-level figures. `inventory` holds each suite's evidence of a
    complete report (`suite_evidence`) and says whether the whole inventory
    is complete (`_inventory_state`): only then does a missing suite mean
    removed tests.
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
        "inventory": _inventory_state(scope, jobs, specs, suites, reports or {}, metrics["jobs"]),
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


INVENTORY_BASIS = "per-suite evidence"


def _inventory_state(
    scope: str,
    jobs: list[dict[str, Any]],
    specs: dict[str, dict[str, Any]] | None,
    suites: dict[str, dict[str, Any]],
    reports: dict[str, dict[str, Any]],
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Each suite's evidence of a complete report, and whether the run's inventory is complete.

    The inventory is complete only when the attempt ran every job
    (`attempt_scope` "full"), the workflow's expected reports were read and
    every expected suite, and every report the run holds, has evidence of a
    complete report (`suite_evidence`). A suite is never taken as complete
    from the run's conclusion or from the mere presence of its report.
    """
    reasons = []
    if scope != "full":
        reasons.append(f"a {scope} attempt")
    if specs is None:
        evidence: dict[str, dict[str, Any]] = {
            name: {"job": None, "complete": False, "reason": "the workflow file's test reports were not read"}
            for name in sorted(set(suites) | set(reports))
        }
        reasons.append("the workflow file's test reports were not read, so which suites to expect is unknown")
    else:
        carried = {row["id"] for row in rows if row.get("carried_over")}
        evidence, problems = suite_evidence(jobs, specs, suites, reports, carried)
        reasons += problems
    lacking = [name for name, e in evidence.items() if not e["complete"]]
    if lacking:
        reasons.append(f"{len(lacking)} suite(s) without evidence of a complete report")
    return {"basis": INVENTORY_BASIS, "complete": not reasons, "suites": evidence, "unavailable_suites": lacking, "reasons": reasons}


def _complete(summary: dict[str, Any]) -> bool:
    inventory = summary.get("inventory") or {}
    return inventory.get("basis") == INVENTORY_BASIS and inventory.get("complete") is True


def _suite_complete(summary: dict[str, Any], name: str) -> bool:
    inventory = summary.get("inventory") or {}
    if inventory.get("basis") != INVENTORY_BASIS:
        return False
    return ((inventory.get("suites") or {}).get(name) or {}).get("complete") is True


def _int(value: str | None) -> int | None:
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def _has_cache_step(job: dict[str, Any]) -> bool:
    return any(str(s.get("name", "")).lower().startswith("cache") for s in job.get("steps") or [])


def suite_figure(name: str) -> str:
    return f"suite: {name}, test time"


def unknown_suite_times(summary: dict[str, Any]) -> dict[str, str]:
    """The suites whose test time is not this attempt's complete measurement: figure name -> why.

    A suite's report gives a test time only with the evidence its inventory
    needs (`suite_evidence`): its job ran in this attempt, its test step
    succeeded, and the report was uploaded after the job started, read, and
    records no collection error. Otherwise the report may be an earlier
    attempt's, or a step's that stopped early, so its time is unknown, not
    measured. That holds for every suite the run holds, expects or names
    in its evidence, and for a summary without per-suite evidence, whose
    suites are all unknown.
    """
    inventory = summary.get("inventory") or {}
    evidence = (inventory.get("suites") or {}) if inventory.get("basis") == INVENTORY_BASIS else {}
    out = {}
    for name in sorted(set(summary.get("suites") or {}) | set(evidence)):
        if _suite_complete(summary, name):
            continue
        why = (evidence.get(name) or {}).get("reason") or "the summary records no evidence that its report is complete"
        out[suite_figure(name)] = why
    return out


def figures(summary: dict[str, Any]) -> dict[str, tuple[float, str]]:
    """Every comparable figure of a summary: name -> (value, rule kind).

    Run-level figures only for a successful attempt that ran every job, a
    job's only when it succeeded, a step's only when it succeeded: a failure
    ends a run, a job or a step early, so its time is not comparable. A
    suite's test time only when the summary holds evidence that its report
    is this attempt's complete one (`unknown_suite_times`), so a stale or
    cut-short report is never compared, in the run or in its baseline.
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
    unknown = unknown_suite_times(summary)
    for name, suite in (summary.get("suites") or {}).items():
        figure = suite_figure(name)
        if figure not in unknown and not suite.get("failed_total") and suite.get("test_time_s") is not None:
            out[figure] = (suite["test_time_s"], "seconds")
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
    when it is below the median by both, else "within". A suite whose test
    time this run did not measure (`unknown_suite_times`) is a row with no
    value, the verdict "unknown" and the reason, never compared.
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
    for name, why in unknown_suite_times(current).items():
        rows.append({"figure": name, "rule": "seconds", "value": None, "n": 0, "median": None, "p95": None, "verdict": "unknown", "reason": why})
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
    """The suites whose tests the run cannot be said to have kept, lost or changed.

    A suite is compared only on evidence (`_inventory_state`): its report
    in this run is complete, or, for a suite the run has no report of, the
    run's whole inventory is complete, so the workflow no longer runs it.
    Every other suite the run expected, holds or the reference holds is
    listed here with the reason, not compared.
    """
    if reference is None:
        return []
    before_all, after_all = reference.get("suites") or {}, current.get("suites") or {}
    state = current.get("inventory") or {}
    evidence = state.get("suites") or {}
    reasons = "; ".join(state.get("reasons") or ["the run's inventory is not known to be complete"])
    out = []
    for name in sorted(set(before_all) | set(after_all) | set(evidence)):
        if _suite_complete(current, name) or (name not in after_all and name not in evidence and _complete(current)):
            continue
        reason = (evidence.get(name) or {}).get("reason") if name in evidence else None
        out.append(
            {
                "suite": name,
                "tests_before": (before_all.get(name) or {}).get("tests"),
                "tests_after": (after_all.get(name) or {}).get("tests"),
                "reason": reason or reasons,
            }
        )
    return out


def inventory_changes(current: dict[str, Any], reference: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Per suite, how the run's tests differ from the reference run's.

    Each entry: the suite, its test counts before and after, the files added,
    removed and changed (same file, different node IDs), skip and xfail
    reasons that appeared or disappeared, and `dropped`: whether the suite
    lost tests or is missing altogether. Only suites with evidence are
    compared (`inventory_unavailable` lists the rest): a suite whose report
    is complete, and a suite missing from a run whose inventory is
    complete, which counts as removed.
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


UNREAD = ("unreadable", "expired")


def _could_hold(current: dict[str, Any], what: str, branch: Any, default_branch: str) -> bool:
    """Whether a summary of a run on `branch` could be a member of `what`.

    The one branch rule of the history search: `scan_history` skips an
    artifact unread only when this is False for everything still wanted
    (`_could_matter`), and `history_uncertainty` counts an unread one
    against each selection for which it is True. A branch that is not
    established (missing, null, empty or not a string) could be any
    branch, the default one included, so it could hold every selection.
    """
    if not isinstance(branch, str) or not branch:
        return True
    if what == "main inventory" or current.get("kind") == "main":
        return branch == default_branch
    return True


def _could_matter(current: dict[str, Any] | None, wanted: Iterable[str], branch: Any, default_branch: str) -> bool:
    """Whether an artifact of a run on `branch` could change any selection in `wanted` (no current run: any artifact)."""
    return current is None or any(_could_hold(current, what, branch, default_branch) for what in wanted)


def history_uncertainty(
    current: dict[str, Any],
    history: Iterable[dict[str, Any]],
    frontier: str | None,
    unread: Iterable[dict[str, Any]] = (),
    listing_ended: bool = False,
    default_branch: str = "main",
) -> dict[str, list[str]]:
    """Each selection of the trend that summaries not read could change, and why: selection -> causes.

    The selections are the cohort's baseline ("cohort runs"), the `main`
    inventory reference ("main inventory") and the failure rate's window
    ("runs of the kind"), each the latest earlier runs by attempt start.
    The artifact list is ordered by upload instead, and the two disagree
    when runs overlap or are re-run. But a run's summary is uploaded after
    its attempt started, so a summary uploaded at U is of a run that started
    no later than U. Every summary the scan did not read is such a bound,
    and each is checked against every selection the same way, whatever kept
    it from being read:

    - "unlisted": the artifacts not listed yet, all uploaded no later than
      `frontier` (the oldest upload listed so far; None, nothing listed, is
      no bound). None remain once the listing ended. These count only
      against a full selection: a selection still short is what the search
      goes on looking for (`history_wants`).
    - "unreadable" or "expired": each entry of `unread`, an artifact of
      this repository listed but not read (`{"uploaded", "branch", "why"}`).
      It could be a member of any selection its branch can hold
      (`_could_hold`): of one not full, which it could join, and of a full
      one whose oldest member started before its upload, which it could
      displace.

    A selection is settled only when no unread summary can change it.
    """
    history = list(history)
    unread = list(unread)
    selections = {
        "cohort runs": (baseline(current, history), BASELINE_RUNS),
        "main inventory": ([r] if (r := _main_reference(current, history, "main")) else [], 1),
        "runs of the kind": (_same_kind(current, history)[: FAILURE_WINDOW - 1], FAILURE_WINDOW - 1),
    }
    out: dict[str, list[str]] = {}
    for what, (members, size) in selections.items():
        full = len(members) >= size
        oldest = _start(members[-1]) if members else None
        causes = set()
        if full and not listing_ended and _may_start_after(frontier, oldest):
            causes.add("unlisted")
        for entry in unread:
            if _could_hold(current, what, entry.get("branch"), default_branch) and (
                not full or _may_start_after(entry.get("uploaded"), oldest)
            ):
                causes.add(entry.get("why") or "unreadable")
        if causes:
            out[what] = sorted(causes)
    return out


def _may_start_after(uploaded: str | None, oldest: str | None) -> bool:
    """Whether a run whose summary was uploaded at `uploaded` can have started after `oldest` (unknown times: yes)."""
    if uploaded is None or oldest is None:
        return True
    gap = cb.seconds(uploaded, oldest)
    return gap is None or gap < 0


def history_unsettled(current: dict[str, Any], history: Iterable[dict[str, Any]], frontier: str | None) -> list[str]:
    """The full selections that an artifact not yet listed could still displace (`history_uncertainty`)."""
    return list(history_uncertainty(current, history, frontier))


def _untrusted(art: dict[str, Any], repository_id: Any, current_run_id: Any, seen: set[Any]) -> str | None:
    """Why an artifact may not be read as history, or None when it may.

    Not when it is the current run's, its run's head is not in this
    repository (a fork's pull request runs its own copy of ci.yml and could
    upload anything under the name), another of a run already read (only
    one per run is read), or it expired. An expired artifact of this
    repository was a summary the trend could have used, so the scan keeps
    it as unread evidence (`history_uncertainty`).
    """
    wr = art.get("workflow_run") or {}
    if current_run_id is not None and wr.get("id") == current_run_id:
        return "current"
    if repository_id is None or wr.get("head_repository_id") != repository_id or wr.get("repository_id") != repository_id:
        return "fork"
    if wr.get("id") in seen:
        return "duplicate"
    if art.get("expired"):
        return "expired"
    return None


class UnreadableSummary(Exception):
    """A `ci-run-summary` artifact whose content could not be obtained (`scan_history`'s `read`)."""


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
    `ci-run-summary` artifacts, newest upload first, `PAGE` per page;
    `read(art)` downloads one and returns its summary, None when what it
    holds is not a summary of this schema for its run (that run has none
    the trend could use), or raises `UnreadableSummary` when it could not be
    downloaded or opened. Artifacts are taken in order and checked by
    `_untrusted`; summaries are downloaded while `history_wants` names
    something still missing, so a burst of other cohorts' runs costs reads
    but cannot end the search early, and while `history_unsettled` names
    something found but not yet known to be the latest by attempt start, so
    a run that started later but uploaded sooner than the runs found cannot
    be passed over. An artifact whose branch cannot hold what is still
    wanted (a `main` run's cohort and kind are on the default branch, as is
    the main inventory) is skipped without a download, by the rule
    `history_uncertainty` applies to unread artifacts (`_could_hold`): one
    whose branch is not established could be on the default branch, so it
    is read. Without a `current` run every trusted artifact is read, up to
    `limit`.

    Every artifact of this repository that was listed but could not be
    read, unreadable or expired, is kept (`unread`: its upload time and
    branch), not just counted: when the scan ends, however it ends, each is
    checked against every selection with the artifacts never listed
    (`history_uncertainty`), so a summary the scan could not read can no
    more pass for absent than one it never listed.

    The search is bounded: at most `limit` downloads and `max_pages` list
    pages. The returned `scan` says how far it went, why it stopped
    ("satisfied", "listing ended", "read limit" or "page limit"), what
    was still missing (`short`), which selections unread summaries could
    still change (`unsettled`, with the causes in `unsettled_by`) and the
    unread artifacts themselves, so a trend can say when the limit or an
    unreadable history, not the history itself, is why it has too few runs,
    or may not have the latest ones.
    """
    history: list[dict[str, Any]] = []
    seen: set[Any] = set()
    tally = {"expired": 0, "fork": 0, "current": 0, "duplicate": 0, "not needed": 0, "not a summary": 0, "unreadable": 0}
    scan: dict[str, Any] = {"limit": limit, "max_pages": max_pages, "read": 0, "listed": 0, "pages": 0, "stopped": "listing ended"}
    current_id = current.get("run_id") if current else None
    frontier: str | None = None
    unread: list[dict[str, Any]] = []

    def wants() -> dict[str, int]:
        if current is None:
            return {"summaries": limit - scan["read"]} if scan["read"] < limit else {}
        missing = history_wants(current, history)
        # Only what reading on could still change: an artifact already found
        # unreadable stays so, and is accounted for when the scan ends.
        return {**missing, **{what: 0 for what in history_unsettled(current, history, frontier) if what not in missing}}

    def keep_unread(art: dict[str, Any], why: str) -> None:
        wr = art.get("workflow_run") or {}
        seen.add(wr.get("id"))
        unread.append({"run_id": wr.get("id"), "uploaded": art.get("created_at"), "branch": wr.get("head_branch"), "why": why})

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
            # Listed newest upload first: nothing after this was uploaded later.
            created = art.get("created_at")
            if created and (frontier is None or (cb.seconds(created, frontier) or 0) > 0):
                frontier = created
            why = _untrusted(art, repository_id, current_id, seen)
            if why == "expired":
                tally[why] += 1
                keep_unread(art, why)
                continue
            if why:
                tally[why] += 1
                continue
            # The same rule as `history_uncertainty`'s: an unknown branch could be the default one.
            if not _could_matter(current, wanted, (art.get("workflow_run") or {}).get("head_branch"), default_branch):
                tally["not needed"] += 1
                continue
            if scan["read"] >= limit:
                stopped = "read limit"
                break
            seen.add((art.get("workflow_run") or {}).get("id"))
            scan["read"] += 1
            try:
                data = read(art)
            except UnreadableSummary:
                tally["unreadable"] += 1
                keep_unread(art, "unreadable")
                continue
            if data is None:
                tally["not a summary"] += 1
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
    scan["frontier"] = frontier
    scan["unread"] = unread
    if current is None:
        scan["short"], scan["unsettled"], scan["unsettled_by"] = {}, [], {}
    else:
        # After "listing ended" no artifact is left unlisted; the unread ones still count.
        uncertainty = history_uncertainty(current, history, frontier, unread, stopped == "listing ended", default_branch)
        scan["short"] = history_wants(current, history)
        scan["unsettled"], scan["unsettled_by"] = list(uncertainty), uncertainty
    return history, tally, scan


def scan_note(scan: dict[str, Any] | None) -> str | None:
    """A sentence for the trend when the scan's limit or unread summaries, not the history, left it short or uncertain."""
    if not scan:
        return None
    at_limit = scan.get("stopped") in ("read limit", "page limit")
    short = (scan.get("short") or {}) if at_limit else {}
    by = scan.get("unsettled_by")
    if by is None:
        by = {w: ["unlisted"] for w in scan.get("unsettled") or []}
    named = {"cohort runs": "the cohort's baseline", "main inventory": "the main inventory reference", "runs of the kind": "the failure rate's window"}
    parts = []
    if short:
        lacking = ", ".join(f"{n} {what}" if what != "main inventory" else "a complete main inventory" for what, n in short.items())
        parts.append(f"still lacking {lacking}")
    unlisted = [w for w, causes in by.items() if "unlisted" in causes]
    if unlisted:
        which = ", ".join(named.get(w, w) for w in unlisted)
        parts.append(f"{which} may not be the latest: an unread summary, uploaded earlier, may be of a run that started later")
    blocked = [w for w, causes in by.items() if set(causes) & set(UNREAD)]
    if blocked:
        counts: dict[str, int] = defaultdict(int)
        for entry in scan.get("unread") or []:
            counts[entry.get("why") or "unreadable"] += 1
        which = ", ".join(named.get(w, w) for w in blocked)
        kinds = ", ".join(f"{n} {why}" for why, n in sorted(counts.items()))
        parts.append(
            f"{which} may be incomplete or not the latest: of the summaries of this repository that could not be read ({kinds}), "
            "at least one could be of a run that belongs there"
        )
    if not parts:
        return None
    if not at_limit:
        return "; ".join(parts)
    limit = f"{scan['limit']} summaries read" if scan["stopped"] == "read limit" else f"{scan['max_pages']} pages listed"
    return f"the search stopped at its limit ({limit}, {scan['listed']} artifacts listed); " + "; ".join(parts) + "; raise --history to look further"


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
        # What the trend holds that may not be the latest by attempt start (`history_unsettled`).
        "history_uncertain": list((scan or {}).get("unsettled") or []),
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
    unknown = {r["figure"]: r.get("reason") for r in result["comparisons"] if r["verdict"] == "unknown"}
    rows = [r for r in result["comparisons"] if r["verdict"] != "unknown"]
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
            took = "unknown" if suite_figure(name) in unknown else _t(s["test_time_s"])
            out.append(f"| {cell(name)} | {s['tests']} | {s['failed_total']} | {skipped} | {took} | {slowest} |")
        out.append("")
    if unknown:
        out.append("Test time unknown, so not compared: these reports are not known to be this attempt's complete ones.\n")
        out.append("| Figure | Why |\n| --- | --- |")
        for figure, why in unknown.items():
            out.append(f"| {cell(figure, 200)} | {cell(why or 'unknown', 300)} |")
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
    reports: dict[str, dict[str, Any]] = {}
    # Only the newest artifact of each name is read: a report an earlier
    # attempt left under the same name is older than the job that should
    # have replaced it, which `suite_evidence` checks.
    artifacts = _paged(gh, f"/repos/{repo}/actions/runs/{run_id}/artifacts", "artifacts")
    newest: dict[str, dict[str, Any]] = {}
    for art in sorted(artifacts, key=lambda a: a.get("created_at") or ""):
        if art["name"].startswith(JUNIT_PREFIX):
            newest[art["name"]] = art
    for name, art in sorted(newest.items()):
        report = {"created_at": art.get("created_at"), "state": "read"}
        reports[name] = report
        if art.get("expired"):
            report["state"] = "expired"
            problems.append(f"artifact {name} expired")
            continue
        try:
            members = _read_zip(gh.request(art["archive_download_url"], raw=True), ".xml")
            if len(members) != 1:
                raise ValueError(f"it holds {len(members)} XML reports, not one")
            suites[name] = suite_summary(next(iter(members.values())))
        except (urllib.error.HTTPError, ValueError, zipfile.BadZipFile) as e:
            report["state"] = "unreadable"
            problems.append(f"artifact {name} unreadable: {type(e).__name__}: {e}")
    return {"run": run, "jobs": jobs, "run_jobs": run_jobs, "logs": logs, "suites": suites, "reports": reports, "problems": problems}


def read_history(
    gh: Any, repo: str, repository_id: Any, current: dict[str, Any] | None, limit: int, default_branch: str = "main"
) -> tuple[list[dict[str, Any]], dict[str, int], dict[str, Any]]:
    """Earlier runs' summaries from their `ci-run-summary` artifacts (`scan_history`)."""

    def list_page(number: int) -> list[dict[str, Any]]:
        return gh.request(f"/repos/{repo}/actions/artifacts?name={urllib.parse.quote(ARTIFACT)}&per_page={PAGE}&page={number}")["artifacts"]

    def read(art: dict[str, Any]) -> dict[str, Any] | None:
        # What keeps the content from being had is unreadable (`UnreadableSummary`);
        # content had and found not to be this run's summary is None.
        try:
            member = _read_zip(gh.request(art["archive_download_url"], raw=True), ".json").get("run.json")
            data = json.loads(member) if member is not None else None
        except (urllib.error.URLError, OSError, ValueError, zipfile.BadZipFile) as e:
            raise UnreadableSummary(f"{type(e).__name__}: {e}") from None
        return accept_summary(data, art["workflow_run"]["id"])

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
    workflow_text = Path(args.workflow_file).read_text() if args.workflow_file else None
    needs = workflow_needs(workflow_text) if workflow_text is not None else None
    specs = workflow_suites(workflow_text) if workflow_text is not None else None
    current = summarise_run(
        run,
        read["jobs"],
        read["logs"],
        read["suites"],
        needs,
        args.default_branch,
        run_jobs=read["run_jobs"],
        reports=read["reports"],
        specs=specs,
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
