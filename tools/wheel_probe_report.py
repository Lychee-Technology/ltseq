"""Compare the two layouts one run of the wheel reuse probe timed (#440).

The probe (.github/workflows/wheel-reuse-probe.yml) runs, in one run and on
one commit, ci.yml's Linux 3.13 work in today's layout and in the reuse
layout (docs/CI_ARTIFACT_REUSE.md):

- built here (today): `suite-built-here` (ci.yml's `build-and-test` for
  3.13, step for step) and `memory-harness-built-here` (ci.yml's
  `memory-harness`, step for step);
- reuse: `build-wheel`, then `from-wheel (memory)` and `from-wheel (suite)`
  (build-and-test's Python steps from the wheel), beside `rust-checks`
  (build-and-test's Rust steps).

This reads the jobs of one attempt of such a run, as the API lists them:

    gh api repos/OWNER/REPO/actions/runs/RUN_ID/attempts/1/jobs --paginate --slurp > jobs.json
    python tools/wheel_probe_report.py jobs.json [--json]

and prints, per scope (the memory harness, the suite, both), each layout's
critical path and runner time, and the reuse layout's transfer.

Definitions (seconds; the API's timestamps are whole seconds):

- start: the earliest `created_at` of the attempt's jobs. Every job without
  `needs:` is created when the attempt starts, in both layouts, so both
  are timed from the same moment, and each job's queue time counts.
- critical path of a layout: the latest `completed_at` of its jobs minus
  the start. It includes each job's wait for a runner, its set-up, a
  consumer's wait for `build-wheel` (`needs:`), the upload and the
  download, and every step either layout runs.
- runner time: the sum of the jobs' execution (`completed_at` minus
  `started_at`); billed minutes round each job up to a whole minute, as
  GitHub bills them. `build-wheel` serves every consumer, so it is counted
  once per scope.
- transfer: `build-wheel`'s "Upload the wheel" step plus the consumer's
  "Download the wheel" step. The wait is the consumer's `started_at` minus
  `build-wheel`'s `completed_at`: the dependency and the runner start-up.

A scope is compared only when every one of its jobs ran and succeeded in
this attempt: a failed, cancelled or skipped job, or one carried over from
an earlier attempt, ends early or not at all, and its time compares
nothing. Jobs of more than one run, attempt or commit are refused.

Only the standard library is used.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

# The jobs of each layout, per scope, by the names the API gives them.
SCOPES = {
    "memory harness": {
        "built here": ["memory-harness-built-here"],
        "reuse": ["build-wheel", "from-wheel (memory)"],
    },
    "suite": {
        "built here": ["suite-built-here"],
        "reuse": ["build-wheel", "from-wheel (suite)", "rust-checks"],
    },
    "both": {
        "built here": ["suite-built-here", "memory-harness-built-here"],
        "reuse": ["build-wheel", "from-wheel (suite)", "from-wheel (memory)", "rust-checks"],
    },
}
PRODUCER = "build-wheel"
CONSUMERS = ("from-wheel (memory)", "from-wheel (suite)")
UPLOAD = "Upload the wheel"
DOWNLOAD = "Download the wheel"
# The step each layout builds the extension in.
BUILD_STEPS = {"build-wheel": "Build the wheel and record it", "suite-built-here": "Build Rust extension", "memory-harness-built-here": "Build Rust extension"}


class Unusable(Exception):
    """The jobs are not one attempt of one run on one commit."""


def parse_time(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def seconds(start: str | None, end: str | None) -> float | None:
    a, b = parse_time(start), parse_time(end)
    return None if a is None or b is None else (b - a).total_seconds()


def load_jobs(data: Any) -> list[dict]:
    """The jobs of a jobs listing: one page (`{"jobs": [...]}`) or several (`--slurp`)."""
    pages = data if isinstance(data, list) else [data]
    jobs = [job for page in pages for job in page.get("jobs", [])]
    if not jobs:
        raise Unusable("the listing holds no jobs")
    return jobs


def step_seconds(job: dict, name: str) -> float | None:
    for step in job.get("steps") or []:
        if step.get("name") == name and step.get("conclusion") == "success":
            return seconds(step.get("started_at"), step.get("completed_at"))
    return None


def compare(jobs: list[dict]) -> dict[str, Any]:
    """Each scope's critical path, runner time and transfer, per layout."""
    for key in ("run_id", "run_attempt", "head_sha"):
        values = {job.get(key) for job in jobs}
        if len(values) != 1:
            raise Unusable(f"the jobs are of more than one {key}: {sorted(map(str, values))}")
    names = [job["name"] for job in jobs]
    twice = sorted({n for n in names if names.count(n) > 1})
    if twice:
        raise Unusable(f"more than one job is named {', '.join(twice)}")
    by_name = {job["name"]: job for job in jobs}
    start = min((job["created_at"] for job in jobs), key=lambda t: datetime.fromisoformat(t.replace("Z", "+00:00")))
    carried = sorted(job["name"] for job in jobs if job.get("started_at") and (seconds(start, job["started_at"]) or 0) < 0)
    if carried:
        raise Unusable(f"{', '.join(carried)} started before the attempt: carried over from an earlier one")

    def usable(name: str) -> str | None:
        job = by_name.get(name)
        if job is None:
            return f"{name} is not in the run"
        if job.get("conclusion") != "success":
            return f"{name} ended {job.get('conclusion') or job.get('status')}"
        return None

    scopes: dict[str, Any] = {}
    for scope, layouts in SCOPES.items():
        problems = [p for names_ in layouts.values() for p in map(usable, names_) if p]
        if problems:
            scopes[scope] = {"compared": False, "why": sorted(set(problems))}
            continue
        result: dict[str, Any] = {"compared": True}
        for layout, layout_jobs in layouts.items():
            executions = [seconds(by_name[n]["started_at"], by_name[n]["completed_at"]) or 0.0 for n in layout_jobs]
            result[layout] = {
                "jobs": layout_jobs,
                "critical_path_s": max(seconds(start, by_name[n]["completed_at"]) or 0.0 for n in layout_jobs),
                "runner_s": sum(executions),
                "billed_minutes": sum(math.ceil(e / 60) for e in executions),
            }
        result["saved_critical_path_s"] = result["built here"]["critical_path_s"] - result["reuse"]["critical_path_s"]
        result["saved_runner_s"] = result["built here"]["runner_s"] - result["reuse"]["runner_s"]
        scopes[scope] = result
    if scopes["both"]["compared"]:
        # Reuse leaves the memory harness off the critical path only if it ends first.
        memory_end = seconds(start, by_name["from-wheel (memory)"]["completed_at"])
        suite_end = max(seconds(start, by_name[n]["completed_at"]) or 0.0 for n in ("from-wheel (suite)", "rust-checks"))
        scopes["both"]["memory_ends_first"] = memory_end is not None and memory_end <= suite_end

    producer = by_name.get(PRODUCER)
    transfer = {}
    for name in CONSUMERS:
        consumer = by_name.get(name)
        if producer is None or consumer is None or usable(PRODUCER) or usable(name):
            continue
        upload, download = step_seconds(producer, UPLOAD), step_seconds(consumer, DOWNLOAD)
        transfer[name] = {
            "upload_s": upload,
            "download_s": download,
            "transfer_s": None if upload is None or download is None else upload + download,
            "wait_s": seconds(producer["completed_at"], consumer["started_at"]),
        }
    builds = {name: step_seconds(by_name[name], step) for name, step in BUILD_STEPS.items() if name in by_name}
    first = jobs[0]
    return {"run_id": first.get("run_id"), "run_attempt": first.get("run_attempt"), "head_sha": first.get("head_sha"), "start": start, "scopes": scopes, "transfer": transfer, "build_steps_s": builds}


def fmt(value: float | None) -> str:
    if value is None:
        return "unavailable"
    sign = "-" if value < 0 else ""
    value = abs(value)
    return f"{sign}{int(value // 60)} min {int(value % 60):02d} s" if value >= 60 else f"{sign}{value:.0f} s"


def markdown(report: dict[str, Any]) -> str:
    lines = [f"Run {report['run_id']}, attempt {report['run_attempt']}, commit `{report['head_sha']}`, timed from {report['start']}.", ""]
    lines += ["| Scope | Layout | Critical path | Runner time | Billed minutes |", "| --- | --- | --- | --- | --- |"]
    notes = []
    for scope, result in report["scopes"].items():
        if not result["compared"]:
            notes.append(f"- {scope}: not compared ({'; '.join(result['why'])}).")
            continue
        for layout in ("built here", "reuse"):
            r = result[layout]
            lines.append(f"| {scope} | {layout} ({', '.join(r['jobs'])}) | {fmt(r['critical_path_s'])} | {fmt(r['runner_s'])} | {r['billed_minutes']} |")
        notes.append(f"- {scope}: reuse saves {fmt(result['saved_critical_path_s'])} of critical path and {fmt(result['saved_runner_s'])} of runner time.")
        if "memory_ends_first" in result:
            notes.append(f"- With reuse, the memory harness ends {'before' if result['memory_ends_first'] else 'after'} the suite's critical path.")
    lines += [""] + notes + ["", "| Consumer | Upload | Download | Transfer | Wait for the producer |", "| --- | --- | --- | --- | --- |"]
    for name, t in report["transfer"].items():
        lines.append(f"| {name} | {fmt(t['upload_s'])} | {fmt(t['download_s'])} | {fmt(t['transfer_s'])} | {fmt(t['wait_s'])} |")
    lines += ["", "| Job | Build step |", "| --- | --- |"]
    lines += [f"| {name} | {fmt(s)} |" for name, s in report["build_steps_s"].items()]
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("jobs", type=Path, help="the attempt's jobs, as the API lists them")
    parser.add_argument("--json", action="store_true", help="print JSON instead of Markdown")
    args = parser.parse_args(argv)
    try:
        report = compare(load_jobs(json.loads(args.jobs.read_text())))
    except (OSError, ValueError, KeyError, Unusable) as err:
        print(f"error: {err}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2) if args.json else markdown(report), end="" if not args.json else "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
