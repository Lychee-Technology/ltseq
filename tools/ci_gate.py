"""Decide one pass/fail for a CI run from the results of its jobs (#442).

`ci.yml`'s `ci-gate` job needs every other job of the workflow, runs whatever
they ended with (`if: always()`), and calls this with their results:

    NEEDS='${{ toJSON(needs) }}' python3 tools/ci_gate.py --expect JOB [JOB ...]

It passes only when every expected job is in NEEDS and succeeded. It fails
when a job failed, was cancelled, was skipped, ended with a result this
script does not know, or is missing from NEEDS, and when NEEDS holds a job
that is not expected (the gate's list and its `needs` disagree). An
unreadable or empty NEEDS fails too. So the one check a ruleset could require
fails closed: a job that did not run never counts as passing, which a
skipped required check would on GitHub.

`--may-skip JOB` lets an expected job's skip pass, for a job that a
change-aware policy skips on purpose. `ci.yml` passes none: no job is skipped
on any change (docs/CI_CHANGE_AWARE.md says why). A job may only be skipped
when its result is `skipped`; it still fails when it ran and failed.

The results are printed, and written as a table to GITHUB_STEP_SUMMARY when
that is set. Only the standard library is used, so the runner's own Python
runs it without a setup step.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

PASS = "success"
SKIPPED = "skipped"


def verdicts(needs: object, expect: list[str], may_skip: list[str]) -> list[tuple[str, str, str | None]]:
    """(job, result, why it fails or None) for each expected job, then each unexpected one."""
    if not isinstance(needs, dict):
        raise ValueError(f"NEEDS is not a JSON object of jobs: {needs!r}")
    rows: list[tuple[str, str, str | None]] = []
    for job in expect:
        entry = needs.get(job)
        result = entry.get("result") if isinstance(entry, dict) else None
        if entry is None:
            rows.append((job, "(missing)", "not in the gate's needs, so its result is unknown"))
        elif not isinstance(result, str) or not result:
            rows.append((job, repr(result), "no result"))
        elif result == PASS:
            rows.append((job, result, None))
        elif result == SKIPPED and job in may_skip:
            rows.append((job, result, None))
        elif result == SKIPPED:
            rows.append((job, result, "skipped, and no policy allows this job to be skipped"))
        else:
            rows.append((job, result, result))
    for job in sorted(set(needs) - set(expect)):
        entry = needs[job]
        result = entry.get("result") if isinstance(entry, dict) else None
        rows.append((job, str(result), "needed by the gate but not expected: the gate's lists disagree"))
    return rows


def summary(rows: list[tuple[str, str, str | None]], passed: bool) -> str:
    lines = [
        f"### CI gate: {'passed' if passed else 'failed'}",
        "",
        "| Job | Result | Gate |",
        "| --- | --- | --- |",
    ]
    lines += [f"| `{job}` | {result} | {'ok' if why is None else why} |" for job, result, why in rows]
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Decide one pass/fail for a CI run from its jobs' results.")
    parser.add_argument("--expect", nargs="+", required=True, metavar="JOB")
    parser.add_argument("--may-skip", nargs="+", default=[], metavar="JOB")
    args = parser.parse_args(argv)
    stray = sorted(set(args.may_skip) - set(args.expect))
    if stray:
        print(f"ci-gate: --may-skip names jobs it does not expect: {', '.join(stray)}", file=sys.stderr)
        return 2
    raw = os.environ.get("NEEDS", "")
    try:
        needs = json.loads(raw)
        rows = verdicts(needs, args.expect, args.may_skip)
    except ValueError as error:
        print(f"ci-gate: cannot read the jobs' results: {error}", file=sys.stderr)
        return 1
    passed = all(why is None for _, _, why in rows)
    for job, result, why in rows:
        print(f"{job}: {result}" + ("" if why is None else f" -- FAIL: {why}"))
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as out:
            out.write(summary(rows, passed))
    if not passed:
        print("ci-gate: failed; every expected job must succeed")
        return 1
    print(f"ci-gate: all {len(args.expect)} jobs succeeded")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
