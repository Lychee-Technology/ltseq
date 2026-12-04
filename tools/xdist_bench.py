"""Measure the Python suite serially and under pytest-xdist, and compare the runs (#436).

    python tools/xdist_bench.py run --out DIR --label LABEL -- pytest ARGS...
    python tools/xdist_bench.py compare DIR --reference LABEL

`run` starts the command (with `--junitxml=DIR/LABEL.xml` appended), samples
its whole process tree every `--interval` seconds, and writes
`DIR/LABEL.json`: wall time, the CPU time of the tree (user and system, from
the kernel's accounting of reaped children, so a test's own subprocesses
count), the peak of the tree's summed resident memory and of any one
process's, the peak number of processes and threads, the CPU affinity, the
load average before and after, the Python version and the commit. The
command's own output goes to `DIR/LABEL.log`. Sampling needs psutil (the
`bench` group) beside pytest-xdist; a summed RSS counts pages shared
between processes once per process.

`run` removes an earlier `DIR/LABEL.xml` before it starts the command, and
records the SHA-256 of the report the command wrote (`junit_sha256`, null
when it wrote none), so a report left by an earlier run with the same label
is never read as this run's.

`compare` reads every `LABEL.json` and `LABEL.xml` in DIR and prints a
Markdown table of the runs, then checks each run's JUnit report against the
reference run's: the same node IDs, each with the same outcome, and every
skip and xfail with the same reason. A run that differs is listed with its
differences, and the exit status is 1. So is it when the reference or any
run exited with a nonzero status, whatever its report says, or when a run's
report is missing or is not the one its run wrote.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import platform
import resource
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent


def _junit_cases(xml_text: str) -> dict[str, tuple[str, str | None]]:
    """Node ID -> (outcome, skip or xfail reason), parsed as ci_baseline does."""
    spec = importlib.util.spec_from_file_location("ci_baseline", HERE / "ci_baseline.py")
    assert spec is not None and spec.loader is not None
    cb = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cb)
    import xml.etree.ElementTree as ET

    cases: dict[str, tuple[str, str | None]] = {}
    for case in ET.fromstring(xml_text).iter("testcase"):
        node = cb.node_id(case.get("classname", ""), case.get("name", ""))
        status, reason = "passed", None
        for child in case:
            if child.tag == "skipped":
                status = "xfail" if "xfail" in child.get("type", "") else "skipped"
                reason = child.get("message", "")
            elif child.tag in ("failure", "error"):
                status = child.tag
        # A test that fails in teardown is reported twice; keep the worse.
        if node not in cases or status in ("failure", "error"):
            cases[node] = (status, reason)
    return cases


def outcome_differences(reference: dict[str, tuple[str, str | None]], other: dict[str, tuple[str, str | None]]) -> list[str]:
    """What differs between two runs' outcomes, one line per node ID."""
    lines = []
    for node in sorted(reference.keys() - other.keys()):
        lines.append(f"missing: {node}")
    for node in sorted(other.keys() - reference.keys()):
        lines.append(f"added: {node} ({other[node][0]})")
    for node in sorted(reference.keys() & other.keys()):
        if reference[node] != other[node]:
            lines.append(f"changed: {node}: {_outcome(reference[node])} -> {_outcome(other[node])}")
    return lines


def _outcome(value: tuple[str, str | None]) -> str:
    status, reason = value
    return f"{status} ({reason})" if reason else status


def _digest(path: Path) -> str | None:
    """The SHA-256 of a file, or None when there is none."""
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except FileNotFoundError:
        return None


def report_problem(record: dict[str, Any], xml: Path) -> str | None:
    """Why a run's record and report cannot count as a successful run, or None.

    A nonzero exit fails the run even when its report shows every test
    passing (pytest exits 1 for a failure outside a test, such as a worker
    crash or an internal error, and 2-5 when it is interrupted, misused or
    collects nothing). The report must be the one `run` hashed when the run
    ended: a record without a hash means pytest wrote none, and a different
    hash means the file was replaced since.
    """
    returncode = record.get("returncode")
    if returncode != 0:
        return f"exit {returncode}"
    expected = record.get("junit_sha256")
    if expected is None:
        return "no report written"
    actual = _digest(xml)
    if actual is None:
        return "report missing"
    if actual != expected:
        return "report is not this run's"
    return None


def _commit() -> str | None:
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True, cwd=HERE).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def _affinity() -> list[int] | None:
    getter = getattr(os, "sched_getaffinity", None)
    return sorted(getter(0)) if getter else None


def run(args: argparse.Namespace) -> int:
    import psutil

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    command = list(args.command)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        sys.exit("run: give the command after --")
    junit = out / f"{args.label}.xml"
    command = [*command, f"--junitxml={junit}"]
    # A report an earlier run left under this label must not pass for this
    # run's when pytest exits before writing one.
    junit.unlink(missing_ok=True)
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    load_before = os.getloadavg()
    peak_rss = peak_one = peak_procs = peak_threads = 0
    with open(out / f"{args.label}.log", "w") as log:
        start = time.monotonic()
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        root = psutil.Process(proc.pid)
        while proc.poll() is None:
            try:
                tree = [root, *root.children(recursive=True)]
            except psutil.NoSuchProcess:
                tree = []
            rss = threads = 0
            alive = 0
            for p in tree:
                try:
                    with p.oneshot():
                        one = p.memory_info().rss
                        threads += p.num_threads()
                except psutil.Error:
                    continue
                alive += 1
                rss += one
                peak_one = max(peak_one, one)
            peak_rss = max(peak_rss, rss)
            peak_procs = max(peak_procs, alive)
            peak_threads = max(peak_threads, threads)
            time.sleep(args.interval)
        wall = time.monotonic() - start
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    record: dict[str, Any] = {
        "label": args.label,
        "command": command,
        "returncode": proc.returncode,
        "junit_sha256": _digest(junit),
        "wall_s": round(wall, 1),
        "user_s": round(after.ru_utime - before.ru_utime, 1),
        "system_s": round(after.ru_stime - before.ru_stime, 1),
        "peak_tree_rss_mib": round(peak_rss / 2**20),
        "peak_process_rss_mib": round(peak_one / 2**20),
        "peak_processes": peak_procs,
        "peak_threads": peak_threads,
        "affinity": _affinity(),
        "cpu_count": os.cpu_count(),
        "loadavg_before": [round(v, 2) for v in load_before],
        "loadavg_after": [round(v, 2) for v in os.getloadavg()],
        "python": platform.python_version(),
        "platform": platform.platform(),
        "commit": _commit(),
        "started": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(time.time() - wall)),
    }
    (out / f"{args.label}.json").write_text(json.dumps(record, indent=2) + "\n")
    print(json.dumps(record))
    return proc.returncode


def _minutes(seconds: float) -> str:
    return f"{seconds / 60:.1f}"


def compare(args: argparse.Namespace) -> int:
    out = Path(args.dir)
    records = sorted(
        (json.loads(p.read_text()) for p in out.glob("*.json")),
        key=lambda r: r["started"],
    )
    if not any(r["label"] == args.reference for r in records):
        sys.exit(f"compare: no run labelled {args.reference!r} in {out}")
    problems: dict[str, str | None] = {}
    cases: dict[str, dict[str, tuple[str, str | None]] | None] = {}
    for r in records:
        xml = out / f"{r['label']}.xml"
        problems[r["label"]] = report_problem(r, xml)
        cases[r["label"]] = _junit_cases(xml.read_text()) if xml.exists() else None
    reference = cases[args.reference]
    ref_problem = problems[args.reference]
    ref_wall = next(r["wall_s"] for r in records if r["label"] == args.reference)
    print("| Run | Python | Exit | Wall (min) | Speed-up | CPU user+sys (min) | Peak tree RSS (MiB) | Peak process RSS (MiB) | Peak threads | Tests | Same outcomes as reference |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    failed = False
    details = []
    for r in records:
        mine = cases[r["label"]]
        problem = problems[r["label"]]
        if problem is not None:
            same = f"no ({problem})"
            failed = True
        elif ref_problem is not None or reference is None:
            same = f"no (reference: {ref_problem or 'report missing'})"
            failed = True
        elif mine is None:
            same = "no (report missing)"
            failed = True
        else:
            diffs = outcome_differences(reference, mine)
            same = "yes" if not diffs else f"no ({len(diffs)})"
            if diffs:
                failed = True
                details.append((r["label"], diffs))
        counts: dict[str, int] = {}
        for status, _ in (mine or {}).values():
            counts[status] = counts.get(status, 0) + 1
        tests = ", ".join(f"{n} {s}" for s, n in sorted(counts.items()))
        print(
            f"| {r['label']} | {r['python']} | {r['returncode']} | {_minutes(r['wall_s'])} | "
            f"{ref_wall / r['wall_s']:.2f} | {_minutes(r['user_s'] + r['system_s'])} | "
            f"{r['peak_tree_rss_mib']} | {r['peak_process_rss_mib']} | {r['peak_threads']} | {tests} | {same} |"
        )
    for label, diffs in details:
        print(f"\n{label} differs from {args.reference}:")
        for line in diffs[: args.limit]:
            print(f"- {line}")
        if len(diffs) > args.limit:
            print(f"- ... {len(diffs) - args.limit} more")
    return 1 if failed else 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(required=True)
    r = sub.add_parser("run", help="run and measure one pytest command")
    r.add_argument("--out", required=True)
    r.add_argument("--label", required=True)
    r.add_argument("--interval", type=float, default=0.5)
    r.add_argument("command", nargs=argparse.REMAINDER)
    r.set_defaults(func=run)
    c = sub.add_parser("compare", help="tabulate the runs in DIR and check their outcomes")
    c.add_argument("dir")
    c.add_argument("--reference", required=True)
    c.add_argument("--limit", type=int, default=40)
    c.set_defaults(func=compare)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
