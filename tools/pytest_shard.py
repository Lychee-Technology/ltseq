"""Split the Python suite into shards by historical duration, and check the shards' runs (#441).

A pytest plugin and a command-line tool in one module.

As a plugin, loaded with `-p pytest_shard` (with `tools/` on `PYTHONPATH`),
it keeps one shard of the collected tests and deselects the rest:

    PYTHONPATH=tools pytest py-seqframe/tests/ -p pytest_shard \\
        --shards 4 --shard-index 0 --shard-durations previous.xml \\
        --shard-run-id "$RUN" --shard-manifest shard-0.json --junitxml=shard-0.xml \\
        [-n 4 --dist worksteal]

Every shard collects the whole suite and computes the same assignment from
the same inputs, so no step has to hand a plan to the shards: the
assignment is a function of the collected node IDs (after `-m`, `-k` and the
other deselection), the durations reports, the shard count and the grouping.
Tests are assigned in groups (`--shard-group-by`): by default a module stays
whole on one shard, so its module- and class-scoped fixtures and caches are
built once, as in an unsharded run, and its tests keep their order. A
group's key comes from its node IDs alone, so no history changes which tests
travel together. The groups are dealt out longest first, each to the shard
with the least predicted time so far (ties to the lower index), in integer
milliseconds so every platform computes the same plan.

A test's predicted time is its mean `time` over the JUnit reports given with
`--shard-durations` (pytest's `junitxml` records setup, call and teardown).
A test none of them holds, such as a new one, is predicted at the median of
its module's known tests, else of all known tests, else at 1 s, so with no
history at all the shards are balanced by count. The shard keeps its tests
in collection order; only deselection changes.

Under pytest-xdist each worker collects and assigns the same way (xdist
already refuses workers whose collections differ) and sends its assignment
to the controller, which writes the manifest. A shard that is assigned no
test exits 0, not 5, when the collection itself was not empty.

`--shard-manifest PATH` writes, after the run, what the merge step checks:
the run's identity (`--shard-run-id`, required with a manifest), the shard
count and index, the grouping, the digests of the durations reports and of
the whole collection, the node IDs this shard was assigned, every shard's
predicted time, the exit status, and the path (relative to the manifest's
directory) and SHA-256 of the JUnit report the run wrote. A shard deletes
the manifest at PATH when it starts, so one that is cancelled before it
finishes leaves no manifest rather than an earlier run's.

The run identity is the caller's: one value shared by every shard of one
attempt, and never used by another attempt, such as the commit and the CI
run's id and attempt number. It is what tells a shard of this attempt from
an earlier run's manifest left in a reused directory, including a run of
other code with the same node IDs.

    python tools/pytest_shard.py merge --shards N --run-id RUN --out merged.xml MANIFEST... [--reference REF.xml]

`merge` fails (exit 1) unless every shard 0..N-1 left a manifest of run
RUN, every manifest describes the same collection and the same plan, the
shards' assignments are disjoint and together are the whole collection,
each shard's report is the report its run wrote and holds exactly the
tests it was assigned, each reported once, and every shard exited 0. So a
cancelled or missing shard, a manifest of another run, a test run twice or
never, and a failure in any shard each fail the merge. A test may appear
twice in a report only as pytest's junitxml writes a failed test whose
teardown then failed too: its failure, then a second record holding only
the teardown error.
It writes one JUnit report holding every shard's test suites, which the
tools that read the unsharded report (`check_platform_skips.py`,
`ci_baseline.py`) read unchanged. With `--reference`, it also compares
every test's outcome and skip or xfail reason with an unsharded run's
report, as `xdist_bench.py compare` does.

    python tools/pytest_shard.py plan --shards 2 3 4 --collected IDS.txt --durations X.xml...

`plan` prints the predicted time of each shard for each count, from a list
of node IDs (`pytest --collect-only -q`) and durations reports, without
running anything.

Only the standard library is used (and pytest, by the plugin).
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import statistics
import sys
import xml.etree.ElementTree as ET
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent

FORMAT = "seqframe-pytest-shard/2"
# A run identity: what a CI expression such as `<sha>-<run id>-<attempt>` gives.
RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/+-]{0,199}")
GROUPINGS = ("module", "function", "item")
# The prediction for a test when no report holds it or any of its module.
DEFAULT_MS = 1000


# --- Planning ---------------------------------------------------------------


def junit_key(nodeid: str) -> tuple[str, str]:
    """The (classname, name) pytest's junitxml writes for a node ID.

    This is `_pytest.junitxml.mangle_test_address`, without a prefix: the
    path's separators become dots and `.py` is dropped, what follows each
    `::` is a class name, and the last part is the test's name with its
    parameters. Mapping this way round is exact, where reading a node ID
    back from a class name has to guess where the module ends.
    """
    path, bracket, params = nodeid.partition("[")
    names = path.split("::")
    names[0] = re.sub(r"\.py$", "", names[0].replace("/", "."))
    names[-1] += bracket + params
    return ".".join(names[:-1]), names[-1]


def group_key(nodeid: str, group_by: str) -> str:
    """The group a test is assigned with: its module, its function or itself."""
    if group_by == "module":
        return nodeid.split("::", 1)[0]
    if group_by == "function":
        return nodeid.partition("[")[0]
    if group_by == "item":
        return nodeid
    raise ValueError(f"unknown grouping {group_by!r}; expected one of {', '.join(GROUPINGS)}")


def read_durations(paths: Iterable[Path]) -> dict[tuple[str, str], float]:
    """Each test's mean time in seconds over the JUnit reports, keyed by (classname, name).

    A test reported twice in one report (a failure, then its teardown
    error) counts once, with the longer time.
    """
    totals: dict[tuple[str, str], list[float]] = {}
    for path in paths:
        one: dict[tuple[str, str], float] = {}
        for case in ET.parse(path).iter("testcase"):
            try:
                seconds = float(case.get("time", ""))
            except ValueError:
                continue
            key = (case.get("classname", ""), case.get("name", ""))
            one[key] = max(seconds, one.get(key, 0.0))
        for key, seconds in one.items():
            totals.setdefault(key, []).append(seconds)
    return {key: sum(v) / len(v) for key, v in totals.items()}


def predict(nodeids: Sequence[str], durations: dict[tuple[str, str], float]) -> dict[str, int]:
    """Each test's predicted time in whole milliseconds, at least 1."""
    known: dict[str, int] = {}
    for nodeid in nodeids:
        seconds = durations.get(junit_key(nodeid))
        if seconds is not None:
            known[nodeid] = max(1, round(seconds * 1000))
    by_module: dict[str, list[int]] = {}
    for nodeid, ms in known.items():
        by_module.setdefault(group_key(nodeid, "module"), []).append(ms)
    overall = statistics.median_low(known.values()) if known else DEFAULT_MS
    module_median = {m: statistics.median_low(v) for m, v in by_module.items()}
    return {n: known.get(n) or module_median.get(group_key(n, "module"), overall) for n in nodeids}


@dataclass(frozen=True)
class Plan:
    shards: int
    group_by: str
    # Group key -> shard index, and each shard's predicted milliseconds.
    assignment: dict[str, int]
    loads_ms: tuple[int, ...]
    known: int

    def shard_of(self, nodeid: str) -> int:
        return self.assignment[group_key(nodeid, self.group_by)]


def plan(nodeids: Sequence[str], durations: dict[tuple[str, str], float], shards: int, group_by: str = "module") -> Plan:
    """Deal the groups out longest first, each to the least loaded shard (the lowest index on a tie)."""
    if shards < 1:
        raise ValueError("the shard count must be at least 1")
    estimates = predict(nodeids, durations)
    groups: dict[str, int] = {}
    for nodeid in nodeids:
        key = group_key(nodeid, group_by)
        groups[key] = groups.get(key, 0) + estimates[nodeid]
    loads = [0] * shards
    assignment: dict[str, int] = {}
    for key, ms in sorted(groups.items(), key=lambda kv: (-kv[1], kv[0])):
        target = min(range(shards), key=lambda i: (loads[i], i))
        assignment[key] = target
        loads[target] += ms
    known = sum(1 for n in nodeids if junit_key(n) in durations)
    return Plan(shards, group_by, assignment, tuple(loads), known)


def collection_digest(nodeids: Iterable[str]) -> str:
    return hashlib.sha256("\n".join(sorted(nodeids)).encode()).hexdigest()


def file_digest(path: Path) -> str | None:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except FileNotFoundError:
        return None


# --- The pytest plugin ------------------------------------------------------


def pytest_addoption(parser: Any) -> None:
    group = parser.getgroup("shard", "duration-aware sharding (tools/pytest_shard.py, #441)")
    group.addoption("--shards", type=int, default=None, help="split the selected tests into this many shards")
    group.addoption("--shard-index", type=int, default=None, help="the shard to run, from 0")
    group.addoption(
        "--shard-durations",
        action="append",
        default=[],
        metavar="JUNIT_XML",
        help="a JUnit report whose test times predict each test's (repeatable; the mean is used)",
    )
    group.addoption("--shard-group-by", choices=GROUPINGS, default="module", help="the unit kept on one shard (default: module)")
    group.addoption("--shard-manifest", default=None, metavar="PATH", help="write the shard's assignment and outcome here")
    group.addoption(
        "--shard-run-id",
        default=None,
        metavar="RUN",
        help="the identity of this attempt, the same for all its shards and new for each attempt (required with --shard-manifest)",
    )


class _State:
    def __init__(self, config: Any) -> None:
        self.shards: int = config.getoption("shards")
        self.index: int = config.getoption("shard_index")
        self.group_by: str = config.getoption("shard_group_by")
        self.durations = [Path(p) for p in config.getoption("shard_durations")]
        self.manifest = config.getoption("shard_manifest")
        self.run_id: str | None = config.getoption("shard_run_id")
        # Set by the process that collects: this process, or each xdist worker.
        self.result: dict[str, Any] | None = None
        self.session: Any = None


_KEY = "_seqframe_pytest_shard"


def _state(config: Any) -> _State | None:
    return getattr(config, _KEY, None)


def pytest_configure(config: Any) -> None:
    from pytest import UsageError

    shards = config.getoption("shards", None)
    if shards is None:
        for option in ("shard_index", "shard_manifest", "shard_run_id"):
            if config.getoption(option, None) is not None:
                raise UsageError(f"--{option.replace('_', '-')} needs --shards")
        return
    index = config.getoption("shard_index")
    if shards < 1:
        raise UsageError("--shards must be at least 1")
    if index is None or not 0 <= index < shards:
        raise UsageError(f"--shard-index must be given, from 0 to {shards - 1}")
    for path in config.getoption("shard_durations"):
        if not Path(path).is_file():
            raise UsageError(f"--shard-durations: no such file: {path}")
    run_id = config.getoption("shard_run_id")
    if config.getoption("shard_manifest") and run_id is None:
        raise UsageError("--shard-manifest needs --shard-run-id, the identity of this attempt shared by all its shards")
    if run_id is not None and not RUN_ID.fullmatch(run_id):
        raise UsageError(f"--shard-run-id: {run_id!r} is not 1 to 200 of letters, digits and ._:/+- (starting with a letter or digit)")
    state = _State(config)
    if state.manifest and not _is_worker(config):
        # An earlier run's manifest must not outlive this run if it is cancelled.
        Path(state.manifest).unlink(missing_ok=True)
    setattr(config, _KEY, state)


def _is_worker(config: Any) -> bool:
    return hasattr(config, "workerinput")


def _hookimpl(**kwargs: Any):
    import pytest

    return pytest.hookimpl(**kwargs)


@_hookimpl(trylast=True)
def pytest_collection_modifyitems(session: Any, config: Any, items: list[Any]) -> None:
    state = _state(config)
    if state is None:
        return
    nodeids = [item.nodeid for item in items]
    durations = read_durations(state.durations)
    p = plan(nodeids, durations, state.shards, state.group_by)
    keep = [item for item in items if p.shard_of(item.nodeid) == state.index]
    dropped = [item for item in items if p.shard_of(item.nodeid) != state.index]
    state.result = {
        "collected": len(nodeids),
        "collection_sha256": collection_digest(nodeids),
        "known": p.known,
        "groups": sum(1 for s in p.assignment.values() if s == state.index),
        "predicted_s": [round(ms / 1000, 1) for ms in p.loads_ms],
        "assigned": sorted(item.nodeid for item in keep),
    }
    if dropped:
        config.hook.pytest_deselected(items=dropped)
    items[:] = keep


def pytest_sessionstart(session: Any) -> None:
    state = _state(session.config)
    if state is not None:
        state.session = session


@_hookimpl(optionalhook=True)
def pytest_testnodedown(node: Any, error: Any) -> None:
    """In the xdist controller: take the assignment a worker computed."""
    state = _state(node.config)
    if state is None:
        return
    result = getattr(node, "workeroutput", {}).get(_KEY)
    if result is None:
        return
    if state.result is None:
        state.result = result
    elif state.result != result:
        # xdist refuses workers that collect differently; this cannot happen
        # unless the plan were not a function of the collection.
        state.result = {**state.result, "error": "workers computed different assignments"}


@_hookimpl(tryfirst=True)
def pytest_sessionfinish(session: Any, exitstatus: int) -> None:
    config = session.config
    state = _state(config)
    if state is None:
        return
    if _is_worker(config):
        if state.result is not None:
            config.workeroutput[_KEY] = state.result
        return
    # A shard with nothing to run is not a run that collected nothing.
    if exitstatus == 5 and state.result is not None and not state.result["assigned"] and state.result["collected"]:
        session.exitstatus = 0


def pytest_terminal_summary(terminalreporter: Any, exitstatus: int, config: Any) -> None:
    state = _state(config)
    if state is None or _is_worker(config):
        return
    r = state.result
    if r is None:
        terminalreporter.write_line(f"shard {state.index} of {state.shards}: no assignment was computed")
        return
    terminalreporter.write_line(
        f"shard {state.index} of {state.shards} (by {state.group_by}): {len(r['assigned'])} of "
        f"{r['collected']} tests in {r['groups']} groups; predicted seconds per shard {r['predicted_s']}; "
        f"{r['known']} tests had a recorded duration"
    )


def pytest_unconfigure(config: Any) -> None:
    """Write the manifest once the JUnit report is on disk."""
    state = _state(config)
    if state is None or _is_worker(config) or not state.manifest:
        return
    xmlpath = getattr(config.option, "xmlpath", None)
    path = Path(os.path.abspath(state.manifest))
    junit = None
    if xmlpath:
        xml = Path(os.path.abspath(xmlpath))
        try:
            # Relative to the manifest, so the two can move together.
            where = Path(os.path.relpath(xml, path.parent)).as_posix()
        except ValueError:  # another drive, on Windows
            where = str(xml)
        junit = {"path": where, "sha256": file_digest(xml)}
    record: dict[str, Any] = {
        "format": FORMAT,
        "run_id": state.run_id,
        "shards": state.shards,
        "index": state.index,
        "group_by": state.group_by,
        "durations": [{"name": p.name, "sha256": file_digest(p)} for p in state.durations],
        "exitstatus": int(state.session.exitstatus) if state.session is not None else None,
        "junit": junit,
        "python": sys.version.split()[0],
        **(state.result or {"assigned": None}),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    partial.write_text(json.dumps(record, indent=1) + "\n")
    os.replace(partial, path)


# --- Merging the shards' runs -----------------------------------------------


def _load_xdist_bench() -> Any:
    spec = importlib.util.spec_from_file_location("xdist_bench", HERE / "xdist_bench.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _status(case: ET.Element) -> str:
    """passed, skipped, xfail, failure or error: what one testcase element records."""
    status = "passed"
    for child in case:
        if child.tag == "skipped":
            status = "xfail" if "xfail" in child.get("type", "") else "skipped"
        elif child.tag in ("failure", "error"):
            status = child.tag
    return status


def _is_teardown_error(case: ET.Element) -> bool:
    """The second record junitxml writes for a failed test whose teardown failed too: only that error."""
    results = [child for child in case if child.tag in ("skipped", "failure", "error")]
    return len(results) == 1 and results[0].tag == "error" and results[0].get("message", "").startswith("failed on teardown with")


def _records(root: ET.Element) -> dict[tuple[str, str], list[ET.Element]]:
    """(classname, name) -> its testcase elements, in report order."""
    out: dict[tuple[str, str], list[ET.Element]] = {}
    for case in root.iter("testcase"):
        out.setdefault((case.get("classname", ""), case.get("name", "")), []).append(case)
    return out


def _ran_once(cases: Sequence[ET.Element]) -> bool:
    """Whether a test's records are one run's: one record, or a failure and then its teardown error.

    junitxml writes a second testcase only for that pair (a pass, skip or
    xfail whose teardown fails stays one record), so anything else, two
    passes above all, is the test run more than once.
    """
    if len(cases) == 1:
        return True
    return len(cases) == 2 and _status(cases[0]) == "failure" and _is_teardown_error(cases[1])


def _outcome(cases: Sequence[ET.Element]) -> str:
    """A test's outcome over its records: a failure or error wins."""
    statuses = [_status(c) for c in cases]
    return next((s for s in statuses if s in ("failure", "error")), statuses[0])


@dataclass
class MergeResult:
    problems: list[str]
    lines: list[str]
    merged: ET.Element


def merge(shards: int, manifests: Sequence[Path], run_id: str) -> MergeResult:
    """Check the shards' manifests of run `run_id` and their reports, and merge the reports."""
    # Zero shards would expect no manifest and certify an empty run (R2-F1).
    if not isinstance(shards, int) or isinstance(shards, bool) or shards < 1:
        raise ValueError(f"the shard count must be at least 1, not {shards!r}")
    problems: list[str] = []
    lines: list[str] = []
    merged = ET.Element("testsuites")
    by_index: dict[int, tuple[Path, dict[str, Any]]] = {}
    for path in manifests:
        try:
            record = json.loads(path.read_text())
        except (OSError, ValueError) as e:
            problems.append(f"{path}: unreadable manifest ({e})")
            continue
        if record.get("format") != FORMAT:
            problems.append(f"{path}: not a {FORMAT} manifest")
            continue
        index = record.get("index")
        if record.get("run_id") != run_id:
            problems.append(f"shard {index}: {path} is a manifest of run {record.get('run_id')!r}, not of this run {run_id!r}")
            continue
        if index in by_index:
            problems.append(f"shard {index}: two manifests, {by_index[index][0]} and {path}")
            continue
        by_index[index] = (path, record)
    for index in sorted(set(by_index) - set(range(shards)), key=str):
        problems.append(f"shard {index}: not one of the {shards} shards 0..{shards - 1}")
    for index in range(shards):
        if index not in by_index:
            problems.append(f"shard {index}: no manifest of this run (the shard was cancelled, failed before pytest finished, or did not run)")
    present = [by_index[i] for i in range(shards) if i in by_index]

    # One plan: every shard computed it from the same collection and inputs.
    for field in ("shards", "group_by", "durations", "collected", "collection_sha256", "predicted_s"):
        values = {json.dumps(r.get(field), sort_keys=True) for _, r in present}
        if len(values) > 1:
            problems.append(f"the shards disagree on {field}: {sorted(values)}")
    for path, r in present:
        if r.get("shards") != shards:
            problems.append(f"shard {r['index']}: planned for {r.get('shards')} shards, not {shards}")
        if r.get("error"):
            problems.append(f"shard {r['index']}: {r['error']}")

    # Exactly once: disjoint assignments whose union is the collection.
    owner: dict[str, int] = {}
    for _, r in present:
        if r.get("assigned") is None:
            problems.append(f"shard {r['index']}: computed no assignment (pytest stopped before collection ended)")
            continue
        for nodeid in r["assigned"]:
            if nodeid in owner:
                problems.append(f"assigned twice, to shards {owner[nodeid]} and {r['index']}: {nodeid}")
            else:
                owner[nodeid] = r["index"]
    if present and len(present) == shards and all(r.get("assigned") is not None for _, r in present):
        collected = present[0][1].get("collected")
        if len(owner) != collected or collection_digest(owner) != present[0][1].get("collection_sha256"):
            problems.append(f"the shards' assignments hold {len(owner)} distinct tests, not the {collected} collected")

    # Each report is the run's own and holds exactly the shard's tests.
    totals: dict[str, int] = {}
    for path, r in present:
        index = r["index"]
        exitstatus = r.get("exitstatus")
        junit = r.get("junit")
        if exitstatus != 0:
            problems.append(f"shard {index}: pytest exited {exitstatus}")
        if junit is None:
            problems.append(f"shard {index}: wrote no JUnit report (run it with --junitxml)")
            continue
        xml = path.parent / junit["path"]
        digest = file_digest(xml)
        if digest is None:
            problems.append(f"shard {index}: report {xml} is missing")
            continue
        if digest != junit["sha256"]:
            problems.append(f"shard {index}: report {xml} is not the one its run wrote")
            continue
        root = ET.parse(xml).getroot()
        suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
        for suite in suites:
            suite.set("name", f"{suite.get('name', 'pytest')}-shard{index}")
            merged.append(suite)
        records = _records(root)
        outcomes = {key: _outcome(cases) for key, cases in records.items()}
        expected = {junit_key(n): n for n in r.get("assigned") or []}
        for key, cases in sorted(records.items()):
            if not _ran_once(cases):
                problems.append(f"shard {index}: reported {len(cases)} times: {expected.get(key, f'{key[0]}::{key[1]}')}")
        if len(expected) != len(r.get("assigned") or []):
            problems.append(f"shard {index}: two assigned node IDs share a JUnit class name and name")
        for key in sorted(expected.keys() - outcomes.keys()):
            problems.append(f"shard {index}: assigned but not reported: {expected[key]}")
        for key in sorted(outcomes.keys() - expected.keys()):
            problems.append(f"shard {index}: reported but not assigned: {key[0]}::{key[1]}")
        counts: dict[str, int] = {}
        for status in outcomes.values():
            counts[status] = counts.get(status, 0) + 1
            totals[status] = totals.get(status, 0) + 1
        for key, status in sorted(outcomes.items()):
            if status in ("failure", "error"):
                problems.append(f"shard {index}: {status}: {expected.get(key, f'{key[0]}::{key[1]}')}")
        summary = ", ".join(f"{n} {s}" for s, n in sorted(counts.items())) or "no tests"
        predicted = (r.get("predicted_s") or [None] * shards)[index] if index < shards else None
        lines.append(f"shard {index}: exit {exitstatus}, {summary}, predicted {predicted} s")
    lines.append("all shards: " + (", ".join(f"{n} {s}" for s, n in sorted(totals.items())) or "no tests"))
    return MergeResult(problems, lines, merged)


def _merge_main(args: argparse.Namespace) -> int:
    result = merge(args.shards, [Path(p) for p in args.manifests], args.run_id)
    for line in result.lines:
        print(line)
    if args.out:
        ET.ElementTree(result.merged).write(args.out, encoding="utf-8", xml_declaration=True)
    problems = list(result.problems)
    if args.reference:
        xb = _load_xdist_bench()
        reference = xb._junit_cases(Path(args.reference).read_text())
        mine = xb._junit_cases(ET.tostring(result.merged, encoding="unicode"))
        diffs = xb.outcome_differences(reference, mine)
        print(f"against {args.reference}: {len(diffs)} differences")
        problems += [f"against the reference: {d}" for d in diffs]
    for line in problems[: args.limit]:
        print(line, file=sys.stderr)
    if len(problems) > args.limit:
        print(f"... {len(problems) - args.limit} more", file=sys.stderr)
    if problems:
        print(f"merge failed: {len(problems)} problems", file=sys.stderr)
        return 1
    return 0


# --- Previewing a plan ------------------------------------------------------


def read_collected(path: Path) -> list[str]:
    """Node IDs from `pytest --collect-only -q` output (the lines before the first blank line)."""
    ids = []
    for line in path.read_text().splitlines():
        if not line.strip():
            break
        ids.append(line.strip())
    return ids


def _plan_main(args: argparse.Namespace) -> int:
    nodeids = read_collected(Path(args.collected))
    durations = read_durations(Path(p) for p in args.durations)
    print(f"{len(nodeids)} tests; grouping by {args.group_by}")
    print("| Shards | Predicted per shard (s) | Longest (s) | Sum (s) | Longest / mean |")
    print("| --- | --- | --- | --- | --- |")
    for n in args.shards:
        p = plan(nodeids, durations, n, args.group_by)
        loads = [ms / 1000 for ms in p.loads_ms]
        mean = sum(loads) / n
        print(
            f"| {n} | {', '.join(f'{x:.0f}' for x in loads)} | {max(loads):.0f} | {sum(loads):.0f} | "
            f"{max(loads) / mean if mean else 0:.3f} |"
        )
    print(f"{p.known} of {len(nodeids)} tests have a recorded duration")
    return 0


def _shard_count(text: str) -> int:
    """A --shards value of the command line: an integer of at least 1."""
    try:
        n = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an integer: {text!r}") from None
    if n < 1:
        raise argparse.ArgumentTypeError(f"the shard count must be at least 1, not {n}")
    return n


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(required=True)
    m = sub.add_parser("merge", help="check the shards' manifests and reports and merge the reports")
    m.add_argument("--shards", type=_shard_count, required=True)
    m.add_argument("--run-id", required=True, help="the --shard-run-id every shard of this attempt ran with")
    m.add_argument("--out", help="write the merged JUnit report here")
    m.add_argument("--reference", help="an unsharded run's JUnit report to compare outcomes with")
    m.add_argument("--limit", type=int, default=60)
    m.add_argument("manifests", nargs="*")
    m.set_defaults(func=_merge_main)
    p = sub.add_parser("plan", help="print each shard's predicted time")
    p.add_argument("--shards", type=_shard_count, nargs="+", required=True)
    p.add_argument("--collected", required=True)
    p.add_argument("--durations", nargs="*", default=[])
    p.add_argument("--group-by", choices=GROUPINGS, default="module")
    p.set_defaults(func=_plan_main)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
