"""Duration-aware sharding of the suite, tools/pytest_shard.py (#441).

A sharded run counts as the unsharded run only when every collected test
ran exactly once, on one shard, with the outcome and skip or xfail reason
it has unsharded, and when a shard that is missing, cancelled or failed
fails the merge. These tests pin the plan (deterministic, whole groups,
balanced by recorded time, a prediction for tests without one) and each of
the merge's checks, and run small suites through the plugin, serially and
under pytest-xdist.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
from _pytest.junitxml import mangle_test_address

REPO_ROOT = Path(__file__).resolve().parents[2]
TOOLS = REPO_ROOT / "tools"

# Under a name of its own: a sharded run of the suite has loaded the tool as
# the `pytest_shard` plugin, and its dataclasses need their module registered.
spec = importlib.util.spec_from_file_location("pytest_shard_under_test", TOOLS / "pytest_shard.py")
assert spec is not None and spec.loader is not None
ps = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = ps
spec.loader.exec_module(ps)


def _junit(cases: dict[str, tuple[float, str]]) -> str:
    """A JUnit report: node ID -> (seconds, outcome), outcome one of passed, failure, skipped:REASON."""
    body = []
    for nodeid, (seconds, outcome) in cases.items():
        classname, name = ps.junit_key(nodeid)
        inner = ""
        if outcome == "failure":
            inner = '<failure message="boom">x</failure>'
        elif outcome.startswith("skipped:"):
            inner = f'<skipped type="pytest.skip" message="{outcome[8:]}">x</skipped>'
        body.append(f'<testcase classname="{classname}" name="{name}" time="{seconds}">{inner}</testcase>')
    return f'<?xml version="1.0" encoding="utf-8"?><testsuites><testsuite name="pytest">{"".join(body)}</testsuite></testsuites>'


# --- The plan ---------------------------------------------------------------


@pytest.mark.parametrize(
    "nodeid",
    [
        "py-seqframe/tests/test_a.py::test_ok",
        "py-seqframe/tests/literal_grid/test_grid.py::TestK::test_p[1-x]",
        "py-seqframe/tests/test_a.py::test_p[a::b/c.py]",
        "py-seqframe/tests/test_a.py::TestOuter::TestInner::test_q[0.5]",
    ],
)
def test_junit_key_is_what_junitxml_writes(nodeid):
    names = mangle_test_address(nodeid)
    assert ps.junit_key(nodeid) == (".".join(names[:-1]), names[-1])


def test_group_keys_come_from_the_node_id_alone():
    nodeid = "tests/test_a.py::TestK::test_p[1::2]"
    assert ps.group_key(nodeid, "module") == "tests/test_a.py"
    assert ps.group_key(nodeid, "function") == "tests/test_a.py::TestK::test_p"
    assert ps.group_key(nodeid, "item") == nodeid


def test_durations_are_the_mean_over_reports_and_the_longer_of_a_repeated_case(tmp_path):
    a, b = tmp_path / "a.xml", tmp_path / "b.xml"
    a.write_text(_junit({"t/test_a.py::x": (1.0, "passed"), "t/test_a.py::y": (4.0, "passed")}))
    # y is reported twice in b, as a pass and then a teardown error.
    b.write_text(_junit({"t/test_a.py::x": (3.0, "passed")}).replace("</testsuite>", '<testcase classname="t.test_a" name="y" time="0.5"/><testcase classname="t.test_a" name="y" time="2.0"/></testsuite>'))
    assert ps.read_durations([a, b]) == {("t.test_a", "x"): 2.0, ("t.test_a", "y"): 3.0}


def test_a_test_without_a_recorded_time_is_predicted_from_its_module_then_the_suite():
    durations = {ps.junit_key("t/test_a.py::a1"): 1.0, ps.junit_key("t/test_a.py::a2"): 3.0, ps.junit_key("t/test_b.py::b1"): 0.5}
    estimates = ps.predict(["t/test_a.py::a1", "t/test_a.py::a2", "t/test_a.py::new", "t/test_b.py::b1", "t/test_c.py::new"], durations)
    assert estimates == {
        "t/test_a.py::a1": 1000,
        "t/test_a.py::a2": 3000,
        "t/test_a.py::new": 1000,  # the module's median (the lower of two)
        "t/test_b.py::b1": 500,
        "t/test_c.py::new": 1000,  # no test of its module is known: the suite's median
    }


def test_without_history_the_shards_are_balanced_by_count():
    nodeids = [f"t/test_{m}.py::t{i}" for m in "abcdef" for i in range(3)]
    p = ps.plan(nodeids, {}, 3)
    assert p.loads_ms == (6000, 6000, 6000)
    assert p.known == 0


def test_groups_are_dealt_longest_first_to_the_least_loaded_shard():
    durations = {}
    nodeids = []
    for module, seconds in {"a": 7, "b": 5, "c": 4, "d": 3, "e": 2, "f": 2}.items():
        nodeids.append(f"t/test_{module}.py::x")
        durations[ps.junit_key(f"t/test_{module}.py::x")] = float(seconds)
    p = ps.plan(nodeids, durations, 2)
    # a(7) -> 0; b(5) -> 1; c(4) -> 1 (5 < 7); d(3) -> 0 (7 < 9); e(2) -> 1 (9 < 10); f(2) -> 0 (10 < 11)
    assert [p.assignment[f"t/test_{m}.py"] for m in "abcdef"] == [0, 1, 1, 0, 1, 0]
    assert p.loads_ms == (12000, 11000)


def test_the_plan_is_a_function_of_the_collection_not_its_order():
    nodeids = [f"t/test_{m}.py::t[{i}]" for m in "abcdefgh" for i in range(m.encode()[0] % 5 + 1)]
    durations = {ps.junit_key(n): (len(n) * 37 % 11) / 10 for n in nodeids[::2]}
    p = ps.plan(nodeids, durations, 3)
    q = ps.plan(list(reversed(nodeids)), durations, 3)
    assert p == q
    # Every test is on one shard, and each module whole on one.
    for module in {ps.group_key(n, "module") for n in nodeids}:
        assert len({p.shard_of(n) for n in nodeids if n.startswith(module)}) == 1


def test_grouping_by_function_or_item_splits_a_long_module():
    nodeids = [f"t/test_big.py::f[{i}]" for i in range(4)] + [f"t/test_big.py::g[{i}]" for i in range(4)]
    durations = {ps.junit_key(n): 1.0 for n in nodeids}
    assert ps.plan(nodeids, durations, 2, "module").loads_ms == (8000, 0)
    assert ps.plan(nodeids, durations, 2, "function").loads_ms == (4000, 4000)
    assert ps.plan(nodeids, durations, 4, "item").loads_ms == (2000, 2000, 2000, 2000)


# --- The merge's checks -----------------------------------------------------


RUN = "abc123-42-1"
NODEIDS = {
    "t/test_a.py::ok": "passed",
    "t/test_a.py::skips": "skipped:needs duckdb",
    "t/test_b.py::ok": "passed",
    "t/test_c.py::ok": "passed",
}


def _shards(tmp_path: Path, shards: int = 2, outcomes: dict[str, str] | None = None, run_id: str = RUN) -> list[Path]:
    """The manifests and reports a clean sharded run of NODEIDS leaves, as the plugin writes them."""
    outcomes = {**NODEIDS, **(outcomes or {})}
    p = ps.plan(list(NODEIDS), {}, shards)
    manifests = []
    for index in range(shards):
        mine = sorted(n for n in NODEIDS if p.shard_of(n) == index)
        xml = tmp_path / f"s{index}.xml"
        xml.write_text(_junit({n: (0.1, outcomes[n]) for n in mine}))
        record = {
            "format": ps.FORMAT,
            "run_id": run_id,
            "shards": shards,
            "index": index,
            "group_by": "module",
            "durations": [],
            "exitstatus": 1 if any(outcomes[n] == "failure" for n in mine) else 0,
            "junit": {"path": xml.name, "sha256": hashlib.sha256(xml.read_bytes()).hexdigest()},
            "collected": len(NODEIDS),
            "collection_sha256": ps.collection_digest(NODEIDS),
            "predicted_s": [ms / 1000 for ms in p.loads_ms],
            "assigned": mine,
        }
        path = tmp_path / f"s{index}.json"
        path.write_text(json.dumps(record))
        manifests.append(path)
    return manifests


def _edit(path: Path, **changes) -> None:
    record = json.loads(path.read_text())
    record.update(changes)
    path.write_text(json.dumps(record))


def _rehash(manifest: Path, xml_text: str) -> None:
    """Replace a shard's report, as its own run would have written it."""
    record = json.loads(manifest.read_text())
    xml = manifest.parent / record["junit"]["path"]
    xml.write_text(xml_text)
    _edit(manifest, junit={"path": record["junit"]["path"], "sha256": hashlib.sha256(xml.read_bytes()).hexdigest()})


def test_a_clean_sharded_run_merges_into_one_report(tmp_path):
    result = ps.merge(2, _shards(tmp_path), RUN)
    assert result.problems == []
    names = sorted(f"{c.get('classname')}::{c.get('name')}" for c in result.merged.iter("testcase"))
    assert names == sorted("::".join(ps.junit_key(n)) for n in NODEIDS)
    assert result.lines[-1] == "all shards: 3 passed, 1 skipped"


def test_a_missing_or_cancelled_shard_fails_the_merge(tmp_path):
    manifests = _shards(tmp_path, 3)
    problems = ps.merge(3, manifests[:2], RUN).problems
    assert any(p.startswith("shard 2: no manifest") for p in problems)
    # The two shards' assignments no longer cover the collection.
    assert len(problems) == 1 or any("distinct tests" in p for p in problems)
    assert ps.merge(3, [], RUN).problems == [f"shard {i}: no manifest of this run (the shard was cancelled, failed before pytest finished, or did not run)" for i in range(3)]


def test_a_shard_that_stopped_before_its_assignment_fails_the_merge(tmp_path):
    manifests = _shards(tmp_path)
    _edit(manifests[1], assigned=None, exitstatus=2)
    problems = ps.merge(2, manifests, RUN).problems
    assert "shard 1: pytest exited 2" in problems
    assert "shard 1: computed no assignment (pytest stopped before collection ended)" in problems


def test_a_failure_in_any_shard_fails_the_merge_and_is_named(tmp_path):
    result = ps.merge(2, _shards(tmp_path, outcomes={"t/test_c.py::ok": "failure"}), RUN)
    assert any(p.endswith("pytest exited 1") for p in result.problems)
    assert any(p.endswith("failure: t/test_c.py::ok") for p in result.problems)
    assert result.lines[-1] == "all shards: 1 failure, 2 passed, 1 skipped"


def test_a_test_assigned_twice_or_never_fails_the_merge(tmp_path):
    manifests = _shards(tmp_path)
    first = json.loads(manifests[0].read_text())
    stolen = first["assigned"][0]
    _edit(manifests[1], assigned=sorted([*json.loads(manifests[1].read_text())["assigned"], stolen]))
    assert any(p.startswith("assigned twice") and p.endswith(stolen) for p in ps.merge(2, manifests, RUN).problems)

    manifests = _shards(tmp_path)
    _edit(manifests[0], assigned=first["assigned"][1:])
    problems = ps.merge(2, manifests, RUN).problems
    assert any("distinct tests, not the 4 collected" in p for p in problems)


def test_a_report_must_hold_exactly_the_shards_tests(tmp_path):
    manifests = _shards(tmp_path)
    record = json.loads(manifests[0].read_text())
    kept = {n: (0.1, NODEIDS[n]) for n in record["assigned"][1:]}
    _rehash(manifests[0], _junit({**kept, "t/test_z.py::extra": (0.1, "passed")}))
    problems = ps.merge(2, manifests, RUN).problems
    assert f"shard 0: assigned but not reported: {record['assigned'][0]}" in problems
    assert "shard 0: reported but not assigned: t.test_z::extra" in problems


def test_a_report_missing_or_replaced_since_its_run_fails_the_merge(tmp_path):
    manifests = _shards(tmp_path)
    record = json.loads(manifests[0].read_text())
    (tmp_path / record["junit"]["path"]).write_text(_junit({}))
    (tmp_path / json.loads(manifests[1].read_text())["junit"]["path"]).unlink()
    problems = ps.merge(2, manifests, RUN).problems
    assert any(p.startswith("shard 0: report") and p.endswith("is not the one its run wrote") for p in problems)
    assert any(p.startswith("shard 1: report") and p.endswith("is missing") for p in problems)


def test_shards_of_different_plans_do_not_merge(tmp_path):
    manifests = _shards(tmp_path)
    _edit(manifests[1], collection_sha256="0" * 64)
    problems = ps.merge(2, manifests, RUN).problems
    assert any(p.startswith("the shards disagree on collection_sha256") for p in problems)
    # A shard count other than the one the shards planned for.
    assert any(p == "shard 0: planned for 2 shards, not 3" for p in ps.merge(3, _shards(tmp_path), RUN).problems)


def test_two_manifests_for_one_shard_fail_the_merge(tmp_path):
    manifests = _shards(tmp_path)
    copy = tmp_path / "copy.json"
    copy.write_text(manifests[0].read_text())
    assert any(p.startswith("shard 0: two manifests") for p in ps.merge(2, [*manifests, copy], RUN).problems)


@pytest.mark.parametrize("shards", [0, -1])
def test_a_shard_count_below_one_is_refused_before_any_manifest_is_read(tmp_path, capsys, shards):
    # Zero shards would expect no manifest and pass with "all shards: no tests" (R2-F1).
    manifests = _shards(tmp_path)
    for given in ([], manifests):
        with pytest.raises(ValueError, match="at least 1"):
            ps.merge(shards, given, RUN)
    with pytest.raises(SystemExit) as exit:
        ps.main(["merge", "--shards", str(shards), "--run-id", RUN, *map(str, manifests)])
    assert exit.value.code == 2
    err = capsys.readouterr().err
    assert f"the shard count must be at least 1, not {shards}" in err
    assert "all shards" not in err
    with pytest.raises(SystemExit) as exit:
        ps.main(["plan", "--shards", "2", str(shards), "--collected", str(tmp_path / "ids.txt")])
    assert exit.value.code == 2


def test_the_merge_command_fails_without_manifests(tmp_path, capsys):
    assert ps.main(["merge", "--shards", "1", "--run-id", RUN]) == 1
    assert "shard 0: no manifest of this run" in capsys.readouterr().err


def _with_cases(manifest: Path, extra: str) -> None:
    """Append testcase elements to a shard's report, as its own run would have written them."""
    record = json.loads(manifest.read_text())
    xml = (manifest.parent / record["junit"]["path"]).read_text()
    _rehash(manifest, xml.replace("</testsuite>", extra + "</testsuite>"))


def test_a_test_reported_twice_fails_the_merge_even_when_both_pass(tmp_path):
    manifests = _shards(tmp_path)
    record = json.loads(manifests[0].read_text())
    nodeid = record["assigned"][0]
    classname, name = ps.junit_key(nodeid)
    # The same assigned test, run a second time and passing again.
    _with_cases(manifests[0], f'<testcase classname="{classname}" name="{name}" time="0.1"/>')
    result = ps.merge(2, manifests, RUN)
    assert result.problems == [f"shard 0: reported 2 times: {nodeid}"]


def test_a_failure_and_its_teardown_error_are_one_run(tmp_path):
    # What junitxml writes for a test whose call failed and whose teardown failed too.
    manifests = _shards(tmp_path, outcomes={"t/test_c.py::ok": "failure"})
    owner = next(m for m in manifests if "t/test_c.py::ok" in json.loads(m.read_text())["assigned"])
    index = json.loads(owner.read_text())["index"]
    _with_cases(owner, '<testcase classname="t.test_c" name="ok" time="0.1"><error message="failed on teardown with &quot;RuntimeError: td&quot;">x</error></testcase>')
    problems = ps.merge(2, manifests, RUN).problems
    assert not any("reported" in p for p in problems)
    assert f"shard {index}: failure: t/test_c.py::ok" in problems


@pytest.mark.parametrize(
    "first, second",
    [
        ("", '<error message="failed on teardown with &quot;x&quot;">x</error>'),  # a pass, then a teardown error
        ('<failure message="boom">x</failure>', '<failure message="boom">x</failure>'),  # two failures
        ('<failure message="boom">x</failure>', ""),  # a failure, then a pass
    ],
    ids=["pass-then-teardown", "two-failures", "failure-then-pass"],
)
def test_other_pairs_of_records_are_two_runs(tmp_path, first, second):
    manifests = _shards(tmp_path)
    record = json.loads(manifests[0].read_text())
    nodeid = record["assigned"][0]
    classname, name = ps.junit_key(nodeid)
    others = {n: (0.1, NODEIDS[n]) for n in record["assigned"][1:]}
    pair = f'<testcase classname="{classname}" name="{name}" time="0.1">{first}</testcase><testcase classname="{classname}" name="{name}" time="0.1">{second}</testcase>'
    _rehash(manifests[0], _junit(others).replace("</testsuite>", pair + "</testsuite>"))
    assert f"shard 0: reported 2 times: {nodeid}" in ps.merge(2, manifests, RUN).problems


def test_a_manifest_of_another_run_does_not_stand_in_for_a_shard(tmp_path):
    manifests = _shards(tmp_path)
    # Shard 1's manifest and report are an earlier run's, left in the directory.
    _edit(manifests[1], run_id="abc123-41-1")
    problems = ps.merge(2, manifests, RUN).problems
    assert f"shard 1: {manifests[1]} is a manifest of run 'abc123-41-1', not of this run {RUN!r}" in problems
    assert any(p.startswith("shard 1: no manifest of this run") for p in problems)
    # An old manifest without a run identity is refused too.
    _edit(manifests[1], run_id=None)
    assert any(p.startswith("shard 1: no manifest of this run") for p in ps.merge(2, manifests, RUN).problems)


def test_the_report_is_found_relative_to_its_manifest(tmp_path):
    manifests = _shards(tmp_path)
    (tmp_path / "reports").mkdir()
    (tmp_path / "manifests").mkdir()
    moved = []
    for m in manifests:
        record = json.loads(m.read_text())
        (tmp_path / record["junit"]["path"]).rename(tmp_path / "reports" / record["junit"]["path"])
        record["junit"]["path"] = f"../reports/{record['junit']['path']}"
        target = tmp_path / "manifests" / m.name
        target.write_text(json.dumps(record))
        m.unlink()
        moved.append(target)
    assert ps.merge(2, moved, RUN).problems == []


# --- Through pytest ---------------------------------------------------------


SUITE = {
    "test_a.py": """
import pytest
@pytest.mark.parametrize("i", range(6))
def test_p(i): pass
def test_skip(): pytest.skip("needs duckdb")
@pytest.mark.xfail(reason="#999")
def test_known(): assert False
""",
    "test_b.py": """
class TestK:
    def test_one(self): pass
    def test_two(self): pass
""",
    "test_c.py": "def test_c(): pass\n",
    "sub/test_d.py": "import pytest\n@pytest.mark.parametrize('x', ['a::b', 'c.d'])\ndef test_d(x): pass\n",
    "test_e.py": "def test_e(): pass\n",
}


@pytest.fixture
def suite(tmp_path):
    root = tmp_path / "suite"
    for name, text in SUITE.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    (root / "pytest.ini").write_text("[pytest]\n")
    return root


def _shard(root: Path, shards: int, index: int, run_id: str = RUN, manifest: str = "out/s{}.json", report: str = "out/s{}.xml", *args: str) -> subprocess.CompletedProcess:
    """Run one shard of the suite with a manifest and a report."""
    return _pytest(
        root, "-q", "--shards", str(shards), "--shard-index", str(index), "--shard-run-id", run_id,
        "--shard-manifest", manifest.format(index), f"--junitxml={report.format(index)}", *args,
    )  # fmt: skip


def _merge(cwd: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(TOOLS / "pytest_shard.py"), "merge", *args], cwd=cwd, capture_output=True, text=True)


def _pytest(root: Path, *args: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(TOOLS), os.environ.get("PYTHONPATH", "")])}
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-p", "pytest_shard", *args],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


@pytest.mark.parametrize("xdist", [[], ["-n", "2"]], ids=["serial", "xdist"])
def test_sharded_runs_merge_into_the_unsharded_outcomes(suite, xdist):
    if xdist:
        pytest.importorskip("xdist")
    reference = _pytest(suite, "-q", "--junitxml=out/reference.xml")
    assert reference.returncode == 0, reference.stdout + reference.stderr
    # The reference run's times are the history, as a previous run's would be.
    manifests = []
    for index in range(3):
        run = _pytest(
            suite, "-q", *xdist, "--shards", "3", "--shard-index", str(index),
            "--shard-durations", "out/reference.xml",
            "--shard-run-id", RUN, "--shard-manifest", f"out/s{index}.json", f"--junitxml=out/s{index}.xml",
        )  # fmt: skip
        assert run.returncode == 0, run.stdout + run.stderr
        assert f"shard {index} of 3 (by module)" in run.stdout
        manifests.append(f"out/s{index}.json")
    merged = _merge(suite, "--shards", "3", "--run-id", RUN, "--out", "out/merged.xml", "--reference", "out/reference.xml", *manifests)
    assert merged.returncode == 0, merged.stdout + merged.stderr
    assert "against out/reference.xml: 0 differences" in merged.stdout
    assert "all shards: 12 passed, 1 skipped, 1 xfail" in merged.stdout
    # The merged report keeps the skip and xfail reasons.
    reasons = {c.get("name"): s.get("message") for c in ET.parse(suite / "out/merged.xml").iter("testcase") for s in c.iter("skipped")}
    assert reasons == {"test_skip": "needs duckdb", "test_known": "#999"}
    records = [json.loads((suite / m).read_text()) for m in manifests]
    assert sum(len(r["assigned"]) for r in records) == 14
    assert all(r["known"] == 14 for r in records)


def test_a_failure_on_one_shard_fails_that_shard_and_the_merge(suite):
    (suite / "test_c.py").write_text("def test_c(): assert False\n")
    codes = []
    for index in range(2):
        codes.append(_shard(suite, 2, index).returncode)
    assert sorted(codes) == [0, 1]
    merged = _merge(suite, "--shards", "2", "--run-id", RUN, "out/s0.json", "out/s1.json")
    assert merged.returncode == 1
    assert "failure: test_c.py::test_c" in merged.stderr


def test_an_empty_shard_passes_and_still_reports_its_plan(suite):
    run = _shard(suite, 9, 8)
    assert run.returncode == 0, run.stdout + run.stderr
    record = json.loads((suite / "out/s8.json").read_text())
    assert record["assigned"] == [] and record["collected"] == 14 and record["exitstatus"] == 0


def test_an_empty_collection_still_exits_5(suite):
    run = _pytest(suite, "-q", "-k", "no_such_test", "--shards", "2", "--shard-index", "0")
    assert run.returncode == 5


@pytest.mark.parametrize(
    "args, message",
    [
        (["--shards", "2"], "--shard-index must be given, from 0 to 1"),
        (["--shards", "2", "--shard-index", "2"], "--shard-index must be given, from 0 to 1"),
        (["--shards", "0", "--shard-index", "0"], "--shards must be at least 1"),
        (["--shard-index", "0"], "--shard-index needs --shards"),
        (["--shards", "2", "--shard-index", "0", "--shard-durations", "nope.xml"], "no such file: nope.xml"),
        (["--shards", "2", "--shard-index", "0", "--shard-manifest", "s.json"], "--shard-manifest needs --shard-run-id"),
        (["--shards", "2", "--shard-index", "0", "--shard-run-id", "a b"], "--shard-run-id: 'a b' is not"),
        (["--shard-run-id", "r1"], "--shard-run-id needs --shards"),
    ],
    ids=["no-index", "index-too-high", "no-shards", "index-alone", "no-durations-file", "manifest-without-run-id", "bad-run-id", "run-id-alone"],
)
def test_usage_errors(suite, args, message):
    run = _pytest(suite, *args)
    assert run.returncode == 4
    assert message in run.stderr


def test_without_shards_the_plugin_changes_nothing(suite):
    run = _pytest(suite, "-q")
    assert run.returncode == 0
    assert "12 passed, 1 skipped, 1 xfailed" in run.stdout
    assert "shard" not in run.stdout


def test_plan_prints_each_shard_count_from_collect_only_output(tmp_path, capsys):
    collected = tmp_path / "ids.txt"
    collected.write_text("t/test_a.py::x\nt/test_a.py::y\nt/test_b.py::z\n\n3 tests collected in 0.01s\n")
    report = tmp_path / "r.xml"
    report.write_text(_junit({"t/test_a.py::x": (2.0, "passed"), "t/test_b.py::z": (1.0, "passed")}))
    assert ps.main(["plan", "--shards", "1", "2", "--collected", str(collected), "--durations", str(report)]) == 0
    out = capsys.readouterr().out
    # y has no recorded time and takes its module's median, x's 2 s.
    assert "| 1 | 5 | 5 | 5 | 1.000 |" in out
    assert "| 2 | 4, 1 | 4 | 5 | 1.600 |" in out
    assert "2 of 3 tests have a recorded duration" in out


def test_a_failed_test_whose_teardown_fails_is_reported_once_by_the_merge(suite):
    (suite / "test_c.py").write_text(
        "import pytest\n"
        "@pytest.fixture\n"
        "def bad():\n    yield\n    raise RuntimeError('td')\n"
        "def test_c(bad): assert False\n"
        "def test_c_pass(bad): pass\n"
    )
    for index in range(2):
        _shard(suite, 2, index)
    merged = _merge(suite, "--shards", "2", "--run-id", RUN, "out/s0.json", "out/s1.json")
    assert merged.returncode == 1
    assert "failure: test_c.py::test_c\n" in merged.stderr
    assert "error: test_c.py::test_c_pass\n" in merged.stderr
    assert "reported" not in merged.stderr


def test_an_earlier_runs_manifest_in_a_reused_directory_fails_the_merge(suite):
    for index in range(2):
        assert _shard(suite, 2, index, run_id="run-1").returncode == 0
    assert _merge(suite, "--shards", "2", "--run-id", "run-1", "out/s0.json", "out/s1.json").returncode == 0
    # The next attempt, in the same directory: shard 0 runs, shard 1 never starts.
    assert _shard(suite, 2, 0, run_id="run-2").returncode == 0
    merged = _merge(suite, "--shards", "2", "--run-id", "run-2", "out/s0.json", "out/s1.json")
    assert merged.returncode == 1
    assert "out/s1.json is a manifest of run 'run-1', not of this run 'run-2'" in merged.stderr
    assert "shard 1: no manifest of this run" in merged.stderr
    # Shards of two different attempts do not merge under either one.
    assert _merge(suite, "--shards", "2", "--run-id", "run-1", "out/s0.json", "out/s1.json").returncode == 1


def test_a_shard_cancelled_after_it_started_leaves_no_manifest(suite):
    assert _shard(suite, 2, 1, run_id="run-1").returncode == 0
    assert (suite / "out/s1.json").exists()
    # The next attempt's shard 1 is killed before pytest finishes.
    (suite / "conftest.py").write_text("import os\ndef pytest_collection_finish(session): os._exit(9)\n")
    assert _shard(suite, 2, 1, run_id="run-2").returncode == 9
    assert not (suite / "out/s1.json").exists()


def test_a_manifest_and_its_report_in_different_directories_merge(suite, tmp_path):
    for index in range(2):
        run = _shard(suite, 2, index, RUN, "manifests/s{}.json", "reports/junit/s{}.xml")
        assert run.returncode == 0, run.stdout + run.stderr
    record = json.loads((suite / "manifests/s0.json").read_text())
    assert record["junit"]["path"] == "../reports/junit/s0.xml"
    # From another directory, and after the whole tree has moved.
    moved = tmp_path / "moved"
    suite.rename(moved)
    merged = _merge(tmp_path, "--shards", "2", "--run-id", RUN, "moved/manifests/s0.json", "moved/manifests/s1.json")
    assert merged.returncode == 0, merged.stdout + merged.stderr
    assert "all shards: 12 passed, 1 skipped, 1 xfail" in merged.stdout
