"""The comparison of serial and pytest-xdist runs, tools/xdist_bench.py (#436).

A parallel configuration is adopted only when its runs give every test the
outcome the serial run gives it; these tests pin what counts as a
difference, and that a run which failed, or whose report is missing or left
over from an earlier run, never counts as the same.
"""

import hashlib
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

spec = importlib.util.spec_from_file_location("xdist_bench", REPO_ROOT / "tools" / "xdist_bench.py")
assert spec is not None and spec.loader is not None
xb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(xb)

JUNIT = """<?xml version="1.0" encoding="utf-8"?>
<testsuites><testsuite name="pytest">
<testcase classname="py-seqframe.tests.test_a" name="test_ok" time="0.1"/>
<testcase classname="py-seqframe.tests.test_a.TestK" name="test_p[1]" time="0.2"/>
<testcase classname="py-seqframe.tests.test_b" name="test_acl" time="0.0"><skipped type="pytest.skip" message="Linux POSIX ACLs">x</skipped></testcase>
<testcase classname="py-seqframe.tests.test_b" name="test_known" time="0.0"><skipped type="pytest.xfail" message="#999">x</skipped></testcase>
<testcase classname="py-seqframe.tests.test_b" name="test_teardown" time="0.0"/>
<testcase classname="py-seqframe.tests.test_b" name="test_teardown" time="0.0"><error message="teardown">x</error></testcase>
</testsuite></testsuites>
"""


def test_junit_cases_reads_node_ids_outcomes_and_reasons():
    cases = xb._junit_cases(JUNIT)
    assert cases == {
        "py-seqframe/tests/test_a.py::test_ok": ("passed", None),
        "py-seqframe/tests/test_a.py::TestK::test_p[1]": ("passed", None),
        "py-seqframe/tests/test_b.py::test_acl": ("skipped", "Linux POSIX ACLs"),
        "py-seqframe/tests/test_b.py::test_known": ("xfail", "#999"),
        # A teardown error after a pass is reported as a second case; the error wins.
        "py-seqframe/tests/test_b.py::test_teardown": ("error", None),
    }


def test_identical_runs_have_no_differences():
    cases = xb._junit_cases(JUNIT)
    assert xb.outcome_differences(cases, dict(cases)) == []


def test_missing_added_and_changed_tests_are_each_a_difference():
    reference = {
        "t.py::a": ("passed", None),
        "t.py::b": ("skipped", "needs duckdb"),
        "t.py::c": ("passed", None),
    }
    other = {
        "t.py::a": ("failure", None),
        "t.py::b": ("skipped", "another reason"),
        "t.py::d": ("passed", None),
    }
    assert xb.outcome_differences(reference, other) == [
        "missing: t.py::c",
        "added: t.py::d (passed)",
        "changed: t.py::a: passed -> failure",
        "changed: t.py::b: skipped (needs duckdb) -> skipped (another reason)",
    ]


def _record(out: Path, label: str, started: str, returncode: int = 0, xml: str | None = JUNIT) -> None:
    """Write LABEL.json and LABEL.xml as `run` leaves them."""
    digest = None
    if xml is not None:
        (out / f"{label}.xml").write_text(xml)
        digest = xb._digest(out / f"{label}.xml")
    record = {
        "label": label,
        "returncode": returncode,
        "junit_sha256": digest,
        "wall_s": 60.0,
        "user_s": 50.0,
        "system_s": 5.0,
        "peak_tree_rss_mib": 100,
        "peak_process_rss_mib": 90,
        "peak_threads": 10,
        "python": "3.13.0",
        "started": started,
    }
    (out / f"{label}.json").write_text(json.dumps(record))


def _compare(out: Path, capsys) -> tuple[int, str]:
    code = xb.main(["compare", str(out), "--reference", "serial"])
    return code, capsys.readouterr().out


def test_successful_runs_with_the_same_outcomes_compare_equal(tmp_path, capsys):
    _record(tmp_path, "serial", "2026-01-01T00:00:00")
    _record(tmp_path, "n4", "2026-01-01T01:00:00")
    code, printed = _compare(tmp_path, capsys)
    assert code == 0, printed
    assert printed.count("| yes |") == 2


def test_a_candidate_that_exited_nonzero_fails_the_comparison(tmp_path, capsys):
    # Its report shows every test passing, as when a worker crashes after
    # the last test or pytest fails in its own teardown.
    _record(tmp_path, "serial", "2026-01-01T00:00:00")
    _record(tmp_path, "n4", "2026-01-01T01:00:00", returncode=1)
    code, printed = _compare(tmp_path, capsys)
    assert code == 1
    assert "| no (exit 1) |" in printed


def test_a_reference_that_exited_nonzero_fails_every_comparison(tmp_path, capsys):
    _record(tmp_path, "serial", "2026-01-01T00:00:00", returncode=3)
    _record(tmp_path, "n4", "2026-01-01T01:00:00")
    code, printed = _compare(tmp_path, capsys)
    assert code == 1
    assert "| no (exit 3) |" in printed
    assert "| no (reference: exit 3) |" in printed


def test_a_run_that_wrote_no_report_fails_even_beside_an_old_one(tmp_path, capsys):
    _record(tmp_path, "serial", "2026-01-01T00:00:00")
    _record(tmp_path, "n4", "2026-01-01T01:00:00", xml=None)
    # A report from an earlier run with the same label, which this run's
    # record does not vouch for.
    (tmp_path / "n4.xml").write_text(JUNIT)
    code, printed = _compare(tmp_path, capsys)
    assert code == 1
    assert "| no (no report written) |" in printed


def test_a_report_missing_or_replaced_since_its_run_fails(tmp_path, capsys):
    _record(tmp_path, "serial", "2026-01-01T00:00:00")
    _record(tmp_path, "gone", "2026-01-01T01:00:00")
    _record(tmp_path, "replaced", "2026-01-01T02:00:00")
    (tmp_path / "gone.xml").unlink()
    (tmp_path / "replaced.xml").write_text(JUNIT.replace('time="0.1"', 'time="0.3"'))
    code, printed = _compare(tmp_path, capsys)
    assert code == 1
    assert "| no (report missing) |" in printed
    assert "| no (report is not this run's) |" in printed


def test_run_removes_an_earlier_report_before_the_command_starts(tmp_path):
    pytest.importorskip("psutil")
    (tmp_path / "n4.xml").write_text(JUNIT)
    # A command that exits 2 without writing the report it is asked for, as
    # pytest does on a usage error.
    code = xb.main(["run", "--out", str(tmp_path), "--label", "n4", "--interval", "0.05", "--", sys.executable, "-c", "raise SystemExit(2)"])
    assert code == 2
    assert not (tmp_path / "n4.xml").exists()
    record = json.loads((tmp_path / "n4.json").read_text())
    assert record["returncode"] == 2
    assert record["junit_sha256"] is None


def test_run_records_the_digest_of_the_report_it_wrote(tmp_path):
    pytest.importorskip("psutil")
    write = "import sys; open(sys.argv[-1].split('=', 1)[1], 'w').write(sys.argv[1])"
    code = xb.main(["run", "--out", str(tmp_path), "--label", "serial", "--interval", "0.05", "--", sys.executable, "-c", write, JUNIT])
    assert code == 0
    record = json.loads((tmp_path / "serial.json").read_text())
    assert record["junit_sha256"] == hashlib.sha256(JUNIT.encode()).hexdigest()
    assert xb.report_problem(record, tmp_path / "serial.xml") is None
