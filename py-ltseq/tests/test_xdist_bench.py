"""The comparison of serial and pytest-xdist runs, tools/xdist_bench.py (#436).

A parallel configuration is adopted only when its runs give every test the
outcome the serial run gives it; these tests pin what counts as a
difference.
"""

import importlib.util
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

spec = importlib.util.spec_from_file_location("xdist_bench", REPO_ROOT / "tools" / "xdist_bench.py")
assert spec is not None and spec.loader is not None
xb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(xb)

JUNIT = """<?xml version="1.0" encoding="utf-8"?>
<testsuites><testsuite name="pytest">
<testcase classname="py-ltseq.tests.test_a" name="test_ok" time="0.1"/>
<testcase classname="py-ltseq.tests.test_a.TestK" name="test_p[1]" time="0.2"/>
<testcase classname="py-ltseq.tests.test_b" name="test_acl" time="0.0"><skipped type="pytest.skip" message="Linux POSIX ACLs">x</skipped></testcase>
<testcase classname="py-ltseq.tests.test_b" name="test_known" time="0.0"><skipped type="pytest.xfail" message="#999">x</skipped></testcase>
<testcase classname="py-ltseq.tests.test_b" name="test_teardown" time="0.0"/>
<testcase classname="py-ltseq.tests.test_b" name="test_teardown" time="0.0"><error message="teardown">x</error></testcase>
</testsuite></testsuites>
"""


def test_junit_cases_reads_node_ids_outcomes_and_reasons():
    cases = xb._junit_cases(JUNIT)
    assert cases == {
        "py-ltseq/tests/test_a.py::test_ok": ("passed", None),
        "py-ltseq/tests/test_a.py::TestK::test_p[1]": ("passed", None),
        "py-ltseq/tests/test_b.py::test_acl": ("skipped", "Linux POSIX ACLs"),
        "py-ltseq/tests/test_b.py::test_known": ("xfail", "#999"),
        # A teardown error after a pass is reported as a second case; the error wins.
        "py-ltseq/tests/test_b.py::test_teardown": ("error", None),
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
