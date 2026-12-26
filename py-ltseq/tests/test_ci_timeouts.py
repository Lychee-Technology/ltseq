"""A hung test fails by name, with its stacks in the log, and a hung job is capped (#456).

pyproject.toml gives every test a time limit through pytest's faulthandler
plugin: past it, every thread's Python stack is dumped to stderr and the
test's process ends. Under pytest-xdist, as CI runs the suite, the worker
dies, xdist fails the test by name and the run goes on. Every CI job, and
the release workflow's suite job, has a `timeout-minutes` above that limit.
AGENTS.md (Testing) gives the limits and their reasons.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
PYTEST_INI = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())["tool"]["pytest"]["ini_options"]


def job_keys(workflow: Path) -> dict[str, dict[str, str]]:
    """Each job of a workflow and its own top-level keys with their inline values."""
    jobs: dict[str, dict[str, str]] = {}
    in_jobs = False
    job = None
    for line in workflow.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        depth = len(line) - len(line.lstrip())
        if depth == 0:
            in_jobs = stripped == "jobs:"
            continue
        if not in_jobs:
            continue
        if depth == 2:
            job = stripped.rstrip(":")
            jobs[job] = {}
        elif depth == 4 and job is not None:
            key, _, value = stripped.partition(":")
            jobs[job][key] = value.split(" #", 1)[0].strip()
    return jobs


CI = job_keys(WORKFLOWS / "ci.yml")
MACOS = job_keys(WORKFLOWS / "macos.yml")
RELEASE_PLATFORM = job_keys(WORKFLOWS / "release-platform.yml")
# The jobs that run the Python suite, the tutorials or the memory harness.
SUITE_JOBS = [CI["build-and-test"], CI["memory-harness"], MACOS["linux"], MACOS["macos"], RELEASE_PLATFORM["test"]]

PER_TEST_SECONDS = float(PYTEST_INI["faulthandler_timeout"])


def test_the_workflows_parse_into_their_jobs():
    assert set(CI) == {"build-and-test", "memory-harness", "ci-gate", "ci-report"}
    assert set(MACOS) == {"linux", "macos", "platform-skips"}
    assert set(RELEASE_PLATFORM) == {"wheels", "test"}


@pytest.mark.parametrize("job", sorted({**CI, **MACOS}))
def test_every_ci_job_has_a_timeout_well_under_githubs_six_hours(job):
    minutes = {**CI, **MACOS}[job].get("timeout-minutes")
    assert minutes is not None and minutes.isdigit(), f"{job} has no timeout-minutes"
    assert 0 < int(minutes) <= 120


def test_the_release_suite_job_has_a_timeout_well_under_githubs_six_hours():
    minutes = RELEASE_PLATFORM["test"].get("timeout-minutes")
    assert minutes is not None and minutes.isdigit()
    assert 0 < int(minutes) <= 180


def test_every_test_has_a_limit_that_dumps_the_stacks_and_ends_the_process():
    assert PYTEST_INI["faulthandler_exit_on_timeout"] is True
    # Above the slowest legitimate test with room for a loaded machine.
    assert PER_TEST_SECONDS >= 300


def test_a_hung_test_ends_long_before_its_job_does():
    # A cold job spends most of its limit before the suite starts, so the
    # per-test limit must leave room inside the job's.
    for job in SUITE_JOBS:
        assert PER_TEST_SECONDS / 60 <= int(job["timeout-minutes"]) / 4, job


def test_the_skip_comparison_runs_when_a_suite_job_failed():
    assert MACOS["platform-skips"]["needs"] == "[linux, macos]"
    assert MACOS["platform-skips"]["if"] == "${{ !cancelled() }}"


def pytest_env() -> dict[str, str]:
    # The inner session must not take this session's options or xdist state.
    return {k: v for k, v in os.environ.items() if not k.startswith(("PYTEST_", "PYTHONPATH"))}


def test_a_hung_test_under_xdist_is_failed_by_name_with_its_stacks_and_the_run_goes_on(tmp_path):
    # The release workflow's suite installs no pytest-xdist.
    pytest.importorskip("xdist")
    (tmp_path / "pytest.ini").write_text("[pytest]\nfaulthandler_timeout = 1\nfaulthandler_exit_on_timeout = true\n")
    (tmp_path / "test_hang.py").write_text(
        "import time\n\n\ndef test_first():\n    pass\n\n\ndef test_hangs():\n    time.sleep(60)\n\n\ndef test_last():\n    pass\n"
    )
    process = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-n", "2", "-v", "--junitxml=report.xml"],
        cwd=tmp_path,
        env=pytest_env(),
        capture_output=True,
        text=True,
        timeout=120,
    )
    out = process.stdout + process.stderr
    assert process.returncode == 1, out
    assert "crashed while running 'test_hang.py::test_hangs'" in out
    # faulthandler's dump of the hung thread, from the worker's stderr.
    assert re.search(r'File ".*test_hang\.py", line 9 in test_hangs', out), out
    cases = {case.get("name"): case for case in ET.parse(tmp_path / "report.xml").iter("testcase")}
    assert set(cases) == {"test_first", "test_hangs", "test_last"}
    assert cases["test_hangs"].find("error") is not None or cases["test_hangs"].find("failure") is not None
    assert len(cases["test_first"]) == len(cases["test_last"]) == 0
