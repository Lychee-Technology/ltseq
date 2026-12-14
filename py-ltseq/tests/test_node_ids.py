"""A test whose node ID is too long to print fails to collect (#456, node_ids.py)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from . import node_ids

NODE_IDS = Path(node_ids.__file__).resolve()

CONFTEST = f"""
import importlib.util

spec = importlib.util.spec_from_file_location("node_ids", {str(NODE_IDS)!r})
node_ids = importlib.util.module_from_spec(spec)
spec.loader.exec_module(node_ids)
pytest_make_collect_report = node_ids.pytest_make_collect_report
"""

# The long ID is given with `ids=`: from pytest 9.2 an auto-generated ID
# replaces a str or bytes value longer than 100 characters with the argument's
# name and index, while an explicit ID is kept whole in every version.
TESTS = {
    "function": """
import pytest


def test_short():
    pass


@pytest.mark.parametrize("value", [1, 2], ids=["fits", "x" * {length}])
def test_param(value):
    pass
""",
    # A class collects its own tests, so its report is the one that fails.
    "method": """
import pytest


class TestInClass:
    def test_short(self):
        pass

    @pytest.mark.parametrize("value", [1, 2], ids=["fits", "y" * {length}])
    def test_param(self, value):
        pass
""",
}

# The characters a node ID adds to a parameter ID of the given length, per kind.
PREFIX = {"function": len("test_ids.py::test_param[]"), "method": len("test_ids.py::TestInClass::test_param[]")}
COLLECTOR = {"function": "test_ids.py", "method": "test_ids.py::TestInClass"}


def test_the_suite_applies_the_check(request):
    hooks = request.config.pluginmanager.hook.pytest_make_collect_report.get_hookimpls()
    assert any(hook.function is node_ids.pytest_make_collect_report for hook in hooks)


def run(tmp_path: Path, kind: str, length: int, *args: str) -> subprocess.CompletedProcess[str]:
    (tmp_path / "pytest.ini").write_text("[pytest]\n")
    (tmp_path / "conftest.py").write_text(CONFTEST)
    (tmp_path / "test_ids.py").write_text(TESTS[kind].replace("{length}", str(length)))
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PYTEST_", "PYTHONPATH"))}
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-v", *args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


@pytest.mark.parametrize("kind", sorted(TESTS))
def test_an_id_at_the_limit_runs(tmp_path, kind):
    process = run(tmp_path, kind, node_ids.MAX_NODE_ID - PREFIX[kind])
    assert process.returncode == 0, process.stdout + process.stderr
    assert "3 passed" in process.stdout


@pytest.mark.parametrize("workers", [[], ["-n", "2"]], ids=["serial", "xdist"])
@pytest.mark.parametrize("kind", sorted(TESTS))
def test_an_overlong_id_fails_collection_without_printing_it(tmp_path, kind, workers):
    if workers:
        pytest.importorskip("xdist")
    length = node_ids.MAX_NODE_ID - PREFIX[kind] + 1
    process = run(tmp_path, kind, length, *workers)
    out = process.stdout + process.stderr
    assert process.returncode != 0, out
    assert f"ERROR {COLLECTOR[kind]} - node ID longer than {node_ids.MAX_NODE_ID} characters" in out
    assert f"({node_ids.MAX_NODE_ID + 1} characters)" in out
    # No test of the collector ran, and no line printed holds a long ID.
    assert "PASSED" not in out
    assert max(len(line) for line in out.splitlines()) < 2 * node_ids.SHOWN
