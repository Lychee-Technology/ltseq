"""The examples should work when invoked from outside the checkout (#326)."""

import subprocess
import sys
from pathlib import Path

import pytest

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"


@pytest.mark.parametrize(
    "script", sorted(EXAMPLES.rglob("*.py")), ids=lambda p: str(p.relative_to(EXAMPLES))
)
def test_example_from_empty_directory(script, tmp_path):
    subprocess.run([sys.executable, script], cwd=tmp_path, check=True)
