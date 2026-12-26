"""The distribution's name and version agree everywhere they are stated (#328).

pyproject.toml names the version of the distribution, Cargo.toml that of
the crate built into it, and ``seqframe.__version__`` reads the installed
distribution's metadata. The release bumps the two files together (#333);
these tests fail when one of them is left behind, and when the installed
build is not the one the checkout describes.
"""

import subprocess
import sys
import tomllib
from importlib.metadata import version
from pathlib import Path

import seqframe

REPO_ROOT = Path(__file__).resolve().parents[2]


def _toml(name: str) -> dict:
    return tomllib.loads((REPO_ROOT / name).read_text(encoding="utf-8"))


def test_distribution_is_named_seqframe():
    assert _toml("pyproject.toml")["project"]["name"] == "seqframe"


def test_cargo_and_pyproject_state_the_same_version():
    assert _toml("Cargo.toml")["package"]["version"] == _toml("pyproject.toml")["project"]["version"]


def test_version_is_the_installed_distribution_version():
    assert seqframe.__version__ == version("seqframe")
    assert seqframe.__version__ == _toml("pyproject.toml")["project"]["version"]


def test_an_error_raised_in_rust_is_a_seqframe_error():
    """Rust looks its exception classes up by module name at run time and falls
    back to a builtin, so a package renamed without it still raises, but not
    this class (#609). A fresh process has no module of an earlier name loaded."""
    code = """
import sys
import pyarrow as pa
import seqframe
from seqframe import seqframe_core

assert seqframe_core.__name__ == "seqframe.seqframe_core"
table = seqframe.SeqFrame.from_arrow(pa.table({"x": [1]}))
missing = {"type": "Column", "name": "nope"}
try:
    table._inner.filter({"type": "BinOp", "op": "Gt", "left": missing, "right": missing})
except seqframe.SeqFrameError as error:
    assert type(error) is seqframe.ColumnNotFoundError, type(error)
else:
    raise AssertionError("no error")
assert not [m for m in sys.modules if m.partition(".")[0] == "ltseq"]
"""
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr
