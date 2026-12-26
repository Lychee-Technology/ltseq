"""Record which tracked files of the repository a test run opens (#442).

`tools/ci_changes.py` says which documentation no check reads. This plugin
tests that claim against a run: it installs an audit hook for Python's `open`
event, keeps each opened path that git tracks, and when the process ends
writes them, one per line, to a file of its own in the directory given:

    PYTHONPATH=tools pytest py-seqframe/tests/ -p pytest_file_audit --file-audit DIR
    python tools/ci_changes.py audit DIR/*.txt

Each process writes `DIR/<name>.txt`, where the name is the xdist worker's
(`gw0`, ...) or `main`, so the plugin works under `-n`. What it cannot see:
files opened by native code (Arrow, DataFusion and the Rust extension read
data files without Python's `open`) and files opened by a subprocess, such
as a notebook kernel or a script a test runs with `sys.executable`. Those
are covered by reading the tests, not by this hook (docs/CI_CHANGE_AWARE.md).

Only the standard library is used; the hook never raises.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--file-audit",
        metavar="DIR",
        default=None,
        help="write the tracked repository files this process opens to DIR/<worker>.txt",
    )


def tracked_files(root: Path) -> set[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True
    ).stdout
    return {p for p in os.fsdecode(out).split("\0") if p}


def pytest_configure(config: pytest.Config) -> None:
    directory = config.getoption("--file-audit")
    if not directory:
        return
    root = Path(config.rootpath).resolve()
    tracked = tracked_files(root)
    prefix = str(root) + os.sep
    opened: set[str] = set()

    def hook(event: str, args: tuple) -> None:
        if event != "open" or not args:
            return
        try:
            target = args[0]
            if isinstance(target, int):
                return
            path = os.path.realpath(os.fsdecode(target))
            if path.startswith(prefix):
                relative = path[len(prefix) :].replace(os.sep, "/")
                if relative in tracked:
                    opened.add(relative)
        except Exception:  # an audit hook that raises breaks the caller's open
            pass

    sys.addaudithook(hook)
    config.stash[OPENED] = (Path(directory), opened)


OPENED = pytest.StashKey[tuple[Path, set[str]]]()


def pytest_unconfigure(config: pytest.Config) -> None:
    entry = config.stash.get(OPENED, None)
    if entry is None:
        return
    directory, opened = entry
    directory.mkdir(parents=True, exist_ok=True)
    name = os.environ.get("PYTEST_XDIST_WORKER", "main")
    (directory / f"{name}.txt").write_text("".join(f"{p}\n" for p in sorted(opened)), encoding="utf-8")
