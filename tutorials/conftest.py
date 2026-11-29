"""Run the tutorial notebooks as tests and check their expected output (#319).

``pytest tutorials/`` collects every notebook in ``tutorials/en`` and
``tutorials/cn`` as one test. The test executes the notebook once, in a
fresh temporary directory, and fails when a cell raises or when a code cell
prints something other than its expected-output block
(``notebook_check.py`` describes the blocks and the ``<!-- varies: -->``
marker). It replaces ``pytest --nbmake``, which only executed the cells.

Each notebook runs in a directory of its own because the notebooks write
their data files into the working directory: two runs sharing one would
overwrite each other's files, and a run in ``tutorials/<lang>`` would leave
them in the checkout.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import nbformat
import pytest
from nbclient import NotebookClient
from nbclient.exceptions import CellExecutionError, CellTimeoutError

from notebook_check import NotebookFormatError, expectations, mismatches

HERE = Path(__file__).parent
LANGS = ("en", "cn")
CELL_TIMEOUT = 300  # seconds, nbmake's default


def pytest_collect_file(file_path: Path, parent):
    if file_path.suffix == ".ipynb" and file_path.parent.name in LANGS and file_path.parent.parent == HERE:
        return NotebookFile.from_parent(parent, path=file_path)
    return None


class NotebookFile(pytest.File):
    def collect(self):
        yield NotebookItem.from_parent(self, name="run")


class NotebookCheckFailed(Exception):
    pass


class NotebookItem(pytest.Item):
    @property
    def label(self) -> str:
        return f"{self.path.parent.name}/{self.path.name}"

    def runtest(self):
        nb = nbformat.read(self.path, as_version=4)
        try:
            expected = expectations(nb.cells)
        except NotebookFormatError as err:
            raise NotebookCheckFailed(f"{self.label}: {err}") from None

        for cell in nb.cells:
            if cell.cell_type == "code":
                cell.outputs = []
        with tempfile.TemporaryDirectory(prefix="ltseq-tutorial-") as cwd:
            client = NotebookClient(nb, timeout=CELL_TIMEOUT, resources={"metadata": {"path": cwd}})
            try:
                client.execute()
            except (CellExecutionError, CellTimeoutError) as err:
                raise NotebookCheckFailed(f"{self.label}: a cell failed to execute\n{err}") from None

        found = mismatches(nb.cells, expected)
        if found:
            report = "\n\n".join(str(m) for m in found)
            raise NotebookCheckFailed(
                f"{self.label}: {len(found)} code cell(s) print something other than their "
                f"expected-output block (cell indices count from 0)\n\n{report}"
            )

    def repr_failure(self, excinfo, style=None):
        if isinstance(excinfo.value, NotebookCheckFailed):
            return str(excinfo.value)
        return super().repr_failure(excinfo, style=style)

    def reportinfo(self):
        return self.path, None, self.label
