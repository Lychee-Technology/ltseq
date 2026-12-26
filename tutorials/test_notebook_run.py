"""Executing a notebook (``notebook_run.py``, #319, R1-F3).

These run a small notebook in a Python kernel, without the SeqFrame extension:
no cell tag may excuse a code cell from running or from raising.
"""

import nbformat
import pytest

from notebook_run import NotebookRunFailed, execute


def notebook(*cells):
    nb = nbformat.v4.new_notebook()
    nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
    nb.cells = list(cells)
    return nb


def cell(source, *tags):
    c = nbformat.v4.new_code_cell(source)
    if tags:
        c.metadata["tags"] = list(tags)
    return c


def test_cells_run_and_print(tmp_path):
    nb = notebook(cell("print(1)"), cell(""))
    execute(nb, str(tmp_path))
    assert nb.cells[0].execution_count == 1
    assert nb.cells[0].outputs[0]["text"] == "1\n"


def test_a_cell_tagged_skip_execution_fails(tmp_path):
    nb = notebook(cell("print(1)"), cell("raise ValueError('skipped')", "skip-execution"))
    with pytest.raises(NotebookRunFailed, match=r"\[1\] did not run"):
        execute(nb, str(tmp_path))


def test_a_committed_execution_count_does_not_pass_for_a_run(tmp_path):
    skipped = cell("x = 1", "skip-execution")
    skipped.execution_count = 7
    with pytest.raises(NotebookRunFailed, match="did not run"):
        execute(notebook(skipped), str(tmp_path))


def test_a_cell_tagged_raises_exception_fails(tmp_path):
    nb = notebook(cell("raise ValueError('bad')", "raises-exception"), cell("print(1)"))
    with pytest.raises(NotebookRunFailed, match="ValueError"):
        execute(nb, str(tmp_path))
