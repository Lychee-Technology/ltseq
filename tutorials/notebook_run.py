"""Execute a tutorial notebook for ``conftest.py`` (#319).

Every code cell with source must run, and none may raise. nbclient's own
defaults would let notebook metadata excuse a cell: it skips a cell tagged
``skip-execution`` and lets one tagged ``raises-exception`` raise and go on.
``execute`` refuses both, so a tagged cell fails the check like any other.
"""

from __future__ import annotations

from nbclient import NotebookClient
from nbclient.exceptions import CellExecutionError, CellTimeoutError

from notebook_check import not_run

CELL_TIMEOUT = 300  # seconds, nbmake's default


class NotebookRunFailed(Exception):
    """A code cell raised, timed out or did not run."""


def execute(nb, cwd: str) -> None:
    """Execute every code cell of ``nb`` in ``cwd``, filling in its outputs.

    ``force_raise_errors`` stops the run at the first error, a cell tagged
    ``raises-exception`` included, and ``not_run`` then catches a cell
    nbclient skipped, as it skips one tagged ``skip-execution``. Outputs and
    execution counts are cleared first, so nothing committed in the notebook
    passes for a run.
    """
    for cell in nb.cells:
        if cell.cell_type == "code":
            cell.outputs = []
            cell.execution_count = None
    client = NotebookClient(
        nb, timeout=CELL_TIMEOUT, force_raise_errors=True, resources={"metadata": {"path": cwd}}
    )
    try:
        client.execute()
    except (CellExecutionError, CellTimeoutError) as err:
        raise NotebookRunFailed(f"a cell failed to execute\n{err}") from None
    skipped = not_run(nb.cells)
    if skipped:
        raise NotebookRunFailed(
            f"code cell(s) {skipped} did not run to completion (cell indices count from 0)"
        )
