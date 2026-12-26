"""Refuse a test whose node ID is too long to print (#456).

pytest builds a parametrized test's ID from its values, in full, and
`pytest -v` prints that ID on a line of its own. #447 parametrized a test
with a 10 MB `bytes` value and no `ids=`, and the GitHub Actions runner
stopped responding while it processed the 10-million-character line: the
job ran until GitHub's 6-hour limit, no per-test timeout could fire (the
test had finished, and pytest was printing its result), and no log was
kept. Locally the same run passed. (From pytest 9.2 an auto-generated ID
no longer holds a str or bytes value longer than 100 characters, but an ID
from `ids=`, an ID function or the lock's pytest 9.1 still can.)

So a module or class that collects a test whose node ID is longer than
`MAX_NODE_ID` fails to collect instead, with the error reported under the
collector's own short ID and the long ID cut down to `SHOWN` characters.
None of that collector's tests runs, so no report line prints a long ID,
and the run fails: run serially, the collection error stops the session;
under pytest-xdist the other modules still run. The fix is an `ids=`
argument, or an ID function, for the parametrization.

`conftest.py` imports the hook, so it applies to every test under
`py-seqframe/tests`.
"""

from __future__ import annotations

from collections.abc import Generator, Sequence

import pytest

# Far above any ID the suite builds today (the longest is 207 characters),
# and far below the 10 million that stopped the runner.
MAX_NODE_ID = 4096
SHOWN = 200


def overlong(items: Sequence[object]) -> list[pytest.Item]:
    """The collected tests among ``items`` whose node ID is longer than MAX_NODE_ID."""
    return [item for item in items if isinstance(item, pytest.Item) and len(item.nodeid) > MAX_NODE_ID]


def describe(items: list[pytest.Item]) -> str:
    lines = [
        f"node ID longer than {MAX_NODE_ID} characters, which `pytest -v` would print "
        "in full (#456); give the parametrization `ids=`:"
    ]
    for item in items:
        lines.append(f"  {item.nodeid[:SHOWN]}... ({len(item.nodeid)} characters)")
    return "\n".join(lines)


@pytest.hookimpl(wrapper=True)
def pytest_make_collect_report(collector: pytest.Collector) -> Generator[None, pytest.CollectReport, pytest.CollectReport]:
    report = yield
    if report.passed:
        long = overlong(report.result)
        if long:
            report.outcome = "failed"
            report.longrepr = describe(long)
            report.result = []
    return report
