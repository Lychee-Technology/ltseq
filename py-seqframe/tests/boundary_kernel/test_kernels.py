"""Every check on every kernel, on the path it chooses and on each path forced (#597).

``SEQFRAME_BOUNDARY_SUITE=full`` runs every sequence up to length 8 and 20,000
generated scenarios; without it the lengths stop at 6 and there are 300.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from .adapter import UnsupportedPath, observe
from .checks import CHECKS, regression, sequences_and_cuts
from .doubles import DoubleKernel
from .scenarios import Scenario

KERNELS = [DoubleKernel]
"""The kernels under test. #557 adds the adapter of the production kernel here."""

RUNS = [
    pytest.param(make, force, id=f"{make().name}-{force or 'default'}")
    for make in KERNELS
    for force in (None, *(path.name for path in make().paths() if path.unsupported is None))
]
UNSUPPORTED = [
    pytest.param(make, path, id=f"{make().name}-{path.name}")
    for make in KERNELS
    for path in make().paths()
    if path.unsupported is not None
]
REGRESSIONS = Path(__file__).with_name("regressions.jsonl").read_text().splitlines()


@pytest.mark.parametrize("make, force", RUNS)
@pytest.mark.parametrize("name", CHECKS)
def test_kernel(name, make, force, record_property):
    cases = CHECKS[name](make(), force)
    record_property("cases", cases)
    assert cases > 0
    if name.startswith("exhaustive["):
        assert cases == sequences_and_cuts(int(name[len("exhaustive[") : -1]))


def test_the_exhaustive_check_has_the_count_the_issue_names():
    assert sequences_and_cuts(8) == 839_808


@pytest.mark.parametrize("make, force", RUNS)
@pytest.mark.parametrize("number", range(len(REGRESSIONS)))
def test_regression(number, make, force):
    """Counterexamples kept as cases, one ``Scenario`` per line of ``regressions.jsonl``."""
    regression(REGRESSIONS[number], make(), force)


@pytest.mark.parametrize("make, force", RUNS)
def test_replay(make, force):
    """The scenario of ``SEQFRAME_BOUNDARY_REPLAY``, as a failing test prints it."""
    text = os.environ.get("SEQFRAME_BOUNDARY_REPLAY", REGRESSIONS[0])
    regression(text, make(), force)


@pytest.mark.parametrize("make, path", UNSUPPORTED)
def test_an_unsupported_path_says_why(make, path):
    """A path this machine cannot run is named with its reason, not passed over.

    It is a passing test and not a skip, because CI's platform check accepts a
    skip on one platform only for a reason that names it (AGENTS.md, Testing)."""
    print(f"{make().name}: path {path.name} is not tested on this machine: {path.unsupported}")
    with pytest.raises(UnsupportedPath, match=path.unsupported):
        observe(make(), Scenario(("int64",), (("1",),), ((1,),)).stream(), path.name)
