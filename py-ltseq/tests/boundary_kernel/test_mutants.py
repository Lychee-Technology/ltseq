"""The suite rejects every faulty kernel of ``mutants.toml`` (#597)."""

from __future__ import annotations

import inspect
import re
import tomllib
from pathlib import Path

import pytest

from . import doubles, scenarios
from .adapter import BoundaryMismatch
from .checks import CHECKS, SEED, check_scenario, counterexample
from .doubles import DoubleKernel
from .scenarios import Scenario

MUTANTS = tomllib.loads(Path(__file__).with_name("mutants.toml").read_text())["mutant"]
CASES = [
    pytest.param(mutant, path, id=f"{mutant['fault']}-{path}") for mutant in MUTANTS for path in mutant["paths"]
]
SEARCH = 1_500
"""Generated scenarios a mutant may survive before the generator counts as blind to it."""


@pytest.mark.parametrize("mutant, path", CASES)
def test_the_recorded_check_kills_the_mutant(mutant, path):
    check = CHECKS[mutant["killed_by"]]
    with pytest.raises(BoundaryMismatch):
        check(DoubleKernel({mutant["fault"]}), path)


@pytest.mark.parametrize("mutant, path", [case for case in CASES if case.values[0].get("random", True)])
def test_generated_scenarios_find_the_mutant(mutant, path):
    """A minimized counterexample comes with it, which fails on the mutant and not
    on the correct kernel, and at which no single simplification still fails."""
    for number in range(SEARCH):
        scenario = scenarios.generate(f"{SEED}-mutants-{number}")
        if _fails(mutant["fault"], path, scenario):
            break
    else:
        pytest.fail(f"no counterexample in {SEARCH} scenarios")
    error = counterexample(DoubleKernel({mutant["fault"]}), path, scenario, "found")
    (text,) = re.findall(r"^\{.*\}$", str(error), re.MULTILINE)
    smallest = Scenario.from_json(text)
    assert _fails(mutant["fault"], path, smallest)
    assert not _fails(None, path, smallest)
    assert not [simpler for simpler in scenarios.simpler(smallest) if _fails(mutant["fault"], path, simpler)]
    # The wide path needs a whole step before it can lose a lane of one.
    assert len(smallest.rows) <= (doubles.LANES + 2 if path == "wide" else 3), text
    assert f"LTSEQ_BOUNDARY_REPLAY='{text}'" in str(error)


def _fails(fault: str | None, path: str, scenario: Scenario) -> bool:
    try:
        check_scenario(DoubleKernel({fault} if fault else ()), path, scenario)
    except BoundaryMismatch:
        return True
    return False


def test_the_record_lists_every_fault_once():
    switches = set(re.findall(r'"(\w+)" (?:not )?in (?:self\.)?faults', inspect.getsource(doubles)))
    recorded = [mutant["fault"] for mutant in MUTANTS]
    assert sorted(recorded) == sorted(switches)
