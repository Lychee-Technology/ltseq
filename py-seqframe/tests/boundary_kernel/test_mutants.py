"""The suite rejects every faulty kernel of ``mutants.toml`` (#597)."""

from __future__ import annotations

import inspect
import re
import tomllib
from dataclasses import replace
from pathlib import Path

import pytest

from . import doubles, scenarios
from .adapter import BoundaryMismatch
from .checks import CHECKS, SEED, check_scenario, counterexample, invariants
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
    assert f"SEQFRAME_BOUNDARY_REPLAY='{text}'" in str(error)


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


class Reporter(DoubleKernel):
    """A kernel that finds the right runs and returns ``report`` of its answer, in
    its execution number ``at`` or, when that is ``None``, in all of them."""

    def __init__(self, report, at: int | None = None):
        super().__init__()
        self.report, self.at, self.executions = report, at, 0

    def run(self, stream, force=None):
        result = super().run(stream, force)
        lengths_only = replace(result, bitmap=None, offsets=None, count=None)
        now = self.at in (None, self.executions)
        self.executions += 1
        return self.report(result) if now else lengths_only


def _lengths_only(change):
    return lambda result: replace(
        result, bitmap=None, offsets=None, count=None, lengths=change(list(result.lengths))
    )


def test_the_invariants_accept_a_kernel_with_lengths_only():
    assert invariants(Reporter(_lengths_only(lambda lengths: lengths)), None) > 0


@pytest.mark.parametrize("at", [None, 0, 1, 2, 3], ids=["all", "rows", "reversed", "doubled", "one_column"])
@pytest.mark.parametrize(
    "report",
    [
        pytest.param(_lengths_only(lambda lengths: [*lengths[:-1], 0]), id="last_length_zero"),
        pytest.param(_lengths_only(lambda lengths: lengths[:-1]), id="last_length_missing"),
        pytest.param(_lengths_only(lambda lengths: [*lengths[:-1], lengths[-1] + 1]), id="last_length_too_long"),
        pytest.param(_lengths_only(lambda lengths: [*lengths, 0]), id="empty_run_added"),
        pytest.param(_lengths_only(lambda lengths: [*lengths, 1, -1]), id="negative_length"),
        pytest.param(lambda result: replace(result, lengths=[*result.lengths[:-1], 0]), id="offsets_disagree"),
        pytest.param(lambda result: replace(result, bitmap=bytes(len(result.bitmap))), id="bitmap_disagrees"),
        pytest.param(lambda result: replace(result, count=result.count + 1), id="count_disagrees"),
    ],
)
def test_the_invariants_reject_a_malformed_answer(report, at):
    """Without a reference: on the generated rows and on each input made from them."""
    with pytest.raises(BoundaryMismatch, match="are not positive with the sum|forms disagree"):
        invariants(Reporter(report, at), None)
