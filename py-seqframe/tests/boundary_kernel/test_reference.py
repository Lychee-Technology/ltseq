"""The suite's own parts: the hand-written examples, the reference and the fixtures (#597).

The reference is held to answers written by hand, so that it is not its own
judge. Runs, global groups and order violations are three different things here,
and the eligibility cases are the ones #557's consumers must refuse: a run may
stand for a group only where the declared order proves it (#372, #508, #560, #561).
"""

from __future__ import annotations

import math

import pyarrow as pa
import pytest

from . import reference, scenarios, values
from .adapter import BoundaryMismatch, Observation, observe, verify
from .doubles import DoubleKernel
from .reference import Runs, SortKey, canonical
from .scenarios import Scenario

EXAMPLES = scenarios.examples()
ELIGIBILITY = [example for example in EXAMPLES.values() if example.contiguous is not None]
DECLARED = [example for example in EXAMPLES.values() if example.violations is not None]


def named(cases):
    return pytest.mark.parametrize("example", cases, ids=[example.name for example in cases])


@named(list(EXAMPLES.values()))
def test_the_reference_gives_the_hand_written_answers(example):
    rows = example.scenario().logical()
    found = reference.runs(rows)
    assert found.starts == example.starts
    assert reference.groups(rows) == list(
        example.groups or (tuple(range(a, a + n)) for a, n in zip(found.starts, found.lengths))
    )


def test_runs_have_positions_lengths_and_a_mask():
    found = Runs(5, (0, 2, 3))
    assert found.lengths == (2, 1, 2)
    assert found.mask == (True, False, True, True, False)
    assert found.count == 3
    assert (Runs(0, ()).lengths, Runs(0, ()).mask, Runs(0, ()).count) == ((), (), 0)


@named(ELIGIBILITY)
def test_only_the_leading_sort_keys_prove_a_group_contiguous(example):
    assert reference.proves_contiguity(example.sort or (), example.group_by) == example.contiguous
    if example.contiguous:
        assert example.violations == ()
        assert example.groups is None, "every run is a whole group"


def test_there_are_refusals_whose_runs_are_not_groups():
    """The cases that make a consumer wrong when it takes runs for groups."""
    wrong = {example.name for example in ELIGIBILITY if not example.contiguous and example.groups}
    assert wrong == {"secondary_key_alone", "first_and_third_key"}
    for name in wrong:
        example = EXAMPLES[name]
        assert example.violations == (), "the rows do satisfy the declared order"
        assert len(example.starts) > len(example.groups)


@pytest.mark.parametrize("partitions", [1, 2, 4])
def test_partition_local_runs_are_not_the_streams_runs(partitions):
    """One run over every partition: each partition on its own finds one, the stream has one."""
    scenario = Scenario(("int64",), (("7",),) * 8, tuple((8 // partitions,) for _ in range(partitions)))
    stream = scenario.stream()
    alone = [type(stream)(stream.keys, (partition,)) for partition in stream.partitions]
    assert sum(observe(DoubleKernel(), part).count for part in alone) == partitions
    assert observe(DoubleKernel(), stream).count == 1


@named(DECLARED)
def test_violations_are_not_boundaries(example):
    """The violations are the hand-written ones, each is also a start, and the starts
    do not depend on the declaration."""
    assert reference.violations(example.all_columns(), example.sort) == example.violations
    if example.group_by == tuple(range(len(example.kinds))):
        assert set(example.violations) <= set(example.starts)


@named([example for example in DECLARED if example.violations])
def test_a_check_mode_decides_what_is_raised_and_never_where_runs_start(example):
    """§9.5 over rows in memory: ``full`` and ``stats`` raise at the later row of the
    first violating pair, ``none`` raises nothing. A kernel has no say in it: it
    reports the same starts, among them the violating row, and raises nothing."""
    first = example.violations[0]
    assert reference.reported_violation("full", example.violations) == first
    assert reference.reported_violation("stats", example.violations) == first
    assert reference.reported_violation("none", example.violations) is None
    assert reference.reported_violation("full", ()) is None
    result = observe(DoubleKernel(), example.scenario().stream())
    assert tuple(result.offsets) == example.starts


def test_order_places_nulls_and_nan_by_hand():
    nan, inf = math.nan, math.inf
    ascending = [(-inf,), (-0.0,), (0.0,), (inf,), (nan,), (None,)]
    assert reference.violations(ascending, [SortKey(0)]) == ()
    assert reference.violations(ascending[::-1], [SortKey(0, descending=True, nulls_last=False)]) == ()
    assert reference.violations(ascending[::-1], [SortKey(0)]) == (1, 2, 3, 5)
    with pytest.raises(ValueError):
        reference.reported_violation("some", ())


@pytest.mark.parametrize("kind", values.KINDS.values(), ids=values.KINDS)
def test_arrays_hold_the_logical_values_and_the_slots(kind):
    """pyarrow reads back the values the reference is given, and the bytes under a
    NULL are the ones the token names."""
    tokens = [token for token in kind.palette for _ in range(2)]
    column = [values.parse(kind, token) for token in tokens]
    for lead, trail, rotation in ((0, 0, 0), (1, 9, 1), (63, 1, 5)):
        array = values.array(kind, column, lead=lead, trail=trail, rotation=rotation)
        array.validate(full=True)
        assert (array.type, len(array)) == (kind.type, len(column))
        assert array.offset == lead or pa.types.is_dictionary(kind.type)
        assert [canonical(_logical(item)) for item in array] == [canonical(value.logical) for value in column]
        if kind.name in ("int64", "float64", "timestamp_ns", "decimal128"):
            width = kind.type.byte_width
            raw = bytes(memoryview(array.buffers()[1]))
            slots = [raw[at * width : (at + 1) * width] for at in range(lead, lead + len(column))]
            assert slots == [value.raw for value in column]


def _logical(item: pa.Scalar):
    """A scalar as the reference's kind of value: ticks and unscaled integers, not Python dates."""
    if isinstance(item, pa.DictionaryScalar):
        return _logical(item.value)
    if not item.is_valid:
        return None
    if pa.types.is_temporal(item.type) or pa.types.is_decimal(item.type):
        return item.value if pa.types.is_temporal(item.type) else int(item.as_py())
    return item.as_py()


def test_a_value_has_another_dictionary_index_in_another_batch():
    scenario = Scenario(("dict_utf8",), (('"a"',), ('"b"',)) * 2, ((2, 2),))
    first, second = (batch.column("k0") for batch in scenario.stream().batches)
    assert first.to_pylist() == second.to_pylist() == ["a", "b"]
    assert first.indices.to_pylist() != second.indices.to_pylist()


def test_surrounding_slots_would_be_boundaries():
    """What a read past either end of a batch finds differs from the batch's own rows."""
    for kind in values.KINDS.values():
        for token in kind.palette:
            value = values.parse(kind, token)
            around = values.junk(kind, value, 3)
            keys = [canonical(item.logical) for item in (value, *around)]
            assert all(a != b for a, b in zip(keys, keys[1:])), (kind.name, token)


def test_cuts_are_all_of_them():
    for rows in range(9):
        found = list(scenarios.cuts(rows))
        assert len(set(found)) == len(found) == (2 ** (rows - 1) if rows else 1)
        assert all(sum(sizes) == rows and 0 not in sizes for sizes in found)


def test_generated_scenarios_repeat_and_cover_the_shapes():
    first = [scenarios.generate(f"597-{i}") for i in range(300)]
    assert first == [scenarios.generate(f"597-{i}") for i in range(300)]
    assert all(Scenario.from_json(scenario.to_json()) == scenario for scenario in first)
    assert {kind for scenario in first for kind in scenario.kinds} == set(values.KINDS)
    assert {len(scenario.kinds) for scenario in first} == {1, 2, 3}
    assert any(not scenario.rows for scenario in first)
    assert any(len(scenario.rows) > 1000 for scenario in first)
    assert any(len(scenario.layout) > 1 and 0 in sum(scenario.layout, ()) for scenario in first)


@pytest.mark.parametrize(
    "wrong",
    [
        Observation(bitmap=b"\x05"),
        Observation(bitmap=b""),
        Observation(offsets=[0, 2]),
        Observation(offsets=[0, 3, 2]),
        Observation(lengths=[2, 1, 1]),
        Observation(bitmap=b"\x0d", count=2),
        Observation(count=3),
    ],
    ids=lambda wrong: str({k: v for k, v in vars(wrong).items() if v}),
)
def test_every_returned_form_is_compared(wrong):
    with pytest.raises(BoundaryMismatch):
        verify(Runs(5, (0, 2, 3)), wrong)


def test_bits_past_the_last_row_carry_no_meaning():
    assert verify(Runs(5, (0, 2, 3)), Observation(bitmap=b"\xed")) == ("bitmap",)
