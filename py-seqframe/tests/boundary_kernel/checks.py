"""The checks of the suite (#597).

Each check is a function of a kernel and a path (``None`` lets the kernel choose)
that raises ``BoundaryMismatch`` when the kernel is wrong and returns how many
cases it ran. ``test_kernels.py`` runs all of them on every kernel and path;
``test_mutants.py`` runs the one ``mutants.toml`` names on each faulty kernel.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Sequence
from functools import partial
from itertools import accumulate, product

import pyarrow as pa

from . import scenarios, values
from .adapter import BoundaryMismatch, Kernel, Stream, observe, set_bits, verify
from .reference import Row, Runs, canonical, runs
from .scenarios import Layout, Scenario

FULL = os.environ.get("SEQFRAME_BOUNDARY_SUITE") == "full"
SEED = os.environ.get("SEQFRAME_BOUNDARY_SEED", "597")
SCENARIOS = int(os.environ.get("SEQFRAME_BOUNDARY_SCENARIOS", 20_000 if FULL else 300))
"""Generated scenarios per kernel and path."""
CHUNKS = 10
"""The generated scenarios run in this many tests, so that workers share them."""
LENGTHS = tuple(range(9)) if FULL else tuple(range(7))
"""Sequence lengths of the exhaustive check; length 0 is the empty stream."""

Check = Callable[[Kernel, str | None], int]


def sequences_and_cuts(length: int) -> int:
    """The number of cases the exhaustive check has at ``length``: 839,808 at 8."""
    return 3**length * 2 ** (length - 1) if length else 1


def check_scenario(kernel: Kernel, force: str | None, scenario: Scenario, expected: Runs | None = None) -> int:
    """The kernel's answer for ``scenario`` equals the reference's."""
    result = observe(kernel, scenario.stream(), force)
    verify(runs(scenario.logical()) if expected is None else expected, result)
    return 1


def example(name: str, kernel: Kernel, force: str | None) -> int:
    """A shared example against its hand-written starts, in every layout and at several offsets."""
    case = scenarios.examples()[name]
    size = len(case.rows)
    layouts = scenarios.seams(size)
    if size <= 6:
        layouts += [(sizes,) for sizes in scenarios.cuts(size)]
    expected = Runs(size, case.starts)
    cases = 0
    for layout in dict.fromkeys(layouts):
        for lead, trail in ((0, 0), (0, 9), (1, 1), (7, 9), (64, 0)):
            cases += check_scenario(kernel, force, case.scenario(layout, lead, trail), expected)
    return cases


def exhaustive(length: int, kernel: Kernel, force: str | None) -> int:
    """Every sequence of ``length`` over {NULL, 0, 1}, cut in every way into batches.

    The batches are slices of one array, and a NULL's slot holds 0, 1 or 2."""
    kind = values.KINDS["int64"]
    schema = pa.schema([("k0", kind.type)])
    cuts = [_spans(sizes) for sizes in scenarios.cuts(length)]
    cases = 0
    for sequence in product((None, 0, 1), repeat=length):
        slots = [
            values.parse(kind, f"~{i % 3}" if value is None else str(value)) for i, value in enumerate(sequence)
        ]
        whole = pa.RecordBatch.from_arrays([values.array(kind, slots)], schema=schema)
        parts = {(a, b): whole.slice(a, b - a) for a in range(length) for b in range(a + 1, length + 1)}
        expected = runs([(value,) for value in sequence])
        for spans in cuts:
            stream = Stream(("k0",), (tuple(parts[span] for span in spans),))
            try:
                verify(expected, observe(kernel, stream, force))
            except BoundaryMismatch as error:
                raise BoundaryMismatch(f"{sequence} in batches {spans}: {error}") from None
            cases += 1
    return cases


def _spans(sizes: Sequence[int]) -> list[tuple[int, int]]:
    ends = [sum(sizes[: i + 1]) for i in range(len(sizes))]
    return [(end - size, end) for size, end in zip(sizes, ends)]


def exhaustive_with_empty_batches(kernel: Kernel, force: str | None) -> int:
    """The sequences up to length 4, in every cut, with empty batches and
    partitions around every batch, and with each batch a partition of its own."""
    cases = 0
    for length in range(5):
        for tokens in product(("~", "~1", "0", "1"), repeat=length):
            for sizes in scenarios.cuts(length):
                padded = (0, *(part for size in sizes for part in (size, 0)))
                split: Layout = tuple(part for size in sizes for part in ((0, size), (), (0,)))
                for layout in ((padded,), split):
                    cases += check_scenario(
                        kernel, force, Scenario(("int64",), tuple((token,) for token in tokens), layout)
                    )
    return cases


def widths(kernel: Kernel, force: str | None) -> int:
    """One batch of every length around a vector or word width: no change, a change
    at every row in turn, and a change at all of them, at changing bit offsets."""
    cases = 0
    for size in scenarios.WIDTHS:
        every = range(size)
        patterns = [["0"] * size, [str(i % 2) for i in every]]
        patterns += [["0"] * at + ["1"] * (size - at) for at in range(1, size)]
        for number, tokens in enumerate(patterns):
            for kind, renamed in (("int64", {}), ("bool", {"0": "false", "1": "true"})):
                rows = tuple((renamed.get(token, token),) for token in tokens)
                scenario = Scenario((kind,), rows, ((size,),), lead=number % 9, trail=number % 10)
                cases += check_scenario(kernel, force, scenario)
    return cases


def null_widths(kernel: Kernel, force: str | None) -> int:
    """One NULL at every row of such a batch in turn, over a slot equal to its neighbours'."""
    cases = 0
    for size in scenarios.WIDTHS[: None if FULL else -6]:
        for at in range(size):
            tokens = ["1"] * at + ["~1"] + ["1"] * (size - at - 1)
            scenario = Scenario(("int64",), tuple((token,) for token in tokens), ((size,),), lead=at % 9)
            cases += check_scenario(kernel, force, scenario)
    return cases


def generated(chunk: int, kernel: Kernel, force: str | None) -> int:
    """This chunk's share of the generated scenarios; a failure is minimized and
    printed with the command that replays it."""
    cases = 0
    for number in range(chunk, SCENARIOS, CHUNKS):
        scenario = scenarios.generate(f"{SEED}-{number}")
        try:
            cases += check_scenario(kernel, force, scenario)
        except BoundaryMismatch as error:
            raise counterexample(kernel, force, scenario, f"scenario {SEED}-{number}: {error}") from None
    return cases


def counterexample(kernel: Kernel, force: str | None, scenario: Scenario, found: str) -> BoundaryMismatch:
    """The failure of ``scenario`` as one of the smallest scenario that shows it."""
    reasons = {}

    def fails(candidate: Scenario) -> bool:
        try:
            check_scenario(kernel, force, candidate)
        except BoundaryMismatch as error:
            reasons[candidate] = error
            return True
        return False

    smallest = scenarios.minimize(scenario, fails)
    text = smallest.to_json()
    return BoundaryMismatch(
        f"{found}\nminimized: {reasons[smallest]}\n{text}\nreplay with:\n"
        f"SEQFRAME_BOUNDARY_REPLAY='{text.replace("'", "'\\''")}' "
        "pytest py-seqframe/tests/boundary_kernel/test_kernels.py -k replay"
    )


def invariants(kernel: Kernel, force: str | None) -> int:
    """What must hold between the kernel's own answers, with no expected result.

    The forms of every answer agree. The runs cover the rows without a gap, are
    not empty and cannot be extended.
    Reversing the rows reverses the run lengths; writing every row twice doubles
    them; a composite key starts a run exactly where one of its columns does."""
    cases = 0
    for number in range(SCENARIOS // 5):
        scenario = scenarios.generate(f"{SEED}-invariants-{number}")
        if not scenario.rows:
            continue
        starts = _starts(kernel, force, scenario)
        lengths = _lengths(starts, len(scenario.rows))
        _runs_are_maximal(scenario.logical(), starts, lengths, scenario)

        def require(holds: bool, what: str):
            if not holds:
                raise BoundaryMismatch(f"{what}: {scenario.to_json()}")

        backwards = Scenario(
            scenario.kinds,
            scenario.rows[::-1],
            tuple(sizes[::-1] for sizes in scenario.layout[::-1]),
            scenario.lead,
            scenario.trail,
        )
        require(
            _lengths(_starts(kernel, force, backwards), len(scenario.rows)) == lengths[::-1],
            "reversing the rows does not reverse the runs",
        )
        twice = Scenario(
            scenario.kinds,
            tuple(row for row in scenario.rows for _ in range(2)),
            tuple(tuple(2 * size for size in sizes) for sizes in scenario.layout),
            scenario.lead,
            scenario.trail,
        )
        require(
            _starts(kernel, force, twice) == [2 * start for start in starts],
            "writing every row twice does not double the starts",
        )
        single: set[int] = set()
        for i, kind in enumerate(scenario.kinds):
            rows = tuple((row[i],) for row in scenario.rows)
            single.update(_starts(kernel, force, Scenario((kind,), rows, scenario.layout)))
        require(sorted(single) == starts, "a composite key does not start a run where one of its columns does")
        cases += 1
    return cases


def _starts(kernel: Kernel, force: str | None, scenario: Scenario, stream: Stream | None = None) -> list[int]:
    """The starts the kernel reports, from whichever form it has, once the lengths
    are positive and cover the stream and all its forms say the same."""
    result = observe(kernel, stream or scenario.stream(), force)
    rows = len(scenario.rows)
    if result.lengths is not None and (sum(result.lengths) != rows or min(result.lengths, default=1) <= 0):
        raise BoundaryMismatch(
            f"lengths {list(result.lengths)} are not positive with the sum {rows}: {scenario.to_json()}"
        )
    if result.offsets is not None:
        starts = tuple(result.offsets)
    elif result.bitmap is not None:
        starts = set_bits(result.bitmap, rows)
    else:
        starts = tuple(accumulate(result.lengths or (), initial=0))[:-1]
    try:
        verify(Runs(rows, starts), result)
    except BoundaryMismatch as error:
        raise BoundaryMismatch(f"the kernel's forms disagree: {error}: {scenario.to_json()}") from None
    return list(starts)


def _lengths(starts: Sequence[int], rows: int) -> list[int]:
    return [b - a for a, b in zip(starts, [*starts[1:], rows])]


def _runs_are_maximal(rows: Sequence[Row], starts: Sequence[int], lengths: Sequence[int], scenario) -> None:
    keys = [tuple(canonical(value) for value in row) for row in rows]
    whole = starts[:1] == [0] and sum(lengths) == len(rows) and min(lengths) > 0
    if (
        not whole
        or any(len(set(keys[start : start + length])) != 1 for start, length in zip(starts, lengths))
        or any(keys[start] == keys[start - 1] for start in starts[1:])
    ):
        raise BoundaryMismatch(f"starts {starts} are not maximal runs that cover the rows: {scenario.to_json()}")


def executions_start_fresh(kernel: Kernel, force: str | None) -> int:
    """The same rows a second time: the first row starts a run again, also after an
    execution that ended on an equal key, and after an empty one."""
    one = Scenario(("int64",), (("1",), ("1",)), ((2,),))
    empty = Scenario(("int64",), (), ((0,),))
    for scenario in (one, one, empty, one):
        check_scenario(kernel, force, scenario)
    return 4


def inputs_are_unchanged(kernel: Kernel, force: str | None) -> int:
    """The kernel leaves its input alone, and a run's start is its first row, so the
    row a consumer takes there has the original bits: -0.0 here, and a negative
    NaN with a payload, not the 0.0 and the quiet NaN that stand for them in §18."""
    tokens = ("-0.0", "0.0", "xfff8dead0000beef", "x7ff8000000000000", "~1.0", "~")
    scenario = Scenario(("float64",), tuple((token,) for token in tokens), ((3, 3),), lead=3)
    stream = scenario.stream()
    before = _contents(stream)
    starts = _starts(kernel, force, scenario, stream)
    if _contents(stream) != before:
        raise BoundaryMismatch("the kernel wrote into its input")
    slots = []
    for batch in stream.batches:
        column = batch.column("k0")
        raw = bytes(memoryview(column.buffers()[1]))
        first = column.offset
        slots += [raw[at * 8 : at * 8 + 8][::-1].hex() for at in range(first, first + len(column))]
    taken = [slots[start] for start in starts]
    if taken != ["8000000000000000", "fff8dead0000beef", "3ff0000000000000"]:
        raise BoundaryMismatch(f"the rows at the starts {starts} hold {taken}")
    return 1


def _contents(stream: Stream) -> list[bytes]:
    return [
        buffer.to_pybytes()
        for batch in stream.batches
        for column in batch.columns
        for buffer in column.buffers()
        if buffer is not None
    ]


def regression(text: str, kernel: Kernel, force: str | None) -> int:
    """A counterexample kept from an earlier failure."""
    return check_scenario(kernel, force, Scenario.from_json(text))


CHECKS: dict[str, Check] = {
    **{f"example[{name}]": partial(example, name) for name in scenarios.examples()},
    **{f"exhaustive[{length}]": partial(exhaustive, length) for length in LENGTHS},
    "exhaustive_with_empty_batches": exhaustive_with_empty_batches,
    "widths": widths,
    "null_widths": null_widths,
    **{f"generated[{chunk}]": partial(generated, chunk) for chunk in range(CHUNKS)},
    "invariants": invariants,
    "executions_start_fresh": executions_start_fresh,
    "inputs_are_unchanged": inputs_are_unchanged,
}
