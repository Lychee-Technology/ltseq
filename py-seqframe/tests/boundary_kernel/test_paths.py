"""A forced path is believed on evidence only (#597).

The fakes of ``FakePathKernel`` return the right starts, so no comparison of
results can tell them from an honest kernel, and none needs vector hardware.
"""

from __future__ import annotations

import pytest

from .adapter import PathEvidenceError, PathInfo, UnsupportedPath, observe, verify
from .doubles import LANES, DoubleKernel, FakePathKernel
from .reference import runs
from .scenarios import Scenario

SCENARIO = Scenario(("int64",), tuple((str(i // 3 % 2),) for i in range(40)), ((17, 0, 23),))


@pytest.mark.parametrize(
    "lie, why",
    [
        ("silent_fallback", "its dispatcher chose another path"),
        ("echoed_name", "batch 0: 16 rows went to 'scalar', more than the 0 it may take"),
        ("no_evidence", "it reports the work of 0 of 3 batches"),
        ("partial_evidence", "batch 0: its loops decided 1 of 16 rows"),
    ],
)
def test_a_fake_forced_path_is_refused(lie, why):
    kernel = FakePathKernel(lie)
    verify(runs(SCENARIO.logical()), kernel.run(SCENARIO.stream(), "wide"))
    with pytest.raises(PathEvidenceError, match=why):
        observe(kernel, SCENARIO.stream(), "wide")


def test_the_tails_of_other_batches_do_not_pay_for_a_whole_step():
    """The one whole step of the stream runs on ``scalar``. The other batches leave
    14 rows that ``scalar`` might have taken, so a sum over the stream hides it."""
    scenario = Scenario(("int64",), tuple((str(i // 3 % 2),) for i in range(25)), ((9, 8, 8),))
    kernel = FakePathKernel("one_step_batches")
    result = kernel.run(scenario.stream(), "wide")
    verify(runs(scenario.logical()), result)
    assert result.path == "wide"
    assert result.work == [{"scalar": 8, "wide": 0}, {"scalar": 0, "wide": 7}, {"scalar": 0, "wide": 7}]
    with pytest.raises(PathEvidenceError, match="batch 0: 8 rows went to 'scalar', more than the 0"):
        observe(kernel, scenario.stream(), "wide")
    observe(DoubleKernel(), scenario.stream(), "wide")


def test_an_unsupported_path_that_runs_is_refused():
    with pytest.raises(PathEvidenceError, match="reports as unsupported"):
        observe(FakePathKernel("runs_unsupported"), SCENARIO.stream(), "absent")


def test_an_unsupported_path_is_reported():
    with pytest.raises(UnsupportedPath, match="hardware no machine has"):
        observe(DoubleKernel(), SCENARIO.stream(), "absent")


def test_an_unknown_path_is_an_error():
    with pytest.raises(ValueError, match="has no path 'wdie'"):
        observe(DoubleKernel(), SCENARIO.stream(), "wdie")


@pytest.mark.parametrize("force", ["scalar", "wide"])
def test_an_honest_forced_path_is_believed(force):
    result = observe(DoubleKernel(), SCENARIO.stream(), force)
    assert result.path == force
    assert [work[force] for work in result.work] == [16, 0, 22]


@pytest.mark.parametrize("layout", [(17, 0, 23), (16,), (9, 8, 8), (1, 2, 8)])
def test_a_remainder_may_take_the_tail_and_no_more(layout):
    """A kernel whose vector loop leaves its tails to ``scalar`` passes; one row more
    in any one batch does not."""

    class TailToScalar(DoubleKernel):
        extra = None

        def run(self, stream, force=None):
            result = super().run(stream, force)
            work = []
            for number, batch in enumerate(stream.batches):
                rows = max(batch.num_rows - 1, 0)
                scalar = rows % LANES + (number == self.extra)
                work.append({"wide": rows - scalar, "scalar": scalar})
            return type(result)(result.bitmap, path=result.path, work=work)

    kernel = TailToScalar()
    scenario = Scenario(("int64",), tuple((str(i // 3 % 2),) for i in range(sum(layout))), (layout,))
    assert verify(runs(scenario.logical()), observe(kernel, scenario.stream(), "wide")) == ("bitmap",)
    for number, size in enumerate(layout):
        if size > LANES:
            kernel.extra = number
            with pytest.raises(PathEvidenceError, match=f"batch {number}: .* more than the"):
                observe(kernel, scenario.stream(), "wide")
