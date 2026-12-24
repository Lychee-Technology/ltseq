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
        ("echoed_name", "40 rows went to 'scalar', more than the 8 it may take"),
        ("no_evidence", "its loops decided 0 of 40 rows"),
        ("partial_evidence", "its loops decided 1 of 40 rows"),
    ],
)
def test_a_fake_forced_path_is_refused(lie, why):
    kernel = FakePathKernel(lie)
    verify(runs(SCENARIO.logical()), kernel.run(SCENARIO.stream(), "wide"))
    with pytest.raises(PathEvidenceError, match=why):
        observe(kernel, SCENARIO.stream(), "wide")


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
    assert result.work[force] >= 38


def test_a_remainder_may_take_the_tail_and_no_more():
    """A kernel whose vector loop leaves its tail to ``scalar`` passes; one row more does not."""

    class TailToScalar(DoubleKernel):
        moved = 0

        def paths(self):
            return (PathInfo("wide", lanes=LANES, remainder="scalar"), PathInfo("scalar"))

        def run(self, stream, force=None):
            result = super().run(stream, force)
            tails = sum((batch.num_rows - 1) % LANES for batch in stream.batches if batch.num_rows)
            work = {
                "wide": result.work["wide"] - tails - self.moved,
                "scalar": result.work["scalar"] + tails + self.moved,
            }
            return type(result)(result.bitmap, path=result.path, work=work)

    kernel = TailToScalar()
    assert verify(runs(SCENARIO.logical()), observe(kernel, SCENARIO.stream(), "wide")) == ("bitmap",)
    kernel.moved = 1
    with pytest.raises(PathEvidenceError, match="more than the"):
        observe(kernel, SCENARIO.stream(), "wide")
