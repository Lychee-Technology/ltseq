"""Statistics shared by the cross-version comparison and the #395 pilot. Standard library only."""

from __future__ import annotations

import math
import statistics
from collections.abc import Sequence
from typing import Any, TypeIs


def is_positive_number(value: object) -> TypeIs[int | float]:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    )


def percentile(values: Sequence[float], fraction: float) -> float | None:
    """The linearly interpolated percentile, or ``None`` without values."""
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    rank = (len(ordered) - 1) * fraction
    lower, upper = math.floor(rank), math.ceil(rank)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (rank - lower)


def ratio(candidate: object, baseline: object) -> float | None:
    """``candidate / baseline``, or ``None`` unless both are positive numbers."""
    if not is_positive_number(candidate) or not is_positive_number(baseline):
        return None
    return candidate / baseline


def summarize(values: Sequence[float | None]) -> dict[str, Any] | None:
    """Median and dispersion of the samples that exist; ``None`` when there are none."""
    present = [float(v) for v in values if v is not None]
    if not present:
        return None
    median = statistics.median(present)
    return {
        "n": len(present),
        "median": median,
        "min": min(present),
        "max": max(present),
        "p25": percentile(present, 0.25),
        "p75": percentile(present, 0.75),
        "mad": statistics.median(abs(v - median) for v in present),
    }
