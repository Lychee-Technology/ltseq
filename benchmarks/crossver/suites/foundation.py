"""The foundation suite (#599): one workload per execution shape the harness must handle.

It exists to exercise the harness and to give a first comparison of two
builds, not to cover LTSeq's operators; BENCH-02 to BENCH-05 add those as
suites of their own. Any edit to this file changes the suite's digest, and
runs of different digests are not compared.
"""

from __future__ import annotations

from typing import Any

from crossver.api import SCALAR, Adapter, Dataset, Suite, Workload

SESSION_GAP = 1800


# --- Data ---------------------------------------------------------------------


def events(dataset: Dataset) -> Any:
    """An event log sorted by ``id``, by ``ts`` and by ``user`` at once."""
    import numpy as np
    import pyarrow as pa

    rng = np.random.default_rng(dataset.seed)
    n = dataset.rows
    gaps = np.where(rng.integers(0, 50, n) == 0, rng.integers(1801, 86_400, n), rng.integers(1, 1801, n))
    return pa.table(
        {
            "id": pa.array(np.arange(n, dtype=np.int64)),
            "user": pa.array(np.sort(rng.integers(0, max(n // 50, 1), n)).astype(np.int64)),
            "ts": pa.array(1_700_000_000 + np.cumsum(gaps, dtype=np.int64)),
            "value": pa.array(rng.integers(1, 1001, n).astype(np.int64)),
            "category": pa.array(np.array(["A", "B", "C", "D", "E"], dtype=object)[rng.integers(0, 5, n)], pa.string()),
            "amount": pa.array(rng.integers(0, 1_000_000, n) / 100),
        }
    )


EVENT_SCHEMA = (
    ("id", "int64"),
    ("user", "int64"),
    ("ts", "int64"),
    ("value", "int64"),
    ("category", "string"),
    ("amount", "double"),
)


def _events(dataset_id: str, rows: int, row_group_rows: int, *, sha256: str, content_sha256: str) -> Dataset:
    return Dataset(
        id=dataset_id,
        generator_version=1,
        seed=599,
        rows=rows,
        schema=EVENT_SCHEMA,
        row_group_rows=row_group_rows,
        compression="snappy",
        writer="pyarrow 26.0.1",
        sha256=sha256,
        content_sha256=content_sha256,
        generate=events,
    )


# --- Adapters -----------------------------------------------------------------


def scan(ltseq: Any, path: str) -> Any:
    return ltseq.LTSeq.read_parquet(path)


def scan_by_id(ltseq: Any, path: str) -> Any:
    return scan(ltseq, path).assume_sorted("id")


def scan_by_session(ltseq: Any, path: str) -> Any:
    return scan(ltseq, path).assume_sorted("user", "ts")


def tail_from_count(t: Any) -> Any:
    ordered = t.sort("value", "id")
    return ordered.slice(max(len(ordered) - 5, 0), 5)


def pattern_count(t: Any) -> Any:
    return lambda: t.search_pattern_count(
        lambda r: r.category == "A", lambda r: r.category == "B", lambda r: r.category == "C", partition_by="user"
    )


def matches_without_an_order(ltseq: Any) -> bool:
    """Whether ``search_pattern_count`` runs on a table that declares no order (it raises since #573)."""
    t = ltseq.LTSeq.from_dict({"user": [1, 1, 1], "category": ["A", "B", "C"]})
    try:
        pattern_count(t)()
    except ltseq.SortRequiredError:
        return False
    return True


# --- Independent answers ------------------------------------------------------


def expect_filter(t: Any) -> Any:
    import pyarrow.compute as pc

    return t.filter(pc.greater(t["value"], 500)).select(["id", "value"])


def expect_lag(t: Any) -> Any:
    import pyarrow as pa

    value = t["value"].combine_chunks()
    return pa.table({"id": t["id"], "previous": pa.concat_arrays([pa.nulls(1, pa.int64()), value[:-1]])})


def expect_sums(t: Any) -> Any:
    import numpy as np
    import pyarrow as pa

    category = np.asarray(t["category"].to_pylist())
    value, amount = t["value"].to_numpy(), t["amount"].to_numpy()
    names = sorted(set(category))
    return pa.table(
        {
            "category": pa.array(names, pa.string()),
            "total": pa.array([int(value[category == c].sum()) for c in names], pa.int64()),
            "rows": pa.array([int((category == c).sum()) for c in names], pa.int64()),
            "amount": pa.array([float(amount[category == c].sum()) for c in names], pa.float64()),
        }
    )


def expect_last_five(t: Any) -> Any:
    import numpy as np

    order = np.lexsort((t["id"].to_numpy(), t["value"].to_numpy()))
    return t.select(["id", "value"]).take(order[-5:])


def _count(n: Any) -> Any:
    import pyarrow as pa

    return pa.table({"count": pa.array([int(n)], pa.int64())})


def expect_sessions(t: Any) -> Any:
    import numpy as np

    user, ts = t["user"].to_numpy(), t["ts"].to_numpy()
    return _count(1 + np.count_nonzero((user[1:] != user[:-1]) | (np.diff(ts) > SESSION_GAP)))


def expect_pattern(t: Any) -> Any:
    import numpy as np

    user, category = t["user"].to_numpy(), np.asarray(t["category"].to_pylist())
    steps = (category[:-2] == "A") & (category[1:-1] == "B") & (category[2:] == "C")
    return _count(np.count_nonzero(steps & (user[:-2] == user[2:])))


# --- Suite --------------------------------------------------------------------


def workloads(dataset: str, suffix: str) -> tuple[Workload, ...]:
    return (
        # A streaming scan with pruned columns; without a declared order, any row order is right.
        Workload(
            name=f"filter_project{suffix}",
            dataset=dataset,
            contract="filter-project/1",
            adapters=(
                Adapter(
                    "filter-select",
                    "filter-project/1",
                    scan,
                    lambda t: t.filter(lambda r: r.value > 500).select("id", "value"),
                    requires=("filter", "select"),
                ),
            ),
            expected={"filter-project/1": expect_filter},
            ordered=False,
        ),
        # A window over a declared order: rows must come back in it.
        Workload(
            name=f"window_lag{suffix}",
            dataset=dataset,
            contract="lag-in-declared-order/1",
            adapters=(
                Adapter(
                    "shift",
                    "lag-in-declared-order/1",
                    scan_by_id,
                    lambda t: t.derive(previous=lambda r: r.value.shift(1)).select("id", "previous"),
                    requires=("assume_sorted", "derive", "select"),
                ),
            ),
            expected={"lag-in-declared-order/1": expect_lag},
        ),
        # A blocking aggregate. The float sum depends on the order of the additions.
        Workload(
            name=f"group_sum{suffix}",
            dataset=dataset,
            contract="sums-by-category/1",
            adapters=(
                Adapter(
                    "agg",
                    "sums-by-category/1",
                    scan,
                    lambda t: t.agg(
                        by=lambda r: r.category,
                        total=lambda g: g.value.sum(),
                        rows=lambda g: g.id.count(),
                        amount=lambda g: g.amount.sum(),
                    ),
                    requires=("agg",),
                ),
            ),
            expected={"sums-by-category/1": expect_sums},
            ordered=False,
            float_rel_tol=1e-9,
        ),
        # Two adapters with one contract. #582 changed how `tail` runs.
        Workload(
            name=f"sort_tail{suffix}",
            dataset=dataset,
            contract="last-five-by-value/1",
            adapters=(
                Adapter(
                    "tail",
                    "last-five-by-value/1",
                    scan,
                    lambda t: t.sort("value", "id").tail(5).select("id", "value"),
                    requires=("sort", "tail", "select"),
                ),
                Adapter(
                    "slice-from-count",
                    "last-five-by-value/1",
                    scan,
                    lambda t: tail_from_count(t).select("id", "value"),
                    requires=("sort", "slice", "select"),
                ),
            ),
            expected={"last-five-by-value/1": expect_last_five},
        ),
        # A scalar terminal on the kernel that reads sorted Parquet directly.
        Workload(
            name=f"session_count{suffix}",
            dataset=dataset,
            contract="session-count/1",
            adapters=(
                Adapter(
                    "group-ordered",
                    "session-count/1",
                    scan_by_session,
                    lambda t: lambda: (
                        t.group_ordered(
                            lambda r: (r.user != r.user.shift(1)) | (r.ts - r.ts.shift(1) > SESSION_GAP)
                        )
                        .first()
                        .count()
                    ),
                    terminal=SCALAR,
                    requires=("assume_sorted", "group_ordered"),
                ),
            ),
            expected={"session-count/1": expect_sessions},
        ),
        # Two contracts. Before #573 the call ran without a declared order and
        # matched rows as they were read, which defines no single answer.
        Workload(
            name=f"pattern_count{suffix}",
            dataset=dataset,
            contract="pattern-count-in-declared-order/1",
            adapters=(
                Adapter(
                    "undeclared",
                    "pattern-count-in-read-order/1",
                    scan,
                    pattern_count,
                    terminal=SCALAR,
                    requires=("search_pattern_count",),
                    probe=matches_without_an_order,
                ),
                Adapter(
                    "declared",
                    "pattern-count-in-declared-order/1",
                    scan_by_session,
                    pattern_count,
                    terminal=SCALAR,
                    requires=("assume_sorted", "search_pattern_count"),
                ),
            ),
            expected={"pattern-count-in-declared-order/1": expect_pattern},
        ),
    )


SUITE = Suite(
    id="foundation",
    version=1,
    datasets=(
        _events(
            "events-10k",
            10_000,
            2_000,
            sha256="e2c8ae1968dfd048638648e8ab1b04d1f31b0ba9e3983e4a4e820b934fa54aab",
            content_sha256="3704e70df6df1a28ac247991cca69bbb2dc9ddcb5da5d90cfb51ecebe8ce6be7",
        ),
        _events(
            "events-1m",
            1_000_000,
            100_000,
            sha256="6809fa4b55a13679917727eb5f7502016642ab71b9839daf8dfc3c6b1ca329e4",
            content_sha256="cfe5d47877a5f571541380c1218d4c2ae92824f648b48d66c6666f3163f86280",
        ),
    ),
    workloads=(*workloads("events-1m", ""), *workloads("events-10k", "_10k")),
)
