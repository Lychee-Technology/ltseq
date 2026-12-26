from __future__ import annotations

import pytest

from seqframe import SeqFrame


def test_search_pattern_count_counts_sorted_funnel_matches_from_parquet(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "funnel.parquet"
    table = pa.table(
        {
            "userid": [1, 1, 1, 1, 2, 2, 2, 3, 3],
            "eventtime": [1, 2, 3, 4, 1, 2, 3, 1, 2],
            "watchid": [10, 11, 12, 13, 20, 21, 22, 30, 31],
            "url": [
                "landing/a",
                "product/a",
                "checkout/a",
                "other",
                "landing/b",
                "product/b",
                "other",
                "landing/c",
                "product/c",
            ],
        }
    )
    pq.write_table(table, path)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime", "watchid")

    count = t.search_pattern_count(
        lambda r: r.url.s.starts_with("landing/"),
        lambda r: r.url.s.starts_with("product/"),
        lambda r: r.url.s.starts_with("checkout/"),
        partition_by="userid",
    )

    assert count == 1


def test_search_pattern_count_supports_same_non_url_string_column_fast_path(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "path_funnel.parquet"
    table = pa.table(
        {
            "userid": [1, 1, 1, 2, 2, 2],
            "eventtime": [1, 2, 3, 1, 2, 3],
            "watchid": [10, 11, 12, 20, 21, 22],
            "path": [
                "landing/a",
                "product/a",
                "checkout/a",
                "landing/b",
                "product/b",
                "other",
            ],
        }
    )
    pq.write_table(table, path)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime", "watchid")

    count = t.search_pattern_count(
        lambda r: r.path.s.starts_with("landing/"),
        lambda r: r.path.s.starts_with("product/"),
        lambda r: r.path.s.starts_with("checkout/"),
        partition_by="userid",
    )

    assert count == 1


def test_search_pattern_count_falls_back_for_mixed_columns(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "mixed_columns.parquet"
    table = pa.table(
        {
            "userid": [1, 1, 1, 2, 2, 2],
            "eventtime": [1, 2, 3, 1, 2, 3],
            "watchid": [10, 11, 12, 20, 21, 22],
            "path": [
                "landing/a",
                "product/a",
                "checkout/a",
                "landing/b",
                "product/b",
                "checkout/b",
            ],
            "referrer": [
                "entry/a",
                "detail/a",
                "exit/a",
                "entry/b",
                "detail/b",
                "other",
            ],
        }
    )
    pq.write_table(table, path)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime", "watchid")

    count = t.search_pattern_count(
        lambda r: r.path.s.starts_with("landing/"),
        lambda r: r.referrer.s.starts_with("detail/"),
        lambda r: r.path.s.starts_with("checkout/"),
        partition_by="userid",
    )

    assert count == 2


# ---------------------------------------------------------------------------
# Regression tests for issue #139: parallel fast path silently returning 0,
# hardcoded "url" column, and swallowed evaluation failures.
# ---------------------------------------------------------------------------


def test_search_pattern_supports_ne_le_ge_predicates(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "vals.parquet"
    table = pa.table(
        {
            "userid": [1, 1, 1, 1],
            "eventtime": [1, 2, 3, 4],
            "value": [0, 3, 4, 9],
        }
    )
    pq.write_table(table, path)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")

    matches = t.search_pattern(
        lambda r: r.value != 0,
        lambda r: r.value <= 5,
        lambda r: r.value >= 2,
        partition_by="userid",
    )

    # Only start row 1 matches: 3 != 0, 4 <= 5, 9 >= 2
    assert matches.count() == 1


def test_search_pattern_count_parallel_path_supports_ne_le_ge(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "vals_parallel.parquet"
    table = pa.table(
        {
            "userid": [1, 1, 1, 2, 2, 2],
            "eventtime": [1, 2, 3, 1, 2, 3],
            "value": [0, 3, 4, 1, 2, 9],
        }
    )
    # Small row groups so the match for user 2 spans row-group boundaries.
    pq.write_table(table, path, row_group_size=2)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")

    count = t.search_pattern_count(
        lambda r: r.value != 0,
        lambda r: r.value <= 5,
        lambda r: r.value >= 2,
        partition_by="userid",
    )

    # User 1 fails at step 1 (value 0); user 2 matches: 1 != 0, 2 <= 5, 9 >= 2.
    assert count == 1


def test_search_pattern_count_parallel_path_supports_arithmetic(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "vals_arith.parquet"
    table = pa.table(
        {
            "userid": [1, 1],
            "eventtime": [1, 2],
            "value": [3, 4],
        }
    )
    pq.write_table(table, path)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")

    count = t.search_pattern_count(
        lambda r: r.value * 2 == 6,
        lambda r: r.value + 1 == 5,
        partition_by="userid",
    )

    assert count == 1


def test_search_pattern_count_unsupported_predicate_raises_instead_of_zero(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "vals_abs.parquet"
    table = pa.table(
        {
            "userid": [1, 1],
            "eventtime": [1, 2],
            "value": [3, 4],
        }
    )
    pq.write_table(table, path)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")

    # abs() is not supported by the pattern-match evaluator (#188): the
    # parallel path must fall back, and the general path must raise — never
    # return 0. (The true count is 1.)
    with pytest.raises(Exception, match="[Uu]nsupported"):
        t.search_pattern_count(
            lambda r: abs(r.value) == 3,
            lambda r: abs(r.value) == 4,
            partition_by="userid",
        )


def test_search_pattern_count_general_path_ignores_decoy_url_column():
    pa = pytest.importorskip("pyarrow")

    # No Parquet source: exercises the general (non-parallel) count path.
    # Step 1 references "url" so the column is projected; steps 2..N apply
    # to "path" and must not be matched against "url".
    t = SeqFrame.from_arrow(
        pa.table(
            {
                "userid": [1, 1, 1],
                "path": ["x", "product/x", "checkout/x"],
                "url": ["landing/x", "zzz", "zzz"],
            }
        )
    ).assume_sorted("userid")

    count = t.search_pattern_count(
        lambda r: r.url.s.starts_with("landing/"),
        lambda r: r.path.s.starts_with("product/"),
        lambda r: r.path.s.starts_with("checkout/"),
        partition_by="userid",
    )

    # The prefixes apply to "path"; the decoy "url" column must be ignored.
    assert count == 1


def test_search_pattern_count_general_path_mixed_columns_with_decoy_url():
    pa = pytest.importorskip("pyarrow")

    t = SeqFrame.from_arrow(
        pa.table(
            {
                "userid": [1, 1, 1],
                "path": ["x", "other", "checkout/x"],
                "referrer": ["other", "detail/x", "other"],
                "url": ["landing/x", "zzz", "zzz"],
            }
        )
    ).assume_sorted("userid")

    count = t.search_pattern_count(
        lambda r: r.url.s.starts_with("landing/"),
        lambda r: r.referrer.s.starts_with("detail/"),
        lambda r: r.path.s.starts_with("checkout/"),
        partition_by="userid",
    )

    assert count == 1


def test_search_pattern_count_match_spanning_three_row_groups_fast_path(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "span3_fast.parquet"
    table = pa.table(
        {
            "userid": [1, 1, 1, 1, 1, 1],
            "eventtime": [1, 2, 3, 4, 5, 6],
            "ev": ["x", "s1/a", "s2/a", "s3/a", "s4/a", "x"],
        }
    )
    # Row groups of 2 rows: the match at rows 1..4 spans three row groups.
    pq.write_table(table, path, row_group_size=2)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")

    count = t.search_pattern_count(
        lambda r: r.ev.s.starts_with("s1/"),
        lambda r: r.ev.s.starts_with("s2/"),
        lambda r: r.ev.s.starts_with("s3/"),
        lambda r: r.ev.s.starts_with("s4/"),
        partition_by="userid",
    )

    assert count == 1


def test_search_pattern_count_match_spanning_three_row_groups_general_path(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "span3_general.parquet"
    table = pa.table(
        {
            "userid": [1, 1, 1, 1, 1, 1],
            "eventtime": [1, 2, 3, 4, 5, 6],
            "ev": ["x", "s1/a", "s2/a", "s3/a", "s4/a", "x"],
        }
    )
    pq.write_table(table, path, row_group_size=2)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")

    # Equality predicates avoid the starts_with fast path and exercise the
    # general cross-row-group evaluation path.
    count = t.search_pattern_count(
        lambda r: r.ev == "s1/a",
        lambda r: r.ev == "s2/a",
        lambda r: r.ev == "s3/a",
        lambda r: r.ev == "s4/a",
        partition_by="userid",
    )

    assert count == 1


def test_search_pattern_count_match_spanning_empty_row_group(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    path = tmp_path / "empty_rg.parquet"
    schema = pa.schema(
        [
            ("userid", pa.int64()),
            ("eventtime", pa.int64()),
            ("ev", pa.string()),
        ]
    )

    def chunk(userids, eventtimes, evs):
        return pa.table(
            {"userid": userids, "eventtime": eventtimes, "ev": evs},
            schema=schema,
        )

    writer = pq.ParquetWriter(path, schema)
    writer.write_table(chunk([1, 1], [1, 2], ["x", "s1/a"]))
    writer.write_table(chunk([], [], []))
    writer.write_table(chunk([1, 1], [3, 4], ["s2/a", "s3/a"]))
    writer.close()

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")

    count = t.search_pattern_count(
        lambda r: r.ev.s.starts_with("s1/"),
        lambda r: r.ev.s.starts_with("s2/"),
        lambda r: r.ev.s.starts_with("s3/"),
        partition_by="userid",
    )

    # The match at rows 1..3 crosses the empty middle row group.
    assert count == 1


@pytest.mark.parametrize("key_type", ["int32", "int64", "uint32", "uint64"])
@pytest.mark.parametrize("row_group_size", [1, 2, 3, 6])
def test_search_pattern_count_keeps_null_partition_keys_apart(
    tmp_path, key_type, row_group_size
):
    """A run of NULL keys is a partition apart from key 0 on sorted Parquet
    too (#153). Parquet reads a NULL slot back as 0, which the sorted-Parquet
    path took for key 0."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    # Sorted by userid with its NULLs last. The steps match at rows 0-1 (key
    # 0) and 4-5 (NULL); rows 2-3 cross from key 0 to NULL.
    table = pa.table(
        {
            "userid": pa.array([0, 0, 0, None, None, None], pa.type_for_alias(key_type)),
            "eventtime": [1, 2, 3, 4, 5, 6],
            "ev": ["s1/a", "s2/a", "s1/a", "s2/a", "s1/a", "s2/a"],
        }
    )
    path = tmp_path / "null_keys.parquet"
    pq.write_table(table, path, row_group_size=row_group_size)
    steps = (
        lambda r: r.ev.s.starts_with("s1/"),
        lambda r: r.ev.s.starts_with("s2/"),
    )

    parquet = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")
    memory = SeqFrame.from_arrow(table).assume_sorted("userid", "eventtime")

    assert parquet.search_pattern_count(*steps, partition_by="userid") == 2
    assert memory.search_pattern_count(*steps, partition_by="userid") == 2


@pytest.mark.parametrize("row_group_size", [2, 4])
def test_search_pattern_count_keeps_uint64_keys_above_int64_apart(
    tmp_path, row_group_size
):
    """The sorted-Parquet path keys a `uint64` partition as an `int64`, which
    maps each value to its own key, so `2**64 - 1` stays apart from
    `2**63 - 1` (#153)."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    # The steps match at rows 0-1 and 4-5; rows 2-3 cross between the keys.
    table = pa.table(
        {
            "userid": pa.array([2**63 - 1] * 3 + [2**64 - 1] * 3, pa.uint64()),
            "eventtime": [1, 2, 3, 4, 5, 6],
            "ev": ["s1/a", "s2/a", "s1/a", "s2/a", "s1/a", "s2/a"],
        }
    )
    path = tmp_path / "uint64_keys.parquet"
    pq.write_table(table, path, row_group_size=row_group_size)

    t = SeqFrame.read_parquet(str(path)).assume_sorted("userid", "eventtime")
    count = t.search_pattern_count(
        lambda r: r.ev.s.starts_with("s1/"),
        lambda r: r.ev.s.starts_with("s2/"),
        partition_by="userid",
    )

    assert count == 2


@pytest.mark.parametrize("key_type", ["int32", "int64", "uint32", "uint64"])
@pytest.mark.parametrize(
    ("outer", "inner"), [(None, 0), (1, 0), (0, None)], ids=["null-0", "1-0", "0-null"]
)
def test_search_pattern_count_tail_does_not_cross_an_inner_partition(
    tmp_path, key_type, outer, inner
):
    """Partitions are runs of equal keys in table order, which need not be
    sorted by the key. The middle row group starts and ends with key `outer`
    and holds `inner` between, so it is three partitions, and the rows before
    and after it are not one partition (#153 review)."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    table = pa.table(
        {
            "i": [0, 1, 2, 3, 4],
            "k": pa.array([outer, outer, inner, outer, outer], pa.type_for_alias(key_type)),
            "e": [1, 1, 1, 1, 1],
        }
    )
    path = tmp_path / "inner_partition.parquet"
    # Row groups [outer], [outer, inner, outer], [outer].
    with pq.ParquetWriter(path, table.schema) as writer:
        for offset, rows in [(0, 1), (1, 3), (4, 1)]:
            writer.write_table(table.slice(offset, rows))
    meta = pq.ParquetFile(path).metadata
    assert [meta.row_group(g).num_rows for g in range(meta.num_row_groups)] == [1, 3, 1]
    steps = [lambda r: r.e == 1] * 3

    parquet = SeqFrame.read_parquet(str(path)).assume_sorted("i")
    memory = SeqFrame.from_arrow(table).assume_sorted("i")

    # The partitions hold 2, 1 and 2 rows, too few for three steps.
    assert parquet.search_pattern_count(*steps, partition_by="k") == 0
    assert memory.search_pattern_count(*steps, partition_by="k") == 0


def test_search_pattern_partitions_are_runs_of_equal_keys():
    """The partitions the `partition_by` docstrings describe: runs of
    adjacent rows with equal keys in table order, a NULL key equal to NULL,
    so keys [NULL, 0, NULL] are three partitions until the table is sorted by
    the key (#153 review)."""
    pa = pytest.importorskip("pyarrow")

    table = pa.table(
        {
            "i": [0, 1, 2, 3, 4],
            "k": pa.array([None, None, 0, None, None], pa.int64()),
            "e": [1, 1, 1, 1, 1],
        }
    )
    two = [lambda r: r.e == 1] * 2
    three = [lambda r: r.e == 1] * 3

    def starts(t, steps):
        return t.search_pattern(*steps, partition_by="k").to_arrow().column("i").to_pylist()

    by_row = SeqFrame.from_arrow(table).sort("i")
    # Partitions [0, 1], [2], [3, 4]: no match crosses the 0 or joins the
    # two NULL runs.
    assert starts(by_row, two) == [0, 3]
    assert starts(by_row, three) == []
    assert by_row.search_pattern_count(*three, partition_by="k") == 0

    by_key = SeqFrame.from_arrow(table).sort("k", "i")
    # Sorted by the key, NULLs last: partitions [2] and [0, 1, 3, 4].
    assert starts(by_key, three) == [0, 1]
    assert by_key.search_pattern_count(*three, partition_by="k") == 2


def _signed_zero_table(pa):
    return SeqFrame.from_arrow(
        pa.table(
            {
                "k": pa.array(range(6), pa.int64()),
                "x": pa.array([1.0, -0.0, 2.0, 0.0, 3.0, -0.0], pa.float64()),
                "p": pa.array([0.0, 0.0, -0.0, -0.0, 0.0, 0.0], pa.float64()),
            }
        )
    ).sort("k")


@pytest.mark.parametrize(
    "pred",
    [
        lambda r: r.x == 0.0,
        lambda r: r.x == -0.0,
        lambda r: r.x != 0.0,
        lambda r: r.x > -0.0,
        lambda r: r.x >= 0.0,
        lambda r: r.x < 0.0,
        lambda r: r.x <= -0.0,
        lambda r: r.x == r.p,
        lambda r: r.x > r.p,
    ],
)
def test_search_pattern_steps_compare_signed_zeros_as_filter_does(pred):
    """A step keeps the rows `filter` keeps: `-0.0` equals `0.0` (#289)."""
    pa = pytest.importorskip("pyarrow")
    t = _signed_zero_table(pa)

    def keys(tbl):
        return tbl.to_arrow().column("k").to_pylist()

    assert keys(t.search_pattern(pred)) == keys(t.filter(pred))
    assert t.search_pattern_count(pred) == len(keys(t.filter(pred)))


def test_search_pattern_two_steps_match_at_either_zero():
    """The issue's two-step reproducer: rows 1 (`-0.0`) and 3 (`0.0`) each
    start a match, and partitions by `p` are one run of zeros (#289)."""
    pa = pytest.importorskip("pyarrow")
    t = _signed_zero_table(pa)
    two = (lambda r: r.x == 0.0, lambda r: r.x > 1.0)

    assert t.search_pattern_count(*two) == 2
    assert t.search_pattern_count(*two, partition_by="p") == 2
    starts = t.search_pattern(*two, partition_by="p").to_arrow().column("k")
    assert starts.to_pylist() == [1, 3]


@pytest.mark.parametrize("float_type", ["float64", "float32"])
@pytest.mark.parametrize("encoded", [False, True], ids=["plain", "dictionary"])
def test_search_pattern_float_partitions_follow_contract_equality(
    float_type, encoded
):
    """Float partition keys are equal as §18 has them: `-0.0` equals `0.0`,
    and NaNs of any sign or payload are one value; NULL equals only NULL
    (#289)."""
    pa = pytest.importorskip("pyarrow")
    np = pytest.importorskip("numpy")

    nan = float("nan")
    neg_nan = float(-np.float64(nan))
    other_nan = float(np.array([0x7FF8000000000001], np.uint64).view(np.float64)[0])
    # Runs: [0.0, -0.0], [nan, -nan, other nan], [NULL, NULL], [1.5].
    keys = [0.0, -0.0, nan, neg_nan, other_nan, None, None, 1.5]
    p = pa.array(keys, pa.float64()).cast(float_type)
    if encoded:
        p = p.dictionary_encode()
    t = SeqFrame.from_arrow(
        pa.table({"i": list(range(len(keys))), "p": p, "e": [1] * len(keys)})
    ).sort("i")
    two = [lambda r: r.e == 1] * 2
    three = [lambda r: r.e == 1] * 3

    starts = t.search_pattern(*two, partition_by="p").to_arrow().column("i")
    assert starts.to_pylist() == [0, 2, 3, 5]
    assert t.search_pattern_count(*two, partition_by="p") == 4
    assert t.search_pattern_count(*three, partition_by="p") == 1
