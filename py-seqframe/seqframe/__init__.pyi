# py-seqframe/seqframe/__init__.pyi
from typing import Any, Callable, Literal, overload

__version__: str

# Enum-like string parameters, surfaced as Literal for IDE completion and mypy.
JoinHow = Literal["inner", "left", "right", "full"]
JoinStrategy = Literal["hash", "merge"]
AsofStrategy = Literal["backward", "forward", "nearest"]
# Values accepted by src/ops/io.rs (canonical names + aliases). "brotli" and
# "uncompressed" are NOT accepted by the Rust writer, so they are excluded.
Compression = Literal[
    "snappy", "zstd", "zstandard", "gzip", "gz", "lz4", "none"
]
PivotAggFn = Literal["sum", "mean", "count", "min", "max"]

from .expr import (
    Expr,
    ColumnExpr,
    CallExpr,
    BinOpExpr,
    UnaryOpExpr,
    SchemaProxy,
    if_else,
    when,
    count_if,
    sum_if,
    avg_if,
    min_if,
    max_if,
    coalesce,
    nvl,
    ifa,
    row_number,
    rank,
    dense_rank,
    ntile,
    sqrt,
    power,
    sign,
    log,
    ln,
    exp,
    sin,
    cos,
    tan,
    asin,
    acos,
    atan,
    atan2,
    rand,
    now,
    today,
    skew,
    corr,
    covar,
    concat_agg,
)
# Cursor and SQLPartitionedTable are imported for annotations only: `seqframe` does
# not export them, so they are not in `__all__` and a checker refuses to import them.
from .cursor import Cursor
from .grouping.nested_table import NestedTable
from .linking import LinkedTable
from .partitioning import PartitionedTable, SQLPartitionedTable
from .aggregation import GroupBy
from .expr.proxy import GroupAggProxy
from .exceptions import (
    SeqFrameError as SeqFrameError,
    SortRequiredError as SortRequiredError,
    SchemaMismatchError as SchemaMismatchError,
    ColumnNotFoundError as ColumnNotFoundError,
)


def seq(
    start_or_stop: int,
    stop: int | None = ...,
    step: int = ...,
) -> "SeqFrame": ...


class SeqFrame:
    _inner: Any
    _schema: dict[str, str]
    _sort_keys: list[tuple[str, bool]] | None
    _name: str | None

    # ------------------------------------------------------------------ schema
    @property
    def schema(self) -> dict[str, str]: ...
    @property
    def python_schema(self) -> dict[str, str]: ...
    @property
    def columns(self) -> list[str]: ...
    @property
    def dtypes(self) -> list[tuple[str, str]]: ...
    @property
    def sort_keys(self) -> list[tuple[str, bool]] | None: ...

    # ------------------------------------------------------------------ I/O
    @classmethod
    def read_csv(cls, path: str, has_header: bool = ...) -> "SeqFrame": ...
    @classmethod
    def read_parquet(cls, path: str) -> "SeqFrame": ...
    @classmethod
    def scan(cls, path: str, has_header: bool = ...) -> Cursor: ...
    @classmethod
    def scan_parquet(cls, path: str) -> Cursor: ...
    @classmethod
    def from_rows(
        cls,
        rows: list[dict[str, Any]],
        schema: dict[str, str] | None = ...,
    ) -> "SeqFrame": ...
    @classmethod
    def from_dict(cls, data: dict[str, list[Any]]) -> "SeqFrame": ...
    @classmethod
    def from_arrow(cls, arrow_table: Any) -> "SeqFrame": ...
    @classmethod
    def from_pandas(cls, df: Any) -> "SeqFrame": ...
    @classmethod
    def _from_rows(cls, rows: list[dict[str, Any]], schema: dict[str, str]) -> "SeqFrame": ...
    def write_csv(self, path: str) -> None: ...
    def write_parquet(self, path: str, compression: Compression | None = ...) -> None: ...
    def to_pandas(self) -> Any: ...
    def to_arrow(self) -> Any: ...
    def __arrow_c_stream__(self, requested_schema: Any = ...) -> Any: ...
    def collect(self) -> "SeqFrame": ...
    def to_dicts(self) -> list[dict[str, Any]]: ...

    # ------------------------------------------------------------------ display
    def show(self, n: int = ...) -> None: ...
    def __repr__(self) -> str: ...
    def _repr_html_(self, n: int = ...) -> str: ...
    def __iter__(self) -> Any: ...
    def __len__(self) -> int: ...
    def count(self) -> int: ...
    def _capture_expr(self, fn: Callable[..., Any]) -> dict[str, Any]: ...

    # ------------------------------------------------------------------ transforms
    def filter(self, predicate: Callable[[SchemaProxy], Expr]) -> "SeqFrame": ...
    def select(self, *cols: str | Callable[[SchemaProxy], list[Expr] | Expr]) -> "SeqFrame": ...

    @overload
    def derive(self, __fn: Callable[[SchemaProxy], dict[str, Expr]]) -> "SeqFrame": ...
    @overload
    def derive(self, **kwargs: Callable[[SchemaProxy], Expr]) -> "SeqFrame": ...
    def derive(self, *args: Any, **kwargs: Any) -> "SeqFrame": ...

    # Alias for derive
    @overload
    def with_columns(self, __fn: Callable[[SchemaProxy], dict[str, Expr]]) -> "SeqFrame": ...
    @overload
    def with_columns(self, **kwargs: Callable[[SchemaProxy], Expr]) -> "SeqFrame": ...
    def with_columns(self, *args: Any, **kwargs: Any) -> "SeqFrame": ...

    def rename(
        self,
        mapping: dict[str, str] | None = ...,
        **kwargs: str,
    ) -> "SeqFrame": ...
    def drop(self, *cols: str) -> "SeqFrame": ...
    def sort(
        self,
        *keys: str | Callable[[SchemaProxy], Expr],
        desc: bool | list[bool] = ...,
        descending: bool | list[bool] | None = ...,
        nulls_last: bool | list[bool] = ...,
    ) -> "SeqFrame": ...
    def assume_sorted(
        self,
        *keys: str | Callable[[SchemaProxy], Expr],
        desc: bool | list[bool] = ...,
        nulls_last: bool | list[bool] = ...,
    ) -> "SeqFrame": ...
    def explain_plan(self) -> tuple[str, str]: ...
    def fold(
        self,
        fn: Callable[[Any, Any], Any],
        *,
        init: Any,
        into: str,
        partition_by: str | None = ...,
    ) -> "SeqFrame": ...
    def distinct(self, *key_exprs: str | Callable[[SchemaProxy], Expr]) -> "SeqFrame": ...
    def slice(self, offset: int = ..., length: int | None = ...) -> "SeqFrame": ...
    def head(self, n: int = ...) -> "SeqFrame": ...
    def tail(self, n: int = ...) -> "SeqFrame": ...
    def is_sorted_by(
        self,
        *keys: str,
        desc: bool | list[bool] = ...,
        nulls_last: bool | list[bool] = ...,
    ) -> bool: ...
    def pipe(self, func: Callable[..., "SeqFrame"], *args: Any, **kwargs: Any) -> "SeqFrame": ...

    # ------------------------------------------------------------------ window / sequence ops
    def cum_sum(self, *cols: str | Callable[[SchemaProxy], Expr]) -> "SeqFrame": ...
    # search_pattern and search_pattern_count raise SortRequiredError without a declared order.
    def search_pattern(
        self,
        *step_predicates: Callable[[SchemaProxy], Expr],
        partition_by: str | None = ...,
    ) -> "SeqFrame": ...
    def search_pattern_count(
        self,
        *step_predicates: Callable[[SchemaProxy], Expr],
        partition_by: str | None = ...,
    ) -> int: ...
    def search_first(self, predicate: Callable[[SchemaProxy], Expr]) -> "SeqFrame": ...  # empty when no row matches

    # ------------------------------------------------------------------ joins
    def join(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | list[str] | None = ...,
        how: JoinHow = ...,
        strategy: JoinStrategy | None = ...,
        *,
        left_on: str | list[str] | None = ...,
        right_on: str | list[str] | None = ...,
        suffix: str = ...,
    ) -> "SeqFrame": ...
    def semi_join(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | list[str],
    ) -> "SeqFrame": ...
    def anti_join(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | list[str],
    ) -> "SeqFrame": ...
    def asof_join(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | None = ...,
        direction: AsofStrategy | None = ...,
        is_sorted: bool = ...,
        *,
        left_on: str | None = ...,
        right_on: str | None = ...,
        by: str | list[str] | None = ...,
        strategy: AsofStrategy | None = ...,
        suffix: str = ...,
    ) -> "SeqFrame": ...
    def link(
        self,
        target_table: "SeqFrame",
        on: Callable[[SchemaProxy, SchemaProxy], Expr],
        as_: str | None = ...,
        join_type: JoinHow = ...,
        *,
        alias: str | None = ...,
    ) -> LinkedTable: ...

    # ------------------------------------------------------------------ aggregation
    def agg(
        self,
        by: Callable[[SchemaProxy], Expr] | None = ...,
        **aggregations: Callable[[GroupAggProxy], Expr],
    ) -> "SeqFrame": ...
    def group_by(self, key: str | Callable[[SchemaProxy], Expr]) -> GroupBy: ...
    def group_ordered(self, grouping_fn: Callable[[SchemaProxy], Expr]) -> NestedTable: ...
    def group_consecutive(self, grouping_fn: Callable[[SchemaProxy], Expr]) -> NestedTable: ...
    def group_sorted(self, key: Callable[[SchemaProxy], Expr]) -> NestedTable: ...
    def partition(
        self,
        *args: str | Callable[[SchemaProxy], Expr],
        by: Callable[[SchemaProxy], Expr] | None = ...,
    ) -> PartitionedTable | SQLPartitionedTable: ...
    def pivot(
        self,
        index: str | list[str],
        columns: str,
        values: str,
        agg_fn: PivotAggFn = ...,
    ) -> "SeqFrame": ...

    # ------------------------------------------------------------------ set ops
    def union(self, other: "SeqFrame") -> "SeqFrame": ...
    def concat(self, other: "SeqFrame") -> "SeqFrame": ...
    def intersect(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> "SeqFrame": ...
    def except_(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> "SeqFrame": ...
    def subtract(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy], Expr] | None = ...,
    ) -> "SeqFrame": ...
    def xunion(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> "SeqFrame": ...
    def is_subset(
        self,
        other: "SeqFrame",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> bool: ...
    def contain(self, key_col: str, *values: Any) -> bool: ...
    def rvs(self) -> "SeqFrame": ...
    def step(self, n: int) -> "SeqFrame": ...

    # ------------------------------------------------------------------ mutation (copy-on-write)
    def insert(self, pos: int, row_dict: dict[str, Any]) -> "SeqFrame": ...
    def delete(self, predicate_or_pos: Callable[[SchemaProxy], Expr] | int) -> "SeqFrame": ...
    def update(
        self,
        predicate: Callable[[SchemaProxy], Expr],
        **updates: Any,
    ) -> "SeqFrame": ...
    def modify(self, pos: int, **updates: Any) -> "SeqFrame": ...


__all__ = [
    "SeqFrame",
    "NestedTable",
    "LinkedTable",
    "PartitionedTable",
    "GroupBy",
    "SchemaProxy",
    "Expr",
    "ColumnExpr",
    "BinOpExpr",
    "UnaryOpExpr",
    "CallExpr",
    "if_else",
    "when",
    "count_if",
    "sum_if",
    "avg_if",
    "min_if",
    "max_if",
    "coalesce",
    "nvl",
    "ifa",
    "row_number",
    "rank",
    "dense_rank",
    "ntile",
    "sqrt",
    "power",
    "sign",
    "log",
    "ln",
    "exp",
    "sin",
    "cos",
    "tan",
    "asin",
    "acos",
    "atan",
    "atan2",
    "rand",
    "now",
    "today",
    "skew",
    "corr",
    "covar",
    "concat_agg",
    "seq",
    "SeqFrameError",
    "SortRequiredError",
    "SchemaMismatchError",
    "ColumnNotFoundError",
]
