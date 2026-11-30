# py-ltseq/ltseq/__init__.pyi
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
    LiteralExpr,
    UnaryOpExpr,
    LookupExpr,
    SchemaProxy,
    NestedSchemaProxy,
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
    gcd,
    lcm,
    factorial,
    str_char,
    char,
    concat_ws,
    now,
    today,
    skew,
    corr,
    covar,
    concat_agg,
)
from .cursor import Cursor
from .grouping.nested_table import NestedTable
from .linking import LinkedTable
from .partitioning import PartitionedTable, SQLPartitionedTable
from .aggregation import GroupBy
from .expr.proxy import GroupAggProxy
from .exceptions import (
    LTSeqError as LTSeqError,
    SortRequiredError as SortRequiredError,
    SchemaMismatchError as SchemaMismatchError,
    ColumnNotFoundError as ColumnNotFoundError,
)


def seq(
    start_or_stop: int,
    stop: int | None = ...,
    step: int = ...,
) -> "LTSeq": ...


class LTSeq:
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
    def read_csv(cls, path: str, has_header: bool = ...) -> "LTSeq": ...
    @classmethod
    def read_parquet(cls, path: str) -> "LTSeq": ...
    @classmethod
    def scan(cls, path: str, has_header: bool = ...) -> Cursor: ...
    @classmethod
    def scan_parquet(cls, path: str) -> Cursor: ...
    @classmethod
    def from_rows(
        cls,
        rows: list[dict[str, Any]],
        schema: dict[str, str] | None = ...,
    ) -> "LTSeq": ...
    @classmethod
    def from_dict(cls, data: dict[str, list[Any]]) -> "LTSeq": ...
    @classmethod
    def from_arrow(cls, arrow_table: Any) -> "LTSeq": ...
    @classmethod
    def from_pandas(cls, df: Any) -> "LTSeq": ...
    @classmethod
    def _from_rows(cls, rows: list[dict[str, Any]], schema: dict[str, str]) -> "LTSeq": ...
    def write_csv(self, path: str) -> None: ...
    def write_parquet(self, path: str, compression: Compression | None = ...) -> None: ...
    def to_pandas(self) -> Any: ...
    def to_arrow(self) -> Any: ...
    def __arrow_c_stream__(self, requested_schema: Any = ...) -> Any: ...
    def collect(self) -> "LTSeq": ...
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
    def filter(self, predicate: Callable[[SchemaProxy], Expr]) -> "LTSeq": ...
    def select(self, *cols: str | Callable[[SchemaProxy], list[Expr] | Expr]) -> "LTSeq": ...

    @overload
    def derive(self, __fn: Callable[[SchemaProxy], dict[str, Expr]]) -> "LTSeq": ...
    @overload
    def derive(self, **kwargs: Callable[[SchemaProxy], Expr]) -> "LTSeq": ...
    def derive(self, *args: Any, **kwargs: Any) -> "LTSeq": ...

    # Alias for derive
    @overload
    def with_columns(self, __fn: Callable[[SchemaProxy], dict[str, Expr]]) -> "LTSeq": ...
    @overload
    def with_columns(self, **kwargs: Callable[[SchemaProxy], Expr]) -> "LTSeq": ...
    def with_columns(self, *args: Any, **kwargs: Any) -> "LTSeq": ...

    def rename(
        self,
        mapping: dict[str, str] | None = ...,
        **kwargs: str,
    ) -> "LTSeq": ...
    def drop(self, *cols: str) -> "LTSeq": ...
    def sort(
        self,
        *keys: str | Callable[[SchemaProxy], Expr],
        desc: bool | list[bool] = ...,
        descending: bool | list[bool] | None = ...,
        nulls_last: bool | list[bool] = ...,
    ) -> "LTSeq": ...
    def assume_sorted(
        self,
        *keys: str | Callable[[SchemaProxy], Expr],
        desc: bool | list[bool] = ...,
        nulls_last: bool | list[bool] = ...,
    ) -> "LTSeq": ...
    def explain_plan(self) -> tuple[str, str]: ...
    def fold(
        self,
        fn: Callable[[Any, Any], Any],
        *,
        init: Any,
        into: str,
        partition_by: str | None = ...,
    ) -> "LTSeq": ...
    def distinct(self, *key_exprs: str | Callable[[SchemaProxy], Expr]) -> "LTSeq": ...
    def slice(self, offset: int = ..., length: int | None = ...) -> "LTSeq": ...
    def head(self, n: int = ...) -> "LTSeq": ...
    def tail(self, n: int = ...) -> "LTSeq": ...
    def is_sorted_by(
        self,
        *keys: str,
        desc: bool | list[bool] = ...,
        nulls_last: bool | list[bool] = ...,
    ) -> bool: ...
    def pipe(self, func: Callable[..., "LTSeq"], *args: Any, **kwargs: Any) -> "LTSeq": ...

    # ------------------------------------------------------------------ window / sequence ops
    def cum_sum(self, *cols: str | Callable[[SchemaProxy], Expr]) -> "LTSeq": ...
    def search_pattern(
        self,
        *step_predicates: Callable[[SchemaProxy], Expr],
        partition_by: str | None = ...,
    ) -> "LTSeq": ...
    def search_pattern_count(
        self,
        *step_predicates: Callable[[SchemaProxy], Expr],
        partition_by: str | None = ...,
    ) -> int: ...
    def search_first(self, predicate: Callable[[SchemaProxy], Expr]) -> "LTSeq | None": ...
    def stateful_scan(
        self,
        func: Callable[[Any, dict[str, Any]], Any],
        init: Any,
        output_col: str = ...,
    ) -> "LTSeq": ...

    # ------------------------------------------------------------------ joins
    def join(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | list[str] | None = ...,
        how: JoinHow = ...,
        strategy: JoinStrategy | None = ...,
        *,
        left_on: str | list[str] | None = ...,
        right_on: str | list[str] | None = ...,
        suffix: str = ...,
    ) -> "LTSeq": ...
    def semi_join(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | list[str],
    ) -> "LTSeq": ...
    def anti_join(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | list[str],
    ) -> "LTSeq": ...
    def asof_join(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy, SchemaProxy], Expr] | str | None = ...,
        direction: AsofStrategy | None = ...,
        is_sorted: bool = ...,
        *,
        left_on: str | None = ...,
        right_on: str | None = ...,
        by: str | list[str] | None = ...,
        strategy: AsofStrategy | None = ...,
        suffix: str = ...,
    ) -> "LTSeq": ...
    def link(
        self,
        target_table: "LTSeq",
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
    ) -> "LTSeq": ...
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
    ) -> "LTSeq": ...

    # ------------------------------------------------------------------ set ops
    def union(self, other: "LTSeq") -> "LTSeq": ...
    def concat(self, other: "LTSeq") -> "LTSeq": ...
    def intersect(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> "LTSeq": ...
    def except_(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> "LTSeq": ...
    def subtract(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy], Expr] | None = ...,
    ) -> "LTSeq": ...
    def xunion(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> "LTSeq": ...
    def is_subset(
        self,
        other: "LTSeq",
        on: Callable[[SchemaProxy], Expr] | str | None = ...,
    ) -> bool: ...
    def contain(self, key_col: str, *values: Any) -> bool: ...
    def rvs(self) -> "LTSeq": ...
    def step(self, n: int) -> "LTSeq": ...
    # align: rows follow ref_sequence; a reference key the table lacks gets a
    # row holding that key (key column's type) with NULL other columns (#317);
    # keys outside ref_sequence are dropped; the result declares no sort order.
    def align(self, ref_sequence: list[Any], key: Callable[[SchemaProxy], Expr]) -> "LTSeq": ...

    # ------------------------------------------------------------------ mutation (copy-on-write)
    def insert(self, pos: int, row_dict: dict[str, Any]) -> "LTSeq": ...
    def delete(self, predicate_or_pos: Callable[[SchemaProxy], Expr] | int) -> "LTSeq": ...
    def update(
        self,
        predicate: Callable[[SchemaProxy], Expr],
        **updates: Any,
    ) -> "LTSeq": ...
    def modify(self, pos: int, **updates: Any) -> "LTSeq": ...


__all__ = [
    "LTSeq",
    "NestedTable",
    "LinkedTable",
    "PartitionedTable",
    "SQLPartitionedTable",
    "GroupBy",
    "Cursor",
    "SchemaProxy",
    "NestedSchemaProxy",
    "Expr",
    "ColumnExpr",
    "LiteralExpr",
    "BinOpExpr",
    "UnaryOpExpr",
    "CallExpr",
    "LookupExpr",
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
    "gcd",
    "lcm",
    "factorial",
    "str_char",
    "char",
    "concat_ws",
    "now",
    "today",
    "skew",
    "corr",
    "covar",
    "concat_agg",
    "seq",
    "LTSeqError",
    "SortRequiredError",
    "SchemaMismatchError",
    "ColumnNotFoundError",
]
