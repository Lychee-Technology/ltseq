"""SeqFrame: Time-series friendly data transformation library."""

from importlib.metadata import PackageNotFoundError as _PackageNotFoundError
from importlib.metadata import version as _distribution_version

# The installed distribution's version (#328), read from its metadata so it
# cannot drift from the wheel's. pyproject.toml and Cargo.toml state it, and
# test_packaging.py checks that they agree. A source tree put on sys.path
# without installing the distribution has no metadata to read.
try:
    __version__: str = _distribution_version("seqframe")
except _PackageNotFoundError:
    __version__ = "0+unknown"
del _PackageNotFoundError, _distribution_version

# Re-export core classes for backward compatibility
from .core import SeqFrame
from .grouping import NestedTable
from .linking import LinkedTable
from .partitioning import PartitionedTable
from .aggregation import GroupBy

# Re-export public expression types
from .expr import (
    SchemaProxy,
    BinOpExpr,
    ColumnExpr,
    UnaryOpExpr,
    CallExpr,
    Expr,
    if_else,
    when,
    count_if,
    sum_if,
    avg_if,
    min_if,
    max_if,
    coalesce,
    row_number,
    rank,
    dense_rank,
    ntile,
    # Math functions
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
    # Datetime functions
    now,
    today,
    # Null / conditional utilities
    nvl,
    ifa,
    # Aggregate expression functions
    skew,
    corr,
    covar,
    concat_agg,
)

# Re-export utility functions
from .utils import seq

# Exception hierarchy
from .exceptions import (
    SeqFrameError,
    SortRequiredError,
    SchemaMismatchError,
    ColumnNotFoundError,
)

__all__ = [
    "SeqFrame",
    "NestedTable",
    "LinkedTable",
    "PartitionedTable",
    "GroupBy",
    "SchemaProxy",
    "BinOpExpr",
    "ColumnExpr",
    "UnaryOpExpr",
    "CallExpr",
    "Expr",
    "if_else",
    "when",
    "count_if",
    "sum_if",
    "avg_if",
    "min_if",
    "max_if",
    "coalesce",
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
    "nvl",
    "ifa",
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
