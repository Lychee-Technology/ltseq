"""Concrete expression types for SeqFrame.

This module re-exports all expression types from their respective modules
for backward compatibility. The main types defined here are:
- ColumnExpr: Column reference (e.g., r.age)
- CallExpr: Function/method call (e.g., r.col.shift(1))

Other types are imported from:
- core_types: LiteralExpr, BinOpExpr, UnaryOpExpr
- accessors: StringAccessor, TemporalAccessor
- lookup_expr: LookupExpr
"""

import itertools
from typing import Any

from .base import Expr
from .accessors import StringAccessor, TemporalAccessor
from .core_types import BinOpExpr, LiteralExpr, UnaryOpExpr
from .lookup_expr import LookupExpr

# Ranking window functions — order/partition come exclusively from `.over()`.
_RANKING_FUNCS = frozenset({"row_number", "rank", "dense_rank", "ntile"})

# Sequence windows accept `.over()` as a unified entry (issue #117) in addition
# to the legacy `partition_by=` kwarg. `_is_sequence_window` mirrors the Rust
# `is_window_call` (src/transpiler/mod.rs) so both sides agree on what counts as
# a window. Rolling aggregates surface as e.g. `rolling(n).mean()`, so the
# aggregate call's `.on` must be a `rolling(...)` call.
_SEQ_WINDOW_FUNCS = frozenset({"shift", "diff", "cum_sum", "cum_max", "cum_min"})
_ROLLING_AGG_FUNCS = frozenset({"mean", "sum", "min", "max", "count", "std"})


def _is_sequence_window(call: "CallExpr") -> bool:
    """True if `call` is a sequence window (shift/diff/cum_*, or rolling(n).agg())."""
    if call.func in _SEQ_WINDOW_FUNCS:
        return True
    if (
        call.func in _ROLLING_AGG_FUNCS
        and isinstance(call.on, CallExpr)
        and call.on.func == "rolling"
    ):
        return True
    return False


def _over_key(key: Any, name: str) -> "Expr | None":
    """The key an ``.over()`` argument names: a column name, as the window
    methods' own ``partition_by=`` takes it, or an expression.

    A string is the column of that exact name (case-sensitive, as every
    column reference is); a name that is not a column raises
    ``ColumnNotFoundError`` when the derive is planned.
    """
    if key is None or isinstance(key, Expr):
        return key
    if isinstance(key, str):
        return ColumnExpr(key)
    raise TypeError(
        f".over({name}=) takes one column name or expression, such as "
        f"{name}=\"u\" or {name}=r.u; got {type(key).__name__}"
    )


class ColumnExpr(Expr):
    """
    Represents a column reference, e.g., r.age in a lambda.

    When accessed as r.col.shift(1), __getattr__ returns a callable that
    creates a CallExpr when invoked.

    Attributes:
        name (str): The column name
    """

    name: str

    def __init__(self, name: str):
        """Initialize a ColumnExpr with a column name."""
        self.name = name

    def serialize(self) -> dict[str, Any]:
        """Serialize to dict: {"type": "Column", "name": self.name}"""
        return {"type": "Column", "name": self.name}

    def over(self, *args, **kwargs):
        """A bare column is never a window expression — `.over()` needs a window
        function first (ranking or sequence). Guard here so `r.age.over(...)`
        raises a clear ValueError instead of being turned into a generic
        ``CallExpr("over")`` by ``__getattr__``."""
        raise ValueError(
            f".over() is only for window expressions (ranking functions or sequence windows shift/rolling/diff/cum_*); "
            f"column {self.name!r} is not a window expression and cannot use .over()."
        )

    def __getattr__(self, method_name: str):
        """
        Handle method calls like r.col.shift(1), r.col.rolling(3), etc.

        Returns a callable that, when invoked with arguments, creates a CallExpr.
        """
        if method_name.startswith("_"):
            raise AttributeError(f"No attribute {method_name}")

        def method_call(*args, **kwargs):
            return CallExpr(method_name, args, kwargs, on=self)

        return method_call

    @property
    def s(self):
        """String accessor for string operations (r.col.s.contains, etc.)"""
        return StringAccessor(self)

    @property
    def str(self):
        """Alias for .s, matching the Pandas/Polars .str accessor convention."""
        return StringAccessor(self)

    @property
    def dt(self):
        """Temporal accessor for datetime operations (r.col.dt.year, etc.)"""
        return TemporalAccessor(self)


class CallExpr(Expr):
    """
    Represents a function/method call: r.col.shift(1), r.col.rolling(3).sum(), etc.

    Supports both method calls (where 'on' is not None) and standalone functions.
    Supports chaining via __getattr__ returning a callable.

    Attributes:
        func (str): Function/method name
        args (tuple): Positional arguments
        kwargs (dict): Keyword arguments
        on (Expr or None): Object the method is called on (None for functions)
    """

    def __init__(
        self,
        func: str,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        on: Any | None = None,
    ):
        """Initialize a CallExpr with function name, args, kwargs, and target.

        Raises:
            TypeError, ValueError: An argument that is not an expression is
                not a valid literal; raised here, inside the lambda, rather
                than when the call is serialized.
        """
        self.func = func
        self.args = args
        self.kwargs = kwargs if kwargs is not None else {}
        self.on = on
        for value in (*self.args, *self.kwargs.values()):
            if not isinstance(value, Expr):
                LiteralExpr(value)

    def serialize(self) -> dict[str, Any]:
        """
        Serialize to dict with recursive serialization of args/kwargs/on.

        Args are serialized if they're Exprs; literals are converted to LiteralExpr first.
        """

        def serialize_value(v):
            if isinstance(v, Expr):
                return v.serialize()
            return LiteralExpr(v).serialize()

        return {
            "type": "Call",
            "func": self.func,
            "args": [serialize_value(arg) for arg in self.args],
            "kwargs": {k: serialize_value(v) for k, v in self.kwargs.items()},
            "on": self.on.serialize() if self.on is not None else None,
        }

    def __getattr__(self, method_name: str):
        """
        Allow chaining: r.col.rolling(3).mean().

        This CallExpr becomes the 'on' of the next CallExpr.
        """
        if method_name.startswith("_"):
            raise AttributeError(f"No attribute {method_name}")

        def chained_call(*args, **kwargs):
            return CallExpr(method_name, args, kwargs, on=self)

        return chained_call

    @property
    def s(self):
        """String accessor for chaining string operations on CallExpr results."""
        return StringAccessor(self)

    @property
    def str(self):
        """Alias for .s, matching the Pandas/Polars .str accessor convention."""
        return StringAccessor(self)

    @property
    def dt(self):
        """Temporal accessor for chaining temporal operations on CallExpr results."""
        return TemporalAccessor(self)

    def over(
        self,
        partition_by: "str | Expr | None" = None,
        order_by: "str | Expr | None" = None,
        descending: "bool | None" = None,
        desc: "bool | None" = None,
        nulls_last: bool = True,
    ) -> "WindowExpr":
        """
        Apply a window specification to this expression.

        Works with both ranking functions (row_number, rank, dense_rank, ntile)
        and sequence windows (shift, diff, cum_*, rolling(n).agg()). Window
        expressions default to table order; ``.over()`` overrides partition/order.
        On a table with a declared order (``sort_keys`` is not ``None``), only
        the window's values follow that partition and order: the result keeps
        the rows in the declared order, and its ``sort_keys`` unless the
        derived column replaces a sort key. A table with no declared order has
        none for the window to keep, so its rows can come back in the window's
        order.

        Args:
            partition_by: The column to partition by (optional): a column
                name (``"u"``) or an expression (``r.u``).
            order_by: The column to order by, as a name or an expression.
                Without it the window follows the table's declared order,
                and a table with none raises ``SortRequiredError``.
            descending: If True, order in descending order (default False)
            desc: Alias for descending. When both are given, ``descending``
                takes precedence — matching sort()'s resolution so the same
                call behaves identically in both APIs.
            nulls_last: Where ``order_by`` puts NULL: last (the default) or,
                when False, first, in either direction. ``order_by`` orders
                values as ``sort()`` does: every NaN ranks above ``+inf``,
                and ``-0.0`` ties with ``0.0``.

        Returns:
            WindowExpr with the window specification

        Example:
            >>> row_number().over(order_by=r.date)
            >>> rank().over(partition_by=r.group, order_by=r.score)
            >>> rank().over(partition_by="group", order_by="score")
            >>> r.close.shift(1).over(partition_by=r.symbol)
            >>> r.price.cum_max().over(partition_by=r.symbol, order_by=r.date)

        Raises:
            ValueError: if called on a non-window expression, or if
                ``partition_by`` is supplied here while the sequence window also
                carries a ``partition_by=`` kwarg (pick one).
            TypeError: if ``partition_by`` or ``order_by`` is neither a string
                nor an expression (one key only: lists are not taken).
        """
        partition_by = _over_key(partition_by, "partition_by")
        order_by = _over_key(order_by, "order_by")
        if self.func not in _RANKING_FUNCS and not _is_sequence_window(self):
            raise ValueError(
                f".over() is only for window expressions (ranking functions or sequence windows shift/rolling/diff/cum_*); "
                f"{self.func}() is not a window expression and cannot use .over()."
            )
        # Mutual exclusion: partition_by must not be given both here and via the
        # sequence window's `partition_by=` kwarg. For rolling(n).agg() the kwarg
        # lives on the inner rolling() call.
        if partition_by is not None:
            kwarg_host = (
                self.on
                if self.func in _ROLLING_AGG_FUNCS and isinstance(self.on, CallExpr)
                else self
            )
            if "partition_by" in kwarg_host.kwargs:
                raise ValueError(
                    f"{self.func}() received both .over(partition_by=) and partition_by= kwarg; "
                    f"they are mutually exclusive — use one or the other."
                )
        # Mirror sort(): `descending` wins when both are supplied, so
        # over(desc=X, descending=Y) and sort(desc=X, descending=Y) agree.
        if descending is not None:
            resolved = descending
        elif desc is not None:
            resolved = desc
        else:
            resolved = False
        if not isinstance(nulls_last, bool):
            raise TypeError(
                f"nulls_last must be a bool, got {type(nulls_last).__name__}"
            )
        return WindowExpr(
            self,
            partition_by=partition_by,
            order_by=order_by,
            descending=resolved,
            nulls_last=nulls_last,
        )


class SharedDrawExpr(CallExpr):
    """``rand()`` in an operand that an expression method writes more than
    once (#298).

    ``between`` and ``pct_change`` read their receiver two and three times,
    and DataFusion draws a new value for each copy of ``rand()``. They pin
    the receiver (``base._pinned``), which replaces each ``rand()`` in it by
    one of these, so the copies serialize with the same ``"draw"`` token.
    The operations that stage draws (``seqframe._draws``) give all calls with
    one token one column, and the copies read one value per row.
    """

    _tokens = itertools.count()

    def __init__(self) -> None:
        super().__init__("math_rand", (), {}, on=None)
        self.draw = next(SharedDrawExpr._tokens)

    def serialize(self) -> dict[str, Any]:
        serialized = super().serialize()
        serialized["draw"] = self.draw
        return serialized


class WindowExpr(Expr):
    """
    Represents a window function with OVER clause.

    Wraps a ranking function (row_number, rank, dense_rank, ntile) with
    partition_by and order_by specifications.

    Attributes:
        expr (CallExpr): The underlying function call (row_number(), rank(), etc.)
        partition_by (Expr or None): Column(s) to partition by
        order_by (Expr or None): Column(s) to order by
        descending (bool): Whether to order descending
        nulls_last (bool): Whether ``order_by`` puts NULL last (else first)
    """

    def __init__(
        self,
        expr: Any,
        partition_by: Any | None = None,
        order_by: Any | None = None,
        descending: bool = False,
        nulls_last: bool = True,
    ):
        """Initialize a WindowExpr with expression and window specification."""
        self.expr = expr
        self.partition_by = partition_by
        self.order_by = order_by
        self.descending = descending
        self.nulls_last = nulls_last

    def serialize(self) -> dict[str, Any]:
        """
        Serialize to dict with window specification.

        Returns dict with type "Window" and nested expr, partition_by, order_by.
        """
        return {
            "type": "Window",
            "expr": self.expr.serialize(),
            "partition_by": self.partition_by.serialize()
            if self.partition_by is not None
            else None,
            "order_by": self.order_by.serialize() if self.order_by is not None else None,
            "descending": self.descending,
            "nulls_last": self.nulls_last,
        }


# Re-export all types for backward compatibility
__all__ = [
    "ColumnExpr",
    "CallExpr",
    "WindowExpr",
    "LiteralExpr",
    "BinOpExpr",
    "UnaryOpExpr",
    "LookupExpr",
    "StringAccessor",
    "TemporalAccessor",
]
