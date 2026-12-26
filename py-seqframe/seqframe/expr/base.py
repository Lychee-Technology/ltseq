"""Base expression class for SeqFrame."""

import keyword
import math
import numbers
from abc import ABC, abstractmethod
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Iterable, Iterator, NoReturn, TYPE_CHECKING, cast

if TYPE_CHECKING:
    from .types import CallExpr
    from .types import BinOpExpr
    from .types import UnaryOpExpr
    from .types import LookupExpr


def if_else(condition: "Expr", true_value: Any, false_value: Any) -> "CallExpr":
    """
    Conditional expression: returns true_value if condition else false_value.

    Equivalent to SQL CASE WHEN condition THEN true_value ELSE false_value END.

    Args:
        condition: A boolean expression to evaluate
        true_value: Value to return if condition is True
        false_value: Value to return if condition is False

    Returns:
        Expression that evaluates to one of the two values

    Example:
        >>> t.derive(lambda r: {"category": if_else(r.price > 100, "expensive", "cheap")})
    """
    from .types import CallExpr

    return CallExpr(
        "if_else",
        (condition, Expr._coerce(true_value), Expr._coerce(false_value)),
        {},
        on=None,
    )


_WHEN_MISSING = object()


class WhenChain:
    """Builder for multi-branch conditional expressions (SQL CASE WHEN).

    Branches are evaluated in order; the first matching condition wins.
    Finish the chain with .otherwise() to get an expression. Internally the
    chain folds into nested if_else calls, so it rides the existing native
    CASE WHEN transpilation.

    Start a chain with when(), which gives it its first branch. Creating one
    directly is not supported, and the stub refuses it: without a branch there
    is nothing to fold, and .otherwise() returns the default unchanged.
    """

    def __init__(self, branches: "list[tuple[Expr, Any]]"):
        self._branches = branches

    def when(self, condition: "Expr", value: Any = _WHEN_MISSING) -> "WhenChain | _WhenThen":
        """Add another branch: .when(cond, value) or .when(cond).then(value)."""
        if value is _WHEN_MISSING:
            return _WhenThen(self._branches, condition)
        return WhenChain(self._branches + [(condition, value)])

    def then(self, value: Any) -> "WhenChain":
        raise TypeError(
            "then() only follows when(condition) without a value; "
            "this when() already received its value"
        )

    def otherwise(self, default: Any) -> "CallExpr":
        """Close the chain with a default value and return the expression."""
        expr: Any = default
        for condition, value in reversed(self._branches):
            expr = if_else(condition, value, expr)
        return expr


class _WhenThen:
    """Intermediate state of a Polars-style when(cond).then(value) step."""

    def __init__(self, branches: "list[tuple[Expr, Any]]", pending_condition: "Expr"):
        self._branches = branches
        self._pending = pending_condition

    def then(self, value: Any) -> WhenChain:
        return WhenChain(self._branches + [(self._pending, value)])


def when(condition: "Expr", value: Any = _WHEN_MISSING) -> "WhenChain | _WhenThen":
    """
    Start a multi-branch conditional chain (SQL CASE WHEN).

    Both the two-argument form and the Polars-style then() form work:

        when(cond, value).when(cond2, value2).otherwise(default)
        when(cond).then(value).when(cond2).then(value2).otherwise(default)

    Branches are checked in order; the first match wins. otherwise() is
    required and returns the final expression.

    Example:
        >>> from seqframe import when
        >>> t.derive(tier=lambda r:
        ...     when(r.amount > 100, "VIP")
        ...     .when(r.amount > 50, "Gold")
        ...     .otherwise("Normal")
        ... )
    """
    if value is _WHEN_MISSING:
        return _WhenThen([], condition)
    return WhenChain([(condition, value)])


def count_if(predicate: "Expr") -> "CallExpr":
    """
    Count rows where predicate is True.

    Args:
        predicate: A boolean expression to evaluate

    Returns:
        Expression that counts matching rows

    Example:
        >>> t.agg(by=lambda r: r.region, high_value=lambda g: count_if(g.price > 100))
    """
    from .types import CallExpr

    return CallExpr("count_if", (predicate,), {}, on=None)


def sum_if(predicate: "Expr", column: "Expr") -> "CallExpr":
    """
    Sum column values where predicate is True.

    Args:
        predicate: A boolean expression to evaluate
        column: The column to sum

    Returns:
        Expression that sums matching values

    Example:
        >>> t.agg(by=lambda r: r.region, high_sales=lambda g: sum_if(g.price > 100, g.sales))
    """
    from .types import CallExpr

    return CallExpr("sum_if", (predicate, column), {}, on=None)


def avg_if(predicate: "Expr", column: "Expr") -> "CallExpr":
    """
    Average column values where predicate is True.

    Args:
        predicate: A boolean expression to evaluate
        column: The column to average

    Returns:
        Expression that averages matching values

    Example:
        >>> t.agg(by=lambda r: r.region, avg_high=lambda g: avg_if(g.price > 100, g.sales))
    """
    from .types import CallExpr

    return CallExpr("avg_if", (predicate, column), {}, on=None)


def min_if(predicate: "Expr", column: "Expr") -> "CallExpr":
    """
    Minimum column value where predicate is True.

    Args:
        predicate: A boolean expression to evaluate
        column: The column to find minimum

    Returns:
        Expression that returns minimum of matching values

    Example:
        >>> t.agg(by=lambda r: r.region, min_active=lambda g: min_if(g.is_active, g.score))
    """
    from .types import CallExpr

    return CallExpr("min_if", (predicate, column), {}, on=None)


def max_if(predicate: "Expr", column: "Expr") -> "CallExpr":
    """
    Maximum column value where predicate is True.

    Args:
        predicate: A boolean expression to evaluate
        column: The column to find maximum

    Returns:
        Expression that returns maximum of matching values

    Example:
        >>> t.agg(by=lambda r: r.region, max_active=lambda g: max_if(g.is_active, g.score))
    """
    from .types import CallExpr

    return CallExpr("max_if", (predicate, column), {}, on=None)


# =============================================================================
# Math Functions
# =============================================================================


def sqrt(x: "Expr") -> "CallExpr":
    """Square root of x."""
    from .types import CallExpr
    return CallExpr("math_sqrt", (Expr._coerce(x),), {}, on=None)


def power(x: "Expr", n: "Expr") -> "CallExpr":
    """Raise x to the power n."""
    from .types import CallExpr
    return CallExpr("math_power", (Expr._coerce(x), Expr._coerce(n)), {}, on=None)


def sign(x: "Expr") -> "CallExpr":
    """Return sign of x: -1, 0, or 1."""
    from .types import CallExpr
    return CallExpr("math_sign", (Expr._coerce(x),), {}, on=None)


def log(x: "Expr", base: float | int | None = None) -> "CallExpr":
    """Logarithm. If base=None → natural log; base=10 → log10; base=2 → log2; else log(base, x)."""
    from .types import CallExpr, LiteralExpr
    if base is None:
        return CallExpr("math_log", (Expr._coerce(x),), {}, on=None)
    return CallExpr("math_log", (Expr._coerce(x), LiteralExpr(base)), {}, on=None)


def ln(x: "Expr") -> "CallExpr":
    """Natural logarithm of x."""
    from .types import CallExpr
    return CallExpr("math_ln", (Expr._coerce(x),), {}, on=None)


def exp(x: "Expr") -> "CallExpr":
    """Euler's number raised to the power x."""
    from .types import CallExpr
    return CallExpr("math_exp", (Expr._coerce(x),), {}, on=None)


def sin(x: "Expr") -> "CallExpr":
    """Sine of x (radians)."""
    from .types import CallExpr
    return CallExpr("math_sin", (Expr._coerce(x),), {}, on=None)


def cos(x: "Expr") -> "CallExpr":
    """Cosine of x (radians)."""
    from .types import CallExpr
    return CallExpr("math_cos", (Expr._coerce(x),), {}, on=None)


def tan(x: "Expr") -> "CallExpr":
    """Tangent of x (radians)."""
    from .types import CallExpr
    return CallExpr("math_tan", (Expr._coerce(x),), {}, on=None)


def asin(x: "Expr") -> "CallExpr":
    """Arc sine of x, result in radians."""
    from .types import CallExpr
    return CallExpr("math_asin", (Expr._coerce(x),), {}, on=None)


def acos(x: "Expr") -> "CallExpr":
    """Arc cosine of x, result in radians."""
    from .types import CallExpr
    return CallExpr("math_acos", (Expr._coerce(x),), {}, on=None)


def atan(x: "Expr") -> "CallExpr":
    """Arc tangent of x, result in radians."""
    from .types import CallExpr
    return CallExpr("math_atan", (Expr._coerce(x),), {}, on=None)


def atan2(y: "Expr", x: "Expr") -> "CallExpr":
    """Arc tangent of y/x, using signs to determine the quadrant."""
    from .types import CallExpr
    return CallExpr("math_atan2", (Expr._coerce(y), Expr._coerce(x)), {}, on=None)


def rand() -> "CallExpr":
    """Generate a random float in [0, 1)."""
    from .types import CallExpr
    return CallExpr("math_rand", (), {}, on=None)


def gcd(a: "Expr", b: "Expr") -> "CallExpr":
    """Greatest common divisor of two integers. Equivalent to math.gcd(a, b).

    Example:
        >>> t.derive(g=lambda r: gcd(r.a, r.b))
    """
    from .types import CallExpr
    return CallExpr("math_gcd", (Expr._coerce(a), Expr._coerce(b)), {}, on=None)


def lcm(a: "Expr", b: "Expr") -> "CallExpr":
    """Least common multiple of two integers. Equivalent to math.lcm(a, b).

    Example:
        >>> t.derive(l=lambda r: lcm(r.a, r.b))
    """
    from .types import CallExpr
    return CallExpr("math_lcm", (Expr._coerce(a), Expr._coerce(b)), {}, on=None)


def factorial(n: "Expr") -> "CallExpr":
    """Factorial of n. Equivalent to math.factorial(n).

    Example:
        >>> t.derive(f=lambda r: factorial(r.n))
    """
    from .types import CallExpr
    return CallExpr("math_factorial", (Expr._coerce(n),), {}, on=None)


# =============================================================================
# String Global Functions
# =============================================================================


def str_char(n: "Expr") -> "CallExpr":
    """Convert a Unicode code point to a single-character string. Equivalent to chr(n).

    Example:
        >>> t.derive(ch=lambda r: str_char(r.code_point))
    """
    from .types import CallExpr
    return CallExpr("str_char", (Expr._coerce(n),), {}, on=None)


def char(n: "Expr") -> "CallExpr":
    """Convert a Unicode code point to a single-character string.

    Alias for str_char() named after Python's built-in chr().

    Example:
        >>> t.derive(ch=lambda r: char(r.code_point))
    """
    return str_char(n)


def concat_ws(delimiter: str, *cols: "Expr") -> "CallExpr":
    """Concatenate strings with a separator, ignoring NULLs. Equivalent to SQL CONCAT_WS.

    Args:
        delimiter: Separator string inserted between values
        *cols: Column expressions or literal strings to concatenate

    Example:
        >>> t.derive(full=lambda r: concat_ws(" ", r.first_name, r.last_name))
        >>> t.derive(csv=lambda r: concat_ws(",", r.a, r.b, r.c))
    """
    from .types import CallExpr, LiteralExpr
    coerced = tuple(Expr._coerce(c) for c in cols)
    return CallExpr("str_concat_ws", (LiteralExpr(delimiter),) + coerced, {}, on=None)


# =============================================================================
# Datetime Global Functions
# =============================================================================


def now() -> "CallExpr":
    """Return the current timestamp as an expression."""
    from .types import CallExpr
    return CallExpr("dt_now", (), {}, on=None)


def today() -> "CallExpr":
    """Return the current date as an expression."""
    from .types import CallExpr
    return CallExpr("dt_today", (), {}, on=None)


# =============================================================================
# Null / Conditional Utilities
# =============================================================================


def nvl(x: "Expr", default: "Expr") -> "CallExpr":
    """Return x if non-null, otherwise default. Equivalent to COALESCE(x, default)."""
    return coalesce(x, default)


def ifa(cond: "Expr", value: "Expr") -> "CallExpr":
    """Return value if cond is True, otherwise NULL. Equivalent to if_else(cond, value, None)."""
    return if_else(cond, value, None)


# =============================================================================
# Aggregate Expression Functions (for use in agg() lambdas)
# =============================================================================


def skew(col: "Expr") -> "CallExpr":
    """Skewness of a column (for use in agg() lambdas)."""
    from .types import CallExpr
    return CallExpr("skew", (Expr._coerce(col),), {}, on=None)


def corr(col_a: "Expr", col_b: "Expr") -> "CallExpr":
    """Pearson correlation coefficient between two columns."""
    from .types import CallExpr
    return CallExpr("corr", (Expr._coerce(col_a), Expr._coerce(col_b)), {}, on=None)


def covar(col_a: "Expr", col_b: "Expr") -> "CallExpr":
    """Sample covariance between two columns."""
    from .types import CallExpr
    return CallExpr("covar", (Expr._coerce(col_a), Expr._coerce(col_b)), {}, on=None)


def concat_agg(col: "Expr", delimiter: str = ",") -> "CallExpr":
    """Concatenate all non-null values of col with the given delimiter (STRING_AGG)."""
    from .types import CallExpr, LiteralExpr
    return CallExpr("concat_agg", (Expr._coerce(col), LiteralExpr(delimiter)), {}, on=None)


def coalesce(*args: "Expr") -> "CallExpr":
    """
    Return the first non-null value from the arguments.

    Equivalent to SQL COALESCE(a, b, c, ...).

    Args:
        *args: Two or more expressions or values. Returns the first non-null.

    Returns:
        Expression that evaluates to the first non-null argument

    Raises:
        ValueError: Raised when the query is built (``derive``,
            ``filter``, ...), not here: a string next to a decimal of
            negative scale, which would be rounded to a multiple of its
            power of ten (``coalesce(r.d, "1")`` on ``decimal128(10, -2)``;
            use ``Decimal(100)``, #296).

    Example:
        >>> from seqframe import coalesce
        >>> t.derive(name=lambda r: coalesce(r.preferred_name, r.full_name, "Unknown"))
    """
    from .types import CallExpr

    coerced = tuple(Expr._coerce(a) for a in args)
    return CallExpr("coalesce", coerced, {}, on=None)


# =============================================================================
# Ranking / Window Functions
# =============================================================================


def row_number() -> "CallExpr":
    """
    Assign a unique sequential number to each row starting from 1.

    Unlike rank() and dense_rank(), row_number() always produces distinct values
    even for rows with identical ordering values.

    Must be used with .over() to specify ordering.

    Returns:
        Expression representing the row number, an int64

    Example:
        >>> t.derive(lambda r: {"rn": row_number().over(order_by=r.date)})
        >>> t.derive(lambda r: {"rn": row_number().over(partition_by=r.group, order_by=r.date)})
    """
    from .types import CallExpr

    return CallExpr("row_number", (), {}, on=None)


def rank() -> "CallExpr":
    """
    Assign a rank to each row, with gaps for ties.

    Rows with equal values get the same rank, and the next rank is skipped.
    For example: 1, 2, 2, 4, 5 (rank 3 is skipped because there are two rank 2s).

    Must be used with .over() to specify ordering.

    Returns:
        Expression representing the rank, an int64

    Example:
        >>> t.derive(lambda r: {"rank": rank().over(order_by=r.score)})
        >>> t.derive(lambda r: {"rank": rank().over(partition_by=r.dept, order_by=r.salary)})
    """
    from .types import CallExpr

    return CallExpr("rank", (), {}, on=None)


def dense_rank() -> "CallExpr":
    """
    Assign a rank to each row, without gaps for ties.

    Rows with equal values get the same rank, but the next rank is not skipped.
    For example: 1, 2, 2, 3, 4 (no gap after the tied rank 2s).

    Must be used with .over() to specify ordering.

    Returns:
        Expression representing the dense rank, an int64

    Example:
        >>> t.derive(lambda r: {"drank": dense_rank().over(order_by=r.score)})
        >>> t.derive(lambda r: {"drank": dense_rank().over(partition_by=r.dept, order_by=r.salary)})
    """
    from .types import CallExpr

    return CallExpr("dense_rank", (), {}, on=None)


def ntile(n: int) -> "CallExpr":
    """
    Divide rows into n roughly equal buckets (1 to n).

    Useful for creating quantiles, percentiles, or distributing rows evenly.

    Must be used with .over() to specify ordering.

    Args:
        n: Number of buckets to divide into

    Returns:
        Expression representing the bucket number (1 to n), an int64

    Example:
        >>> t.derive(lambda r: {"quartile": ntile(4).over(order_by=r.score)})
        >>> t.derive(lambda r: {"decile": ntile(10).over(partition_by=r.group, order_by=r.value)})
    """
    from .types import CallExpr

    return CallExpr("ntile", (n,), {}, on=None)


def bool_context_error(example: str) -> TypeError:
    """Build the TypeError raised when an expression is used in a boolean context.

    Shared by the row dialect (`Expr`) and the group dialect (`GroupExpr`,
    `FilterExpr`) so the guidance stays identical; only the usage example
    differs. `docs/archive/pre-v0.5-api.md` documents this error by its
    message prefix.
    """
    return TypeError(
        "SeqFrame expressions cannot be used in a boolean context "
        "(and/or/not/if/in/ternary/chained comparison). "
        f"Use & | ~ to combine conditions, e.g. {example}"
    )


def _pow_not_supported() -> NotImplementedError:
    return NotImplementedError(
        "The ** operator is not supported in SeqFrame expressions; "
        "use power(base, exponent) from seqframe instead, e.g. power(r.x, 2)"
    )


_OPERATOR_SYMBOLS = {
    "Add": "+",
    "Sub": "-",
    "Mul": "*",
    "Div": "/",
    "FloorDiv": "//",
    "Mod": "%",
    "Eq": "==",
    "Ne": "!=",
    "Lt": "<",
    "Le": "<=",
    "Gt": ">",
    "Ge": ">=",
    "And": "&",
    "Or": "|",
}


# Operators whose reflected method keeps the operand order, so a plain
# literal may stand on their left (``1 + r.x`` is ``Add(1, r.x)``). Comparisons
# reflect into the mirrored operator, and ``&``/``|`` have no reflected method.
_REFLECTED_OPERATORS = {"Add", "Sub", "Mul", "Div", "FloorDiv", "Mod"}


def _literal_text(value: Any) -> str | None:
    """A literal value as Python source that encodes as ``value`` does, or
    None when it has none (R3-F2 of #294's review).

    The spelling follows the literal's encoding (``_encode_literal``), not
    ``repr``: a numpy number is the Python number it encodes as
    (``numpy.float32(nan)`` reads ``float('nan')``, as ``np.float32(nan)``
    is not an expression), a non-finite float is ``float('nan')``, and an
    ``int`` or ``str`` subclass is its plain value. ``Decimal``, ``date``
    and ``datetime`` keep their ``repr``, which the ``decimal`` and
    ``datetime`` imports evaluate; a ``datetime`` is spelled only with no
    time zone or a fixed ``datetime.timezone``. Anything else (another time
    zone, a pandas or numpy timestamp, an unsupported type) has no spelling.
    """
    if value is None:
        return "None"
    kind = type(value)
    if kind.__module__ == "numpy":
        # As _encode_literal: numpy.bool_ is not a bool, and
        # numpy.timedelta64 registers as numbers.Integral.
        if kind.__name__ in ("bool_", "bool"):
            return repr(bool(value))
        if kind.__name__ in ("datetime64", "timedelta64"):
            return None
    if isinstance(value, bool):
        return repr(bool(value))
    if isinstance(value, numbers.Integral):
        return repr(int(value))
    if isinstance(value, numbers.Real) and not isinstance(value, numbers.Rational):
        number = float(value)
        return repr(number) if math.isfinite(number) else f"float({str(number)!r})"
    if isinstance(value, str):
        return repr(str(value))
    if kind is Decimal:
        return f"Decimal({str(value)!r})"
    if kind is date:
        return repr(value)
    if isinstance(value, datetime) and kind is datetime and type(value.tzinfo) in (type(None), timezone):
        return repr(value)
    return None


def _is_null_literal(value: Any) -> bool:
    from .types import LiteralExpr

    return isinstance(value, LiteralExpr) and value.value is None


# Accessor methods whose public name is not their function's name without
# its prefix.
_ACCESSOR_METHODS = {"str_ltrim": "lstrip", "str_rtrim": "rstrip"}


def _spell(value: Any, *, as_expr: bool = True) -> str | None:
    """Python source that builds ``value`` again, for error messages, or
    None when some node of it has no faithful spelling.

    With ``as_expr``, the spelling is an expression object even for a
    literal (``LiteralExpr(1)``, as ``1`` would be a Python int); without
    it, a literal reads as its value. Every expression it spells is a
    primary (a column, a call, or parenthesized), so it can take a method
    call or stand beside any operator without changing meaning: ``~r.x``
    reads ``(~r.x)``, as ``~r.x.is_in(...)`` would negate the membership.
    """
    from .types import BinOpExpr, CallExpr, ColumnExpr, LiteralExpr, UnaryOpExpr

    if isinstance(value, LiteralExpr) or not isinstance(value, Expr):
        literal = value.value if isinstance(value, LiteralExpr) else value
        text = _literal_text(literal)
        if text is None:
            return None
        return f"LiteralExpr({text})" if as_expr else text
    if isinstance(value, ColumnExpr):
        name = value.name
        if name.isidentifier() and not keyword.iskeyword(name):
            return f"r.{name}"
        return f"getattr(r, {name!r})"
    if isinstance(value, BinOpExpr):
        symbol = _OPERATOR_SYMBOLS.get(value.op)
        if symbol is None:
            return None
        plain_left = value.op in _REFLECTED_OPERATORS and not isinstance(value.right, LiteralExpr)
        left = _spell(value.left, as_expr=not plain_left)
        # `r.x == None` would build `r.x.is_null()`, not this comparison.
        right = _spell(value.right, as_expr=_is_null_literal(value.right))
        if left is None or right is None:
            return None
        return f"({left} {symbol} {right})"
    if isinstance(value, UnaryOpExpr):
        if value.op != "Not":
            return None
        operand = _spell(value.operand)
        return None if operand is None else f"(~{operand})"
    if isinstance(value, CallExpr):
        args = [_spell(a, as_expr=False) for a in value.args]
        kwargs = [(k, _spell(v, as_expr=False)) for k, v in value.kwargs.items()]
        if any(a is None for a in args) or any(v is None for _, v in kwargs):
            return None
        listed = ", ".join([*cast(list[str], args), *(f"{k}={v}" for k, v in kwargs)])
        func = value.func
        # Accessor methods and standalone functions carry a prefix
        # (`str_lower` is `.s.lower()`, `math_sqrt` is `sqrt()`).
        if value.on is None:
            func = func.removeprefix("math_").removeprefix("dt_").removeprefix("str_")
            import seqframe

            if func != "abs" and not callable(getattr(seqframe, func, None)):
                return None
            return f"{func}({listed})"
        on = _spell(value.on)
        if on is None or not func.isidentifier():
            return None
        if func == "is_in":
            # is_in takes its values as one list (R2-F2 of #294's review).
            if kwargs:
                return None
            return f"{on}.is_in([{listed}])"
        # An accessor method spells its own public name, which is not always
        # its function's name (`.s.lstrip()` builds `str_ltrim`); a function
        # no accessor method has a name for has no spelling (R5-F1 of #294's
        # review).
        from .accessors import StringAccessor, TemporalAccessor

        for prefix, accessor, cls in (("str_", "s", StringAccessor), ("dt_", "dt", TemporalAccessor)):
            if func.startswith(prefix):
                method = _ACCESSOR_METHODS.get(func, func.removeprefix(prefix))
                if not callable(getattr(cls, method, None)):
                    return None
                return f"{on}.{accessor}.{method}({listed})"
        return f"{on}.{func}({listed})"
    return None


def _is_volatile(value: Any) -> bool:
    """Whether an expression holds ``rand()``, which draws a new value at each
    place it is written, so two copies of it are two values."""
    from .types import BinOpExpr, CallExpr, UnaryOpExpr, WindowExpr

    if isinstance(value, BinOpExpr):
        return _is_volatile(value.left) or _is_volatile(value.right)
    if isinstance(value, UnaryOpExpr):
        return _is_volatile(value.operand)
    if isinstance(value, WindowExpr):
        # An explicit window (`.over(...)`) holds rand() in its function or
        # in its keys (R1-F1 of #413's review).
        return (
            _is_volatile(value.expr)
            or _is_volatile(value.partition_by)
            or _is_volatile(value.order_by)
        )
    if isinstance(value, CallExpr):
        return (
            value.func == "math_rand"
            or _is_volatile(value.on)
            or any(_is_volatile(a) for a in value.args)
            or any(_is_volatile(v) for v in value.kwargs.values())
        )
    return False


def _pinned(value: Any) -> Any:
    """``value`` with each ``rand()`` in it naming one draw, for a method that
    writes ``value`` more than once (#298).

    Each copy of the result serializes each of its ``rand()`` calls with the
    same token, and the operations that lower a captured expression stage a
    token as one column (``seqframe._draws``), so the copies read one value per
    row. Two ``rand()`` calls in ``value`` stay two draws. A value without
    ``rand()`` is returned as it is.
    """
    import copy

    from .types import BinOpExpr, CallExpr, SharedDrawExpr, UnaryOpExpr, WindowExpr

    if not _is_volatile(value):
        return value
    if isinstance(value, SharedDrawExpr):
        return value
    pinned = copy.copy(value)
    if isinstance(value, BinOpExpr):
        pinned.left = _pinned(value.left)
        pinned.right = _pinned(value.right)
    elif isinstance(value, UnaryOpExpr):
        pinned.operand = _pinned(value.operand)
    elif isinstance(value, WindowExpr):
        pinned.expr = _pinned(value.expr)
        pinned.partition_by = _pinned(value.partition_by)
        pinned.order_by = _pinned(value.order_by)
    elif isinstance(value, CallExpr):
        # Only rand() itself is a draw. A math_rand call with a receiver or
        # an argument keeps them, so the engine refuses it rather than
        # reading a draw that dropped them (R1-F1 of #541's review).
        if (
            value.func == "math_rand"
            and value.on is None
            and not value.args
            and not value.kwargs
        ):
            return SharedDrawExpr()
        pinned.args = tuple(_pinned(a) for a in value.args)
        pinned.kwargs = {k: _pinned(v) for k, v in value.kwargs.items()}
        pinned.on = _pinned(value.on)
    return pinned


def _column_names(value: Any) -> set[str]:
    """The names of the columns an expression reads."""
    from .types import BinOpExpr, CallExpr, ColumnExpr, UnaryOpExpr

    if isinstance(value, ColumnExpr):
        return {value.name}
    if isinstance(value, BinOpExpr):
        return _column_names(value.left) | _column_names(value.right)
    if isinstance(value, UnaryOpExpr):
        return _column_names(value.operand)
    if isinstance(value, CallExpr):
        names = _column_names(value.on)
        for v in (*value.args, *value.kwargs.values()):
            names |= _column_names(v)
        return names
    return set()


def _expr_text(value: Any) -> str:
    """A short Python-like spelling of an expression, for error messages:
    its source (see ``_spell``), or its class when it has none."""
    return _spell(value) or type(value).__name__


# The rewrite an is_in error offers when the receiver or an item has no
# faithful spelling.
_GENERIC_IS_IN_REWRITE = "(r.x == r.y) | r.x.is_in([3])"

# The column names of the table whose row lambda is being captured, or None
# outside a capture. An is_in error reads them to name a new column that
# derive() would add, not replace (R3-F1 of #294's review).
_captured_columns: ContextVar[frozenset[str] | None] = ContextVar(
    "seqframe_captured_columns", default=None
)


@contextmanager
def _capturing(columns: Iterable[str]) -> Iterator[None]:
    """Mark the columns of the table a row lambda is captured against."""
    token = _captured_columns.set(frozenset(columns))
    try:
        yield
    finally:
        _captured_columns.reset(token)


def _fresh_name(taken: set[str]) -> str:
    """``v``, or the first of ``v1``, ``v2``, ... not in ``taken``."""
    return next(n for n in ("v", *(f"v{i}" for i in range(1, len(taken) + 2))) if n not in taken)


def _expression_item_error(receiver: "Expr", items: list[Any], position: int) -> TypeError:
    """The error for an ``is_in`` item that is an expression (#294), with the
    spelling that tests a value of the same row: an equality for each
    expression item, and ``is_in`` of the literal ones.

    The rewrite is Python source that keeps the receiver and every item as
    they are; when one of them has no faithful spelling, the message gives
    the pattern on columns ``r.x`` and ``r.y`` instead. A receiver that
    holds ``rand()`` and would be written more than once is derived once
    first, as each copy would draw its own value (R2-F1 of #294's review),
    into a column the table does not have; when the table is unknown (the
    expression was not built in a row lambda), the message says to pick
    such a name (R3-F1).
    """
    from .types import ColumnExpr, LiteralExpr

    item = _expr_text(items[position])
    subject = _spell(receiver)
    derived = None
    fresh = None
    literal = [not isinstance(v, Expr) or isinstance(v, LiteralExpr) for v in items]
    if subject is not None and _is_volatile(receiver) and (literal.count(False) + any(literal)) > 1:
        columns = _captured_columns.get()
        taken = _column_names(receiver).union(*(_column_names(v) for v in items), columns or ())
        name = _fresh_name(taken)
        derived = f"t.derive({name}=lambda r: {subject})"
        if columns is None:
            fresh = f" (if the table already has a column {name}, use a name it does not have)"
        subject = _spell(ColumnExpr(name))
    tests: list[str | None] = []
    for v, lit in zip(items, literal):
        if not lit:
            other = _spell(v)
            tests.append(None if subject is None or other is None else f"({subject} == {other})")
    if any(literal):
        texts = [_literal_text(v.value if isinstance(v, LiteralExpr) else v) for v, lit in zip(items, literal) if lit]
        if subject is None or any(t is None for t in texts):
            tests.append(None)
        else:
            tests.append(f"{subject}.is_in([{', '.join(cast(list[str], texts))}])")
    if any(t is None for t in tests):
        how = f"compare it with == and join the tests with |, as in {_GENERIC_IS_IN_REWRITE}"
    elif derived is not None:
        how = (
            "derive the value once into a new column, as it holds rand() and each copy "
            f"of it would draw its own value: {derived}{fresh or ''}, then compare that column with ==: "
            f"{' | '.join(cast(list[str], tests))}"
        )
    else:
        how = f"compare it with ==: {' | '.join(cast(list[str], tests))}"
    return TypeError(
        f"is_in() takes literal values only, but item {position} is the expression {item}. "
        f"To test a value of the same row, {how}. "
        "For membership in another table, use a join or semi_join()."
    )


class Expr(ABC):
    """
    Abstract base class for all expression types.

    Implements magic methods (__add__, __gt__, etc.) that return new Expr objects
    instead of evaluating. This allows building expression trees from Python code.

    An expression may be at most 1000 levels deep: a column or a literal is one
    level, ``r.a + 1`` two, and each operator or call is one level above its
    deepest operand. An operation given a deeper expression raises
    ``ValueError`` (#335). A chain as long as ``functools.reduce(operator.or_,
    terms)`` is as deep as it has terms; a balanced tree of the same terms is
    far shallower. Python's default recursion limit stops a lambda deeper than
    about 1000 levels first, with ``RecursionError``, while it is serialized.
    """

    @abstractmethod
    def serialize(self) -> dict[str, Any]:
        """
        Convert this expression to a serializable nested dict.

        Returns:
            A dict with at least a 'type' key, ready for Rust deserialization.
        """
        pass

    # Arithmetic operators
    def __add__(self, other: "Expr | Any") -> "BinOpExpr":
        """Addition operator: expr + other"""
        from .types import BinOpExpr

        return BinOpExpr("Add", cast(Any, self), self._coerce(other))

    def __sub__(self, other: "Expr | Any") -> "BinOpExpr":
        """Subtraction operator: expr - other"""
        from .types import BinOpExpr

        return BinOpExpr("Sub", cast(Any, self), self._coerce(other))

    def __mul__(self, other: "Expr | Any") -> "BinOpExpr":
        """Multiplication operator: expr * other"""
        from .types import BinOpExpr

        return BinOpExpr("Mul", cast(Any, self), self._coerce(other))

    def __truediv__(self, other: "Expr | Any") -> "BinOpExpr":
        """Division operator: expr / other.

        Two integer operands divide as Python's ``/`` does: true division with
        a float64 result (``7 / 2`` is ``3.5``, ``-7 / 2`` is ``-3.5``), the
        exact quotient rounded once, also for values beyond ``2**53``. A zero
        integer divisor raises ``ValueError`` when the result is collected
        (``RuntimeError`` from ``search_pattern``); it does not give ``inf``.
        A float operand keeps IEEE division (``1 / 0.0`` is ``inf``), and a
        decimal operand keeps decimal division. NULL in either operand gives
        NULL.
        """
        from .types import BinOpExpr

        return BinOpExpr("Div", cast(Any, self), self._coerce(other))

    def __floordiv__(self, other: "Expr | Any") -> "BinOpExpr":
        """Floor division operator: expr // other"""
        from .types import BinOpExpr

        return BinOpExpr("FloorDiv", cast(Any, self), self._coerce(other))

    def __mod__(self, other: "Expr | Any") -> "BinOpExpr":
        """Modulo operator: expr % other"""
        from .types import BinOpExpr

        return BinOpExpr("Mod", cast(Any, self), self._coerce(other))

    # Comparison operators
    # Note: These override object.__eq__ and __ne__, intentionally returning Expr instead of bool
    def __eq__(self, other: "Expr | Any") -> "BinOpExpr | CallExpr":  # type: ignore[override]
        """Equality operator: expr == other. ``expr == None`` is ``expr.is_null()``
        (SQL ``= NULL`` would be NULL for every row)."""
        from .types import BinOpExpr

        if other is None:
            return self.is_null()
        return BinOpExpr("Eq", cast(Any, self), self._coerce(other))

    def __ne__(self, other: "Expr | Any") -> "BinOpExpr | CallExpr":  # type: ignore[override]
        """Inequality operator: expr != other. ``expr != None`` is ``expr.is_not_null()``."""
        from .types import BinOpExpr

        if other is None:
            return self.is_not_null()
        return BinOpExpr("Ne", cast(Any, self), self._coerce(other))

    def __lt__(self, other: "Expr | Any") -> "BinOpExpr":
        """Less than operator: expr < other"""
        from .types import BinOpExpr

        return BinOpExpr("Lt", cast(Any, self), self._coerce(other))

    def __le__(self, other: "Expr | Any") -> "BinOpExpr":
        """Less than or equal operator: expr <= other"""
        from .types import BinOpExpr

        return BinOpExpr("Le", cast(Any, self), self._coerce(other))

    def __gt__(self, other: "Expr | Any") -> "BinOpExpr":
        """Greater than operator: expr > other"""
        from .types import BinOpExpr

        return BinOpExpr("Gt", cast(Any, self), self._coerce(other))

    def __ge__(self, other: "Expr | Any") -> "BinOpExpr":
        """Greater than or equal operator: expr >= other"""
        from .types import BinOpExpr

        return BinOpExpr("Ge", cast(Any, self), self._coerce(other))

    # Logical operators
    def __and__(self, other: "Expr | Any") -> "BinOpExpr":
        """Logical AND operator: expr & other"""
        from .types import BinOpExpr

        return BinOpExpr("And", cast(Any, self), self._coerce(other))

    def __or__(self, other: "Expr | Any") -> "BinOpExpr":
        """Logical OR operator: expr | other"""
        from .types import BinOpExpr

        return BinOpExpr("Or", cast(Any, self), self._coerce(other))

    def __invert__(self) -> "UnaryOpExpr":
        """Logical NOT operator: ~expr"""
        from .types import UnaryOpExpr

        return UnaryOpExpr("Not", cast(Any, self))

    def __bool__(self) -> NoReturn:
        """Refuse truthiness: Python's `and`/`or`/`not`/`in`/ternary/chained
        comparisons call bool() and would silently drop conditions otherwise."""
        raise bool_context_error("(r.a > 2) & (r.b < 1.5)")

    def __abs__(self) -> "CallExpr":
        """Absolute value operator: abs(expr)"""
        from .types import CallExpr

        return CallExpr("abs", (self,), {}, on=None)

    # Operators with no kernel support. Without these, Python raises a bare
    # TypeError about operand types that does not say what to write instead.
    def __neg__(self) -> NoReturn:
        """Refuse unary minus: -expr"""
        raise NotImplementedError(
            "Unary minus is not supported in SeqFrame expressions; "
            "write a subtraction instead, e.g. 0 - r.x"
        )

    def __pow__(self, other: Any) -> NoReturn:
        """Refuse the power operator: expr ** other"""
        raise _pow_not_supported()

    def __rpow__(self, other: Any) -> NoReturn:
        """Refuse the power operator: other ** expr"""
        raise _pow_not_supported()

    # Right-hand operators (for reversed operations like 5 + r.col)
    def __radd__(self, other: Any) -> "BinOpExpr":  # type: ignore[misc]
        """Right addition: other + expr"""
        from .types import BinOpExpr

        return BinOpExpr("Add", self._coerce(other), cast(Any, self))

    def __rsub__(self, other: Any) -> "BinOpExpr":  # type: ignore[misc]
        """Right subtraction: other - expr"""
        from .types import BinOpExpr

        return BinOpExpr("Sub", self._coerce(other), cast(Any, self))

    def __rmul__(self, other: Any) -> "BinOpExpr":  # type: ignore[misc]
        """Right multiplication: other * expr"""
        from .types import BinOpExpr

        return BinOpExpr("Mul", self._coerce(other), cast(Any, self))

    def __rtruediv__(self, other: Any) -> "BinOpExpr":  # type: ignore[misc]
        """Right division: other / expr"""
        from .types import BinOpExpr

        return BinOpExpr("Div", self._coerce(other), cast(Any, self))

    def __rfloordiv__(self, other: Any) -> "BinOpExpr":  # type: ignore[misc]
        """Right floor division: other // expr"""
        from .types import BinOpExpr

        return BinOpExpr("FloorDiv", self._coerce(other), cast(Any, self))

    def __rmod__(self, other: Any) -> "BinOpExpr":  # type: ignore[misc]
        """Right modulo: other % expr"""
        from .types import BinOpExpr

        return BinOpExpr("Mod", self._coerce(other), cast(Any, self))

    def fill_null(self, default: Any) -> "CallExpr":
        """
        Replace null values with a default value.

        Args:
            default: The value to use when column is null

        Returns:
            Expression that replaces nulls with default

        Raises:
            ValueError: Raised when the query is built (``derive``,
                ``filter``, ...), not here: a default the value does not
                take, such as a string for a decimal of negative scale,
                which would be rounded to a multiple of its power of ten
                (``r.d.fill_null("1")`` on ``decimal128(10, -2)``; use
                ``Decimal(100)``, #296).

        Example:
            >>> t.derive(lambda r: {"email": r.email.fill_null("unknown@example.com")})
        """
        from .types import CallExpr

        return CallExpr("fill_null", (self._coerce(default),), {}, on=cast(Any, self))

    def is_null(self) -> "CallExpr":
        """
        Check if the value is null.

        Returns:
            Boolean expression that is True when value is null

        Example:
            >>> t.filter(lambda r: r.email.is_null())
        """
        from .types import CallExpr

        return CallExpr("is_null", (), {}, on=cast(Any, self))

    def is_not_null(self) -> "CallExpr":
        """
        Check if the value is not null.

        Returns:
            Boolean expression that is True when value is not null

        Example:
            >>> t.filter(lambda r: r.email.is_not_null())
        """
        from .types import CallExpr

        return CallExpr("is_not_null", (), {}, on=cast(Any, self))

    def is_in(self, values: list[Any]) -> "CallExpr":
        """
        Check if the value is contained in a list of values.

        Equivalent to SQL: column IN (val1, val2, val3). Each value is
        compared as ``==`` compares it, so on floats ``-0.0`` matches ``0.0``
        whatever the list's length.

        Args:
            values: The literal values to check membership against: Python
                constants of the types a literal takes, ``None`` included.

        Returns:
            Boolean expression that is True when value is in the list

        Raises:
            TypeError: A value is an expression, such as a column (#294).
                Compare a value of the same row with ``==``:
                ``(r.x == r.y) | r.x.is_in([3])``. For membership in
                another table, use a join or ``semi_join``.
            ValueError: Raised when the query is built (``filter``,
                ``derive``, ...), not here: a value the receiver does not
                take, such as a string for a decimal of negative scale,
                which would be rounded to it (``r.d.is_in(["1"])`` on
                ``decimal128(10, -2)``; use a ``Decimal``, #296), or a
                number for a date or timestamp.

        Example:
            >>> t.filter(lambda r: r.status.is_in(["active", "pending", "review"]))
            >>> t.filter(lambda r: r.age.is_in([18, 21, 65]))
        """
        from .types import CallExpr, LiteralExpr

        items = list(values)
        for position, item in enumerate(items):
            if isinstance(item, Expr) and not isinstance(item, LiteralExpr):
                raise _expression_item_error(self, items, position)
        coerced_values = [self._coerce(v) for v in items]
        return CallExpr("is_in", tuple(coerced_values), {}, on=cast(Any, self))

    def between(self, low: Any, high: Any) -> "BinOpExpr":
        """
        Check if the value is between low and high (inclusive).

        Equivalent to: (expr >= low) & (expr <= high), where both tests read
        one value: an expression holding ``rand()`` is drawn once per row.

        Args:
            low: Lower bound (inclusive)
            high: Upper bound (inclusive)

        Returns:
            Boolean expression that is True when value is in range

        Example:
            >>> t.filter(lambda r: r.price.between(10, 100))
            >>> t.filter(lambda r: r.age.between(18, 65))
        """
        # Both tests read one draw of a rand() in the receiver (#298).
        value = _pinned(self)
        return (value >= self._coerce(low)) & (value <= self._coerce(high))

    def cast(self, dtype: str) -> "CallExpr":
        """
        Cast the expression to a different data type.

        Supported types: "int32", "int64", "float32", "float64",
        "utf8", "string", "bool", "date32"

        The cast is computed wherever it is used, comparisons included: a
        value the target type cannot hold raises when the query runs, in a
        filter as in a derived column.

        Args:
            dtype: Target data type name

        Returns:
            Expression cast to the target type

        Example:
            >>> t.derive(price_str=lambda r: r.price.cast("utf8"))
            >>> t.derive(amount=lambda r: r.amount_str.cast("float64"))
        """
        from .types import CallExpr, LiteralExpr

        return CallExpr("cast", (LiteralExpr(dtype),), {}, on=cast(Any, self))

    def abs(self) -> "CallExpr":
        """
        Compute the absolute value.

        Returns:
            Expression with absolute value applied

        Example:
            >>> t.derive(abs_change=lambda r: (r.price - r.prev_price).abs())
        """
        from .types import CallExpr

        return CallExpr("abs", (), {}, on=cast(Any, self))

    def round(self, decimals: int = 0) -> "CallExpr":
        """
        Round to the specified number of decimal places.

        Args:
            decimals: Number of decimal places (default 0)

        Returns:
            Expression with rounding applied

        Raises:
            TypeError: decimals is not an int

        Example:
            >>> t.derive(rounded=lambda r: r.score.round(2))
        """
        from .types import CallExpr, LiteralExpr

        if isinstance(decimals, bool) or not isinstance(decimals, numbers.Integral):
            raise TypeError(
                f"round() decimals must be an int, got {type(decimals).__name__} ({decimals!r})"
            )
        return CallExpr("round", (LiteralExpr(int(decimals)),), {}, on=cast(Any, self))

    def floor(self) -> "CallExpr":
        """
        Round down to the nearest integer.

        Returns:
            Expression with floor applied

        Example:
            >>> t.derive(bucket=lambda r: r.value.floor())
        """
        from .types import CallExpr

        return CallExpr("floor", (), {}, on=cast(Any, self))

    def ceil(self) -> "CallExpr":
        """
        Round up to the nearest integer.

        Returns:
            Expression with ceiling applied

        Example:
            >>> t.derive(bucket=lambda r: r.value.ceil())
        """
        from .types import CallExpr

        return CallExpr("ceil", (), {}, on=cast(Any, self))

    def pct_change(self) -> "BinOpExpr":
        """
        Compute the percentage change from the previous row.

        Equivalent to ``(x - x.shift(1)) / x.shift(1)`` computed in float64:
        both values are cast to float64 first. The result is float64 for
        every numeric column, integer and decimal columns included, so it
        matches pandas' ``pct_change(fill_method=None)``: a decrease on an
        unsigned column is negative, and a previous value of 0 gives ``inf``
        (NaN when the value is 0 too) instead of raising as integer ``/``
        does. A NULL value or previous value gives NULL. An expression holding
        ``rand()`` is drawn once per row, so the three reads see one value
        on each row.

        Requires the table to be sorted. Common in financial analysis.

        Returns:
            Expression representing percentage change from previous row

        Example:
            >>> t.sort("date").derive(daily_return=lambda r: r.close.pct_change())
        """
        from .types import CallExpr

        # The three reads of the receiver read one draw of a rand() in it
        # (#298).
        value = _pinned(self)
        shifted = CallExpr("shift", (self._coerce(1),), {}, on=cast(Any, value))
        # In float64 throughout (#218): integer `/` raises on a zero divisor
        # where pct_change gives inf, and an unsigned difference would wrap.
        previous = shifted.cast("float64")
        return (value.cast("float64") - previous) / previous

    @staticmethod
    def _coerce(value: Any) -> Any:
        """
        Convert Python literals to LiteralExpr.

        Args:
            value: A Python value or Expr

        Returns:
            An Expr (unchanged if already Expr, wrapped in LiteralExpr otherwise)
        """
        if isinstance(value, Expr):
            return value
        from .types import LiteralExpr

        return cast(Any, LiteralExpr(value))

    def lookup(
        self, target_table: Any, column: str, join_key: str | None = None
    ) -> "LookupExpr":
        """
        Look up a value in another table, using this column as the join key.

        Fetches one column of a related table as a derived column: derive()
        left-joins the target on the key, so a key without a match gives NULL.
        The result keeps the table's sort_keys, and its rows come in the
        table's order, as derive()'s always do.
        The target must hold each key in one row at most. A key in more rows
        would repeat every input row that matches it, so the result raises
        instead when it executes, naming the key. A terminal that reads the
        whole result, count() included, raises whether or not an input row
        matches the key; head() may return its rows before the key's second
        row is read, and none of them repeats. NULL keys match nothing and
        may repeat.
        The lookup must be the derived column's whole expression and must be
        called on a column; derive() raises ValueError otherwise. To build on
        a looked-up value, or to look up a computed key, derive it as a column
        first and use it in a later derive(). Operations other than derive()
        do not accept a lookup.

        Args:
            target_table: The target table object (SeqFrame instance)
            column: Column name to fetch from the target table
            join_key: Column name in target table to join on (optional). By
                default, the key column's own name if the target has it,
                otherwise the target's first column

        Returns:
            A LookupExpr, to be the whole expression of a derived column

        Example:
            >>> orders = SeqFrame.read_csv("orders.csv")
            >>> products = SeqFrame.read_csv("products.csv")
            >>> enriched = orders.derive(
            ...     product_name=lambda r: r.product_id.lookup(products, "name")
            ... )
            >>> # Build on a looked-up value in a later derive()
            >>> priced = orders.derive(
            ...     price=lambda r: r.product_id.lookup(products, "price")
            ... ).derive(total=lambda r: r.price * r.quantity)
        """
        from .types import LookupExpr

        # Name the target by its identity: derive() finds a lookup's table by
        # this name, and tables read from files of the same name share _name.
        name = getattr(target_table, "_name", None) or "lookup_table"
        target_name = f"{name}_{id(target_table)}"

        return LookupExpr(
            on=cast(Any, self),
            target_table=target_table,
            target_name=target_name,
            target_columns=[column],
            join_key=join_key,
        )
