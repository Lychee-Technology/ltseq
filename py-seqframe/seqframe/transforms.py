"""Transform operations for SeqFrame: filter, select, derive, sort, distinct, slice."""

import sys
from collections.abc import Iterator
from typing import Any, Callable, TYPE_CHECKING, cast

from ._draws import kept_names, renamed, stage_draws, unstage
from ._typing import SeqFrameLike
if TYPE_CHECKING:
    from .core import SeqFrame

from .expr.transforms import (
    _invoke_row_lambda,
    _none_check_hint,
    _require_partition_by_column,
)
from .lookup import LookupMixin


# Computed sort keys cannot be represented in column-level sort metadata
# (sort() truncates at the first computed key), so a table sorted ONLY by
# computed keys still has no declared order. Guards append this hint so the
# error is actionable for users who literally just called .sort(lambda ...).
_COMPUTED_SORT_HINT = (
    " Note: computed sort keys (e.g. sort(lambda r: r.a * 2)) do not "
    "establish a declared order — derive the key as a column first, "
    "e.g. .derive(k=...).sort('k')."
)


def _window_sort_required_error() -> Exception:
    """Build the SortRequiredError raised when a window expression is used
    on a table with no defined row order (neither ``.sort()`` nor
    ``.assume_sorted()`` has been applied)."""
    from .exceptions import SortRequiredError

    return SortRequiredError(
        "Window functions that follow table order (shift, diff, rolling, "
        "cum_*, and a ranking function or .over() window without "
        "order_by=) require a defined row order. Call .sort(...) or "
        ".assume_sorted(...) before using them in derive(), or give the "
        "window its own order with .over(order_by=...)." + _COMPUTED_SORT_HINT
    )


def _pattern_sort_required_error(method: str) -> Exception:
    """Build the SortRequiredError ``search_pattern`` and
    ``search_pattern_count`` raise on a table with no declared row order."""
    from .exceptions import SortRequiredError

    return SortRequiredError(
        f"{method}() matches its steps on consecutive rows and therefore "
        "requires a declared row order, with or without partition_by. Call "
        ".sort(...) first, or .assume_sorted(...) if the data is already "
        "ordered." + _COMPUTED_SORT_HINT
    )


def _process_select_col(col: str | Callable, schema: dict[str, str]) -> dict[str, Any] | list[dict[str, Any]]:
    """Process a single column argument for select()."""
    if isinstance(col, str):
        if col not in schema:
            raise AttributeError(
                f"Column '{col}' not found in schema. "
                f"Available columns: {list(schema.keys())}"
            )
        return {"type": "Column", "name": col}
    elif callable(col):
        result = _invoke_row_lambda(col, schema)

        if isinstance(result, list):
            exprs = []
            for item in result:
                if hasattr(item, "serialize"):
                    exprs.append(item.serialize())
                else:
                    raise TypeError(
                        f"List items must be column expressions, got {type(item)}"
                    )
            return exprs
        elif hasattr(result, "serialize"):
            return result.serialize()
        else:
            raise TypeError(
                f"Lambda must return Expr(s) or list of Exprs, got {type(result)}"
                f"{_none_check_hint(result)}"
            )
    else:
        raise TypeError(
            f"select() argument must be str or callable, got {type(col).__name__}"
        )


def _extract_derive_cols(
    args: tuple[Any, ...],
    kwargs: dict[str, Callable],
    schema: dict[str, str],
    capture_expr_fn: Callable,
) -> dict[str, dict[str, Any]]:
    """Extract derived columns from derive() arguments."""
    if len(args) > 0:
        if len(args) > 1:
            raise TypeError(
                f"derive() takes at most 1 positional argument ({len(args)} given)"
            )
        if kwargs:
            raise TypeError(
                "derive() cannot use both positional argument and keyword arguments"
            )

        func = cast(Callable, next(iter(args)))
        if not callable(func):
            raise TypeError(
                f"derive() positional argument must be callable, got {type(func).__name__}"
            )

        expr_dict = capture_expr_fn(func)

        if expr_dict.get("type") == "Dict":
            derived_cols = {}
            for key_expr, value_expr in zip(
                expr_dict.get("keys", []), expr_dict.get("values", [])
            ):
                if key_expr.get("type") == "Literal":
                    col_name = key_expr.get("value", "")
                    derived_cols[col_name] = value_expr
                else:
                    raise ValueError("Dict keys in derive() must be string literals")
        else:
            derived_cols = {"_derived": expr_dict}
    else:
        derived_cols = {}
        for col_name, fn in kwargs.items():
            if not callable(fn):
                raise TypeError(
                    f"derive() argument '{col_name}' must be callable, "
                    f"got {type(fn).__name__}"
                )
            derived_cols[col_name] = capture_expr_fn(fn)

    return derived_cols


def _per_key_flags(value: Any, n_keys: int, name: str) -> list[bool]:
    """One flag per key from a bool for every key or a list of one per key."""
    if isinstance(value, bool):
        return [value] * n_keys
    if isinstance(value, list):
        if len(value) != n_keys:
            raise ValueError(
                f"{name} list length ({len(value)}) must match "
                f"number of keys ({n_keys})"
            )
        if not all(isinstance(v, bool) for v in value):
            raise TypeError(f"{name} list items must be bool")
        return value
    raise TypeError(f"{name} must be bool or list, got {type(value).__name__}")


def _collect_key_exprs(
    key_exprs: tuple | list,
    schema: dict[str, str],
    capture_expr_fn: Callable,
) -> list[dict[str, Any]]:
    """Collect key expressions from str or Callable arguments."""
    result = []
    for key_expr in key_exprs:
        if isinstance(key_expr, str):
            result.append({"type": "Column", "name": key_expr})
        elif callable(key_expr):
            expr_dict = capture_expr_fn(key_expr)
            result.append(expr_dict)
        else:
            raise TypeError(
                f"Argument must be str or callable, got {type(key_expr).__name__}"
            )
    return result



def _output_names(inner: Any, exprs: list[Any]) -> list[str]:
    """The name each expression takes in a projection of ``inner``, for
    those the plan can name."""
    names = []
    for expr in exprs:
        try:
            names.extend(inner.select([expr]).get_schema_dict())
        except Exception:
            continue
    return names


def _select_staged(inner: Any, exprs: list[Any]) -> tuple[Any, list[Any], dict[str, str]]:
    """Stage the draws of ``select``'s expressions: the staged table, the
    rewritten expressions and the renames that give each staged expression
    its own name back.

    A staged expression is named after its staged column until it is
    renamed, so that name must be none of the projection's other outputs
    (R3-F1 of #335's review): a column named ``__seqframe_draw_0 * Int64(2)``
    selected beside ``rand() * 2`` would otherwise make the projection
    ambiguous. Such a projection is staged again with other draw names.

    A duplicate the caller wrote is not the staging's: ``[x, x]`` for one
    pinned ``x = rand() ...`` stages both copies on the same draw, so no
    draw name tells them apart (R4-F1 of #335's review). It is left for the
    projection to report, as it is without a draw. Each retry excludes the
    names it tried, and a collision needs another output or column of that
    exact name, so the retries are also bounded by their number.
    """
    taken: set[str] = set()
    original: list[str] | None = None
    retries = len(exprs) + len(inner.get_schema_dict()) + 1
    while True:
        staged, rewritten, draws = stage_draws(inner, exprs, taken)
        renames = kept_names(inner, staged, exprs, rewritten)
        if not renames or not draws or retries <= 0:
            return staged, rewritten, renames
        if original is None:
            original = _output_names(inner, exprs)
        # A staged name another output also takes, or another staged
        # expression is renamed to; duplicates the caller wrote stay theirs.
        interim = _output_names(staged, rewritten)
        clash = set(renames.values()) | {
            n
            for n in renames
            if interim.count(n) > max(1, original.count(renames[n]))
        }
        if not clash & set(renames):
            return staged, rewritten, renames
        taken |= set(draws)
        retries -= 1


# Rows ``fold`` holds as Python objects at a time (#552).
_FOLD_BATCH_ROWS = 4096


def _always_converts(dtype: Any) -> bool:
    """Whether a type has no value that fails to convert to Python."""
    import pyarrow as pa

    types = pa.types
    return (
        types.is_integer(dtype)
        or types.is_floating(dtype)
        or types.is_boolean(dtype)
        or types.is_decimal(dtype)
        or types.is_null(dtype)
    )


def _converts_to_python(values: Any) -> bool:
    """Whether every value of a ``pyarrow.Array`` is known to convert to
    Python, decided without converting those that are slow to convert.

    ``False`` means "not known". pyarrow still decides, on a few values that
    stand for the rest.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    types = pa.types
    dtype = values.type
    if _always_converts(dtype):
        return True
    try:
        if types.is_string(dtype) or types.is_large_string(dtype) or types.is_string_view(dtype):
            values.to_pylist()  # quick, and fails on invalid UTF-8
            return True
        if types.is_dictionary(dtype):
            # Only the entries these rows refer to: the dictionary can be far
            # larger than the rows, and hold values none of them has.
            used = pc.call_function("unique", [values.indices]).drop_null()
            return _converts_to_python(values.dictionary.take(used))
        if types.is_map(dtype):
            entry = pa.struct([dtype.key_field, dtype.item_field])
            return _converts_to_python(values.cast(pa.list_(entry)))
        if types.is_struct(dtype):
            # A field name used twice has no dict. flatten() nulls the fields
            # of a null struct, which are not converted.
            names = [field.name for field in dtype]
            return len(set(names)) == len(names) and all(map(_converts_to_python, values.flatten()))
        if (
            types.is_list(dtype)
            or types.is_large_list(dtype)
            or types.is_fixed_size_list(dtype)
            or types.is_list_view(dtype)
            or types.is_large_list_view(dtype)
        ):
            return _converts_to_python(values.flatten())  # without null lists' items
        if not types.is_temporal(dtype) or types.is_interval(dtype):
            return False
        if getattr(dtype, "unit", None) == "ns":
            # pyarrow converts a part below a microsecond only with pandas.
            try:
                pa.scalar(1, dtype).as_py()
            except ValueError:
                raw = values.cast(pa.int64()).cast(pa.timestamp("ns"))
                raw.cast(pa.timestamp("us"))  # raises if any value has one
        # A value converts by its distance from a fixed point, so it can only
        # be too far out, and then so is an end of the array.
        raw = values.cast(pa.int64()) if types.is_duration(dtype) else values
        extremes = pc.call_function("min_max", [raw])
        ends = [extremes[end].cast(dtype).as_py() for end in ("min", "max")]
    except (ValueError, OverflowError, LookupError):
        return False
    except NotImplementedError:  # a step above that pyarrow lacks for this type
        return False
    if types.is_timestamp(dtype) and dtype.tz is not None:
        # A zone moves each value by its own offset, of less than a day, so
        # the ends must be clear of the limits: the years 1 to 9999, or 1677
        # to 2262 for the nanoseconds pandas holds.
        first, last = (1677, 2262) if dtype.unit == "ns" else (1, 9999)
        return all(end is None or first < end.year < last for end in ends)
    return True


def _split_rows(source: Any, size: int) -> list[Any]:
    """``source`` as ``pyarrow.Table`` views of at most ``size`` rows, without
    copying. One walk over the chunks: slicing the table for each part would
    count its chunks from the start every time."""
    import pyarrow as pa

    groups: list[list[Any]] = []
    room = 0
    for batch in source.to_batches(max_chunksize=size):
        if batch.num_rows == 0:
            continue
        if batch.num_rows > room:
            groups.append([])
            room = size
        groups[-1].append(batch)
        room -= batch.num_rows
    return [pa.Table.from_batches(group, source.schema) for group in groups]


def _has_dictionary(dtype: Any) -> bool:
    import pyarrow as pa

    return pa.types.is_dictionary(dtype) or any(
        _has_dictionary(dtype.field(index).type) for index in range(dtype.num_fields)
    )


def _join_chunks(column: Any) -> Any:
    """A ``pyarrow.ChunkedArray`` with its chunks joined, since each chunk adds
    a fixed cost to a conversion. Dictionaries stay apart: joining them would
    merge every entry, used or not. The cost of that on very short chunks is
    accepted, and listed in docs/reference/limitations.md."""
    import pyarrow as pa

    if column.num_chunks < 2 or _has_dictionary(column.type):
        return column
    return pa.table([column], names=["column"]).combine_chunks()["column"]


def _fold_rows(source: Any) -> Iterator[dict[str, Any]]:
    """The rows of a ``pyarrow.Table`` as dicts, converted in batches.

    A value that has no Python form raises here, before the first row is
    returned, so ``fold``'s callback never runs on part of such a table.
    """
    import pyarrow as pa

    if source.num_rows <= _FOLD_BATCH_ROWS:
        return iter(source.to_pylist())
    parts = _split_rows(source, _FOLD_BATCH_ROWS)
    # Column by column, as Table.to_pylist() converts, so that the first
    # error is the same one. The check is batched as well, to hold no more.
    for index, dtype in enumerate(source.schema.types):
        if _always_converts(dtype):
            continue
        for part in parts:
            for values in _join_chunks(part.column(index)).chunks:
                if not _converts_to_python(values):
                    values.to_pylist()

    def rows() -> Iterator[dict[str, Any]]:
        for part in parts:
            columns = [_join_chunks(column) for column in part.columns]
            yield from pa.Table.from_arrays(columns, schema=part.schema).to_pylist()

    return rows()


class _FoldRow:
    """Read-only view of a row passed to ``fold``'s callback.

    Supports both attribute access (``row.col``) — matching the expression DSL
    idiom used elsewhere in SeqFrame — and item access (``row["col"]``). Any
    attempt to mutate the row raises, so a callback cannot leak changes into the
    original columns of the output.
    """

    __slots__ = ("_data",)

    def __init__(self, data: dict[str, Any]) -> None:
        object.__setattr__(self, "_data", data)

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __getattr__(self, name: str) -> Any:
        try:
            return self._data[name]
        except KeyError:
            raise AttributeError(
                f"fold() row has no column '{name}'. "
                f"Available columns: {list(self._data.keys())}"
            ) from None

    def __setitem__(self, key: str, value: Any) -> None:
        raise TypeError("fold() row is read-only; return the new state instead of mutating the row")

    def __setattr__(self, name: str, value: Any) -> None:
        raise TypeError("fold() row is read-only; return the new state instead of mutating the row")

    def __contains__(self, key: str) -> bool:
        return key in self._data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def keys(self):
        return self._data.keys()

    def __iter__(self):
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def __repr__(self) -> str:
        return f"FoldRow({self._data!r})"


class TransformMixin(LookupMixin, SeqFrameLike):
    """Mixin class providing transform operations for SeqFrame."""

    def filter(self, predicate: Callable) -> "SeqFrame":
        """
        Filter rows matching the predicate.

        Args:
            predicate: Lambda that returns boolean expression.
                      E.g., lambda r: r.amount > 100

        Returns:
            New SeqFrame with filtered rows

        Raises:
            ValueError: If schema not initialized, or if the predicate
                compares values the planner refuses, such as a string with
                a decimal of negative scale, which would round it
                (``r.d == "1"``, or ``r.d == r.s`` for a string column
                ``s``, on ``decimal128(10, -2)``; #296)
            TypeError: If predicate invalid
            AttributeError: If column not found

        Example:
            >>> filtered = t.filter(lambda r: r.amount > 100)
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if not callable(predicate):
            raise TypeError(
                f"predicate must be callable, got {type(predicate).__name__}"
            )

        expr_dict = self._capture_expr(predicate)
        # One value per row for each rand() (#298).
        staged, (expr_dict,), draws = stage_draws(self._inner, [expr_dict])
        result_inner = unstage(staged.filter(expr_dict), draws)

        return SeqFrame._from_inner(result_inner)

    def select(self, *cols) -> "SeqFrame":
        """
        Project specified columns or expressions.

        ``sort_keys`` keeps the leading keys that are selected as plain
        columns and drops the rest from the first key that is not. The rows of
        the result still come in the input's full order; transforms after it
        keep only the order of the keys that remain.

        Args:
            *cols: Column names (str) or lambdas returning expressions

        Returns:
            New SeqFrame with selected columns

        Example:
            >>> t.select("id", "name")
            >>> t.select(lambda r: [r.id, r.name])
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        exprs = []
        selected_cols = set()

        for col in cols:
            result = _process_select_col(col, self._schema)

            if isinstance(result, list):
                for expr in result:
                    exprs.append(expr)
                    if expr.get("type") == "Column" and "name" in expr:
                        selected_cols.add(expr["name"])
            else:
                exprs.append(result)
                if result.get("type") == "Column" and "name" in result:
                    selected_cols.add(result["name"])

        # One value per row for each rand() (#298); the output holds only
        # the selected expressions, so the staged draws need no drop. Each
        # selected expression keeps the name it has without staging (R1-F3
        # of #413's review): `random()`, not the staged column's name.
        staged, rewritten, renames = _select_staged(self._inner, exprs)
        result_inner = renamed(staged.select(rewritten), renames)

        # Schema and sort metadata now come from the Rust kernel (issue #93);
        # select's sort-prefix retention lives in Rust's select_impl.
        return SeqFrame._from_inner(result_inner)

    def derive(self, *args, **kwargs: Callable) -> "SeqFrame":
        """
        Add or overwrite columns.

        Deriving an existing column name replaces that column in place
        (stable column order, no duplicates — Polars ``with_columns``
        semantics); the expression reads the ORIGINAL column values.
        Overwriting a sort key invalidates the declared sort order from
        that key onward (``sort_keys`` prefix-truncates); the rows of the
        result still come in the input's order, as ``select``'s do.

        Args:
            *args: Single callable returning dict of {col_name: expr}
            **kwargs: Mapping of column name to lambda

        Returns:
            New SeqFrame with derived columns

        Raises:
            ValueError: If schema not initialized, or, when ``derive`` is
                called, if an expression compares or fills a decimal of
                negative scale with a string, which would round the string
                to a multiple of that decimal's power of ten (#296): on
                ``decimal128(10, -2)``, ``r.d == "1"``, ``r.d == r.s`` for
                a string column ``s``, ``r.d.is_in(["1"])``,
                ``r.d.fill_null("1")``, ``coalesce(r.d, "1")`` and
                ``r.d.shift(1, default="1")`` are all refused. Write the value as a ``Decimal`` instead
                (``r.d.fill_null(Decimal(100))``). A string that the decimal
                is converted to, as in ``if_else(c, "1", r.d)``, whose
                result is a string, is kept.

        Example:
            >>> t.derive(tax=lambda r: r.price * 0.1)
            >>> t.derive(lambda r: {"tax": r.price * 0.1})
        """
        from .core import SeqFrame
        from .expr.types import LookupExpr

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        derived_cols = _extract_derive_cols(
            args, kwargs, self._schema, self._capture_expr
        )

        table = cast("SeqFrame", self)
        # Check for lookup expressions (method from LookupMixin)
        if any(self._contains_lookup(expr) for expr in derived_cols.values()):
            # Resolve lookups by joining their targets (method from LookupMixin)
            try:
                table, derived_cols = self._resolve_lookups(derived_cols)
            finally:
                # Always clear the registry once the lookups are resolved
                LookupExpr.clear_registry()

        has_window = table._has_window_functions(derived_cols)

        if table._has_implicit_order_window(derived_cols) and not table._sort_keys:
            raise _window_sort_required_error()
        # One value per row for each rand() (#298), under names no derived
        # column takes.
        names = list(derived_cols)
        staged, exprs, draws = stage_draws(
            table._inner, list(derived_cols.values()), taken=names
        )
        derived_cols = dict(zip(names, exprs))
        if has_window:
            result_inner = staged.derive_with_window_functions(derived_cols)
        else:
            result_inner = staged.derive(derived_cols)

        result = SeqFrame._from_inner(unstage(result_inner, draws))
        # A lookup's join adds every target column, under names no input or
        # derived column has (_resolve_lookups); drop them all.
        joined = [col for col in table._schema if col not in self._schema]
        return result.drop(*joined) if joined else result

    # Alias for discoverability (Polars users expect with_columns)
    with_columns = derive

    def rename(self, mapping: dict[str, str] | None = None, **kwargs: str) -> "SeqFrame":
        """
        Rename columns.

        Accepts either a dict mapping old names to new names, or keyword
        arguments where each key is the old name and the value is the new name.

        Args:
            mapping: Dictionary of {old_name: new_name}
            **kwargs: old_name=new_name keyword arguments

        Returns:
            New SeqFrame with renamed columns

        Raises:
            ValueError: If schema not initialized
            KeyError: If any old column name not found in schema

        Example:
            >>> t.rename({"user_id": "uid", "event_time": "ts"})
            >>> t.rename(user_id="uid", event_time="ts")
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        renames = {}
        if mapping is not None:
            if not isinstance(mapping, dict):
                raise TypeError(
                    f"mapping must be a dict, got {type(mapping).__name__}"
                )
            renames.update(mapping)
        renames.update(kwargs)

        if not renames:
            raise ValueError("rename() requires at least one column mapping")

        # Validate all old names exist
        for old_name in renames:
            if old_name not in self._schema:
                raise KeyError(
                    f"Column '{old_name}' not found in schema. "
                    f"Available columns: {list(self._schema.keys())}"
                )

        # Rust remaps sort metadata to the new names (a plain aliased select
        # cannot know it's a rename and would drop the renamed sort columns).
        result_inner = self._inner.rename_columns(renames)
        return SeqFrame._from_inner(result_inner)

    def drop(self, *cols: str) -> "SeqFrame":
        """
        Remove specified columns from the table.

        Args:
            *cols: Column names to drop

        Returns:
            New SeqFrame without the specified columns

        Raises:
            ValueError: If schema not initialized or no columns specified
            KeyError: If any column not found in schema

        Example:
            >>> t.drop("temp_col", "debug_col")
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if not cols:
            raise ValueError("drop() requires at least one column name")

        cols_to_drop = set(cols)

        # Validate all columns exist
        for col in cols_to_drop:
            if col not in self._schema:
                raise KeyError(
                    f"Column '{col}' not found in schema. "
                    f"Available columns: {list(self._schema.keys())}"
                )

        # Build select expressions for remaining columns
        remaining_cols = [
            col for col in self._schema if col not in cols_to_drop
        ]

        if not remaining_cols:
            raise ValueError("Cannot drop all columns")

        select_exprs = [
            {"type": "Column", "name": col} for col in remaining_cols
        ]

        result_inner = self._inner.select(select_exprs)

        # Rust keeps the longest surviving prefix of the sort keys.
        return SeqFrame._from_inner(result_inner)

    def _has_window_functions(self, derived_cols: dict[str, Any]) -> bool:
        """Check if derived columns contain window functions."""

        def check_expr(expr: dict[str, Any]) -> bool:
            if not isinstance(expr, dict):
                return False
            expr_type = expr.get("type", "")
            if expr_type == "Window":
                return True
            if expr_type == "Call":
                func = expr.get("func", "")
                if func in ("shift", "diff", "rolling", "cum_sum", "cum_max", "cum_min"):
                    return True
                if check_expr(expr.get("on") or {}):
                    return True
                for arg in expr.get("args", []):
                    if check_expr(arg):
                        return True
            elif expr_type == "BinOp":
                if check_expr(expr.get("left", {})):
                    return True
                if check_expr(expr.get("right", {})):
                    return True
            elif expr_type == "UnaryOp":
                if check_expr(expr.get("operand", {})):
                    return True
            return False

        for expr in derived_cols.values():
            if check_expr(expr):
                return True
        return False

    def _has_implicit_order_window(self, derived_cols: dict[str, Any]) -> bool:
        """Check for window functions that depend on the table's row order.

        These are shift/diff/rolling/cumulative expressions, and ranking
        functions whose ``.over()`` has no ``order_by``: unlike a window with
        its own ``.over(order_by=...)``, they are only well-defined once the
        table has a defined order, so they require a prior ``.sort()`` /
        ``.assume_sorted()``.
        """

        def check_expr(expr: dict[str, Any]) -> bool:
            if not isinstance(expr, dict):
                return False
            expr_type = expr.get("type", "")
            if expr_type == "Window":
                # A .over() window is self-ordering only when it carries its own
                # order_by. A sequence window with order_by=None — e.g.
                # shift(1).over(partition_by=g) — still falls back to table order
                # in the Rust planner (window_native.rs::convert_window_sequence),
                # so it stays row-order bound and requires a prior .sort().
                if expr.get("order_by") is not None:
                    return False
                # A ranking function without order_by ranks in table order
                # too; without one DataFusion fails with an internal error
                # ("ORDER BY column cannot be empty", #312).
                inner = expr.get("expr") or {}
                if inner.get("type") == "Call" and inner.get("func") in (
                    "row_number", "rank", "dense_rank", "ntile"
                ):
                    return True
                return check_expr(inner)
            if expr_type == "Call":
                func = expr.get("func", "")
                if func in ("shift", "diff", "rolling", "cum_sum", "cum_max", "cum_min"):
                    return True
                if check_expr(expr.get("on") or {}):
                    return True
                for arg in expr.get("args", []):
                    if check_expr(arg):
                        return True
            elif expr_type == "BinOp":
                if check_expr(expr.get("left", {})):
                    return True
                if check_expr(expr.get("right", {})):
                    return True
            elif expr_type == "UnaryOp":
                if check_expr(expr.get("operand", {})):
                    return True
            return False

        for expr in derived_cols.values():
            if check_expr(expr):
                return True
        return False

    def sort(
        self,
        *keys: str | Callable,
        desc: bool | list[bool] = False,
        descending: bool | list[bool] | None = None,
        nulls_last: bool | list[bool] = True,
    ) -> "SeqFrame":
        """
        Sort by one or more keys.

        The sort is stable: rows equal on every key keep the order they had
        in the input, on any number of batches, files or partitions.

        NULL goes last in either direction, or first with
        ``nulls_last=False``. Floats are ordered by value with every NaN,
        whatever its sign bit, above ``+inf``, and ``-0.0`` equal to
        ``0.0``, so the two zeros keep their input order. Window
        ``.over(order_by=...)`` and the ranking functions order the same way.

        The column keys become the declared order (``sort_keys``). Every call
        that returns rows returns them in that order, whatever filters,
        derives or windows follow the sort. The order of rows tied on every
        key, and the values of windows that read it, hold where the sorted
        table is read directly; through ``filter``, ``select`` and computed
        ``derive`` steps; and through windows over the table's order
        (``shift``, ``cum_sum``, ...) taken straight after the sort or after
        filters, up to a ``select`` or a read. Elsewhere such rows may be
        read and returned in another order among themselves (#562): by a
        window with ``partition_by`` or its own ``order_by``, and, on more
        than one partition, by a window after a computed ``derive`` or a
        ``filter`` or ``derive`` after a window, or after ``head`` or
        ``slice`` (#585). ``docs/reference/limitations.md`` lists every known
        case. To depend on their order there, add a tie-breaking key such as
        a row index column.

        Computed keys (e.g. ``lambda r: r.a * 2``) sort the data physically
        but cannot be tracked as declared order: sort metadata truncates at
        the first computed key, so a computed-only sort declares no order and
        ordered APIs (``cum_sum``, ``group_ordered``, window expressions)
        will still raise ``SortRequiredError``. The rows come back in a
        computed key's order only when read straight after the sort. Once
        another transform follows, only the column keys before the first
        computed one are kept, and the order of rows tied on them is
        unspecified. Derive the key as a column first
        (``.derive(k=...).sort("k")``) to keep its order.

        Args:
            *keys: Column names or expressions to sort by
            desc: Descending flag(s) - single bool or list per key
            descending: Alias for desc
            nulls_last: Whether NULL goes last (the default) or first -
                single bool or list per key

        Returns:
            Sorted SeqFrame with tracked sort keys

        Example:
            >>> t.sort("date", "id", desc=[False, True])
            >>> t.sort("score", descending=True, nulls_last=False)
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if descending is not None:
            desc = descending

        if isinstance(desc, bool):
            desc_list = [desc] * len(keys)
        elif isinstance(desc, list):
            desc_list = desc
            if len(desc_list) != len(keys):
                raise ValueError(
                    f"desc list length ({len(desc_list)}) must match "
                    f"number of keys ({len(keys)})"
                )
        else:
            raise TypeError(f"desc must be bool or list, got {type(desc).__name__}")
        nulls_last_list = _per_key_flags(nulls_last, len(keys), "nulls_last")

        key_exprs = _collect_key_exprs(keys, self._schema, self._capture_expr)
        # One value per row for each rand() in a computed key (R1-F2 of
        # #413's review): the rows are ordered by the draws they keep.
        staged, key_exprs, draws = stage_draws(self._inner, key_exprs)
        result_inner = unstage(
            staged.sort(key_exprs, desc_list, nulls_last_list), draws
        )

        # Rust captures the sort specs (column + direction) itself.
        return SeqFrame._from_inner(result_inner)

    def assume_sorted(
        self,
        *keys: str | Callable,
        desc: bool | list[bool] = False,
        nulls_last: bool | list[bool] = True,
    ) -> "SeqFrame":
        """
        Declare that data is already sorted by the given keys.

        Sets sort metadata without physically sorting. Use when reading
        pre-sorted data (e.g., pre-sorted Parquet files) to skip the
        sort overhead while enabling window functions and the Arrow
        shift fast path.

        The caller is responsible for ensuring the data is actually
        sorted in the declared order. Incorrect metadata will produce
        wrong results.

        On a table read straight from Parquet the declaration is metadata
        only. Any other table (CSV, in-memory, or the result of a
        transform) is collected, in its declared order if it has one and
        otherwise on one partition, which reads each file, row group and
        batch in order. The declaration then describes the rows in that
        order.

        Like sort(), the declared order truncates at the first computed
        key — only leading plain-column keys count.

        The order declared is ``sort()``'s: NULL last unless
        ``nulls_last=False``, and every NaN above ``+inf``.

        Args:
            *keys: Column names declaring the sort order
            desc: Descending flag(s) - single bool or list per key
            nulls_last: Whether NULL is last (the default) or first -
                single bool or list per key

        Returns:
            SeqFrame with sort metadata set (same underlying data)

        Example:
            >>> t = SeqFrame.read_parquet("presorted.parquet")
            >>> t = t.assume_sorted("userid", "eventtime")
            >>> t.is_sorted_by("userid")  # True
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() or read_parquet() first."
            )

        if isinstance(desc, bool):
            desc_list = [desc] * len(keys)
        elif isinstance(desc, list):
            desc_list = desc
            if len(desc_list) != len(keys):
                raise ValueError(
                    f"desc list length ({len(desc_list)}) must match "
                    f"number of keys ({len(keys)})"
                )
        else:
            raise TypeError(f"desc must be bool or list, got {type(desc).__name__}")
        nulls_last_list = _per_key_flags(nulls_last, len(keys), "nulls_last")

        key_exprs = _collect_key_exprs(keys, self._schema, self._capture_expr)
        result_inner = self._inner.assume_sorted(key_exprs, desc_list, nulls_last_list)

        return SeqFrame._from_inner(result_inner)

    def fold(
        self,
        fn: Callable[[Any, "_FoldRow"], Any],
        *,
        init: Any,
        into: str,
        partition_by: "str | None" = None,
    ) -> "SeqFrame":
        """
        Ordered stateful accumulation (fold / scan-left).

        Walks the rows in their current order, threading a running ``state``
        through ``fn(state, row)`` and appending the result as a new column
        ``into``. This expresses compounding, running balances, and small
        state machines that window functions cannot — the classic SPL-style
        capability.

        **Execution path**: unlike expressions (which push down to the Rust
        engine), ``fold`` runs a Python callback per row, so it executes the
        whole table, holds it as Arrow data and loses laziness. The rows
        become Python objects a batch at a time, but the state after each row
        is kept to build ``into``. A value that has no Python form (a date
        after the year 9999, a timestamp in an unknown time zone) raises
        before ``fn`` is first called. Prefer expression
        forms (``cum_sum``, ``shift``, ``when``) when they can express the
        computation; reach for ``fold`` only when genuinely sequential state
        is required. On large tables this is the slow path.

        The state is what ``fn`` returns each step; only the value written to
        ``into`` is materialized (the state and the ``into`` value are the same
        object here — return the value you want stored). Requires a prior
        ``sort()``/``assume_sorted()`` so the accumulation order is defined.

        Args:
            fn: ``fn(state, row) -> new_state``. ``row`` is a read-only view of
                the current row supporting both attribute (``row.rate``) and
                item (``row["rate"]``) access; mutating it raises. ``new_state``
                is stored in ``into`` and carried to the next row.
            init: Initial state, used before the first row of each partition.
            into: Name of the appended column holding the running state.
            partition_by: Optional column name; the state resets to ``init`` at
                the start of each partition (partitions follow first-seen order).

        Returns:
            A new in-memory SeqFrame: the original rows in order, plus ``into``.

        Example:
            >>> # Compounding return
            >>> t.sort("date").fold(
            ...     lambda s, r: s * (1 + r.rate),
            ...     init=1.0,
            ...     into="cum_return",
            ... )
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )
        if not callable(fn):
            raise TypeError(f"fold() fn must be callable, got {type(fn).__name__}")
        if not isinstance(into, str) or not into:
            raise ValueError("fold() requires a non-empty 'into' column name")
        if into in self._schema:
            raise ValueError(
                f"fold() 'into' column '{into}' already exists in the schema"
            )
        if not self._sort_keys:
            from .exceptions import SortRequiredError

            raise SortRequiredError(
                "fold() requires a defined row order. Call .sort(...) "
                "(or .assume_sorted(...)) before fold()."
            )
        if partition_by is not None and partition_by not in self._schema:
            raise ValueError(
                f"fold() partition_by column '{partition_by}' not found in schema. "
                f"Available columns: {list(self._schema.keys())}"
            )

        import copy

        import pyarrow as pa

        # The rows only feed ``fn``; the result keeps the source Arrow table,
        # so the original columns keep their exact types (an all-NULL Int64
        # column, Decimal128 precision, nanosecond timestamps) instead of
        # being re-inferred from Python values.
        source = self.to_arrow()
        rows = _fold_rows(source)
        values: list[Any] = []

        if partition_by is None:
            state = copy.deepcopy(init)
            for row in rows:
                state = fn(state, _FoldRow(row))
                values.append(state)
        else:
            states: dict[Any, Any] = {}
            for row in rows:
                key = row.get(partition_by)
                # Each partition gets its own fresh copy of ``init`` so mutable
                # initial state (list/dict/object) is never shared across groups.
                state = states[key] if key in states else copy.deepcopy(init)
                state = fn(state, _FoldRow(row))
                states[key] = state
                values.append(state)

        # The new column's type comes from the produced values; with no
        # value to infer from (no rows, or only None) it is Float64.
        if any(v is not None for v in values):
            into_column = pa.array(values)
        else:
            into_column = pa.array(values, pa.float64())

        result = SeqFrame.from_arrow(source.append_column(into, into_column))
        # The accumulation preserved input order; re-declare it so downstream
        # window ops keep working without a redundant physical sort.
        specs = self._inner.get_sort_specs()
        if specs:
            return result.assume_sorted(
                *[c for c, _, _ in specs],
                desc=[d for _, d, _ in specs],
                nulls_last=[n for _, _, n in specs],
            )
        return result

    def distinct(self, *key_exprs: str | Callable) -> "SeqFrame":
        """
        Deduplicate rows by key columns.

        Args:
            *key_exprs: Key columns for deduplication.
                       If empty, deduplicate by all columns.

        Returns:
            Deduplicated SeqFrame

        Example:
            >>> unique = t.distinct("customer_id")
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        exprs = _collect_key_exprs(key_exprs, self._schema, self._capture_expr)
        result_inner = self._inner.distinct(exprs)

        return SeqFrame._from_inner(result_inner)

    def slice(self, offset: int = 0, length: int | None = None) -> "SeqFrame":
        """
        Select a contiguous row range.

        Args:
            offset: Starting row (0-based)
            length: Number of rows (None means to the end)

        Returns:
            Sliced SeqFrame

        Example:
            >>> t.slice(offset=10, length=5)
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if offset < 0:
            raise ValueError(f"offset must be non-negative, got {offset}")
        if length is not None and length < 0:
            raise ValueError(f"length must be non-negative, got {length}")

        result_inner = self._inner.slice(offset, length)

        return SeqFrame._from_inner(result_inner)

    def head(self, n: int = 10) -> "SeqFrame":
        """
        Return the first n rows.

        Args:
            n: Number of rows to return (default 10)

        Returns:
            SeqFrame with first n rows

        Raises:
            ValueError: If n is negative

        Example:
            >>> top_10 = t.sort("score", desc=True).head(10)
        """
        if n < 0:
            raise ValueError(f"n must be non-negative, got {n}")
        return self.slice(offset=0, length=n)

    def tail(self, n: int = 10) -> "SeqFrame":
        """
        Return the last n rows.

        The rows are the last in table order: the declared order, or, on a
        table without one, the order its rows are read in on one partition.
        Like the other transforms, tail() executes nothing; reading the
        result reads the input once and keeps at most n rows of it, plus
        one batch.

        Args:
            n: Number of rows to return (default 10)

        Returns:
            SeqFrame with last n rows

        Raises:
            ValueError: If n is negative

        Example:
            >>> recent = t.sort("date").tail(5)
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )
        if n < 0:
            raise ValueError(f"n must be non-negative, got {n}")
        # No table holds more rows than the largest native size.
        return SeqFrame._from_inner(self._inner.tail(min(n, sys.maxsize)))

    def search_pattern(self, *step_predicates: Callable, partition_by: str | None = None) -> "SeqFrame":
        """
        Find rows where consecutive rows match a sequence of predicates.

        Each step predicate is a lambda evaluated against successive rows.
        With partition_by, the pattern cannot cross partition boundaries.
        A step matches a row where its predicate is TRUE, as in filter():
        NULL is no match, and &, | and ~ follow SQL's three-valued logic,
        so NULL | TRUE matches.

        "Successive" follows the table's declared order, so the table needs
        one: call sort() first, or assume_sorted() on data already in order.
        partition_by does not replace it, and a computed sort key declares
        none (derive the key as a column and sort by that).

        Returns the rows where step 1 matched (i.e., row i where
        step1(i), step2(i+1), ..., stepN(i+N-1) all match).

        Args:
            *step_predicates: Lambda predicates for each step in the pattern.
                             E.g., lambda r: r.url.s.starts_with("http://example.com")
            partition_by: Optional column name for partitioning. A
                         partition is a run of adjacent rows, in table
                         order, with equal keys; a NULL key equals NULL
                         and no value, -0.0 equals 0.0, and every NaN
                         equals every NaN. Pattern matching does not cross
                         partition boundaries. A key that recurs after
                         another key starts a new partition, so keys
                         [NULL, 0, NULL] are three partitions; sort by
                         the key first, as in t.sort("userid", "ts"),
                         to make each key one partition.

        Returns:
            New SeqFrame with matching rows

        Raises:
            SortRequiredError: If the table has no declared order
                (``sort_keys`` is None).

        Example:
            >>> # Find 3-step URL funnel
            >>> matches = t.sort("userid", "ts").search_pattern(
            ...     lambda r: r.url.s.starts_with("http://example.com/landing"),
            ...     lambda r: r.url.s.starts_with("http://example.com/product"),
            ...     lambda r: r.url.s.starts_with("http://example.com/checkout"),
            ...     partition_by="userid"
            ... )
            >>> print(matches.count())
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() or read_parquet() first."
            )

        if not step_predicates:
            raise ValueError("search_pattern requires at least one step predicate")
        if partition_by is not None:
            _require_partition_by_column(partition_by, self._schema)

        step_dicts = [self._capture_expr(p) for p in step_predicates]
        # Checked after the arguments, so an unknown column is reported first,
        # and with partition_by too: it does not order the rows of a partition.
        if not self._sort_keys:
            raise _pattern_sort_required_error("search_pattern")
        # One value per row for each rand() (R1-F2 of #413's review).
        staged, step_dicts, draws = stage_draws(self._inner, step_dicts)
        result_inner = unstage(staged.search_pattern(step_dicts, partition_by), draws)

        return SeqFrame._from_inner(result_inner)

    def search_pattern_count(self, *step_predicates: Callable, partition_by: str | None = None) -> int:
        """
        Count rows where consecutive rows match a sequence of predicates.

        Optimized version of search_pattern(...).count() that avoids
        collecting the full table — only collects the columns needed
        for predicate evaluation. Like search_pattern(), it needs a declared
        order: call sort() first, or assume_sorted() on data already in order.

        Args:
            *step_predicates: Lambda predicates for each step in the pattern.
            partition_by: Optional column name for partitioning, as in
                search_pattern(): a partition is a run of adjacent rows
                with equal keys, a NULL key equals NULL and no value, and
                a match does not cross partitions.

        Returns:
            Number of matching pattern instances

        Raises:
            SortRequiredError: If the table has no declared order
                (``sort_keys`` is None).

        Example:
            >>> count = t.sort("userid", "ts").search_pattern_count(
            ...     lambda r: r.url.s.starts_with("http://example.com/landing"),
            ...     lambda r: r.url.s.starts_with("http://example.com/product"),
            ...     lambda r: r.url.s.starts_with("http://example.com/checkout"),
            ...     partition_by="userid"
            ... )
        """
        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() or read_parquet() first."
            )

        if not step_predicates:
            raise ValueError("search_pattern_count requires at least one step predicate")
        if partition_by is not None:
            _require_partition_by_column(partition_by, self._schema)

        step_dicts = [self._capture_expr(p) for p in step_predicates]
        if not self._sort_keys:
            raise _pattern_sort_required_error("search_pattern_count")
        # One value per row for each rand() (R1-F2 of #413's review).
        staged, step_dicts, _ = stage_draws(self._inner, step_dicts)
        return staged.search_pattern_count(step_dicts, partition_by)
