"""Core SeqFrame table class with data operations."""

from typing import Any, Callable, TYPE_CHECKING, cast

if TYPE_CHECKING:
    from .core import SeqFrame
    from .linking import LinkedTable
    from .partitioning import PartitionedTable, SQLPartitionedTable

from .expr import _lambda_to_expr
from ._typing import JoinHow

# Import mixin classes
from .io_ops import IOMixin
from .transforms import TransformMixin
from .joins import JoinMixin
from .aggregation import AggregationMixin
from .advanced_ops import SetOpsMixin, AdvancedOpsMixin
from .mutation_mixin import MutationMixin

try:
    from . import seqframe_core

    HAS_RUST_BINDING = True
except ImportError:
    seqframe_core = cast(Any, None)
    HAS_RUST_BINDING = False

# Maps Arrow/DataFusion type strings to Python-friendly names
_ARROW_TO_PYTHON: dict[str, str] = {
    "Int8": "int", "Int16": "int", "Int32": "int", "Int64": "int",
    "UInt8": "int", "UInt16": "int", "UInt32": "int", "UInt64": "int",
    "Float16": "float", "Float32": "float", "Float64": "float",
    "Boolean": "bool",
    "Utf8": "str", "LargeUtf8": "str", "string": "str",
    "Date32": "date", "Date64": "date",
    "int64": "int", "int32": "int", "float64": "float", "float32": "float",
    "bool": "bool",
}


class SeqFrame(
    IOMixin,
    TransformMixin,
    JoinMixin,
    AggregationMixin,
    SetOpsMixin,
    AdvancedOpsMixin,
    MutationMixin,
):
    """Python-visible SeqFrame wrapper backed by the native Rust kernel."""

    def __init__(self):
        if not HAS_RUST_BINDING:
            raise RuntimeError(
                "Rust extension seqframe_core not available. "
                "Please rebuild with `maturin develop`."
            )
        self._inner = seqframe_core.SeqFrameTable()
        self._schema_cache: dict[str, str] | None = None
        self._name: str | None = None  # Table name for lookup operations

    @property
    def _schema(self) -> dict[str, str]:
        """Column name -> type string, fetched lazily from the Rust kernel.

        Rust owns the authoritative Arrow schema (issue #93); Python only
        caches it per instance. Empty tables yield ``{}``, preserving the
        ``if not self._schema:`` "Schema not initialized" guards.
        """
        cache = self._schema_cache
        if cache is None:
            cache = self._inner.get_schema_dict()
            self._schema_cache = cache
        return cache

    @_schema.setter
    def _schema(self, value: dict[str, str]) -> None:
        # Migration-period compatibility: no in-package writers remain, but
        # external code that assigned _schema keeps working (cache override).
        self._schema_cache = value

    @property
    def _sort_keys(self) -> "list[tuple[str, bool]] | None":
        """Declared sort order [(column, is_desc), ...] from the Rust kernel.

        Not cached: reads are rare and the FFI call is microseconds. ``None``
        (not ``[]``) when unsorted, preserving ``if self._sort_keys:`` guards.
        """
        keys = self._inner.get_sort_keys()
        return keys if keys else None

    @classmethod
    def _from_inner(cls, inner: Any) -> "SeqFrame":
        """
        Create a SeqFrame instance from an already-initialized Rust SeqFrameTable.

        This is an internal helper used by operations that already have a fully
        loaded SeqFrameTable from Rust (e.g., read_csv, join, filter results).
        It bypasses the expensive __init__ that would create an unnecessary
        SessionContext and empty table.

        Args:
            inner: A fully initialized seqframe_core.SeqFrameTable instance

        Returns:
            SeqFrame instance wrapping the provided inner table
        """
        if not HAS_RUST_BINDING:
            raise RuntimeError(
                "Rust extension seqframe_core not available. "
                "Please rebuild with `maturin develop`."
            )
        # Create instance without calling __init__
        instance = cls.__new__(cls)
        instance._inner = inner
        instance._schema_cache = None
        instance._name = None
        return instance

    def show(self, n: int = 10) -> None:
        """
        Print the data as a pretty-printed ASCII table.

        Returns ``None`` (contract §7.9), so a notebook cell that ends in
        ``t.show()`` displays the table once. ``show()`` ends a chain: call it
        on the table you want to see, and keep the table to continue from.

        Args:
            n: Maximum number of rows to display (default 10)

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> t.show()
            >>> active = t.filter(lambda r: r.active)
            >>> active.show()
            >>> active.derive(upper=lambda r: r.name.s.upper()).show()
        """
        out = self._inner.show(n)
        print(out)

    def __repr__(self) -> str:
        """
        Return a string representation for REPL / notebook display.

        Shows table dimensions, column names with types, and a preview.

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> t  # Shows schema + preview
        """
        if not self._schema:
            return "SeqFrame(empty, no schema)"

        try:
            n_rows = self._inner.count()
        except Exception:
            n_rows = "?"

        n_cols = len(self._schema)
        header = f"SeqFrame(rows={n_rows}, cols={n_cols})"

        # Show column info
        col_info = ", ".join(
            f"{name}: {dtype}" for name, dtype in self._schema.items()
        )
        if len(col_info) > 120:
            col_info = col_info[:117] + "..."

        # Try to get a preview
        try:
            preview = self._inner.show(5)
        except Exception:
            preview = "(no data loaded)"

        return f"{header}\nColumns: [{col_info}]\n{preview}"

    def _repr_html_(self, n: int = 10) -> str:
        """Rich display for Jupyter/IPython.

        Wraps the native ASCII table (``self._inner.show(n)``) in a <pre> block,
        so it renders without a pandas/pyarrow dependency. Shows the first ``n``
        rows plus a dimensions caption.
        """
        import html as _html

        if not self._schema:
            return "<pre>SeqFrame(empty, no schema)</pre>"
        try:
            n_rows = self._inner.count()
        except Exception:
            n_rows = "?"
        try:
            preview = self._inner.show(n)
        except Exception:
            preview = "(no data loaded)"
        caption = f"SeqFrame({n_rows} rows &times; {len(self._schema)} cols)"
        return f"<div><pre>{_html.escape(preview)}</pre><small>{caption}</small></div>"

    def __iter__(self):
        """Iterate over rows as dictionaries (``for row in t: row['col']``).

        Materializes the whole table into memory (via ``to_dicts()``), matching
        Pandas/Polars ergonomics for small tables. For large data prefer
        ``to_cursor()`` to stream batches without full materialization.
        """
        return iter(self.to_dicts())

    def pipe(self, func: Callable[..., "SeqFrame"], *args: Any, **kwargs: Any) -> "SeqFrame":
        """
        Apply a function to this table, enabling functional composition in chains.

        Useful for inserting custom transformation steps into method chains.

        Args:
            func: A callable that takes a SeqFrame as its first argument
                  and returns a SeqFrame.
            *args: Additional positional arguments passed to func.
            **kwargs: Additional keyword arguments passed to func.

        Returns:
            The result of func(self, *args, **kwargs)

        Example:
            >>> def add_age_bucket(t):
            ...     return t.derive(bucket=lambda r: if_else(r.age > 30, "senior", "junior"))
            >>> t.filter(lambda r: r.active).pipe(add_age_bucket).show()
        """
        return func(self, *args, **kwargs)

    def to_pandas(self):
        """
        Convert the table to a pandas DataFrame.

        Returns:
            A pandas DataFrame containing the table data

        Requires pandas and pyarrow to be installed.

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> df = t.to_pandas()
        """
        try:
            import pandas as pd
        except ImportError:
            raise RuntimeError(
                "to_pandas() requires pandas. Install it with: pip install pandas"
            )

        pa_table = self.to_arrow()
        return pa_table.to_pandas()

    def to_arrow(self):
        """
        Convert the table to a PyArrow Table.

        Executes the lazy plan and hands the resulting batches to pyarrow over
        the Arrow C Data Interface: the buffers are shared, not serialized.

        Returns:
            A pyarrow.Table containing the table data

        Requires pyarrow to be installed.

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> arrow_table = t.to_arrow()
        """
        try:
            import pyarrow  # noqa: F401
        except ImportError:
            raise RuntimeError(
                "to_arrow() requires pyarrow. Install it with: pip install pyarrow"
            )

        return self._inner.to_arrow_reader().read_all()

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        """
        Arrow PyCapsule Interface: export this table as an Arrow stream.

        Lets any Arrow consumer read a SeqFrame directly, without going through
        ``to_arrow()``::

            pa.table(t)
            pa.RecordBatchReader.from_stream(t)
            duckdb.sql("SELECT ... FROM t")

        Semantics: the plan is prepared when this method is called and its
        batches are pulled lazily by the consumer, each call executes the
        plan anew and leaves this table untouched, and the consumer owns the
        execution stream (dropping it cancels execution). ``requested_schema``
        is validated: a request for different fields (another count, other
        names, another order) raises ``ValueError``; a request for another
        representation of the same fields (other types or encodings) is not
        honored and the stream carries the table's own schema, as the
        protocol allows. Execution errors are reported through the stream as
        the consumer's Arrow error type (``pyarrow.ArrowInvalid`` for
        pyarrow), not as ``RuntimeError``.

        Args:
            requested_schema: Optional ``arrow_schema`` capsule; must describe
                the table's own fields

        Raises:
            ValueError: If ``requested_schema`` names different fields
            TypeError: If ``requested_schema`` is not an ``arrow_schema`` capsule

        Returns:
            A PyCapsule named ``arrow_array_stream``
        """
        return self._inner.__arrow_c_stream__(requested_schema)

    def __len__(self) -> int:
        """
        Get the number of rows in the table.

        Returns:
            The count of rows

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> print(len(t))  # Number of rows
        """
        return self._inner.count()

    def count(self) -> int:
        """
        Return the number of rows in the table.

        Returns:
            Integer row count

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> n = t.filter(lambda r: r.status == "active").count()
        """
        return len(self)

    def explain_plan(self) -> tuple[str, str]:
        """Return optimized logical and physical plans for debugging."""
        return self._inner.explain_plan()

    def _explain_pipeline(self) -> dict[str, Any]:
        """Private pipeline diagnostics (#238); not a stable API.

        Plans the table as ``explain_plan()`` does, without executing it, and
        reports the result as data:

        - ``columns``: list of ``{"name", "dtype", "nullable"}``
        - ``sort_keys``: the declared order, as ``(column, descending)`` pairs
        - ``logical_plan`` / ``physical_plan``: the texts ``explain_plan()``
          returns
        - ``operators``: the physical plan's nodes root first, each
          ``{"name", "depth", "partitions"}`` (``partitions`` is the node's
          output partition count; for a file scan, its file groups)
        - ``operator_counts``: operator name -> occurrences in ``operators``

        Tests use ``operator_counts`` to assert plan shapes without searching
        plan text. The pipeline compiler (#229) adds its fields here as it
        lands; see ADR 0019.
        """
        return self._inner._explain_pipeline()

    def collect(self) -> "SeqFrame":
        """
        Materialize the lazy plan and return a new in-memory SeqFrame.

        Executes the pending pipeline once and snapshots the result into
        memory, so downstream operations reuse the computed data instead of
        re-executing the plan. Row order, schema, and sort metadata are
        preserved; the result is a normal SeqFrame and remains chainable.

        This matches Polars/PySpark collect() semantics. To get rows as a
        list of dictionaries (the old behavior of collect()), use to_dicts().

        Returns:
            A new SeqFrame backed by the materialized in-memory data

        Raises:
            MemoryError: If the dataset is too large to fit in memory
            ValueError: If execution fails

        Example:
            >>> result = t.filter(lambda r: r.age > 18).collect()
            >>> result.count()
            42
            >>> rows = result.to_dicts()
        """
        return SeqFrame._from_inner(self._inner.materialize())

    def to_dicts(self) -> list[dict[str, Any]]:
        """
        Materialize all rows as a list of dictionaries.

        Values are pyarrow's Python conversions (``as_py()``): NULL is
        ``None`` in every column, integer columns stay ``int`` even when they
        hold NULLs, and NaN stays a float ``nan``, distinct from ``None``.
        pandas is not needed, except that nanosecond timestamps come back as
        ``pandas.Timestamp`` when it is installed; without it, a value with
        sub-microsecond precision raises ``ValueError``.

        Returns:
            List of row dictionaries, where each dict maps column names to values

        Raises:
            MemoryError: If the dataset is too large to fit in memory
            ValueError: If execution fails

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> rows = t.filter(lambda r: r.age > 18).to_dicts()
            >>> for row in rows:
            ...     print(row["name"])
        """
        return self.to_arrow().to_pylist()

    @property
    def schema(self) -> dict[str, str]:
        """
        Return the table schema with column names and types.

        Returns:
            Dictionary mapping column names to their data types

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> print(t.schema)  # {"id": "Int64", "name": "Utf8", ...}
        """
        return self._schema.copy()

    @property
    def python_schema(self) -> dict[str, str]:
        """
        Return the table schema with Python-friendly type names.

        Maps Arrow/DataFusion internal type strings to familiar Python names:
        Int64 → int, Float64 → float, Utf8 → str, Boolean → bool, etc.

        Returns:
            Dictionary mapping column names to Python type names.
            Unknown types are returned as-is.

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> print(t.python_schema)  # {"id": "int", "name": "str", "score": "float"}
        """
        return {
            col: _ARROW_TO_PYTHON.get(dtype, dtype)
            for col, dtype in self._schema.items()
        }

    @property
    def columns(self) -> list[str]:
        """
        Return list of column names.

        Returns:
            List of column name strings

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> print(t.columns)  # ["id", "name", "age"]
        """
        return list(self._schema.keys())

    @property
    def dtypes(self) -> list[tuple[str, str]]:
        """
        Return list of (column_name, data_type) tuples.

        Returns:
            List of (name, type) tuples

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> print(t.dtypes)  # [("id", "Int64"), ("name", "Utf8"), ...]
        """
        return list(self._schema.items())

    @property
    def sort_keys(self) -> list[tuple[str, bool]] | None:
        """
        Get the current sort keys for this table.

        Returns the list of (column_name, is_descending) tuples representing
        the sort order, or None if the sort order is unknown.

        Every call that returns rows (``to_arrow``, ``to_pandas``,
        ``to_dicts``, iteration, ``show``, ``head``, ``tail``, ``slice``,
        ``search_first``, ``fold``, ``collect`` and the writers) returns them
        sorted by these keys, after any filter, derive or window. Rows tied
        on every key keep the order ``sort()`` gives them as far as its
        docstring says. The pairs do not record where NULL goes;
        ``is_sorted_by(..., nulls_last=...)`` checks that.

        Returns:
            List of (column_name, is_desc) tuples, or None if unknown

        Example:
            >>> t = SeqFrame.read_csv("data.csv").sort("date", "id")
            >>> t.sort_keys
            [('date', False), ('id', False)]
        """
        return self._sort_keys

    def is_sorted_by(
        self,
        *keys: str,
        desc: bool | list[bool] = False,
        nulls_last: bool | list[bool] = True,
    ) -> bool:
        """
        Check if this table is sorted by the specified keys.

        Uses prefix matching: if the table is sorted by ["a", "b", "c"],
        then is_sorted_by("a") and is_sorted_by("a", "b") both return True.

        Args:
            *keys: Column names to check (in order)
            desc: Expected descending flag(s). Can be:
                  - Single boolean: applies to all keys
                  - List of booleans: one per key
                  Default: False (all ascending)
            nulls_last: Expected NULL placement, one bool or one per key.
                  Default: True (NULL last)

        Returns:
            True if table is sorted by the specified keys with matching
            direction and NULL placement

        Raises:
            ValueError: If desc list length doesn't match number of keys

        Example:
            >>> t = SeqFrame.read_csv("data.csv").sort("date", "id")
            >>> t.is_sorted_by("date")  # True (prefix match)
            >>> t.is_sorted_by("date", "id")  # True (exact match)
        """
        if self._sort_keys is None:
            return False

        if not keys:
            return False

        if isinstance(desc, bool):
            desc_flags = [desc] * len(keys)
        elif isinstance(desc, list):
            if len(desc) != len(keys):
                raise ValueError(
                    f"desc list length ({len(desc)}) must match number of keys ({len(keys)})"
                )
            desc_flags = desc
        else:
            raise TypeError(f"desc must be bool or list, got {type(desc).__name__}")
        from .transforms import _per_key_flags

        nulls_last_flags = _per_key_flags(nulls_last, len(keys), "nulls_last")

        specs = self._inner.get_sort_specs()
        for i, key in enumerate(keys):
            if i >= len(specs):
                return False
            col, is_desc, is_nulls_last = specs[i]
            if (
                col != key
                or is_desc != desc_flags[i]
                or is_nulls_last != nulls_last_flags[i]
            ):
                return False

        return True

    def _capture_expr(self, fn: Callable) -> dict[str, Any]:
        """
        Capture and serialize an expression tree from a lambda.

        This internal method intercepts Python lambdas and converts them to
        serializable expression dicts without executing Python logic.

        Args:
            fn: Lambda function, e.g., lambda r: r.age > 18

        Returns:
            Serialized expression dict ready for Rust deserialization

        Raises:
            TypeError: If lambda doesn't return an Expr
            AttributeError: If lambda references a non-existent column
            ValueError: If schema is not initialized

        Example:
            >>> t = SeqFrame.read_csv("data.csv")
            >>> expr = t._capture_expr(lambda r: r.age > 18)
            >>> expr["type"]
            'BinOp'
        """
        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )
        return _lambda_to_expr(fn, self._schema)

    def link(
        self,
        target_table: "SeqFrame",
        on: Callable,
        as_: "str | None" = None,
        join_type: JoinHow = "inner",
        *,
        alias: "str | None" = None,
    ) -> "LinkedTable":
        """
        Link this table to another table as a deferred, prefix-aliased equi-join.

        Records the join condition and the target's alias and returns a
        :class:`LinkedTable` without executing anything. The joined schema is
        computed up front: target columns are namespaced as ``{alias}_{col}``
        and source columns keep their names. Any transform on the LinkedTable
        (``filter``/``select``/``derive``/...) builds the lazy join plan and
        returns a plain SeqFrame — so row semantics follow the join (unmatched
        rows and one-to-many fan-out are reflected). This is a lazy join, not
        a pointer/take structure.

        Args:
            target_table: The table to link to (products, categories, etc.)
            on: Lambda with two parameters that specifies the equi-join condition.
                E.g., lambda orders, products: orders.product_id == products.id
            as_: Alias prefixing every target column (e.g., as_="prod" exposes
                the target's ``name`` column as ``prod_name``).
            join_type: Type of join to perform. One of: "inner", "left", "right", "full"
                Default: "inner" (backward compatible)
            alias: Alias for as_, without the trailing underscore.
                Exactly one of as_/alias must be provided.

        Returns:
            A LinkedTable exposing target columns as ``{alias}_{col}``.

        Raises:
            ValueError: If schema is not initialized or join_type is invalid
            TypeError: If join condition is invalid, or tests a value against
                None with ``is`` / ``is not`` (filter nulls before or after
                the link instead)

        Example:
            >>> orders = SeqFrame.read_csv("orders.csv")
            >>> products = SeqFrame.read_csv("products.csv")
            >>> linked = orders.link(products,
            ...     on=lambda o, p: o.product_id == p.product_id,
            ...     alias="prod")
            >>> result = linked.select("id", "prod_name", "prod_price")
        """
        if alias is not None and as_ is not None:
            raise ValueError("Pass either as_ or alias, not both")
        if alias is not None:
            as_ = alias
        if as_ is None:
            raise ValueError("link() requires an alias: pass alias='name' (or as_='name')")

        valid_join_types = {"inner", "left", "right", "full"}
        if join_type not in valid_join_types:
            raise ValueError(
                f"Invalid join_type '{join_type}'. Must be one of: {valid_join_types}"
            )

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if not target_table._schema:
            raise ValueError(
                "Target table schema not initialized. Call read_csv() first."
            )

        from .linking import LinkedTable

        linked_table = LinkedTable(self, target_table, on, as_, join_type)
        return linked_table

    def partition(self, *args: Any, by: Callable | None = None) -> "PartitionedTable | SQLPartitionedTable":
        """
        Partition the table into groups based on columns or a key function.

        Unlike group_ordered() which handles consecutive groups, partition()
        groups all rows with the same key value regardless of their position
        in the table.

        The keys are the distinct values of the key columns (a tuple for
        several columns), found when the keys are first used. Each partition
        holds the rows whose key columns equal its key, compared as values of
        the columns' own types; a NULL key holds the NULL rows. A key is
        looked up as Python compares it, except that an aware ``datetime``
        is looked up by its instant, so the two occurrences of a repeated
        hour are two keys, and NaN is one key that any NaN finds and that
        holds every NaN row.

        Args:
            *args: Either column name(s) as strings, or a single callable.
                   - Strings: The key columns
                   - Callable: A lambda naming one column (lambda r: r.region)
            by: Alternative way to pass a callable for partitioning.
                (e.g., by=lambda r: r.region)

        Returns:
            A PartitionedTable that supports dict-like access and iteration.

        Raises:
            ValueError: If schema is not initialized, or the callable is not
                a single column. Also raised when the keys are first used if
                distinct keys convert to one Python value, as ``time64[ns]``
                values less than a microsecond apart do
            ColumnNotFoundError: If a name is not a column (a subclass of
                AttributeError)
            TypeError: If arguments are invalid

        Example:
            >>> t = SeqFrame.read_csv("sales.csv")
            >>> partitions = t.partition("region")
            >>> partitions = t.partition("year", "region")  # Multiple columns
            >>> partitions = t.partition(lambda r: r.region)
            >>> west_sales = partitions["West"]
        """
        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        from .partitioning import PartitionedTable, SQLPartitionedTable

        if by is not None:
            if not callable(by):
                raise TypeError(f"'by' must be callable, got {type(by).__name__}")
            return PartitionedTable(self, by)
        elif len(args) == 1 and callable(args[0]):
            return PartitionedTable(self, args[0])
        elif len(args) == 0:
            raise TypeError("partition() requires at least one argument")
        else:
            for col in args:
                if not isinstance(col, str):
                    raise TypeError(
                        f"Expected column name (str), got {type(col).__name__}. "
                        f"Use partition(by=func) for callable-based partitioning."
                    )
                if col not in self._schema:
                    from .exceptions import ColumnNotFoundError

                    raise ColumnNotFoundError(
                        f"Column '{col}' not found in schema. "
                        f"Available columns: {list(self._schema.keys())}"
                    )
            return SQLPartitionedTable(self, args)
