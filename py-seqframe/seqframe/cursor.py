"""Cursor: Streaming iterator for lazy batch-by-batch data processing.

This module provides a Python wrapper around SeqFrameCursor for processing
large datasets without loading everything into memory.
"""

from typing import Any, cast

try:
    from . import seqframe_core
    HAS_RUST_BINDING = True
except ImportError:
    seqframe_core = cast(Any, None)
    HAS_RUST_BINDING = False


class Cursor:
    """Lazy iterator over batches of data.

    Unlike SeqFrame which loads all data into memory, Cursor streams data
    in batches, enabling processing of datasets larger than RAM.

    Example:
        >>> for batch in SeqFrame.scan("large_file.csv"):
        ...     df = batch.to_pandas()
        ...     process(df)

        >>> # Or collect all at once (materializes to memory)
        >>> df = SeqFrame.scan("file.csv").to_pandas()
    """

    def __init__(self, rust_cursor: Any) -> None:
        """Initialize Cursor with a SeqFrameCursor instance.

        Args:
            rust_cursor: SeqFrameCursor from seqframe_core
        """
        if not HAS_RUST_BINDING:
            raise RuntimeError(
                "Rust extension seqframe_core not available. "
                "Please rebuild with `maturin develop`."
            )
        self._inner = rust_cursor
        self._schema = None  # Lazily populated

    def __iter__(self) -> "Cursor":
        """Return self as iterator."""
        return self

    def __next__(self) -> Any:
        """Fetch the next batch.

        The batch is handed over from Rust through the Arrow C Data Interface
        (shared buffers, no serialization) and remains valid after the cursor
        is dropped.

        Returns:
            PyArrow RecordBatch

        Raises:
            StopIteration: When stream is exhausted
        """
        batch = self._inner.next_batch()
        if batch is None:
            raise StopIteration
        return batch

    @property
    def schema(self) -> dict[str, str]:
        """Get the schema as a dict of {column_name: data_type}."""
        if self._schema is None:
            self._schema = dict(self._inner.get_schema())
        return self._schema

    @property
    def columns(self) -> list[str]:
        """Get column names."""
        return self._inner.get_column_names()

    @property
    def source(self) -> str:
        """Get the source file path."""
        return self._inner.get_source()

    @property
    def exhausted(self) -> bool:
        """Check if cursor is exhausted."""
        return self._inner.is_exhausted()

    def to_pandas(self) -> Any:
        """Materialize all remaining batches into a pandas DataFrame.

        Warning: This loads all remaining data into memory.

        Returns:
            pandas.DataFrame
        """
        import pyarrow as pa

        batches = list(self)
        if not batches:
            # Return empty DataFrame with schema
            import pandas as pd
            return pd.DataFrame(columns=self.columns)

        # Combine all batches into a table, then convert to pandas
        table = pa.Table.from_batches(batches)
        return table.to_pandas()

    def to_arrow(self) -> Any:
        """Materialize all remaining batches into a PyArrow Table.

        Warning: This loads all remaining data into memory.

        Returns:
            pyarrow.Table
        """
        import pyarrow as pa

        batches = list(self)
        if not batches:
            # Return empty table
            return pa.table({col: [] for col in self.columns})

        return pa.Table.from_batches(batches)

    def count(self) -> int:
        """Count all rows by iterating through the stream.

        Warning: This consumes the cursor.

        Returns:
            int: Total row count
        """
        total = 0
        for batch in self:
            total += batch.num_rows
        return total
