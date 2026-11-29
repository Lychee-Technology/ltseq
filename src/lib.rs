use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema, SchemaRef};
use datafusion::arrow::pyarrow::IntoPyArrow;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::DFSchema;
use datafusion::datasource::file_format::options::ReadOptions;
use datafusion::datasource::MemTable;
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::displayable;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::*;
use pyo3::exceptions::PyFileNotFoundError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

// Module declarations - Organized for better maintainability
pub(crate) mod arrow_ffi; // Arrow C Data Interface boundary with pyarrow (issue #143)
pub(crate) mod cursor; // Streaming cursor for lazy iteration
pub(crate) mod engine; // DataFusion session and Tokio runtime
mod error;
pub(crate) mod float_statistics; // Parquet scans that read no float statistics (issue #291)
pub(crate) mod format; // Formatting and display functions
pub(crate) mod gil; // GIL release boundary for heavy execution (issue #142)
#[cfg(feature = "m0")]
pub(crate) mod m0; // Prototypes priced by the #251 measurements (feature `m0`)
pub(crate) mod metadata; // SortSpec and sort-metadata helpers
pub(crate) mod ops; // Table operations grouped by category
pub(crate) mod order_key; // The value a float sorts by in §9.4's order (#268)
pub(crate) mod python_glob; // Python's glob.glob, for a reader's glob (issue #261)
pub(crate) mod rewrite_guard; // Guards of the rewrites rated Restricted (issue #273)
#[cfg(all(test, not(feature = "m0")))]
mod rule_inventory; // Every optimizer rule a session runs is rated (issue #273)
pub(crate) mod source; // File sources listed at the call (issue #262)
pub(crate) mod stack; // Stack for planning deep expressions (issue #335)
pub(crate) mod stored_zones; // Zones of Parquet timestamps stored in another unit (issue #362)
pub(crate) mod transpiler; // PyExpr to DataFusion transpilation
mod types; // PyExpr deserialization

// Re-exports for internal use
use crate::engine::{create_session_context, RUNTIME};
use crate::gil::detached;
use crate::types::{dict_to_py_expr, PyExpr};
pub(crate) use error::LtseqError;
pub(crate) use format::format_table;
pub(crate) use metadata::SortSpec;

/// Deserialize a list of serialized expression dicts under the GIL, so the
/// resulting pure-Rust `PyExpr`s can be handed to a detached execution.
fn parse_exprs(dicts: &[Bound<'_, PyDict>]) -> PyResult<Vec<PyExpr>> {
    stack::parse_each(dicts, |d| dict_to_py_expr(d).map_err(PyErr::from))
}

/// [`source::read_files`] with the GIL released. A path that names no file
/// raises `FileNotFoundError` naming it (#261); any other failure raises the
/// error `failed` makes of it. With the table comes the absolute path of the
/// one file it lists when `path` is that file's local path, and `None` for a
/// directory, a glob or a URL, a `file` URL included
/// ([`source::ParquetSource`]).
fn read_source<'a>(
    py: Python<'_>,
    session: &SessionContext,
    path: &str,
    options: impl ReadOptions<'a> + Send,
    failed: impl FnOnce(DataFusionError) -> LtseqError,
) -> PyResult<(DataFrame, Option<String>)> {
    let read = detached(py, || {
        Ok(RUNTIME.block_on(source::read_files(session, path, options)))
    })?;
    read.map_err(|e| match e {
        source::ReadError::NotFound(message) => PyFileNotFoundError::new_err(message),
        source::ReadError::Failed(e) => failed(e).into(),
    })
}

/// LTSeqTable: Holds DataFusion SessionContext and loaded data
/// This is the core Rust kernel backing LTSeq
#[pyclass]
pub struct LTSeqTable {
    session: Arc<SessionContext>,
    // `None` only for a table that was never loaded (`unloaded`), and then
    // `schema` is `None` too. Every result table, zero-row ones included, has
    // a plan, so `require_df` failing always means "never loaded".
    dataframe: Option<Arc<DataFrame>>,
    schema: Option<Arc<ArrowSchema>>,
    sort_specs: Vec<SortSpec>, // Declared row order (column + direction), drives window ORDER BY
    // Parquet source for assume_sorted optimization: the one file it lists, if any
    source_parquet_path: Option<source::ParquetSource>,
    // The plan's root already delivers rows in the declared order, sorted by
    // keys DataFusion cannot tell give the same order: the group operations
    // sort by group and row number. `ordered_df` then adds no sort. Only
    // those operations set it (`with_plan_in_order`); every other result,
    // including a transform of theirs, starts without it.
    plan_in_order: bool,
}

/// A table's plan can hold an expression as deep as
/// [`stack::MAX_EXPR_DEPTH`], and dropping it recurses through it: the
/// last table to hold the plan drops it on a stack deep enough (#335).
impl Drop for LTSeqTable {
    fn drop(&mut self) {
        if let Some(dataframe) = self.dataframe.take() {
            stack::guarded(move || drop(dataframe));
        }
    }
}

/// Helper constructors for LTSeqTable (non-PyO3).
///
/// These reduce boilerplate across 36+ construction sites in src/ops/*.
impl LTSeqTable {
    /// Extract Arrow schema from a DataFusion DFSchema.
    pub(crate) fn schema_from_df(df_schema: &DFSchema) -> Arc<ArrowSchema> {
        let fields: Vec<Field> = df_schema.fields().iter().map(|f| (**f).clone()).collect();
        Arc::new(ArrowSchema::new(fields))
    }

    /// Wrap a DataFrame, recomputing the schema from its DFSchema.
    /// Use when the operation changes columns (select, derive, window, etc.).
    pub(crate) fn from_df(
        session: Arc<SessionContext>,
        df: DataFrame,
        sort_specs: Vec<SortSpec>,
        source_parquet_path: Option<source::ParquetSource>,
    ) -> Self {
        let schema = Self::schema_from_df(df.schema());
        LTSeqTable {
            session,
            dataframe: Some(Arc::new(df)),
            schema: Some(schema),
            sort_specs,
            source_parquet_path,
            plan_in_order: false,
        }
    }

    /// Wrap a DataFrame, keeping the provided schema unchanged.
    /// Use when the operation preserves columns (filter, slice, sort, distinct).
    pub(crate) fn from_df_with_schema(
        session: Arc<SessionContext>,
        df: DataFrame,
        schema: Arc<ArrowSchema>,
        sort_specs: Vec<SortSpec>,
        source_parquet_path: Option<source::ParquetSource>,
    ) -> Self {
        LTSeqTable {
            session,
            dataframe: Some(Arc::new(df)),
            schema: Some(schema),
            sort_specs,
            source_parquet_path,
            plan_in_order: false,
        }
    }

    /// Create a table from record batches via a single-partition MemTable.
    ///
    /// The batches' own schema is authoritative when there are any (it is the
    /// exact schema the data was built with); `schema` is what a zero-batch
    /// result keeps, so it is still a queryable zero-row table. The data lives
    /// in memory, so the raw-file fast-path token is never carried over.
    ///
    /// The batches must be in the order `sort_specs` declares: the MemTable
    /// passes it to DataFusion, so executing the table does not sort again.
    pub(crate) fn from_batches(
        session: Arc<SessionContext>,
        batches: Vec<RecordBatch>,
        schema: Arc<ArrowSchema>,
        sort_specs: Vec<SortSpec>,
    ) -> Result<Self, LtseqError> {
        let schema = batches.first().map_or(schema, |batch| batch.schema());
        let mut mem_table = MemTable::try_new(Arc::clone(&schema), vec![batches])
            .map_err(|e| LtseqError::with_context("Failed to create table", e))?;
        if !sort_specs.is_empty() {
            mem_table =
                mem_table.with_sort_order(metadata::sort_specs_to_file_sort_order(&sort_specs));
        }

        let result_df = session
            .read_table(Arc::new(mem_table))
            .map_err(|e| LtseqError::with_context("Failed to read table", e))?;

        Ok(LTSeqTable {
            session,
            dataframe: Some(Arc::new(result_df)),
            schema: Some(schema),
            sort_specs,
            source_parquet_path: None,
            plan_in_order: false,
        })
    }

    /// Create a table from batches collected in the order `sort_specs`
    /// declares (or in table order, if it declares none), read back as one
    /// partition in that order.
    ///
    /// `from_batches` builds a MemTable, which DataFusion splits into
    /// partitions once it holds as many batches as the session has target
    /// partitions; the partitions then come back in any order, and the split
    /// drops the declared order, so every read would sort again. A snapshot
    /// read as one stream is never split: its declared order needs no sort,
    /// and a table without keys (after a projection dropped them, #311) keeps
    /// its rows in the order they were collected. `collect()` builds tables
    /// this way. `assume_sorted()` on data that is not read from Parquet
    /// builds a MemTable instead, so a large one that DataFusion splits loses
    /// the declaration and gets sorted where it is read (#212).
    pub(crate) fn from_collected(
        session: Arc<SessionContext>,
        batches: Vec<RecordBatch>,
        schema: Arc<ArrowSchema>,
        sort_specs: Vec<SortSpec>,
    ) -> Result<Self, LtseqError> {
        let schema = batches.first().map_or(schema, |batch| batch.schema());
        let snapshot = StreamingTable::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Collected {
                schema: Arc::clone(&schema),
                batches: batches.into(),
            })],
        )
        .map_err(|e| LtseqError::with_context("Failed to create table", e))?
        .with_sort_order(metadata::sort_specs_to_df_sort_exprs(&sort_specs));
        let df = session
            .read_table(Arc::new(snapshot))
            .map_err(|e| LtseqError::with_context("Failed to read table", e))?;
        Ok(LTSeqTable::from_df_with_schema(
            session, df, schema, sort_specs, None,
        ))
    }

    /// Create a zero-row table with the given schema.
    ///
    /// This is the early-return value of queries that find no rows (e.g. a
    /// `search_pattern` with no match). It has a real plan, so `count()`,
    /// `to_pandas()` and further transforms work on it like on any table that
    /// a lazy `filter` emptied (issue #161).
    pub(crate) fn empty(
        session: Arc<SessionContext>,
        schema: Arc<ArrowSchema>,
        sort_specs: Vec<SortSpec>,
    ) -> Result<Self, LtseqError> {
        Self::from_batches(session, Vec::new(), schema, sort_specs)
    }

    /// Create a table that has no data source yet, as `LTSeqTable()` does.
    ///
    /// This is the only state without a plan: operations on it that build a
    /// new table return another unloaded table, and those that need data
    /// raise `LtseqError::NoData`.
    pub(crate) fn unloaded(session: Arc<SessionContext>) -> Self {
        LTSeqTable {
            session,
            dataframe: None,
            schema: None,
            sort_specs: Vec::new(),
            source_parquet_path: None,
            plan_in_order: false,
        }
    }

    /// Mark the plan as delivering rows in the declared order at its root
    /// (see the `plan_in_order` field).
    pub(crate) fn with_plan_in_order(mut self) -> Self {
        self.plan_in_order = true;
        self
    }

    /// Get a reference to the DataFrame, or `LtseqError::NoData` if the table
    /// was never loaded.
    ///
    /// Returns `LtseqError` (not `PyErr`) so it is usable inside detached
    /// execution closures; `?` in a `PyResult` context converts automatically.
    pub(crate) fn require_df(&self) -> Result<&Arc<DataFrame>, LtseqError> {
        self.dataframe.as_ref().ok_or(LtseqError::NoData)
    }

    /// Get a reference to the schema, or `LtseqError::NoSchema` if unavailable.
    pub(crate) fn require_schema(&self) -> Result<&Arc<ArrowSchema>, LtseqError> {
        self.schema.as_ref().ok_or(LtseqError::NoSchema)
    }

    /// Get references to both the DataFrame and schema.
    pub(crate) fn require_df_and_schema(
        &self,
    ) -> Result<(&Arc<DataFrame>, &Arc<ArrowSchema>), LtseqError> {
        Ok((self.require_df()?, self.require_schema()?))
    }

    /// The plan to execute when rows are read in table order: the table's
    /// plan with its declared order (`sort_specs`) required at the root.
    ///
    /// A `sort` deep in the plan does not keep its order for the operators
    /// above it: DataFusion records an order requirement only directly above
    /// the topmost sort, so it is free to repartition a later filter,
    /// projection or window, and the partitions then come back in arrival
    /// order (#311). A sort at the root is the requirement that holds for the
    /// whole plan. Where the partitions are already sorted, DataFusion plans
    /// it as a merge of them, and drops it where the input is already in
    /// order; a plan that ends in the order already (a `sort`, a slice of
    /// one, or a group operation's result, `plan_in_order`) gets none.
    /// Every terminal, writer and positional operation reads rows through
    /// this; `count()` and transforms that do not depend on order use
    /// `require_df`.
    pub(crate) fn ordered_df(&self) -> Result<DataFrame, LtseqError> {
        let df = (**self.require_df()?).clone();
        if self.sort_specs.is_empty() || self.plan_in_order {
            return Ok(df);
        }
        ops::sort::sort_unless_ordered(df, metadata::sort_specs_to_df_sort_exprs(&self.sort_specs))
            .map_err(|e| LtseqError::with_context("Failed to order rows", e))
    }
}

/// The batches of `LTSeqTable::from_collected`, streamed in their order on
/// every execution.
#[derive(Debug)]
struct Collected {
    schema: SchemaRef,
    batches: Arc<[RecordBatch]>,
}

impl PartitionStream for Collected {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batches = Arc::clone(&self.batches);
        let rows = (0..batches.len()).map(move |i| Ok(batches[i].clone()));
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures_util::stream::iter(rows),
        ))
    }
}

#[pymethods]
impl LTSeqTable {
    #[new]
    fn new() -> Self {
        LTSeqTable::unloaded(create_session_context())
    }

    /// Read CSV file into DataFusion DataFrame
    ///
    /// Args:
    ///     path: Path to CSV file
    ///     has_header: Whether the CSV file has a header row (default: true)
    #[pyo3(signature = (path, has_header=true))]
    fn read_csv(&mut self, py: Python<'_>, path: String, has_header: bool) -> PyResult<()> {
        let options = CsvReadOptions::new().has_header(has_header);
        let (df, _) = read_source(py, &self.session, &path, options, |e| {
            LtseqError::io("Failed to read CSV", e)
        })?;

        self.schema = Some(LTSeqTable::schema_from_df(df.schema()));
        self.dataframe = Some(Arc::new(df));
        self.source_parquet_path = None;
        Ok(())
    }

    /// Read Parquet file into DataFusion DataFrame
    ///
    /// Args:
    ///     path: Path to Parquet file
    #[pyo3(signature = (path))]
    fn read_parquet(&mut self, py: Python<'_>, path: String) -> PyResult<()> {
        let (df, file) = read_source(
            py,
            &self.session,
            &path,
            ParquetReadOptions::default(),
            |e| LtseqError::io("Failed to read Parquet", e),
        )?;

        self.schema = Some(LTSeqTable::schema_from_df(df.schema()));
        self.dataframe = Some(Arc::new(df));
        self.source_parquet_path = Some(source::ParquetSource { file });
        Ok(())
    }

    /// Scan CSV file and return a streaming cursor
    ///
    /// Unlike read_csv(), this returns a cursor for batch-by-batch iteration
    /// without loading the entire file into memory.
    ///
    /// Args:
    ///     path: Path to CSV file
    ///     has_header: Whether the CSV file has a header row (default: true)
    ///
    /// Returns:
    ///     LTSeqCursor for lazy iteration over batches
    #[staticmethod]
    #[pyo3(signature = (path, has_header=true))]
    fn scan_csv(
        py: Python<'_>,
        path: String,
        has_header: bool,
    ) -> PyResult<crate::cursor::LTSeqCursor> {
        let session = create_session_context();
        let options = CsvReadOptions::new().has_header(has_header);
        let (df, _) = read_source(py, &session, &path, options, |e| {
            LtseqError::runtime("Failed to read CSV", e)
        })?;
        detached(py, || crate::cursor::create_cursor(df, path))
    }

    /// Scan Parquet file and return a streaming cursor
    ///
    /// Args:
    ///     path: Path to Parquet file
    ///
    /// Returns:
    ///     LTSeqCursor for lazy iteration over batches
    #[staticmethod]
    fn scan_parquet(py: Python<'_>, path: String) -> PyResult<crate::cursor::LTSeqCursor> {
        let session = create_session_context();
        let (df, _) = read_source(py, &session, &path, ParquetReadOptions::default(), |e| {
            LtseqError::runtime("Failed to read Parquet", e)
        })?;
        detached(py, || crate::cursor::create_cursor(df, path))
    }

    /// Load and return a CSV file as a fully initialized LTSeqTable.
    ///
    /// This static constructor reads the CSV file into memory and returns
    /// a fully loaded table in one operation, without requiring an
    /// intermediate LTSeqTable instance.
    ///
    /// Args:
    ///     path: Path to CSV file
    ///     has_header: Whether the CSV file has a header row (default: true)
    ///
    /// Returns:
    ///     LTSeqTable with loaded data
    #[staticmethod]
    #[pyo3(signature = (path, has_header=true))]
    fn from_csv(py: Python<'_>, path: String, has_header: bool) -> PyResult<LTSeqTable> {
        let mut table = LTSeqTable::unloaded(create_session_context());
        table.read_csv(py, path, has_header)?;
        Ok(table)
    }

    /// Load and return a Parquet file as a fully initialized LTSeqTable.
    ///
    /// This static constructor reads the Parquet file into memory and returns
    /// a fully loaded table in one operation, without requiring an
    /// intermediate LTSeqTable instance.
    ///
    /// Args:
    ///     path: Path to Parquet file
    ///
    /// Returns:
    ///     LTSeqTable with loaded data
    #[staticmethod]
    fn from_parquet(py: Python<'_>, path: String) -> PyResult<LTSeqTable> {
        let mut table = LTSeqTable::unloaded(create_session_context());
        table.read_parquet(py, path)?;
        Ok(table)
    }

    /// Display the data as a pretty-printed ASCII table
    ///
    /// Args:
    ///     n: Maximum number of rows to display
    ///
    /// Returns:
    ///     Formatted table as string
    fn show(&self, py: Python<'_>, n: usize) -> PyResult<String> {
        let schema = self.require_schema()?;

        // Full-table collect + formatting: release the GIL. Ordering clones
        // the plan, which recurses through its expressions (#335).
        detached(py, || {
            let batches = RUNTIME
                .block_on(self.ordered_df()?.collect())
                .map_err(LtseqError::collect)?;
            Ok(format_table(&batches, schema, n))
        })
    }

    /// Get column names from the table schema
    ///
    /// Returns:
    ///     List of column names as strings
    fn get_column_names(&self) -> PyResult<Vec<String>> {
        let schema = self
            .schema
            .as_ref()
            .ok_or_else(|| PyErr::from(LtseqError::NoSchema))?;
        Ok(schema
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect())
    }

    /// Get the schema as a dict mapping column names to lowercase type strings.
    ///
    /// This exposes the Arrow schema that DataFusion already inferred, normalized
    /// to lowercase type strings (int64, float64, string, bool, etc.) for consistency
    /// with the Python layer.
    ///
    /// Returns:
    ///     PyDict mapping column name (str) -> type string (str)
    ///     Returns empty dict if no schema is available.
    fn get_schema_dict(&self) -> PyResult<Py<PyDict>> {
        use pyo3::Python;

        Python::attach(|py| {
            let dict = PyDict::new(py);

            if let Some(schema) = &self.schema {
                for field in schema.fields() {
                    let type_str = datatype_to_schema_string(field.data_type());
                    dict.set_item(field.name(), type_str)?;
                }
            }

            Ok(dict.into())
        })
    }

    /// Get the declared sort order as (column, descending) pairs.
    ///
    /// Returns:
    ///     List of (column_name, is_descending) tuples; empty when unsorted.
    fn get_sort_keys(&self) -> Vec<(String, bool)> {
        self.sort_specs
            .iter()
            .map(|s| (s.column.clone(), s.descending))
            .collect()
    }

    /// The declared order as (column, descending, nulls_last) triples;
    /// empty when unsorted.
    fn get_sort_specs(&self) -> Vec<(String, bool, bool)> {
        self.sort_specs
            .iter()
            .map(|s| (s.column.clone(), s.descending, !s.nulls_first))
            .collect()
    }

    /// Compute the schema a link()-style prefixed join with `other` under
    /// `alias` would produce, without executing it. Left columns keep their
    /// names; right columns are prefixed `{alias}_`. Single source of truth:
    /// the same `build_prefixed_join_schema` the `join_prefixed` path uses.
    ///
    /// Returns:
    ///     PyDict mapping column name (str) -> type string (str)
    fn preview_join_schema(&self, other: &LTSeqTable, alias: String) -> PyResult<Py<PyDict>> {
        let left = self.require_schema()?;
        let right = other.require_schema()?;
        let joined = crate::ops::common::build_prefixed_join_schema(left, right, &alias);

        Python::attach(|py| {
            let dict = PyDict::new(py);
            for field in joined.fields() {
                dict.set_item(field.name(), datatype_to_schema_string(field.data_type()))?;
            }
            Ok(dict.into())
        })
    }

    /// Rename columns, remapping sort metadata to the new names.
    ///
    /// Args:
    ///     mapping: Dict of {old_name: new_name}
    fn rename_columns(
        &self,
        mapping: std::collections::HashMap<String, String>,
    ) -> PyResult<LTSeqTable> {
        stack::planned(|| crate::ops::basic::rename_columns_impl(self, &mapping))
    }

    /// Get the number of rows in the table
    ///
    /// Returns:
    ///     The number of rows
    fn count(&self, py: Python<'_>) -> PyResult<usize> {
        // Cloning the plan recurses through its expressions (#335).
        detached(py, || {
            RUNTIME
                .block_on((**self.require_df()?).clone().count())
                .map_err(|e| LtseqError::with_context("Failed to count rows", e))
        })
    }

    /// Return optimized logical and physical plans for debugging: the plans
    /// a terminal executes, with the declared order at the root.
    fn explain_plan(&self, py: Python<'_>) -> PyResult<(String, String)> {
        // Ordering, optimizing and printing recurse through the plan's
        // expressions.
        let (logical_text, df) = stack::planned(|| {
            let df = self.ordered_df()?;
            let logical = df
                .clone()
                .into_optimized_plan()
                .map_err(|e| LtseqError::with_context("Failed to optimize logical plan", e))?;
            Ok((format!("{}", logical.display_indent()), df))
        })?;

        // Physical planning lists files / reads footers for file sources.
        let physical_text = detached(py, || {
            let plan = RUNTIME
                .block_on(df.create_physical_plan())
                .map_err(|e| LtseqError::with_context("Failed to create physical plan", e))?;
            let text = displayable(plan.as_ref()).indent(true).to_string();
            Ok(text)
        })?;

        Ok((logical_text, physical_text))
    }

    /// Private pipeline diagnostics (#238): the column environment, declared
    /// order, both plans and the physical operator tree with per-operator
    /// counts, as one dict. Plans the table as `explain_plan` does and never
    /// executes it; planning runs detached.
    fn _explain_pipeline(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        detached(py, || crate::ops::explain::explain_pipeline_impl(self))?.into_py_dict(py)
    }

    /// Materialize the lazy plan into an in-memory table (a snapshot read
    /// back as one in-order partition). Preserves row order, schema, and sort
    /// metadata.
    ///
    /// Returns:
    ///     New LTSeqTable backed by the materialized data
    fn materialize(&self, py: Python<'_>) -> PyResult<LTSeqTable> {
        detached(py, || crate::ops::basic::materialize_impl(self))
    }

    /// Execute the plan and return the result as a `pyarrow.RecordBatchReader`.
    ///
    /// The batches cross the boundary over the Arrow C Data Interface: their
    /// buffers are shared with pyarrow, not re-encoded. Python calls
    /// `read_all()` on the reader to obtain a `pyarrow.Table`. An empty table
    /// yields an empty reader that still carries the schema.
    fn to_arrow_reader<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        // Execution runs detached; only the pyarrow hand-off needs the GIL.
        let reader = detached(py, || crate::ops::io::collect_arrow_reader_impl(self))?;
        reader.into_pyarrow(py)
    }

    /// Arrow PyCapsule Interface: export this table as an `arrow_array_stream` capsule.
    ///
    /// Lets `pa.table(t)`, `pa.RecordBatchReader.from_stream(t)`, polars,
    /// duckdb and other Arrow consumers read an LTSeq directly. Semantics:
    ///
    /// - Planning runs here (detached), so planning errors raise immediately.
    /// - Batches are pulled lazily by the consumer; each call executes the
    ///   plan anew and leaves this table untouched.
    /// - The capsule (or the consumer that imported it) owns the execution
    ///   stream; dropping it cancels execution.
    /// - `requested_schema` (an `arrow_schema` capsule) is validated: a request
    ///   for different fields raises `ValueError`; a request for another
    ///   representation of the same fields is not honored, and the stream
    ///   carries the table's own schema as the protocol allows.
    /// - Execution errors surface through the C interface as the consumer's
    ///   Arrow error type (`pyarrow.ArrowInvalid`), not as `RuntimeError`.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, pyo3::types::PyCapsule>> {
        // The capsule is read under the GIL; planning and validation run detached.
        let requested = requested_schema
            .map(crate::arrow_ffi::schema_from_capsule)
            .transpose()?;
        let reader = detached(py, || {
            crate::ops::io::arrow_stream_impl(self, requested.as_ref())
        })?;
        crate::arrow_ffi::stream_capsule(py, reader)
    }

    /// Filter rows based on predicate expression
    ///
    /// Args:
    ///     expr_dict: Serialized expression dict (from Python)
    ///
    /// Returns:
    ///     New LTSeqTable with filtered data
    fn filter(&self, expr_dict: &Bound<'_, PyDict>) -> PyResult<LTSeqTable> {
        crate::ops::basic::filter_impl(self, expr_dict)
    }

    /// Keep the rows whose columns equal `key`, one row of the table's
    /// distinct keys as any `__arrow_c_stream__` object: the partition of
    /// that key. Its stream is taken under the GIL and read detached.
    fn filter_key_row(&self, py: Python<'_>, key: &Bound<'_, PyAny>) -> PyResult<LTSeqTable> {
        let key = crate::arrow_ffi::ImportedStream::from_py(key)?;
        crate::gil::detached_on_own_stack(py, || crate::ops::basic::filter_key_row_impl(self, key))
    }

    /// Find the first row matching a predicate
    ///
    /// This is an optimized version of filter() that returns only the first matching row.
    /// Much faster than filtering and then taking the first row, especially for large tables.
    ///
    /// Args:
    ///     expr_dict: Serialized filter expression
    ///
    /// Returns:
    ///     New LTSeqTable with at most one row
    fn search_first(&self, expr_dict: &Bound<'_, PyDict>) -> PyResult<LTSeqTable> {
        crate::ops::basic::search_first_impl(self, expr_dict)
    }

    /// Sequential pattern matching — find rows where consecutive rows match a sequence of predicates
    ///
    /// Args:
    ///     step_predicates: List of serialized predicate expression dicts
    ///     partition_by: Optional column name for partitioning (pattern cannot cross partition boundaries)
    ///
    /// Returns:
    ///     New LTSeqTable with matching rows (the row where step 1 matched)
    #[pyo3(signature = (step_predicates, partition_by=None))]
    fn search_pattern(
        &self,
        py: Python<'_>,
        step_predicates: Vec<Bound<'_, PyDict>>,
        partition_by: Option<String>,
    ) -> PyResult<LTSeqTable> {
        let steps = parse_exprs(&step_predicates)?;
        // Moved into the closure, so they drop on its guarded stack.
        detached(py, move || {
            crate::ops::pattern_match::search_pattern_impl(self, &steps, partition_by)
        })
    }

    /// Sequential pattern matching — count only (no full table collection)
    ///
    /// Args:
    ///     step_predicates: List of serialized predicate expression dicts
    ///     partition_by: Optional column name for partitioning
    ///
    /// Returns:
    ///     Number of matching pattern instances
    #[pyo3(signature = (step_predicates, partition_by=None))]
    fn search_pattern_count(
        &self,
        py: Python<'_>,
        step_predicates: Vec<Bound<'_, PyDict>>,
        partition_by: Option<String>,
    ) -> PyResult<usize> {
        let steps = parse_exprs(&step_predicates)?;
        // Moved into the closure, so they drop on its guarded stack.
        detached(py, move || {
            crate::ops::pattern_match::search_pattern_count_impl(self, &steps, partition_by)
        })
    }

    /// Select columns or derived expressions
    ///
    /// Args:
    ///     exprs: List of serialized expression dicts (from Python)
    ///
    /// Returns:
    ///     New LTSeqTable with selected columns
    fn select(&self, exprs: Vec<Bound<'_, PyDict>>) -> PyResult<LTSeqTable> {
        crate::ops::basic::select_impl(self, exprs)
    }

    /// Create derived columns based on expressions
    ///
    /// Args:
    ///     derived_cols: Dict mapping column names to serialized expression dicts
    ///
    /// Returns:
    ///     New LTSeqTable with added derived columns
    fn derive(&self, derived_cols: &Bound<'_, PyDict>) -> PyResult<LTSeqTable> {
        crate::ops::derive::derive_impl(self, derived_cols)
    }

    /// Helper method to derive columns with window functions using SQL
    fn derive_with_window_functions(
        &self,
        derived_cols: &Bound<'_, PyDict>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::derive::derive_with_window_functions_impl(self, derived_cols)
    }

    /// Sort rows by one or more key expressions
    ///
    /// Args:
    ///     sort_exprs: List of serialized expression dicts (from Python)
    ///     desc_flags: List of boolean flags indicating descending order per sort key
    ///     nulls_last_flags: Per key, whether NULL goes last (default: all last)
    ///
    /// Returns:
    ///     New LTSeqTable with sorted data
    #[pyo3(signature = (sort_exprs, desc_flags, nulls_last_flags=Vec::new()))]
    fn sort(
        &self,
        sort_exprs: Vec<Bound<'_, PyDict>>,
        desc_flags: Vec<bool>,
        nulls_last_flags: Vec<bool>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::sort::sort_impl(self, sort_exprs, desc_flags, nulls_last_flags)
    }

    /// Declare sort order without physically sorting the data.
    ///
    /// Use when reading pre-sorted data (e.g., pre-sorted Parquet files).
    /// Sets sort metadata so downstream operations (Arrow shift fast path,
    /// window functions) recognize the sort order without re-sorting.
    ///
    /// Args:
    ///     sort_exprs: List of serialized column expression dicts
    ///
    /// Returns:
    ///     New LTSeqTable with sort metadata set (same underlying data)
    #[pyo3(signature = (sort_exprs, desc_flags, nulls_last_flags=Vec::new()))]
    fn assume_sorted(
        &self,
        py: Python<'_>,
        sort_exprs: Vec<Bound<'_, PyDict>>,
        desc_flags: Vec<bool>,
        nulls_last_flags: Vec<bool>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::sort::assume_sorted_impl(py, self, sort_exprs, desc_flags, nulls_last_flags)
    }

    /// Add the grouping columns (group id, group row count, row number in
    /// the group) for consecutive identical grouping values.
    ///
    /// Returns the table and the names of the three columns: `__group_id__`,
    /// `__group_count__` and `__rn__`, or, for each of these the table or
    /// `avoid` already has, the first free name of its kind (#346). The
    /// operations that read the columns take the names as an argument.
    #[pyo3(signature = (grouping_expr, avoid=Vec::new()))]
    fn group_id(
        &self,
        grouping_expr: Bound<'_, PyDict>,
        avoid: Vec<String>,
    ) -> PyResult<(LTSeqTable, (String, String, String))> {
        let (table, names) = crate::ops::grouping::group_id_impl(self, grouping_expr, &avoid)?;
        Ok((table, names.into()))
    }

    /// Fast path: count the number of groups without building metadata arrays.
    ///
    /// This is used for the `group_ordered(cond).first().count()` pattern,
    /// where we only need the total number of groups (sessions).
    /// Avoids allocating 3 x N arrays for 100M+ rows.
    ///
    /// Returns `None` when this path does not count the input, and Python
    /// counts the materialized first rows instead; an error is a failure to
    /// report, never a request to retry (#152).
    fn group_ordered_count(
        &self,
        py: Python<'_>,
        grouping_expr: Bound<'_, PyDict>,
    ) -> PyResult<Option<usize>> {
        let py_expr = dict_to_py_expr(&grouping_expr)?;
        // Moved into the closure, so it drops on its guarded stack.
        detached(py, move || {
            crate::ops::grouping::group_ordered_count_impl(self, &py_expr)
        })
    }

    /// Get only the first row of each group (Phase B4)
    ///
    /// Requires the grouping columns `names` that `group_id` returned.
    /// Returns a new table with only the first row per group.
    fn first_row(&self, names: (String, String, String)) -> PyResult<LTSeqTable> {
        let names = names.into();
        stack::planned(|| crate::ops::grouping::first_row_impl(self, &names))
    }

    /// Get only the last row of each group (Phase B4)
    ///
    /// Requires the grouping columns `names` that `group_id` returned.
    /// Returns a new table with only the last row per group.
    fn last_row(&self, names: (String, String, String)) -> PyResult<LTSeqTable> {
        let names = names.into();
        stack::planned(|| crate::ops::grouping::last_row_impl(self, &names))
    }

    /// Remove duplicate rows based on key columns
    ///
    /// Args:
    ///     key_exprs: List of serialized expression dicts (from Python)
    ///                If empty, considers all columns for uniqueness
    ///
    /// Returns:
    ///     New LTSeqTable with unique rows
    fn distinct(&self, py: Python<'_>, key_exprs: Vec<Bound<'_, PyDict>>) -> PyResult<LTSeqTable> {
        crate::ops::set_ops::distinct_impl(py, self, key_exprs)
    }

    /// Select a contiguous range of rows
    ///
    /// Args:
    ///     offset: Starting row index (0-based)
    ///     length: Number of rows to include (None = all rows from offset to end)
    ///
    /// Returns:
    ///     New LTSeqTable with selected row range
    fn slice(&self, offset: i64, length: Option<i64>) -> PyResult<LTSeqTable> {
        stack::planned(|| crate::ops::basic::slice_impl(self, offset, length))
    }

    /// Add cumulative sum columns for specified columns
    ///
    /// Args:
    ///     cum_exprs: List of serialized expression dicts (from Python)
    ///                Each expression identifies the column(s) to cumulate
    ///
    /// Returns:
    ///     New LTSeqTable with cumulative sum columns added
    fn cum_sum(&self, cum_exprs: Vec<Bound<'_, PyDict>>) -> PyResult<LTSeqTable> {
        crate::ops::derive::cum_sum_impl(self, cum_exprs)
    }

    /// Aggregate rows into a summary table with one row per group
    ///
    /// Performs SQL GROUP BY aggregation, optionally grouping by specified columns
    /// and computing aggregate functions (sum, count, min, max, avg).
    ///
    /// Args:
    ///     group_expr: Optional serialized expression dict for grouping keys.
    ///                If None, aggregates entire table into single row.
    ///     agg_dict: Dictionary mapping {agg_name: agg_expression_dict}
    ///              Each expression identifies an aggregate function like g.sales.sum()
    ///
    /// Returns:
    ///     New LTSeqTable with one row per group (or one row for full-table agg)
    fn agg(
        &self,
        group_expr: Option<Bound<'_, PyDict>>,
        agg_dict: &Bound<'_, PyDict>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::aggregation::agg_impl(self, group_expr, agg_dict)
    }

    /// Filter rows using a raw SQL WHERE clause
    ///
    /// This is used internally by group_ordered().filter() to execute SQL filtering
    /// on the flattened grouped table.
    ///
    /// Args:
    ///     where_clause: Raw SQL WHERE clause string (e.g., "__group_count__ > 2")
    ///
    /// Returns:
    ///     New LTSeqTable with rows matching the WHERE clause
    ///
    /// Raises:
    ///     RuntimeError: The clause does not parse, holds a subquery, or
    ///         compares a string with a decimal of negative scale, which
    ///         would round it (`d = '1'` on `decimal128(10, -2)`, #296)
    fn filter_where(&self, where_clause: &str) -> PyResult<LTSeqTable> {
        stack::planned(|| crate::ops::aggregation::filter_where_impl(self, where_clause))
    }

    /// NestedTable.derive(): add group-window derived columns natively
    /// from serialized group-dialect dicts (issue #91 PR 4).
    /// `names` are the grouping columns `group_id` returned.
    fn derive_group_window(
        &self,
        derived: &Bound<'_, PyDict>,
        names: (String, String, String),
    ) -> PyResult<LTSeqTable> {
        crate::ops::group_window::derive_group_window_impl(self, derived, &names.into())
    }

    /// NestedTable.filter(): staged native filter on a serialized
    /// group-dialect predicate (issue #91 PR 4). `names` are the grouping
    /// columns `group_id` returned.
    fn filter_group_window(
        &self,
        predicate: &Bound<'_, PyDict>,
        names: (String, String, String),
    ) -> PyResult<LTSeqTable> {
        crate::ops::group_window::filter_group_window_impl(self, predicate, &names.into())
    }

    /// Equi-join with another table; the plan stays lazy (`ops::join::join_impl`).
    ///
    /// Right-table columns whose names collide with a left column get `suffix`
    /// appended; the others keep their names (Polars semantics). Inner and left
    /// joins drop the right key columns, which equal the left keys; right and
    /// full joins keep both, because there the left key can be NULL.
    ///
    /// # Arguments
    ///
    /// * `other` - The right table
    /// * `left_key_expr_dict` / `right_key_expr_dict` - Serialized join keys: a
    ///   Column on each side, or for a composite key an `And` of column equalities
    /// * `join_type` - "inner", "left", "right" or "full" (case-insensitive)
    /// * `suffix` - Appended to right column names that collide with the left table
    ///
    /// # Errors
    ///
    /// ValueError for an unknown `join_type`, a key that is not a column
    /// reference, or a key column missing from its table; RuntimeError if
    /// DataFusion cannot build the join plan.
    fn join(
        &self,
        other: &LTSeqTable,
        left_key_expr_dict: &Bound<'_, PyDict>,
        right_key_expr_dict: &Bound<'_, PyDict>,
        join_type: &str,
        suffix: &str,
    ) -> PyResult<LTSeqTable> {
        crate::ops::join::join_impl(
            self,
            other,
            left_key_expr_dict,
            right_key_expr_dict,
            join_type,
            suffix,
        )
    }

    /// Prefix-aliased join for the pointer-navigation link() path.
    /// Prefixes every right column with `{alias}_` and keeps all columns.
    fn join_prefixed(
        &self,
        other: &LTSeqTable,
        left_key_expr_dict: &Bound<'_, PyDict>,
        right_key_expr_dict: &Bound<'_, PyDict>,
        join_type: &str,
        alias: &str,
    ) -> PyResult<LTSeqTable> {
        crate::ops::join::join_prefixed_impl(
            self,
            other,
            left_key_expr_dict,
            right_key_expr_dict,
            join_type,
            alias,
        )
    }

    /// The join of `lookup()`: `join_prefixed` as a left join on
    /// `key == target_key`, which fails during execution when the target
    /// holds a key in more than one row (#351).
    fn lookup_join(
        &self,
        other: &LTSeqTable,
        key: &str,
        target_key: &str,
        alias: &str,
    ) -> PyResult<LTSeqTable> {
        stack::planned(|| crate::ops::lookup::lookup_join_impl(self, other, key, target_key, alias))
    }

    /// As-of Join: Time-series join matching each left row with nearest right row
    ///
    /// This operation finds, for each row in the left table, the "nearest" matching
    /// row in the right table based on a time/key column. Commonly used in financial
    /// applications (e.g., matching trades with quotes).
    ///
    /// # Arguments
    ///
    /// * `other` - The right table to join with
    /// * `on` - `(left, right)` time/key column names
    /// * `direction` - Match direction: "backward", "forward", or "nearest"
    /// * `suffix` - Appended to a right column whose name collides with a left one
    /// * `by` - `(left, right)` pairs of columns that must also be equal
    ///
    /// # Direction Semantics
    ///
    /// * `backward`: Find largest right.time where right.time <= left.time
    /// * `forward`: Find smallest right.time where right.time >= left.time
    /// * `nearest`: Find closest right.time (backward bias on ties)
    ///
    /// # Returns
    ///
    /// A new LTSeqTable with combined columns (right columns prefixed with alias).
    /// Unmatched left rows have NULL for right columns.
    ///
    /// # Algorithm
    ///
    /// Uses binary search for O(N log M) complexity where N = left rows, M = right rows.
    /// Both tables must be sorted by their respective time columns.
    #[pyo3(signature = (other, on, direction, suffix, by=Vec::new()))]
    fn asof_join(
        &self,
        py: Python<'_>,
        other: &LTSeqTable,
        on: (String, String),
        direction: &str,
        suffix: &str,
        by: Vec<(String, String)>,
    ) -> PyResult<LTSeqTable> {
        let (left_by_cols, right_by_cols) = by.into_iter().unzip();
        let options = crate::ops::asof_join::AsofJoinOptions {
            left_time_col: &on.0,
            right_time_col: &on.1,
            direction,
            suffix,
            left_by_cols,
            right_by_cols,
        };
        detached(py, || {
            crate::ops::asof_join::asof_join_impl(self, other, options)
        })
    }

    /// Semi-join: Return rows from left table where keys exist in right table
    ///
    /// Unlike regular joins, semi-join:
    /// - Returns only columns from the left table (not merged schema)
    /// - Uses DISTINCT to avoid duplicate rows from multiple matches
    /// - Preserves sort order from the left table
    ///
    /// # Arguments
    ///
    /// * `other` - The right table to match against
    /// * `left_key_expr_dict` - Serialized expression for left join key
    /// * `right_key_expr_dict` - Serialized expression for right join key
    ///
    /// # Returns
    ///
    /// A new LTSeqTable containing only rows from the left table that have
    /// matching keys in the right table.
    ///
    /// # Example Use Cases
    ///
    /// * Find users who have placed at least one order
    /// * Filter products that have been reviewed
    /// * Select customers who have active subscriptions
    fn semi_join(
        &self,
        other: &LTSeqTable,
        left_key_expr_dict: &Bound<'_, PyDict>,
        right_key_expr_dict: &Bound<'_, PyDict>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::join::semi_join_impl(self, other, left_key_expr_dict, right_key_expr_dict)
    }

    /// Anti-join: Return rows from left table where keys do NOT exist in right table
    ///
    /// Unlike regular joins, anti-join:
    /// - Returns only columns from the left table (not merged schema)
    /// - Returns rows that have NO match in the right table
    /// - Preserves sort order from the left table
    ///
    /// # Arguments
    ///
    /// * `other` - The right table to match against
    /// * `left_key_expr_dict` - Serialized expression for left join key
    /// * `right_key_expr_dict` - Serialized expression for right join key
    ///
    /// # Returns
    ///
    /// A new LTSeqTable containing only rows from the left table that have
    /// NO matching keys in the right table.
    ///
    /// # Example Use Cases
    ///
    /// * Find users who have never placed an order
    /// * Filter products that have not been reviewed
    /// * Select customers who have no active subscriptions
    fn anti_join(
        &self,
        other: &LTSeqTable,
        left_key_expr_dict: &Bound<'_, PyDict>,
        right_key_expr_dict: &Bound<'_, PyDict>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::join::anti_join_impl(self, other, left_key_expr_dict, right_key_expr_dict)
    }

    /// Align table rows to a reference sequence
    ///
    /// Reorders rows to follow ref_sequence. For each key in ref_sequence
    /// that the table lacks, inserts a row whose key column holds that
    /// reference key, in the key column's type, and whose other columns are
    /// NULL (#317). Rows with keys not in ref_sequence are excluded; a key
    /// the table holds several times yields all of its rows at that
    /// position, in no specified order. The result declares no sort order.
    ///
    /// # Arguments
    ///
    /// * `ref_sequence` - List of key values defining the output order
    /// * `key_col` - Column name to match against ref_sequence
    ///
    /// # Returns
    ///
    /// A new LTSeqTable with the table's columns, names, types and field
    /// metadata, every column nullable, one or more rows per reference
    /// position
    ///
    /// # Algorithm
    ///
    /// A lazy native DataFusion plan, with no SQL text and no
    /// materialization:
    /// 1. An in-memory reference batch of the typed reference keys and
    ///    their positions
    /// 2. LEFT JOIN the table ON key
    /// 3. Project the key as COALESCE(key, reference key)
    /// 4. ORDER BY position, then project the table's columns
    fn align(
        &self,
        py: Python<'_>,
        ref_sequence: Vec<Py<PyAny>>,
        key_col: &str,
    ) -> PyResult<LTSeqTable> {
        crate::ops::align::align_impl(py, self, ref_sequence, key_col)
    }

    /// Pivot: Transform table from long to wide format
    ///
    /// Reshapes data where unique values in a column become new columns,
    /// and row groups are aggregated based on specified index columns.
    ///
    /// # Arguments
    ///
    /// * `index_cols` - Column names to keep as rows in the pivoted table
    /// * `pivot_col` - Column whose unique values become the new column names
    /// * `value_col` - Column containing the values to aggregate into cells
    /// * `agg_fn` - Aggregation function: "sum", "mean", "count", "min", "max"
    ///
    /// # Returns
    ///
    /// A new LTSeqTable with pivoted data (one row per unique index combination)
    ///
    /// # Example
    ///
    /// Input table: year, region, amount
    /// pivot(vec!["year"], "region", "amount", "sum")
    /// Output: year, West, East, Central (with aggregated amounts)
    fn pivot(
        &self,
        py: Python<'_>,
        index_cols: Vec<String>,
        pivot_col: String,
        value_col: String,
        agg_fn: String,
    ) -> PyResult<LTSeqTable> {
        detached(py, || {
            crate::ops::pivot::pivot_impl(self, index_cols, pivot_col, value_col, agg_fn)
        })
    }

    /// Union: Vertically concatenate two tables with compatible schemas
    ///
    /// This is equivalent to UNION ALL in SQL - combines all rows from both
    /// tables without removing duplicates. Schemas must match exactly.
    ///
    /// # Arguments
    ///
    /// * `other` - The table to union with
    ///
    /// # Returns
    ///
    /// A new LTSeqTable containing all rows from both input tables
    ///
    /// # Errors
    ///
    /// Returns error if schemas don't match or data operations fail
    fn union(&self, other: &LTSeqTable) -> PyResult<LTSeqTable> {
        stack::planned(|| crate::ops::set_ops::union_impl(self, other))
    }

    /// Intersect: Return rows present in both tables
    ///
    /// This is equivalent to INTERSECT in SQL - returns rows that appear in
    /// both tables based on specified key columns.
    ///
    /// # Arguments
    ///
    /// * `other` - The table to intersect with
    /// * `key_expr_dict` - Optional serialized expression dict for join keys.
    ///                     If None, uses all columns for matching.
    ///
    /// # Returns
    ///
    /// A new LTSeqTable containing rows present in both tables
    fn intersect(
        &self,
        other: &LTSeqTable,
        key_expr_dict: Option<Bound<'_, PyDict>>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::set_ops::intersect_impl(self, other, key_expr_dict)
    }

    /// Diff: Return rows in this table but not in the other table
    ///
    /// This is equivalent to EXCEPT in SQL - returns rows from the left table
    /// that don't appear in the right table.
    ///
    /// # Arguments
    ///
    /// * `other` - The table to compare against
    /// * `key_expr_dict` - Optional serialized expression dict for join keys.
    ///                     If None, uses all columns for matching.
    ///
    /// # Returns
    ///
    /// A new LTSeqTable with rows in left table but not in right table
    fn diff(
        &self,
        other: &LTSeqTable,
        key_expr_dict: Option<Bound<'_, PyDict>>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::set_ops::diff_impl(self, other, key_expr_dict)
    }

    /// Write table data to a CSV file
    ///
    /// Args:
    ///     path: Path to the output CSV file
    fn write_csv(&self, py: Python<'_>, path: String) -> PyResult<()> {
        detached(py, || crate::ops::io::write_csv_impl(self, path))
    }

    /// Write table data to a Parquet file
    ///
    /// Args:
    ///     path: Path to the output Parquet file
    ///     compression: Optional compression algorithm ("snappy", "zstd", "gzip", "lz4", "none")
    #[pyo3(signature = (path, compression=None))]
    fn write_parquet(
        &self,
        py: Python<'_>,
        path: String,
        compression: Option<String>,
    ) -> PyResult<()> {
        detached(py, || {
            crate::ops::io::write_parquet_impl(self, path, compression)
        })
    }

    /// Build a table from any Arrow-compatible Python object.
    ///
    /// `data` is anything implementing `__arrow_c_stream__` (`pyarrow.Table`,
    /// `pyarrow.RecordBatch`, `pyarrow.RecordBatchReader`, polars/duckdb
    /// objects, ...). That method is called under the GIL; draining the
    /// stream and building the in-memory table run detached. The batches
    /// share the exporter's buffers. A row that is NULL as a whole (a struct
    /// `ChunkedArray` can have one) raises `ValueError`.
    #[staticmethod]
    fn from_arrow(py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<LTSeqTable> {
        let stream = crate::arrow_ffi::ImportedStream::from_py(data)?;
        crate::gil::detached_on_own_stack(py, || crate::ops::io::from_arrow_impl(stream))
    }

    /// Is Subset: Check if this table is a subset of another table
    ///
    /// Returns true if all rows in this table also appear in the other table.
    ///
    /// # Arguments
    ///
    /// * `other` - The table to check against
    /// * `key_expr_dict` - Optional serialized expression dict for join keys.
    ///                     If None, uses all columns for matching.
    ///
    /// # Returns
    ///
    /// Boolean indicating if this table is a subset of the other
    fn is_subset(
        &self,
        py: Python<'_>,
        other: &LTSeqTable,
        key_expr_dict: Option<Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        crate::ops::set_ops::is_subset_impl(py, self, other, key_expr_dict)
    }

    /// Reverse: return rows in reversed order
    ///
    /// Uses ROW_NUMBER() OVER () to assign stable positions, then reverses.
    fn rvs(&self, py: Python<'_>) -> PyResult<LTSeqTable> {
        detached(py, || crate::ops::set_ops::rvs_impl(self))
    }

    /// Step: take every nth row (0-based — rows 0, n, 2n, …)
    ///
    /// Args:
    ///     n: Step size (must be >= 1)
    fn step(&self, py: Python<'_>, n: usize) -> PyResult<LTSeqTable> {
        detached(py, || crate::ops::set_ops::step_impl(self, n))
    }

    // ── Mutation operations ─────────────────────────────────────

    /// Insert a row at the given 0-based position (copy-on-write).
    ///
    /// The row is a dict mapping column names to Literal payloads (as
    /// `LiteralExpr.serialize()` gives them); omitted columns are NULL.
    /// Position is clamped: negative → 0, beyond end → append.
    fn insert_row(
        &self,
        py: Python<'_>,
        pos: i64,
        row_dict: &Bound<'_, PyDict>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::mutation::insert_row_impl(py, self, pos, row_dict)
    }

    /// Delete the row at the given 0-based position (copy-on-write).
    ///
    /// Out-of-range positions are silently ignored (no-op).
    fn delete_rows(&self, py: Python<'_>, pos: i64) -> PyResult<LTSeqTable> {
        detached(py, || crate::ops::mutation::delete_rows_impl(self, pos))
    }

    /// Conditionally update columns where predicate is True (copy-on-write).
    ///
    /// The predicate is the same expression format used by filter().
    /// Updates is a dict mapping column names to Literal payloads.
    fn conditional_update(
        &self,
        expr_dict: &Bound<'_, PyDict>,
        updates: &Bound<'_, PyDict>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::mutation::conditional_update_impl(self, expr_dict, updates)
    }

    /// Modify specific columns in the row at 0-based position (copy-on-write).
    ///
    /// Updates is a dict mapping column names to Literal payloads.
    /// Out-of-range positions are silently ignored (no-op).
    fn modify_row(
        &self,
        py: Python<'_>,
        pos: i64,
        updates: &Bound<'_, PyDict>,
    ) -> PyResult<LTSeqTable> {
        crate::ops::mutation::modify_row_impl(py, self, pos, updates)
    }
}

/// Convert Arrow DataType to normalized lowercase schema type string.
/// This matches the Python-layer convention for schema representation.
fn datatype_to_schema_string(data_type: &datafusion::arrow::datatypes::DataType) -> String {
    use datafusion::arrow::datatypes::DataType;
    match data_type {
        // Integer types → int64
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "int64".to_string(),
        // Float types → float64
        DataType::Float16 | DataType::Float32 | DataType::Float64 => "float64".to_string(),
        // String types → string
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_string(),
        DataType::Binary | DataType::LargeBinary => "binary".to_string(),
        // Boolean → bool
        DataType::Boolean => "bool".to_string(),
        // Date/Time types
        DataType::Date32 | DataType::Date64 => "date32".to_string(),
        DataType::Timestamp(_, _) => "timestamp".to_string(),
        DataType::Time32(_) | DataType::Time64(_) => "time".to_string(),
        DataType::Duration(_) => "duration".to_string(),
        // Decimal → decimal (preserve precision info if needed, or simplify)
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => "decimal".to_string(),
        // Null type
        DataType::Null => "null".to_string(),
        // List/Struct types → use debug format
        _ => format!("{:?}", data_type).to_lowercase(),
    }
}

#[pymodule]
fn ltseq_core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<LTSeqTable>()?;
    m.add_class::<cursor::LTSeqCursor>()?;
    m.add_function(wrap_pyfunction!(transpiler::probe::_cast_class, m)?)?;
    m.add_function(wrap_pyfunction!(transpiler::probe::_holds, m)?)?;
    m.add_function(wrap_pyfunction!(engine::_set_layout_overrides, m)?)?;
    m.add_function(wrap_pyfunction!(engine::_engine_config, m)?)?;
    #[cfg(feature = "m0")]
    {
        m.add_function(wrap_pyfunction!(m0::_set_m0_prototypes, m)?)?;
        m.add_function(wrap_pyfunction!(m0::_m0_prototypes, m)?)?;
        m.add_function(wrap_pyfunction!(m0::_m0_build, m)?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;

    fn schema() -> Arc<ArrowSchema> {
        let x = Field::new("x", DataType::Int64, true);
        Arc::new(ArrowSchema::new(vec![x]))
    }

    /// Issue #161: a result built from no batches is a zero-row table with a
    /// plan, not a schema-only stub whose every use raises NoData.
    #[test]
    fn from_batches_without_batches_is_a_queryable_zero_row_table() {
        let table =
            LTSeqTable::from_batches(create_session_context(), Vec::new(), schema(), Vec::new())
                .expect("zero-row table");

        assert_eq!(table.require_schema().expect("schema"), &schema());
        let df = table.require_df().expect("zero-row table has a plan");
        let rows = RUNTIME.block_on((**df).clone().count()).expect("count");
        assert_eq!(rows, 0);
    }

    #[test]
    fn only_a_never_loaded_table_has_no_plan() {
        let table = LTSeqTable::unloaded(create_session_context());
        assert!(matches!(table.require_df(), Err(LtseqError::NoData)));
        assert!(table.schema.is_none());
    }
}
