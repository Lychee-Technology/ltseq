//! Set operations: distinct, union, intersect, diff, is_subset, rvs, step
//!
//! This module contains helper functions for set-theoretic table operations.
//! The actual methods are implemented in the #[pymethods] impl block in lib.rs
//! due to PyO3 constraints (only one #[pymethods] impl block per struct is allowed).
//!
//! # Operations Provided
//!
//! ## Deduplication
//! - **distinct_impl**: Remove duplicate rows based on key columns
//!
//! ## Set Algebra
//! - **union_impl**: Vertically concatenate two tables (UNION ALL)
//! - **intersect_impl**: Return rows present in both tables (deduplicated)
//! - **diff_impl**: Return rows in first table but not in second
//! - **is_subset_impl**: Check if first table is a subset of second
//!
//! ## Sequence
//! - **rvs_impl**: Reverse row order
//! - **step_impl**: Take every nth row
//!
//! # Implementation Pattern
//!
//! Fully native DataFusion plans (issue #91 PR 6): semi/anti joins for the
//! set algebra, row_number windows for keyed distinct / rvs / step. No SQL
//! strings, no temp-table registration; the only materialization is the
//! scalar `is_subset` count.
//!
//! GIL layering (issue #142): key-column parsing happens under the GIL; the
//! position snapshot (`rvs` / `step` / keyed `distinct`) and the `is_subset`
//! count run through `gil::detached`, so those halves return `SeqFrameError`.
//! The rest of each operation clones and joins plans that may hold deep
//! expressions, so it runs through `stack::planned` once its keys are
//! parsed (#335).

use crate::engine::RUNTIME;
use crate::error::SeqFrameError;
use crate::gil::detached;
use crate::ops::common::{column, free_names, join_on_columns, select_windowed};
use crate::SeqFrameTable;
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::common::Column;
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::{Expr, ExprFunctionExt, JoinType, SortExpr};
use datafusion::prelude::*;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

// ============================================================================
// Helper Functions for Set Operations
// ============================================================================

/// Determine comparison columns from optional key expression or use all columns
fn get_compare_columns(
    key_expr_dict: Option<&Bound<'_, PyDict>>,
    schema: &ArrowSchema,
) -> PyResult<Vec<String>> {
    let compare_cols: Vec<String> = if let Some(expr_dict) = key_expr_dict {
        extract_key_columns(expr_dict, schema)?
    } else {
        schema
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect()
    };

    if compare_cols.is_empty() {
        return Err(SeqFrameError::Validation("No columns specified for comparison".into()).into());
    }
    Ok(compare_cols)
}

/// Create result SeqFrameTable from DataFrame.
///
/// Set operations (union/intersect/diff) and rvs merge or reorder rows, so
/// the input sort metadata no longer describes the result: always empty.
fn create_result_table(
    session: &Arc<SessionContext>,
    result_df: datafusion::dataframe::DataFrame,
) -> SeqFrameTable {
    SeqFrameTable::from_df(Arc::clone(session), result_df, Vec::new(), None)
}

/// All columns of the schema as unqualified column expressions.
fn all_column_exprs(schema: &ArrowSchema) -> Vec<Expr> {
    schema
        .fields()
        .iter()
        .map(|f| Expr::Column(Column::new_unqualified(f.name())))
        .collect()
}

/// A 0-based row-position column over the whole (single-partition) input.
///
/// `ROW_NUMBER() OVER ()` carries no ORDER BY, so it is only deterministic
/// over a single in-order partition. The UInt64 output is cast to Int64 so
/// downstream arithmetic stays in plain integer types (the legacy SQL's
/// `% n = 0` comparison broke on Decimal128 type-inference — step(1) never
/// worked before this migration).
fn row_position_expr() -> Expr {
    cast(row_number(), DataType::Int64) - lit(1i64)
}

/// Snapshot the table into a single in-order partition so a row-position
/// window over it is deterministic.
///
/// rvs/step operate on PHYSICAL row positions: on a lazy multi-partition
/// plan, the coalesce feeding an unordered window does not preserve order,
/// so positions must be assigned over a materialized snapshot. The legacy
/// SQL path did the same (collect → MemTable → re-scan); this is one scan
/// fewer and registers nothing.
///
/// The collected batches are read back as they are, one stream in their
/// order (`SeqFrameTable::read_collected`), not copied into one batch first
/// (#155): that copy held the table twice while it was made. A MemTable of
/// the batches would not do, since DataFusion splits one into partitions
/// once it holds enough batches, and the partitions come back in any order.
fn snapshot_single_partition(
    table: &SeqFrameTable,
) -> Result<datafusion::dataframe::DataFrame, SeqFrameError> {
    // Positions count rows in table order.
    let df = table.ordered_df()?;
    let plan_schema = Arc::clone(df.schema().inner());
    let batches = RUNTIME.block_on(df.collect()).map_err(|e| {
        SeqFrameError::Runtime(format!("Failed to collect for position snapshot: {}", e))
    })?;

    // A zero-row plan can collect to no batches: the snapshot then has the
    // plan's schema, so the result is a zero-row table, not NoData.
    let schema = batches.first().map(|b| b.schema()).unwrap_or(plan_schema);
    SeqFrameTable::read_collected(&table.session, batches, schema, &[])
        .map_err(|e| SeqFrameError::Runtime(format!("Failed to read snapshot: {}", e)))
}

// ============================================================================
// Public API Functions
// ============================================================================

/// Helper function to remove duplicate rows
///
/// Args:
///     py: GIL token; the keyed path snapshots the table with the GIL released
///     table: Reference to SeqFrameTable
///     key_exprs: Column expressions to determine uniqueness (empty = use all columns)
pub fn distinct_impl(
    py: Python<'_>,
    table: &SeqFrameTable,
    key_exprs: Vec<Bound<'_, PyDict>>,
) -> PyResult<SeqFrameTable> {
    // A never-loaded table yields another never-loaded table
    if table.dataframe.is_none() {
        return Ok(SeqFrameTable::unloaded(Arc::clone(&table.session)));
    }

    let (df, schema) = table.require_df_and_schema()?;

    // If no key columns specified, use simple distinct on all columns
    if key_exprs.is_empty() {
        return crate::stack::planned(|| distinct_all_columns(table, df));
    }

    // Convert key expressions to column names (needs the GIL)
    let key_cols = extract_key_cols_from_exprs(&key_exprs, schema)?;

    // Snapshot + window plan: pure Rust, GIL released
    detached(py, || distinct_with_keys(table, schema, &key_cols))
}

/// Simple distinct on all columns
fn distinct_all_columns(
    table: &SeqFrameTable,
    df: &Arc<datafusion::dataframe::DataFrame>,
) -> Result<SeqFrameTable, SeqFrameError> {
    // Plan building only; nothing executes here.
    let distinct_df = (**df)
        .clone()
        .distinct()
        .map_err(|e| SeqFrameError::Runtime(format!("Distinct execution failed: {}", e)))?;

    Ok(SeqFrameTable::from_df_with_schema(
        Arc::clone(&table.session),
        distinct_df,
        // SAFETY: schema validated by require_df_and_schema() before this function
        Arc::clone(table.schema.as_ref().expect("schema validated by caller")),
        Vec::new(), // distinct reorders rows: sort metadata no longer holds
        None,
    ))
}

/// Extract column names from key expressions
fn extract_key_cols_from_exprs(
    key_exprs: &[Bound<'_, PyDict>],
    schema: &ArrowSchema,
) -> PyResult<Vec<String>> {
    let mut key_cols = Vec::new();
    for expr_dict in key_exprs.iter() {
        // A refused key may be deep: it drops on a guarded stack.
        let py_expr = crate::stack::Parsed::new(crate::types::dict_to_py_expr(expr_dict)?);

        let col_name = match &*py_expr {
            crate::types::PyExpr::Column(name) => name.clone(),
            _ => {
                return Err(SeqFrameError::Validation(
                    "distinct() key expressions must be simple column references".into(),
                )
                .into())
            }
        };

        if !schema.fields().iter().any(|f| f.name() == &col_name) {
            return Err(SeqFrameError::Validation(format!(
                "Column '{}' not found in schema",
                col_name
            ))
            .into());
        }
        key_cols.push(col_name);
    }
    Ok(key_cols)
}

/// Distinct with specific key columns: keep the FIRST occurrence of each key
/// in the table's current row order (e.g. sort desc then distinct-by-id keeps
/// each id's maximum). The legacy SQL got this via materialization plus the
/// implicit tie-break of `ORDER BY <partition keys>`; natively we make the
/// tie-break explicit — a row-position column over a single-partition
/// snapshot — because a partitioned window over a lazy multi-partition plan
/// does not preserve input order.
fn distinct_with_keys(
    table: &SeqFrameTable,
    schema: &Arc<ArrowSchema>,
    key_cols: &[String],
) -> Result<SeqFrameTable, SeqFrameError> {
    let key_exprs: Vec<Expr> = key_cols
        .iter()
        .map(|c| Expr::Column(Column::new_unqualified(c)))
        .collect();

    // Named against the input, which may have columns of these names (#346).
    let [pos, rn_name] = free_names(["__distinct_pos__", "__distinct_rn__"], schema, &[]);
    let mut stage = all_column_exprs(schema);
    stage.push(row_position_expr().alias(&pos));

    let rn = row_number()
        .partition_by(key_exprs)
        .order_by(vec![SortExpr::new(column(&pos), true, false)])
        .build()
        .map_err(|e| SeqFrameError::Runtime(format!("Failed to build distinct window: {}", e)))?
        .alias(&rn_name);

    // The windows are staged under free names too (`select_windowed`).
    let distinct_df = select_windowed(snapshot_single_partition(table)?, stage)
        .and_then(|d| {
            let mut with_rn = all_column_exprs(schema);
            with_rn.push(column(&pos));
            with_rn.push(rn);
            select_windowed(d, with_rn)
        })
        .and_then(|d| d.filter(column(&rn_name).eq(lit(1i64))))
        .and_then(|d| d.sort(vec![SortExpr::new(column(&pos), true, false)]))
        .and_then(|d| d.select(all_column_exprs(schema)))
        .map_err(|e| SeqFrameError::Runtime(format!("Distinct execution failed: {}", e)))?;

    Ok(SeqFrameTable::from_df_with_schema(
        Arc::clone(&table.session),
        distinct_df,
        // SAFETY: schema validated by require_df_and_schema() before this function
        Arc::clone(table.schema.as_ref().expect("schema validated by caller")),
        Vec::new(), // distinct reorders rows: sort metadata no longer holds
        None,
    ))
}

/// Union: Vertically concatenate two tables with compatible schemas
///
/// Combines all rows from both tables (equivalent to UNION ALL).
/// Schemas must match exactly in column names and order.
///
/// It clones plans that may hold deep expressions, so `lib.rs` runs it
/// through `stack::planned` (#335).
pub fn union_impl(
    table1: &SeqFrameTable,
    table2: &SeqFrameTable,
) -> Result<SeqFrameTable, SeqFrameError> {
    let (df1, schema1) = table1.require_df_and_schema()?;
    let (df2, schema2) = table2.require_df_and_schema()?;

    // Check that column names match
    let cols1: Vec<&str> = schema1.fields().iter().map(|f| f.name().as_str()).collect();
    let cols2: Vec<&str> = schema2.fields().iter().map(|f| f.name().as_str()).collect();

    if cols1 != cols2 {
        return Err(SeqFrameError::SchemaMismatch(format!(
            "Schema mismatch: {:?} vs {:?}",
            cols1, cols2
        )));
    }

    // Plan building only; nothing executes here.
    let union_df = widened_for_union(df1, schema1, schema2)
        .and_then(|left| left.union(widened_for_union(df2, schema2, schema1)?))
        .map_err(|e| SeqFrameError::Runtime(format!("Union failed: {}", e)))?;

    Ok(create_result_table(&table1.session, union_df))
}

/// `df` with each decimal32/64 column cast to decimal128 where the other
/// input's column of that position has another integer or decimal type
/// (#241). DataFusion's union coercion would otherwise cast the decimal to
/// the integer type, or clamp the precision two narrow decimals meet at.
fn widened_for_union(
    df: &Arc<datafusion::dataframe::DataFrame>,
    schema: &ArrowSchema,
    other: &ArrowSchema,
) -> datafusion::error::Result<datafusion::dataframe::DataFrame> {
    use crate::transpiler::narrow_decimals::{widened, widens};
    let pairs = schema.fields().iter().zip(other.fields());
    if !pairs
        .clone()
        .any(|(f, o)| widens([f.data_type(), o.data_type()]))
    {
        return Ok((**df).clone());
    }
    let columns: Vec<Expr> = pairs
        .map(|(field, other)| {
            let column = Expr::Column(Column::new_unqualified(field.name()));
            if widens([field.data_type(), other.data_type()]) {
                widened(column, field.data_type()).alias(field.name())
            } else {
                column
            }
        })
        .collect();
    (**df).clone().select(columns)
}

/// Intersect: Return rows present in both tables
///
/// Returns rows that appear in both tables based on key columns, deduplicated
/// (the legacy SQL used SELECT DISTINCT ... WHERE EXISTS).
/// If no key expression provided, uses all columns.
pub fn intersect_impl(
    table1: &SeqFrameTable,
    table2: &SeqFrameTable,
    key_expr_dict: Option<Bound<'_, PyDict>>,
) -> PyResult<SeqFrameTable> {
    let compare_cols = compare_columns(table1, table2, key_expr_dict)?;
    crate::stack::planned(|| {
        let joined = semi_anti_on_keys(table1, table2, &compare_cols, JoinType::LeftSemi)?;
        // LeftSemi does not deduplicate the left side; the legacy semantics did.
        let deduped = joined
            .distinct()
            .map_err(|e| SeqFrameError::Runtime(format!("Intersect distinct failed: {}", e)))?;
        Ok(create_result_table(&table1.session, deduped))
    })
}

/// Diff: Return rows in first table but not in second
///
/// Returns rows from the left table that don't appear in the right table,
/// preserving left-side duplicates (the legacy SQL had no DISTINCT here).
/// If no key expression provided, uses all columns.
pub fn diff_impl(
    table1: &SeqFrameTable,
    table2: &SeqFrameTable,
    key_expr_dict: Option<Bound<'_, PyDict>>,
) -> PyResult<SeqFrameTable> {
    let compare_cols = compare_columns(table1, table2, key_expr_dict)?;
    crate::stack::planned(|| {
        let joined = semi_anti_on_keys(table1, table2, &compare_cols, JoinType::LeftAnti)?;
        Ok(create_result_table(&table1.session, joined))
    })
}

/// Is Subset: Check if first table is a subset of second table
///
/// Returns true if all rows in the left table also appear in the right table.
/// If no key expression provided, uses all columns.
pub fn is_subset_impl(
    py: Python<'_>,
    table1: &SeqFrameTable,
    table2: &SeqFrameTable,
    key_expr_dict: Option<Bound<'_, PyDict>>,
) -> PyResult<bool> {
    // t1 ⊆ t2 iff anti-join(t1, t2) is empty. count() is a scalar terminal,
    // so executing it here is within the no-materialization rule.
    let compare_cols = compare_columns(table1, table2, key_expr_dict)?;
    let missing = detached(py, || {
        let anti = semi_anti_on_keys(table1, table2, &compare_cols, JoinType::LeftAnti)?;
        RUNTIME
            .block_on(anti.count())
            .map_err(|e| SeqFrameError::Runtime(format!("Subset count failed: {}", e)))
    })?;
    Ok(missing == 0)
}

/// The columns `intersect`, `diff` and `is_subset` compare, read from the
/// key expression under the GIL, once both tables are checked to have a
/// plan and a schema.
fn compare_columns(
    table1: &SeqFrameTable,
    table2: &SeqFrameTable,
    key_expr_dict: Option<Bound<'_, PyDict>>,
) -> PyResult<Vec<String>> {
    let (_, schema1) = table1.require_df_and_schema()?;
    table2.require_df_and_schema()?;
    get_compare_columns(key_expr_dict.as_ref(), schema1)
}

/// Native LeftSemi / LeftAnti join of the two tables on the comparison
/// columns. NULL keys never match (join equality), which is exactly the
/// legacy EXISTS / NOT EXISTS behavior.
fn semi_anti_on_keys(
    table1: &SeqFrameTable,
    table2: &SeqFrameTable,
    compare_cols: &[String],
    join_type: JoinType,
) -> Result<datafusion::dataframe::DataFrame, SeqFrameError> {
    let (df1, schema1) = table1.require_df_and_schema()?;
    let (df2, schema2) = table2.require_df_and_schema()?;

    let failed = |e| SeqFrameError::Runtime(format!("Set operation join failed: {}", e));
    if let Some(on) = widened_set_keys(compare_cols, schema1, schema2) {
        // Both sides name each key alike, so they are told apart by alias.
        return (**df1)
            .clone()
            .alias(LEFT)
            .and_then(|left| left.join_on((**df2).clone().alias(RIGHT)?, join_type, on))
            .map_err(failed);
    }
    let keys: Vec<&str> = compare_cols.iter().map(|s| s.as_str()).collect();
    join_on_columns((**df1).clone(), (**df2).clone(), join_type, &keys, &keys).map_err(failed)
}

const LEFT: &str = "__seqframe_left";
const RIGHT: &str = "__seqframe_right";

/// The equalities of the compared columns when one pair has a decimal32/64
/// to widen to decimal128 (`join::widened_key_equalities`, #241), on the
/// inputs aliased [`LEFT`] and [`RIGHT`]; `None` otherwise, and when a
/// compared column is missing from the right table, whose join by name
/// reports that.
fn widened_set_keys(
    compare_cols: &[String],
    schema1: &ArrowSchema,
    schema2: &ArrowSchema,
) -> Option<Vec<Expr>> {
    let mut keys = Vec::with_capacity(compare_cols.len());
    let mut types = Vec::with_capacity(compare_cols.len());
    for name in compare_cols {
        types.push((
            schema1.field_with_name(name).ok()?.data_type().clone(),
            schema2.field_with_name(name).ok()?.data_type().clone(),
        ));
        keys.push((
            Expr::Column(Column::new(Some(LEFT), name)),
            Expr::Column(Column::new(Some(RIGHT), name)),
        ));
    }
    crate::ops::join::widened_key_equalities(keys, &types)
}

/// Reverse: Return rows in reversed order
///
/// Assigns a native row-position column, sorts by it descending, and projects
/// it away. Determinism matches the legacy SQL: single in-order partition.
///
/// Runs with the GIL released (`lib.rs::rvs` wraps it in `gil::detached`).
pub fn rvs_impl(table: &SeqFrameTable) -> Result<SeqFrameTable, SeqFrameError> {
    let (_, schema) = table.require_df_and_schema()?;

    // Named against the input, which may have a column of this name (#346).
    let [pos] = free_names(["__rvs_pos__"], schema, &[]);
    let mut stage = all_column_exprs(schema);
    stage.push(row_position_expr().alias(&pos));

    let result_df = select_windowed(snapshot_single_partition(table)?, stage)
        .and_then(|d| d.sort(vec![SortExpr::new(column(&pos), false, true)]))
        .and_then(|d| d.select(all_column_exprs(schema)))
        .map_err(|e| SeqFrameError::Runtime(format!("rvs failed: {}", e)))?;

    Ok(SeqFrameTable::from_df_with_schema(
        Arc::clone(&table.session),
        result_df,
        Arc::clone(schema),
        Vec::new(), // sort order is no longer valid
        None,
    ))
}

/// Step: Take every nth row (0-based, rows 0, n, 2n, …)
///
/// Runs with the GIL released (`lib.rs::step` wraps it in `gil::detached`).
pub fn step_impl(table: &SeqFrameTable, n: usize) -> Result<SeqFrameTable, SeqFrameError> {
    if n == 0 {
        return Err(SeqFrameError::Validation("step() n must be >= 1".into()));
    }

    let (_, schema) = table.require_df_and_schema()?;

    // Named against the input, which may have a column of this name (#346).
    let [pos] = free_names(["__step_pos__"], schema, &[]);
    let mut stage = all_column_exprs(schema);
    stage.push(row_position_expr().alias(&pos));

    // The sort by position keeps the kept rows in input order: DataFusion
    // may repartition the filter, and nothing above it requires an order.
    let result_df = select_windowed(snapshot_single_partition(table)?, stage)
        .and_then(|d| d.filter((column(&pos) % lit(n as i64)).eq(lit(0i64))))
        .and_then(|d| d.sort(vec![SortExpr::new(column(&pos), true, false)]))
        .and_then(|d| d.select(all_column_exprs(schema)))
        .map_err(|e| SeqFrameError::Runtime(format!("step failed: {}", e)))?;

    Ok(SeqFrameTable::from_df_with_schema(
        Arc::clone(&table.session),
        result_df,
        Arc::clone(schema),
        Vec::new(),
        None,
    ))
}

/// Helper function to extract column names from a key expression dict
///
/// Currently handles single column keys: lambda r: r.id
/// For multiple columns, leave on=None (uses all columns)
fn extract_key_columns(
    expr_dict: &Bound<'_, PyDict>,
    schema: &ArrowSchema,
) -> PyResult<Vec<String>> {
    use crate::types::dict_to_py_expr;
    use crate::types::PyExpr;

    // A refused key may be deep: it drops on a guarded stack.
    let py_expr = crate::stack::Parsed::new(dict_to_py_expr(expr_dict)?);

    let mut columns = Vec::new();

    match &*py_expr {
        PyExpr::Column(name) => columns.push(name.clone()),
        _ => {
            return Err(SeqFrameError::Validation(
                "on= argument must be a single column reference (e.g., lambda r: r.id). \
                 For multiple columns, leave on=None to use all columns."
                    .into(),
            )
            .into());
        }
    }

    for col in &columns {
        if schema.field_with_name(col).is_err() {
            return Err(SeqFrameError::Validation(format!(
                "Column '{}' not found in schema. Available columns: {:?}",
                col,
                schema.fields().iter().map(|f| f.name()).collect::<Vec<_>>()
            ))
            .into());
        }
    }

    Ok(columns)
}
