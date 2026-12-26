//! Row-level mutation operations: insert_row, delete_rows, conditional_update, modify_row
//!
//! GIL layering (issue #142): the Python dict → Arrow conversion happens
//! under the GIL; the full-table collect and batch splicing (`*_exec`) run
//! through `gil::detached` and return `SeqFrameError`. `conditional_update`
//! only builds a plan and never executes.

use crate::engine::RUNTIME;
use crate::error::SeqFrameError;
use crate::gil::detached;
use crate::SeqFrameTable;
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::common::ScalarValue;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

// ============================================================================
// insert_row: Insert a row at a given position
// ============================================================================

pub fn insert_row_impl(
    py: Python<'_>,
    table: &SeqFrameTable,
    pos: i64,
    row_dict: &Bound<'_, PyDict>,
) -> PyResult<SeqFrameTable> {
    // Same error precedence as before: a table without data fails before
    // the row is even converted.
    let (_, schema) = table.require_df_and_schema()?;
    let new_batch = row_batch(&column_values(row_dict, schema)?, schema)?;
    detached(py, || insert_row_exec(table, pos, new_batch))
}

/// Collect the table and splice `new_batch` in at `pos` (GIL released).
fn insert_row_exec(
    table: &SeqFrameTable,
    pos: i64,
    new_batch: RecordBatch,
) -> Result<SeqFrameTable, SeqFrameError> {
    let (df, schema) = table.require_df_and_schema()?;

    let batches = collect_all(table)?;

    let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let pos = pos.clamp(0, num_rows as i64) as usize;

    // An empty table goes through the same alignment: the row is then the
    // only data, and its schema is the one the result carries.
    let (batches, splice_schema) = align_for_splice(batches, df, schema)?;
    let new_batch = RecordBatch::try_new(Arc::clone(&splice_schema), new_batch.columns().to_vec())
        .map_err(|e| SeqFrameError::with_context("Failed to splice the inserted row", e))?;

    let mut result_batches = Vec::new();
    let mut row_offset = 0usize;
    let mut inserted = false;

    for batch in &batches {
        let batch_len = batch.num_rows();
        if inserted {
            result_batches.push(batch.clone());
            row_offset += batch_len;
            continue;
        }

        let insert_pos_in_batch = pos.saturating_sub(row_offset);
        if insert_pos_in_batch < batch_len {
            if insert_pos_in_batch > 0 {
                result_batches.push(batch.slice(0, insert_pos_in_batch));
            }
            result_batches.push(new_batch.clone());
            if insert_pos_in_batch < batch_len {
                result_batches
                    .push(batch.slice(insert_pos_in_batch, batch_len - insert_pos_in_batch));
            }
            inserted = true;
        } else {
            result_batches.push(batch.clone());
        }
        row_offset += batch_len;
    }

    if !inserted {
        result_batches.push(new_batch);
    }

    SeqFrameTable::from_batches(
        Arc::clone(&table.session),
        result_batches,
        splice_schema,
        Vec::new(), // mutations invalidate declared order (mirrors Python _sort_keys = None)
    )
}

// ============================================================================
// delete_rows: Delete row at a given position
// ============================================================================

/// Runs with the GIL released (`lib.rs::delete_rows` wraps it in `gil::detached`).
pub fn delete_rows_impl(table: &SeqFrameTable, pos: i64) -> Result<SeqFrameTable, SeqFrameError> {
    let (df, schema) = table.require_df_and_schema()?;

    let batches = collect_all(table)?;

    let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

    if pos < 0 || pos as usize >= num_rows {
        return Ok(SeqFrameTable::from_df_with_schema(
            Arc::clone(&table.session),
            (**df).clone(),
            Arc::clone(schema),
            Vec::new(),
            None,
        ));
    }

    let pos = pos as usize;
    let mut result_batches = Vec::new();
    let mut row_offset = 0usize;

    for batch in &batches {
        let batch_len = batch.num_rows();
        let row_end = row_offset + batch_len;

        // Only the batch that contains `pos` is spliced. (`saturating_sub`
        // here used to yield 0 for every batch *after* the target, deleting
        // their first rows too; only visible on multi-batch tables.)
        if pos < row_offset || pos >= row_end {
            result_batches.push(batch.clone());
        } else {
            let delete_pos_in_batch = pos - row_offset;
            if delete_pos_in_batch > 0 {
                result_batches.push(batch.slice(0, delete_pos_in_batch));
            }
            let after_start = delete_pos_in_batch + 1;
            if after_start < batch_len {
                result_batches.push(batch.slice(after_start, batch_len - after_start));
            }
        }
        row_offset += batch_len;
    }

    // Deleting the only row leaves no batches: the result is then a zero-row
    // table with the plan's schema (which carries the collected metadata).
    SeqFrameTable::from_batches(
        Arc::clone(&table.session),
        result_batches,
        Arc::clone(df.schema().inner()),
        Vec::new(), // mutations invalidate declared order (mirrors Python _sort_keys = None)
    )
}

// ============================================================================
// conditional_update: Update columns where predicate is True
// ============================================================================

pub fn conditional_update_impl(
    table: &SeqFrameTable,
    expr_dict: &Bound<'_, PyDict>,
    updates: &Bound<'_, PyDict>,
) -> PyResult<SeqFrameTable> {
    let (df, schema) = table.require_df_and_schema()?;

    if updates.is_empty() {
        return Ok(SeqFrameTable::from_df_with_schema(
            Arc::clone(&table.session),
            (**df).clone(),
            Arc::clone(schema),
            Vec::new(),
            None,
        ));
    }

    // A failure reading the values drops the predicate on a guarded stack.
    let predicate = crate::stack::Parsed::new(crate::types::dict_to_py_expr(expr_dict)?);
    let update_map: std::collections::HashMap<String, ScalarValue> =
        column_values(updates, schema)?.into_iter().collect();
    let predicate = predicate.into_inner();
    crate::stack::planned(|| conditional_update_parsed(table, df, schema, predicate, update_map))
}

/// [`conditional_update_impl`] once its predicate and values are deserialized.
fn conditional_update_parsed(
    table: &SeqFrameTable,
    df: &Arc<datafusion::dataframe::DataFrame>,
    schema: &Arc<Schema>,
    predicate: crate::types::PyExpr,
    update_map: std::collections::HashMap<String, ScalarValue>,
) -> Result<SeqFrameTable, SeqFrameError> {
    let predicate_expr = crate::transpiler::pyexpr_to_datafusion(predicate, schema)?;

    // Plan building only; nothing executes here.
    let result_df = {
        use datafusion::common::Column;
        use datafusion::logical_expr::case;
        use datafusion::prelude::lit;

        let mut select_exprs = Vec::new();

        for field in schema.fields() {
            let col_name = field.name();
            let col_expr = datafusion::prelude::Expr::Column(Column::new_unqualified(col_name));

            if let Some(scalar) = update_map.get(col_name) {
                let updated_expr = case(predicate_expr.clone())
                    .when(lit(true), lit(scalar.clone()))
                    .otherwise(col_expr.clone())
                    .map_err(|e| {
                        SeqFrameError::Runtime(format!(
                            "Failed to build CASE for '{}': {}",
                            col_name, e
                        ))
                    })?
                    .alias(col_name);
                select_exprs.push(updated_expr);
            } else {
                select_exprs.push(col_expr);
            }
        }

        (**df).clone().select(select_exprs).map_err(|e| {
            SeqFrameError::Runtime(format!("Conditional update execution failed: {}", e))
        })?
    };

    Ok(SeqFrameTable::from_df_with_schema(
        Arc::clone(&table.session),
        result_df,
        Arc::clone(schema),
        Vec::new(), // mutations invalidate declared order (mirrors Python _sort_keys = None)
        None,
    ))
}

// ============================================================================
// modify_row: Modify specific columns at a row position
// ============================================================================

pub fn modify_row_impl(
    py: Python<'_>,
    table: &SeqFrameTable,
    pos: i64,
    updates: &Bound<'_, PyDict>,
) -> PyResult<SeqFrameTable> {
    let (_, schema) = table.require_df_and_schema()?;
    let update_map = column_values(updates, schema)?;
    detached(py, || modify_row_exec(table, pos, &update_map))
}

/// Collect the table and rewrite the row at `pos` (GIL released).
fn modify_row_exec(
    table: &SeqFrameTable,
    pos: i64,
    update_map: &[(String, ScalarValue)],
) -> Result<SeqFrameTable, SeqFrameError> {
    let (df, schema) = table.require_df_and_schema()?;

    let batches = collect_all(table)?;

    let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

    if pos < 0 || pos as usize >= num_rows || update_map.is_empty() {
        return Ok(SeqFrameTable::from_df_with_schema(
            Arc::clone(&table.session),
            (**df).clone(),
            Arc::clone(schema),
            Vec::new(),
            None,
        ));
    }

    let pos = pos as usize;
    let (batches, splice_schema) = align_for_splice(batches, df, schema)?;

    let mut result_batches = Vec::new();
    let mut row_offset = 0usize;

    for batch in &batches {
        let batch_len = batch.num_rows();
        let row_start = row_offset;
        let row_end = row_offset + batch_len;

        if pos < row_start || pos >= row_end {
            result_batches.push(batch.clone());
        } else {
            let local_pos = pos - row_start;

            let mut new_columns: Vec<ArrayRef> = Vec::new();
            for (i, field) in schema.fields().iter().enumerate() {
                let col = batch.column(i).clone();
                let col_name = field.name().as_str();

                if let Some((_, scalar)) = update_map.iter().find(|(c, _)| c == col_name) {
                    let new_val: ArrayRef = scalar.to_array_of_size(1).map_err(|e| {
                        SeqFrameError::with_context("Failed to create scalar array", e)
                    })?;
                    let updated_col = compute_replace_at(&col, local_pos, &new_val.slice(0, 1))
                        .map_err(|e| SeqFrameError::with_context("replace_at failed", e))?;
                    new_columns.push(updated_col);
                } else {
                    new_columns.push(col);
                }
            }
            let new_batch = RecordBatch::try_new(Arc::clone(&splice_schema), new_columns)
                .map_err(|e| SeqFrameError::with_context("Failed to create batch", e))?;
            result_batches.push(new_batch);
        }
        row_offset += batch_len;
    }

    SeqFrameTable::from_batches(
        Arc::clone(&table.session),
        result_batches,
        splice_schema,
        Vec::new(), // mutations invalidate declared order (mirrors Python _sort_keys = None)
    )
}

// ============================================================================
// Helpers
// ============================================================================

/// Full-table collect for the copy-on-write mutations, in table order: the
/// positional ones count rows in it.
fn collect_all(table: &SeqFrameTable) -> Result<Vec<RecordBatch>, SeqFrameError> {
    RUNTIME
        .block_on(table.ordered_df()?.collect())
        .map_err(|e| SeqFrameError::with_context("Failed to collect data", e))
}

/// Rebase the collected batches onto the one schema `insert` / `modify` splice
/// their new data under, and return that schema.
///
/// `from_batches` rejects any batch the first batch's schema does not contain,
/// so every spliced batch needs the same schema, and neither the table schema
/// (which the new data was validated against) nor the collected schema works
/// on its own. The collected schema can carry schema-level metadata the table
/// schema lacks: the `pandas` key from_pandas attaches survives the scan, while
/// a derived table's schema is rebuilt without it. The table schema can allow
/// nulls the batches do not: join and link schemas mark every right-side field
/// nullable, while an inner join keeps a non-nullable right column
/// non-nullable. So take the collected schema, for its exact types and
/// metadata, and make a field nullable wherever the table schema allows nulls.
/// The rebase only widens nullability, so it is zero-copy.
///
/// An empty table can collect to no batches at all (a filter that matches
/// nothing emits none). The plan's schema then stands in for the collected
/// one; it carries the same metadata.
fn align_for_splice(
    batches: Vec<RecordBatch>,
    df: &datafusion::dataframe::DataFrame,
    table_schema: &Schema,
) -> Result<(Vec<RecordBatch>, SchemaRef), SeqFrameError> {
    let collected = batches
        .first()
        .map(|batch| batch.schema())
        .unwrap_or_else(|| Arc::clone(df.schema().inner()));
    let fields: Vec<FieldRef> = collected
        .fields()
        .iter()
        .zip(table_schema.fields())
        .map(|(field, table_field)| {
            if table_field.is_nullable() && !field.is_nullable() {
                Arc::new(field.as_ref().clone().with_nullable(true))
            } else {
                Arc::clone(field)
            }
        })
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        collected.metadata().clone(),
    ));

    let batches = batches
        .into_iter()
        .map(|batch| batch.with_schema(Arc::clone(&schema)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| SeqFrameError::with_context("Failed to align the collected batches", e))?;
    Ok((batches, schema))
}

/// The values a mutation writes, in the order given: each `{column:
/// payload}` entry decoded as a literal inside an expression is
/// (`dict_to_literal`; Python encodes it as one) and placed into the
/// column's type (`transpiler::column_value`). Each scalar has the column's
/// exact type, encoding included, because `insert` and `modify` splice it
/// into the collected batches as it is (a Parquet scan yields Utf8View, a
/// pandas categorical a dictionary). A key that is not a column, or a value
/// the column cannot hold exactly, is an error: nothing is skipped or
/// written as NULL instead (#194).
fn column_values(
    values: &Bound<'_, PyDict>,
    schema: &Schema,
) -> PyResult<Vec<(String, ScalarValue)>> {
    values
        .iter()
        .map(|(key, payload)| {
            let name: String = key
                .extract()
                .map_err(|e| SeqFrameError::with_context("Invalid column name", e))?;
            let field = schema
                .field_with_name(&name)
                .map_err(|_| SeqFrameError::ColumnNotFound(name.clone()))?;
            let payload = payload.cast::<PyDict>().map_err(|_| {
                SeqFrameError::Validation(format!(
                    "the value for column '{name}' must be a Literal payload dict"
                ))
            })?;
            let literal = crate::types::dict_to_literal(payload)?;
            let value = crate::transpiler::column_value(
                literal.to_scalar_value(),
                field.data_type(),
                &format!("column '{name}'"),
            )
            .map_err(SeqFrameError::Validation)?;
            Ok((name, value))
        })
        .collect()
}

/// The one-row batch `insert` splices in: the given values, and NULL in
/// every column without one.
fn row_batch(values: &[(String, ScalarValue)], schema: &Arc<Schema>) -> PyResult<RecordBatch> {
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for field in schema.fields() {
        let scalar = match values.iter().find(|(name, _)| name == field.name()) {
            Some((_, value)) => value.clone(),
            None => ScalarValue::try_from(field.data_type())
                .map_err(|e| SeqFrameError::with_context("Failed to create null scalar", e))?,
        };
        let arr: ArrayRef = scalar
            .to_array_of_size(1)
            .map_err(|e| SeqFrameError::with_context("Failed to create array from scalar", e))?;
        arrays.push(arr);
    }

    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(|e| {
        SeqFrameError::with_context("Failed to create record batch for insert", e).into()
    })
}

fn compute_replace_at(
    col: &ArrayRef,
    pos: usize,
    new_val: &ArrayRef,
) -> Result<ArrayRef, datafusion::arrow::error::ArrowError> {
    use datafusion::arrow::compute::cast;

    let col_type = col.data_type();
    let cast_new_val = if new_val.data_type() != col_type {
        cast(new_val, col_type)?
    } else {
        new_val.clone()
    };

    let len = col.len();

    let mut new_arrays: Vec<ArrayRef> = Vec::new();

    if pos > 0 {
        new_arrays.push(col.slice(0, pos));
    }
    new_arrays.push(cast_new_val.slice(0, 1));
    if pos + 1 < len {
        new_arrays.push(col.slice(pos + 1, len - pos - 1));
    }

    let refs: Vec<&dyn Array> = new_arrays.iter().map(|a| a.as_ref()).collect();
    datafusion::arrow::compute::concat(&refs)
}
