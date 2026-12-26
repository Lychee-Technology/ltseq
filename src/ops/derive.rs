//! Standard column derivation operations
//!
//! This module handles the derivation of new columns from existing data using
//! standard DataFusion expressions. For window functions, it delegates to the
//! window module.
//!
//! # Standard vs Window Derivations
//!
//! Standard derivations:
//! - Use DataFusion's native expression evaluation
//! - Examples: arithmetic (a + b), comparisons (x > 5), simple functions
//! - Performance: Single table scan, no sorting required
//!
//! Window derivations:
//! - Use native DataFusion window expressions
//! - Examples: LAG/LEAD (shift), rolling aggregations, cumulative sums
//! - Handled by: crate::ops::window module
//! - This module detects window functions and delegates

use crate::error::SeqFrameError;
use crate::transpiler::pyexpr_to_datafusion;
use crate::types::{dict_to_py_expr, PyExpr};
use crate::SeqFrameTable;
use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::dataframe::DataFrame;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

/// Helper function to derive new columns from expressions
///
/// This performs non-window function derivations using DataFusion expressions.
/// For window functions, it delegates to derive_with_window_functions_impl.
///
/// Args:
///     table: Reference to SeqFrameTable
///     derived_cols: Dictionary mapping column names to expression dicts
pub fn derive_impl(
    table: &SeqFrameTable,
    derived_cols: &Bound<'_, PyDict>,
) -> PyResult<SeqFrameTable> {
    // 1. Get schema and DataFrame
    let (df, schema) = table.require_df_and_schema()?;

    // 2. Deserialize all expressions once (avoids double deserialization)
    // A later failure drops the expressions already parsed on a guarded stack.
    let mut parsed_cols: crate::stack::Parsed<Vec<(String, PyExpr)>> =
        crate::stack::Parsed::new(Vec::with_capacity(derived_cols.len()));

    for (col_name, expr_item) in derived_cols.iter() {
        let col_name_str = col_name
            .extract::<String>()
            .map_err(|_| SeqFrameError::Validation("Column name must be string".into()))?;

        let expr_dict = expr_item
            .cast::<PyDict>()
            .map_err(|_| SeqFrameError::Validation("Expression must be dict".into()))?;

        parsed_cols.push((col_name_str, dict_to_py_expr(expr_dict)?));
    }

    let parsed_cols = parsed_cols.into_inner();
    crate::stack::planned(|| derive_parsed(table, df, schema, parsed_cols))
}

fn derive_parsed(
    table: &SeqFrameTable,
    df: &Arc<DataFrame>,
    schema: &ArrowSchema,
    parsed_cols: Vec<(String, PyExpr)>,
) -> Result<SeqFrameTable, SeqFrameError> {
    let has_window_functions = parsed_cols
        .iter()
        .any(|(_, py_expr)| crate::transpiler::contains_window_function(py_expr));

    // 3. Handle window functions — pass pre-parsed expressions to avoid re-deserialization
    if has_window_functions {
        return crate::ops::window::derive_with_window_functions_from_parsed(
            table,
            schema,
            df,
            &parsed_cols,
        );
    }

    // 4. Standard (non-window) derivation using already-parsed expressions
    let mut derived_exprs = Vec::new();
    let mut derived_names = std::collections::HashSet::new();

    for (col_name_str, py_expr) in parsed_cols {
        let df_expr = pyexpr_to_datafusion(py_expr, schema)?.alias(&col_name_str);

        derived_names.insert(col_name_str.clone());
        derived_exprs.push((col_name_str, df_expr));
    }

    // 5. Apply derivation via select with replace-or-add semantics (issue
    // #125 finding 4): an existing name is replaced in place, new names
    // append — never a duplicate column.
    let all_exprs = crate::ops::common::merge_derived_columns(schema, derived_exprs);
    // Overwriting a sort key invalidates the declared order from that key on;
    // the rows of this result still come in the input's order.
    let sort_specs =
        crate::ops::common::truncate_specs_at_overwrite(&table.sort_specs, &derived_names);
    // Plan building only; nothing executes here.
    let result_df = crate::ops::common::select_in_order(
        (**df).clone(),
        all_exprs,
        &table.sort_specs,
        sort_specs.len(),
    )
    .map_err(|e| SeqFrameError::Runtime(format!("Derive execution failed: {}", e)))?;

    // 6. Return new SeqFrameTable with derived columns added (schema recomputed).
    Ok(SeqFrameTable::from_df(
        Arc::clone(&table.session),
        result_df,
        sort_specs,
        None, // row set / columns diverge from the raw file: drop fast-path token
    ))
}

/// Helper function to add cumulative sum columns
///
/// Delegates to the window module's native cumulative-sum builder.
/// This is a delegation point for the cum_sum() method in lib.rs.
pub fn cum_sum_impl(
    table: &SeqFrameTable,
    cum_exprs: Vec<Bound<'_, PyDict>>,
) -> PyResult<SeqFrameTable> {
    crate::ops::window::cum_sum_impl(table, cum_exprs)
}

/// Helper function to derive columns with window functions using SQL
///
/// This is a re-export delegation that routes to the window module.
/// Kept here for backward compatibility with lib.rs references.
pub fn derive_with_window_functions_impl(
    table: &SeqFrameTable,
    derived_cols: &Bound<'_, PyDict>,
) -> PyResult<SeqFrameTable> {
    crate::ops::window::derive_with_window_functions_impl(table, derived_cols)
}
