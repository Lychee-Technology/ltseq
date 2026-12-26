//! Join operations for SeqFrameTable
//!
//! Provides cross-table join functionality with automatic schema conflict handling.
//!
//! # Design
//!
//! Builds DataFusion's native join plan for lazy evaluation, naming every
//! column exactly as the schema has it (`join_on_columns`, `ident`), never by
//! a string DataFusion would read as a SQL identifier (#322).
//! Right table columns are renamed before joining to avoid duplicate-column conflicts,
//! then the result is projected to match the expected aliased schema.
//!
//! # Supported Join Types
//!
//! - Inner: Only matching rows from both tables
//! - Left: All left rows, matching right rows or NULL
//! - Right: All right rows, matching left rows or NULL
//! - Full: All rows from both tables
//! - Semi: Returns left rows where keys exist in right table
//! - Anti: Returns left rows where keys do NOT exist in right table

use crate::error::SeqFrameError;
use crate::ops::common::{
    build_prefixed_join_schema, build_suffixed_join_schema, join_on_columns, right_rename_map,
    JoinType,
};
use crate::transpiler::narrow_decimals;
use crate::types::{dict_to_py_expr, PyExpr};
use crate::SeqFrameTable;
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::common::Column;
use datafusion::logical_expr::col;
use datafusion::prelude::*;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

// ============================================================================
// Helper Functions
// ============================================================================

/// True if `dt` is any Arrow string type.
fn is_string_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Extract join key column names from either a Column or And-expression
///
/// For composite keys like: (o.id == p.id) & (o.year == p.year)
/// This function extracts the column pairs:
/// - Returns (left_cols, right_cols) where left_cols[i] should equal right_cols[i]
fn extract_join_key_columns(
    left_expr: &PyExpr,
    right_expr: &PyExpr,
) -> Result<(Vec<String>, Vec<String>), SeqFrameError> {
    // Handle simple case: single column on each side
    if let (PyExpr::Column(left_name), PyExpr::Column(right_name)) = (left_expr, right_expr) {
        return Ok((vec![left_name.clone()], vec![right_name.clone()]));
    }

    // Handle composite case: And-expressions (should be same tree)
    if let (PyExpr::BinOp { op: op_left, .. }, PyExpr::BinOp { op: op_right, .. }) =
        (left_expr, right_expr)
    {
        if op_left == "And" && op_right == "And" {
            let mut left_cols = Vec::new();
            let mut right_cols = Vec::new();

            extract_cols_from_and(left_expr, &mut left_cols, &mut right_cols)?;
            return Ok((left_cols, right_cols));
        }
    }

    Err(SeqFrameError::Validation(
        "Join keys must be either simple columns or matching And-expressions".into(),
    ))
}

/// Recursively extract column names from And-expressions containing Eq operations
fn extract_cols_from_and(
    expr: &PyExpr,
    left_cols: &mut Vec<String>,
    right_cols: &mut Vec<String>,
) -> Result<(), SeqFrameError> {
    match expr {
        PyExpr::BinOp { op, left, right } => {
            match op.as_str() {
                "And" => {
                    // Recursively process both sides of And
                    extract_cols_from_and(left, left_cols, right_cols)?;
                    extract_cols_from_and(right, left_cols, right_cols)?;
                    Ok(())
                }
                "Eq" => {
                    // Extract left and right column names from equality
                    if let PyExpr::Column(left_name) = left.as_ref() {
                        left_cols.push(left_name.clone());
                    } else {
                        return Err(SeqFrameError::Validation(
                            "Left side of join equality must be a column reference".into(),
                        ));
                    }

                    if let PyExpr::Column(right_name) = right.as_ref() {
                        right_cols.push(right_name.clone());
                    } else {
                        return Err(SeqFrameError::Validation(
                            "Right side of join equality must be a column reference".into(),
                        ));
                    }
                    Ok(())
                }
                other => Err(SeqFrameError::Validation(format!(
                    "Unsupported operator in join condition: {}. Expected 'And' or 'Eq'",
                    other
                ))),
            }
        }
        _ => Err(SeqFrameError::Validation(
            "Expected And or Eq expression in composite join".into(),
        )),
    }
}

/// Deserialize the join key expressions; [`validate_join_keys`] checks them
/// once the plan work runs on a guarded stack.
fn parse_join_keys(
    left_key_expr_dict: &Bound<'_, PyDict>,
    right_key_expr_dict: &Bound<'_, PyDict>,
) -> PyResult<(PyExpr, PyExpr)> {
    // A failing right key drops the left one on a guarded stack.
    let left_key_expr = crate::stack::Parsed::new(dict_to_py_expr(left_key_expr_dict)?);
    let right_key_expr = dict_to_py_expr(right_key_expr_dict)?;
    Ok((left_key_expr.into_inner(), right_key_expr))
}

/// Extract and validate join key column names from the parsed key expressions.
fn validate_join_keys(
    left_key_expr: PyExpr,
    right_key_expr: PyExpr,
    schema_left: &ArrowSchema,
    schema_right: &ArrowSchema,
) -> Result<(Vec<String>, Vec<String>), SeqFrameError> {
    let (left_col_names, right_col_names) =
        extract_join_key_columns(&left_key_expr, &right_key_expr)?;

    if left_col_names.is_empty() || right_col_names.is_empty() {
        return Err(SeqFrameError::Validation(
            "No join keys found in expressions".into(),
        ));
    }

    // Validate left columns exist
    for left_col in &left_col_names {
        if !schema_left.fields().iter().any(|f| f.name() == left_col) {
            return Err(SeqFrameError::Validation(format!(
                "Column '{}' not found in left table",
                left_col
            )));
        }
    }

    // Validate right columns exist
    for right_col in &right_col_names {
        if !schema_right.fields().iter().any(|f| f.name() == right_col) {
            return Err(SeqFrameError::Validation(format!(
                "Column '{}' not found in right table",
                right_col
            )));
        }
    }

    Ok((left_col_names, right_col_names))
}

/// The types of each key pair, looked up by name.
fn key_types(
    left_schema: &ArrowSchema,
    left_cols: &[String],
    right_schema: &ArrowSchema,
    right_cols: &[String],
) -> Result<Vec<(DataType, DataType)>, SeqFrameError> {
    let type_of = |schema: &ArrowSchema, name: &str, side: &str| {
        schema
            .field_with_name(name)
            .map(|f| f.data_type().clone())
            .map_err(|e| SeqFrameError::Runtime(format!("{side} join key '{name}' not found: {e}")))
    };
    left_cols
        .iter()
        .zip(right_cols)
        .map(|(left, right)| {
            Ok((
                type_of(left_schema, left, "Left")?,
                type_of(right_schema, right, "Right")?,
            ))
        })
        .collect()
}

/// `left == right` for a key pair of types `left_type` and `right_type`. A
/// decimal32/64 key that meets a key of another integer or decimal type is
/// widened to decimal128 (#241): DataFusion's join coercion casts it to the
/// integer type instead, so `1.50` matched `1`.
fn key_equality(left: Expr, left_type: &DataType, right: Expr, right_type: &DataType) -> Expr {
    if narrow_decimals::widens([left_type, right_type]) {
        narrow_decimals::widened(left, left_type).eq(narrow_decimals::widened(right, right_type))
    } else {
        left.eq(right)
    }
}

/// The key equalities to join on when some key pair has a narrow decimal to
/// widen ([`key_equality`]); `None` when none has, and the keys are joined
/// by name as they always were.
pub(crate) fn widened_key_equalities(
    keys: Vec<(Expr, Expr)>,
    key_types: &[(DataType, DataType)],
) -> Option<Vec<Expr>> {
    if !key_types
        .iter()
        .any(|(l, r)| narrow_decimals::widens([l, r]))
    {
        return None;
    }
    let equalities = keys
        .into_iter()
        .zip(key_types)
        .map(|((left, right), (left_type, right_type))| {
            key_equality(left, left_type, right, right_type)
        })
        .collect();
    Some(equalities)
}

/// Join `left` and `right` on equal key columns, by name, unless a key pair
/// needs a narrow decimal widened ([`widened_key_equalities`]). The key
/// names must each name one column of the two inputs together.
fn join_on_keys(
    left: DataFrame,
    right: DataFrame,
    join_type: datafusion::logical_expr::JoinType,
    left_cols: &[String],
    right_cols: &[String],
    key_types: &[(DataType, DataType)],
) -> Result<DataFrame, SeqFrameError> {
    let keys = left_cols
        .iter()
        .zip(right_cols)
        .map(|(l, r)| {
            (
                Expr::Column(Column::new_unqualified(l)),
                Expr::Column(Column::new_unqualified(r)),
            )
        })
        .collect();
    match widened_key_equalities(keys, key_types) {
        Some(on) => left.join_on(right, join_type, on),
        None => join_on_columns(
            left,
            right,
            join_type,
            &left_cols.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
            &right_cols.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
        ),
    }
    .map_err(|e| SeqFrameError::Runtime(format!("Native join failed: {}", e)))
}

/// The right table of a suffixed join, its colliding columns renamed.
struct RenamedRight {
    /// The right DataFrame with the renamed columns.
    df: DataFrame,
    /// `(old, new)` name of every right column, in the right schema's order;
    /// `old == new` for a column that did not collide.
    rename_map: Vec<(String, String)>,
    /// The right join key columns under their new names.
    key_cols: Vec<String>,
}

/// Rename right-table columns that collide with the left table by appending
/// `suffix` (Polars semantics: only conflicting columns are renamed).
fn rename_right_df_for_join(
    df: DataFrame,
    left_schema: &ArrowSchema,
    right_schema: &ArrowSchema,
    suffix: &str,
    right_key_cols: &[String],
) -> Result<RenamedRight, SeqFrameError> {
    let rename_map = right_rename_map(left_schema, right_schema, suffix)?;

    let select_exprs: Vec<Expr> = rename_map
        .iter()
        .map(|(old, new)| {
            if old == new {
                ident(old)
            } else {
                ident(old).alias(new)
            }
        })
        .collect();

    let new_key_cols: Vec<String> = right_key_cols
        .iter()
        .map(|k| {
            rename_map
                .iter()
                .find(|(old, _)| old == k)
                .map(|(_, new)| new.clone())
                .unwrap_or_else(|| k.clone())
        })
        .collect();

    let renamed_df = df
        .select(select_exprs)
        .map_err(|e| SeqFrameError::Runtime(format!("Failed to rename right columns: {}", e)))?;

    Ok(RenamedRight {
        df: renamed_df,
        rename_map,
        key_cols: new_key_cols,
    })
}

/// Build result SeqFrameTable from a DataFrame.
///
/// Regular joins merge rows from two sources, so neither input's sort
/// metadata describes the result (pass empty). Semi/anti joins are row
/// filters on the left table — they preserve its order, so they pass the
/// left table's sort specs through.
fn build_result_table_from_df(
    session: &Arc<SessionContext>,
    result_df: DataFrame,
    expected_schema: Arc<ArrowSchema>,
    sort_specs: Vec<crate::SortSpec>,
) -> Result<SeqFrameTable, SeqFrameError> {
    Ok(SeqFrameTable::from_df_with_schema(
        Arc::clone(session),
        result_df,
        expected_schema,
        sort_specs,
        None,
    ))
}

// ============================================================================
// Public API Functions
// ============================================================================

/// Perform cross-table join with automatic schema conflict handling
pub fn join_impl(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    left_key_expr_dict: &Bound<'_, PyDict>,
    right_key_expr_dict: &Bound<'_, PyDict>,
    join_type_str: &str,
    suffix: &str,
) -> PyResult<SeqFrameTable> {
    // The checks that read no expression come first, as they did.
    table.require_df_and_schema()?;
    other.require_df_and_schema()?;
    JoinType::from_str(join_type_str).ok_or_else(|| {
        SeqFrameError::Validation(format!("Unknown join type: {}", join_type_str))
    })?;
    let keys = parse_join_keys(left_key_expr_dict, right_key_expr_dict)?;
    // Cloning, joining and dropping a plan recurse through its expressions,
    // which may be deep (#335).
    crate::stack::planned(|| join_parsed(table, other, keys, join_type_str, suffix))
}

/// [`join_impl`] once its keys are deserialized.
fn join_parsed(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    (left_key_expr, right_key_expr): (PyExpr, PyExpr),
    join_type_str: &str,
    suffix: &str,
) -> Result<SeqFrameTable, SeqFrameError> {
    let (df_left, stored_schema_left) = table.require_df_and_schema()?;
    let (df_right, stored_schema_right) = other.require_df_and_schema()?;

    // Parse join type
    let join_type = JoinType::from_str(join_type_str).ok_or_else(|| {
        SeqFrameError::Validation(format!("Unknown join type: {}", join_type_str))
    })?;

    // Validate join keys
    let (left_col_names, right_col_names) = validate_join_keys(
        left_key_expr,
        right_key_expr,
        stored_schema_left,
        stored_schema_right,
    )?;

    // Convert to DataFusion JoinType
    let df_join_type = match join_type {
        JoinType::Inner => datafusion::logical_expr::JoinType::Inner,
        JoinType::Left => datafusion::logical_expr::JoinType::Left,
        JoinType::Right => datafusion::logical_expr::JoinType::Right,
        JoinType::Full => datafusion::logical_expr::JoinType::Full,
    };

    // Rename only the right columns that collide with the left table (suffix).
    let RenamedRight {
        df: renamed_right_df,
        rename_map,
        key_cols: new_right_keys,
    } = rename_right_df_for_join(
        (**df_right).clone(),
        stored_schema_left,
        stored_schema_right,
        suffix,
        &right_col_names,
    )?;

    // Build the native join plan (nothing executes here). The renamed right
    // keys name no left column.
    let types = key_types(
        stored_schema_left,
        &left_col_names,
        stored_schema_right,
        &right_col_names,
    )?;
    let joined_df = join_on_keys(
        (**df_left).clone(),
        renamed_right_df,
        df_join_type,
        &left_col_names,
        &new_right_keys,
        &types,
    )?;

    // For inner/left joins the right equi-key duplicates the left key, so drop
    // it (Polars coalesce default). Right/full keep both keys — the left key can
    // be NULL there, so coalescing would need an explicit projection (deferred).
    let drop_right: Vec<String> = match join_type {
        JoinType::Inner | JoinType::Left => right_col_names.clone(),
        JoinType::Right | JoinType::Full => Vec::new(),
    };

    // Project the joined frame down to the final column set (left cols as-is,
    // then non-dropped right cols by their renamed names).
    let mut proj: Vec<Expr> = stored_schema_left
        .fields()
        .iter()
        .map(|f| ident(f.name()))
        .collect();
    for (old, new) in &rename_map {
        if drop_right.contains(old) {
            continue;
        }
        proj.push(ident(new));
    }
    let result_df = joined_df
        .select(proj)
        .map_err(|e| SeqFrameError::Runtime(format!("Failed to project join result: {}", e)))?;

    let expected_schema =
        build_suffixed_join_schema(stored_schema_left, stored_schema_right, suffix, &drop_right)?;

    build_result_table_from_df(&table.session, result_df, expected_schema, Vec::new())
}

/// Prefix-aliased join used by the pointer-navigation `link()` path.
///
/// Unlike `join_impl` (Polars conflict-only suffix), this prefixes ALL right
/// columns with `{alias}_` and keeps every column, so linked fields are reached
/// as `alias_col`. Kept separate so `link()`'s naming contract is stable while
/// `join()` follows Polars semantics.
pub fn join_prefixed_impl(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    left_key_expr_dict: &Bound<'_, PyDict>,
    right_key_expr_dict: &Bound<'_, PyDict>,
    join_type_str: &str,
    alias: &str,
) -> PyResult<SeqFrameTable> {
    // The checks that read no expression come first, as they did.
    table.require_df_and_schema()?;
    other.require_df_and_schema()?;
    JoinType::from_str(join_type_str).ok_or_else(|| {
        SeqFrameError::Validation(format!("Unknown join type: {}", join_type_str))
    })?;
    let (left_key_expr, right_key_expr) = parse_join_keys(left_key_expr_dict, right_key_expr_dict)?;
    crate::stack::planned(|| {
        let (_, stored_schema_left) = table.require_df_and_schema()?;
        let (_, stored_schema_right) = other.require_df_and_schema()?;

        let join_type = JoinType::from_str(join_type_str).ok_or_else(|| {
            SeqFrameError::Validation(format!("Unknown join type: {}", join_type_str))
        })?;

        let (left_col_names, right_col_names) = validate_join_keys(
            left_key_expr,
            right_key_expr,
            stored_schema_left,
            stored_schema_right,
        )?;

        // A link's join can repeat a left row for each match, drop it or add
        // right rows, so its result declares no order (ADR 0011).
        prefixed_join(
            table,
            other,
            &left_col_names,
            &right_col_names,
            join_type,
            alias,
            Vec::new(),
        )
    })
}

/// [`join_prefixed_impl`] on key columns that both tables have, declaring
/// the result's rows in `sort_specs` order.
pub(crate) fn prefixed_join(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    left_col_names: &[String],
    right_col_names: &[String],
    join_type: JoinType,
    alias: &str,
    sort_specs: Vec<crate::SortSpec>,
) -> Result<SeqFrameTable, SeqFrameError> {
    let (df_left, stored_schema_left) = table.require_df_and_schema()?;
    let (df_right, stored_schema_right) = other.require_df_and_schema()?;

    let df_join_type = match join_type {
        JoinType::Inner => datafusion::logical_expr::JoinType::Inner,
        JoinType::Left => datafusion::logical_expr::JoinType::Left,
        JoinType::Right => datafusion::logical_expr::JoinType::Right,
        JoinType::Full => datafusion::logical_expr::JoinType::Full,
    };

    // Prefix every right column with `{alias}_`.
    let mut select_exprs = Vec::with_capacity(stored_schema_right.fields().len());
    for field in stored_schema_right.fields() {
        let old_name = field.name();
        let new_name = format!("{}_{}", alias, old_name);
        select_exprs.push(ident(old_name).alias(&new_name));
    }
    // Build join keys in `right_col_names` (pairing) order so they line up
    // positionally with `left_col_names` — scanning schema-field order instead
    // would silently swap composite key pairs when the right key order differs
    // from the right schema order (see `join_impl`/`rename_right_df_for_join`).
    let new_right_keys: Vec<String> = right_col_names
        .iter()
        .map(|name| format!("{}_{}", alias, name))
        .collect();
    let renamed_right_df = (**df_right)
        .clone()
        .select(select_exprs)
        .map_err(|e| SeqFrameError::Runtime(format!("Failed to rename right columns: {}", e)))?;

    // Plan building only; nothing executes here.
    let types = key_types(
        stored_schema_left,
        left_col_names,
        stored_schema_right,
        right_col_names,
    )?;
    let result_df = join_on_keys(
        (**df_left).clone(),
        renamed_right_df,
        df_join_type,
        left_col_names,
        &new_right_keys,
        &types,
    )?;

    let expected_schema =
        build_prefixed_join_schema(stored_schema_left, stored_schema_right, alias);

    build_result_table_from_df(&table.session, result_df, expected_schema, sort_specs)
}

/// Semi-join: Return rows from left table where keys exist in right table
pub fn semi_join_impl(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    left_key_expr_dict: &Bound<'_, PyDict>,
    right_key_expr_dict: &Bound<'_, PyDict>,
) -> PyResult<SeqFrameTable> {
    semi_anti_join_impl(table, other, left_key_expr_dict, right_key_expr_dict, false)
}

/// Anti-join: Return rows from left table where keys do NOT exist in right table
pub fn anti_join_impl(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    left_key_expr_dict: &Bound<'_, PyDict>,
    right_key_expr_dict: &Bound<'_, PyDict>,
) -> PyResult<SeqFrameTable> {
    semi_anti_join_impl(table, other, left_key_expr_dict, right_key_expr_dict, true)
}

/// Semi/anti join for key pairs whose Arrow types differ.
///
/// DataFusion 54 plans a strict CAST when equijoin key types differ, which
/// fails at runtime on values like "abc" vs Int64. Alias both sides and join
/// on explicit expressions instead: the string side is `try_cast` to the
/// non-string type, so unparseable strings become NULL (never match) instead
/// of erroring — preserving the string→numeric comparison coercion DataFusion
/// 51 applied when we passed bare key names to `.join()`.
fn join_on_mismatched_keys(
    left_df: DataFrame,
    right_df: DataFrame,
    df_join_type: datafusion::logical_expr::JoinType,
    left_col_names: &[String],
    right_col_names: &[String],
    key_types: &[(DataType, DataType)],
) -> Result<DataFrame, SeqFrameError> {
    const LEFT_ALIAS: &str = "__seqframe_left";
    const RIGHT_ALIAS: &str = "__seqframe_right";

    let left_df = left_df
        .alias(LEFT_ALIAS)
        .map_err(|e| SeqFrameError::Runtime(format!("Failed to alias left table: {}", e)))?;
    let right_df = right_df
        .alias(RIGHT_ALIAS)
        .map_err(|e| SeqFrameError::Runtime(format!("Failed to alias right table: {}", e)))?;

    let on_exprs: Vec<Expr> = left_col_names
        .iter()
        .zip(right_col_names)
        .zip(key_types)
        .map(|((left, right), (left_type, right_type))| {
            let left_expr = col(Column::new(Some(LEFT_ALIAS), left));
            let right_expr = col(Column::new(Some(RIGHT_ALIAS), right));
            match (is_string_type(left_type), is_string_type(right_type)) {
                // try_cast the string side: unparseable values become NULL
                // (= no match) instead of failing the whole join.
                (true, false) => try_cast(left_expr, right_type.clone()).eq(right_expr),
                (false, true) => left_expr.eq(try_cast(right_expr, left_type.clone())),
                // string-vs-string or non-string pairs: DataFusion's own
                // comparison coercion, once a narrow decimal is widened.
                _ => key_equality(left_expr, left_type, right_expr, right_type),
            }
        })
        .collect();

    left_df
        .join_on(right_df, df_join_type, on_exprs)
        .map_err(|e| SeqFrameError::Runtime(format!("Native semi/anti join failed: {}", e)))
}

/// Shared implementation for semi-join and anti-join
fn semi_anti_join_impl(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    left_key_expr_dict: &Bound<'_, PyDict>,
    right_key_expr_dict: &Bound<'_, PyDict>,
    is_anti: bool,
) -> PyResult<SeqFrameTable> {
    table.require_df_and_schema()?;
    other.require_df_and_schema()?;
    let keys = parse_join_keys(left_key_expr_dict, right_key_expr_dict)?;
    crate::stack::planned(|| semi_anti_join_parsed(table, other, keys, is_anti))
}

/// [`semi_anti_join_impl`] once its keys are deserialized.
fn semi_anti_join_parsed(
    table: &SeqFrameTable,
    other: &SeqFrameTable,
    (left_key_expr, right_key_expr): (PyExpr, PyExpr),
    is_anti: bool,
) -> Result<SeqFrameTable, SeqFrameError> {
    let (df_left, stored_schema_left) = table.require_df_and_schema()?;
    let (df_right, stored_schema_right) = other.require_df_and_schema()?;

    // Validate join keys
    let (left_col_names, right_col_names) = validate_join_keys(
        left_key_expr,
        right_key_expr,
        stored_schema_left,
        stored_schema_right,
    )?;

    // Convert to DataFusion JoinType
    let df_join_type = if is_anti {
        datafusion::logical_expr::JoinType::LeftAnti
    } else {
        datafusion::logical_expr::JoinType::LeftSemi
    };

    // One field-lookup pass over the key pairs; drives all three join
    // strategies below.
    let key_types = key_types(
        stored_schema_left,
        &left_col_names,
        stored_schema_right,
        &right_col_names,
    )?;

    let key_has_null_type = key_types
        .iter()
        .any(|(l, r)| *l == DataType::Null || *r == DataType::Null);
    let key_types_match = key_types.iter().all(|(l, r)| l == r);

    // No block_on needed: join/join_on/filter only build logical plans.
    let result_df = if key_has_null_type {
        // A Null-typed key column (e.g. inferred from a header-only or
        // all-empty CSV column) contains only SQL NULLs, and `NULL = x` is
        // never TRUE: a semi join matches nothing and an anti join keeps
        // every left row. Short-circuit rather than asking DataFusion to
        // plan a join on the Null type, which DF54 cannot cast.
        if is_anti {
            Ok((**df_left).clone())
        } else {
            (**df_left).clone().filter(lit(false))
        }
        .map_err(|e| SeqFrameError::Runtime(format!("Native semi/anti join failed: {}", e)))?
    } else if key_types_match {
        join_on_columns(
            (**df_left).clone(),
            (**df_right).clone(),
            df_join_type,
            &left_col_names
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>(),
            &right_col_names
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>(),
        )
        .map_err(|e| SeqFrameError::Runtime(format!("Native semi/anti join failed: {}", e)))?
    } else {
        join_on_mismatched_keys(
            (**df_left).clone(),
            (**df_right).clone(),
            df_join_type,
            &left_col_names,
            &right_col_names,
            &key_types,
        )?
    };

    // Semi/anti join = order-preserving filter on the left table
    build_result_table_from_df(
        &table.session,
        result_df,
        Arc::clone(stored_schema_left),
        table.sort_specs.clone(),
    )
}
