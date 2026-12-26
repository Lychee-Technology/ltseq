//! Common utilities for table operations
//!
//! Shared, SQL-free helpers used across operation modules:
//! - Type-safe domain types (JoinType)
//! - Join schema construction (build_aliased_join_schema)
//! - Joins on key columns named exactly (join_on_columns)
//!
//! The SQL temp-table guards and column-list builders that used to live here
//! died with the SQL round-trip paths (issue #91).

use crate::error::SeqFrameError;
use crate::metadata::SortSpec;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
use datafusion::common::Column;
use datafusion::dataframe::DataFrame;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder};
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

// ============================================================================
// Type-Safe Domain Types
// ============================================================================

/// Join type enum — replaces error-prone string literals
///
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
}

impl JoinType {
    /// Parse from string (case-insensitive)
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "inner" => Some(JoinType::Inner),
            "left" => Some(JoinType::Left),
            "right" => Some(JoinType::Right),
            "full" => Some(JoinType::Full),
            _ => None,
        }
    }
}

impl fmt::Display for JoinType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinType::Inner => write!(f, "inner"),
            JoinType::Left => write!(f, "left"),
            JoinType::Right => write!(f, "right"),
            JoinType::Full => write!(f, "full"),
        }
    }
}

// ============================================================================
// SQL Column Name Builders
// ============================================================================

// ============================================================================
// Temporary Table Management (RAII)
// ============================================================================

// ============================================================================
// Schema Helpers
// ============================================================================

/// Build a combined schema by prefixing every right column with `{alias}_`.
///
/// Used by the pointer-navigation `link()` path (LinkedTable), where the alias
/// deliberately namespaces the whole target table so linked columns are reached
/// as `alias_col` (e.g. `prod_name`). This is distinct from `join()`'s
/// Polars-style conflict-only suffix — do not conflate the two.
pub fn build_prefixed_join_schema(
    left_schema: &ArrowSchema,
    right_schema: &ArrowSchema,
    alias: &str,
) -> Arc<ArrowSchema> {
    let mut fields = Vec::with_capacity(left_schema.fields().len() + right_schema.fields().len());
    for field in left_schema.fields() {
        fields.push((**field).clone());
    }
    for field in right_schema.fields() {
        fields.push(Field::new(
            format!("{}_{}", alias, field.name()),
            field.data_type().clone(),
            true,
        ));
    }
    Arc::new(ArrowSchema::new(fields))
}

/// Compute the output name of every right column under Polars-style suffix rules.
///
/// A right column keeps its original name unless it collides with a left column
/// name; on collision it becomes `{name}{suffix}`. Returns `(old_name, final_name)`
/// pairs in right-schema order. Errors if a suffixed name still collides with a
/// left column or an already-assigned right column (e.g. right has both `x` and
/// `x_right` while left has `x`) — the caller should surface a "pick another
/// suffix" message, matching Polars' behavior.
pub fn right_rename_map(
    left_schema: &ArrowSchema,
    right_schema: &ArrowSchema,
    suffix: &str,
) -> Result<Vec<(String, String)>, SeqFrameError> {
    let left_names: HashSet<&str> = left_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let mut taken: HashSet<String> = left_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let mut map = Vec::with_capacity(right_schema.fields().len());
    for field in right_schema.fields() {
        let old = field.name().clone();
        let new = if left_names.contains(old.as_str()) {
            format!("{}{}", old, suffix)
        } else {
            old.clone()
        };
        if taken.contains(&new) {
            return Err(SeqFrameError::Validation(format!(
                "Join suffix collision: right column '{}' would become '{}', which already \
                 exists in the result. Choose a different suffix=.",
                old, new
            )));
        }
        taken.insert(new.clone());
        map.push((old, new));
    }
    Ok(map)
}

/// Build the joined result schema: all left fields as-is, then right fields
/// renamed per `right_rename_map`, skipping any right column named in
/// `drop_right_cols` (by original name — used to drop coalesced equi-join keys).
pub fn build_suffixed_join_schema(
    left_schema: &ArrowSchema,
    right_schema: &ArrowSchema,
    suffix: &str,
    drop_right_cols: &[String],
) -> Result<Arc<ArrowSchema>, SeqFrameError> {
    let map = right_rename_map(left_schema, right_schema, suffix)?;
    let mut fields = Vec::with_capacity(left_schema.fields().len() + right_schema.fields().len());

    for field in left_schema.fields() {
        fields.push((**field).clone());
    }
    for (field, (old, new)) in right_schema.fields().iter().zip(map.iter()) {
        if drop_right_cols.contains(old) {
            continue;
        }
        fields.push(Field::new(new, field.data_type().clone(), true));
    }

    Ok(Arc::new(ArrowSchema::new(fields)))
}

/// `left.join(right, ...)` on equal key columns, each named exactly as
/// given. `DataFrame::join` reads every key name as a SQL identifier, so it
/// would look up `Name` as `name` and `a.b` as column `b` of a table `a`
/// (#322).
pub fn join_on_columns(
    left: DataFrame,
    right: DataFrame,
    join_type: datafusion::logical_expr::JoinType,
    left_cols: &[&str],
    right_cols: &[&str],
) -> datafusion::error::Result<DataFrame> {
    let columns = |names: &[&str]| {
        names
            .iter()
            .map(|name| Column::from_name(*name))
            .collect::<Vec<_>>()
    };
    let (state, plan) = left.into_parts();
    let (_, right_plan) = right.into_parts();
    let plan = LogicalPlanBuilder::from(plan)
        .join(
            right_plan,
            join_type,
            (columns(left_cols), columns(right_cols)),
            None,
        )?
        .build()?;
    Ok(DataFrame::new(state, plan))
}

// ============================================================================
// Derive replace-or-add (issue #125 finding 4)
// ============================================================================

/// Build a derive select list with replace-or-add semantics: schema columns
/// keep their positions — a column whose name is being derived is replaced
/// IN PLACE by its new expression — and genuinely new columns are appended
/// in the order given. Expressions are evaluated against the INPUT table, so
/// a replacement may reference the old value of the column it overwrites.
///
/// `derived` pairs are (output name, already-aliased expression).
pub fn merge_derived_columns(schema: &ArrowSchema, derived: Vec<(String, Expr)>) -> Vec<Expr> {
    // Option slots let a matched expression be moved out at its schema
    // position without cloning; the leftovers (genuinely new columns) drain
    // in insertion order below.
    let mut derived: Vec<Option<(String, Expr)>> = derived.into_iter().map(Some).collect();
    let mut out = Vec::with_capacity(schema.fields().len() + derived.len());
    for field in schema.fields() {
        // Python kwargs guarantee unique derived names, so first match wins.
        let slot = derived
            .iter_mut()
            .find(|slot| matches!(slot, Some((name, _)) if name == field.name()));
        match slot {
            Some(slot) => {
                let (_, expr) = slot.take().expect("find matched Some above");
                out.push(expr);
            }
            None => out.push(Expr::Column(Column::new_unqualified(field.name()))),
        }
    }
    out.extend(derived.into_iter().flatten().map(|(_, expr)| expr));
    out
}

/// Truncate sort specs at the first overwritten sort key: a replaced column
/// still exists in the output, but its values changed, so the declared order
/// is invalid from that key onward (same prefix semantics as select()'s
/// projection truncation in basic.rs).
pub fn truncate_specs_at_overwrite(
    specs: &[SortSpec],
    derived_names: &HashSet<String>,
) -> Vec<SortSpec> {
    specs
        .iter()
        .take_while(|spec| !derived_names.contains(&spec.column))
        .cloned()
        .collect()
}

/// Project `exprs` over `df`, a table declared in `specs` order, of which the
/// result declares only the first `kept` keys because the projection drops
/// or replaces the next one.
///
/// The result's rows must still come in the input's order, but the root sort
/// of `SeqFrameTable::ordered_df` can restore only the keys the result declares.
/// So the projection carries a copy of every key under a hidden name, sorts
/// by the copies and drops them: `select(outputs) <- sort(copies) <-
/// select(exprs, copies)`. The expressions are computed beneath the sort, so
/// the projection above it only picks columns, which DataFusion does not
/// repartition. Later transforms keep only the declared keys' order (#311).
///
/// The window functions of `exprs` are computed as [`select_windowed`]
/// computes them.
pub fn select_in_order(
    df: DataFrame,
    exprs: Vec<Expr>,
    specs: &[SortSpec],
    kept: usize,
) -> datafusion::error::Result<DataFrame> {
    if kept == specs.len() {
        return select_windowed(df, exprs);
    }
    let outputs = exprs.len();
    let names: HashSet<String> = select_windowed(df.clone(), exprs.clone())?
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut hidden = (0..)
        .map(|i| format!("__seqframe_order_{i}"))
        .filter(|n| !names.contains(n));
    let mut stage = exprs;
    let mut order = Vec::with_capacity(specs.len());
    for spec in specs {
        let name = hidden.next().expect("an unbounded range has a free name");
        stage.push(Expr::Column(Column::new_unqualified(&spec.column)).alias(&name));
        order.push(spec.sort_expr_on(&name));
    }
    let stage = select_windowed(df, stage)?;
    let picked: Vec<Expr> = stage
        .schema()
        .columns()
        .into_iter()
        .take(outputs)
        .map(Expr::Column)
        .collect();
    stage.sort(order)?.select(picked)
}

/// Names for the working columns an operation adds to a plan over `schema`,
/// one for each of `bases`, none of them a column of `schema`, a name in
/// `avoid`, or another of the names returned (#346).
///
/// Contract §6.4 reserves no column name, so an operation cannot assume
/// that a fixed name such as `__rn__` is free: a user column with that name
/// makes the plan's schema ambiguous. Each name is its base when that is
/// free, and otherwise the base with `_1`, `_2`, ... before its trailing
/// underscores (`__rn__`, `__rn_1__`, `__rn_2__`, ...). Reference the names
/// with `Column::new_unqualified`, which takes them verbatim, not with
/// `col()`, which parses them.
pub(crate) fn free_names<const N: usize>(
    bases: [&str; N],
    schema: &ArrowSchema,
    avoid: &[String],
) -> [String; N] {
    let mut taken: HashSet<String> = schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .chain(avoid.iter().cloned())
        .collect();
    bases.map(|base| free_name(base, &mut taken))
}

/// The first name of `base`'s kind (see [`free_names`]) that `taken` does
/// not hold, which is then added to it.
fn free_name(base: &str, taken: &mut HashSet<String>) -> String {
    let stem = base.trim_end_matches('_');
    let tail = &base[stem.len()..];
    let name = std::iter::once(base.to_string())
        .chain((1..).map(|i| format!("{stem}_{i}{tail}")))
        .find(|n| !taken.contains(n))
        .expect("an unbounded range has a free name");
    taken.insert(name.clone());
    name
}

/// `df.select(exprs)`, with each window function in `exprs` computed first
/// under a name no column of `df` has (#346).
///
/// `DataFrame::select` computes the window functions of its expressions in a
/// window node beneath the projection, where each takes its expression text
/// as its name (`row_number() ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED
/// FOLLOWING`) before the projection applies an alias. A user column with
/// that text as its name makes the window node's schema ambiguous, and
/// contract §6.4 reserves no name. Here the window node holds each function
/// under a free name (`__seqframe_window__`, `__seqframe_window_1__`, ...), one no
/// column of `df` has and no expression reads, and the projection reads that
/// column in the function's place.
///
/// The free names also keep apart two windows whose texts are the same
/// (#318): a cast takes the name of the expression inside it, so
/// `lag(CAST(g AS Float64))` and `lag(g)` both read as `lag(?table?.g, ...)`,
/// and a window node that names them by that text rejects them as
/// duplicates.
pub(crate) fn select_windowed(
    df: DataFrame,
    exprs: Vec<Expr>,
) -> datafusion::error::Result<DataFrame> {
    use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
    use std::collections::HashMap;

    use datafusion::logical_expr::utils::{
        compare_sort_expr, find_window_exprs, group_window_expr_by_sort_keys,
    };

    let windows = find_window_exprs(exprs.iter());
    if windows.is_empty() {
        return df.select(exprs);
    }
    // A staged name is no column of `df` and no column the expressions
    // read: a reference to a column `df` lacks must stay missing rather
    // than read a staged window (R2-F1 of #418's review).
    let mut taken: HashSet<String> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .chain(
            exprs
                .iter()
                .flat_map(|e| e.column_refs())
                .map(|c| c.name.clone()),
        )
        .collect();
    let mut by_window: HashMap<Expr, String> = HashMap::with_capacity(windows.len());
    // One window node holds windows of one sort key only, so they are
    // grouped as `select` groups them, and stacked in the order
    // `LogicalPlanBuilder::window_plan` stacks them: by the sort keys
    // themselves first, then with the longer of two keys where one is a
    // prefix of the other lower. The order matters beyond the plan's
    // shape: a window node's sort does not keep the order of rows that tie
    // on its keys, so a window that ties (an implicit-order `shift` on
    // tied sort keys) reads the order the node beneath it left. Stacking
    // by key length alone let a sibling `over(order_by=...)` window run
    // first and change which row such a `shift` reads (R1-F1 of #421's
    // review).
    let mut groups = group_window_expr_by_sort_keys(windows)?;
    let schema = df.logical_plan().schema().clone();
    groups.sort_by(|(key_a, _), (key_b, _)| {
        key_a
            .iter()
            .zip(key_b.iter())
            .map(|((a, _), (b, _))| compare_sort_expr(a, b, &schema))
            .find(|ordering| ordering.is_ne())
            .unwrap_or_else(|| key_b.len().cmp(&key_a.len()))
    });
    let mut df = df;
    for (_, group) in groups {
        let staged: Vec<Expr> = group
            .into_iter()
            .map(|window| {
                let name = free_name("__seqframe_window__", &mut taken);
                by_window.insert(window.clone(), name.clone());
                window.alias(name)
            })
            .collect();
        df = df.window(staged)?;
    }
    let exprs = exprs
        .into_iter()
        .map(|expr| {
            expr.transform_down(|e| match by_window.get(&e) {
                Some(name) => Ok(Transformed::new(
                    column(name),
                    true,
                    TreeNodeRecursion::Jump,
                )),
                None => Ok(Transformed::no(e)),
            })
            .map(|t| t.data)
        })
        .collect::<datafusion::error::Result<Vec<_>>>()?;
    df.select(exprs)
}

/// A column reference to `name`, taken verbatim (see [`free_names`]).
pub(crate) fn column(name: &str) -> Expr {
    Expr::Column(Column::new_unqualified(name))
}

/// `col` with each set of floats that the contract's key equality (§18)
/// treats as one value replaced by a single member: `-0.0` by `0.0`, and
/// every NaN, whatever its sign and payload, by one NaN. A dictionary keeps
/// its keys and has its values replaced the same way, because a row of a
/// dictionary is keyed by its value. Any other column is returned unchanged.
///
/// Arrow's `eq` and its row encoder compare floats bit for bit. Run a
/// column through this first and they give §18's equality, which `asof_join`
/// `by=` keys and `search_pattern` partitions use.
pub(crate) fn equal_floats_as_one(col: ArrayRef) -> ArrayRef {
    use datafusion::arrow::array::{ArrowPrimitiveType, AsArray};
    use datafusion::arrow::datatypes::{DataType, Float16Type, Float32Type, Float64Type};

    fn canonical<T: ArrowPrimitiveType>(col: &ArrayRef, nan: T::Native) -> ArrayRef {
        // The default of a float is `0.0`, and `-0.0 == 0.0`.
        let zero = T::Native::default();
        Arc::new(col.as_primitive::<T>().unary::<_, T>(|v| {
            if v.partial_cmp(&v).is_none() {
                nan
            } else if v == zero {
                zero
            } else {
                v
            }
        }))
    }

    match col.data_type() {
        DataType::Dictionary(_, values) if values.is_floating() => {
            let dict = col.as_any_dictionary();
            dict.with_values(equal_floats_as_one(dict.values().clone()))
        }
        DataType::Float16 => {
            canonical::<Float16Type>(&col, <Float16Type as ArrowPrimitiveType>::Native::NAN)
        }
        DataType::Float32 => canonical::<Float32Type>(&col, f32::NAN),
        DataType::Float64 => canonical::<Float64Type>(&col, f64::NAN),
        _ => col,
    }
}

// ============================================================================
// Test Utilities
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;

    fn schema_of(names: &[&str]) -> ArrowSchema {
        ArrowSchema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int64, true))
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn free_names_keep_a_free_base() {
        let names = free_names(["__rn__", "__pos__"], &schema_of(&["k"]), &[]);
        assert_eq!(names, ["__rn__", "__pos__"]);
    }

    /// #346: a taken base gets the first numbered name nothing else has,
    /// and two bases never get the same name.
    #[test]
    fn free_names_skip_every_taken_name() {
        let schema = schema_of(&["__rn__", "__rn_1__", "__group_id__"]);
        let avoid = ["__group_id_1__".to_string()];
        let names = free_names(["__rn__", "__group_id__", "__rn_2__"], &schema, &avoid);
        assert_eq!(names, ["__rn_2__", "__group_id_2__", "__rn_2_1__"]);
    }
}
