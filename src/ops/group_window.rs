//! Native group-window operations for NestedTable derive/filter (issue #91 PR 4).
//!
//! NestedTable's derive and filter used to arrive as Python-generated SQL
//! strings executed through a collect → MemTable → SQL round-trip. They now
//! arrive as serialized group-dialect dicts and are planned as native
//! DataFusion window expressions over the internal grouping columns that
//! `group_id_impl` produces: `__group_id__` (partition key) and `__rn__`
//! (in-group row order), or the names it chose instead when the input had
//! columns of these, which the caller passes in as [`GroupColumns`] (#346).
//! The plan stays lazy throughout.
//!
//! Group dialect nodes (BinOp/UnaryOp/Literal reuse the row-dialect shapes;
//! having no method calls, the dialect spells null tests as the unary ops
//! `IsNull` / `IsNotNull` next to `Not`):
//! - `{"type": "GroupCount"}`
//! - `{"type": "GroupAgg", "func": "max|min|sum|avg|mean|median|std|var|percentile", "column": c, "arg": p?}`
//! - `{"type": "GroupRowColumn", "row": "first|last", "column": c}`
//! - `{"type": "GroupQuantifier", "quant": "all|any|none", "pred": <row-dialect dict>}`

use crate::error::PyExprError;
use crate::error::{transpile_error, SeqFrameError};
use crate::ops::common::{column, free_names, select_windowed};
use crate::ops::grouping::GroupColumns;
use crate::stack::MAX_EXPR_DEPTH;
use crate::transpiler::window_native::aggregate_to_window;
use crate::transpiler::{min_max, Resolver};
use crate::types::{dict_to_py_expr, dict_to_py_expr_within, PyExpr};
use crate::SeqFrameTable;
use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::common::Column;
use datafusion::functions_aggregate::expr_fn as agg_fn;
use datafusion::functions_window::expr_fn::{first_value, last_value};
use datafusion::logical_expr::expr::Sort;
use datafusion::logical_expr::{
    case, Expr, ExprFunctionExt, WindowFrame, WindowFrameBound, WindowFrameUnits,
};
use datafusion::prelude::*;
use datafusion::scalar::ScalarValue;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

enum RowPick {
    First,
    Last,
}

enum Quant {
    All,
    Any,
    None_,
}

/// One node of the serialized group dialect.
enum GroupNode {
    Count,
    Agg {
        func: String,
        column: String,
        arg: Option<f64>,
    },
    RowColumn {
        row: RowPick,
        column: String,
    },
    Quantifier {
        quant: Quant,
        pred: PyExpr,
    },
    BinOp {
        op: String,
        left: Box<GroupNode>,
        right: Box<GroupNode>,
    },
    UnaryOp {
        op: String,
        operand: Box<GroupNode>,
    },
    Literal(PyExpr),
}

/// One group-dialect node read from its dict: a leaf, or an operator whose
/// operands follow.
enum GroupRead<'py> {
    Leaf(GroupNode),
    BinOp {
        op: String,
        left: Bound<'py, PyDict>,
        right: Bound<'py, PyDict>,
    },
    UnaryOp {
        op: String,
        operand: Bound<'py, PyDict>,
    },
}

/// An operator whose operands are being read.
enum OpenGroup<'py> {
    BinOp {
        op: String,
        right: Bound<'py, PyDict>,
        left: Option<GroupNode>,
    },
    UnaryOp {
        op: String,
    },
}

/// Deserialize a group-dialect expression. Like `types::dict_to_py_expr`,
/// the walk keeps its open operators in a vector rather than on the call
/// stack (`crate::stack`), and refuses an expression deeper than
/// [`MAX_EXPR_DEPTH`], counting the levels of a quantifier's predicate too.
fn dict_to_group_node(dict: &Bound<'_, PyDict>) -> PyResult<GroupNode> {
    let mut open = Vec::new();
    let mut depth = 0;
    let parsed = walk_group(dict, &mut open, &mut depth);
    if parsed.is_ok() {
        crate::stack::saw_depth(depth);
    }
    // Drop what an error leaves parsed on a stack deep enough for it.
    let partial: Vec<GroupNode> = open
        .drain(..)
        .filter_map(|node| match node {
            OpenGroup::BinOp { left, .. } => left,
            OpenGroup::UnaryOp { .. } => None,
        })
        .collect();
    if !partial.is_empty() {
        crate::stack::guarded_for(depth, move || drop(partial));
    }
    parsed
}

fn walk_group<'py>(
    dict: &Bound<'py, PyDict>,
    open: &mut Vec<OpenGroup<'py>>,
    depth: &mut usize,
) -> PyResult<GroupNode> {
    let mut next = dict.clone();
    loop {
        if open.len() >= MAX_EXPR_DEPTH {
            return Err(PyExprError::TooDeep(MAX_EXPR_DEPTH).into());
        }
        *depth = (*depth).max(open.len() + 1);
        let mut done = match read_group_node(&next, MAX_EXPR_DEPTH - open.len())? {
            GroupRead::Leaf(node) => node,
            GroupRead::BinOp { op, left, right } => {
                open.push(OpenGroup::BinOp {
                    op,
                    right,
                    left: None,
                });
                next = left;
                continue;
            }
            GroupRead::UnaryOp { op, operand } => {
                open.push(OpenGroup::UnaryOp { op });
                next = operand;
                continue;
            }
        };
        // Close each operator whose operands are read, up to one whose right
        // operand is next.
        loop {
            match open.pop() {
                None => return Ok(done),
                Some(OpenGroup::UnaryOp { op }) => {
                    done = GroupNode::UnaryOp {
                        op,
                        operand: Box::new(done),
                    }
                }
                Some(OpenGroup::BinOp {
                    op,
                    right,
                    left: None,
                }) => {
                    next = right.clone();
                    open.push(OpenGroup::BinOp {
                        op,
                        right,
                        left: Some(done),
                    });
                    break;
                }
                Some(OpenGroup::BinOp {
                    op,
                    left: Some(left),
                    ..
                }) => {
                    done = GroupNode::BinOp {
                        op,
                        left: Box::new(left),
                        right: Box::new(done),
                    }
                }
            }
        }
    }
}

/// Read one group-dialect node, `levels` being the most its subtree may
/// have.
fn read_group_node<'py>(dict: &Bound<'py, PyDict>, levels: usize) -> PyResult<GroupRead<'py>> {
    let node_type: String = dict
        .get_item("type")?
        .ok_or_else(|| SeqFrameError::Validation("Group expression missing 'type'".into()))?
        .extract()
        .map_err(|_| {
            SeqFrameError::TypeMismatch("Group expression 'type' must be string".into())
        })?;

    let get_str = |key: &str| -> PyResult<String> {
        dict.get_item(key)?
            .ok_or_else(|| {
                PyErr::from(SeqFrameError::Validation(format!(
                    "Group node '{}' missing '{}'",
                    node_type, key
                )))
            })?
            .extract()
            .map_err(|_| {
                PyErr::from(SeqFrameError::TypeMismatch(format!(
                    "Group node field '{}' must be string",
                    key
                )))
            })
    };

    let get_dict = |key: &str| -> PyResult<Bound<'_, PyDict>> {
        dict.get_item(key)?
            .ok_or_else(|| {
                PyErr::from(SeqFrameError::Validation(format!(
                    "Group node '{}' missing '{}'",
                    node_type, key
                )))
            })?
            .cast_into::<PyDict>()
            .map_err(|_| {
                PyErr::from(SeqFrameError::TypeMismatch(format!(
                    "Group node field '{}' must be dict",
                    key
                )))
            })
    };

    Ok(GroupRead::Leaf(match node_type.as_str() {
        "GroupCount" => GroupNode::Count,
        "GroupAgg" => GroupNode::Agg {
            func: get_str("func")?,
            column: get_str("column")?,
            arg: dict.get_item("arg")?.and_then(|v| v.extract::<f64>().ok()),
        },
        "GroupRowColumn" => GroupNode::RowColumn {
            row: match get_str("row")?.as_str() {
                "first" => RowPick::First,
                "last" => RowPick::Last,
                other => {
                    return Err(SeqFrameError::Validation(format!(
                        "GroupRowColumn 'row' must be first|last, got '{}'",
                        other
                    ))
                    .into())
                }
            },
            column: get_str("column")?,
        },
        "GroupQuantifier" => GroupNode::Quantifier {
            quant: match get_str("quant")?.as_str() {
                "all" => Quant::All,
                "any" => Quant::Any,
                "none" => Quant::None_,
                other => {
                    return Err(SeqFrameError::Validation(format!(
                        "GroupQuantifier 'quant' must be all|any|none, got '{}'",
                        other
                    ))
                    .into())
                }
            },
            // The quantifier is a level above its predicate.
            pred: dict_to_py_expr_within(&get_dict("pred")?, levels - 1)?,
        },
        "BinOp" => {
            return Ok(GroupRead::BinOp {
                op: get_str("op")?,
                left: get_dict("left")?,
                right: get_dict("right")?,
            })
        }
        "UnaryOp" => {
            return Ok(GroupRead::UnaryOp {
                op: get_str("op")?,
                operand: get_dict("operand")?,
            })
        }
        // Row-dialect literal: let the existing parser handle value/dtype.
        "Literal" => GroupNode::Literal(dict_to_py_expr(dict)?),
        other => {
            return Err(SeqFrameError::Validation(format!(
                "Unknown group expression type: '{}'",
                other
            ))
            .into())
        }
    }))
}

/// `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` — every row in
/// the partition sees the whole group.
fn full_frame() -> WindowFrame {
    WindowFrame::new_bounds(
        WindowFrameUnits::Rows,
        WindowFrameBound::Preceding(ScalarValue::Null),
        WindowFrameBound::Following(ScalarValue::Null),
    )
}

fn group_partition(names: &GroupColumns) -> Vec<Expr> {
    vec![column(&names.id)]
}

fn rn_order(names: &GroupColumns) -> Vec<Sort> {
    vec![Sort::new(column(&names.rn), true, false)]
}

/// Convert a group-dialect node into a native DataFusion expression over the
/// grouping columns `names`, resolved against `schema` (see
/// `transpiler::Resolver`).
fn group_node_to_expr(
    node: GroupNode,
    schema: &ArrowSchema,
    names: &GroupColumns,
) -> Result<Expr, SeqFrameError> {
    let rx = Resolver::new(schema).map_err(SeqFrameError::Transpile)?;
    rx.resolve(lower_group_node(node, &rx, names)?)
        .map_err(SeqFrameError::Transpile)
}

/// Lower one group-dialect node, through `Resolver::lowering`.
fn lower_group_node(
    node: GroupNode,
    rx: &Resolver<'_>,
    names: &GroupColumns,
) -> Result<Expr, SeqFrameError> {
    crate::stack::guarded(|| rx.lowering(|| lower_group_node_once(node, rx, names)))
}

fn lower_group_node_once(
    node: GroupNode,
    rx: &Resolver<'_>,
    names: &GroupColumns,
) -> Result<Expr, SeqFrameError> {
    match node {
        GroupNode::Count => aggregate_to_window(
            agg_fn::count(lit(1i64)),
            group_partition(names),
            vec![],
            full_frame(),
        ),
        GroupNode::Agg { func, column, arg } => {
            // A missing column is `ColumnNotFound` here, not DataFusion's
            // planning error (#152).
            let col_expr = crate::transpiler::parse_column_expr(&column, rx.arrow())?;
            let agg = match func.as_str() {
                "max" => min_max::max(col_expr),
                "min" => min_max::min(col_expr),
                "sum" => agg_fn::sum(col_expr),
                "avg" | "mean" => agg_fn::avg(col_expr),
                "median" => agg_fn::median(col_expr),
                "stddev" | "std" => agg_fn::stddev(col_expr),
                "variance" | "var" => agg_fn::var_sample(col_expr),
                "percentile" => {
                    let p = arg.unwrap_or(0.5);
                    let sort = Sort::new(col_expr, true, false);
                    agg_fn::approx_percentile_cont(sort, lit(p), None)
                }
                other => return Err(transpile_error!("Unknown group aggregate: '{}'", other)),
            };
            aggregate_to_window(agg, group_partition(names), vec![], full_frame())
        }
        GroupNode::RowColumn { row, column } => {
            let col_expr = crate::transpiler::parse_column_expr(&column, rx.arrow())?;
            match row {
                // FIRST_VALUE(col) OVER (PARTITION BY __group_id__ ORDER BY __rn__)
                // — default frame (up to CURRENT ROW) suffices for first_value.
                RowPick::First => first_value(col_expr)
                    .partition_by(group_partition(names))
                    .order_by(rn_order(names))
                    .build()
                    .map_err(|e| transpile_error!("Failed to build first_value window: {}", e)),
                // LAST_VALUE needs the full frame, or each row would see
                // itself as "last" (SQL default frame ends at CURRENT ROW).
                RowPick::Last => last_value(col_expr)
                    .partition_by(group_partition(names))
                    .order_by(rn_order(names))
                    .window_frame(full_frame())
                    .build()
                    .map_err(|e| transpile_error!("Failed to build last_value window: {}", e)),
            }
        }
        GroupNode::Quantifier { quant, pred } => {
            if crate::transpiler::contains_window_function(&pred) {
                return Err(transpile_error!(
                    "Quantifier predicates cannot contain window functions \
                     (shift/diff/rolling/cum_sum)"
                ));
            }
            let inner = crate::transpiler::lower_expr(pred, rx)?;
            let case_expr = case(inner)
                .when(lit(true), lit(1i64))
                .otherwise(lit(0i64))
                .map_err(|e| transpile_error!("Failed to build quantifier CASE: {}", e))?;
            // all  → MIN(CASE...) OVER (...) = 1  (no row failed)
            // any  → MAX(CASE...) OVER (...) = 1  (some row passed)
            // none → MAX(CASE...) OVER (...) = 0  (no row passed)
            let (agg, expected) = match quant {
                Quant::All => (min_max::min(case_expr), 1i64),
                Quant::Any => (min_max::max(case_expr), 1i64),
                Quant::None_ => (min_max::max(case_expr), 0i64),
            };
            let window = aggregate_to_window(agg, group_partition(names), vec![], full_frame())?;
            Ok(window.eq(lit(expected)))
        }
        GroupNode::BinOp { op, left, right } => {
            let left_expr = lower_group_node(*left, rx, names)?;
            let right_expr = lower_group_node(*right, rx, names)?;
            crate::transpiler::binary_expr(&op, left_expr, right_expr, rx)
        }
        GroupNode::UnaryOp { op, operand } => {
            let operand_expr = lower_group_node(*operand, rx, names)?;
            match op.as_str() {
                "Not" => Ok(Expr::Not(Box::new(operand_expr))),
                "IsNull" => Ok(operand_expr.is_null()),
                "IsNotNull" => Ok(operand_expr.is_not_null()),
                other => Err(transpile_error!(
                    "Unknown group unary operator: '{}'",
                    other
                )),
            }
        }
        GroupNode::Literal(py_expr) => crate::transpiler::lower_expr(py_expr, rx),
    }
}

/// Original (user-visible) columns: everything except the grouping columns
/// `names`. Inputs to these ops are always `flatten()` products, whose
/// grouping columns took names no other column has (#346), so exact-name
/// exclusion is sound.
pub(crate) fn original_column_exprs(schema: &ArrowSchema, names: &GroupColumns) -> Vec<Expr> {
    schema
        .fields()
        .iter()
        .filter(|f| !names.contains(f.name()))
        .map(|f| Expr::Column(Column::new_unqualified(f.name())))
        .collect()
}

/// Restore the original row order after window evaluation: DataFusion's
/// window exec re-partitions rows by the PARTITION BY key, so the output
/// order is otherwise unspecified. (group id, row number) ascending is by
/// construction the input order of the flattened table.
pub(crate) fn original_order(names: &GroupColumns) -> Vec<datafusion::logical_expr::SortExpr> {
    vec![
        datafusion::logical_expr::SortExpr::new(column(&names.id), true, false),
        datafusion::logical_expr::SortExpr::new(column(&names.rn), true, false),
    ]
}

fn require_grouping_columns(schema: &ArrowSchema, names: &GroupColumns) -> PyResult<()> {
    for required in [&names.id, &names.rn] {
        if schema.field_with_name(required).is_err() {
            return Err(SeqFrameError::Validation(format!(
                "Group-window operations require '{}' from flatten(); \
                 call this on a flattened NestedTable",
                required
            ))
            .into());
        }
    }
    Ok(())
}

/// NestedTable.derive(): add group-window derived columns in one lazy
/// projection. Output = original columns (internals stripped, including
/// `__group_count__`, which the legacy SQL path leaked) + derived columns.
pub fn derive_group_window_impl(
    table: &SeqFrameTable,
    derived: &Bound<'_, PyDict>,
    names: &GroupColumns,
) -> PyResult<SeqFrameTable> {
    let (df, schema) = table.require_df_and_schema()?;
    require_grouping_columns(schema, names)?;
    // A later failure drops the expressions already parsed on a guarded stack.
    let mut nodes = crate::stack::Parsed::new(Vec::with_capacity(derived.len()));
    for (col_name, expr_item) in derived.iter() {
        let name: String = col_name
            .extract()
            .map_err(|_| SeqFrameError::TypeMismatch("Column name must be string".into()))?;
        let expr_dict = expr_item
            .cast::<PyDict>()
            .map_err(|_| SeqFrameError::TypeMismatch("Group expression must be dict".into()))?;
        nodes.push((name, dict_to_group_node(expr_dict)?));
    }
    let nodes = nodes.into_inner();
    crate::stack::planned(|| derive_group_window_parsed(table, df, schema, nodes, names))
}

/// [`derive_group_window_impl`] once its expressions are deserialized.
fn derive_group_window_parsed(
    table: &SeqFrameTable,
    df: &Arc<DataFrame>,
    schema: &ArrowSchema,
    nodes: Vec<(String, GroupNode)>,
    names: &GroupColumns,
) -> Result<SeqFrameTable, SeqFrameError> {
    // Stage A keeps every current column (the internals are needed to restore
    // row order afterwards) and appends the derived window columns.
    let mut stage_a: Vec<Expr> = schema
        .fields()
        .iter()
        .map(|f| Expr::Column(Column::new_unqualified(f.name())))
        .collect();
    let mut final_names: Vec<String> = Vec::new();
    for (name, node) in nodes {
        let expr = group_node_to_expr(node, schema, names)?;
        stage_a.push(expr.alias(&name));
        final_names.push(name);
    }

    let mut final_exprs = original_column_exprs(schema, names);
    final_exprs.extend(
        final_names
            .iter()
            .map(|n| Expr::Column(Column::new_unqualified(n))),
    );

    // The window functions are staged under free names (#346).
    let result_df = select_windowed((**df).clone(), stage_a)
        .and_then(|df| df.sort(original_order(names)))
        .and_then(|df| df.select(final_exprs))
        .map_err(|e| SeqFrameError::Runtime(format!("Group derive failed: {}", e)))?;

    // Row order is preserved by the projection, so the declared sort survives;
    // the sort by group and row number delivers it at the root.
    Ok(SeqFrameTable::from_df(
        Arc::clone(&table.session),
        result_df,
        table.sort_specs.clone(),
        None,
    )
    .with_plan_in_order())
}

/// NestedTable.filter(): staged native filter on a group-level predicate.
///
/// Stage A: project all columns + predicate as hidden `__group_filter__`
///          (under another name when the table has a column of this, #346)
/// Stage B: filter on it
/// Stage C: project the original columns (drops the hidden + internal cols)
pub fn filter_group_window_impl(
    table: &SeqFrameTable,
    predicate: &Bound<'_, PyDict>,
    names: &GroupColumns,
) -> PyResult<SeqFrameTable> {
    let (df, schema) = table.require_df_and_schema()?;
    require_grouping_columns(schema, names)?;

    let node = dict_to_group_node(predicate)?;
    crate::stack::planned(|| filter_group_window_parsed(table, df, schema, node, names))
}

/// [`filter_group_window_impl`] once its predicate is deserialized.
fn filter_group_window_parsed(
    table: &SeqFrameTable,
    df: &Arc<DataFrame>,
    schema: &ArrowSchema,
    node: GroupNode,
    names: &GroupColumns,
) -> Result<SeqFrameTable, SeqFrameError> {
    let pred_expr = group_node_to_expr(node, schema, names)?;
    let [flag] = free_names(["__group_filter__"], schema, &[]);

    // Stage A: all current columns + the predicate as a hidden column.
    let mut stage_a: Vec<Expr> = schema
        .fields()
        .iter()
        .map(|f| Expr::Column(Column::new_unqualified(f.name())))
        .collect();
    stage_a.push(pred_expr.alias(&flag));

    // The window functions are staged under free names (#346).
    let result_df = select_windowed((**df).clone(), stage_a)
        .and_then(|df| df.filter(column(&flag)))
        .and_then(|df| df.sort(original_order(names)))
        .and_then(|df| df.select(original_column_exprs(schema, names)))
        .map_err(|e| SeqFrameError::Runtime(format!("Group filter failed: {}", e)))?;

    Ok(SeqFrameTable::from_df(
        Arc::clone(&table.session),
        result_df,
        table.sort_specs.clone(),
        None,
    )
    .with_plan_in_order())
}
