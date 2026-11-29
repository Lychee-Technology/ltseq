//! Native DataFusion window expression builder
//!
//! Converts PyExpr window function calls directly into DataFusion `Expr::WindowFunction`
//! via the native API, eliminating the need for SQL string generation, materialization,
//! and re-parsing.
//!
//! Handles:
//! - `shift(n)` / `shift(n, default=val)` → `lag(col, n)` or `lead(col, -n)`
//! - `diff(n)` → `col - lag(col, n)`
//! - `rolling(n).mean/sum/min/max/count/std()` → aggregate OVER (ROWS BETWEEN ...)
//! - `cum_sum` → `sum(col) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`
//! - `PyExpr::Window` (row_number, rank, dense_rank, ntile) → corresponding window UDFs
//!
//! All window functions support an optional `partition_by` kwarg:
//! - `shift(n, partition_by="col")` — single column name as string
//! - `shift(n, partition_by=r.col)` — single column as expression
//!
//! The `sort_exprs` from the table are used for ORDER BY in OVER clauses.
//! When `partition_by` is specified, any sort expression that matches a partition
//! column is filtered out of ORDER BY to avoid redundant sorting.

use crate::error::{transpile_error, LtseqError};
use crate::types::{arg, Arg, LiteralValue, PyExpr};
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::logical_expr::expr::Sort;
use datafusion::logical_expr::expr::WindowFunction as WindowFunctionExpr;
use datafusion::logical_expr::expr::WindowFunctionParams;
use datafusion::logical_expr::{Expr, ExprFunctionExt, WindowFunctionDefinition};
use datafusion::prelude::*;
use datafusion::scalar::ScalarValue;

// Window function constructors
use datafusion::functions_window::expr_fn::{dense_rank, lag, lead, ntile, rank, row_number};

// Aggregate function constructors (for rolling windows and cum_sum)
use super::min_max::{max, min};
use datafusion::functions_aggregate::expr_fn::{avg, count, stddev, sum};

// Window frame types
use datafusion::logical_expr::WindowFrame;
use datafusion::logical_expr::WindowFrameBound;
use datafusion::logical_expr::WindowFrameUnits;

use std::collections::HashMap;

use super::Resolver;

/// Peek at partition_by column names from a PyExpr's kwargs without full conversion.
///
/// Returns column name strings for the common cases (string literal or Column).
/// Used to filter redundant ORDER BY keys that duplicate PARTITION BY columns —
/// within a partition, all rows share the same partition key values, so ordering
/// by a partition key is redundant and wastes sort effort.
fn peek_partition_by_cols(py_expr: &PyExpr) -> Vec<String> {
    let kwargs = match py_expr {
        PyExpr::Call { kwargs, .. } => kwargs,
        _ => return vec![],
    };
    match kwargs.get("partition_by") {
        Some(PyExpr::Literal(LiteralValue::String(name))) => vec![name.clone()],
        Some(PyExpr::Column(name)) => vec![name.clone()],
        _ => vec![],
    }
}

/// Extract `partition_by` from kwargs and convert to `Vec<Expr>`.
///
/// `partition_by="col"` arrives as a `String` literal and `partition_by=r.col`
/// as `PyExpr::Column("col")`; both name the column exactly, as every other
/// column reference does (#322). Any other expression is lowered as it is.
///
/// Returns an empty Vec if no `partition_by` kwarg is present.
fn extract_partition_by(
    kwargs: &HashMap<String, PyExpr>,
    rx: &Resolver<'_>,
) -> Result<Vec<Expr>, LtseqError> {
    let pb = match kwargs.get("partition_by") {
        Some(pb) => pb,
        None => return Ok(vec![]),
    };
    let expr = match pb {
        PyExpr::Literal(LiteralValue::String(name)) => {
            super::lower_expr(PyExpr::Column(name.clone()), rx)?
        }
        other => super::lower_expr(other.clone(), rx)?,
    };
    Ok(vec![expr])
}

/// Convert an aggregate `Expr` (e.g., `sum(col)`) into a window function `Expr`.
///
/// The DataFusion builder API (ExprFunctionExt) does NOT convert aggregates to window
/// functions — calling `.window_frame()` or `.partition_by()` on `Expr::AggregateFunction`
/// returns an empty builder that produces errors on `.build()`. Instead, we manually
/// extract the aggregate UDF and args, then construct `Expr::WindowFunction` directly.
///
/// The window's aggregate claims no order of its output: DataFusion derives
/// orderings from an aggregate's set monotonicity that do not hold for
/// LTSeq's rolling and running windows, and drops a sort by the window
/// column on them (#354, `no_order_claim.rs`).
pub(crate) fn aggregate_to_window(
    agg_expr: Expr,
    partition_by: Vec<Expr>,
    order_by: Vec<Sort>,
    frame: WindowFrame,
) -> Result<Expr, LtseqError> {
    match agg_expr {
        Expr::AggregateFunction(agg_func) => {
            Ok(Expr::WindowFunction(Box::new(WindowFunctionExpr {
                fun: WindowFunctionDefinition::AggregateUDF(
                    super::no_order_claim::claiming_no_order(agg_func.func),
                ),
                params: WindowFunctionParams {
                    args: agg_func.params.args,
                    partition_by,
                    order_by,
                    window_frame: frame,
                    filter: None,
                    null_treatment: None,
                    distinct: false,
                },
            })))
        }
        _ => Err(transpile_error!(
            "Expected AggregateFunction expr, got: {:?}",
            agg_expr
        )),
    }
}

/// Apply partition_by and order_by to a window expression builder, then build.
///
/// This is the common pattern used by convert_shift and convert_diff (true window
/// functions like lag/lead). For aggregate-as-window functions (cum_sum, rolling),
/// use `aggregate_to_window()` instead.
/// When order_by is empty (unsorted table), we skip the order_by clause but still build.
pub(crate) fn finalize_window_expr(
    window_expr: Expr,
    partition_by_exprs: Vec<Expr>,
    order_by: &[Sort],
    context: &str,
) -> Result<Expr, LtseqError> {
    // Start by applying partition_by (if any). We need at least one builder method
    // call to get an ExprFuncBuilder, so we always call order_by or partition_by.
    if order_by.is_empty() && partition_by_exprs.is_empty() {
        // No ORDER BY and no PARTITION BY — return the raw expression.
        // DataFusion 52 rejects empty ORDER BY in .build(), so we return as-is.
        // The implicit conversion from ExprFuncBuilder to Expr handles this.
        Ok(window_expr)
    } else if order_by.is_empty() {
        // PARTITION BY only (no ORDER BY)
        window_expr
            .partition_by(partition_by_exprs)
            .build()
            .map_err(|e| transpile_error!("Failed to build {} window expr: {}", context, e))
    } else {
        let mut builder = window_expr.order_by(order_by.to_vec());
        if !partition_by_exprs.is_empty() {
            builder = builder.partition_by(partition_by_exprs);
        }
        builder
            .build()
            .map_err(|e| transpile_error!("Failed to build {} window expr: {}", context, e))
    }
}

pub fn pyexpr_to_window_expr(
    py_expr: PyExpr,
    schema: &ArrowSchema,
    sort_specs: &[crate::SortSpec],
) -> Result<Expr, LtseqError> {
    // Filter out sort expressions that duplicate partition_by columns.
    // Within a partition, all rows share the same partition key values,
    // so ordering by a partition key is redundant and wastes sort effort.
    let partition_cols = peek_partition_by_cols(&py_expr);

    let order_by: Vec<Sort> = sort_specs
        .iter()
        .filter(|spec| !partition_cols.contains(&spec.column))
        .map(|spec| spec.to_window_sort())
        .collect();

    let rx = Resolver::new(schema).map_err(LtseqError::Transpile)?;
    rx.resolve(pyexpr_to_window_inner(py_expr, &rx, &order_by)?)
        .map_err(LtseqError::Transpile)
}

/// Internal recursive conversion, one node at a time through
/// `Resolver::lowering`.
fn pyexpr_to_window_inner(
    py_expr: PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    crate::stack::guarded(|| rx.lowering(|| lower_window_node(py_expr, rx, order_by)))
}

fn lower_window_node(
    py_expr: PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    match &py_expr {
        PyExpr::Call { func, .. } => match func.as_str() {
            "shift" => convert_shift(&py_expr, rx, order_by),
            "diff" => convert_diff(&py_expr, rx, order_by),
            "cum_sum" | "cum_max" | "cum_min" => {
                convert_cum_agg(func.clone(), &py_expr, rx, order_by)
            }
            // Aggregation functions applied to rolling()
            "mean" | "sum" | "min" | "max" | "count" | "std" => {
                // Check if this is rolling().agg()
                if let PyExpr::Call { on, .. } = &py_expr {
                    if let Some(PyExpr::Call {
                        func: inner_func, ..
                    }) = on.as_deref()
                    {
                        if inner_func == "rolling" {
                            return convert_rolling_agg(&py_expr, rx, order_by);
                        }
                    }
                }
                // Not a rolling aggregation - fall back to non-window conversion
                Err(transpile_error!(
                    "Aggregation function '{}' not applied to rolling() - not a window function",
                    func
                ))
            }
            // Non-window functions that might contain window sub-expressions
            _ => convert_expr_with_window_children(py_expr, rx, order_by),
        },
        // `.over()` wraps either a ranking function or a sequence window.
        // Ranking funcs keep the dedicated ranking path; sequence windows route
        // through the shared sequence converters via convert_window_sequence.
        PyExpr::Window { expr, .. } => match expr.as_ref() {
            PyExpr::Call { func, .. }
                if matches!(
                    func.as_str(),
                    "row_number" | "rank" | "dense_rank" | "ntile"
                ) =>
            {
                convert_window_ranking(&py_expr, rx, order_by)
            }
            PyExpr::Call { func, on, .. } if super::is_window_call(func, on.as_deref()) => {
                convert_window_sequence(&py_expr, rx, order_by)
            }
            _ => Err(transpile_error!(
                ".over() must wrap a ranking or sequence window function"
            )),
        },
        // BinOp, UnaryOp might contain window functions in their children
        PyExpr::BinOp { .. } | PyExpr::UnaryOp { .. } => {
            convert_expr_with_window_children(py_expr, rx, order_by)
        }
        // Simple expressions (Column, Literal) - use the standard converter
        _ => super::lower_expr(py_expr, rx),
    }
}

/// Convert shift(n) / shift(n, default=val) to lag/lead
///
/// Supports `partition_by` kwarg: `shift(n, partition_by="col")` or `shift(n, partition_by=r.col)`
fn convert_shift(
    py_expr: &PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    if let PyExpr::Call {
        on, args, kwargs, ..
    } = py_expr
    {
        let col_expr = super::lower_expr(super::receiver(on.as_deref(), "shift")?.clone(), rx)?;

        let offset = match arg(args, 0) {
            Arg::Absent => 1,
            Arg::Literal(value) => value.require_i64("shift() offset")?,
            Arg::Expr(_) => {
                return Err(transpile_error!("shift() offset must be a literal integer"))
            }
        };

        // lag/lead take the default as a scalar, so only a literal can be one.
        let default_value = match kwargs.get("default") {
            None => None,
            Some(PyExpr::Literal(value)) => Some(
                super::literals::shift_default(&col_expr, value.to_scalar_value(), rx)
                    .map_err(LtseqError::Transpile)?,
            ),
            Some(_) => return Err(transpile_error!("shift() default must be a literal value")),
        };

        // Extract partition_by from kwargs
        let partition_by_exprs = extract_partition_by(kwargs, rx)?;

        // Build the window function expression
        let window_expr = if offset >= 0 {
            lag(col_expr, Some(offset), default_value)
        } else {
            let lead_by = offset
                .checked_neg()
                .ok_or_else(|| transpile_error!("shift() offset {offset} is out of range"))?;
            lead(col_expr, Some(lead_by), default_value)
        };

        finalize_window_expr(window_expr, partition_by_exprs, order_by, "shift")
    } else {
        Err(transpile_error!("Expected Call expression for shift"))
    }
}

/// Convert diff(n) to col - lag(col, n) with ORDER BY
///
/// Supports `partition_by` kwarg: `diff(n, partition_by="col")`
fn convert_diff(
    py_expr: &PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    if let PyExpr::Call {
        on, args, kwargs, ..
    } = py_expr
    {
        let col_expr = super::lower_expr(super::receiver(on.as_deref(), "diff")?.clone(), rx)?;

        let periods = match arg(args, 0) {
            Arg::Absent => 1,
            Arg::Literal(value) => value.require_i64("diff() periods")?,
            Arg::Expr(_) => {
                return Err(transpile_error!("diff() periods must be a literal integer"))
            }
        };

        // Extract partition_by from kwargs
        let partition_by_exprs = extract_partition_by(kwargs, rx)?;

        // Build: col - lag(col, periods) with ORDER BY and optional PARTITION BY
        let lag_expr = lag(col_expr.clone(), Some(periods), None);
        let lag_with_order = finalize_window_expr(lag_expr, partition_by_exprs, order_by, "diff")?;

        Ok(col_expr - lag_with_order)
    } else {
        Err(transpile_error!("Expected Call expression for diff"))
    }
}

/// Convert cum_sum/cum_max/cum_min to
/// agg(col) OVER (ORDER BY ... ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
///
/// Supports `partition_by` kwarg: `cum_sum(partition_by="col")`
fn convert_cum_agg(
    func: String,
    py_expr: &PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    if let PyExpr::Call { on, kwargs, .. } = py_expr {
        let col_expr = super::lower_expr(super::receiver(on.as_deref(), &func)?.clone(), rx)?;

        // Extract partition_by from kwargs
        let partition_by_exprs = extract_partition_by(kwargs, rx)?;

        let agg_expr = match func.as_str() {
            "cum_sum" => sum(col_expr),
            "cum_max" => max(col_expr),
            "cum_min" => min(col_expr),
            other => {
                return Err(transpile_error!(
                    "Unknown cumulative aggregate: '{}'",
                    other
                ))
            }
        };
        let frame = WindowFrame::new_bounds(
            WindowFrameUnits::Rows,
            WindowFrameBound::Preceding(ScalarValue::Null), // UNBOUNDED PRECEDING
            WindowFrameBound::CurrentRow,
        );

        aggregate_to_window(agg_expr, partition_by_exprs, order_by.to_vec(), frame)
    } else {
        Err(transpile_error!("Expected Call expression for {}", func))
    }
}

/// Convert rolling(n).agg() to aggregate OVER (ORDER BY ... ROWS BETWEEN n-1 PRECEDING AND CURRENT ROW)
///
/// Supports `partition_by` kwarg on the rolling() call:
/// `r.col.rolling(3, partition_by="group").mean()`
fn convert_rolling_agg(
    py_expr: &PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    if let PyExpr::Call { func, on, .. } = py_expr {
        // `on` is the rolling() call
        if let Some(PyExpr::Call {
            args: inner_args,
            on: inner_on,
            kwargs: inner_kwargs,
            ..
        }) = on.as_deref()
        {
            // Get window size from rolling() args
            let window_size = match arg(inner_args, 0) {
                Arg::Absent => return Err(transpile_error!("rolling() requires a window size")),
                Arg::Literal(value) => value.require_i64("rolling() window size")?,
                Arg::Expr(_) => {
                    return Err(transpile_error!(
                        "rolling() window size must be a literal integer"
                    ))
                }
            };

            // A window size below 1 used to be silently clamped to a
            // degenerate current-row-only frame (issue #125 finding 8).
            if window_size < 1 {
                return Err(transpile_error!(
                    "rolling() window size must be >= 1, got {}",
                    window_size
                ));
            }

            // Validate kwargs: partition_by is the only supported one.
            // Silently ignoring min_periods (or a typo) produces results
            // that look right but aren't what the caller asked for.
            for key in inner_kwargs.keys() {
                match key.as_str() {
                    "partition_by" => {}
                    "min_periods" => {
                        return Err(transpile_error!(
                            "rolling() does not support min_periods; LTSeq rolling \
                             uses SQL partial-frame semantics (the window start is \
                             clipped at the first row, so early rows aggregate over \
                             fewer than window_size rows)"
                        ))
                    }
                    other => {
                        return Err(transpile_error!(
                            "rolling() got an unexpected keyword argument '{}'; \
                             supported: partition_by",
                            other
                        ))
                    }
                }
            }

            // Get the column being aggregated
            let col_expr =
                super::lower_expr(super::receiver(inner_on.as_deref(), "rolling")?.clone(), rx)?;

            // Extract partition_by from the rolling() call's kwargs
            let partition_by_exprs = extract_partition_by(inner_kwargs, rx)?;

            // Build the appropriate aggregate function
            let agg_expr = match func.as_str() {
                "mean" => avg(col_expr),
                "sum" => sum(col_expr),
                "min" => min(col_expr),
                "max" => max(col_expr),
                "count" => count(col_expr),
                "std" => stddev(col_expr),
                _ => {
                    return Err(transpile_error!(
                        "Unknown rolling aggregation function: {}",
                        func
                    ))
                }
            };

            // Build window frame: ROWS BETWEEN (window_size-1) PRECEDING AND CURRENT ROW
            // (window_size >= 1 validated above)
            let frame = WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(Some((window_size - 1) as u64))),
                WindowFrameBound::CurrentRow,
            );

            aggregate_to_window(agg_expr, partition_by_exprs, order_by.to_vec(), frame)
        } else {
            Err(transpile_error!(
                "Expected rolling() call as inner expression"
            ))
        }
    } else {
        Err(transpile_error!(
            "Expected Call expression for rolling aggregation"
        ))
    }
}

/// The single sort key of `.over(order_by=..., descending=..., nulls_last=...)`,
/// in `sort()`'s order (§9.4, §10.4): NULLs where `nulls_last` puts them in
/// either direction, and a float by its `order_key`, so every NaN ranks above
/// `+inf` and `-0.0` ties with `0.0`. Ranking or accumulating over a column
/// agrees with sorting by it.
fn over_order_by(
    order_by: &PyExpr,
    descending: bool,
    nulls_last: bool,
    rx: &Resolver<'_>,
) -> Result<Sort, LtseqError> {
    let expr = super::lower_expr(order_by.clone(), rx)?;
    let data_type = rx.data_type(&expr).map_err(LtseqError::Transpile)?;
    Ok(Sort {
        expr: crate::order_key::order_key(expr, &data_type),
        asc: !descending,
        nulls_first: !nulls_last,
    })
}

/// Convert PyExpr::Window (row_number, rank, dense_rank, ntile) to native window expressions
fn convert_window_ranking(
    py_expr: &PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    if let PyExpr::Window {
        expr,
        partition_by,
        order_by: window_order_by,
        descending,
        nulls_last,
    } = py_expr
    {
        // Get the inner function call
        let (func_name, args) = match expr.as_ref() {
            PyExpr::Call { func, args, .. } => (func.as_str(), args),
            _ => {
                return Err(transpile_error!(
                    "Window expression must wrap a function call"
                ))
            }
        };

        // Create the window function
        let window_expr = match func_name {
            "row_number" => row_number(),
            "rank" => rank(),
            "dense_rank" => dense_rank(),
            "ntile" => match arg(args, 0) {
                Arg::Absent => {
                    return Err(transpile_error!("ntile() requires a bucket count argument"))
                }
                Arg::Literal(value) => ntile(lit(value.require_i64("ntile() bucket count")?)),
                Arg::Expr(_) => {
                    return Err(transpile_error!(
                        "ntile() bucket count must be a literal integer"
                    ))
                }
            },
            _ => {
                return Err(transpile_error!(
                    "Unsupported window function: {}",
                    func_name
                ))
            }
        };

        // Build PARTITION BY
        let partition_by_exprs = if let Some(pb) = partition_by {
            vec![super::lower_expr(*pb.clone(), rx)?]
        } else {
            vec![]
        };

        // Build ORDER BY - prefer the window's own order_by, fall back to table sort_exprs
        let window_order: Vec<Sort> = if let Some(ob) = window_order_by {
            vec![over_order_by(ob, *descending, *nulls_last, rx)?]
        } else if !order_by.is_empty() {
            order_by.to_vec()
        } else {
            vec![]
        };

        // Build the final expression with partition/order
        let mut builder = window_expr.order_by(window_order);
        if !partition_by_exprs.is_empty() {
            builder = builder.partition_by(partition_by_exprs);
        }

        // DataFusion's ranking functions return UInt64, so subtracting two
        // ranks would wrap instead of going negative, and arithmetic with an
        // integer literal widens to a decimal. A rank never exceeds the row
        // count, so Int64 holds every one exactly (#323).
        let ranking = builder
            .build()
            .map_err(|e| transpile_error!("Failed to build window ranking expr: {}", e))?;
        Ok(cast(ranking, DataType::Int64))
    } else {
        Err(transpile_error!("Expected Window expression"))
    }
}

/// Route a sequence-window `.over()` (shift/diff/cum_*/rolling.agg()) through the
/// existing sequence converters (issue #117).
///
/// The `.over()` clause carries partition/order that the sequence converters
/// otherwise read from the inner call's `partition_by=` kwarg and the table
/// sort. We fold the wrapper's `partition_by` into the inner call's kwargs and
/// compute the effective ORDER BY, then re-dispatch through the normal path —
/// no changes needed in convert_shift/diff/cum_agg/rolling_agg.
fn convert_window_sequence(
    py_expr: &PyExpr,
    rx: &Resolver<'_>,
    table_order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    if let PyExpr::Window {
        expr,
        partition_by,
        order_by,
        descending,
        nulls_last,
    } = py_expr
    {
        // Effective ORDER BY: the wrapper's own single order_by key if given,
        // else fall back to the table sort. Mirrors convert_window_ranking.
        let effective_order_by: Vec<Sort> = if let Some(ob) = order_by {
            vec![over_order_by(ob, *descending, *nulls_last, rx)?]
        } else {
            table_order_by.to_vec()
        };

        // Fold the wrapper's partition_by into the inner call's kwargs so the
        // existing converters pick it up via extract_partition_by.
        let synthesized = synthesize_seq_call(expr.as_ref(), partition_by.as_deref())?;
        pyexpr_to_window_inner(synthesized, rx, &effective_order_by)
    } else {
        Err(transpile_error!(
            "Expected Window expression for sequence window"
        ))
    }
}

/// Clone a sequence-window call and inject `partition_by` into the kwargs the
/// matching converter reads. For `rolling(n).agg()` the kwarg lives on the
/// inner `rolling()` call (where convert_rolling_agg reads it), not the outer
/// aggregate. With no partition_by the call is returned unchanged.
fn synthesize_seq_call(
    inner: &PyExpr,
    partition_by: Option<&PyExpr>,
) -> Result<PyExpr, LtseqError> {
    let pb = match partition_by {
        Some(pb) => pb.clone(),
        None => return Ok(inner.clone()),
    };
    if let PyExpr::Call {
        func,
        args,
        kwargs,
        on,
    } = inner
    {
        let is_rolling_agg = matches!(
            func.as_str(),
            "mean" | "sum" | "min" | "max" | "count" | "std"
        ) && matches!(on.as_deref(), Some(PyExpr::Call { func: f, .. }) if f == "rolling");

        if is_rolling_agg {
            if let Some(PyExpr::Call {
                func: rf,
                args: rargs,
                kwargs: rkwargs,
                on: ron,
            }) = on.as_deref()
            {
                let mut new_kwargs = rkwargs.clone();
                new_kwargs.insert("partition_by".to_string(), pb);
                let new_rolling = PyExpr::Call {
                    func: rf.clone(),
                    args: rargs.clone(),
                    kwargs: new_kwargs,
                    on: ron.clone(),
                };
                Ok(PyExpr::Call {
                    func: func.clone(),
                    args: args.clone(),
                    kwargs: kwargs.clone(),
                    on: Some(Box::new(new_rolling)),
                })
            } else {
                Err(transpile_error!(
                    "Expected rolling() call in rolling aggregate"
                ))
            }
        } else {
            let mut new_kwargs = kwargs.clone();
            new_kwargs.insert("partition_by".to_string(), pb);
            Ok(PyExpr::Call {
                func: func.clone(),
                args: args.clone(),
                kwargs: new_kwargs,
                on: on.clone(),
            })
        }
    } else {
        Err(transpile_error!("Window must wrap a function call"))
    }
}

/// `x.cast(t)` whose input may be a window expression (#312): the window
/// planner lowers the input, and the cast is the row transpiler's.
///
/// Kept out of `convert_expr_with_window_children`, which recurses once per
/// operator of an expression: its frame is what a deep expression stacks.
#[inline(never)]
fn convert_cast_over_window(
    on: Option<Box<PyExpr>>,
    args: &[PyExpr],
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    use crate::transpiler::contains_window_function;

    let on = super::receiver(on, "cast")?;
    let on_expr = if contains_window_function(&on) {
        pyexpr_to_window_inner(*on, rx, order_by)?
    } else {
        super::lower_expr(*on, rx)?
    };
    let target = super::cast_target_type(args)?;
    Ok(super::opaque_cast::cast(on_expr, target, rx))
}

/// The error for a function the window planner has no arm for, called on a
/// window expression's result. The row transpiler cannot lower a window, so
/// it would fail on the window inside with a message that blames window
/// nesting; this names the call instead (#312).
#[inline(never)]
fn window_input_unsupported(func: &str) -> String {
    // `str_len` is written `.s.len()`, `dt_year` `.dt.year()` and
    // `math_sqrt` `sqrt()`.
    let name = func
        .strip_prefix("str_")
        .map(|f| format!(".s.{f}"))
        .or_else(|| func.strip_prefix("dt_").map(|f| format!(".dt.{f}")))
        .or_else(|| func.strip_prefix("math_").map(str::to_string))
        .unwrap_or_else(|| func.to_string());
    format!(
        "{name}() cannot take a window expression's result in the same derive \
         yet; derive the window into a column first, then apply {name}() to \
         that column in a second derive"
    )
}

/// Handle expressions that contain window functions in their children (e.g., BinOp, if_else wrapping shift)
fn convert_expr_with_window_children(
    py_expr: PyExpr,
    rx: &Resolver<'_>,
    order_by: &[Sort],
) -> Result<Expr, LtseqError> {
    use crate::transpiler::contains_window_function;

    match py_expr {
        PyExpr::BinOp { op, left, right } => {
            let left_has_window = contains_window_function(&left);
            let right_has_window = contains_window_function(&right);

            let left_expr = if left_has_window {
                pyexpr_to_window_inner(*left, rx, order_by)?
            } else {
                super::lower_expr(*left, rx)?
            };

            let right_expr = if right_has_window {
                pyexpr_to_window_inner(*right, rx, order_by)?
            } else {
                super::lower_expr(*right, rx)?
            };

            crate::transpiler::binary_expr(&op, left_expr, right_expr, rx)
        }
        PyExpr::UnaryOp { op, operand } => {
            let operand_expr = if contains_window_function(&operand) {
                pyexpr_to_window_inner(*operand, rx, order_by)?
            } else {
                super::lower_expr(*operand, rx)?
            };
            match op.as_str() {
                "Not" => Ok(operand_expr.not()),
                _ => Err(transpile_error!("Unknown unary operator: {}", op)),
            }
        }
        PyExpr::Call {
            func,
            on,
            args,
            kwargs,
        } => {
            // For non-window function calls that might contain window children
            // (e.g., fill_null(shift(...)), if_else(cond, shift(...), val))
            // We need to recursively convert window sub-expressions

            match func.as_str() {
                "fill_null" => {
                    let on = super::receiver(on, &func)?;
                    let on_expr = if contains_window_function(&on) {
                        pyexpr_to_window_inner(*on, rx, order_by)?
                    } else {
                        super::lower_expr(*on, rx)?
                    };
                    if args.is_empty() {
                        return Err(transpile_error!("fill_null requires a default value"));
                    }
                    let default_expr = if contains_window_function(&args[0]) {
                        pyexpr_to_window_inner(args[0].clone(), rx, order_by)?
                    } else {
                        super::lower_expr(args[0].clone(), rx)?
                    };
                    super::literals::coalesce_values(vec![on_expr, default_expr], rx)
                        .map_err(LtseqError::Transpile)
                }
                "is_null" => {
                    let on = super::receiver(on, &func)?;
                    let on_expr = if contains_window_function(&on) {
                        pyexpr_to_window_inner(*on, rx, order_by)?
                    } else {
                        super::lower_expr(*on, rx)?
                    };
                    Ok(on_expr.is_null())
                }
                "is_not_null" => {
                    let on = super::receiver(on, &func)?;
                    let on_expr = if contains_window_function(&on) {
                        pyexpr_to_window_inner(*on, rx, order_by)?
                    } else {
                        super::lower_expr(*on, rx)?
                    };
                    Ok(on_expr.is_not_null())
                }
                "if_else" => {
                    if args.len() != 3 {
                        return Err(transpile_error!("if_else requires 3 arguments"));
                    }
                    let cond_expr = if contains_window_function(&args[0]) {
                        pyexpr_to_window_inner(args[0].clone(), rx, order_by)?
                    } else {
                        super::lower_expr(args[0].clone(), rx)?
                    };
                    let true_expr = if contains_window_function(&args[1]) {
                        pyexpr_to_window_inner(args[1].clone(), rx, order_by)?
                    } else {
                        super::lower_expr(args[1].clone(), rx)?
                    };
                    let false_expr = if contains_window_function(&args[2]) {
                        pyexpr_to_window_inner(args[2].clone(), rx, order_by)?
                    } else {
                        super::lower_expr(args[2].clone(), rx)?
                    };
                    super::literals::if_else(cond_expr, true_expr, false_expr, rx)
                        .map_err(LtseqError::Transpile)
                }
                "abs" | "ceil" | "floor" | "round" => {
                    use datafusion::functions::math::expr_fn::{abs, ceil, floor, round};
                    // Same operand layout as the row transpiler: the method
                    // form `x.round(2)` carries the input in `on` and the
                    // decimals in args[0]; the standalone form `abs(x)` has
                    // no `on` and carries the input in args[0].
                    let (input, rest) = match on {
                        Some(on) => (*on, args.as_slice()),
                        None => {
                            let (first, rest) = args.split_first().ok_or_else(|| {
                                transpile_error!("{}() requires an argument", func)
                            })?;
                            (first.clone(), rest)
                        }
                    };
                    let lower = |e: PyExpr| {
                        if contains_window_function(&e) {
                            pyexpr_to_window_inner(e, rx, order_by)
                        } else {
                            super::lower_expr(e, rx)
                        }
                    };
                    let input = lower(input)?;
                    Ok(match func.as_str() {
                        "abs" => abs(input),
                        "ceil" => ceil(input),
                        "floor" => floor(input),
                        _ => round(vec![
                            input,
                            super::round_decimals(arg(rest, 0), |d| lower(d.clone()))?,
                        ]),
                    })
                }
                "cast" => convert_cast_over_window(on, &args, rx, order_by),
                _ if on.as_deref().is_some_and(contains_window_function)
                    || args.iter().any(contains_window_function) =>
                {
                    Err(LtseqError::Transpile(window_input_unsupported(&func)))
                }
                _ => {
                    // For other function calls, try to handle as non-window
                    // and reconstruct
                    let reconstructed = PyExpr::Call {
                        func,
                        on,
                        args,
                        kwargs,
                    };
                    super::lower_expr(reconstructed, rx)
                }
            }
        }
        // For non-window expressions, use the standard converter
        other => super::lower_expr(other, rx),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};

    /// The window dialect lowers through `Resolver::lowering` like the row
    /// dialect, so it too coerces each node once: a chain rooted at a
    /// `shift` grows linearly with its depth (review of b6cc39f on #225).
    /// Its recursion is deeper per level than the row dialect's, so the
    /// depths are half the row test's; it runs as the row test does.
    #[test]
    fn window_lowering_coerces_each_node_once() {
        let schema = ArrowSchema::new(vec![Field::new("a", DataType::Int64, false)]);
        let shifted = PyExpr::Call {
            func: "shift".to_string(),
            args: vec![PyExpr::Literal(LiteralValue::Int64(1))],
            kwargs: Default::default(),
            on: Some(Box::new(PyExpr::Column("a".to_string()))),
        };
        let chain = |depth: i64| {
            (0..depth).fold(shifted.clone(), |e, i| PyExpr::BinOp {
                op: "Add".to_string(),
                left: Box::new(e),
                right: Box::new(PyExpr::Literal(LiteralValue::Int64(i))),
            })
        };
        let coerced = |depth: i64| {
            let rx = Resolver::new(&schema).unwrap();
            rx.resolve(pyexpr_to_window_inner(chain(depth), &rx, &[]).unwrap())
                .unwrap();
            rx.coerced_nodes()
        };
        let (shallow, deep) =
            crate::transpiler::tests::as_planned(100, || (coerced(50), coerced(100)));
        assert!(
            deep <= 2 * shallow + 10,
            "{shallow} nodes coerced at depth 50, {deep} at depth 100"
        );
    }
}
