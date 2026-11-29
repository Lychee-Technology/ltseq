//! Aggregation operations for LTSeqTable
//!
//! Fully native DataFusion `df.aggregate()` path (issue #91): the plan stays
//! lazy — no collect, no MemTable, no SQL string round-trip. Aggregates that
//! SQL would express as scalar-over-aggregate (top_k, skew) are planned in
//! two stages: hidden aggregate parts in the Aggregate node, combined by a
//! post-aggregation projection.

use crate::error::{validation_error, LtseqError};
use crate::transpiler::{min_max, narrow_decimals, Resolver};
use crate::types::{arg, dict_to_py_expr, Arg, PyExpr};
use crate::LTSeqTable;
use datafusion::arrow::datatypes::{DataType, Schema as ArrowSchema};
use datafusion::common::Column;
use datafusion::functions_aggregate::expr_fn as agg_fn;
use datafusion::logical_expr::{case, Expr, ExprFunctionExt, SortExpr};
use datafusion::prelude::*;
use datafusion::scalar::ScalarValue;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::sync::Arc;

/// How one requested aggregate is planned.
enum AggPlan {
    /// A single aggregate expression (aliased with the output key by the caller).
    Plain(Expr),
    /// Aggregate parts computed under hidden aliases in the Aggregate node,
    /// combined into the final value by a post-aggregation projection.
    Staged {
        parts: Vec<(String, Expr)>,
        post: Expr,
    },
}

/// A column an aggregate names, which `schema` must have
/// (`transpiler::parse_column_expr`): a missing one is `ColumnNotFound`
/// before DataFusion plans anything, as in the aggregates that lower an
/// expression (#152).
fn user_column(name: &str, schema: &ArrowSchema) -> Result<Expr, LtseqError> {
    crate::transpiler::parse_column_expr(name, schema)
}

/// Every supported aggregate maps to a native plan — there is no fallback.
///
/// `table_order` is the input's declared order (its `sort_specs`), which
/// `first` and `last` read when no order column is passed.
fn pyexpr_to_agg_plan(
    py_expr: &PyExpr,
    schema: &ArrowSchema,
    out_key: &str,
    table_order: &[SortExpr],
) -> Result<AggPlan, LtseqError> {
    let PyExpr::Call { func, on, args, .. } = py_expr else {
        return Err(validation_error!("Expected aggregate function call"));
    };

    match func.as_str() {
        // Simple aggregations on a column
        "sum" | "count" | "min" | "max" | "avg" | "mean" | "median" | "variance" | "var"
        | "stddev" | "std" => {
            let col_expr = match on.as_deref() {
                Some(PyExpr::Column(col_name)) => user_column(col_name, schema)?,
                _ if func == "count" => {
                    // count() without a specific column → count(*)
                    lit(1i64)
                }
                _ => {
                    return Err(validation_error!(
                        "Aggregate '{}' requires a column reference",
                        func
                    ))
                }
            };

            let agg_expr = match func.as_str() {
                "sum" => agg_fn::sum(col_expr),
                "count" => agg_fn::count(col_expr),
                "min" => min_max::min(col_expr),
                "max" => min_max::max(col_expr),
                "avg" | "mean" => agg_fn::avg(col_expr),
                "median" => agg_fn::median(col_expr),
                "variance" | "var" => agg_fn::var_sample(col_expr),
                "stddev" | "std" => agg_fn::stddev(col_expr),
                _ => unreachable!(),
            };
            Ok(AggPlan::Plain(agg_expr))
        }
        "percentile" => {
            let col_expr = match on.as_deref() {
                Some(PyExpr::Column(col_name)) => user_column(col_name, schema)?,
                _ => return Err(validation_error!("percentile requires a column reference")),
            };
            // The default applies only when p is absent; a supplied argument
            // that is not a number in [0, 1] is an error, never the median.
            let p = match arg(args, 0) {
                Arg::Absent => 0.5,
                Arg::Literal(value) => value.require_f64("percentile() p")?,
                Arg::Expr(_) => {
                    return Err(validation_error!("percentile() p must be a literal number"))
                }
            };
            if !(0.0..=1.0).contains(&p) {
                return Err(validation_error!(
                    "percentile() p must be between 0 and 1, got {p}"
                ));
            }
            let sort = datafusion::logical_expr::SortExpr::new(col_expr, true, false);
            Ok(AggPlan::Plain(agg_fn::approx_percentile_cont(
                sort,
                lit(p),
                None,
            )))
        }
        // Conditional aggregations
        "count_if" => {
            let predicate = args
                .first()
                .ok_or_else(|| validation_error!("count_if requires a predicate argument"))?;
            let pred_expr = crate::transpiler::pyexpr_to_datafusion(predicate.clone(), schema)?;
            // count_if(cond) → SUM(CASE WHEN cond THEN 1 ELSE 0 END)
            let case_expr = case(pred_expr)
                .when(lit(true), lit(1i64))
                .otherwise(lit(0i64))
                .map_err(|e| validation_error!("Failed to create CASE: {}", e))?;
            Ok(AggPlan::Plain(agg_fn::sum(case_expr)))
        }
        "sum_if" | "avg_if" | "min_if" | "max_if" => {
            if args.len() < 2 {
                return Err(validation_error!(
                    "{} requires predicate and column arguments",
                    func
                ));
            }
            let pred_expr = crate::transpiler::pyexpr_to_datafusion(args[0].clone(), schema)?;
            let col_expr = crate::transpiler::pyexpr_to_datafusion(args[1].clone(), schema)?;

            let (true_val, false_val) = match func.as_str() {
                // DataFusion's CASE coercion would truncate a decimal32/64
                // column to the Int64 of the 0; widened first, it is summed
                // as decimal128, as `sum` sums it (#241).
                "sum_if" => {
                    let summed = match Resolver::new(schema)
                        .map_err(LtseqError::Validation)?
                        .value_type(&col_expr)
                    {
                        Ok(value_type) => narrow_decimals::widened(col_expr, &value_type),
                        Err(_) => col_expr,
                    };
                    (summed, lit(0i64))
                }
                _ => (col_expr.clone(), lit(ScalarValue::Null)),
            };

            let case_expr = case(pred_expr)
                .when(lit(true), true_val)
                .otherwise(false_val)
                .map_err(|e| validation_error!("Failed to create CASE: {}", e))?;

            let agg_expr = match func.as_str() {
                "sum_if" => agg_fn::sum(case_expr),
                "avg_if" => agg_fn::avg(case_expr),
                "min_if" => min_max::min(case_expr),
                "max_if" => min_max::max(case_expr),
                _ => unreachable!(),
            };
            Ok(AggPlan::Plain(agg_expr))
        }
        // Statistical aggregates — native DataFusion path
        "corr" => {
            // corr(col_a, col_b) — both come from args for a standalone call
            let (col_a, col_b) = if let Some(on) = on {
                if args.is_empty() {
                    return Err(validation_error!("corr requires a second column argument"));
                }
                (
                    crate::transpiler::pyexpr_to_datafusion((**on).clone(), schema)?,
                    crate::transpiler::pyexpr_to_datafusion(args[0].clone(), schema)?,
                )
            } else {
                if args.len() < 2 {
                    return Err(validation_error!("corr requires two column arguments"));
                }
                (
                    crate::transpiler::pyexpr_to_datafusion(args[0].clone(), schema)?,
                    crate::transpiler::pyexpr_to_datafusion(args[1].clone(), schema)?,
                )
            };
            Ok(AggPlan::Plain(agg_fn::corr(col_a, col_b)))
        }
        "covar" => {
            let (col_a, col_b) = if let Some(on) = on {
                if args.is_empty() {
                    return Err(validation_error!("covar requires a second column argument"));
                }
                (
                    crate::transpiler::pyexpr_to_datafusion((**on).clone(), schema)?,
                    crate::transpiler::pyexpr_to_datafusion(args[0].clone(), schema)?,
                )
            } else {
                if args.len() < 2 {
                    return Err(validation_error!("covar requires two column arguments"));
                }
                (
                    crate::transpiler::pyexpr_to_datafusion(args[0].clone(), schema)?,
                    crate::transpiler::pyexpr_to_datafusion(args[1].clone(), schema)?,
                )
            };
            Ok(AggPlan::Plain(agg_fn::covar_samp(col_a, col_b)))
        }
        "concat_agg" => {
            // concat_agg(col, delimiter) — uses native string_agg UDAF
            let (col_expr, delim_expr) = if let Some(on) = on {
                let col = crate::transpiler::pyexpr_to_datafusion((**on).clone(), schema)?;
                let delim = if !args.is_empty() {
                    crate::transpiler::pyexpr_to_datafusion(args[0].clone(), schema)?
                } else {
                    lit(",")
                };
                (col, delim)
            } else {
                if args.is_empty() {
                    return Err(validation_error!("concat_agg requires a column argument"));
                }
                let col = crate::transpiler::pyexpr_to_datafusion(args[0].clone(), schema)?;
                let delim = if args.len() > 1 {
                    crate::transpiler::pyexpr_to_datafusion(args[1].clone(), schema)?
                } else {
                    lit(",")
                };
                (col, delim)
            };
            use datafusion::functions_aggregate::string_agg::string_agg;
            Ok(AggPlan::Plain(string_agg(col_expr, delim_expr)))
        }
        // top_k(col, k) → ordered array_agg under a hidden alias, then
        // array_slice + array_to_string in the post-aggregation projection.
        // Output format (semicolon-joined doubles, descending) matches the
        // legacy SQL expression exactly.
        "top_k" => {
            let Some(PyExpr::Column(col_name)) = on.as_deref() else {
                return Err(validation_error!("top_k requires a column reference"));
            };
            // The default applies only when k is absent; a supplied argument
            // that is not a positive integer is an error, never 10.
            let k = match arg(args, 0) {
                Arg::Absent => 10,
                Arg::Literal(value) => value.require_i64("top_k() k")?,
                Arg::Expr(_) => {
                    return Err(validation_error!("top_k() k must be a literal integer"))
                }
            };
            if k < 1 {
                return Err(validation_error!("top_k() k must be >= 1, got {k}"));
            }
            // array_slice takes an i32 end index; any k beyond it already
            // means "every value", so clamp instead of failing at collect.
            let k = k.min(i64::from(i32::MAX));

            let col_f64 = cast(user_column(col_name, schema)?, DataType::Float64);
            // ORDER BY col DESC NULLS LAST, so a NULL never takes one of the
            // k slots (#199); array_to_string drops the NULLs a slice past
            // the non-null values still reaches. An all-NULL group keeps
            // giving "".
            let sort = SortExpr::new(col_f64.clone(), false, false);
            let agg = agg_fn::array_agg(col_f64)
                .order_by(vec![sort])
                .build()
                .map_err(|e| validation_error!("Failed to build top_k array_agg: {}", e))?;

            let hidden = format!("__{}_topk_arr", out_key);
            use datafusion::functions_nested::expr_fn::{array_slice, array_to_string};
            let post = array_to_string(
                array_slice(
                    Expr::Column(Column::new_unqualified(&hidden)),
                    lit(1i64),
                    lit(k),
                    None,
                ),
                lit(";"),
            );
            Ok(AggPlan::Staged {
                parts: vec![(hidden, agg)],
                post,
            })
        }
        // First/last row value within each group, NULL included, in table
        // order. NestedTable.agg passes its in-group row number (__rn__) as
        // args[0]; group_by().agg() and LTSeq.agg() pass nothing and read the
        // input's declared order (#314), which `agg_impl` has already
        // required. "last" is first_value over the reversed order.
        "first" | "last" => {
            let Some(PyExpr::Column(col_name)) = on.as_deref() else {
                return Err(validation_error!("{} requires a column reference", func));
            };
            let col_expr = user_column(col_name, schema)?;
            let order: Vec<SortExpr> = match args.first() {
                Some(PyExpr::Column(name)) if !name.is_empty() => {
                    vec![SortExpr::new(user_column(name, schema)?, true, false)]
                }
                None if !table_order.is_empty() => table_order.to_vec(),
                None => {
                    return Err(validation_error!(
                        "{}() requires a declared row order",
                        func
                    ))
                }
                Some(_) => {
                    return Err(validation_error!(
                    "{}() takes no arguments in agg(); it reads each group's rows in table order",
                    func
                ))
                }
            };
            let order = if func == "first" {
                order
            } else {
                order.iter().map(SortExpr::reverse).collect()
            };
            Ok(AggPlan::Plain(agg_fn::first_value(col_expr, order)))
        }
        // mode keeps the legacy behavior (FIRST_VALUE ordered ascending —
        // i.e. min, not a true statistical mode). Real mode semantics are
        // deferred per issue #91 risk 3.
        "mode" => {
            let Some(PyExpr::Column(col_name)) = on.as_deref() else {
                return Err(validation_error!("mode requires a column reference"));
            };
            let col_expr = user_column(col_name, schema)?;
            let sort = SortExpr::new(col_expr.clone(), true, false);
            let agg = agg_fn::first_value(col_expr, vec![sort]);
            Ok(AggPlan::Plain(agg))
        }
        // skew via the moment formula, composed from native aggregates over
        // hidden aliases: (E[x³] - 3·E[x²]·E[x] + 2·E[x]³) / stddev_pop(x)³.
        // Values are cast to Float64 up front to avoid integer overflow.
        "skew" => {
            // Method form g.col.skew() carries the column in `on`; the
            // exported free function skew(g.col) has no `on` and passes the
            // column in args[0].
            let col_name = match on.as_deref() {
                Some(PyExpr::Column(name)) => name.clone(),
                _ => match args.first() {
                    Some(PyExpr::Column(name)) if !name.is_empty() => name.clone(),
                    _ => return Err(validation_error!("skew requires a column reference")),
                },
            };
            let x = cast(user_column(&col_name, schema)?, DataType::Float64);

            let m1_name = format!("__{}_skew_m1", out_key);
            let m2_name = format!("__{}_skew_m2", out_key);
            let m3_name = format!("__{}_skew_m3", out_key);
            let sd_name = format!("__{}_skew_sd", out_key);

            let parts = vec![
                (m1_name.clone(), agg_fn::avg(x.clone())),
                (m2_name.clone(), agg_fn::avg(x.clone() * x.clone())),
                (
                    m3_name.clone(),
                    agg_fn::avg(x.clone() * x.clone() * x.clone()),
                ),
                (sd_name.clone(), agg_fn::stddev_pop(x)),
            ];

            let m1 = Expr::Column(Column::new_unqualified(&m1_name));
            let m2 = Expr::Column(Column::new_unqualified(&m2_name));
            let m3 = Expr::Column(Column::new_unqualified(&m3_name));
            let sd = Expr::Column(Column::new_unqualified(&sd_name));

            use datafusion::functions::expr_fn::{nullif, power};
            let numerator = m3 - lit(3.0) * m2 * m1.clone() + lit(2.0) * power(m1, lit(3.0));
            let post = numerator / nullif(power(sd, lit(3.0)), lit(0.0));
            Ok(AggPlan::Staged { parts, post })
        }
        _ => Err(validation_error!("Unknown aggregate function: {}", func)),
    }
}

/// Whether `py_expr` is a `first` or `last` aggregate that reads the input's
/// row order rather than an order column passed by `NestedTable.agg`.
fn reads_table_order(py_expr: &PyExpr) -> bool {
    matches!(
        py_expr,
        PyExpr::Call { func, args, .. } if (func == "first" || func == "last") && args.is_empty()
    )
}

/// The error for a `first` or `last` aggregate over a table without a
/// declared order. Hash aggregation keeps no row order of its own, so the
/// group's first row is defined only by the order the input declares
/// (positional tier, contract §9.3).
fn table_order_required(py_expr: &PyExpr, out_key: &str) -> LtseqError {
    let func = match py_expr {
        PyExpr::Call { func, .. } => func.as_str(),
        _ => "first",
    };
    LtseqError::SortRequired(format!(
        "agg() output '{out_key}': {func}() reads each group's rows in table order, \
         and the table declares none. Call .sort(...) first, or .assume_sorted(...) \
         if the data is already ordered. For a group's smallest or largest value, \
         use .min() or .max(), which need no order."
    ))
}

/// Parse group expression into DataFusion Expr(s)
fn parse_group_exprs(
    group_expr: Option<PyExpr>,
    schema: &ArrowSchema,
) -> Result<Vec<Expr>, LtseqError> {
    let Some(py_expr) = group_expr else {
        return Ok(Vec::new());
    };

    let df_expr = crate::transpiler::pyexpr_to_named_datafusion(py_expr, schema)?;

    Ok(vec![df_expr])
}

/// Aggregate rows into a summary table with one row per group.
/// Fully lazy: builds an Aggregate (plus, when needed, a post-aggregation
/// projection) on the logical plan and returns without collecting.
pub fn agg_impl(
    table: &LTSeqTable,
    group_expr: Option<Bound<'_, PyDict>>,
    agg_dict: &Bound<'_, PyDict>,
) -> PyResult<LTSeqTable> {
    let (df, schema) = table.require_df_and_schema()?;
    // A later failure drops the expressions already parsed on a guarded stack.
    let group_expr = crate::stack::Parsed::new(
        group_expr
            .map(|dict| {
                dict_to_py_expr(&dict)
                    .map_err(|e| LtseqError::Validation(format!("Failed to parse group: {}", e)))
            })
            .transpose()?,
    );
    let mut aggs = crate::stack::Parsed::new(Vec::with_capacity(agg_dict.len()));
    for (key, value) in agg_dict.iter() {
        let key_str = key
            .extract::<String>()
            .map_err(|_| LtseqError::TypeMismatch("Agg key must be string".into()))?;

        let val_dict = value
            .cast::<PyDict>()
            .map_err(|_| LtseqError::TypeMismatch("Agg value must be dict".into()))?;

        let py_expr = dict_to_py_expr(val_dict)
            .map_err(|e| LtseqError::Validation(format!("Failed to parse: {}", e)))?;
        aggs.push((key_str, py_expr));
    }
    let (group_expr, aggs) = (group_expr.into_inner(), aggs.into_inner());
    crate::stack::planned(|| agg_parsed(table, df, schema, group_expr, aggs))
}

/// [`agg_impl`] once its expressions are deserialized.
fn agg_parsed(
    table: &LTSeqTable,
    df: &Arc<DataFrame>,
    schema: &ArrowSchema,
    group_expr: Option<PyExpr>,
    aggs: Vec<(String, PyExpr)>,
) -> Result<LTSeqTable, LtseqError> {
    // Each aggregate is resolved as an expression is, so its arguments are
    // coerced (a decimal32/64 widened for `sum` and `mean`, #241) before
    // the Aggregate stores its schema.
    let rx = Resolver::new(schema).map_err(LtseqError::Validation)?;
    let resolve = |expr: Expr| rx.resolve(expr).map_err(LtseqError::Validation);
    let table_order = crate::metadata::sort_specs_to_df_sort_exprs(&table.sort_specs);

    // Plan each requested aggregate.
    let mut agg_exprs: Vec<Expr> = Vec::new();
    // (output key, final expression over hidden columns) — empty when no
    // aggregate needs a post-aggregation projection.
    let mut staged_posts: Vec<(String, Option<Expr>)> = Vec::new();
    let mut any_staged = false;

    for (key_str, py_expr) in aggs {
        if reads_table_order(&py_expr) && table.sort_specs.is_empty() {
            return Err(table_order_required(&py_expr, &key_str));
        }

        match pyexpr_to_agg_plan(&py_expr, schema, &key_str, &table_order)? {
            AggPlan::Plain(expr) => {
                agg_exprs.push(resolve(expr)?.alias(&key_str));
                staged_posts.push((key_str, None));
            }
            AggPlan::Staged { parts, post } => {
                any_staged = true;
                for (hidden_name, part_expr) in parts {
                    agg_exprs.push(resolve(part_expr)?.alias(hidden_name));
                }
                staged_posts.push((key_str, Some(post)));
            }
        }
    }

    // Parse group expressions
    let group_exprs = parse_group_exprs(group_expr, schema)?;
    let n_group = group_exprs.len();

    // Build the lazy plan: Aggregate, then (only if needed) a projection that
    // combines hidden aggregate parts into the requested outputs.
    let agg_df = (**df)
        .clone()
        .aggregate(group_exprs, agg_exprs)
        .map_err(|e| LtseqError::Runtime(format!("Aggregate failed: {}", e)))?;

    let result_df = if any_staged {
        // Group columns come first in the Aggregate output schema.
        let group_cols: Vec<Expr> = agg_df
            .schema()
            .fields()
            .iter()
            .take(n_group)
            .map(|f| Expr::Column(Column::new_unqualified(f.name())))
            .collect();

        let mut select_exprs = group_cols;
        for (key, post) in staged_posts {
            match post {
                Some(post_expr) => select_exprs.push(post_expr.alias(&key)),
                None => select_exprs.push(Expr::Column(Column::new_unqualified(&key))),
            }
        }

        agg_df.select(select_exprs).map_err(|e| {
            LtseqError::Runtime(format!("Post-aggregation projection failed: {}", e))
        })?
    } else {
        agg_df
    };

    // Aggregation redefines row identity: no sort metadata, no fast-path token.
    Ok(LTSeqTable::from_df(
        Arc::clone(&table.session),
        result_df,
        Vec::new(),
        None,
    ))
}
