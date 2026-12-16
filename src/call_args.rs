//! Binding the arguments of window and aggregate calls (#536).
//!
//! `r.v.shift(...)` and `g.v.top_k(...)` are captured by name
//! (`ColumnExpr.__getattr__`), so Python binds nothing: the call arrives with
//! the positional and keyword arguments as written. Deserializing a call binds
//! them here, once, for every operation that takes an expression. A value
//! passed by name moves to its position, so `shift(n=2)` and `shift(2)` are one
//! expression to everything downstream, and an argument no planner would read
//! is refused instead of ignored.
//!
//! What a bound value may be (an integer, at least 1, ...) stays with the
//! planner that reads it.

use crate::error::{transpile_error, LtseqError};
use crate::types::{LiteralValue, PyExpr};
use std::collections::HashMap;

/// The arguments one window or aggregate function takes.
struct Signature {
    /// How many positional arguments.
    positional: usize,
    /// The keyword name of the first one, for a function documented with it.
    value: Option<&'static str>,
    /// The arguments read by keyword only.
    options: &'static [&'static str],
}

/// The signature of `func`, called as a method or as a free function
/// (`corr(g.a, g.b)`), or `None` for a function not bound here: a row
/// function, or a name the engine does not know, which the planner reports.
fn signature(func: &str, is_method: bool) -> Option<Signature> {
    let of = |positional, value, options| {
        Some(Signature {
            positional,
            value,
            options,
        })
    };
    // A free function takes as its first argument what a method is called on.
    let receiver = usize::from(!is_method);
    match func {
        "shift" => of(1, Some("n"), &["default", "partition_by"]),
        "diff" => of(1, Some("n"), &["partition_by"]),
        "rolling" => of(1, Some("window"), &["partition_by"]),
        "cum_sum" | "cum_min" | "cum_max" => of(0, None, &["partition_by"]),
        "percentile" => of(1, Some("p"), &[]),
        "top_k" => of(1, Some("k"), &[]),
        // Also what closes a `rolling(window)`.
        "sum" | "mean" | "avg" | "min" | "max" | "count" | "median" | "std" | "stddev" | "var"
        | "variance" | "first" | "last" => of(0, None, &[]),
        "row_number" | "rank" | "dense_rank" => of(0, None, &[]),
        // Free functions only (`takes_no_receiver`), whose keywords Python binds.
        "ntile" | "count_if" => of(1, None, &[]),
        "sum_if" | "avg_if" | "min_if" | "max_if" => of(2, None, &[]),
        "skew" => of(receiver, None, &[]),
        "corr" | "covar" | "concat_agg" => of(1 + receiver, None, &[]),
        _ => None,
    }
}

/// The correct form of a function that is never a method, or `None` for any
/// other. Its planner reads the arguments only, so what `r.a.rank()` or
/// `g.a.sum_if(cond, g.b)` is called on would be ignored.
fn takes_no_receiver(func: &str) -> Option<&'static str> {
    match func {
        "row_number" => Some("row_number()"),
        "rank" => Some("rank()"),
        "dense_rank" => Some("dense_rank()"),
        "ntile" => Some("ntile(n)"),
        "count_if" => Some("count_if(predicate)"),
        "sum_if" => Some("sum_if(predicate, column)"),
        "avg_if" => Some("avg_if(predicate, column)"),
        "min_if" => Some("min_if(predicate, column)"),
        "max_if" => Some("max_if(predicate, column)"),
        _ => None,
    }
}

/// Check a call's arguments against the signature of `func`; the error is the
/// message Python sees. `keywords` are the keyword names in call order, each
/// with its value.
///
/// Takes references, so a refused call is dropped by the caller, which knows
/// the stack a deep expression needs (`crate::stack`).
pub fn check<'a>(
    func: &str,
    is_method: bool,
    positional: usize,
    keywords: impl Iterator<Item = (&'a str, Option<&'a PyExpr>)>,
) -> Result<(), String> {
    let Some(signature) = signature(func, is_method) else {
        return Ok(());
    };
    if let (true, Some(form)) = (is_method, takes_no_receiver(func)) {
        return Err(format!(
            "{func}() is a function, not a method: what it is called on would be ignored; \
             write {form}"
        ));
    }
    if positional > signature.positional {
        let most = match signature.positional {
            0 => "no positional arguments".to_string(),
            1 => "at most 1 positional argument".to_string(),
            n => format!("at most {n} positional arguments"),
        };
        let by_name = match signature.options {
            [] => String::new(),
            options => format!("; pass {} by keyword", options.join(" and ")),
        };
        return Err(format!("{func}() takes {most}, got {positional}{by_name}"));
    }
    for (name, value) in keywords {
        if signature.value == Some(name) {
            if positional > 0 {
                return Err(format!(
                    "{func}() got multiple values for argument '{name}'"
                ));
            }
        } else if !signature.options.contains(&name) {
            return Err(unexpected_keyword(func, name, &signature));
        } else if name == "partition_by" {
            // Any other literal is one partition holding every row.
            if let Some(PyExpr::Literal(literal)) = value {
                if !matches!(literal, LiteralValue::String(_) | LiteralValue::Null) {
                    return Err(format!(
                        "{func}() partition_by must be a column name or an expression, \
                         got {literal}"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn unexpected_keyword(func: &str, name: &str, signature: &Signature) -> String {
    if func == "rolling" && name == "min_periods" {
        return "rolling() does not support min_periods; LTSeq rolling uses SQL partial-frame \
                semantics (the window start is clipped at the first row, so early rows \
                aggregate over fewer than window rows)"
            .to_string();
    }
    let known: Vec<&str> = signature
        .value
        .into_iter()
        .chain(signature.options.iter().copied())
        .collect();
    let takes = if known.is_empty() {
        "no keyword arguments".to_string()
    } else {
        known.join(", ")
    };
    format!("{func}() got an unexpected keyword argument '{name}'; it takes {takes}")
}

/// Bind the arguments of a call that [`check`] accepts: move a value passed by
/// name to its position, and drop an option given as `None`, its default.
pub fn bind(
    func: &str,
    is_method: bool,
    args: &mut Vec<PyExpr>,
    kwargs: &mut HashMap<String, PyExpr>,
) {
    let Some(signature) = signature(func, is_method) else {
        return;
    };
    if let Some(value) = signature.value.and_then(|name| kwargs.remove(name)) {
        args.insert(0, value);
    }
    kwargs.retain(|_, value| !matches!(value, PyExpr::Literal(LiteralValue::Null)));
}

/// Refuse the keywords of a function that reads none. The expression methods
/// that take keywords are Python methods, which bind them; only the catch-all
/// can bring one here, such as `r.a.gcd(r.b, where=...)`.
pub fn refuse_keywords(func: &str, kwargs: &HashMap<String, PyExpr>) -> Result<(), LtseqError> {
    match kwargs.keys().min() {
        None => Ok(()),
        Some(name) => Err(transpile_error!(
            "{func}() got an unexpected keyword argument '{name}'; it takes no keyword arguments"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn literal(value: i64) -> PyExpr {
        PyExpr::Literal(LiteralValue::Int64(value))
    }

    fn checked(func: &str, positional: usize, keywords: &[&str]) -> Result<(), String> {
        let column = PyExpr::Column("c".to_string());
        check(
            func,
            true,
            positional,
            keywords.iter().map(|name| (*name, Some(&column))),
        )
    }

    #[test]
    fn a_value_by_name_becomes_the_first_argument() {
        for (func, name) in [
            ("shift", "n"),
            ("diff", "n"),
            ("rolling", "window"),
            ("percentile", "p"),
            ("top_k", "k"),
        ] {
            assert_eq!(checked(func, 0, &[name]), Ok(()), "{func}");
            let mut args = vec![];
            let mut kwargs = HashMap::from([(name.to_string(), literal(2))]);
            bind(func, true, &mut args, &mut kwargs);
            assert_eq!(args, vec![literal(2)], "{func}");
            assert!(kwargs.is_empty(), "{func}");
            assert_eq!(
                checked(func, 1, &[name]),
                Err(format!(
                    "{func}() got multiple values for argument '{name}'"
                ))
            );
        }
    }

    #[test]
    fn an_option_given_as_none_is_its_default() {
        let mut args = vec![literal(1)];
        let null = PyExpr::Literal(LiteralValue::Null);
        let mut kwargs = HashMap::from([
            ("default".to_string(), null),
            ("partition_by".to_string(), PyExpr::Column("g".to_string())),
        ]);
        bind("shift", true, &mut args, &mut kwargs);
        assert_eq!(args, vec![literal(1)]);
        assert_eq!(kwargs.keys().collect::<Vec<_>>(), ["partition_by"]);
    }

    #[test]
    fn a_null_value_is_kept_for_the_planner_to_refuse() {
        let mut args = vec![];
        let null = PyExpr::Literal(LiteralValue::Null);
        let mut kwargs = HashMap::from([("n".to_string(), null.clone())]);
        bind("shift", true, &mut args, &mut kwargs);
        assert_eq!(args, vec![null]);
    }

    #[test]
    fn a_free_function_takes_its_receiver_as_an_argument() {
        let none = || std::iter::empty();
        assert_eq!(check("corr", false, 2, none()), Ok(()));
        assert_eq!(
            check("corr", true, 2, none()),
            Err("corr() takes at most 1 positional argument, got 2".to_string())
        );
        assert_eq!(check("skew", false, 1, none()), Ok(()));
        assert_eq!(
            check("skew", true, 1, none()),
            Err("skew() takes no positional arguments, got 1".to_string())
        );
    }

    #[test]
    fn a_function_that_is_no_method_refuses_a_receiver() {
        for (func, args) in [
            ("row_number", 0),
            ("rank", 0),
            ("dense_rank", 0),
            ("ntile", 1),
            ("count_if", 1),
            ("sum_if", 2),
            ("avg_if", 2),
            ("min_if", 2),
            ("max_if", 2),
        ] {
            assert_eq!(check(func, false, args, std::iter::empty()), Ok(()));
            let refused = checked(func, args, &[]).expect_err(func);
            assert!(refused.contains("is a function, not a method"), "{refused}");
        }
    }

    #[test]
    fn a_function_not_bound_here_is_left_to_the_planner() {
        assert_eq!(checked("mode", 1, &["dropna"]), Ok(()));
    }
}
