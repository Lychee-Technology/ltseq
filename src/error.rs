//! Error types for SeqFrame operations and PyExpr transpilation
//!
//! Provides two error types:
//! - [`PyExprError`]: Expression parsing errors (used in `types.rs` for dict → PyExpr)
//! - [`SeqFrameError`]: Operational errors for table operations, I/O, and transpilation
//!
//! Both implement `From<...> for PyErr` for automatic conversion in `#[pymethods]`.

use datafusion::error::DataFusionError;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyAnyMethods, PyType};
use pyo3::{exceptions, Bound, Py, PyErr, Python};
use std::error::Error as StdError;
use std::fmt;

/// Cached handle to the `seqframe.exceptions` module (looked up once, cached for the process lifetime).
/// `None` means the import failed — e.g. `seqframe_core` used standalone before the
/// Python package is importable — in which case callers fall back to builtins.
static SEQFRAME_EXCEPTIONS: PyOnceLock<Option<Py<pyo3::types::PyModule>>> = PyOnceLock::new();

/// Fetch a custom exception class from `seqframe.exceptions` by name, if importable.
fn seqframe_exc<'py>(py: Python<'py>, name: &str) -> Option<Bound<'py, PyType>> {
    let module = SEQFRAME_EXCEPTIONS
        .get_or_init(py, || {
            py.import("seqframe.exceptions").map(|m| m.unbind()).ok()
        })
        .as_ref()?;
    module
        .bind(py)
        .getattr(name)
        .ok()
        .and_then(|obj| obj.cast_into::<PyType>().ok())
}

/// Raise `message` as the custom exception `name`, or fall back to `Fallback`
/// (a builtin) when the Python package is not importable. The fallback is
/// behaviorally invisible because every custom class also subclasses its
/// builtin counterpart.
fn raise_custom<Fallback>(name: &str, message: String) -> PyErr
where
    Fallback: pyo3::PyTypeInfo,
{
    Python::attach(|py| match seqframe_exc(py, name) {
        Some(exc_type) => PyErr::from_type(exc_type, message),
        None => PyErr::new::<Fallback, _>(message),
    })
}

// ---------------------------------------------------------------------------
// PyExprError — Expression parsing (types.rs)
// ---------------------------------------------------------------------------

/// Error type for PyExpr deserialization from Python dicts.
#[derive(Debug)]
pub enum PyExprError {
    MissingField(String),
    InvalidType(String),
    UnknownVariant(String),
    /// A Literal payload that does not match the wire contract. Python's
    /// encoder never produces one, so reaching this means a SeqFrame bug or a
    /// hand-built payload, not a user typo.
    InvalidLiteral(String),
    /// An expression deeper than the limit given (`crate::stack`).
    TooDeep(usize),
    /// A call whose arguments its function does not take (`crate::call_args`).
    Arguments(String),
}

impl fmt::Display for PyExprError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PyExprError::MissingField(field) => write!(f, "Missing field: {}", field),
            PyExprError::InvalidType(msg) => write!(f, "Invalid type: {}", msg),
            PyExprError::UnknownVariant(var) => write!(f, "Unknown expression type: {}", var),
            PyExprError::InvalidLiteral(msg) => write!(f, "Malformed literal payload: {}", msg),
            PyExprError::TooDeep(limit) => write!(
                f,
                "Expression is nested more than {limit} levels deep, the most SeqFrame plans; \
                 build it from shallower parts (for example, a balanced tree of `|` \
                 rather than a chain)"
            ),
            PyExprError::Arguments(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for PyExprError {}

impl From<PyExprError> for PyErr {
    fn from(err: PyExprError) -> Self {
        PyErr::new::<exceptions::PyValueError, _>(err.to_string())
    }
}

// ---------------------------------------------------------------------------
// SeqFrameError — Operational errors
// ---------------------------------------------------------------------------

/// Unified error type for all SeqFrame table operations.
///
/// Each variant raises one Python exception class (`From<SeqFrameError> for
/// PyErr` below):
/// - `ColumnNotFound`, `SortRequired`, `SchemaMismatch` → the
///   `seqframe.exceptions` class of that name, each a `ValueError`
/// - `Validation`, `Transpile`, `Io`, `Context` → `ValueError`
/// - `TypeMismatch` → `TypeError`
/// - `NoData`, `NoSchema`, `Runtime` → `RuntimeError`
///
/// A failure is classed by the variant that carries it, never by its
/// message. Expression lowering reports a column it cannot find as
/// `ColumnNotFound`, a literal argument that `LiteralValue::require_*`
/// rejects as `Validation`, and every other refusal as `Transpile`,
/// whichever operation lowers the expression. Those checks reject a literal
/// of the wrong kind (`shift("1")` in `derive`, `dt.add(days="1")`) and one
/// of the right kind they cannot represent: `require_i64` takes an integral
/// `Decimal` that fits in `Int64`, so `shift(Decimal("1"))` is admitted and
/// `shift(Decimal("1.5"))` and `shift(Decimal("9223372036854775808"))` are
/// `Validation`. A refusal met before that check is `Transpile` even when
/// the check would also reject the argument: `filter`
/// and `select` lower rows, which refuse a window such as `shift("1")`
/// before reading its offset. These categories are lowering's; a planner
/// validating an aggregate's argument may return `Validation` for a value of
/// the right kind (`top_k(0)`). An I/O failure is `Io`
/// (`SeqFrameError::io`) and a failed execution is `Context`
/// (`SeqFrameError::collect`, `with_context`), so a
/// reader, a writer and a terminal raise one class for the same kind of
/// failure. These are the classes SeqFrame raises today; the v0.5 contract
/// (§20.1) gives I/O and execution failures classes of their own, which is
/// M15 (#266).
///
/// `Io` and `Context` keep the error they wrap, reachable through
/// `std::error::Error::source()`.
#[derive(Debug)]
pub enum SeqFrameError {
    /// The table was never loaded from a data source (`SeqFrameTable::unloaded`).
    /// An empty result is a zero-row table, never this error.
    NoData,

    /// Table has no schema available.
    NoSchema,

    /// Column not found in the table schema.
    ColumnNotFound(String),

    /// Operation requires sorted input but the table is unsorted.
    SortRequired(String),

    /// Two tables have incompatible schemas for the operation.
    SchemaMismatch(String),

    /// Validation error — invalid arguments, missing parameters, etc.
    Validation(String),

    /// Expression transpilation error.
    Transpile(String),

    /// Type mismatch error.
    TypeMismatch(String),

    /// Runtime error with context message wrapping a source error.
    Runtime(String),

    /// Opening, reading, creating or writing a file failed. Built by
    /// `SeqFrameError::io`, which keeps the underlying error as `source`.
    Io {
        message: String,
        source: Box<dyn StdError + Send + Sync>,
    },

    /// Context error: wraps a source error with additional context.
    /// Used for preserving error chains; a failed execution is one
    /// (`SeqFrameError::collect`).
    Context {
        message: String,
        source: Box<dyn StdError + Send + Sync>,
    },
}

impl fmt::Display for SeqFrameError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SeqFrameError::NoData => write!(
                f,
                "No data loaded: this table was never loaded from a data source \
                 (create it with read_csv(), read_parquet(), from_arrow() or from_pandas())"
            ),
            SeqFrameError::NoSchema => write!(f, "Schema not available"),
            SeqFrameError::ColumnNotFound(col) => write!(f, "Column '{}' not found in schema", col),
            SeqFrameError::SortRequired(msg) => write!(f, "{}", msg),
            SeqFrameError::SchemaMismatch(msg) => write!(f, "{}", msg),
            SeqFrameError::Validation(msg) => write!(f, "{}", msg),
            SeqFrameError::Transpile(msg) => write!(f, "Transpilation error: {}", msg),
            SeqFrameError::TypeMismatch(msg) => write!(f, "Type error: {}", msg),
            SeqFrameError::Runtime(msg) => write!(f, "{}", msg),
            SeqFrameError::Io { message, source } | SeqFrameError::Context { message, source } => {
                write!(f, "{}: {}", message, reported(source.as_ref()))
            }
        }
    }
}

/// What DataFusion 56's Parquet reader adds when a filter pushed into the
/// scan fails (`row_filter.rs`): the filter's error, under this context,
/// boxed in an Arrow and then a Parquet error.
const PUSHED_FILTER_CONTEXT: &str = "Error evaluating filter predicate";

/// The error a message shows for `source`: `source` itself, except that a
/// filter the Parquet reader evaluates shows the error the filter raised
/// (B3 of the DataFusion 56 spike, #296). The reader wraps it twice
/// (`Parquet error: External: External error: Error evaluating filter
/// predicate caused by ...`), so the same failing expression read different
/// messages in `filter` over Parquet and in `derive`. `source` stays the
/// whole chain.
fn reported<'a>(source: &'a (dyn StdError + Send + Sync + 'static)) -> &'a dyn fmt::Display {
    let mut next: Option<&(dyn StdError + 'static)> = Some(source);
    while let Some(error) = next {
        let datafusion = error.downcast_ref::<DataFusionError>().or_else(|| {
            error
                .downcast_ref::<std::sync::Arc<DataFusionError>>()
                .map(|shared| shared.as_ref())
        });
        if let Some(DataFusionError::Context(context, raised)) = datafusion {
            if context == PUSHED_FILTER_CONTEXT {
                return raised.as_ref();
            }
        }
        next = error.source();
    }
    source
}

impl StdError for SeqFrameError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            SeqFrameError::Io { source, .. } | SeqFrameError::Context { source, .. } => {
                Some(source.as_ref())
            }
            _ => None,
        }
    }
}

impl From<SeqFrameError> for PyErr {
    fn from(err: SeqFrameError) -> Self {
        match &err {
            // Custom exception hierarchy (seqframe.exceptions), falling back to the
            // builtin each class subclasses when the package is not importable.
            SeqFrameError::ColumnNotFound(_) => {
                raise_custom::<exceptions::PyValueError>("ColumnNotFoundError", err.to_string())
            }
            SeqFrameError::SortRequired(_) => {
                raise_custom::<exceptions::PyValueError>("SortRequiredError", err.to_string())
            }
            SeqFrameError::SchemaMismatch(_) => {
                raise_custom::<exceptions::PyValueError>("SchemaMismatchError", err.to_string())
            }
            // Map to PyValueError. `Io` and `Context` are listed apart from
            // the argument errors because M15 (#266) moves them to classes
            // of their own.
            SeqFrameError::Validation(_) | SeqFrameError::Transpile(_) => {
                PyErr::new::<exceptions::PyValueError, _>(err.to_string())
            }
            SeqFrameError::Io { .. } | SeqFrameError::Context { .. } => {
                PyErr::new::<exceptions::PyValueError, _>(err.to_string())
            }
            // Map to PyTypeError
            SeqFrameError::TypeMismatch(_) => {
                PyErr::new::<exceptions::PyTypeError, _>(err.to_string())
            }
            // Map to PyRuntimeError
            SeqFrameError::NoData | SeqFrameError::NoSchema | SeqFrameError::Runtime(_) => {
                PyErr::new::<exceptions::PyRuntimeError, _>(err.to_string())
            }
        }
    }
}

/// `SeqFrameError::Transpile` with a `format!` message:
/// `transpile_error!("{func} requires an argument")`.
macro_rules! transpile_error {
    ($($arg:tt)*) => {
        $crate::error::SeqFrameError::Transpile(format!($($arg)*))
    };
}
pub(crate) use transpile_error;

/// `SeqFrameError::Validation` with a `format!` message.
macro_rules! validation_error {
    ($($arg:tt)*) => {
        $crate::error::SeqFrameError::Validation(format!($($arg)*))
    };
}
pub(crate) use validation_error;

// ---------------------------------------------------------------------------
// Convenience constructors for common error patterns
// ---------------------------------------------------------------------------

impl SeqFrameError {
    /// Create a context error by wrapping any source error with context.
    ///
    /// This preserves the error chain for debugging via `std::error::Error::source()`.
    ///
    /// Usage: `SeqFrameError::with_context("Failed to collect", err)`
    pub fn with_context(context: &str, source: impl StdError + Send + Sync + 'static) -> Self {
        SeqFrameError::Context {
            message: context.to_string(),
            source: Box::new(source),
        }
    }

    /// Create a runtime error by formatting a Display-able source error with context.
    ///
    /// Unlike `with_context`, this does NOT preserve the error chain.
    /// Use when you only need the error message, not the source.
    ///
    /// Usage: `SeqFrameError::runtime("Failed to collect: {}", err)`
    pub fn runtime(context: &str, source: impl fmt::Display) -> Self {
        SeqFrameError::Runtime(format!("{}: {}", context, source))
    }

    /// Create an I/O error by wrapping a source error with context.
    ///
    /// Preserves the error chain.
    pub fn io(context: &str, source: impl StdError + Send + Sync + 'static) -> Self {
        SeqFrameError::Io {
            message: format!("I/O error ({})", context),
            source: Box::new(source),
        }
    }

    /// Create a collect/execution error from a DataFusion error.
    ///
    /// Preserves the error chain.
    pub fn collect(source: impl StdError + Send + Sync + 'static) -> Self {
        SeqFrameError::Context {
            message: "Failed to collect results".to_string(),
            source: Box::new(source),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A filter the Parquet reader evaluates reports the error the filter
    /// raised, as `derive` reports it, not the reader's wrapping (#296, B3).
    #[test]
    fn a_pushed_parquet_filter_reports_the_error_it_raised() {
        use datafusion::arrow::error::ArrowError;
        use datafusion::parquet::errors::ParquetError;
        let raised = || {
            DataFusionError::ArrowError(
                Box::new(ArrowError::CastError(
                    "Can't cast value 1 to type Int32".into(),
                )),
                None,
            )
        };
        let wrapped = DataFusionError::ParquetError(Box::new(ParquetError::External(Box::new(
            ArrowError::ExternalError(Box::new(raised().context(PUSHED_FILTER_CONTEXT))),
        ))));
        let shown = SeqFrameError::collect(wrapped).to_string();
        assert_eq!(shown, SeqFrameError::collect(raised()).to_string());
        assert_eq!(
            shown,
            "Failed to collect results: Arrow error: Cast error: Can't cast value 1 to type Int32"
        );
        // Any other chain is shown whole, and the source keeps the wrapping.
        let other = raised().context("Some other context");
        let expected = format!("Failed to collect results: {other}");
        let error = SeqFrameError::collect(other);
        assert_eq!(error.to_string(), expected);
        assert!(error.source().is_some());
    }

    /// `io()` builds the variant its name says, which decides the Python
    /// class (#152): it used to build a generic `Context`, so an I/O failure
    /// raised one class or another depending on the constructor its site
    /// happened to use.
    #[test]
    fn io_and_collect_build_their_own_variant_and_keep_the_source() {
        let io = SeqFrameError::io(
            "Failed to create file 'x'",
            std::io::Error::from(std::io::ErrorKind::NotFound),
        );
        assert!(matches!(io, SeqFrameError::Io { .. }), "{io:?}");
        assert!(io.source().is_some());
        assert!(
            io.to_string()
                .starts_with("I/O error (Failed to create file 'x'): "),
            "{io}"
        );

        let collect =
            SeqFrameError::collect(datafusion::error::DataFusionError::Execution("boom".into()));
        assert!(
            matches!(collect, SeqFrameError::Context { .. }),
            "{collect:?}"
        );
        assert!(collect.source().is_some());
        assert!(
            collect
                .to_string()
                .starts_with("Failed to collect results: "),
            "{collect}"
        );
    }
}
