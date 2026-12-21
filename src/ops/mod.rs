//! Table operations module
//!
//! This module organizes all table operations into logical submodules:
//! - **common**: Shared utilities (RAII guards, SQL builders, schema helpers)
//! - **basic**: search_first operation
//! - **derive**: Column derivation coordination
//! - **explain**: Pipeline diagnostics (`_explain_pipeline`)
//! - **window**: Window functions for derived columns
//! - **io**: File I/O operations (CSV writing, etc.)
//! - **sort**: Sort operations
//! - **tail**: `tail(n)`, a plan that reads its input once
//! - **copy_rows**: Rows of an array copied without what NULLs above them hide
//! - **in_place**: An array's values hashed and compared without a copy
//! - **grouping**: Consecutive group identification, first/last row selection
//! - **join**: Cross-table join operations
//! - **lookup**: The join of `lookup()`, which checks the target's key
//! - **asof_join**: Time-series as-of join operations
//! - **aggregation**: SQL GROUP BY and filtering
//! - **pivot**: Long-to-wide table transformation
//! - **advanced**: Re-exports for backward compatibility
//!
//! # Architecture: Helper Function Delegation Pattern
//!
//! This module exists to work around a PyO3 constraint: only ONE `#[pymethods]` impl
//! block is allowed per struct. Since LTSeqTable needs 14 methods exposed to Python,
//! we use a **Logical Modularization** approach:
//!
//! 1. **LTSeqTable definition & #[pymethods]**: In lib.rs
//!    - Struct definition for Python compatibility
//!    - Single `#[pymethods]` impl block with method stubs
//!    - Each method delegates to an ops/ helper function (1-3 lines)
//!
//! 2. **Operation implementations**: Extracted to ops/ submodules
//!    - All actual logic in pub helper functions (e.g., `derive_impl()`)
//!    - Organized by operation category
//!    - Pure Rust functions that don't depend on PyO3
//!
//! # Design Benefits
//!
//! - **Modularity**: Each ops/ module is a cohesive unit of functionality
//! - **Maintainability**: Clear separation between delegation and implementation
//! - **Testability**: Helper functions can be unit tested without PyO3 overhead
//! - **Extensibility**: Easy to add new operations or refactor existing ones
//! - **Single Source of Truth**: Each operation logic lives in exactly one place

// Common utilities (imported first for use by other modules)
pub(crate) mod common;

// Core modules
pub(crate) mod basic;
pub(crate) mod derive;
pub(crate) mod explain;
pub(crate) mod group_window;
pub(crate) mod io;
pub(crate) mod linear_scan;
pub(crate) mod parallel_scan;
pub(crate) mod pattern_match;
pub(crate) mod set_ops;
pub(crate) mod window;

// Split from advanced.rs (Phase 3 refactoring)
pub(crate) mod aggregation;
pub(crate) mod asof_join;
pub(crate) mod copy_rows;
pub(crate) mod grouping;
pub(crate) mod in_place;
pub(crate) mod join;
pub(crate) mod lookup;
pub(crate) mod mutation;
pub(crate) mod pivot;
pub(crate) mod sort;
pub(crate) mod tail;
