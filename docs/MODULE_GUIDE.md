# SeqFrame Module Guide

Related documents:

- `docs/README.md`: documentation index
- `docs/ARCHITECTURE.md`: system architecture
- `docs/MODULE_GUIDE.cn.md`: Chinese contributor guide
- `docs/DESIGN_SUMMARY.md`: design history and tradeoffs
- `docs/api.md`: API documentation entry point

## Purpose

A contributor-oriented map of the codebase, written to answer one question: if you need to change a feature, where do you start reading?

Use this together with:

- `docs/ARCHITECTURE.md` for system structure
- `docs/DESIGN_SUMMARY.md` for design history
- `docs/api.md` as the API documentation entry point

---

## Repository Map

Top-level directories with architectural significance:

- `src/`: Rust execution core
- `py-seqframe/seqframe/`: Python package and public API layer
- `py-seqframe/tests/`: capability-oriented tests
- `examples/`: user workflows and product examples
- `docs/`: API, architecture, and design documents
- `benchmarks/`: performance experiments and autoresearch tooling

---

## Start Here by Role

### If you are debugging user-facing API behavior

Start with:

- `py-seqframe/seqframe/core.py`
- the relevant mixin file in `py-seqframe/seqframe/`
- the matching test file in `py-seqframe/tests/`

### If you are debugging execution behavior or Rust errors

Start with:

- `src/lib.rs`
- the relevant file in `src/ops/`
- `src/transpiler/` if expressions are involved

### If you are debugging expression capture

Start with:

- `py-seqframe/seqframe/expr/transforms.py`
- `py-seqframe/seqframe/expr/proxy.py`
- `py-seqframe/seqframe/expr/types.py`
- `src/types.rs`
- `src/transpiler/mod.rs`

### If you are debugging sort-sensitive or window behavior

Start with:

- `py-seqframe/seqframe/transforms.py`
- `py-seqframe/seqframe/joins.py`
- `src/ops/sort.rs`
- `src/ops/window.rs`
- the sort/window tests

---

## Python Package Tour

### `py-seqframe/seqframe/__init__.py`

Public package surface. Re-exports `SeqFrame`, expression helpers, and high-level wrapper types.

### `py-seqframe/seqframe/core.py`

Main table class definition. This is where `SeqFrame` is assembled from mixins and where common metadata lives.

Important things here:

- Rust binding import and availability check
- `_from_inner()` wrapper construction
- common representation helpers
- top-level object metadata such as `_schema` and `_sort_keys`

### `py-seqframe/seqframe/io_ops.py`

Read/write and interoperability surface.

Read this when working on:

- CSV/Parquet I/O
- Arrow or pandas conversion
- constructors such as `from_dict`, `from_rows`, `from_arrow`, `from_pandas`
- streaming entrypoints

### `py-seqframe/seqframe/transforms.py`

Core transform API.

Read this when working on:

- `filter`
- `select`
- `derive`
- `sort`
- `slice`
- sort metadata propagation
- lookup-aware derive behavior

### `py-seqframe/seqframe/joins.py`

Join-facing API entrypoints.

Read this when working on:

- normal joins
- sorted joins
- join preconditions and user-facing validation
- as-of join API behavior

### `py-seqframe/seqframe/aggregation.py`

Aggregation, grouping, and partition-related API entrypoints.

Read this when working on:

- `agg`
- `group_by`
- `group_ordered`
- `group_sorted`
- `partition`

### `py-seqframe/seqframe/advanced_ops.py`

Set operations and advanced user-facing methods that do not fit basic transforms cleanly.

### `py-seqframe/seqframe/mutation_mixin.py`

Mutation helpers with copy-on-write behavior. Read this when changing methods that look mutative from the user perspective but still need to preserve SeqFrame's immutable table style.

### `py-seqframe/seqframe/lookup.py`

Lookup expression rewriting. This is the bridge that lets derive expressions trigger join-like behavior without exposing a separate user-level join step.

---

## Expression Subsystem Tour

The expression subsystem is split across several focused files.

### `py-seqframe/seqframe/expr/proxy.py`

Defines the proxy objects used to capture lambda expressions. If a lambda references a column, this file is in the path.

### `py-seqframe/seqframe/expr/base.py`

Base expression machinery and serialization behavior.

### `py-seqframe/seqframe/expr/types.py`

Concrete expression node types such as columns, calls, aliases, windows, and literals.

### `py-seqframe/seqframe/expr/accessors.py`

String and datetime accessor surface such as `.s` and `.dt`.

### `py-seqframe/seqframe/expr/transforms.py`

Core lambda-to-expression conversion. If you need to understand how `lambda r: r.a > 1` becomes a serialized tree, start here.

This file also contains the limited AST transformation used for `is None` and `is not None` inside lambdas. Python cannot overload `is`, so `_transform_lambda_for_none_checks` locates the lambda in its module's AST (each lambda on the line is compiled in the same context as the original: the same free variables, the defining module's `from __future__` features, and the same enclosing class so private names mangle identically; the result is compared with the function's code object ignoring only the nesting flag, so several lambdas on one line, f-strings, multi-line lambdas, and module-scope lambdas are unambiguous), rewrites each `x is None` / `x is not None` into a call that yields `x.is_null()` / `x.is_not_null()` for expressions and a plain identity check otherwise, and rebuilds the function on the original `__globals__` and closure cells (a `functools.partial` of a lambda is rebuilt around the rewritten lambda with the same bound arguments). The rewrite is applied by `_invoke_row_lambda`, the single entry point through which every public API that accepts `lambda r: ...` (`filter`, `derive`, `select`, `delete`, `update`, `sort`, ...) runs the lambda against a `SchemaProxy`; a new API must call it rather than build its own proxy, and must capture the user's lambda itself rather than a wrapper lambda around it. A function whose null identity check was not rewritten (source unavailable in a REPL or `exec`/`eval` string, a plain `def`, or source that no longer matches the loaded lambda) is never run: `_invoke_row_lambda` reads its bytecode and raises a `TypeError` that points at `.is_null()` / `.is_not_null()`, because the unrewritten check is a Python bool that `and`, `or`, or a conditional expression would otherwise silently fold out of the captured expression. A check is an `is` / `is not` whose source span (from the code object's position table, so no source file is needed) encloses a load of the `None` constant, or the jump the compiler emits for `x is None` used as a branch condition; an identity test between other values (`flag is marker`) next to an unrelated `None` literal is not one. The check covers the function's own code, the functions nested in it, and the functions a wrapper forwards to (`functools.partial`, `staticmethod`, `functools.lru_cache`, and any wrapper that sets `__wrapped__`, since the ones written in C have no code of their own). It also covers the helpers the function calls by name (#185): `_called_code` resolves the globals each function loads and its closure cells, follows wrappers as above, and checks every user function it reaches, then the functions those name, and so on. A name counts whatever the code does with it: a function the code only passes to another one (`apply(missing, r)`) is checked like one it calls, because the code does not say whether the receiver calls it, so it is refused even when the receiver never does. The walk runs no code of the objects it reaches by name, which a helper may name only in a branch that never runs: it tells them apart by type and reads their attributes through the wrapper types' own slot descriptors and from the class namespaces, through the descriptors `type` itself reads them with (`inspect.getattr_static` runs a metaclass's `__getattribute__`), so a lazy or context-bound proxy that a helper names (werkzeug's `LocalProxy`) is neither resolved nor able to fail the capture, and a helper behind a forwarding proxy (wrapt's `FunctionWrapper`) is not checked. The callable handed to SeqFrame and the wrappers around it are about to be called, so they are read with `isinstance` and `getattr`, which follows such a proxy. An object reached both ways, as a decorator's closure names the function it stores in `__wrapped__`, is read both ways, so the name does not turn the handed callable's wrappers into helpers that are skipped as library code or not followed through a proxy. The walk takes the routes through the fewest names first, and the error names that route. Helpers are checked but never rewritten, because a user's `def` may also be called outside SeqFrame. Functions of `seqframe`, of the standard library and of installed packages (files under `site-packages` or `dist-packages`) are skipped: they test Python values with `is None` routinely (`seqframe.log(x, base=None)`), and checking them would refuse ordinary lambdas. A helper reached other than by name is not checked, and its `r.x is None` still runs as a Python bool: one called through an attribute (`helpers.missing(r)`, `self.check(r)`), or one a helper receives as a default value or as an argument a `functools.partial` binds, without reached code naming it. Nor are the methods of a class the function names checked. Without source the check cannot tell a column from a Python value, so it rejects an `is None` test on a Python value in such a function, and in any helper, too; a helper can test an optional argument against a sentinel object instead.

Two-table condition lambdas (the `on=` of `join`, `semi_join`, `anti_join`, `asof_join` and `link`) go through `_invoke_condition_lambda` instead, which builds one `SchemaProxy` per table. It rewrites nothing: a null test selects rows rather than pairing them, so a condition that compares a value with `None` by identity (the same bytecode check as above) raises a `TypeError` that points to `filter` with `.is_null()` / `.is_not_null()`. It has the row-lambda check's reach and limits: it checks the helpers the condition calls by name, so with `def nonnull(x): return x is not None`, `lambda l, r: nonnull(r.x) and (l.id == r.id)` raises naming `nonnull` (#185), but not a helper called through an attribute; and it cannot tell a column from a Python value, so it rejects an `is None` test on a closure value too. These two helpers are the only code that constructs a `SchemaProxy`, and `test_join_condition_none_check.py` checks that.

---

## Grouping and Nested Table Tour

### `py-seqframe/seqframe/grouping/nested_table.py`

This is the main implementation of `NestedTable`.

Read it when working on:

- `group_ordered` behavior
- `group_sorted` behavior
- group-level `filter` or `derive`
- flattening grouped results
- internal grouping metadata semantics

### `py-seqframe/seqframe/grouping/proxies/`

Group-proxy logic for expressions that operate at the grouped context level.

Read this if group filters or group derives are failing to translate correctly.

---

## Linking Tour

### `py-seqframe/seqframe/linking.py`

Implements `LinkedTable`, the lazy relationship abstraction.

Read this when working on:

- `link()` behavior
- lazy vs materialized join boundaries
- linked-column access
- chained linking behavior
- alias and prefixed-column semantics

If the bug involves linked tables suddenly turning into flat tables or schema mismatches after linking, this file is likely relevant.

---

## Partitioning Tour

### `py-seqframe/seqframe/partitioning.py`

Implements partitioned views; each partition is a lazy filter on its key's values.

Read this when working on:

- `partition()` output types
- callable partition constraints
- partition lookup behavior

---

## Rust Core Tour

### `src/lib.rs`

The Rust module boundary exposed to Python.

Read this when you need to understand:

- what methods Python can call directly
- how `SeqFrameTable` is constructed and returned
- where Rust execution starts

Do not assume the logic lives here. Most interesting work is delegated elsewhere.

### `src/engine.rs`

Session and runtime configuration.

Read this when investigating:

- DataFusion configuration
- Tokio runtime setup
- execution-context defaults

### `src/cursor.rs`

Streaming support for lazy scan APIs.

### `src/types.rs`

Expression deserialization into `PyExpr`.

### `src/error.rs`

Internal error types and Python exception mapping.

---

## `src/ops/` Tour

This directory is the real execution surface of the Rust core.

### `src/ops/basic.rs`

Basic optimized operations such as targeted search helpers.

### `src/ops/derive.rs`

Standard derive flow and dispatch into window-aware logic when needed.

### `src/ops/window.rs`

Window function execution, including native and fallback handling.

### `src/ops/sort.rs`

Sorting and sorted-metadata handling, including `assume_sorted`-style behavior.

### `src/ops/grouping.rs`

Ordered grouping machinery and group metadata generation.

### `src/ops/join.rs`

Join execution and schema conflict handling for right-side columns.

### `src/ops/asof_join.rs`

Specialized as-of join implementation. Read this before changing time-nearest matching behavior.

### `src/ops/aggregation.rs`

Aggregations and grouped execution logic.

### `src/ops/set_ops.rs`

Union, intersect, diff, and related set-style operations.

### `src/ops/pattern_match.rs`

Sequence matching and funnel-style logic.

### `src/ops/linear_scan.rs`

Single-pass sequence scanning logic. Important for sorted/ordered optimizations.

### `src/ops/parallel_scan.rs`

Parallel and Parquet-aware fast paths.

### `src/ops/pivot.rs`

Pivot support.

### `src/ops/mutation.rs`

Rust-side mutation helpers.

### `src/ops/io.rs`

CSV/Parquet/Arrow I/O helpers.

### `src/ops/common.rs`

Shared helpers used across multiple operations. If two execution paths seem to rely on the same schema or temp-table logic, look here.

---

## `src/transpiler/` Tour

### `src/transpiler/mod.rs`

Primary `PyExpr` to DataFusion `Expr` transpiler.

### `src/transpiler/window_native.rs`

Native DataFusion window expression generation.

### `src/transpiler/resolve.rs`

The type oracle. Applies DataFusion's analyzer coercion to an expression up front, so every type the transpiler asks about is the type the expression executes as, and folds column-free constants with DataFusion's simplifier.

### `src/transpiler/literal_policy.rs`, `literals.rs`, `exact.rs`

How a Python literal is read next to the value it meets (`literal_policy.rs`: the complete list of readings that differ from DataFusion's coercion), where that reading is put in comparisons, `is_in`, `if_else`/`coalesce`/`fill_null` and `shift` defaults (`literals.rs`), and the exact casts and range placement both rely on (`exact.rs`).

### `src/transpiler/floor_div.rs`

Floor division (`//`) with Python's semantics, shared by DataFusion plans and the search_pattern evaluator.

Constant folding and boolean identities are left to DataFusion's own simplifier; there is no PyExpr-level optimizer.

---

## Where to Start for Common Changes

### Add a new simple expression function

Read in this order:

1. `py-seqframe/seqframe/expr/types.py`
2. `py-seqframe/seqframe/expr/base.py`
3. `src/types.rs`
4. `src/transpiler/mod.rs`
5. relevant tests in `py-seqframe/tests/test_expr*.py`

### Change `derive()` behavior

Read in this order:

1. `py-seqframe/seqframe/transforms.py`
2. `py-seqframe/seqframe/lookup.py` if lookups may be involved
3. `src/ops/derive.rs`
4. `src/ops/window.rs` if window expressions are involved
5. `py-seqframe/tests/test_derive.py`

### Change sort or window semantics

Read in this order:

1. `py-seqframe/seqframe/transforms.py`
2. `src/ops/sort.rs`
3. `src/ops/window.rs`
4. `py-seqframe/tests/test_sort_tracking.py`
5. `py-seqframe/tests/test_window_partition_by.py`
6. `py-seqframe/tests/test_ranking.py`

### Change linking behavior

Read in this order:

1. `py-seqframe/seqframe/linking.py`
2. `src/ops/join.rs`
3. `docs/LINKING_GUIDE.md`
4. `py-seqframe/tests/test_linking_*.py`

### Change ordered grouping behavior

Read in this order:

1. `py-seqframe/seqframe/grouping/nested_table.py`
2. grouping proxies in `py-seqframe/seqframe/grouping/proxies/`
3. `src/ops/grouping.rs`
4. `py-seqframe/tests/test_group_ordered.py`
5. `py-seqframe/tests/test_group_sorted.py`

### Change I/O behavior

Read in this order:

1. `py-seqframe/seqframe/io_ops.py`
2. `src/lib.rs` read/write methods
3. `src/ops/io.rs`
4. `py-seqframe/tests/test_csv_io.py` and `test_parquet_io.py`

---

## Test Suite as a Navigation Tool

The tests are a good entrypoint into the codebase, because they are organized by product capability.

Useful categories:

- `test_expr*.py`: expression capture and optimization
- `test_derive.py`, `test_relational_ops.py`: core transforms
- `test_sort_tracking.py`, `test_shift_default.py`, `test_window_partition_by.py`: order-sensitive logic
- `test_group_*.py`, `test_nested_*.py`: grouping model
- `test_join*.py`, `test_asof_join.py`, `test_semi_anti_joins.py`: join family
- `test_linking_*.py`, `test_lookup.py`, `test_pointer_syntax.py`: linking model
- `test_partition*.py`: partitioning
- `test_no_materialization_rule.py`: architecture guardrail

When in doubt, find the most specific relevant test first, then trace into implementation.

---

## Build and Verification Commands

Common commands from `AGENTS.md`:

```bash
maturin develop
pytest py-seqframe/tests/ -v
cargo check
cargo test
```

For focused work, prefer running the narrowest relevant test file first.

---

## Contributor Heuristics

When making changes, keep these repository-specific rules in mind:

- preserve lazy execution unless the API is explicitly terminal
- do not break sort metadata propagation casually
- avoid introducing Python-side materialization inside table-returning APIs
- do not bypass the Rust-owned schema/sort metadata (Rust is the single source of truth; Python `_schema` is only a cache, issue #93)
- prefer small, local changes in the relevant module rather than cross-cutting refactors

These are worth more than memorizing every file.
