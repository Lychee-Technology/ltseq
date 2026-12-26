# SeqFrame Architecture

Related documents:

- `docs/README.md`: documentation index
- `docs/ARCHITECTURE.cn.md`: Chinese architecture document
- `docs/MODULE_GUIDE.md`: contributor-oriented codebase tour
- `docs/USER_MODEL.md`: user-facing design philosophy and working model
- `docs/DESIGN_SUMMARY.md`: design archive and decision history
- `docs/api.md`: API documentation entry point

## Overview

SeqFrame is a sequence-oriented data processing library with a Python user surface and a Rust execution core. Traditional dataframe systems treat tables as unordered sets; SeqFrame treats row order as part of the data model. That one choice shapes the API, the metadata model, the execution strategy, and the tests.

At a high level:

- Python defines the public API and captures user expressions.
- Rust owns query planning and execution.
- DataFusion and Arrow provide the execution substrate.
- Tests and benchmarks protect both behavior and architectural invariants.

---

## Design Goals

SeqFrame is designed around five goals:

1. Preserve ordered semantics as a first-class concept.
2. Keep the Python API fluent and expressive.
3. Execute lazily so DataFusion can optimize plans.
4. Avoid accidental materialization in table-returning APIs.
5. Allow specialized fast paths where generic query planning is not enough.

Most of the structure in the repository follows from these.

---

## Layered Architecture

The system is best understood as four layers.

### 1. User API Layer

Users interact with Python objects such as:

- `SeqFrame`
- `NestedTable`
- `LinkedTable`
- `PartitionedTable`

This layer provides chaining, lambda-based expressions, and type-directed semantics.

### 2. Python Orchestration Layer

The Python package in `py-seqframe/seqframe/` is intentionally thin. Its responsibilities are:

- organize the public API through mixins
- read schema and sort metadata from the Rust kernel, which owns them (see Schema Management); Python caches the schema and keeps no sort state of its own
- capture lambdas into serializable expression trees
- choose which high-level object type to return
- bridge to Rust bindings for execution

This layer should avoid doing heavy data processing itself.

### 3. Rust Execution Layer

The Rust crate in `src/` exposes `SeqFrameTable` through PyO3. It is responsible for:

- constructing and transforming lazy DataFusion plans
- converting serialized expressions into DataFusion expressions
- tracking sort metadata needed for sequence semantics
- executing terminal actions such as collect, count, display, and export
- providing specialized implementations for sequence-heavy operations

### 4. Validation and Performance Layer

The repository treats tests and benchmarks as architectural components rather than project hygiene.

- `py-seqframe/tests/` validates capability behavior and invariants
- `benchmarks/` measures performance on representative ordered workloads
- `docs/BENCHMARK_AUTORESEARCH.md` documents the benchmark review workflow

---

## Major Runtime Objects

### `SeqFrame`

Defined in `py-seqframe/seqframe/core.py`, `SeqFrame` is the main user-visible table object. It wraps a Rust `SeqFrameTable` instance in `_inner`, which holds the table's schema and declared order. On the Python side it keeps:

- `_schema`, a lazily fetched cache of the Rust schema
- `_sort_keys`, an uncached read of the Rust declared order, not stored state
- `_name`, the table name lookups use

It composes behavior through mixins instead of a single large class.

### `SeqFrameTable`

Defined in `src/lib.rs`, `SeqFrameTable` is the Rust kernel object exposed through PyO3. It owns:

- `SessionContext`
- an optional lazy `DataFrame`
- an optional Arrow schema
- `sort_specs` (declared row order)
- an optional source Parquet path for sorted-scan optimization

It is the authoritative execution object behind most Python operations.

### `NestedTable`

Defined in `py-seqframe/seqframe/grouping/nested_table.py`, `NestedTable` represents grouped sequential context rather than a flattened aggregated result. It is used for operations where group identity and within-group order both matter.

### `LinkedTable`

Defined in `py-seqframe/seqframe/linking.py`, `LinkedTable` models a deferred, prefix-aliased equi-join between two tables. Every transform builds the lazy join plan and returns a plain `SeqFrame`; the plan stays lazy until a terminal operation.

### `PartitionedTable`

Defined in `py-seqframe/seqframe/partitioning.py`, partitioned table abstractions expose grouped access patterns while preserving the project-wide lazy/query-first design where possible.

---

## Python Package Structure

The Python package uses mixin composition to organize the top-level API.

- `core.py`: main `SeqFrame` class and common helpers
- `io_ops.py`: loading, exporting, constructors, Arrow/pandas bridges
- `transforms.py`: filter/select/derive/sort/distinct/slice and related transforms
- `joins.py`: joins, sorted joins, as-of join entrypoints
- `aggregation.py`: aggregations, grouping entrypoints, partitioning entrypoints
- `advanced_ops.py`: advanced operations and set operations
- `mutation_mixin.py`: copy-on-write mutation helpers
- `lookup.py`: lookup expression rewriting for derive-time joins

This organization keeps the public API broad while avoiding a monolithic implementation file.

---

## Rust Package Structure

The Rust crate follows a deliberate split:

- `src/lib.rs`: PyO3 entrypoint, `SeqFrameTable`, thin Python-facing methods
- `src/engine.rs`: runtime and `SessionContext` creation
- `src/cursor.rs`: streaming cursor support
- `src/types.rs`: `PyExpr` and expression deserialization
- `src/error.rs`: internal error model and Python error conversion
- `src/transpiler/`: expression conversion and optimization
- `src/ops/`: operation implementations grouped by capability

The most important structural pattern is that `lib.rs` remains a thin shell, while `src/ops/*` holds the real execution logic.

---

## PyO3 Boundary Design

Rust exposes the Python extension module through a single `#[pymodule]` in `src/lib.rs`. `SeqFrameTable` uses one `#[pymethods]` block and delegates most behavior to helpers in `src/ops/*`.

This is both a PyO3 constraint and a maintainability choice:

- Python-facing signatures stay centralized
- implementation details remain modular
- operation logic can evolve without turning `lib.rs` into a multi-thousand-line execution file

The Python side generally calls methods on `_inner`, receives a new Rust table object back, then wraps it in a new `SeqFrame` through `_from_inner()`.

Entry points that execute or do I/O (collect, `execute_stream`, file scans and writes, the rayon Parquet paths, the cursor's per-batch pull) release the GIL for that work through `src/gil.rs::detached`. The layering is fixed: Python objects are parsed under the GIL, the execution half of the op is pure Rust returning `SeqFrameError`, and the `PyErr` is built only after the GIL is re-acquired. Plan-only transforms never call `block_on`. See [ADR 0016](adr/0016-gil-release-execution-boundary.md).

Data crosses the boundary as shared Arrow buffers over the Arrow C Data Interface (`src/arrow_ffi.rs`, via `arrow-pyarrow`), never as IPC bytes: `from_arrow` imports any object with `__arrow_c_stream__`, `to_arrow` hands collected batches to pyarrow as a `RecordBatchReader`, the cursor yields `pyarrow.RecordBatch` objects, and `SeqFrame.__arrow_c_stream__` exports a lazily executed stream so `pa.table(t)`, polars and duckdb can read a table directly. See [ADR 0017](adr/0017-arrow-c-data-interface-boundary.md).

---

## Expression Pipeline

The lambda capture pipeline is one of the pieces that defines the architecture.

### Python side

Users write expressions such as:

```python
t.filter(lambda r: r.age > 18)
```

The lambda is executed against a `SchemaProxy`, not against real row values. Proxy attribute access and operator overloads produce expression nodes. Those nodes serialize into dictionaries.

Key files:

- `py-seqframe/seqframe/expr/proxy.py`
- `py-seqframe/seqframe/expr/base.py`
- `py-seqframe/seqframe/expr/types.py`
- `py-seqframe/seqframe/expr/transforms.py`

### Rust side

The serialized dictionary is converted into `PyExpr` in `src/types.rs`, then transpiled via one of two paths:

- native DataFusion `Expr`
- native window expression construction

Key files:

- `src/transpiler/mod.rs`
- `src/transpiler/window_native.rs`
- `src/transpiler/resolve.rs` (expression types) and `src/transpiler/literals.rs` (literal placement)

Python owns the expressive syntax, Rust owns the execution semantics. That split runs through the whole architecture.

---

## Lazy Execution Model

Most SeqFrame operations are lazy plan transformations. A new table object usually means:

- reuse the same session
- wrap a new DataFusion plan
- preserve or update schema metadata
- preserve or invalidate sort metadata depending on the operation

Terminal methods trigger execution, including:

- `show()`
- `count()`
- `to_arrow()` / `__arrow_c_stream__()`
- `to_pandas()`
- `collect()`
- file writes

The project relies on DataFusion for plan optimization and execution, but preserves the ability to bypass generic execution for targeted sequence operations.

---

## Sort Metadata and Ordered Semantics

Order is not inferred implicitly. SeqFrame tracks sort state explicitly, with the Rust kernel as the single source of truth (issue #93): Rust owns the declared sort order (`sort_specs`), and Python's `_sort_keys` is an FFI read of `get_sort_keys()` rather than separately-maintained state.

This metadata enables:

- validation for sequence operators
- validation for merge-style sorted joins
- sort-preserving behavior across safe transforms
- the order rows come back in: terminals, writers and positional operations require the declared order at the plan's root (`SeqFrameTable::ordered_df`, #311)
- sorted Parquet optimizations and direct scan fast paths

The rule: ordered operators require known order. If order is unknown, SeqFrame fails rather than silently producing misleading results.

---

## No-Materialization Rule

Table-returning query APIs should remain on the lazy Rust/DataFusion path and must not quietly materialize through pandas, Arrow round-trips, or row-by-row Python logic. Materialization is reserved for explicit export or terminal APIs.

The rule exists for performance predictability and for semantic consistency across `SeqFrame`, `NestedTable`, `LinkedTable`, and `PartitionedTable`. Dedicated tests enforce it, so it is not left to convention.

---

## Multi-Path Execution Strategy

SeqFrame is not a pure wrapper around DataFusion. It uses several execution strategies depending on the problem.

### DataFusion-first path

The default path is to express work as native DataFusion plans and expressions.

### SQL parser helper (the retired SQL fallback path)

A generated-SQL fallback path (`src/transpiler/sql_gen.rs` plus temporary tables) existed historically as a compatibility layer and has been removed: SQL round-trips (`collect → MemTable → session.sql() → collect`) were a materialization sink, and `test_no_materialization_rule.py` now guards against reintroducing the pattern. The Rust core no longer uses SQL: the last remnant, an internal method that parsed a SQL WHERE clause against an empty table, was removed in #348 once no library code called it.

### Specialized sequence path

Certain sequence-heavy operations use dedicated Rust code paths, especially when sorted Parquet data allows direct scanning or when custom algorithms outperform generic planning.

Examples include:

- linear scans
- parallel scans
- as-of join binary search logic
- pattern matching/funnel-style operations

---

## Grouping, Linking, and Partitioning

### Grouping

`group_ordered()` and `group_sorted()` return `NestedTable`, not an eagerly aggregated flat table. Internally, grouped workflows rely on extra columns such as `__group_id__`, `__group_count__`, and `__rn__` to preserve group identity and row position. No column name is reserved (contract §6.4), so those are the names only when the table has no columns of them: `group_id` takes the first free name of each kind (`ops::common::free_names`) and returns the names it chose, which Python passes to every operation that reads them (#346). The other operations that add working columns to a plan (`distinct`, `rvs`, `step`, the group filter) name them the same way. The grouping columns also avoid the output names of a group `derive()` or `agg()` and every column a group expression reads, so a reference to a missing column stays missing. A window function is computed under a free name before the projection that aliases it (`ops::common::select_windowed`), since DataFusion would otherwise name its column after its expression text.

### Linking

`link()` returns `LinkedTable`, a deferred prefix-aliased equi-join. Every transform (`select`/`filter`/`derive`/`sort`/`slice`/`distinct`) runs on the joined plan and returns a regular `SeqFrame`. There is no source-only shortcut, so unmatched rows and one-to-many fan-out are reflected. Chained `link()` layers on the previous join's real plan.

### Partitioning

`partition()` exposes logical partition access. The implementation accepts only column keys, and each partition is a lazy filter on its key's values rather than arbitrary Python execution, so the system can stay on the query path.

---

## Schema Management

The Rust kernel is the single source of truth for schema and sort metadata (issue #93).

- Rust owns the authoritative Arrow schema and declared sort order (`sort_specs`), tied to the current query plan.
- Python's `_schema` is a lazily-fetched per-instance cache of `get_schema_dict()`; `_sort_keys` is an uncached FFI read of `get_sort_keys()`.
- The user-facing `schema` and `python_schema` properties are two views over the same fetched data.

An earlier design maintained a hand-written Python-side `_schema` mirror alongside the Rust schema. It required re-synchronization at every boundary where plans change shape and proved fragile (stale columns after `select`, "Unknown" placeholder types, diverging sort keys after renames); `test_schema_source_of_truth.py` exists to prevent that dual tracking from coming back.

---

## Testing Strategy

Tests are organized by capability rather than by implementation file. That is an architectural choice.

The test suite covers:

- core I/O and constructors
- expression DSL behavior and optimization
- transform behavior
- window and ranking semantics
- grouping and nested-table behavior
- join, linking, and as-of join semantics
- partitioning and set operations
- integration flows
- explicit architectural invariants such as no accidental materialization

The suite doubles as a map of product capabilities and a guardrail for future refactors.

---

## Benchmarks and Performance Research

The `benchmarks/` directory carries an explicit product claim: SeqFrame's value depends on performance as much as on semantics.

Benchmarks help answer:

- where DataFusion is already sufficient
- where materialization costs dominate
- where specialized Rust implementations are worthwhile
- whether architectural changes improve real workloads

The autoresearch benchmark workflow makes performance investigation repeatable.

---

## Typical End-to-End Flow

A typical request moves through the system like this:

1. User calls a Python API such as `filter`, `derive`, or `group_ordered`.
2. Python validates lightweight metadata and captures any lambda expressions.
3. Python sends serialized expressions into Rust via `_inner`.
4. Rust transforms the underlying lazy DataFusion plan or specialized query state.
5. Rust returns a new `SeqFrameTable` or related object state.
6. Python wraps that result in the correct high-level object; schema/sort metadata is read from the Rust kernel on demand.
7. Execution only occurs when the user calls a terminal operation.

---

## Architectural Risks and Pressure Points

The main long-term pressure points are:

- not bypassing the Rust-owned schema/sort metadata (Rust is the single source of truth; Python only caches)
- preserving sort metadata correctly across many operations
- preventing SQL round-trip patterns from being reintroduced as accidental materialization sinks
- maintaining consistency between lazy linked/grouped abstractions and flat table APIs
- deciding when specialized execution is justified over DataFusion-native plans

Those are the areas to inspect most carefully when changing core behavior.

---

## Recommended Reading Order

For new developers:

1. `docs/USER_MODEL.md`
2. `docs/ARCHITECTURE.md`
3. `docs/MODULE_GUIDE.md`
4. `docs/DESIGN_SUMMARY.md`
5. `docs/api.md`

For contributors working directly in code:

1. `docs/ARCHITECTURE.md`
2. `docs/MODULE_GUIDE.md`
3. the relevant `py-seqframe/tests/` files for the capability being changed
