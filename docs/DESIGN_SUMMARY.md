# SeqFrame Design Summary

Related documents:

- `docs/README.md`: documentation index
- `docs/ARCHITECTURE.md`: full architecture walkthrough
- `docs/MODULE_GUIDE.md`: contributor codebase tour
- `docs/USER_MODEL.md`: user-facing design model
- `docs/api.md`: API documentation entry point
- `docs/LINKING_GUIDE.md`: focused linking guide
- `docs/DESIGN_SUMMARY.cn.md`: Chinese design summary

**Last Updated**: May 20, 2026  
**Status**: Current Architecture Summary and Design Archive

## Overview

SeqFrame is a hybrid Python-Rust library for sequence-oriented data processing. It combines a Pythonic lambda-based DSL with a Rust/DataFusion execution engine and treats row order as part of the query model rather than as display-only metadata.

The design rests on lazy evaluation, explicit ordering guarantees, fluent Python ergonomics, and Rust-side execution for performance and consistency.

This document has two jobs: summarize the current architecture, and archive the implementation decisions and lessons behind it.

For deeper reading:

- `docs/ARCHITECTURE.md`: full architecture walkthrough
- `docs/MODULE_GUIDE.md`: contributor codebase tour
- `docs/USER_MODEL.md`: user-facing design model
- `docs/api.md`: API documentation entry point
- `docs/LINKING_GUIDE.md`: focused linking guide

---

## Table of Contents

1. [Current Architecture](#1-current-architecture)
2. [Expression System](#2-expression-system)
3. [Ordered Semantics](#3-ordered-semantics)
4. [Linking, Joining, and Grouping](#4-linking-joining-and-grouping)
5. [Execution Strategy](#5-execution-strategy)
6. [Testing and Performance](#6-testing-and-performance)
7. [Design Lessons](#7-design-lessons)
8. [Historical Notes](#8-historical-notes)

---

## 1. Current Architecture

### 1.1 Hybrid Python-Rust Design

SeqFrame is split into two primary layers.

- **Python layer** in `py-seqframe/seqframe/`: public API, mixin organization, lambda capture, and high-level wrapper objects; schema and sort metadata are read from the Rust kernel (issue #93)
- **Rust layer** in `src/`: PyO3 extension module, lazy DataFusion plan handling, expression transpilation, terminal execution, and specialized sequence implementations

In current code, the main user-facing Python object is `SeqFrame`, and the main Rust execution object is `SeqFrameTable`.

### 1.2 Lazy Evaluation Model

Most operations return a new lazy query object instead of executing immediately.

Common lazy operations include:

- `filter()`
- `select()`
- `derive()`
- `sort()`
- `slice()`
- `join()`
- `group_ordered()`

Execution happens at terminal boundaries such as:

- `show()`
- `count()`
- `collect()`
- `to_arrow()`
- `to_pandas()`
- file writes

This allows DataFusion to optimize logical plans and lets SeqFrame preserve a consistent query-first model.

### 1.3 Python API Composition

`SeqFrame` is built through mixin composition rather than a single oversized class.

Key Python modules include:

- `core.py`
- `io_ops.py`
- `transforms.py`
- `joins.py`
- `aggregation.py`
- `advanced_ops.py`
- `mutation_mixin.py`

The public surface stays broad, and responsibilities stay reasonably separated.

### 1.4 Rust Execution Shell + Modular Ops

Rust exposes `SeqFrameTable` through a single `#[pymethods]` block in `src/lib.rs`, then delegates most real work to `src/ops/*` helper modules.

Two reasons for that pattern: PyO3 favors a centralized method exposure surface, and the implementation stays maintainable only if execution logic is split by capability.

Representative Rust modules:

- `src/ops/derive.rs`
- `src/ops/window.rs`
- `src/ops/grouping.rs`
- `src/ops/join.rs`
- `src/ops/asof_join.rs`
- `src/ops/parallel_scan.rs`

### 1.5 Core Metadata Model

Two metadata concerns are central to the architecture, and for both the Rust kernel is the single source of truth (issue #93):

- schema: Rust owns the Arrow schema; Python's `_schema` is a lazy per-instance cache
- sort order: Rust owns `sort_specs`; Python's `_sort_keys` is an uncached FFI read

The schema rule keeps user-visible validation aligned with execution state without a hand-maintained mirror. The sort rule makes ordered operations explicit and safe.

---

## 2. Expression System

### 2.1 Lambda DSL via SchemaProxy

Python lambdas are used as a declarative DSL.

Example:

```python
t.filter(lambda r: r.age > 18)
```

`r` is a `SchemaProxy`, not a real row object. Attribute access and operators build expression nodes instead of evaluating row values in Python.

### 2.2 Serialization Boundary

Captured expressions are serialized into dictionaries before crossing into Rust.

Examples:

```python
{"type": "Column", "name": "age"}
{"type": "Literal", "dtype": "Int64", "value": 18}
{"type": "Literal", "dtype": "Decimal128", "value": 150, "precision": 3, "scale": 2}
{"type": "Literal", "dtype": "Timestamp", "value": 1000000500, "unit": "ns", "tz": None}
```

On the Rust side, these become `PyExpr` values in `src/types.rs`.

Literals are typed on both sides of the boundary (#145). `LiteralExpr` encodes a value when the lambda is captured, so an unsupported value raises inside the lambda. The wire contract is one table, `py-seqframe/tests/fixtures/literal_protocol.json`, which drives the encoder tests and, through the real decoder, the decoder tests. `types.rs` checks each payload's fields against it and builds `LiteralValue`, the only mapping to DataFusion's `ScalarValue`. Consumers read literal arguments through `arg()` and `require_*`, which separate "absent" from "wrong", so a wrong argument cannot fall back to a default.

Expression types come from DataFusion's own coercion (#225). `src/transpiler/resolve.rs` coerces each lowered expression the way DataFusion's analyzer will, so a CASE or a `coalesce` has the type it executes as, and nothing else in the transpiler computes a common type; `test_type_authority_rule.py` checks that. The literal rules then read a literal against the type of the value it meets (`literal_policy.rs`) and, where DataFusion's coercion of the pair would cast the column or round the literal, compare it with the column's own values instead (`literals.rs`, `exact.rs`).

### 2.3 Transpilation Paths

After deserialization, expressions may follow one of several paths:

- native DataFusion expression generation
- native window expression generation

Key files:

- `src/transpiler/mod.rs`
- `src/transpiler/window_native.rs`
- `src/transpiler/resolve.rs` (expression types) and `src/transpiler/literals.rs` (literal placement)

### 2.4 Practical Boundaries

SeqFrame's expression system is deliberately constrained. It handles Pythonic column expressions well, and it does not try to execute arbitrary Python logic row by row. That tradeoff keeps expressions serializable and Rust-executable.

---

## 3. Ordered Semantics

### 3.1 Explicit Sort Requirement

Sequence-dependent operations require an explicit order.

- `shift()`
- `diff()`
- `rolling()`
- many ranking/window workflows

If sort order is unknown, SeqFrame prefers to raise instead of guessing.

### 3.2 Sort Metadata Preservation

Some operations preserve sort metadata because they keep row order meaningful, including many filters, derives, and slices.

Other operations may invalidate sort metadata, including operations that reorder rows or produce structurally new tables.

Propagation is part of the core semantics, not an optimization detail.

### 3.3 Sorted Fast Paths

Sort metadata also enables optimized execution paths for specific workloads, especially on sorted Parquet inputs and sequence scans.

---

## 4. Linking, Joining, and Grouping

### 4.1 Prefix-Aliased LinkedTable

`link()` returns a `LinkedTable`, a deferred prefix-aliased equi-join rather than an immediately joined flat table.

Every transform builds the lazy join plan and returns a plain `SeqFrame`, so its rows follow the join (unmatched rows and one-to-many fan-out included); the plan stays lazy until a terminal operation. This is a lazy join, not a pointer/take structure.

### 4.2 Join Column Conflict Strategy

Join execution has to handle duplicate or conflicting right-side column names. SeqFrame's join implementation renames right-side columns aggressively before joining, then aliases them back into the user-visible schema shape. Correctness and predictability both depend on it.

### 4.3 Grouped Sequential Context

`group_ordered()` and `group_sorted()` return `NestedTable`, not a collapsed aggregate result. These workflows preserve grouped row context through internal columns such as:

- `__group_id__`
- `__group_count__`
- `__rn__`

Group-aware filtering, deriving, and first/last analysis then work without flattening the grouped structure first.

### 4.4 Partitioning

`partition()` exposes grouped access patterns while staying as close to the lazy/query path as possible. Callable partitioning is restricted to expressions the engine can still capture and execute.

---

## 5. Execution Strategy

### 5.1 DataFusion-First

The preferred path is to keep work as native DataFusion logical plans and expressions.

### 5.2 SQL Fallback (retired)

Historically, some grouped or window-heavy transformations used generated SQL and temporary tables (`src/transpiler/sql_gen.rs`, since removed) as the most practical implementation route. That path has been removed: SQL round-trips were a materialization sink, and `test_no_materialization_rule.py` guards against reintroducing them. The Rust core no longer uses SQL: the last use, an internal method that parsed a SQL WHERE clause against an empty table, was removed in #348.

### 5.3 Specialized Rust Paths

SeqFrame also contains specialized implementations for ordered workloads where generic planning is not the best fit.

Examples include:

- direct sequence scans
- parallel scans
- pattern matching
- as-of join binary search logic

### 5.4 No-Materialization Rule

Any API that returns `SeqFrame`, `NestedTable`, `LinkedTable`, or `PartitionedTable` should stay on the lazy Rust/DataFusion path whenever possible. Materialization is reserved for explicit export or terminal APIs.

Tests enforce this one; it defines much of the architecture.

---

## 6. Testing and Performance

### 6.1 Capability-Oriented Tests

The test suite in `py-seqframe/tests/` is organized primarily by behavior and capability rather than by source file.

Major categories include:

- expressions
- transforms
- sort tracking and windows
- grouping and nested tables
- joins and as-of joins
- linking and link-prefix syntax
- partitioning and set operations
- architecture guardrails such as no accidental materialization

### 6.2 Benchmarks as Architecture Feedback

Benchmarks check whether architectural choices hold up under realistic ordered workloads. They locate materialization bottlenecks and decide when a specialized native implementation is worth its cost.

---

## 7. Design Lessons

### 7.1 Order Must Be Explicit

Making ordered semantics implicit led to confusing results and fragile APIs. Requiring explicit sort state has been a net improvement.

### 7.2 Schema Synchronization Is Critical

The original combination of Python-side schema tracking and Rust-side Arrow schema tracking improved ergonomics, but it required strict synchronization after joins and materialization boundaries, and it proved fragile in practice. That lesson led to issue #93: the Rust kernel is now the single source of truth for schema and sort metadata, with Python keeping only a lazy per-instance cache.

### 7.3 DataFusion Is Strong, but Not Sufficient for Everything

DataFusion handles most of SeqFrame's execution needs well. Sequence-specific workloads still justify dedicated logic in some paths.

### 7.4 Materialization Is the Main Architectural Cost Center

The performance problems that matter are rarely in low-level compute kernels. They come from collect/register/re-query patterns around complex operations.

---

## 8. Historical Notes

An earlier version of this document was the project's single comprehensive design archive. That role is still useful, but current architecture, contributor orientation, and user mental model now live in dedicated companion documents.

When updating this file in the future:

- keep the high-level architecture summary current
- preserve important design lessons and rationale
- move deep implementation walkthroughs into `docs/ARCHITECTURE.md` or targeted guides where appropriate
