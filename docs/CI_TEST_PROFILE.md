# Profile of the expensive regression tests

Issue #437 (CI-04 of EPIC #433) asked where the time of the slowest test
files goes, and for it to be cut without reducing what they cover:
the same orderings, partition and batch layouts, seeds, repetitions and
depth and stack limits. This page records what was measured, what changed,
and what was left for the owner because it would change coverage or the
build.

In short: almost all of the time is spent in the Rust engine, in
plan-and-execute calls the tests need. Little of it is test overhead that
could be removed. The one change made, splitting two monolithic tests into
cases, leaves their serial time as it was and splits up the two longest
tests of the suite, which put a floor under any parallel run (#436). The
largest saving measured, 4.4 times on these files, comes from compiling
the dependencies with optimization. That is a build and coverage decision
for the owner, and it is not adopted.

## How it was measured

On an Intel i7-8700K with 8 CPUs visible, Linux 7.0, Python 3.13.18, a
debug build of the extension as CI builds it (#435), at commit `e8752aa`,
on an otherwise idle machine (a 22 s profile overlapped the run once):

    pytest py-ltseq/tests/test_declared_order.py py-ltseq/tests/test_offset_slice.py \
        py-ltseq/tests/test_expression_depth.py py-ltseq/tests/literal_grid \
        py-ltseq/tests/test_window_order_claims.py \
        -q -rs --durations=0 -p no:cacheprovider --junitxml=…

The issue names these six: `test_declared_order.py`, `test_offset_slice.py`,
`test_expression_depth.py`, `literal_grid/test_literal_grid.py`,
`literal_grid/test_kernel_parity.py` and `test_window_order_claims.py`. The
run covers the rest of `literal_grid/` too. Each configuration ran once,
so the figures carry one run's noise. Profiles were taken with `cProfile`
around single tests. Planning was timed apart from execution with
`explain_plan()`, which builds the logical and physical plans and runs
nothing.

## Where the time goes

The six files took 50.7 min serially (3,749 passed, 36 skipped), about
two thirds of the suite's 73–75 min (#436):

| File | Serial (s) | Cases | Largest test (s, cases) |
| --- | --- | --- | --- |
| `test_declared_order.py` | 955.0 | 2,153 | `…_in_order_at_scale` 417.5 (154) |
| `test_offset_slice.py` | 885.8 | 310 | `…_of_ties_and_nulls` 159.3 (54) |
| `test_expression_depth.py` | 430.4 | 29 | `test_operations_on_a_deep_plan_on_a_small_thread` 293.9 (1) |
| `literal_grid/test_literal_grid.py` | 292.9 | 420 | `test_gate_no_regression_no_undecided` 209.6 (32) |
| `literal_grid/test_kernel_parity.py` | 236.2 | 3 | `test_fast_count_matches_materialized_count` 236.2 (3) |
| `test_window_order_claims.py` | 223.8 | 505 | `test_sort_by_window_sorts` 179.5 (60) |

`literal_grid/` holds 788 cases in all, including `test_contract.py` (11.0 s)
and `test_grid_oracle.py` (5.0 s).

**The engine, not the test code.** In every profile the time is in the
extension's methods:

- `test_kernel_parity.py`, two columns of one table: 21.5 of 22.3 s in
  `to_arrow_reader`, `count`, `group_ordered_count`, `group_id` and
  `first_row`. Capturing the predicates and the rest of the test's Python
  took under 1 s.
- `test_declared_order.py`'s at-scale cases of the Quickstart pipeline (14
  cases, 35.1 s): 30.8 s in `to_arrow_reader`, `write_csv`,
  `write_parquet`, `materialize`, `show`, `count` and `__arrow_c_stream__`.
  Each of those is a consumer the test exists to check (#321's ordering
  acceptance), so none of the calls is redundant.

**Planning or execution depends on the size of the input.** On 100 rows,
planning is nearly the whole cost: the Quickstart pipeline plans in 21 ms and
plans and runs in 18 ms (median of 5), and a computed derive takes 9 ms
either way. On 40,000 rows execution dominates: 21 ms of planning against
155 ms in all, and 9 ms against 75 ms. One `test_kernel_parity.py` cell takes
56 ms for its materialized reference and 12 ms for the fast count. Most of
the suite's cases run on 100 rows or fewer, so most of their time is
DataFusion planning in a debug build.

**One operation is planned in cubic time.** In
`test_operations_on_a_deep_plan_on_a_small_thread`, `align` on a table
holding a 500-level expression took 105–107 s per base: 212 of the test's
294 s. All of it is planning, and it grows about as the cube of the depth:

| Depth | `explain_plan()` (s) | `align(...).to_arrow()` (s) | The derive alone, `to_arrow()` (s) |
| --- | --- | --- | --- |
| 100 | 1.77 | 0.92 | 0.10 |
| 200 | 13.54 | 7.01 | 0.40 |
| 300 | 45.28 | 23.04 | 0.88 |
| 500 | 208.65 | 106.04 | 2.54 |

`align` sorts by its position column above a projection that holds the
deep column. This looks like the DataFusion 56 regression already filed as
[apache/datafusion#27763](https://github.com/apache/datafusion/issues/27763)
(`benchmarks/datafusion56-stable/UPSTREAM_DRAFT.md`), for which `distinct`
in the same test runs at 100 levels (`DISTINCT_DEEP`). That report covers a
sort or grouping *by* the deep column. Whether `align`'s sort by another
column takes the same code path was not checked, so this is not reported
upstream as a separate finding.

## What the audit found

- **Fixtures built in every case.** `engine_layout` and `data_layout` build
  each case's tables inside the test, because a table keeps the engine
  layout in effect when it was built (#274). They cannot be shared across
  cases. `input_rows(n)` and the pandas references are rebuilt in every
  case, but cost about 20 ms in a 2.4 s at-scale case, under 1%.
- **Immutable inputs already reused.** `test_literal_grid.py` computes each
  context's live grid once (`live`, cached) and builds its table once
  (`grid.table()`). Its 32 gate cases take 6.5 s each because they are the
  first to compute their context's grid, which the other tests then reuse.
- **Hidden loops.** Two tests ran a large grid inside one case:
  `test_kernel_parity.py` 4,480 cells in three cases, and the deep-plan test
  24 checks in one subprocess. Both are split now (below). The other loops
  are coverage: `test_offset_slice.py` counts three slices twenty times
  because the linear scan lost rows in 20–60% of runs (#339).
  `test_window_order_claims.py` collects the table once per sort direction;
  collecting it once for both would save about one execution in nine of
  `test_sort_by_window_sorts` (about 20 s). That is one cross-check
  execution fewer, so it was left as it is.
- **Context isolation.** No case depends on state left by another. The
  deep-plan checks now run in four subprocesses instead of one, so a crash
  names its case.

## What changed

Two tests were split into cases. The cells, the checks, the depths, the
thread sizes, the timeouts and the order within each case are unchanged:

| Test | Cases | Serial (s) | Longest case (s) |
| --- | --- | --- | --- |
| `test_kernel_parity.py::test_fast_count_matches_materialized_count`, before | 3 (by table) | 236.2 | 110.8 |
| after | 28 (by table and column) | 236.0 | 13.2 |
| `test_expression_depth.py::test_operations_on_a_deep_plan_on_a_small_thread`, before | 1 | 293.9 | 293.9 |
| after | 4 (`align` and the other operations, by base) | 293.2 | 107.0 |

A serial run, which is what CI runs today, takes as long as before. A
parallel run no longer has to wait 294 s (and up to 594 s beside three
other workers, #436) for one test on one worker. That floor is now one
`align` case, about 107 s.

The deep-plan test was also tried as 24 cases, one per check. Its longest
case was still an `align` (111 s), and the serial time grew to 347.6 s,
since every subprocess builds its 500-level tables again. Four cases keep
that floor at no serial cost.

The case IDs of both tests change, for example
`test_fast_count_matches_materialized_count[nulls-]` becomes `[nulls-i32]`,
`[nulls-i64]` and so on. A comparison of JUnit reports across this change
by node ID (`tools/xdist_bench.py compare`, `tools/ci_baseline.py`) sees the
old IDs removed and the new ones added. `test_every_pinned_cell_is_in_a_case`
keeps a pinned `KNOWN` cell from falling outside every case, which the old
per-table loop reported as fixed.

## For the owner: what was not changed

Both of these would save more than the split, but each reduces what a test
covers or changes the build, which #437 leaves to the owner.

**Compile the dependencies with optimization.** With
`--config 'profile.dev.package."*".opt-level=2'`, the crates other than
`ltseq_core` are optimized, while `ltseq_core` stays unoptimized and debug
assertions and overflow checks stay on everywhere. The six files then ran
in 692.6 s instead of 3,040.2 s: 4.4 times as fast, 3.1 to 5.3 times per
file. The longest case became 29 s (an `align`). Every outcome was the same,
apart from two `test_contract.py` failures, which came from running a copy
of the tests that lacked the repository's `docs/`. The costs:

- A cold build took 10 min 09 s instead of 2 min 03 s. CI's cargo cache
  would usually hold the built dependencies, so the cost lands on a cold
  cache, and `cargo test`, which builds the same profile, pays it too.
- Optimized code uses smaller stack frames. The small-thread tests of
  `test_expression_depth.py` were calibrated on a debug build: DEEP (500)
  levels crashed a 256 KiB thread there before #335, and a release build
  needs more. With DataFusion's and arrow's recursion optimized, those
  tests would catch a regression only at a greater depth, so they would
  need recalibrating (`LTSEQ_DEPTH_TEST_LEVELS`) to keep their strength.
  That is the depth and stack acceptance #437 asks to preserve.
- `tools/check_extension_build.py` and #435's debug build would need
  revisiting. The extension would still be built in the `dev` profile, in
  `target/debug`.

Whether the speed-up holds for the rest of the suite was not measured:
these six files spend more of their time in the engine than most.

**Run `align` at `DISTINCT_DEEP`.** That would cut about 210 s from a serial
run and make the deep-plan test's longest case under 45 s. But the check
exists because operations on a deep plan crashed a 256 KiB thread at DEEP
levels (R1-F1 of #335's review), and `align` would then be checked at 100
levels only. The fix belongs upstream: once apache/datafusion#27763 is fixed
(if it covers this path), `distinct` returns to DEEP and `align` gets
faster without a change here.

## Limitations

- One machine, one run per configuration, Python 3.13 only. Nothing was
  measured on macOS, on GitHub's runners or on 3.14.
- The full suite was not run again. After the change, the two changed
  files passed whole on the debug build (`test_kernel_parity.py` 29 cases,
  `test_expression_depth.py` 32, its four deep-plan cases in a run of their
  own), and the six files ran once more on the build with optimized
  dependencies.
- The parallel effect is inferred from the longest case, not measured as
  a wall time under pytest-xdist.
