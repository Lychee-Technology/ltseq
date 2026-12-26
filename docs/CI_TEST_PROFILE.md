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
cases, does not make the slow files faster. Serially their time is
unchanged. Under pytest-xdist it cut a run of the two changed files by
about 15%, but a run of all six files took the same time before and after,
within one run's noise ("Measured in parallel", below). What the split does
change is that neither test can hold one worker for six minutes any more.
The largest saving measured, 4.4 times on these files at the same commit,
comes from compiling the dependencies with optimization. That was a build
and coverage decision for the owner, not adopted here; #472 adopted it
later ("Adopted in #472", below). So the profile and the audit are
complete, but this change saves no time in a run of the suite.

## How it was measured

Two revisions were measured:

- **Before:** `e8752aae56448f6529614f8d8f41459e4dccea1b` (`e8752aa`), the
  base of this change.
- **After:** `758b89e8d57bfe3b231f04304429cd76bd7e08e1` (`758b89e`), the
  commit with the two split tests.

`git diff e8752aa 758b89e` touches only `docs/` and the two test files, so
the two revisions build the same extension. One debug build of it, made
with `maturin develop` as CI builds it (#435), served every debug run
below. `tools/check_extension_build.py` confirmed that the tests imported
it, and the SHA-256 of `target/debug/libseqframe_core.so` begins
`d000d0df1ce8394c`. The engine profiles below therefore hold for both
revisions. The runs with optimized dependencies used a build of their own
from the same sources ("For the owner", below).

The serial baseline and the profiles were taken at `e8752aa` on an Intel
i7-8700K with 8 CPUs visible, Linux 7.0 and Python 3.13.18, on an otherwise
idle machine (a 22 s profile overlapped the run once):

    pytest py-seqframe/tests/test_declared_order.py py-seqframe/tests/test_offset_slice.py \
        py-seqframe/tests/test_expression_depth.py py-seqframe/tests/literal_grid \
        py-seqframe/tests/test_window_order_claims.py \
        -q -rs --durations=0 -p no:cacheprovider --junitxml=…

The issue names these six: `test_declared_order.py`, `test_offset_slice.py`,
`test_expression_depth.py`, `literal_grid/test_literal_grid.py`,
`literal_grid/test_kernel_parity.py` and `test_window_order_claims.py`. The
run covers the rest of `literal_grid/` too. Each configuration ran once,
so the figures carry one run's noise. Profiles were taken with `cProfile`
around single tests. Planning was timed apart from execution with
`explain_plan()`, which builds the logical and physical plans and runs
nothing.

Every after-change run below was taken at `758b89e` on the same machine
with a clean worktree, under `tools/xdist_bench.py run`, which records each
run's commit:

- the two changed files serially, each file in a run of its own ("What
  changed");
- the parallel runs, at `e8752aa` and at `758b89e` ("Measured in
  parallel");
- the six files on the build with optimized dependencies, serially and in
  parallel ("For the owner").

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
thread sizes, the timeouts and the order within each case are unchanged.
Before is the serial baseline at `e8752aa`; after is a serial run of each
changed file at `758b89e`:

| Test | Cases | Serial (s) | Longest case (s) |
| --- | --- | --- | --- |
| `test_kernel_parity.py::test_fast_count_matches_materialized_count`, before | 3 (by table) | 236.2 | 110.8 |
| after | 28 (by table and column) | 249.6 | 15.4 |
| `test_expression_depth.py::test_operations_on_a_deep_plan_on_a_small_thread`, before | 1 | 293.9 | 293.9 |
| after | 4 (`align` and the other operations, by base) | 300.2 | 110.2 |

Serially, which is how CI runs today, the split saves nothing. The after
figures are 6% and 2% higher. With one run each, that cannot be told apart
from the noise between the two sessions. An earlier version of this page
gave 236.0 s and 293.2 s for after, from runs that no commit identifies;
the figures above replace them.

The deep-plan test was also tried as 24 cases, one per check, in a variant
that was never committed. Its longest case was still an `align` (111 s), and
the serial time grew to 347.6 s, since every subprocess builds its
500-level tables again.

The case IDs of both tests change, for example
`test_fast_count_matches_materialized_count[nulls-]` becomes `[nulls-i32]`,
`[nulls-i64]` and so on. A comparison of JUnit reports across this change
by node ID (`tools/xdist_bench.py compare`, `tools/ci_baseline.py`) sees the
old IDs removed and the new ones added. `test_every_pinned_cell_is_in_a_case`
keeps a pinned `KNOWN` cell from falling outside every case, which the old
per-table loop reported as fixed.

### Measured in parallel

Both revisions ran with the same debug build and the same command,
one run after another on an otherwise idle machine, each pinned with
`taskset` to logical CPUs 3, 4, 9 and 10. Those are two physical cores and
their hyperthreads, the set #436 used for Python 3.13:

    taskset -c 3,4,9,10 python tools/xdist_bench.py run --out … --label … -- \
        python -m pytest FILES -q -rs --durations=30 -p no:cacheprovider \
        --basetemp=… -n 4 --dist worksteal

The two changed files ran twice per revision, in the order before, after,
after, before. The six files (with the rest of `literal_grid/`, as in the
baseline) ran once per revision:

| Files | Revision | Wall (s) | CPU user+sys (s) | Longest case (s) | Peak tree RSS (MiB) | Outcome |
| --- | --- | --- | --- | --- | --- | --- |
| the two changed files | before, `e8752aa` | 402.4, 410.6 | 863, 875 | 353.2, 360.9 (the deep-plan test) | 1105, 1102 | 32 passed |
| | after, `758b89e` | 347.8, 345.2 | 1084, 1090 | 206.0, 197.3 (`[sorted-align]`) | 1197, 1300 | 61 passed |
| the six files | before, `e8752aa` | 1469.2 | 5364 | 433.9 (the deep-plan test) | 1822 | 3,749 passed, 36 skipped |
| | after, `758b89e` | 1443.6 | 5472 | 198.1 (`[sorted-align]`) | 1824 | 3,778 passed, 36 skipped |

What the runs show:

- **Run on their own, the two changed files finish about 15% sooner**, in
  347 s instead of 407 s (means of two runs that each lie within 9 s of
  one another). Before, the deep-plan test held one worker for 353–361 s
  while the other three ran out of work. After, its four cases run beside
  each other and beside the kernel-parity cases.
- **In a run of the six files, no difference shows**: 1,469 s before and
  1,444 s after, 1.7% apart, with one run each. That is no larger than one
  run's noise, so it shows no effect, not a measured saving. The run takes
  24 minutes, and the deep-plan test, even at 434 s before, ended long
  before the last worker did, so it was never the floor of that run. The
  full suite, at 27–33 minutes under `-n 4` (#436), leaves it even more
  room. So the split shortens a run only when these files run by
  themselves, as when a developer or an agent reruns them. It does not
  shorten a run of the suite, serial or parallel.
- **Contention.** Under four workers every case runs slower than it does
  alone. The `align` cases took 197–206 s against 110 s serially, and the
  kernel-parity cases a third to a half longer. Four workers share two
  physical cores through hyperthreading, and each worker's engine starts
  a thread per CPU (#436). The CPU time of the two-file runs grew by a
  quarter after the split (869 s to 1,087 s), because more of the work
  runs at once on shared cores, not because there is more of it: the
  serial time is the same.
- **Outcomes.** `tools/xdist_bench.py compare` found, between before and
  after, only the renamed node IDs: the four old IDs of the two tests
  missing, and 33 added (28 kernel-parity cases, four deep-plan cases and
  `test_every_pinned_cell_is_in_a_case`), all passed. Every other test had
  the same outcome and skip reason, and the two runs of each revision
  agreed with each other. Every run exited 0.

## For the owner: what was not changed

Both of these would save more than the split, but each reduces what a test
covers or changes the build, which #437 leaves to the owner. The first was
adopted later, in #472.

**Compile the dependencies with optimization.** With
`--config 'profile.dev.package."*".opt-level=2'`, the crates other than
`seqframe_core` are optimized, while `seqframe_core` stays unoptimized and debug
assertions and overflow checks stay on everywhere. It was measured at
`758b89e`, with the extension built by
`CARGO_TARGET_DIR=target/opt-deps maturin develop --skip-install --config 'profile.dev.package."*".opt-level=2'`
and checked with `tools/check_extension_build.py`. The times are pytest's
own, as in the baseline:

| Run | Debug build (s) | Optimized dependencies (s) | Speed-up |
| --- | --- | --- | --- |
| the six files, serially | 3,042 (at `e8752aa`) | 719.3 | 4.2 |
| the six files, `-n 4 --dist worksteal` on CPUs 3, 4, 9 and 10 | 1,443.1 (at `758b89e`) | 328.8 | 4.4 |

The serial comparison spans the two revisions, whose tests differ only by
the split, and the split leaves serial time as it was (above). The
parallel one is at the same commit, with the same command. Both runs with
optimized dependencies had every outcome of the debug run at `758b89e`:
3,778 passed, 36 skipped. The longest case became 29 s serially and 46 s
in parallel, both an `align`. An earlier measurement (692.6 s serially,
with two `test_contract.py` failures from a copy of the tests that lacked
`docs/`) ran on a working copy that no commit identifies, and the figures
above replace it. The costs:

- A cold build took 10 min 44 s at `758b89e` (cargo's figure, on 8 CPUs),
  against 2 min 03 s for the debug build in the earlier measurement, which
  was not repeated. CI's cargo cache would usually hold the built
  dependencies, so the cost lands on a cold cache, and `cargo test`, which
  builds the same profile, pays it too.
- Optimized code uses smaller stack frames. The small-thread tests of
  `test_expression_depth.py` were calibrated on a debug build: DEEP (500)
  levels crashed a 256 KiB thread there before #335, and a release build
  needs more. With DataFusion's and arrow's recursion optimized, those
  tests would catch a regression only at a greater depth, so they would
  need recalibrating (`SEQFRAME_DEPTH_TEST_LEVELS`) to keep their strength.
  That is the depth and stack acceptance #437 asks to preserve.
- `tools/check_extension_build.py` and #435's debug build would need
  revisiting. The extension would still be built in the `dev` profile, in
  `target/debug`.

Whether the speed-up holds for the rest of the suite was not measured:
these six files spend more of their time in the engine than most.

**Adopted in #472.** The owner adopted optimized dependencies together
with #436's pytest-xdist policy, as `[profile.dev.package."*"]` in
`Cargo.toml` with `opt-level = 2` and `debug = false`, so local builds get
it too. On the costs above:

- *Cold build.* On GitHub's runners the extension's build took 7–15 min on
  Linux and about 18 min on macOS with an empty cache, and the 3.13 jobs
  build the dependencies a second time for `cargo test` (10 min on Linux,
  16 on macOS). The cargo cache absorbs this: its key now hashes
  `Cargo.toml` with `Cargo.lock`, so a profile change saves a new entry
  instead of restoring the old artifacts as an exact hit.
- *Debug info.* The first attempt kept the dependencies' debug info. The
  extension alone was 2.2 GB, one job's `target/` reached 45 GB, and the
  five cargo entries of a run (13 GB compressed) exceeded the repository's
  10 GB cache quota, so they evicted each other and `main`'s. Without it,
  `target/` is 1.5–3.2 GB and the five entries 2.6 GB. Backtraces still
  name `seqframe_core`'s lines, not the dependencies'.
- *Stack-depth tests.* `DEEP` stays at 500, by the owner's decision, until
  DataFusion's planning time on deep plans is fixed upstream. Optimized
  dependencies use smaller frames, so the small-thread cases now have more
  margin to hide a regression in; recalibrating them waits for that fix.
  Locally, `test_expression_depth.py` passed (32 tests) in 148 s, with the
  `align` cases at 29 s against about 110 s.
- *`check_extension_build.py`* needed no change: the build is still the
  `dev` profile in `target/debug`.

Measured on #472's run 48154968522 (main at `d41da22` merged), with xdist
in both:

| | Without (xdist only) | Cold cache | Warm cache |
| --- | --- | --- | --- |
| pytest, Linux | 23–37 min | 5.1–8.0 min | 6.1–8.2 min |
| pytest, macOS | 24–39 min | 6.8–8.3 min | 6.7–7.5 min |
| Whole run, first job start to last job end | 39–42 min | 48 min | 13 min |

The "without" column is #472's three earlier runs at `cb73981` (25,520
tests); these two ran 25,625. Against `main`'s serial run at `d41da22`,
the reports differ only by the cache test #472 renamed. A warm run is the
usual case only while the entries survive: a stable Rust release changes
every artifact's hash without changing the key (`docs/CI_RUST_CACHE.md`),
and every job then pays the cold build until `Cargo.toml` or `Cargo.lock`
changes.

**Run `align` at `DISTINCT_DEEP`.** That would cut about 210 s from a serial
run and make the deep-plan test's longest case under 45 s. But the check
exists because operations on a deep plan crashed a 256 KiB thread at DEEP
levels (R1-F1 of #335's review), and `align` would then be checked at 100
levels only. The fix belongs upstream: once apache/datafusion#27763 is fixed
(if it covers this path), `distinct` returns to DEEP and `align` gets
faster without a change here.

## Limitations

- One machine, Python 3.13 only. Nothing was measured on macOS, on
  GitHub's runners or on 3.14.
- The serial runs ran once per configuration. The parallel runs of the
  two changed files ran twice per revision, and those of the six files
  once, so the six-file difference of 1.7% is within noise, not a
  measurement of the split's effect.
- The serial baseline and the profiles come from an earlier session at
  `e8752aa` and were not repeated beside the after-change runs.
- The full suite was not run again, at either revision.
- Only four workers on four pinned logical CPUs were measured. More
  workers, or workers on separate physical cores, would change how much
  the cases contend.
