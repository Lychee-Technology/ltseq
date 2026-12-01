# CI performance baseline

Issue #434 (EPIC #433) asks for a reproducible baseline of what CI costs
and where its time goes, before anything is changed to make it faster, so
that each later change can be compared against numbers rather than
impressions. This page records how that baseline is collected, what was
measured for it so far, what was not, and the targets proposed against it.

## Status: what this baseline holds and what it does not

The run-history figures the issue asks for (at least ten recent runs per
workflow, queue and execution time, warm and cold caches, cache transfers,
runner minutes, first useful feedback, P50 and P95) come from GitHub's
Actions API and job logs. The change that added this page was made without
any GitHub credential, so **none of those figures are in it**: none were
read, and none are estimated here. What the change provides instead:

- `tools/ci_baseline.py`, which collects them from GitHub and computes
  every figure the issue lists from the raw data it saves, so that anyone
  with read access can produce the baseline and anyone can recompute it
  from the same directory.
- Instrumentation in `ci.yml`, so that every run from now on records what
  the API alone cannot show: the cargo cache state and the size of
  `target/`, cargo's per-crate build timings, per-test durations and JUnit
  reports for every pytest invocation.
- A static inventory of the workflows and their critical path, and a local
  measurement of each step of the Linux job on one machine, which shows
  where the time is likely to go but is not a CI measurement.

The rulesets and branch protection were not inspected for the same reason;
`collect` records them (or the HTTP status that refused them).

## Collecting the baseline

Export a token that can read the repository's Actions data as `GH_TOKEN`
(or `GITHUB_TOKEN`), for example the output of `gh auth token`, then:

```bash
python tools/ci_baseline.py collect \
    --repo Lychee-Technology/ltseq --runs 10 --junit --out ci-baseline/
python tools/ci_baseline.py report ci-baseline/ > ci-baseline/report.md
```

`collect` keeps, per workflow, the latest `--runs` completed runs of each
kind (push to `main`, pull request, tag, manual, any other event), with their jobs and
steps, every job's log, the `pytest-*` JUnit artifacts (`--junit`), the
repository's Actions caches and cache usage, its rulesets, the rules that
apply to `main` and `main`'s branch protection. Each kind is read on a
query of its own (`event=push&branch=main`, `event=pull_request`, every
push for tags, `event=workflow_dispatch`, then every run for other events),
each with its own `--max-scan` budget (default 300 runs), so a busy kind
cannot crowd out a quiet one. `scan.json` and the report's *Collection
coverage* table record per workflow and kind how many runs were kept, how
many the API holds, how many were read and why reading stopped; a kind
whose budget, or the API's 1000-run limit on a filtered list, ran out
before its history ended is marked truncated rather than reported as
having no more runs.

`report` groups runs by workflow, kind and *matrix identity*: the sorted
full names of the run's jobs, e.g. `build-and-test (3.13) + build-and-test
(3.14) + macos (3.13) + macos (3.14) + memory-harness + platform-skips
(3.13) + platform-skips (3.14)`. GitHub names a matrix job after its job
id and all its matrix values unless the workflow sets `name:` (none of
`ci.yml`'s matrix jobs does), so a matrix that swaps one Python version for
another keeps its size but not its identity, and the two are not pooled.
A run holding two jobs of the same name (a `name:` that leaves out a matrix
value) cannot be split by the API; the report marks its group ambiguous.
Cancelled runs are counted but not timed. A figure the data does
not contain prints as `n/a`. The module docstring defines each figure; in
short:

| Figure | Definition |
| --- | --- |
| Queue | job `started_at` − job `created_at` |
| Execution | job `completed_at` − job `started_at` |
| Wall | last job `completed_at` − run `created_at` |
| First useful feedback | first failed job's `completed_at` − run `created_at`; for a green run, the wall time |
| Runner minutes | per job, execution rounded up to the minute; summed per runner OS, no multiplier |
| Cache state | `exact` (primary key restored), `partial` (a restore key), `cold` (the cache step ran and restored nothing); from the `ci-metrics:` line also `unattempted` (the cache step was skipped, e.g. after a failed checkout) and `unknown` (the cache step failed or was cancelled), which are never counted as cold |
| Crates built | `Compiling` plus `Checking` lines per cargo step of the log |

The logs and artifacts expire after the repository's retention period (90
days by default), so the collected directory, not the report, is the
record; keep it with the issue the baseline serves. `tools/ci_baseline.py
junit FILE.xml` summarises a local JUnit report the same way (slowest node
IDs, time per file, skip and xfail reasons).

## Instrumentation added to `ci.yml`

Each addition is a flag or an extra step; no job, job name, trigger,
matrix entry or required check changed.

- `cargo clippy` and `cargo test` run with `--timings`, and the HTML
  reports are uploaded (`cargo-timings-linux`, `cargo-timings-macos`) and
  then deleted, so they are not saved into the cargo cache.
- Every pytest run writes a JUnit report and prints its slowest tests
  (`--durations`). The tutorial and memory-harness runs had no report
  before; they upload `pytest-tutorials-linux-py*` and `pytest-memory`.
  The report records each test's time and every skip and xfail reason with
  its node ID.
- The last step of each job that restores the cargo cache prints a
  `ci-metrics:` line with the cache state, from `actions/cache`'s own
  `cache-hit` output and the cache step's outcome (so a cache step skipped
  after an earlier failure reads `unattempted`, not `cold`), and the size of `target/`, `~/.cargo/registry` and
  `~/.cargo/git`, both to the log, where `report` reads it, and to the
  job summary.

`release.yml` is not instrumented: any change to it runs the whole release
matrix (8 wheel builds and 16 test jobs on four platforms) on the pull request that
makes it, and its jobs' step times are already in the API.

## Workflow inventory

As of commit `9c611d7`, the default-branch head this baseline starts from.

`ci.yml` runs on every push to `main` and every pull request against it,
with no path filter and no `concurrency` group, so a push to a pull request
does not cancel the run it supersedes.

| Job | Runner | Matrix | Runs |
| --- | --- | --- | --- |
| `build-and-test` | `ubuntu-latest` | Python 3.13, 3.14 | 3.13 only: `cargo fmt --check`, clippy, Rust tests, clippy and Rust tests with `m0`. Both: `uv sync --group dev`, `maturin develop`, pyright twice, the Python suite, the tutorial Markdown check, the tutorial notebooks |
| `macos` | `macos-15` (arm64) | Python 3.13, 3.14 | 3.13 only: clippy, Rust tests. Both: `uv sync --no-install-project`, `maturin develop`, an import check, the Python suite |
| `platform-skips` | `ubuntu-latest` | Python 3.13, 3.14 | After `build-and-test` and `macos`: compares the two JUnit reports |
| `memory-harness` | `ubuntu-latest` | none | `uv sync`, `maturin develop`, the peak-memory harness |

`release.yml` runs on version tags, on pull requests that change the
packaging files it lists, and by hand: an sdist, then wheels on four
platforms (two kinds, `cp` and the non-gating `abi3`, except on a tag),
then each wheel's Quickstart and the Python suite on two Python versions,
then the TestPyPI and PyPI uploads on a tag.

What is not covered on every pull request: the release build (`--release`,
fat LTO) and the `manylinux` and Intel macOS wheels are built only when
`release.yml` runs; Rust clippy and tests run on Python 3.13 only, which is
sound because they do not depend on the Python version; the code under
`cfg(target_os = "macos")` is linted only by the macOS job.

Matrix history that the grouping by matrix identity has to separate: the 3.14 entry
was added in #254 (2026-11-07), the cargo cache key gained the runner
image and Python version in #401 (2026-11-17, every cache went cold), and
the macOS and `platform-skips` jobs were added in #329 (2026-11-30, the
start commit itself). So when this baseline was started, `main` had at
most one run of the current matrix, the one for the start commit: ten of
them accumulate only as more pull requests merge, and until then the
pull-request runs of #329's branch are most of the data for that matrix.

## Critical path

`platform-skips` needs both `build-and-test` and `macos`, so a green run
takes as long as the slower of the four suite jobs plus `platform-skips`;
`memory-harness` runs beside them. Within `build-and-test (3.13)` every step
is sequential, and the Rust steps sit before the Python suite, so a Python
failure is reported only after the whole Rust half has run.

The Linux job compiles the dependency graph in four separate forms, which
the cache has to hold and a cold run has to build:

1. `cargo clippy` checks every crate (metadata only).
2. `cargo test` builds every crate in the debug profile.
3. `uv sync --group dev` installs the project, which builds the extension
   through maturin's PEP 517 backend in the release profile, with fat LTO
   and one codegen unit (`[profile.release]`). The macOS job avoids this
   with `--no-install-project`, whose comment gives the reason; the Linux
   job does not.
4. `maturin develop` builds the extension again in the debug profile with
   `pyo3/extension-module`, a feature `cargo test` cannot use. Changing
   pyo3's features rebuilds pyo3 and every crate that depends on it: in the
   local run below, 34 crates, from `pyo3` through `arrow` to the
   DataFusion crates and `ltseq_core`.

Forms 1 and 2 are built in the 3.13 entry only. Forms 3 and 4 are built in
both entries, and each Python version keeps a cache of its own, so the 3.14
entry builds them against its own `target/`.

## Local measurement

One run of the Linux job's steps, in its order, on a cold `target/` and a
warm cargo registry, at commit `9c611d7` with this page's instrumentation
flags; the commands are in the table. Machine: 8 cores, 23 GiB of memory,
Linux, rustc 1.97.1, Python 3.13.18. GitHub's standard `ubuntu-latest` runner
has 4 vCPUs, so its times will differ; these figures are the
work each step does, not CI's timing. One run, so no percentiles.

| Step (command) | Time | Crates compiled / checked |
| --- | --- | --- |
| `uv sync --group dev` (release build of the extension; Python packages from a warm uv cache) | 772 s | not logged by uv |
| `cargo clippy --all-targets --timings -- -D warnings` | 57 s | 74 / 191 |
| `cargo test --timings` (262 tests pass in 7.5 s) | 112 s | 227 / 0 |
| `cargo clippy --features m0 …` and `cargo test --features m0 --lib m0::` | 50 s | 1 / 1 |
| `uv run maturin develop` | 90 s | 34 / 0 |
| `uv run pyright py-ltseq/ltseq`, then `py-ltseq/typecheck_tests` | 4 s, 1 s | |
| `uv run pytest py-ltseq/tests/ -rs --durations=0 --junitxml=…`, serially as CI runs it | stopped after 21 min at 15% of the tests | |
| the same with `pytest-xdist`, `-n 8`, without `test_is_in_literal_items.py` (see below) | 18.5 min (25,081 passed, 53 skipped) | |
| `pytest py-ltseq/tests/test_is_in_literal_items.py`, serially | 1 s (117 passed) | |
| `uv run pytest tutorials/ --junitxml=…` | 109 s (224 passed) | |

After these steps `target/` held 2.3 GB of debug and 0.48 GB of release
artifacts (2.8 GB in all), and the cargo registry 0.35 GB: roughly what
one Linux cache entry carries, per Python version.

In cargo's own timings, `cargo test`'s critical path is the dependency
chain into DataFusion: `datafusion-physical-plan` alone took 24 s and
`ltseq_core`'s test binary 33 s, and the build's wall time was 105 s
against 399 s of summed crate time, so it is bound by the chain, not by
cores. The clippy build spent 18 s and 17 s checking `ltseq_core` (test
and library targets), and 12 s running `zstd-sys`'s build script.

The serial suite was stopped after it had run 15% of the tests, by count,
in 21 min. Extrapolating by count gives over two hours, longer than the
session measuring it could wait, but the slow tests are concentrated in a
few files, so that is no estimate of the serial time. The parallel
run's JUnit report is the profile instead. Its per-test times were taken
with eight workers on eight cores, so each is inflated by contention, and
they sum to 113.6 min against 18.5 min of wall time:

- The time is concentrated: of 159 files, five hold 71% of the summed time
  and ten hold 89%. The largest are `test_declared_order.py` (27.0 min),
  `test_offset_slice.py` (20.7), `literal_grid/test_literal_grid.py` (13.5),
  `test_expression_depth.py` (12.3) and `literal_grid/test_kernel_parity.py`
  (6.7).
- One test bounds any parallel run:
  `test_expression_depth.py::test_operations_on_a_deep_plan_on_a_small_thread`
  took 501 s, 45% of the run's wall time on its own. The next are the
  `clean` and `nulls` cases of
  `literal_grid/test_kernel_parity.py::test_fast_count_matches_materialized_count`,
  187 s each.
- 53 tests skipped, for 8 reasons, and none xfailed. 36 of the skips are
  one layout case of `test_window_order_claims.py` ("this input layout reads
  x back as int64"); 6 are the macOS ACL tests; 4 need `duckdb`, which the
  `dev` group does not install; 2 need the `m0` feature; 2 are #239; and 3
  are window operations on empty or unsorted tables not implemented yet.
- `test_is_in_literal_items.py::test_a_literal_list_is_unchanged` has a
  parameter whose ID is an object's `repr`, with its memory address, so
  every process collects a different node ID for it. pytest-xdist refuses
  to run when its workers collect different IDs, which is why that file ran
  separately here; and a baseline that compares node IDs across runs sees
  that test as removed and a new one added each time.

AGENTS.md gives 34–38 min for a serial run and about 11 min with `-n 8`
(#218's run) on an eight-core machine; this run's 18.5 min on eight cores
suggests the suite has grown since, but one run on a shared machine does
not show by how much.

## Proposed targets

These are proposals for #433 to adopt or change, not measurements. Their
numbers are relative because the baseline they are relative to has not
been collected yet; each becomes absolute once `collect` has run on ten
runs of the current matrix.

- Pull-request first useful feedback, P50 and P95: halve both against the
  baseline.
- Pull-request wall time, P95: reduce by at least a third.
- Runner minutes per pull-request run, per OS: no increase, so that a
  faster wall time is not bought with more parallel jobs alone.
- Warm-cache runs: at least 90% of pull-request runs restore an exact or
  partial cargo cache.
- Coverage: the same test node IDs pass, and the same skip and xfail
  reasons stand, before and after each change (compare the JUnit reports);
  no platform, Python version, release gate or required check is dropped.

The local measurement suggests where to look first, to be confirmed or
refuted by the collected step times: the serial Python suite on each of
four entries, of which a few files and one 501 s test hold most of the
time; the release-profile build `uv sync` triggers on Linux; and the
pyo3-feature rebuild `maturin develop` triggers in every entry. Running
the suite in parallel needs the node ID above made deterministic first.

## Limitations

- No GitHub figure in this page: they need `collect` run with a token.
- The local run is one machine and one run, cold `target/`, warm registry,
  on a machine other work shared; the suite's per-test times are from a
  parallel run and inflated by contention.
- `runner minutes` applies no OS multiplier; GitHub's billing multipliers
  for macOS and the free allowance of public repositories are policy, not
  data, and the API's per-run billing endpoint is not read.
- The cache state comes from the `ci-metrics:` line only for runs after
  this change; before it, `report` reads the `actions/cache` messages in
  the log, which name a restored key but not why a save was skipped.
- A run re-attempted on GitHub is reported by its latest attempt only.
