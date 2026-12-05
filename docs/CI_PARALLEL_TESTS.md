# Running the Python suite in parallel in CI

Issue #436 (CI-03 of EPIC #433) asked whether CI can run the Python suite
in pytest-xdist workers safely, how many workers, and with which
scheduler. Run serially, the suite now takes about 75 minutes on four
CPUs, and CI runs it serially in every Linux and macOS job. This page
records what was measured, the policy the measurements point to, why CI
does not adopt it yet, what the suite had to change to run in parallel, and
what the measurements do not show.

## Decision: no change to CI yet

CI keeps running `pytest py-ltseq/tests/` serially in every Linux and
macOS job. #436 adopts a worker policy only where it has been verified, on
the supported platforms (Linux and macOS) and both supported Python
versions (3.13 and 3.14), with repeated runs and with the resource and
outcome checks below. What exists is one measurement of each configuration
on one Linux machine (below): nothing from GitHub's runners, nothing from
macOS or arm64, and no repeated run. So no configuration is verified, and
none is adopted.

What the measurements recommend, for when that evidence exists:

- **Linux (`ubuntu-latest`, 4 vCPUs):** `-n 4 --dist worksteal`, one
  worker per CPU. On four CPUs this cut the suite's wall time to 33 min on
  Python 3.13 and 27 min on 3.14, from 75 and 73 min serially, with every
  test's outcome and skip reason unchanged.
- **macOS (`macos-15`, 3 cores, arm64):** `-n 3 --dist worksteal`, by the
  same rule. Not measured at all: the `-n 3` run below ran on four Linux
  CPUs.

Either would change only the two `Run tests` steps of `ci.yml`, adding `-n`
and `--dist`: the same tests with the same parameters, the same reporting
flags (`-v -rs --durations=50 --junitxml=…`) and the same artifacts, so the
`platform-skips` comparison and `tools/ci_baseline.py` would read the
reports as before.

To verify a configuration, run the suite on the runner (or a machine of
its size) serially and in parallel, at least twice each, on both Python
versions, under `tools/xdist_bench.py run`, and check every parallel run
with `tools/xdist_bench.py compare --reference <serial label>`: it fails
unless every run exited 0 with its own report and the same node IDs,
outcomes and skip reasons as the reference. The spread between repeated
runs is the noise against which the speed-up and the CPU and memory peaks
are read.

The counts are given rather than `-n auto`: `auto` counts physical cores
when psutil is installed and logical CPUs when it is not, so the same
command would mean different things in a `dev` environment and a `bench`
one. More workers than CPUs was not tried; with each worker's DataFusion
engine already starting one thread per CPU (below), it can only add
contention.

Serial in any case: the memory harness (`-m memory`, its own job,
deselected from the suite by `addopts`), which measures peak memory and
must not share the machine with other tests; the tutorials, which take
under two minutes; and `release.yml`'s suite on the built wheels, which
installs no pytest-xdist and gates releases rather than pull requests.

`pytest-xdist` is in the `dev` group, for running the suite in parallel
locally (`AGENTS.md`) and for the tests of `tools/xdist_bench.py`.

## How it was measured

`tools/xdist_bench.py run` runs a pytest command and records its wall
time, the CPU time of its whole process tree, the peak resident memory of
the tree and of its largest process, the peak number of processes and
threads, the CPU affinity, the load average and the commit.
`tools/xdist_bench.py compare` tabulates the runs of one directory and
checks every run's JUnit report against a reference run: the same node
IDs, each with the same outcome, and every skip and xfail with the same
reason. It fails a run, the reference included, that exited with a
nonzero status even when its report shows every test passing, and one
whose report is missing or is not the one its run wrote: `run` removes an
earlier report for the label before it starts and records the SHA-256 of
the report the command wrote. The runs below were taken before `compare`
made those checks; every one of them exited 0 and wrote its own report.

Machine: Intel i7-8700K (6 cores, 12 threads), 23 GiB of memory, Linux
7.0, a debug build of the extension (as CI builds it). Each run was pinned
with `taskset` to four logical CPUs, and two runs went at once, one per
Python version, on disjoint CPU sets: 3, 4, 9, 10 for Python 3.13.18 and
1, 5, 8, 11 for 3.14.10. Each command was

    pytest py-ltseq/tests/ -v -rs --durations=50 -p no:cacheprovider --basetemp=… [-n N --dist …] --junitxml=…

The serial runs were taken at commit `867b1b4` and the others at
`74ea066`, whose only addition to the suite is the three tests of
`test_xdist_bench.py`.

## Results

| Run | Python | Wall (min) | Speed-up | CPU user+sys (min) | Peak tree RSS (MiB) | Peak process RSS (MiB) | Peak threads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| serial | 3.13 | 74.7 | 1.00 | 86.1 | 1015 | 922 | 51 |
| `-n 2 --dist worksteal` | 3.13 | 43.9 | 1.70 | 98.9 | 1912 | 839 | 85 |
| `-n 4` (load) | 3.13 | 40.7 | 1.83 | 128.6 | 2709 | 841 | 126 |
| `-n 4 --dist worksteal` | 3.13 | 32.8 | 2.28 | 130.6 | 2720 | 817 | 130 |
| serial | 3.14 | 73.4 | 1.00 | 82.8 | 1101 | 950 | 51 |
| `-n 3 --dist worksteal` | 3.14 | 30.6 | 2.40 | 96.3 | 2455 | 845 | 107 |
| `-n 4` (load) | 3.14 | 37.0 | 1.98 | 111.4 | 2765 | 866 | 126 |
| `-n 4 --dist worksteal` | 3.14 | 26.8 | 2.74 | 103.6 | 2791 | 827 | 135 |

Every run passed, with 25,290 tests passed and 53 skipped (25,287 in the
serial runs, before `test_xdist_bench.py`), none xfailed. `compare`
against the serial run found no test missing, none whose outcome or skip
reason changed, and as the only additions the three tests of
`test_xdist_bench.py`, on both Python versions.

What the numbers show:

- **Work stealing wins.** The default `load` scheduler deals the tests out
  in advance, so a worker that draws slow tests keeps its queue while the
  others run out; `worksteal` moves queued tests to idle workers. It took
  20% (3.13) and 28% (3.14) off the four-worker time.
- **Each added worker still helps, by less each time.** With work
  stealing, two workers ran the suite 1.70 times as fast as a serial run
  on 3.13 and four 2.28 times; on 3.14 three ran it 2.40 times as fast and
  four 2.74 times. So the worker count follows the runner's CPUs: the
  last worker is still worth its CPU.
- **The speed-up is far below the worker count.** One test bounds any
  parallel run: `test_expression_depth.py::test_operations_on_a_deep_plan_on_a_small_thread`
  took 304 s serially and 346–594 s in the parallel runs, and the two
  `test_fast_count_matches_materialized_count` cases of
  `literal_grid/test_kernel_parity.py` 112 s each serially and 133–201 s in
  parallel. Each of these runs whole on one worker. #437 has since split
  both into cases with the same serial time; the longest is now about
  110 s serially. Under `-n 4` that shortened a run of the two files by
  about 15% but left a run of the six slowest files unchanged within
  noise, since neither test was the floor of that run
  (`docs/CI_TEST_PROFILE.md`).
- **The workers contend for CPU.** With four workers the CPU time of the
  tree grew by half on 3.13 (86 to 131 min) and by a quarter on 3.14 (83
  to 104 min); with two or three, by 15–16%. Each worker's engine sizes
  its Tokio runtime (`src/engine.rs`), its DataFusion partitions and
  rayon's pool to the CPUs it may use, so four workers on four CPUs start
  about four times the threads of one (51 at the serial peak, 126–135 with
  four workers) and run more of them than there are CPUs. Restricting each
  worker's engine to fewer threads would change the plans and partition
  counts the tests exercise, which #436's guardrails rule out; the
  contention is the price of the speed-up, not a correctness risk, as the
  unchanged outcomes show.
- **Memory grows with the workers, within the runners' limits.** The
  tree's peak was 1.9 GiB with two workers, 2.4 GiB with three and
  2.7–2.8 GiB with four, against 1.0–1.1 GiB serially, while no single
  process grew (its peak fell slightly, to 0.8 GiB). `ubuntu-latest` has
  16 GB and `macos-15` 7 GB.

## What the suite had to change

Two problems kept the suite from running in parallel, and both are fixed
in the tests rather than worked around in CI:

- `test_is_in_literal_items.py::test_a_literal_list_is_unchanged` built
  its parametrize IDs from `repr`, which spells a `LiteralExpr` with its
  memory address. Every process collected a different node ID for it, and
  pytest-xdist refuses to run when its workers' collections differ. Its IDs
  are now spelled out. The same flaw made every comparison of two runs'
  JUnit reports by node ID see that test removed and another added.
- `test_group_ordered.py`'s fixture wrote `/tmp/phase7_sample.csv` and
  removed it after each test, so one worker's teardown could remove the
  file while another worker's test read it. It now writes to `tmp_path`,
  which pytest-xdist gives each worker under its own directory.

The rest of the suite was checked for what workers share:

- **Files:** no other test writes a fixed path; they use `tmp_path` or
  `tmp_path_factory`. Two tests pass `/tmp/custom-bench.parquet` only as a
  string to a report.
- **Working directory and environment:** the tests that change directory
  (`test_error_classes.py`, `test_atomic_writers.py`) or the environment
  do so in their own worker process, through `monkeypatch` or a restoring
  fixture, as they already had to for a serial run.
- **Subprocesses:** the eight test files that start a process start it
  from their own worker and wait for it; none uses a fixed path, and no
  test opens a socket or port.
- **Timing and the GIL:** `test_gil_release.py` counts the ticks of a
  heartbeat thread during a long call and asserts an order-of-magnitude
  gap (at least 5 ticks, against at most 2 with the GIL held), which its
  docstring designs for loaded machines. It passed in every parallel run
  above, beside three other busy workers. The one other timing-dependent
  assertion, in `test_atomic_writers.py`, needs a write to still be running
  when another thread changes directory, which a loaded machine makes more
  likely, not less. No test asserts that anything finishes within a time
  limit; `test_gil_release.py`'s floor on a call's duration only gets
  easier to meet on a loaded machine.

`AGENTS.md` states the rules that follow for new tests.

## Limitations

These are why no configuration is adopted (see the decision above):

- These are measurements on one machine, not on GitHub's runners, whose
  CPUs, memory bandwidth and neighbours differ. Nothing was measured on
  macOS or arm64.
- Each configuration ran once, `-n 2` only on 3.13 and `-n 3` only on
  3.14 (the time available allowed one more pair of runs). Repeatability
  was not measured, and two runs shared the machine (on disjoint CPUs, but
  with one memory bus and L3 cache), so their absolute times carry that
  noise. The difference between `load` and `worksteal` (8–10 min) is
  larger than anything that noise plausibly explains; the difference
  between Python versions is not established.
- The `-n 2` and `-n 3` runs were taken on four CPUs, to show how the time
  scales with the workers, so the `-n 3` figure is not what a 3-core
  macOS runner will see.
- The checks for shared state above are a reading of the suite plus these
  Linux runs; a macOS run is the first test of them there.
