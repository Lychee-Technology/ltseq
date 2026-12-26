# Running the Python suite in parallel in CI

Issue #436 (CI-03 of EPIC #433) asked whether CI can run the Python suite
in pytest-xdist workers safely, how many workers, and with which
scheduler. Run serially, the suite took about 75 minutes on four CPUs.
#436 measured it on one Linux machine and left CI serial until the policy
was verified on GitHub's runners; #472 verified it there and adopted it.
This page records both sets of measurements, the policy, what the suite had
to change to run in parallel, and what the measurements do not show.

## Decision: one worker per CPU, with work stealing

Since #472, CI's `Run tests` steps run the suite in pytest-xdist workers.
The macOS one has been in `macos.yml` since 2026-12-26, and in `ci.yml`
before:

- **Linux (`ubuntu-latest`, 4 vCPUs):** `-n 4 --dist worksteal`.
- **macOS (`macos-15`, 3 cores, Apple M1):** `-n 3 --dist worksteal`.

Only `-n` and `--dist` were added: the same tests with the same
parameters, the same reporting flags (`-v -rs --durations=50
--junitxml=…`) and the same artifacts, so the `platform-skips` comparison
and `tools/ci_baseline.py` read the reports as before. A step before each
logs `runner-cpus:` with the runner's CPU count and model.

#436 set the bar for adopting a policy: verified on Linux and macOS, on
Python 3.13 and 3.14, with repeated runs, every parallel run with the same
node IDs, outcomes and skip reasons as a serial one. The measurements on
GitHub's runners below meet it.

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

## On GitHub's runners (#472)

The serial reference is `main`'s CI run at `cb73981` (run 48102871769).
The parallel runs are the two attempts of #472's run 48113802229, whose
commits change only `ci.yml`, so they run the same tests. Times are
pytest's own, from each job's summary line.

| Job | Serial (min) | Parallel, attempt 1 (min) | Parallel, attempt 2 (min) | CPU (attempt 1 / 2) |
| --- | --- | --- | --- | --- |
| Linux, 3.13 | 68.7 | 35.5 | 26.4 | EPYC 7763 / EPYC 9V74 |
| Linux, 3.14 | 61.3 | 37.2 | 36.0 | EPYC 7763 / EPYC 7763 |
| macOS, 3.13 | 53.4 | 25.8 | 25.7 | Apple M1 (Virtual) |
| macOS, 3.14 | 51.3 | 25.5 | 24.8 | Apple M1 (Virtual) |

Every parallel report had the serial report's 25,520 node IDs, each with
the same outcome and skip reason (checked with `tools/xdist_bench.py`'s
`_junit_cases` and `outcome_differences`, the checks of its `compare`), on
all four jobs in both attempts. Every job passed.

The whole run took 42 and 39 minutes from its first job's start to its
last job's end, against 77 for the serial run. A Linux job is still the
last to finish.

These times are of the debug build. The same PR then compiled the
dependencies with optimization, which cut each parallel run to 5–8 min
(`docs/CI_TEST_PROFILE.md`, "Adopted in #472").

What this shows and does not:

- On the EPYC 7763 the speed-up is 1.65–1.94, below the 2.3–2.7 of the
  local machine; on macOS it is 2.0–2.1 with three workers.
- The hardware matters as much as the workers. The same tests on the
  same commit took 26.4 min on an EPYC 9V74 and 35.5–37.2 min on a 7763.
  The serial runs before #472 logged no CPU model, but their bimodal
  times (about 60 and about 82 min for one commit) fit the same
  explanation. With two parallel runs per job, the spread on one CPU
  model is not established, so compare later runs by CPU model.
- The serial reference is a single run. Earlier serial runs of `main`
  took 58–83 min on Linux, so the speed-up against any one of them
  varies with it.
- Peak memory and CPU time were not recorded on the runners. Both
  macOS jobs (7 GB) and the Linux jobs passed, which is the only memory
  evidence there.

## How it was measured locally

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

    pytest py-seqframe/tests/ -v -rs --durations=50 -p no:cacheprovider --basetemp=… [-n N --dist …] --junitxml=…

The serial runs were taken at commit `867b1b4` and the others at
`74ea066`, whose only addition to the suite is the three tests of
`test_xdist_bench.py`.

## Local results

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

Of the local measurements (the runners' are qualified above):

- These are measurements on one machine, whose CPUs, memory bandwidth and
  neighbours differ from GitHub's runners.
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
  Linux runs. #472's two attempts on GitHub's Linux and macOS runners
  passed too, but a race that fails rarely would need more runs to show.
