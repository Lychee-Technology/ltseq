# Sharding the Python suite by duration

Issue #441 (CI-08 of EPIC #433) asked for the Python suite to be split
across CI jobs by recorded test duration: a deterministic assignment of the
collected node IDs, a prediction for new tests, groups of tests that stay
together, proof that a sharded run covers every test exactly once with the
same outcomes, and a merge that fails when a shard fails, is missing or was
cancelled. It also asked for 2–4 shards and their interaction with
pytest-xdist to be evaluated, and for sharding to be adopted only on a
measured wall-clock gain, with its cost in runner minutes. This page
records the tool, what was measured, and why CI is not changed yet.

## Decision: no change to CI yet

`tools/pytest_shard.py` exists and is tested; `ci.yml` is unchanged. The
measurements below are local, on one machine, at one commit, with each
configuration run once. They show that sharding divides the suite's wall
time nearly by the shard count and that the merge's checks hold on a real
run of the suite, but they cannot show the gain on GitHub's runners, where
each shard job also pays the job's fixed setup (checkout, toolchain, cargo
cache restore, `uv sync`, `maturin develop`), and none of that was
measured. Two decisions also sit outside this issue's guardrails:

- **Required checks.** Sharding turns each suite job into several, named
  differently (`build-and-test (3.13)` would become, say,
  `build-and-test (3.13, 0)` … `(3.13, 3)` plus a merge job). If `main`'s
  protection requires the current names, a sharded workflow would need the
  required checks changed, which #433's guardrails reserve for the owner.
  When this page was written it was unknown whether any check was
  required. Since 2026-12-17 only `ci-gate` is
  (`docs/CI_CHANGE_AWARE.md`), so sharded jobs need no ruleset change as
  long as the gate's `needs` and `--expect` lists name them.
- **Runner minutes.** #434 proposes, as a target, no increase in runner
  minutes per pull-request run. Sharding cannot meet it: every shard job
  repeats the fixed setup. Whether the wall-clock gain is worth those
  minutes is the owner's call, on the GitHub figures this page lists as
  missing.

## How the tool works

`tools/pytest_shard.py` is a pytest plugin (`-p pytest_shard` with
`tools/` on `PYTHONPATH`) and a command with `merge` and `plan`
subcommands. Its docstring gives the options.

**Every shard plans for itself.** Each shard collects the whole suite and
computes the assignment from the same inputs: the collected node IDs after
`-m`, `-k` and the other deselection, the durations reports, the shard
count and the grouping. So no plan job has to run first and hand a plan
to the shards, and no plan can go stale between being made and used. The
cost is that every shard collects all 25,502 tests, about 2–6 s per
process here. If two shards ever disagreed (another commit, another
durations report, a runner with another CPU count; see below), the merge
would refuse them, since every shard records the digest of the whole
collection and of its inputs.

**Groups.** Tests are assigned in groups, and a group's key comes from the
node ID alone, so history never changes which tests travel together.
The default group is the module: its module- and class-scoped fixtures
and per-process caches are built once per worker, as unsharded, and its
tests keep their order. `--shard-group-by function` keeps a test function's
parameter cases together instead, and `item` assigns each test on its
own. The shard keeps its tests in collection order; the plugin only
deselects. The memory harness stays out of every shard, because `addopts`
deselects it (`-m "not memory"`) before the plugin assigns anything, and
it keeps its own job.

**Prediction.** A test's predicted time is its mean `time` over the JUnit
reports given (`junitxml` records setup, call and teardown). A test no
report holds is predicted at the median of its module's known tests, else
of all known tests, else 1 s, so with no history the shards are balanced
by count. Groups are dealt out longest first, each to the shard with the
least predicted time so far, ties to the lower index, in integer
milliseconds so that every platform computes the same plan.

**Under pytest-xdist** each worker collects and assigns the same way and
sends its assignment to the controller, which writes the manifest. xdist
already refuses workers whose collections differ.

**The merge.** Each shard writes a manifest (`--shard-manifest`): the
run's identity, its index, the plan's inputs and their digests, the node
IDs it was assigned, its exit status, and the path (relative to the
manifest's directory) and SHA-256 of the JUnit report its run wrote.
`pytest_shard.py merge --shards N --run-id RUN` fails unless every shard
0..N−1 left a manifest of run RUN, all manifests describe the same
collection and plan, the assignments are disjoint and together are the
whole collection, each shard's report is its run's own and holds exactly
its assigned tests, each reported once, and every shard exited 0. A shard
that never started, was cancelled or crashed before pytest finished
leaves no manifest of the run and fails the merge by name; a failing test
fails it with the test's node ID. The merge writes one JUnit
report holding every shard's test suites, which `check_platform_skips.py`
and `ci_baseline.py` read as they read the unsharded report, and with
`--reference` it compares every test's outcome and skip or xfail reason
with an unsharded run's report, as `xdist_bench.py compare` does.

**The run identity.** Every shard is given `--shard-run-id RUN`, required
with a manifest, and the merge `--run-id RUN`. RUN is the caller's: one
value for all the shards of one attempt and a new one for every attempt,
for instance the commit with the CI run's id and attempt number
(`<sha>-<run id>-<attempt>`). The digests prove that the shards planned
alike, not that they ran now or ran this code: a test changed without
changing its node ID leaves the collection's digest as it was. So a
directory reused after an earlier run could otherwise hand the merge that
run's manifest and report for a shard that was cancelled or never started
this time. With the run identity, an earlier run's manifest is refused by
name and its shard counts as missing. A shard also deletes the manifest
at its `--shard-manifest` path when it starts, so a shard cancelled
before it finishes leaves none. A re-run of only some shards, as GitHub's
"re-run failed jobs" does under a new attempt number, therefore fails
the merge: every shard of an attempt must run in it.

**Where the report is.** The manifest records the report's path relative
to the manifest's own directory (`--junitxml` and `--shard-manifest` may
name different directories), and the merge looks for it there, whatever
directory the merge runs in. Moving the files keeps them mergeable as long
as the report stays at the same place relative to its manifest.

**Each test reported once.** A test whose report holds two records fails
the merge as run twice, with one exception: pytest's `junitxml` writes a
test whose call failed and whose teardown then failed too as two records,
the failure and then a record holding only the error `failed on teardown
with …`. That pair counts as one run (it fails the merge anyway, as a
failure). A teardown error after a pass, a skip or an xfail stays one
record, so two passing records are always a repeated run.

A report is matched to the assignment by the class name and name pytest's
`junitxml` writes, computed forward from each node ID
(`_pytest.junitxml.mangle_test_address`), since reading a node ID back from
a class name has to guess where the module ends.

## How it was measured

Machine: Intel i7-8700K, Linux 7.0, Python 3.13.18, a debug build of the
extension (`maturin develop`, checked with `tools/check_extension_build.py`),
at commit `4371e789fc6091845f0addf0ad065abcda012eb0`, the commit that adds
the tool and its tests. Every run was pinned to logical CPUs 3, 4, 9 and
10 (two physical cores and their hyperthreads, the set #436 and #437 used)
and ran alone on an otherwise idle machine, one after another, under
`tools/xdist_bench.py run`, with

    python -m pytest py-seqframe/tests/ -q -rs --durations=50 -p no:cacheprovider \
        -n 4 --dist worksteal --basetemp=… [-p pytest_shard --shards N --shard-index I \
        --shard-durations unsharded.xml --shard-manifest …] --junitxml=…

and `PYTHONPATH=tools` for the shards. Each shard stands for one 4-vCPU
runner, as `ubuntu-latest` is, running `-n 4 --dist worksteal`, the
configuration #436 recommends for that runner. So the sharded wall time
below is the longest shard, as if the shards ran at once on runners of
their own, and the runner time is their sum. Neither includes any job
setup.

The durations every shard planned from are the unsharded run's own JUnit
report. That is in-sample: the plan was predicted from the same machine,
commit and configuration it was measured on. In CI the durations would
come from an earlier run (see below), so these predictions are better than
CI's would be.

## Results

| Run | Wall (min) | Speed-up | Shard times (min) | Runner time, sum of shards (min) | CPU user+sys (min) | Peak tree RSS, largest shard (MiB) |
| --- | --- | --- | --- | --- | --- | --- |
| unsharded | 29.1 | 1.00 | | 29.1 | 114.2 | 2610 |
| 2 shards | 14.8 | 1.97 | 14.8, 14.6 | 29.4 | 115.2 | 2475 |
| 3 shards | 11.2 | 2.61 | 9.9, 10.0, 11.2 | 31.0 | 119.2 | 2412 |
| 4 shards | 9.8 | 2.97 | 8.2, 7.3, 7.8, 9.8 | 33.1 | 126.5 | 2383 |

Every sharded run grouped tests by module. The unsharded run passed 25,435 tests and
skipped 67. For every sharded configuration, `merge --reference` against
it found every shard present and exiting 0, every collected test assigned
to exactly one shard and reported by that shard alone, and no test whose
outcome or skip reason differed: 25,435 passed and 67 skipped again.

What the runs show:

- **Two shards halve the wall time at no cost in test time.** The two
  shards were predicted at 3,462 s of summed test time each and ran 3,484
  and 3,453 s; their sum of wall times is the unsharded run's within 1%.
- **Beyond two, module groups and per-worker caches limit the gain.**
  `test_declared_order.py` alone holds 1,907 s of the 6,923 s of summed
  test time, more than a quarter, so four shards by module cannot be
  balanced: its shard was predicted at 1,907 s against 1,672 s for the
  other three. Three shards by module balance on paper (2,308 s each), but
  their gain, 2.61 times, already falls short of the count, for the reason
  in the next point.
- **Sharding changes what a worker shares, and the prediction cannot see
  it.** The four-shard run's slowest shard was not the one holding
  `test_declared_order.py` but shard 3, predicted at 1,672 s and taking
  2,289 s of summed test time, 37% more. The difference is
  `literal_grid/test_literal_grid.py` (460 s unsharded, 1,088 s in the
  shard). Its grid is computed once per context and cached per process
  (`functools.lru_cache`), so each worker that runs one of a context's
  tests pays for computing it. In the unsharded run 41 of the module's
  tests took over 3 s, about one per context; in the shard, a quarter of
  the suite's tests, 96 did, about three per context. The likely cause,
  not traced worker by worker: xdist hands each worker a contiguous run of
  the collection to start with, and the module is a larger share of a
  shard's collection than of the suite's, so its tests land on more
  workers. The three-shard run showed the same: the shard holding the
  module took 2,496 s against 2,308 s predicted, with 64 such tests, and
  was the slowest. In the two-shard run the module took 456 s, with 41
  such tests, as unsharded. Every shard that did not hold the module ran
  within 2% of its prediction.
- **Runner time grows with the shard count.** The sum of the shards' wall
  times was 1.01 times the unsharded run's with two shards, 1.07 with
  three and 1.14 with four. With four, the extra is the recomputed caches
  above and the workers left idle at the end of each shard while its last
  long tests ran; each shard's collection of the whole suite costs seconds.
  The job setup each shard repeats comes on top (below).
- **Memory** per shard stayed below the unsharded run's peak (2,610 MiB):
  a shard's workers start the same engines on fewer tests.
- **A cancelled shard fails the merge.** The first attempt at the third
  shard of three was killed before it finished, when the session running it
  hit a time limit. Merging the other two failed with `shard 2: no manifest
  (the shard was cancelled, failed before pytest finished, or did not
  run)` (the merge's wording at the time; it now says `no manifest of this
  run`), and comparing their 20,357 tests with the unsharded run listed the
  5,145 missing ones. The shard was then run again from the start; the
  table holds that run.
- **Shards that planned from different collections fail the merge, even
  when every one passes.** A first attempt at the four shards by function
  ran in the working tree while a test was added to it, so the first shard
  collected 25,502 tests and the other three 25,503, and their plans
  differed. Every shard exited 0, and together they reported 25,504
  results, more than the suite holds; yet 139 tests had run on no shard and
  141 on two. A check of exit statuses alone would have passed that run.
  The merge refused it: the shards disagreed on the collection's size and
  digest, 141 tests were assigned twice, the assignments held 25,363
  distinct tests of 25,502, and the reference comparison listed the 139
  missing ones. That attempt is not in the table. A second attempt, from
  an export of the measured commit (`git archive`) that nothing could
  change during the run, did not finish before the session running it hit
  its time limit, so four shards by function were not measured (below).

### Grouping by module or by function

Grouping by function was not measured on the suite (see the merge
attempts above); only its prediction is below. It would split
`test_declared_order.py`, the module that keeps four shards by module from
balancing, and so balances on paper up to six shards. It would also spread
a module's tests, and with them its module-scoped fixtures and per-process
caches, over more shards, which is the cost the four-shard run by module
already showed for `test_literal_grid.py`. Whether the better balance
outweighs that is unmeasured.

`plan` predicts, from the unsharded run's durations, how far each grouping
can be balanced (summed test time, in seconds; "longest / mean" is 1.000
for a perfect balance):

| Shards | By module, longest (s) | longest / mean | By function, longest (s) | longest / mean |
| --- | --- | --- | --- | --- |
| 2 | 3,462 | 1.000 | 3,462 | 1.000 |
| 3 | 2,308 | 1.000 | 2,308 | 1.000 |
| 4 | 1,907 | 1.102 | 1,731 | 1.000 |
| 6 | 1,907 | 1.653 | 1,154 | 1.000 |
| 8 | 1,907 | 2.204 | 922 | 1.066 |

## Runner minutes

For each matrix entry sharded N ways, a pull-request run spends

    runner minutes = N × S + (sum of the shards' suite times) + M

against `S + T` unsharded, where S is the fixed time of a job that runs
the suite (everything but the suite step), T the unsharded suite's time
and M a merge job's time, a minute or so on a runner that only downloads
reports. Locally, the sum of the shards' suite times was 1.01 T (two
shards), 1.07 T (three) and 1.14 T (four). So each additional shard
adds one S per entry, and four entries (Linux and macOS, each on 3.13 and
3.14) are sharded. S on GitHub was not measured: it includes the cargo
cache restore of about 2.8 GB per entry and `maturin develop`, which took
90 s locally on a cold `target/` (`docs/CI_BASELINE.md`), and it would
include the Rust steps unless they move to a job of their own.

Two further costs are not in runner minutes. macOS runners are scarce:
the Release workflow's macOS jobs already waited an hour or more for a
runner at the median in #434's collection, and sharding the two macOS
entries multiplies their jobs. And a run finishes only when its slowest
shard has, so a slow or queued runner sets the wall time.

## What adopting it would take

The measurements point to this design, for when the evidence below
exists:

- **Durations from a committed report.** CI would plan from a JUnit
  report kept in the repository and refreshed from a `main` run's
  `pytest-linux-py3.13` artifact now and then, rather than downloading the
  latest artifact in every run. Every shard of a run must plan from the
  same file; a download per shard could fetch different artifacts if
  `main` finished a run in between, which the merge would catch but only by
  failing. A stale report costs balance, never coverage: new tests fall
  back to their module's median, and the merge proves exact-once coverage
  whatever the plan.
- **Shards inside each matrix entry**, each `-n 4 --dist worksteal` on
  Linux once #436's worker policy is verified (the measurements here
  assume it), with a merge job per entry that runs `pytest_shard.py merge`
  and uploads the merged report under the artifact name `platform-skips`
  reads today, so that job is unchanged. Every shard and the merge job
  would take the same `--shard-run-id` / `--run-id`, such as
  `${{ github.sha }}-${{ github.run_id }}-${{ github.run_attempt }}`, so
  that artifacts of an earlier attempt cannot stand in for a shard.
- **Two shards first.** They gave nearly all the gain per added runner
  that the local runs show; three and four add a shard each for less.

What is missing before any of it:

- Runs on GitHub's runners: the unsharded and sharded configurations on
  `ubuntu-latest` and `macos-15`, on both Python versions, each at least
  twice, with S measured from the jobs' step times (`tools/ci_baseline.py`).
- The owner's decision on required checks and on the runner-minute target.
- ~~#436's worker policy, verified~~: #472 verified and adopted it
  (`docs/CI_PARALLEL_TESTS.md`), so shards would run in xdist workers as
  measured here.
- Grouping by function measured, if more than three shards are wanted:
  by module, four shards cannot balance.

## Limitations

- One machine, one Python version (3.13), one commit, one run per
  configuration; the shards ran one after another on the same four CPUs,
  so the sharded wall time is computed, not observed. Nothing was measured
  on macOS or on GitHub's runners.
- In-sample prediction: the shards planned from the very run they are
  compared with. Every shard that did not hold `test_literal_grid.py` ran
  within 2% of its predicted summed test time; a plan from an earlier
  commit's report will be less accurate by however much the suite changed.
- Some node IDs name the CPU count: `engine_layout` runs at twice the CPU
  count, so `test_float_min_max.py` and `test_parquet_float_statistics.py`
  collect `[…-8]` on four CPUs and `[…-16]` on eight. A report from a
  machine of another size leaves those tests to the fallback prediction,
  and shards of one run on runners of different sizes would collect
  different suites, which the merge refuses.
- The suite's outcomes were compared with one unsharded run. A test whose
  outcome depends on which tests share its worker would show up only as a
  difference here, and none did, but one run per configuration samples
  few of the possible orders.
