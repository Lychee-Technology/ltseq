# Cross-version benchmarks

`benchmarks/crossver` compares LTSeq builds with each other: a tag with a
commit, a commit with a wheel, a build with itself (#599). It says which
builds ran, whether their results were right, and when a ratio between them
means something. It sets no threshold and approves nothing.

```bash
python benchmarks/crossver/cli.py run \
  --subject old=tag:v0.1.0 --subject new=commit:HEAD --out /tmp/old-new
```

This builds both revisions in release mode (minutes each, once per revision),
measures them in alternation and writes `run.json`, `diff-new.json` and
`diff-new.md`. It needs git, uv and Python 3.13 or later, and cargo when a
revision has to be built. The controller uses the standard library only.

## What is reused from the earlier benchmarks

| Source | Taken from it | Why it is not the foundation itself |
|---|---|---|
| `bench_core.py` | The timed region covers the call and the execution of its result; the engine layout is pinned through #274's hook | It imports the checkout beside it and runs every case in one process, so it cannot measure another build or give a peak per case |
| #395's pilot (`autoresearch/pilot/common.py`, `runner.py`) | Percentiles and the positive-number check, now in `crossver/stats.py` and used by both; no delta when an input is invalid | Its baseline and candidate are runs of one checkout at two times, told apart by `git_sha`, and are not interleaved |
| `benchmark_gate.py` | Nothing: a keep/discard decision needs a threshold, which is out of scope here | It stays the tool for judging one change |
| M0 (#251) | A fresh process per cell, time to the first non-empty batch of the Arrow C stream, the CPU other processes used, medians of raw samples | Its harness was removed with the prototypes (#486) |
| `tests/memory` (#274) | Resetting `VmHWM` to get one run's peak | It checks a budget on the checkout's own build |

The existing commands work as before; see [BENCHMARK.md](BENCHMARK.md) and
[BENCHMARK_AUTORESEARCH.md](BENCHMARK_AUTORESEARCH.md). Example runs are in
[`crossver/results`](../benchmarks/crossver/results/README.md).

## Which build ran

A subject is `LABEL=commit:REV`, `tag:NAME`, `wheel:PATH` or
`wheel-sha256:DIGEST`, and always ends as the SHA-256 of a wheel.

- A revision resolves to a commit SHA, is exported with `git archive` and
  built with the published wheels' flags. The build record holds the
  compiler, release profile, cargo configuration and command. Variables that
  change a build, such as `RUSTFLAGS`, are removed. A dirty working tree is
  not an input: commit first. Each build starts from an empty cargo target
  directory. A shared one would save minutes, but cargo then took one
  revision's extension for another's while this harness was being written.
- A wheel's members are checked against its `RECORD`. A wheel does not say
  which commit or flags it was built from, so both are reported as not
  recorded, unless this store built that very wheel.

Published wheels are built in a manylinux container. To measure what users
install, give the published wheel, not its tag.

Each wheel gets an environment of its own with the dependencies locked in
`crossver/requirements.txt`. Each measured process starts with `python -I`
outside the checkout. Before importing `ltseq` it compares every file of the
installed package with the wheel and looks for a second `ltseq` on
`sys.path`; afterwards it checks where the loaded modules, the extension
included, came from. A difference is an environment mismatch, and nothing is
timed.

Wheels, builds, environments and datasets are kept in `~/.cache/ltseq-bench`
(`--store`). It can be deleted at any time, at the cost of building again and
of wheels that `--like` can no longer find.

## The suite interface

A suite is a module in `crossver/suites` that defines `SUITE`; `api.py`
documents the types. A workload has a **contract**, which names what its result
means, and **adapters**, each a way to get that result from a build. A build
runs the first adapter it supports. A contract comes with an independent
answer, computed with numpy and pyarrow in an environment without LTSeq.

A renamed method needs a second adapter of the same contract. A method that
now returns something else needs a new contract.

A dataset is generated from a seed, and its file and its rows are frozen by
digest. A regenerated file that differs is refused, before anything runs. To
freeze a new dataset, run it with any digest and copy the ones the refusal
prints, after checking the data.

The digest of the suite module and of the harness files it runs with is part
of every run. After any edit to them, earlier runs are no longer comparable
and baselines must be measured again.

`foundation` has six workloads at 1,000,000 and 10,000 rows. They cover the
execution shapes the harness must handle, not LTSeq's operators, which BENCH-02
to BENCH-05 add.

## What a run measures

A block goes through every workload once; within it, the subjects of one
comparison run back to back, and who goes first rotates by block. Each step is
a new process: import, set up, warm up, then timed trials. The defaults are 4
blocks of 5 trials after 2 warm-ups. All raw samples are kept.

| Metric | Meaning |
|---|---|
| `setup_s` | Opening the input and declaring its order, once per process |
| `plan_s` | The LTSeq calls that build the query. Includes whatever a build executes at the call |
| `execute_s` | Draining the Arrow C stream, or the call that returns the scalar. Includes DataFusion's own planning |
| `wall_s` | `plan_s` + `execute_s` |
| `cpu_s` | CPU time of all threads over the same region |
| `first_output_s` | From the start of the call to the first non-empty batch |
| `peak_rss_bytes` | The process's peak RSS during the trial, its result included. Linux resets the counter for each trial; macOS cannot, so only the first trial has a value, which also covers import, setup and warm-ups |
| `rows_per_s` | Input rows over the median wall time |
| `other_cpu_cores` | CPU that other processes used during the trials, in cores (Linux). Distrust a run where it is not close to 0 |

The Parquet file is in the page cache after the warm-ups, so these are
warm-cache figures.

Not measured, because no build reports it: physical planning time apart from
execution, per-operator rows, time and spills, which kernel ran or why it
declined, and bytes read. `export` lists each one with its reason.

Results are checked outside the timed region. Every trial's result is
digested, and the last one, which was timed, is compared with the independent
answer. A sum of floats, whose last digits depend on the order of the
additions, is compared within the workload's tolerance instead.

## The two lanes

- **Equivalent**: every build answers the workload's contract at one pinned
  partition count and batch size (`--target-partitions`, `--batch-size`).
- **Defaults**: every build runs its own preferred adapter at its own default
  layout.

They have separate tables because they answer different questions: whether the
engine got faster, and what a user sees after upgrading. Do not compare
figures across them.

## Statuses

| Status | Meaning | Ratio |
|---|---|---|
| `comparable` | Same contract, same adapter, both validated | yes |
| `equivalent_adapter` | Same contract through different adapters, both validated | yes, and the report names them |
| `changed_semantics` | The builds answer different contracts | no |
| `unsupported` | A build has no adapter for the contract, or its layout cannot be pinned | no |
| `unverified` | The contract defines no single answer | no |
| `wrong_result` | A result differs from the independent answer or between trials | no |
| `execution_failure` | The process raised, crashed or ran out of time | no |
| `environment_mismatch` | A build could not be installed or was not the one imported, or host, dependencies, data, suite, warm-ups, trials or pinned layout differ | no |

One bad process is enough to suppress a workload's ratios. A difference in
compiler is not a mismatch, since it belongs to the build; the report shows
each side's.

An input that names no usable build (an unknown revision, a damaged wheel)
stops the command with exit status 2 before anything is measured.

## Baselines

Prefer to measure the base again in the same run, interleaved with the
candidate: two runs also differ by whatever changed on the machine between
them. A saved baseline is for following one build over time.

```bash
python benchmarks/crossver/cli.py baseline save release DIR/run.json --subject old --reason "v0.1.0"
python benchmarks/crossver/cli.py compare NEW/run.json --baseline release --candidate new
python benchmarks/crossver/cli.py baseline history release
```

**Choose** the latest release tag to report what users gain by upgrading, and
the merge base to judge a branch. Before trusting a small ratio, give the base
build a second label in the same run: the diff of those two is the noise. A run with a wrong or failed result in the equivalent lane is refused
as a baseline.

**Replace** a baseline when a release supersedes it, or when the machine, the
locked dependencies or the suite change, after which it would only give
`environment_mismatch`. Never replace it because a candidate looks slow.
`--replace` with a `--reason` appends to the history; the old run stays, and
an edited one is refused. Baselines are kept in the store unless `--root`
names another directory.

## Replaying

`run.json` holds everything a diff is computed from, without host names or
local paths.

```bash
# The diff is what the run gives: exit 0, or 1 if it is not
python benchmarks/crossver/cli.py compare DIR/run.json --base old --candidate new --check DIR/diff-new.json
# Measure the same builds with the same plan again
python benchmarks/crossver/cli.py run --like DIR/run.json --out DIR2
```

`--like` rebuilds a commit where the store lacks it, and needs the store that
holds the wheel for a build given as a wheel. A rebuilt wheel can differ in
its bytes; its digest says so.

## Using the results elsewhere (#230)

`cli.py export DIR/run.json` prints one flat record per subject, lane and
workload (`ltseq-crossver-flat/1`): identity, contract, adapter, status, the
median of each metric, and under `missing` the reason for each metric that is
null. The format was designed from the epic's description in
[ADR 0019](adr/0019-pipeline-compilation.md), not from #230's own
requirements. If they differ, `compare.flatten` is the one function to change.
