# Cross-version benchmarks

`benchmarks/crossver` compares SeqFrame builds with each other: a tag with a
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

A build from before the project's rename (#606), such as `v0.1.0`, is the
distribution `ltseq` with the class `LTSeq`. The harness accepts both names and
gives each adapter the build's own class, so the example above compares across
the rename. The store's default path and the schema names in the JSON files keep
`ltseq`, so that earlier builds, runs and baselines stay usable.

A subject is `LABEL=commit:REV`, `tag:NAME`, `wheel:PATH` or
`wheel-sha256:DIGEST`, and always ends as the SHA-256 of a wheel.

- All revision names are resolved before the first build. Repeated names
  share one resolution, even if a tag or `HEAD` moves during the run. Git
  ignores inherited repository settings and replacement objects. Each
  commit is exported with `git archive` and
  built with the published wheels' flags. The build record holds the
  compiler, release profile, cargo configuration and command. Variables that
  change a build, such as `RUSTFLAGS` and `CC`, are removed. Cargo's `config`
  takes precedence over `config.toml`. The recipe includes the names and
  combined digest of `[env]` settings; it refuses `include` because the
  harness cannot describe the effective configuration in that case. A dirty working tree is
  not an input: commit first. Each build extracts the commit again, so files
  left by an earlier attempt are not an input either. A finished build is
  reused as its wheel, after its record is checked against the recipe (commit,
  compiler and flags) whose digest names it. A record in another's place is
  refused; delete it to build again. Each build also starts from an empty cargo target
  directory. A shared one would save minutes, but cargo then took one
  revision's extension for another's while this harness was being written.
- A wheel's members are checked against its `RECORD`. The install filename
  comes from its metadata, so a renamed file works too. A wheel does not say
  which commit or flags it was built from, so both are reported as not
  recorded, unless this store has build records for it and all of them name one
  commit. With `run --like`, the commit the saved run states chooses among
  records that name several. Looking that up checks
  every build record in the store in the same way.

Published wheels are built in a manylinux container. To measure what users
install, give the published wheel, not its tag.

Each wheel gets an environment of its own with the dependencies locked in
`crossver/requirements.txt`. Each measured process starts with `python -I`
outside the checkout. Before importing `seqframe` it compares every file of the
installed package with the wheel and looks for a second `seqframe` on
`sys.path`; afterwards it checks where the loaded modules, the extension
included, came from. A difference is an environment mismatch, and nothing is
timed.

**Deleting the store also deletes every baseline and its history under the
default root.** The store (`--store`, normally `~/.cache/ltseq-bench`) holds
`baselines/`, copies of runs and unvalidated measurements, as well as wheels,
build records, environments and generated datasets. Use the same durable
`--root` outside the cache for `baseline save`, `baseline history` and
`compare --baseline` if you need baselines to survive cache eviction. Back
up existing baselines and any irreplaceable wheels before clearing the store.
Stop all users of the store first. Rebuilding a revision can produce a
different wheel.

Several commands may use one store
at the same time: each build has its own working directory, the first of two
builds of one recipe is the one recorded, and an environment or a catalog file
is made by one command while the others wait. Do not measure while another
command builds.

## The suite interface

A suite is a module in `crossver/suites` that defines `SUITE`; `api.py`
documents the types. A workload has a **contract**, which names what its result
means, and **adapters**, each a way to get that result from a build. A build
runs the first adapter it supports. A contract comes with an independent
answer, computed with numpy and pyarrow in an environment without SeqFrame.

Before it chooses an adapter, every process runs the same small query, whatever
the build, lane and workload, and waits 50 ms for the engine's threads to start.
So `setup_s` does not include starting the engine. Otherwise a build whose probe runs a query would
have the engine's first use before `setup_s` is timed, and one whose probe does
not would have it inside. Only adapters that the lane can choose are probed.

A renamed method needs a second adapter of the same contract. A method that
now returns something else needs a new contract.

A dataset is either generated or taken from the dataset catalog. A generated
one is made from a seed, and its file and its rows are frozen by digest. A
regenerated file that differs is refused, before anything runs. To freeze a new
dataset, run it with any digest and copy the ones the refusal prints, after
checking the data.

The digest of the suite module and of the harness files it runs with is part
of every run. After any edit to them, earlier runs are no longer comparable
and baselines must be measured again.

`foundation` has six workloads at 1,000,000 and 10,000 rows. They cover the
execution shapes the harness must handle, not SeqFrame's operators, which BENCH-02
to BENCH-05 add. `public` has three workloads on public data, at 100,000 and
3,066,766 rows.

## Data from the dataset catalog

[`ltseq-benchmark-datasets`](https://github.com/Lychee-Technology/ltseq-benchmark-datasets)
owns the manifests and preparation tools of public data. A suite names one
prepared file of it with `api.CatalogDataset`: the catalog's full commit SHA,
the snapshot (the dataset's version), dataset, profile and variant, and the
canonical digest of the manifest. The manifest states every other digest, so
the suite repeats none.

```bash
python benchmarks/crossver/cli.py run --suite public --workload '*_small' \
  --subject old=tag:v0.1.0 --subject new=commit:HEAD --out DIR
```

Before any build is measured:

1. The manifest is read from the pinned commit, not from a working tree. Its
   digest must be the pinned one and the one in the catalog's own index.
2. The upstream files in the cache must have the manifest's digests.
3. The prepared file is used if it is in the cache. If not, the pinned commit's
   own tool gets it, in the environment that commit locks. It downloads the file
   from the catalog's release, or prepares it from the upstream files; the bytes
   then depend on the DuckDB that writes them.
4. The prepared file must have the manifest's digest. It is checked again after
   the last trial.

A mismatch ends the command with exit status 2. The file at fault is named and
kept, and nothing is replaced by other data. Fetching and preparing happen
before the first process of a build starts, so they are in no timing; what they
took is under `preparation` in the run.

A file downloaded from the release leaves no upstream file in the cache, so step
2 has nothing to check. The source digests in the run and the report are always
what the manifest states. `sources_checked` under `preparation` names the
upstream files whose bytes were checked, and is empty if none were; `obtained`
says how the tool got the file.

The commit comes from the catalog's repository, or from a local clone with
`--catalog CLONE`, and stays in the store. Files are kept in the cache of the
catalog's own command, `~/.cache/ltseq-benchmark-datasets` (`--dataset-cache`).
With `--offline` neither is fetched: the commit must be in the store or the
clone, and the prepared file in the cache. An upstream file alone is not enough
for the released datasets: by default the tool asks for the release, and refuses
when it may not download. It does not cover building revisions.

`run.json` records the pin, snapshot, profile and variant, the digest of each
upstream file, the digest of the prepared file, its schema, layout and order.
The report and the export name them too.

`public` pins `9aaaeba`, the commit of the catalog's release
[`v0.1.0`](https://github.com/Lychee-Technology/ltseq-benchmark-datasets/releases/tag/v0.1.0).
A released snapshot does not change, so other data means another snapshot. To
move to one, change `commit`, `snapshot` and `manifest_digest` in
`suites/public.py` together and measure again.

## What a run measures

A block goes through every workload once; within it, the subjects of one
comparison run back to back, and who goes first rotates by block. Each step is
a new process: import, set up, warm up, then timed trials. The defaults are 4
blocks of 5 trials after 2 warm-ups. All raw samples are kept.
On Linux `--cpus` must be a subset of the caller's allowed CPUs, including
when replaying a saved plan. The worker checks the assignment before import.

| Metric | Meaning |
|---|---|
| `setup_s` | Opening the input and declaring its order, once per process |
| `plan_s` | The SeqFrame calls that build the query. Includes whatever a build executes at the call |
| `execute_s` | Draining the Arrow C stream, or the call that returns the scalar. Includes DataFusion's own planning |
| `wall_s` | `plan_s` + `execute_s` |
| `cpu_s` | CPU time of all threads over the same region |
| `first_output_s` | From the start of the call to the first non-empty batch |
| `peak_rss_bytes` | The process's peak RSS during the trial, its result included. Linux resets the counter for each trial; macOS cannot, so only the first trial has a value, which also covers import, setup and warm-ups |
| `rows_per_s` | Input rows over the median wall time |
| `other_cpu_cores` | CPU that other processes used during the trials, in cores (Linux). Distrust a run where it is not close to 0 |

The Parquet file is in the page cache after the warm-ups, so these are
warm-cache figures. Keep the store on the same filesystem when comparing
peak RSS across runs: the run does not identify that filesystem.

Not measured, because no build reports it: physical planning time apart from
execution, per-operator rows, time and spills, which kernel ran or why it
declined, and bytes read. `export` lists each one with its reason.

After reading each peak, the worker writes that trial's result to a scratch
file outside the timed region. Allow space for all trials of a process and
the distinct results of earlier processes. Only after the last trial does
the worker digest the files, so memory retained by sorting and hashing cannot
raise the next peak. Every trial's result is digested,
and each distinct one is compared with the independent answer, so no trial's
time is used without its result being judged. A sum of floats, whose last
digits depend on the order of the additions, can give every trial a digest of
its own; its float columns are compared within the workload's tolerance and its
other columns exactly. That tolerance is a relative 1e-11, and no absolute one, for both workloads
that sum floats. The largest deviation measured on their four files was 8.1e-13, and
leaving out any one nonzero row exceeds 1e-11. The bound for one long naive
sum is about 1e-10, so a correct engine that adds in an unlucky order could
in principle be called wrong; look at the size of the deviation first. `results` in the run says which trials returned what, and
the verdict.

The report (`ltseq-crossver-diff/3`) shows the trial median and quartiles
for each side, and the highest `other_cpu_cores` seen on each side. For
interleaved measurements it divides the candidate median by the base median
**within each block**, then takes the median of those ratios. This pairs
nearby measurements when the machine speeds up or slows down. The wall
range spans those same ratios. A metric without a positive median on both
sides of a block has no ratio for that block. Separate runs have no pairing:
their ratio uses the two overall medians. Each side names its suite, plan
and omitted lanes and workloads. Only shared lanes and workloads get rows.
To measure A/A, give the same build two labels; a single set of samples
cannot be compared with itself.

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
| `wrong_result` | The result of at least one trial differs from the independent answer | no |
| `execution_failure` | The process raised, crashed or ran out of time. Not a full disk that stops the harness's own files: that ends the command with exit status 2 | no |
| `environment_mismatch` | A build could not be installed or was not the one imported, or two runs differ in host, dependencies, data, suite, warm-ups, trials or the layout they pin | no |
| `invalid_record` | What the run holds of a build for this workload is not whole, or the two builds' records contradict each other; see [What a saved run must hold](#what-a-saved-run-must-hold) | no |

A build that cannot report its layout can only be in the defaults lane.

One bad process is enough to suppress a workload's ratios. A difference in
compiler is not a mismatch, since it belongs to the build; the report shows
each side's.

An input that names no usable build (an unknown revision, a damaged wheel) or
data that is not the pinned data stops the command with exit status 2 before
anything is measured, and wheels given by path or digest are checked before the
first build. So does a `--workload` pattern that matches no workload, even if
another one does, and a saved run that is not whole.

## What a saved run must hold

`crossver/record.py` defines the whole of `run.json` in one place: every field of
the suite, data, host, plan, subjects and observations, its type, and when it may
be `null`. `compare`, `export`, `baseline`, a stored baseline and `run --like` all
read a run through it, once, and there is no way to give them an unchecked one. A
field without a definition is refused too, so one that is added has to be defined.

What a subject must record depends on how it was asked for and on whether it
could be installed. Every one has its version and the digests of its wheel and
extension. A revision has its commit and build record, which must agree with
them. A wheel from elsewhere has `null` for both, with a note. A subject whose
processes answered has its interpreter and dependencies.

There are three outcomes:

- **The run is refused**, with exit status 2, if anything but its observations is
  missing, malformed or contradicts the rest, or if an observation is of no
  subject in the run.
- **One subject's observations are not whole.** Only what uses them is an
  `invalid_record`; the other subjects still compare. This is so when a block is
  missing, repeated or not in the plan, when a process has no final outcome or
  lacks a field of the outcome it has, and when its samples, results and verdicts
  do not fit each other. It is also so when a process did not run what was asked:
  its adapter or contract is not one the suite declares for the workload and
  lane, or its engine layout is not the plan's pin (the build's own default in the
  defaults lane). An observation that names no lane or workload of the plan spoils
  its whole subject. So does a build that contradicts itself, for every workload
  and lane that speaks of the matter.
- **Two subjects are whole but contradict each other.** The run cannot show which is
  wrong, so there is no ratio between them (`invalid_record`), and neither becomes a
  baseline. The export keeps the metrics of both and names the other under
  `contradicted_by`. A pair that agrees is not affected by a third subject. Two runs
  on the same data and suite are held to this too.

What must agree is this. A question is a workload with its contract.

- **One digest, one answer.** The digest of a result covers its number of rows, so
  within a question the same digest has the same number of rows and the same verdict
  in every block, lane and subject.
- **One right answer.** All valid results of a question have the same number of rows
  and, unless the workload declares `float_rel_tol`, the same digest. The
  digest and reference treat both signs of zero as equal and NaNs as equal
  to one another. Nulls remain distinct from NaNs.
- **One build, one choice.** A build has the same default engine layout in every
  process of both lanes, and in one lane runs a workload through one adapter and
  contract at one layout. It supports a workload in every block or in none.

A value that is `null` in both of two runs is not taken as equal: if neither could
find out its CPU model, they are not known to share one, and the comparison is an
`environment_mismatch`. "Same build" means that both wheels have the same digest.

`run` holds its own output to the same definition: the suite, data, host, plan and
subjects before the first measured process, each process as it ends, and the
whole at the end. So a field the harness stops writing fails in the run that
drops it. A record that fails only at the end, such as one with a build that
contradicts itself or another, is kept under `refused` in the store and is not
a run.

**The limit of this.** An accepted run is complete, well formed and consistent with
its own plan and suite. It is not protected against someone who edits it into a
different run that is also complete and consistent: `run.json` is neither signed
nor sealed. Only a saved baseline is checked against the digest it was saved with.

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
build a second label in the same run: the diff of those two is the noise. A
run with a wrong, failed, incomplete or contradicted result of that build in the
equivalent lane is refused as a baseline, and so is one without a single valid
result of that build in either lane, since no later run could be compared with
it. Single unsupported workloads are allowed. The valid result may be in the
defaults lane alone, because a build that cannot pin its layout is `unsupported`
throughout the other.

**Replace** a baseline when a release supersedes it, or when the machine, the
locked dependencies or the suite change, after which it would only give
`environment_mismatch`. Never replace it because a candidate looks slow.
`--replace` with a `--reason` appends to the history; the old run stays, and
an edited one is refused. That holds for saving too: if the baseline already has
a file for this run and its bytes were changed, the save exits 2 and leaves that
file and the history as they are, so the current baseline stays current. Move the
changed file away to save the run again. Baselines are kept in the store unless
`--root` names another directory.

Saves of one name take turns, also between processes: each waits for the lock on
`.lock` in the baseline's directory. So of several first saves one succeeds and
the others need `--replace`, and every save that succeeds is in the history. The
lock ends with the process that holds it; leave the empty file where it is.

## Replaying

`run.json` holds everything a diff is computed from. Before writing it, the
controller redacts path prefixes for the store, repository and home directory
in strings and names, wherever in a text they begin, except for `/`. A home
directory or checkout directly under `/`, such as `/app`, is only replaced where a
path can begin, since those letters also end other names. Inspect diagnostics for other local paths
before publishing.

```bash
# The diff is what the run gives: exit 0, or 1 if it is not
python benchmarks/crossver/cli.py compare DIR/run.json --base old --candidate new --check DIR/diff-new.json
# Measure the same builds with the same plan again
python benchmarks/crossver/cli.py run --like DIR/run.json --out DIR2
```

`run` checks output names and tests a write in the output directory before
building. It stages the suite, worker, reference and dependency lock together.
After each block it saves the raw observations so far under `pending/` in
the store, and names that file if the run then fails or is interrupted: a full
disk costs the block it happened in and not those before. These are diagnostic
only: nothing in them is validated, they have a separate schema and cannot
be compared or used as baselines. A successful validation replaces the need
for that checkpoint: the controller keeps the checked file in
`runs/<sha256>.json`, logs its path, then removes the checkpoint. If publishing
`run.json` fails, copy that checked file to a new directory to replay it.

`run` and `compare --out OUT` never overwrite a file. If `run.json`, a diff's
JSON or its Markdown is already there, they exit 2 and write nothing: the file
could be the run the diff is computed from. Delete an old diff to write it again.
A file that appears while they work is not replaced either: `run` then exits 2
without its `run.json`, or with it but without the diff whose name was taken.
Runs, diffs, baselines, build records and stored wheels are all written by
`crossver/output.py`, through a new temporary file with a random name
(`.*.partial`); of these only a baseline's `history.json` is ever replaced. The
checkpoint of a run in progress is replaced too, by that run.
Use a filesystem with hard links for atomic publication: without them the
exclusive-create fallback can leave an incomplete file after interruption.

`--like` uses the exact stored wheel when present. Otherwise it needs a known
commit to rebuild. If a build record points to a missing wheel, restore the
wheel or remove the named build record first. `--like` supplies the whole
plan; omit `--suite`, `--workload`, `--lane`, layout and repetition options.
`--timeout` is a finite positive number of seconds. `compare --check` and
`--out` are alternatives, as are `--baseline` and `--base`.

## Using the results elsewhere (#230)

`cli.py export DIR/run.json` prints one flat record per subject, lane and
workload (`ltseq-crossver-flat/2`): identity, data and where it is pinned, contract, adapter, status, the subjects
that contradict it (`contradicted_by`), the median of each metric, and under `missing` the reason for each metric that is
null. The format was designed from the epic's description in
[ADR 0019](adr/0019-pipeline-compilation.md), not from #230's own
requirements. If they differ, `compare.flatten` is the one function to change.
