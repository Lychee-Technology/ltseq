# Reusing one test build across CI jobs

Issue #440 (CI-07 of EPIC #433) asked for a prototype of building the
extension once and reusing it in other jobs of the same commit: the Linux
3.13 suite, the memory harness, and future shards of the suite. The reused
artifact has to be shown to be the right one (provenance, ABI,
architecture, profile, features, a clean import path, checksums and
integrity), with no cross-commit reuse and no debug build substituted for a
release build. The comparison has to cover total and critical-path time,
transfer included. The Rust tests and the release workflow's sdist build stay
as they are.

This page records what was built, what was measured locally, why `ci.yml`
does not change yet, and what a run on GitHub has to show before it does.

## Decision: `ci.yml` unchanged; a manual probe workflow

`ci.yml` keeps building the extension in every job that runs Python, as
#435 left it. This change adds:

- `tools/ci_wheel.py`. The producer job uses it to build the wheel and
  record its provenance in one command (`build`), so the profile and
  features recorded are the ones maturin was given. A consumer job uses it
  to refuse any wheel that is not exactly what it would have built
  (`verify`), and to check after the install that Python imports that
  wheel (`check-import`).
- `.github/workflows/wheel-reuse-probe.yml`, which runs when dispatched by
  hand, and on a pull request that changes its own files (the workflow,
  `tools/ci_wheel.py`, `tools/wheel_probe_report.py`). One run holds ci.yml's
  Linux 3.13 work in both layouts, on one commit and timed from one start.
  Reuse: `build-wheel` builds the Linux 3.13 debug wheel; `from-wheel` runs
  the memory harness from it, and when the `suite` input is set (a pull
  request run always sets it), `build-and-test`'s Python steps too (pyright,
  the suite, the tutorials), in jobs that have no Rust toolchain and no
  cargo cache; with `suite`, `rust-checks` runs `build-and-test`'s Rust
  steps in a job of their own. Today's layout: `memory-harness-built-here`
  is ci.yml's `memory-harness` and, with `suite`, `suite-built-here` is
  ci.yml's `build-and-test` for 3.13, each step for step, with the cargo
  cache read but not saved. The probe gates nothing, is not a push trigger,
  and saves no cache.
- `tools/wheel_probe_report.py`, which reads a probe run's jobs from the
  API and compares the two layouts, and reads from the jobs' logs the cargo
  cache state of each job that restores one, the producer's included
  ([What a run on GitHub has to show](#what-a-run-on-github-has-to-show)).

The local run below shows that the mechanism works end to end. A debug
wheel built by `maturin build` holds exactly the library
`maturin develop` builds. The consumer's checks pass on it and refuse each
substitution the issue lists. The memory harness and the whole suite pass
from the installed wheel. The local run does not show that reuse saves
time in CI, for three reasons.

**The transfer is the unknown.** The wheel is 212 MiB. Uploading it from
one runner and downloading it on another was not measured. Everything a
consumer does besides that took about 12 s locally.

**`needs:` waits for a whole job.** A consumer cannot start once
`build-and-test (3.13)` has finished its build step. It starts only after
that job's suite has run too. Reuse therefore needs a build job of its own,
and putting that job in front of the Linux 3.13 suite changes `ci.yml`'s
job graph. If the suite job keeps its Rust steps, its critical path only
grows: a job start, an upload, a download and the checks, in exchange for
the build it no longer does. It shortens only if the Rust steps (fmt,
clippy, `cargo test`, the m0 build) move to a job of their own, beside the
suite. That adds and renames checks, which is a required-check policy
decision #433's guardrails leave to the maintainers.

**The memory harness is off the critical path today.** It runs beside the
suite, so reusing a build there saves runner minutes and one cargo cache
entry per lockfile, but not wall time. Whether the minutes saved (a Rust
toolchain install, a cache restore, a build) exceed the transfer is what the
probe measures.

So the prototype is a workflow that runs by hand or on a pull request that
changes it, not a change to `ci.yml`. The adoption criteria are under
[What a run on GitHub has to show](#what-a-run-on-github-has-to-show).

## What a consumer checks

The artifact moves between jobs of one workflow run. The checks are there
to catch a wrong or damaged artifact: a wheel of another commit, profile or
interpreter, bytes changed in transfer, an import that silently falls back
to the checkout's sources. They do not defend against a job that can write
this run's artifacts. Such a job already runs the code under test, and the
manifest is not signed.

| Requirement | How it is checked |
| --- | --- |
| Same commit, no cross-commit reuse | The manifest records the commit and its tree, and the producer refuses a checkout whose tracked files differ from its commit, or a run whose `GITHUB_SHA` is another commit. `verify` requires that commit and tree to be this checkout's and `GITHUB_SHA`, and this checkout to be clean. It also requires the wheel's Python files to be this commit's, file for file, with none missing and none extra. The probe's `download-artifact` step names no `run-id`, so it can read only this run's artifacts, and `verify` also requires the run ID to be this job's. |
| Same dependencies | The manifest records `Cargo.lock`'s SHA-256; `verify` compares it with this checkout's. |
| Profile, no debug-for-release substitution | `build` runs maturin in the profile it records (debug, or `--release`; no other), and refuses a wheel whose extension is not, byte for byte, the library cargo left in `target/<profile>/`. `verify` requires the profile the job tests (`debug` by default) and refuses a debug wheel where `release` is asked for, and the other way round. Release wheels are never taken from CI: `release.yml` builds them from the sdist in clean containers, reads no cache and downloads no artifact of another workflow. |
| Features | There is one way to make a manifest: `build`, which runs `maturin build` itself with `--features` naming `pyproject.toml`'s `[tool.maturin]` features plus any extra ones, and records exactly that set and the command. A wheel built any other way, say with `--features m0`, gets no manifest, since `build` builds into a new or empty directory only. It refuses the settings that would change the build without its command line saying so: `RUSTFLAGS`, `CARGO_ENCODED_RUSTFLAGS`, `CARGO_BUILD_RUSTFLAGS` and `CARGO_TARGET_<triple>_RUSTFLAGS` (any of which can set `--cfg feature="m0"`), `CARGO_PROFILE_*`, a compiler or wrapper (`RUSTC`, `RUSTC_WRAPPER`, ...), `CARGO_BUILD_TARGET`, `MATURIN_PEP517_ARGS`, and a cargo configuration file, the checkout's or cargo's home, that sets `build.rustflags`, `target.<t>.rustflags`, the target, the compiler or a profile. `verify` requires the job's feature set, and the recorded command to be the one `build` runs for the recorded profile and features. |
| ABI and architecture | The wheel's Python and ABI tags must both be this interpreter's (`cp313`), so an `abi3` wheel or another Python version's is refused. Its platform tag must be this OS and architecture. The interpreter and machine that built it, the runner OS and architecture, and the runner image (`ImageOS`) must match this job's. A 3.13 wheel therefore never serves the 3.14 jobs, and a Linux wheel never serves macOS. |
| Checksums and integrity | `verify` compares the wheel's name, size and SHA-256 with the manifest. It checks every member against the wheel's own `RECORD` (SHA-256 and size), which also catches a CRC error. It refuses members missing from `RECORD`, `RECORD` entries without a member, members outside the install root, and any file outside `ltseq/` and the wheel's `.dist-info`, such as a stray top-level module. |
| Clean import path | As in `release.yml`, the checkout's `py-ltseq/ltseq` becomes a link to the installed package, since pytest puts `py-ltseq/` on `sys.path` and some tests read the sources by path. `check-import` runs with `py-ltseq/` first on `sys.path`, as pytest does. It requires `ltseq` and its extension to load from this environment's site-packages through that link, the extension to be the manifest's by hash, and no second `ltseq_core` extension in the package. It runs after the install and again after the last test step, after `uv sync --check` has confirmed nothing resynced the environment. |

`py-ltseq/tests/test_ci_wheel.py` builds small wheels and checkouts and
checks each refusal. It also checks the probe's shape: its triggers are
dispatch and a pull request touching its own files, it saves no cache, it
verifies before it installs, its consumers run no cargo or maturin, and
each of its four jobs that restore a cargo cache, `build-wheel` included,
ends by printing ci.yml's `ci-metrics:` line.

## Local measurement

One machine, one session: Linux x86-64, 8 CPUs, 23 GiB of memory, a ZFS
disk; rustc 1.97.1, Python 3.13.18, maturin 1.14.1, uv 0.13.10. The commit
was `062166d0edfcc07f2db287e495eb52df7167a08c` (`main` at the time), with
this change's tool present but uncommitted. The tool reads only tracked
files, so the wheel and manifest are the commit's. The consumer was a
separate clone of the same commit with its own environment, as a job on
another runner would be. Most figures are from one or two runs. The
producer was then two steps, `maturin build` and a `manifest` command; the
`build` rows were measured later, on the same machine, at
`aa70f575462bf7939ac4374a5a4e50b14bd33db6`, the commit that made them one.

| Step | Time | Size |
| --- | --- | --- |
| `maturin develop --locked`, empty `target/`, warm registry | cargo: 118 s (265 crates) | `target/` 5.1 GiB |
| `maturin develop --locked` after touching the Rust sources (ltseq_core only) | 13.7 s | |
| `maturin build --locked --out dist` after it (nothing to compile; packs the wheel) | 22.5, 21.4, 21.2 s | wheel 212 MiB; extension 1.24 GiB |
| the same with `--compression-method stored` | 11.1 s | wheel 1.25 GiB |
| re-deflating the wheel at level 6, as `upload-artifact` does by default | 3.8 s | 1.7% smaller |
| `ci_wheel.py manifest` (since replaced by `build`) | 7.8, 7.7 s | |
| `ci_wheel.py build --out DIR`: `maturin build --locked --features pyo3/extension-module` (nothing to compile) and the manifest | 29.6 s | |
| the same with `--features m0` (rebuilds ltseq_core); a default `verify` refuses the wheel, `verify --features m0` accepts it | 57.9 s | |
| `uv sync --locked --group dev --no-install-project` in the consumer (warm uv cache) | 22.3 s | |
| `ci_wheel.py verify` | 5.3, 5.2 s | |
| `uv pip install --no-deps` of the wheel | 4.2 s first, then 1.9, 1.9 s | |
| `ci_wheel.py check-import` | 2.5–2.7 s | |
| memory harness from the installed wheel | 134 s: 16 passed, 2 xfailed | |
| the whole suite from the installed wheel, `-n 6 --dist worksteal` | 990 s: 25,395 passed, 76 skipped | |

What the figures show:

- **The wheel is the develop build.** The extension in the wheel
  `maturin build` packed was byte-identical to `target/debug/libltseq_core.so`
  and to the one `maturin develop` had put in the package, so the
  manifest's profile check passed. Two `maturin build` runs of the same tree
  produced wheels that differ only in their CycloneDX SBOM (a timestamp) and
  so in `RECORD`. A wheel's identity is therefore the hash recorded when it
  was built; rebuilding and comparing would not work.
- **The consumer's own cost is small.** Verify, install and both import
  checks took about 12 s, on top of the `uv sync` every Python job already
  runs. The producer adds about 30 s of packing and manifest (`build`) to
  a build it would do anyway; naming pyproject.toml's feature on maturin's
  command line compiled nothing, so it is the build `maturin develop`
  makes. Most of the packing is deflating a 1.24 GiB
  file. A stored wheel packs in half the time but is six times larger to
  move, so the probe deflates it, uploads it with `compression-level: 0`,
  and leaves the trade-off to the transfer measurement.
- **The suite runs unchanged from the wheel.** Every skip reason was one
  the suite already has (the #460 heartbeat timing, `duckdb` and `psutil`
  missing from the `dev` group, the macOS ACLs, `m0`, the unimplemented
  window cases and #239). None was about the install. The same session made
  no run with the `maturin develop` build to compare skip counts against.
- **What a consumer avoids.** Here, a build of 14 s (ltseq_core only) to
  118 s (cold). #439 found that every stable compiler release turns the
  cached build cold until `Cargo.lock` next changes (`docs/CI_RUST_CACHE.md`).
  On GitHub it also avoids installing a Rust toolchain and restoring a cargo
  cache entry. For the memory harness that entry is a separate one per
  lockfile, which no longer needs room in the 10 GB quota. None of these
  were measured on GitHub's 4-vCPU runners.

## Where reuse could pay

- **The memory harness.** It is the simplest consumer. It runs no Rust
  step, so the probe's `from-wheel` job is all of it. It stays off the
  critical path as long as the build job, the transfer and the harness
  together take less time than the Linux 3.13 suite. Locally they took
  3 to 5 minutes without the transfer, warm or cold, against a suite of
  tens of minutes. The probe shows
  whether it costs fewer runner minutes than building in place.
- **Shards of the suite.** If the suite is split across jobs (#436 measured
  workers inside one job; `docs/CI_PARALLEL_TESTS.md`), N shards would
  otherwise each restore a cache and build: N builds against one build and
  N downloads. That is where reuse saves the most, and the probe's `suite`
  entry is the shape of a shard. No sharding is adopted.
- **The Linux 3.13 suite job.** See the decision above: it pays only with
  the Rust steps in a job of their own, which changes the checks.
- **Not reusable:** the 3.14 jobs (another ABI; an `abi3` build is the
  separate OD-L3 experiment in `release.yml`) and the macOS jobs (another
  platform). Each would need its own producer.

## What a run on GitHub has to show

The local figures above have no transfer, no GitHub runner and no job
start-up in them, so they are not the comparison the issue asks for. The
probe is built to supply it from one run: both layouts of ci.yml's Linux
3.13 work run in that run, on the same commit, with the same cargo cache
entries to read, so their times share a start and differ only in the
layout.

| | Today (built here) | Reuse |
| --- | --- | --- |
| Memory harness | `memory-harness-built-here`: ci.yml's `memory-harness`, step for step | `build-wheel`, then `from-wheel (memory)` |
| Linux 3.13 suite (with `suite`) | `suite-built-here`: ci.yml's `build-and-test` for 3.13, step for step: Rust steps, build, pyright, the suite, the tutorials | `build-wheel`, then `from-wheel (suite)`: pyright, the suite, the tutorials from the wheel; beside them `rust-checks`: fmt, clippy, `cargo test`, m0 |

`test_ci_wheel.py` holds the workloads equal: the built-here jobs run
ci.yml's jobs' commands, in order, and the reuse jobs together run every
command of `build-and-test` except the in-place build and its check.

**Start and end points.** Each layout is timed from the attempt's start,
the earliest `created_at` of the attempt's jobs (every job without `needs:` is
created then, in both layouts), to the latest `completed_at` of the
layout's jobs. That critical path therefore holds each job's wait for a
runner and its set-up, `from-wheel`'s wait for `build-wheel` (`needs:`)
and its own runner start, the upload and the download, and every step
either layout runs: the Rust steps, pyright and the tutorials included,
none subtracted. Runner time is the sum of the layout's jobs' execution
(and billed minutes, each job rounded up), with `build-wheel` counted once
since it serves every consumer. Transfer is `build-wheel`'s "Upload the
wheel" step plus a consumer's "Download the wheel" step, reported apart
too.

**What this does not cover.** ci.yml's run also waits for the macOS jobs,
the 3.14 job and `platform-skips`, which neither layout changes. Reuse
shortens the run only when the Linux 3.13 path is its longest; the
baseline (`docs/CI_BASELINE.md`, `tools/ci_baseline.py`) has those jobs'
times. In the reuse layout `platform-skips` would wait for `from-wheel
(suite)`, which uploads the 3.13 JUnit report.

**Procedure.** A pull request run starts on each push that changes the
probe's files, with the suite included. GitHub dispatches a workflow only
from the default branch, so a dispatch is possible only once the probe is
on `main`, and then with `suite` set or not.

1. Collect runs on one commit with the suite set, at least three, and two
   with it off (the memory harness only, at a fraction of the runner time).
   Each run needs its own start, so a run is a push or a dispatch, not a
   re-run of an attempt.
2. For each run, save the jobs of its attempt and their logs, while
   GitHub still keeps the logs, and compare them:

       gh api repos/{owner}/{repo}/actions/runs/RUN_ID/attempts/1/jobs --paginate --slurp > jobs-RUN_ID.json
       mkdir logs-RUN_ID
       for id in $(jq '.[].jobs[].id' jobs-RUN_ID.json); do gh api repos/{owner}/{repo}/actions/jobs/$id/logs > logs-RUN_ID/$id.txt; done
       python tools/wheel_probe_report.py jobs-RUN_ID.json --logs logs-RUN_ID

   The report refuses jobs of more than one run, attempt or commit, and a
   job carried over from an earlier attempt, and leaves a scope uncompared
   when one of its jobs failed, was cancelled or was skipped. It prints,
   for the memory harness, the suite and both together, each layout's
   critical path, runner time and billed minutes, what reuse saves, whether
   the memory harness still ends before the suite's critical path, and
   whether every job of the scope that restores a cargo cache restored an
   exact entry. It prints each consumer's upload, download and wait, and,
   for each of the four jobs that restore a cargo cache (`build-wheel`,
   `rust-checks` and the two built-here jobs), the state its `ci-metrics:`
   line reports, its cache restore step and its build step. A job whose log
   is missing is reported unread, never exact.
3. Record here, per run, the run ID, the commit, the report's tables, the
   cache states included, and the artifact's size from
   `GET /repos/{owner}/{repo}/actions/runs/RUN_ID/artifacts`. A cold,
   partial or unread cache in one job and an exact one in another compares
   the caches, not the layouts: a scope the report does not call exact in
   every job is recorded but not counted toward the criteria below.

Adopt reuse for the memory harness if its runner time is lower over the
runs and it still ends before the suite's critical path. Making the Linux
3.13 suite a consumer, or sharding it, pays if the suite scope's critical
path is shorter over the runs, and changes `ci.yml`'s checks, so it needs
the maintainers' decision on required checks first. Whichever consumers
are adopted, the artifact's retention has to cover the window in which a
failed job may be re-run: the probe keeps it for one day.

## GitHub measurement: run 47893478188

The probe ran once on GitHub, as a pull request run of #468. The run's
commit is `daa05f5e33a424c3edcfa109c2ba85b61869c3af`, the `refs/pull/468/merge`
commit (PR head `38ef3107f12c7e90d166a37f42eb0490c54ddd14` merged with
`main`). Both layouts ran on that commit. `wheel_probe_report.py` labels
the run with the PR head, not the merge commit.

`wheel_probe_report.py`, one attempt:

| Scope | Layout | Critical path | Runner time | Billed min |
| --- | --- | --- | --- | --- |
| Memory harness | built here | 3 min 03 s | 3 min 00 s | 3 |
| Memory harness | reuse | 7 min 34 s | 7 min 23 s | 8 |
| Suite | built here | 68 min 21 s | 68 min 18 s | 69 |
| Suite | reuse | 86 min 45 s | 91 min 02 s | 93 |

Reuse's upload took 4 s, its downloads 2 to 3 s, and each consumer waited
3 to 8 s for its producer. Transfer of the 212 MiB wheel was therefore not
the cost in this run.

**Cargo caches.** The four jobs that restore a cargo cache, from the jobs
listing (step times) and their `ci-metrics:` lines:

| Job | Cargo cache | Cache restore step | Build step |
| --- | --- | --- | --- |
| `build-wheel` | exact, inferred (no `ci-metrics:` line in this run) | 3 min 09 s | 1 min 04 s |
| `rust-checks` | exact | 1 min 54 s | none |
| `suite-built-here` | exact | 3 min 41 s | 31 s |
| `memory-harness-built-here` | exact (ci.yml's memory-harness entry) | 41 s | 26 s |

`build-wheel` printed no `ci-metrics:` line in this run: the probe added
that step to it afterwards (#440 R3-F1), and its log was not read for
this record. Its state is inferred from the jobs listing, not recorded,
and three facts support exact:

- It restores with the same key and restore keys as `rust-checks` and
  `suite-built-here` (`test_ci_wheel.py` checks this), in the same run and
  so the same cache scope, and all three started in the same second. Both
  others restored the exact entry. actions/cache tries the exact key
  first, and the probe saves no cache, so that entry was there for
  `build-wheel` too.
- Its restore step took 189 s, between the 114 s and 221 s the other two
  took to download that same entry. A miss downloads nothing and takes
  about a second.
- Its build step took 64 s. Locally, on 8 CPUs, `build` took 30 s with
  nothing to compile, and a cold build took 118 s before any packing. A
  cold producer cache is therefore ruled out. A partial one, an older
  lockfile's entry with a few crates to rebuild, is not ruled out by the
  times alone; only the first fact excludes it.

Every later run records the producer's state in its log, and
`wheel_probe_report.py --logs` reads it (and, for a log without the line,
such as this run's, actions/cache's own lines). The step runs after the
upload and, like the same step in the other jobs (0 to 1 s in this run),
lengthens the producer, and so the consumers' start, by about a second.

**What the caches explain.** Memory harness: reuse's critical path is
4 min 31 s longer. 2 min 28 s of that is the producer's cache restore:
`build-wheel` restores the Linux 3.13 suite job's entry, which also holds
the clippy, `cargo test` and m0 builds, in 189 s, while the built-here job
restores ci.yml's smaller memory-harness entry in 41 s. Both were exact
hits, so this is the entry the reuse layout's producer reads, not a cold
cache. The rest is the harness step (149 s from the wheel against 96 s
built here), the producer's packing (64 s against a 26 s build) and 32 s
of a second job's set-up, checks, transfer and wait. A producer reading
the memory-harness entry might avoid most of the 148 s; locally `build`
compiled nothing after `maturin develop`. This probe does not test that.

Suite: the caches do not explain the gap. Every job on both critical paths
restored an exact entry (the producer's inferred), and the cache favoured
reuse: its producer restored for 189 s, the built-here job for 221 s. Both
layouts ran the same tests with the same result, 25,482 passed, 78
skipped, 18 deselected. The pytest step took 3,648 s built here and
4,799 s from the wheel: 1,151 s, more than the whole 1,104 s gap in
critical path. This
run does not say why. The two suite jobs started 18 minutes apart, so
runner load or machine differences are possible, and so is an effect of
running from the wheel; one run cannot tell them apart. The harness step,
53 s slower from the wheel, points the same way.

The same exact entry took 114 s to 221 s to restore in three jobs of this
run, so restore times alone vary by about 100 s between runners.

Reading: this run does not meet the adoption criteria above. Reuse took
longer on both scopes and used more runner time on the suite. On the
memory harness most of the loss is the producer's larger cache entry; on
the suite it is the pytest step, not a cache. The procedure asks for three
suite runs and two memory-only runs on one commit, and this is one suite
run with no memory-only run, so it is a first measurement, not the
comparison.

## Limitations

- Only one probe run exists, so the repeated runs the procedure asks for,
  and any variance between them, have not been measured. The 18-minute
  pytest gap is not explained.
- In that run the producer's cargo cache state is inferred from the jobs
  listing, not recorded; later runs record it.
- No 4-vCPU build times beyond this run, and no runner start-up of an extra
  job beyond what this run shows.
- The local figures are one machine and one or two runs each.
- The probe reads `ci.yml`'s cargo cache entries for the ref it runs on.
  On a pull request, that is the branch's and `main`'s, and a cold run
  measures a cold build, not the usual one.
- `verify` trusts the manifest that travels with the wheel. Against a wrong
  or damaged artifact the checks are strong. Against a job of the same run
  that writes a matching wheel and manifest they are no defence, and none
  is claimed.
