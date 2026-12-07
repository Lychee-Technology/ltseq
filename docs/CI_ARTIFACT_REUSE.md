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

- `tools/ci_wheel.py`. The producer job uses it to record a wheel's
  provenance (`manifest`). A consumer job uses it to refuse any wheel that
  is not exactly what it would have built (`verify`), and to check after
  the install that Python imports that wheel (`check-import`).
- `.github/workflows/wheel-reuse-probe.yml`, which runs only when dispatched
  by hand. `build-wheel` builds the Linux 3.13 debug wheel. `from-wheel`
  runs the memory harness from it, and the whole suite too when the `suite`
  input is set, in jobs that have no Rust toolchain and no cargo cache.
  `memory-harness-built-here` runs ci.yml's memory-harness steps in the
  same run, for comparison, with the cargo cache read but not saved. The probe adds no check to a push or a pull
  request and saves no cache.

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

So the prototype is a workflow the operator can dispatch, not a change to
`ci.yml`. The adoption criteria are under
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
| Profile, no debug-for-release substitution | The producer refuses a wheel whose extension is not, byte for byte, the library cargo left in `target/<profile>/`. The profile is recorded from that, not from a flag alone. `verify` requires the profile the job tests (`debug` by default) and refuses a debug wheel where `release` is asked for, and the other way round. Release wheels are never taken from CI: `release.yml` builds them from the sdist in clean containers, reads no cache and downloads no artifact of another workflow. |
| Features | The manifest records `pyproject.toml`'s `[tool.maturin]` features plus any extra ones; `verify` requires the same set. |
| ABI and architecture | The wheel's Python and ABI tags must both be this interpreter's (`cp313`), so an `abi3` wheel or another Python version's is refused. Its platform tag must be this OS and architecture. The interpreter and machine that built it, the runner OS and architecture, and the runner image (`ImageOS`) must match this job's. A 3.13 wheel therefore never serves the 3.14 jobs, and a Linux wheel never serves macOS. |
| Checksums and integrity | `verify` compares the wheel's name, size and SHA-256 with the manifest. It checks every member against the wheel's own `RECORD` (SHA-256 and size), which also catches a CRC error. It refuses members missing from `RECORD`, `RECORD` entries without a member, members outside the install root, and any file outside `ltseq/` and the wheel's `.dist-info`, such as a stray top-level module. |
| Clean import path | As in `release.yml`, the checkout's `py-ltseq/ltseq` becomes a link to the installed package, since pytest puts `py-ltseq/` on `sys.path` and some tests read the sources by path. `check-import` runs with `py-ltseq/` first on `sys.path`, as pytest does. It requires `ltseq` and its extension to load from this environment's site-packages through that link, the extension to be the manifest's by hash, and no second `ltseq_core` extension in the package. It runs after the install and again after the last test step, after `uv sync --check` has confirmed nothing resynced the environment. |

`py-ltseq/tests/test_ci_wheel.py` builds small wheels and checkouts and
checks each refusal. It also checks the probe's shape: it is dispatch-only,
saves no cache, verifies before it installs, and its consumers run no
cargo or maturin.

## Local measurement

One machine, one session: Linux x86-64, 8 CPUs, 23 GiB of memory, a ZFS
disk; rustc 1.97.1, Python 3.13.18, maturin 1.14.1, uv 0.13.10. The commit
was `062166d0edfcc07f2db287e495eb52df7167a08c` (`main` at the time), with
this change's tool present but uncommitted. The tool reads only tracked
files, so the wheel and manifest are the commit's. The consumer was a
separate clone of the same commit with its own environment, as a job on
another runner would be. Most figures are from one or two runs.

| Step | Time | Size |
| --- | --- | --- |
| `maturin develop --locked`, empty `target/`, warm registry | cargo: 118 s (265 crates) | `target/` 5.1 GiB |
| `maturin develop --locked` after touching the Rust sources (ltseq_core only) | 13.7 s | |
| `maturin build --locked --out dist` after it (nothing to compile; packs the wheel) | 22.5, 21.4, 21.2 s | wheel 212 MiB; extension 1.24 GiB |
| the same with `--compression-method stored` | 11.1 s | wheel 1.25 GiB |
| re-deflating the wheel at level 6, as `upload-artifact` does by default | 3.8 s | 1.7% smaller |
| `ci_wheel.py manifest` | 7.8, 7.7 s | |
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
  runs. The producer adds about 21 s of packing and 8 s of manifest to a
  build it would do anyway. Most of the packing is deflating a 1.24 GiB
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

To be done by someone who can dispatch workflows, once this is on `main`.
Dispatch the probe twice with `suite` off and once with it on. For each run,
read the jobs' and steps' times from the API
(`GET /repos/{owner}/{repo}/actions/runs/{run_id}/jobs`), and the artifact's
size from `GET /repos/{owner}/{repo}/actions/runs/{run_id}/artifacts`.
Then compare:

1. **Transfer:** the `Upload the wheel` step of `build-wheel` and the
   `Download the wheel` step of `from-wheel`.
2. **Memory harness, runner minutes:** `build-wheel` plus `from-wheel
   (memory)` against `memory-harness-built-here`. The build job is shared
   with every other consumer, so count it once per run, not per consumer.
3. **Memory harness, wall time:** the end of `from-wheel (memory)` against
   the same commit's `build-and-test (3.13)` in `ci.yml`. The harness must
   still finish first.
4. **The suite, with `suite` on:** `build-wheel` plus `from-wheel (suite)`
   against that commit's `build-and-test (3.13)`, minus the Rust steps the
   latter runs. This is the critical path the Linux 3.13 suite would have
   if its Rust steps moved to a job of their own.

Adopt reuse for the memory harness if (2) is lower and (3) holds over the
runs, and record both here. Making the Linux 3.13 suite a consumer, or
sharding it, changes `ci.yml`'s checks and needs the maintainers' decision
on required checks first. Whichever consumers are adopted, the artifact's
retention has to cover the window in which a failed job may be re-run: the
probe keeps it for one day.

## Limitations

- Nothing was run on GitHub: no transfer, no 4-vCPU build times, no runner
  start-up of an extra job. The probe has not been dispatched; its YAML was
  checked by a parser and by the tests above, not by a run.
- The local figures are one machine and one or two runs each.
- The probe reads `ci.yml`'s cargo cache entries when dispatched on `main`.
  On another branch it reads that branch's and `main`'s, and a cold run
  measures a cold build, not the usual one.
- `verify` trusts the manifest that travels with the wheel. Against a wrong
  or damaged artifact the checks are strong. Against a job of the same run
  that writes a matching wheel and manifest they are no defence, and none
  is claimed.
