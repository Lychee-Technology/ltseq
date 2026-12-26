# The Rust compilation cache in CI

Issue #439 (CI-06 of EPIC #433) asked whether CI's cargo cache, one
`actions/cache` entry per job holding all of `target/` and the cargo
registry, should give way to a dependency-only cache such as
`Swatinem/rust-cache`, or to `sccache`. Any change had to keep #401's
isolation, rule out stale linking and cache poisoning from forks, and be
adopted only if it is a net improvement. This page records what was found,
the experiments and their results, why CI does not change yet, and what a
run on GitHub's runners has to show before it does.

## Decision: no change to CI yet

`ci.yml` keeps its cargo cache as it is: one `actions/cache` entry per job,
holding `~/.cargo/registry`, `~/.cargo/git` and `target/`, keyed by the
runner image, the Python version where a job builds pyo3 for more than one,
and `Cargo.lock`. Since #472 the key hashes `Cargo.toml` with `Cargo.lock`:
that PR set an opt-level for the dependencies in the dev profile, and under
a key that ignored the manifest every run would have restored the old
unoptimized artifacts as an exact hit, never saved, and rebuilt the
dependencies. Since #473 the key and the restore key also hash
`rust-toolchain.toml`, which pins the compiler (below).

The local experiments below show that a dependency-only cache, whether
`rust-cache` or the same content saved by a short script, makes the entry
less than half the size and the usual warm run faster. A same-commit re-run
gets slower. They do not show a net improvement in CI. Nothing was measured
on GitHub's runners: not the transfer time of an entry, not the build times
on 4 vCPUs, not the macOS jobs, not how the 10 GB quota evicts entries under
real traffic. CI also saves more often under `rust-cache`'s key (below).
Until a run on GitHub shows the trade-off, the cache stays as it is. The
experiments with their exact commits and limitations follow, and the last
section is the measurement still to be made.

#439's scope was narrowed by the operator to this local comparison and this
decision. The GitHub measurement was not done under #439; it is tracked in
#467 under EPIC #433.

Leaving the cache as it is also kept the two problems described next; #473
has since fixed the first.

## What is wrong with the current cache

**A compiler update made the cache useless until `Cargo.lock` changed
(fixed by #473).** When #439 measured, the key named the runner image, the
Python version and the lockfile, not the compiler, and
`dtolnay/rust-toolchain@stable` installed whatever stable was current,
which changes every six weeks. Cargo puts the compiler version
into every artifact's hash, so after an update the restored `target/` holds
nothing it can reuse: on a `target/` built by rustc 1.97.1, a nightly
`cargo clippy` rebuilt 265 of 265 units, in 62.5 s against 56 s with no
cache at all. That restore is still an exact hit on the primary key, and
`actions/cache` does not save after an exact hit. So until the next
lockfile change, every run pays for the download and rebuilds every
dependency anyway. When the lockfile does change, the restore key brings
back the old compiler's artifacts, and the new entry carries them on as
dead weight. Both candidates below key on the compiler.

#473 pinned the compiler in `rust-toolchain.toml`, to the channel of the
DataFusion release `Cargo.toml` pins, and CI installs exactly that
(`tools/install_rust_toolchain.sh`). The compiler now changes only with
that file, and the key hashes it, so a new compiler saves a new entry.
The hash is in the restore key too: a new pin starts cold rather than
restoring the old compiler's artifacts, so they are not carried on. A pin
change comes with a DataFusion upgrade, which changes `Cargo.lock` as
well, so it would have saved a new entry anyway; what the pin removes is
the silent change between two commits.

**Most of each entry is rebuilt in every run.** A fresh checkout gives
every source file a new modification time, so cargo rebuilds `seqframe_core`
in every run whatever the cache holds. Its debug test binaries are over
1.3 GB each before compression, and the extension is about as large again.
With its incremental state, they are about half of `target/`: in the
experiment below, `target/` was 10.5 GiB before compression as the current
cache saves it, and 5.3 GiB without them.

## The experiment: the current cache against `rust-cache`

Both configurations ran in one session on one machine, alternating, under
the same harness:

- **Machine:** Linux x86-64, 8 CPUs, 23 GiB of memory, a ZFS disk; rustc
  1.97.1 (`8bab26f4f`, LLVM 22.1.6), Python 3.13.18, maturin 1.14.1,
  zstd 1.6.0.
- **Commits:** an entry is saved at `3773e844fedc8abdd8ce8cca03c87d0e3d5b9e82`
  (#423, the last `Cargo.lock` change). The warm runs build either that commit
  again or `84843cc0c727e3897c13b4a226df292bf81a58d3` (`main` when this was
  measured), 16 commits later, with the same `Cargo.lock`, a changed
  `Cargo.toml` (#328's package metadata) and 32 Rust files changed.
- **Builds:** the Linux 3.13 job's five compilations, in its order:
  `cargo clippy --all-targets -- -D warnings`, `cargo test --no-run`, the
  same two with `--features m0` (`--lib` for the tests), and `uv run
  --no-sync maturin develop --locked`, with `PYO3_PYTHON` naming the
  interpreter as in CI. The tests are not run; the cache does not affect
  them. Every build exited 0.
- **Checkout:** each run starts from `git archive` of its commit into the
  same path, with every file touched, as a checkout leaves it. The cargo
  home is a separate directory. A cold run starts with the registry already
  downloaded (298 crates, so the times are compilation only). A warm run
  first extracts the entry.
- **Entries** are `tar | zstd -3 --long=30 -T0` archives, the format
  `actions/cache` writes on Linux. The extraction time is local disk only.

The two configurations:

- **Current**, as `ci.yml` has it: `~/.cargo/registry`, `~/.cargo/git` and
  `target/` saved whole, incremental compilation at cargo's default (on for
  the debug profile).
- **`rust-cache`**: `Swatinem/rust-cache` v2.9.3 (tag `v2`, commit
  `d1527c8f67ef9af357290475d4af4b0fab8f12e0`), its own `restore.js` and
  `save.js` run under node with the defaults of its `action.yml`,
  `GITHUB_JOB=build-and-test`, and `key: ubuntu24-py3.13`, the image and
  Python version #401 requires. Its key does not contain them otherwise: it
  hashes `rustc -vV` of every installed toolchain, the environment variables
  starting with `CARGO`, `CC`, `CFLAGS`, `CXX`, `CMAKE` or `RUST`, the
  dependency sections of `Cargo.toml` and the registry packages of
  `Cargo.lock`, plus the OS type and architecture. It exports
  `CARGO_INCREMENTAL=0`, which the builds used. A local stand-in for the
  cache service answered every lookup with a miss and refused every upload,
  so the action ran its own cleaning (of `target/`, the registry index, the
  `.crate` archives, `registry/src`, `~/.cargo/bin` and git checkouts) and
  the harness archived the paths it would have saved.

| Configuration | Run | Five builds | Extracting the entry | Entry |
| --- | --- | --- | --- | --- |
| Current | cold, at `3773e84` / `84843cc` | 310, 301 s | none | 1.46 GiB; archiving it took 27 s |
| `rust-cache` | cold, at `3773e84` / `84843cc` | 294, 278 s | none | 0.61 GiB; archiving it took 21 s |
| Current | warm, re-run of `3773e84` | 46, 78 s | 33, 30 s | |
| `rust-cache` | warm, re-run of `3773e84` | 120, 135 s | 15, 17 s | |
| Current | warm, `84843cc` from the `3773e84` entry | 150, 157 s | 34, 28 s | |
| `rust-cache` | warm, `84843cc` from the `3773e84` entry | 119, 126 s | 17, 16 s | |

In every warm run each build compiled one unit, `seqframe_core`. In the
current entry, `target/` is 10.5 GiB before compression and the cargo home
0.27 GiB. In `rust-cache`'s, they are 5.3 GiB and 0.10 GiB: the cleaning
kept only the dependencies' `.crate` archives and index entries, and of
`registry/src` only the `-sys` crates.

What it shows:

- **The usual warm run.** A run whose entry was saved some commits earlier
  is the common case, because an entry is saved only when its key changes.
  Building 16 commits later, `rust-cache` took 119–126 s against 150–157 s
  for the five builds, and 135–142 s against 184–185 s with the extraction.
  Without incremental compilation, `seqframe_core` builds faster from scratch,
  and the old commit's incremental state saved nothing.
- **The same-commit re-run.** The current entry is faster when the commit
  that saved it is built again, by its incremental state: 46–78 s against
  120–135 s (79–108 s against 135–151 s with the extraction). That happens
  when the run that saved an entry is re-run, or a later run builds the same
  sources.
- **Cold:** within the noise of each other (278–294 s against 301–310 s).
- **Size:** `rust-cache`'s entry is 42% of the current one's bytes (0.61
  against 1.46 GiB), and so is every download and upload of it.
- **How often each saves.** The current key changes only with
  `Cargo.lock`. `rust-cache`'s also changes with a dependency section or
  the package metadata of `Cargo.toml`, and with the compiler. Between
  `3773e84` and `84843cc` the current key stayed the same, so `84843cc`'s
  run restored an exact hit and saved nothing. `rust-cache`'s key changed
  with #328's metadata, so its run restored from the restore key and saved
  a new entry. On `main` from 2026-09-01 to `84843cc` (120 commits),
  `Cargo.lock` changed in 9 commits and `Cargo.toml` in 13, which include
  those 9. That gives about 13 `rust-cache` saves per job against 9, plus
  one per stable compiler release (about two in that time), which the
  current key never saves on (see above).

An earlier revision of this change (`7bb259f`, not adopted) measured a
third candidate on the same machine in an earlier session: the current
`actions/cache` step with the compiler in its key, `CARGO_INCREMENTAL=0`,
and a script removing what `rust-cache` removes. Its entry was 0.62 GiB and
its five builds took 113–118 s, 16 commits after the save. That is
`rust-cache`'s content and time within the noise, so a choice between the
two rests on maintenance and key control, not on these figures.

## What the experiment cannot show

- **Transfer.** On GitHub an entry is downloaded at the start of the job
  and, when its key changed, uploaded at the end. The time to move 1.46 GiB
  against 0.61 GiB between a runner and GitHub's cache service was not
  measured. Here only the local extraction (about 30 s against 16 s) and
  archiving (27 s against 21 s) were.
- **Runners.** GitHub's Linux runners have 4 vCPUs to this machine's 8, so
  the build times are the work each configuration does, not CI's step
  times. The macOS jobs (3 cores, arm64) and the entries of jobs that only
  run `maturin develop` were not measured with `rust-cache`.
- **Eviction.** GitHub keeps 10 GB of caches per repository and evicts the
  least recently used beyond that, and any entry not read for 7 days. The
  current entries cost about 3 GiB per lockfile for the three Linux jobs,
  plus the macOS entries and every pull request that changes `Cargo.lock`.
  A dependency-only cache halves the Linux part but saves more often (above).
  What that does to hit rates under real traffic is unmeasured.
- **Totals.** Per job and run, the comparison is the restore download plus
  the builds plus, when the key changed, the upload, weighted by how often
  each kind of run happens. The local figures give only the builds and the
  bytes. The share of re-runs, where the current entry is faster, is not
  known either.

## What a run on GitHub has to show

Not done under #439; tracked in #467. This is the protocol for that issue.

Running a candidate on GitHub needs a branch in this repository, with its
`ci.yml` changed, pushed by someone who can push; the cache scope of a pull
request keeps it from `main`'s entries either way. The candidate is
`rust-cache` (with `key:` naming the image and the Python version, and
`env-vars` left at its default) or the earlier revision's configuration.
Run it against the current cache on the same commits, at least twice each:

1. a cold run (a new key) and a re-run of it (exact hit);
2. a run after a commit that changes Rust sources but neither manifest
   (the usual warm run);
3. a run after a commit that changes `Cargo.toml` but not `Cargo.lock`,
   which saves under `rust-cache` and not under the current key.

For each, read the restore's size and time and the save's from the
`actions/cache` (or `rust-cache`) log, the Rust steps' times, and the
`ci-metrics:` line, against the baseline of #434 (`docs/CI_BASELINE.md`,
`tools/ci_baseline.py`), on the Linux 3.13 and 3.14 jobs and the memory
harness (the macOS jobs left `ci.yml` on 2026-12-26 and use no cache). Then read the repository's cache list
(`GET /repos/{owner}/{repo}/actions/caches`) for each entry's size. Adopt
the candidate only if, weighted by how often each kind of run happens, the
sum of transfer and build time is lower and the entries fit the quota with
room for a lockfile change.

## Correctness: stale artifacts and forks

**No stale linking.** Cargo decides what to rebuild from its fingerprints,
which cover the compiler version, profile, features, target and flags, and
the environment variables a build script declares. A cache can make a build
slower but cannot make cargo reuse an artifact built for other inputs that
cargo tracks. #401's failure (a cached `target/` linked against a libpython
that was gone) was an input cargo could not see, and #401 fixed it by naming
the interpreter in `PYO3_PYTHON`, which pyo3's build script watches. That
holds for every configuration measured here: on a `target/` built for
Python 3.13, setting `PYO3_PYTHON` to 3.14 rebuilt exactly `pyo3`,
`pyo3-ffi`, `arrow`, `arrow-pyarrow`, the 28 DataFusion crates and
`seqframe_core`. Both candidates only remove files from what they save, which
can only cause rebuilds. `rust-cache` needs the image and Python version
passed in its `key:` input to keep #401's separation, since its own key
names neither.

**No cross-fork trust.** GitHub scopes a cache entry to the ref that saved
it, for `actions/cache` and `rust-cache` alike (`rust-cache` saves through
the same `@actions/cache` library). A run restores entries of its own ref
and of the default branch (for a pull request, also of its base branch). A
`pull_request` run, from a fork or not, saves into `refs/pull/<n>/merge`,
which neither `main` nor another pull request reads. A fork could write
into `main`'s scope only through a workflow that runs in the base
repository's context on its behalf (`pull_request_target`,
`workflow_run`), and no workflow here uses one. `release.yml` uses no
cache, so a published wheel is always built from a clean tree.
`test_ci_rust_cache.py` checks all of this, together with the key's parts.

## Alternatives not measured

**`sccache`** was not measured. It cannot cache crates that the system
linker produces (`bin`, `cdylib`, `proc-macro`), which includes this
crate's extension and test binaries, the only units a warm run rebuilds.
What it could cache, the dependencies' rlibs, either cache above already
restores whole, and the restore key brings back the unchanged ones after a
lockfile change. On GitHub's cache backend it would also store each
compilation as an entry of its own, in the same repository quota. A paid or
external backend was out of scope (#433's guardrails).

**Smaller debug information** (`CARGO_PROFILE_DEV_DEBUG=line-tables-only`)
was measured once, cold: 274 s against 295 s, and a `target/` about 40%
smaller on disk (as the filesystem stored it, not compressed by `zstd`). It
changes what a test failure's debugger session can show, which is a
decision beyond this cache, so it is left for a separate issue.
