# The Rust compilation cache in CI

Issue #439 (CI-06 of EPIC #433) asked whether CI's cargo cache, one
`actions/cache` entry per job holding all of `target/` and the cargo
registry, should give way to a dependency-only cache such as
`Swatinem/rust-cache`, or to `sccache`. The change had to keep #401's
isolation, rule out stale linking and cache poisoning from forks, and be
adopted only if it is a net improvement. This page records what was found,
what `ci.yml` now does, the evidence behind it, and what can only be
confirmed on GitHub.

## Decision

`ci.yml` keeps one `actions/cache` entry per job, and changes three things:

1. **The compiler is in the key.** A step hashes `rustc -vV` (release,
   commit, host, LLVM version), and the hash sits in the primary key and
   the restore key, after the runner image and before the Python version
   and the lockfile hash:
   `Linux-ubuntu24-rustc-<hash>-py3.13-cargo-<Cargo.lock hash>`.
2. **Incremental compilation is off** (`CARGO_INCREMENTAL=0`, for the whole
   workflow).
3. **What is saved is trimmed** to what the next run reuses. After its last
   build, each job runs `tools/trim_cargo_cache.sh`, which removes this
   crate's own artifacts, any incremental state, the `--timings` reports and
   the extracted registry sources (`registry/src`). It keeps the
   dependencies' artifacts, fingerprints and build-script outputs and the
   `.crate` archives.

Neither `rust-cache` nor `sccache` is adopted; see
[Alternatives](#alternatives).

## What was wrong with the old cache

**A compiler update made the cache useless until `Cargo.lock` changed.**
The key named the runner image, the Python version and the lockfile, not
the compiler, and `dtolnay/rust-toolchain@stable` installs whatever stable
is current, which changes every six weeks. Cargo puts the compiler version
into every artifact's hash, so after an update the restored `target/` held
nothing it could reuse: on a `target/` built by rustc 1.97.1, a nightly
`cargo clippy` rebuilt 265 of 265 units, in 62.5 s against 56 s with no
cache at all. That restore was still an exact hit on the primary key, and
`actions/cache` does not save after an exact hit. So until the next
lockfile change, every run paid for the download and rebuilt every
dependency anyway. When the lockfile did change, the restore key brought
back the old compiler's artifacts, and the new entry carried them on as
dead weight (the nightly build above grew the restored `target/` by 42% on
disk).

**Most of each entry was rebuilt in every run.** A fresh checkout gives
every source file a new modification time, so cargo rebuilds `ltseq_core`
in every run whatever the cache holds. Its debug test binaries are over
1.3 GB each before compression, and the extension is about as large again.
Together with its incremental state, these made up 58% of the compressed
`target/` the Linux 3.13 job saved.

**The incremental state did not survive the cache's own age.** An entry is
saved once per lockfile and compiler, so the incremental state in it was
written at that commit, not the parent of the commit being built. Built
from an entry written at `3773e84` (the last lockfile change, 2026-11-27),
the start commit of this change, 16 commits later, with 32 Rust files and
`Cargo.toml` changed, built no faster with the full entry than with the trimmed one.

## Measurements

All local, on one Linux x86-64 machine with 8 cores and 23 GiB of memory,
rustc 1.97.1, Python 3.13.18 and maturin 1.14.1. The five builds are the
compilations of the Linux 3.13 job, in its order: `cargo clippy
--all-targets -- -D warnings`, `cargo test --no-run`, the same two with
`--features m0` (`--lib` for the tests), and `maturin develop --locked`
through `uv run --no-sync`, with `PYO3_PYTHON` set as in CI. The tests
themselves are not run, since the cache does not affect them. A restored
`target/` was extracted from a `tar | zstd -3 --long=30` archive, the
compression `actions/cache` uses on Linux, and every source file was
touched before the build, as a checkout leaves it. Sizes are of those
archives. The scripts live outside the repository; their steps are as
described here.

| Cache restored (Linux 3.13 job) | Five builds | Compressed `target/` |
| --- | --- | --- |
| None (cold), 2 runs at the start commit, 1 at `3773e84` | 295, 296, 316 s | 1.47 GB |
| Full entry, same commit (a re-run) | 39, 53 s | 1.47 GB |
| Trimmed entry, same commit | 138, 138 s | 0.62 GB |
| Full entry from `3773e84`, building the start commit | 155, 135 s | 1.48 GB |
| The same, keeping incremental state, without this crate's artifacts | 137, 143 s | 0.92 GB |
| Trimmed entry from `3773e84` | 140, 142, 140 s | 0.61 GB |
| Trimmed entry from `3773e84`, `CARGO_INCREMENTAL=0` | 113, 114 s | 0.61 GB |
| Trimmed by `tools/trim_cargo_cache.sh`, `CARGO_INCREMENTAL=0` (the adopted configuration) | 118 s | 0.62 GB |

In every warm row each build compiled one unit, `ltseq_core`.

| Other entries and parts | Untrimmed | Trimmed |
| --- | --- | --- |
| `target/` of a job that only runs `maturin develop` (Linux 3.14, memory harness), compressed | 0.65 GB | 0.40 GB |
| The registry for this `Cargo.lock` (298 crates): `.crate` archives, kept | 40 MB | 40 MB |
| The extracted sources, `registry/src`, raw / compressed | 229 / 33 MB | removed |

What these show:

- After 16 commits, the full entry and the trimmed one take the same time
  (135–155 s against 140–142 s), and the trimmed entry is 41% of the
  bytes. The full entry is faster only for a re-run of the commit that
  saved it, which is rare: a new entry is saved only by a lockfile or
  compiler change.
- Without incremental compilation the five builds of `ltseq_core` take
  19% less time (113–118 s against 140–142 s). A crate rebuilt from
  scratch is compiled faster without incremental state than with it, and
  no state survives to be reused.
- Per lockfile and compiler, the three Linux entries go from about 3.0 GB
  to 1.5 GB compressed, registry included. The macOS entries were not
  measured.

## Correctness: stale artifacts and forks

**No stale linking.** Cargo decides what to rebuild from its fingerprints,
which cover the compiler version, profile, features, target and flags, and
the environment variables a build script declares. A cache can make a build
slower but cannot make cargo reuse an artifact built for other inputs that
cargo tracks. #401's failure (a cached `target/` linked against a libpython that was
gone) was an input cargo could not see, and #401 fixed it by naming the
interpreter in `PYO3_PYTHON`, which pyo3's build script watches. That still
holds: on a `target/` built for Python 3.13, setting `PYO3_PYTHON` to 3.14
rebuilt exactly `pyo3`, `pyo3-ffi`, `arrow`, `arrow-pyarrow`, the 28
DataFusion crates and `ltseq_core`. The runner image and the Python version
stay in the key as #401 placed them. The compiler joins them, so a restore
never crosses a compiler either. The trim only removes files, so it can
only cause rebuilds.

**No cross-fork trust.** GitHub scopes a cache entry to the ref that saved
it. A run restores entries of its own ref and of the default branch (for a
pull request, also of its base branch). A `pull_request` run, from a fork or
not, saves into `refs/pull/<n>/merge`, which neither `main` nor another
pull request reads. A fork could write into `main`'s scope only through a
workflow that runs in the base repository's context on its behalf
(`pull_request_target`, `workflow_run`), and no workflow here uses one.
`release.yml` uses no cache, so a published wheel is always built from a
clean tree. `test_ci_rust_cache.py` checks all of this, together with the
key's parts and the trim's place in each job.

## Alternatives

**`Swatinem/rust-cache`** keys on the compiler version and the lockfiles,
and removes the workspace's own artifacts and incremental state before
saving. That is the trimmed entry measured above, so its content and warm
build time would be the same. Adopting it would add a third-party action
to every job, and #401's key parts (image, Python version) would then have
to be passed through its inputs and checked again against #401's failure.
With no measured gain over the same behaviour in a short script that the
repository tests, it is not adopted.

**`sccache`** was not measured. It cannot cache crates that the system
linker produces (`bin`, `cdylib`, `proc-macro`), which includes this
crate's extension and test binaries, the only units a warm run rebuilds.
What it could cache, the dependencies' rlibs, the target cache already
restores whole, and the restore key brings back the unchanged ones after a
lockfile change. On GitHub's cache backend it would also store each
compilation as an entry of its own, in the same repository quota. A paid or
external backend was out of scope (#433's guardrails), so it is not
adopted.

**Smaller debug information** (`CARGO_PROFILE_DEV_DEBUG=line-tables-only`)
was measured once, cold: 274 s against 295 s, and a `target/` about 40%
smaller on disk (as the filesystem stored it, not compressed by `zstd`). It changes what a test failure's debugger session can
show, which is a decision beyond this cache, so it is left for a separate
issue.

## Storage and eviction

GitHub keeps 10 GB of caches per repository by default, evicts the least
recently used entries beyond that, and removes entries not read for 7 days.
Before this change, one lockfile and compiler cost the three Linux entries
about 3.0 GB, the two macOS entries an unmeasured amount on top, and a pull
request that changes `Cargo.lock` saves a set of its own. So a lockfile
change could evict entries `main` still uses. Halving the Linux entries
leaves that headroom. The size each job saves is now the trimmed size its
`ci-metrics:` line reports as `target_kib`.

## Cost of the change, and what is still to be seen on GitHub

Every key changes, so the first run of each job after this change starts
cold, as after #401.

None of this ran on GitHub's runners, which have 4 vCPUs to this machine's
8: the build times above are the work each configuration does, not CI's
step times. What a run on GitHub shows, and what to compare against the
baseline of #434 (`docs/CI_BASELINE.md`, `tools/ci_baseline.py`):

- the restore's transfer time and size, in `actions/cache`'s log, against
  the old entries' (expected: about 0.6 GB instead of 1.5 GB for the Linux
  3.13 entry);
- the warm Rust steps' times (clippy, Rust tests, `maturin develop`)
  against the baseline's warm runs;
- the macOS entries' sizes, which were not measured locally;
- the cache state in the `ci-metrics:` line across a compiler update: the
  first run after an update should read `cold` or, once one has saved,
  `exact`, never a restore of another compiler's entry.

The trimmed entries still accumulate the artifacts of dependency versions
that a lockfile change replaced, since a partial restore carries them into
the next save. That growth is bounded: the next compiler update starts a
fresh entry. `target_kib` shows it if it ever matters.
