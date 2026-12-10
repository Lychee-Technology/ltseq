# Release build profiles (#444)

> The driver `run.py`, its test `test_release_profiles_bench.py` and the raw results under `results/` were removed in #487. They are readable at commit `5fb8160`.

Issue #444 (CI-11 of EPIC #433) asked what the release profile's fat LTO
and single codegen unit cost and buy, against thin LTO, more codegen units
and a build with no LTO at all: cold and warm build time, the build's
memory, the wheel's size and LTSeq's runtime, with repeated trials and the
same tests on every build. It is a measurement spike. `[profile.release]`
and the release workflows are unchanged, and changing the shipped profile
is the owner's decision.

In short, on one 8-CPU x86-64 Linux machine:

- **Thin LTO with one codegen unit (`thin-cgu1`) is the only candidate that
  keeps the shipped wheel's size and nearly its speed.** Its cold build
  took 371 s instead of 788 s, its rebuild after an edit 173 s instead of
  574 s, and its build peaked at 4.2 GiB instead of 7.5 GiB. Its wheel is
  0.6% larger. It ran `bench_core.py` 3.1% slower (geometric mean of 47
  benchmark medians, from 1.7% faster to 7.9% slower per benchmark), and
  the test suite took 3% more CPU time.
- **On 4 CPUs the build-time gain shrinks** to 927 s against 642 s (one
  cold build each). Fat LTO ends in one serial step (a rebuild that
  compiles only `ltseq_core` and links it used one thread for 574 s), so
  it gains little from more CPUs, while thin LTO spreads its work.
  GitHub's 3- and 4-CPU runners would see a ratio nearer the 4-CPU one,
  not measured there.
- **Sixteen codegen units cost size and speed for no build-time gain over
  `thin-cgu1`.** `thin-cgu16` built no faster than `thin-cgu1` (412 s
  cold), produced a 41% larger wheel and ran 7.3% slower. The no-LTO
  control (`off-cgu16`) built in 304 s cold and rebuilt in 38 s, but its
  wheel is 35% larger and it ran 23% slower.
- **Every build passed the same 25,578 tests with the same 67 skips.** No
  variant changes the unwinding panic strategy #242 relies on, and each
  variant's extension was bit-for-bit the same in all its rebuilds.

## How it was measured

Every build compiled commit `52f468f251468d4242c11b24f4825d5001dca0a7`
(`52f468f`, `main` when the spike started) with `src/`, `Cargo.toml` and
`Cargo.lock` unchanged, which each record checks (`dirty: false`). The
machine: an Intel i7-8700K (6 cores, 12 threads) with 8 logical CPUs
visible to the process (CPUs 1, 3, 4, 5, 8, 9, 10 and 11, so three
physical cores and their hyperthreads plus two single threads), 23 GiB of
RAM, Linux 7.0 with glibc 2.41, rustc 1.97.1 (stable), maturin 1.14.1,
Python 3.13.18 and pyarrow 25.0.1. It was otherwise idle; each record holds
the load average before and after its run.

`benchmarks/release_profiles/run.py` drives every step. Its docstring has
the commands; the raw records are in `results/`, with `run.json`, the
commit, toolchain and machine they were measured on. Every benchmark record
names the SHA-256 of the extension it ran, and `summary` checks that each
is one a build record of the same variant produced. These records predate
the driver's provenance files, so no measurement can be added to them. A
new measurement goes into a directory of its own (`--results`), where the
driver also binds each wheel to what it was built from: the commit, the
content of every source input, the toolchain, the Python environment and
the host. `bench` and `install` refuse a wheel built from anything else,
such as one a build of another commit left in the shared target directory.
The driver now also gives every build and benchmark run an environment of
its own making, which drops whatever the shell exports (`RUSTFLAGS`,
`CARGO_PROFILE_RELEASE_PANIC`, any other cargo, maturin or PyO3 variable),
binds the cargo configuration files a build reads to that identity, as
well as every program a build can run by name through its `PATH` (the C
compiler and linker, the `python3.13` maturin builds for, any other) and
the Rust toolchain rustup selects, and refuses a build whose `ltseq_core`
rustc did not get the variant's `lto` and `codegen-units` with the
unwinding panic. It records each benchmark run's CPUs and engine layout,
and `summary` never pools runs of two layouts into one median. Each
benchmark run imports its variant's wheel unpacked outside the checkout,
so the extension in `py-ltseq/ltseq` is left as it was. A warm build reuses a
variant's target directory only if the cold build that filled it was made
from the same identity, in every field, and nothing has written the
directory since: dependencies compiled under another C compiler, source
tree or configuration are never rebuilt into a warm figure. The published records predate those checks; for
them the build logs are the evidence, as described below.
A variant sets only `CARGO_PROFILE_RELEASE_LTO` and
`CARGO_PROFILE_RELEASE_CODEGEN_UNITS`, so `opt-level = 3`,
`strip = "symbols"` and the default unwinding panic come from `Cargo.toml`
as they do for a release. The verbose cargo log of each
build shows the `-C lto` and `-C codegen-units` rustc received for
`ltseq_core`, and each record keeps them:

| Variant | `lto` | `codegen-units` | What it is |
| --- | --- | --- | --- |
| `fat-cgu1` | `"fat"` | 1 | today's `[profile.release]` |
| `thin-cgu1` | `"thin"` | 1 | thin LTO across crates, one unit per crate |
| `thin-cgu16` | `"thin"` | 16 | thin LTO, cargo's default unit count |
| `off-cgu16` | `"off"` | 16 | the no-LTO control: `"off"` also disables the thin-local LTO that `lto = false` keeps |

Each build ran the release workflow's command,
`maturin build --release --features pyo3/abi3-py313 -i python3.13`
(`.github/workflows/release-platform.yml`), on the host rather than in the
`manylinux_2_28` container, into a target directory of the variant's own:

- **Cold:** the target directory deleted first, so every dependency is
  compiled. Two runs per variant on 8 CPUs, the second round in the
  reverse order of the first. One more run each of `fat-cgu1` and
  `thin-cgu1` under `taskset -c 3,4,9,10` (two physical cores and their
  hyperthreads, the set #436 and #437 used), so cargo ran 4 jobs.
- **Warm:** `src/lib.rs` touched and the wheel rebuilt, three runs per
  variant, interleaved. Cargo recompiles `ltseq_core` alone and links it
  again: the cost of a release rebuild after an edit, as a developer
  running `maturin develop --release` for a benchmark pays it.
- **Memory:** the peak resident set of the largest single process of the
  build (`wait4`'s `ru_maxrss`): rustc during LTO, not a sum over jobs.

Runtime came from `benchmarks/bench_core.py`, 47 benchmarks from 10,000 to
1,000,000 rows: operators on in-memory input, CSV and Parquet I/O, and
end-to-end CSV pipelines. Each benchmark is one warm-up and the mean of
three timed calls. The script ran 20 times per variant, each time in a
fresh process with the variant's extension, and the four variants' order
rotated every trial; the engine ran at its defaults, 8 partitions and
batches of 16,384 rows. A first pass of 5 trials was discarded because its
memory figure counted pages the driver had shared with the child before
`exec`; the 20 trials record the child's own `VmHWM`.

The test suite ran once per variant, with the variant's wheel installed and
its extension in `py-ltseq/ltseq`:
`python -m pytest py-ltseq/tests -q -rs -p no:cacheprovider -n 8 --dist worksteal`
under `tools/xdist_bench.py run`, with `PYTHONPATH=py-ltseq` so that the
tests' own subprocesses import the same package, as `maturin develop`'s
path file arranges in CI. `tools/xdist_bench.py compare` then checked each
run's JUnit report against `fat-cgu1`'s.

## Build

| Variant | Kind | CPUs | Runs | Wall (s) | CPU user+sys (s) | Peak process RSS (MiB) |
| --- | --- | --- | --- | --- | --- | --- |
| `fat-cgu1` | cold | 8 | 2 | 761.2, 815.3 | 1784, 1842 | 7630 |
| | cold | 4 | 1 | 927.0 | 1872 | 7629 |
| | warm | 8 | 3 | 573.8 (568.5–597.3) | 574 (569–597) | 7629 (7611–7630) |
| `thin-cgu1` | cold | 8 | 2 | 369.5, 372.3 | 2233, 2237 | 4339, 4343 |
| | cold | 4 | 1 | 641.8 | 2278 | 2866 |
| | warm | 8 | 3 | 172.8 (172.5–181.5) | 965 (963–1006) | 4341 (4339–4347) |
| `thin-cgu16` | cold | 8 | 2 | 411.6, 412.9 | 2879, 2898 | 1968, 2019 |
| | warm | 8 | 3 | 240.8 (240.3–243.0) | 1665 (1648–1671) | 2017 (2002–2073) |
| `off-cgu16` | cold | 8 | 2 | 298.9, 308.1 | 2072, 2144 | 1480, 1517 |
| | warm | 8 | 3 | 37.5 (36.6–37.5) | 134 (134–135) | 1405 (1402–1413) |

Warm figures are the median and range of three runs.

- **Fat LTO's cost is one long serial step.** A warm `fat-cgu1` build used
  as much CPU time as wall time (574 s each): after `ltseq_core` compiles,
  rustc optimizes and generates code for the whole crate graph as one
  module on one thread. A cold build pays the same step after the
  dependencies, which is why 8 CPUs instead of 4 saved only 112–166 s of
  its 927 s. Thin LTO does more work in all (2,235 CPU-s cold against
  1,813) but in parallel, so it gained 270 s from the extra CPUs.
- **Its memory is that step's too.** The single fat-LTO rustc peaked at
  7.5 GiB in every build, cold or warm, on 4 or 8 CPUs. Thin LTO's peak
  grows with the jobs running at once: 4.2 GiB on 8 CPUs and 2.8 GiB on 4.
  GitHub's documentation gives its standard Linux runners 16 GB and the
  arm64 macOS runner, which builds the macOS wheel, 7 GB. The macOS build
  was not measured, and its peak need not match x86-64 Linux's; the
  release runs in `docs/CI_RELEASE.md` built that wheel, so whatever its
  peak is, it has not failed there.
- **More codegen units do not make thin LTO faster here.** `thin-cgu16`
  took 41 s longer cold and 68 s longer warm than `thin-cgu1`, with 30%
  more CPU time: the thin link then has 16 times as many modules to
  summarize, import between and optimize. Only without LTO do the extra
  units pay, because then nothing is optimized across them: `off-cgu16`
  rebuilt in 38 s.
- **Every build is reproducible.** Each variant's extension had the same
  SHA-256 in every one of its builds, cold or warm, on 4 or 8 CPUs.

## Wheel size

| Variant | Wheel (bytes) | vs `fat-cgu1` | Extension, uncompressed (bytes) | vs `fat-cgu1` |
| --- | --- | --- | --- | --- |
| `fat-cgu1` | 30,635,639 | | 83,554,888 | |
| `thin-cgu1` | 30,811,988 | +0.6% | 90,453,104 | +8.3% |
| `thin-cgu16` | 43,335,992 | +41.5% | 129,977,696 | +55.6% |
| `off-cgu16` | 41,286,017 | +34.8% | 126,151,952 | +51.0% |

The wheel's size varies by a few bytes between builds of one variant (the
archive's timestamps); the extension does not. These are x86-64 Linux
wheels built on the host (tagged `manylinux_2_34` there, against glibc
2.41), not the published `manylinux_2_28` ones; the size ratios between
variants are what carries over, not the bytes.

## Runtime

`bench_core.py`, 20 trials per variant. "Ratio" is the geometric mean, over
the 47 benchmarks, of each benchmark's median time divided by its median
under `fat-cgu1`. The 75th percentile is `statistics.quantiles`' default
(exclusive) method over the 20 trials:

| Variant | Ratio | Per benchmark | Median above `fat-cgu1`'s 75th percentile | Operators (34) | I/O and end to end (13) | Peak RSS (MiB) |
| --- | --- | --- | --- | --- | --- | --- |
| `fat-cgu1` | 1.000 | | | 1.000 | 1.000 | 216 (191–240) |
| `thin-cgu1` | 1.031 | 0.983–1.079 | 23 of 47 | 1.030 | 1.034 | 198 (193–243) |
| `thin-cgu16` | 1.073 | 1.007–1.119 | 40 of 47 | 1.071 | 1.078 | 202 (200–228) |
| `off-cgu16` | 1.227 | 1.046–1.421 | 46 of 47 | 1.253 | 1.162 | 228 (202–257) |

Selected benchmarks, median (range) in ms:

| Benchmark | Rows | `fat-cgu1` | `thin-cgu1` | `thin-cgu16` | `off-cgu16` |
| --- | --- | --- | --- | --- | --- |
| `sort` | 1,000,000 | 119.81 (109.73–138.42) | 120.23 (113.44–151.12) | 122.66 (118.06–152.11) | 132.30 (127.03–166.28) |
| `group_ordered` | 100,000 | 52.23 (50.82–78.31) | 53.50 (51.33–78.60) | 55.20 (53.21–56.85) | 61.64 (59.93–90.12) |
| `e2e_csv_filter` | 1,000,000 | 34.22 (33.77–36.04) | 35.30 (34.77–66.21) | 37.88 (37.11–73.85) | 38.57 (38.13–39.94) |
| `read_csv` | 1,000,000 | 34.48 (33.61–36.71) | 35.75 (35.08–37.10) | 38.12 (37.14–39.27) | 38.27 (37.10–67.96) |
| `window_cumsum` | 100,000 | 17.11 (16.57–17.36) | 17.39 (16.88–17.63) | 17.64 (17.21–27.93) | 20.09 (19.45–55.18) |
| `join` | 100,000 × 100,000 | 6.83 (5.98–7.66) | 7.38 (6.27–10.93) | 7.31 (6.82–8.11) | 8.34 (7.53–9.26) |
| `filter` | 10,000 | 0.64 (0.55–1.19) | 0.67 (0.58–0.80) | 0.70 (0.61–0.83) | 0.85 (0.70–0.99) |

`python benchmarks/release_profiles/run.py summary` prints all 47 from
`results/bench.jsonl`.

- **`thin-cgu1`'s 3% is small next to one benchmark's noise but
  consistent.** Its median exceeded `fat-cgu1`'s 75th percentile in 23 of
  the 47 benchmarks and fell below `fat-cgu1`'s median in only one. Most
  `bench_core.py` benchmarks take under 10 ms, where per-call planning is
  a large share of the time; the 1M-row sorts, filters and reads differed
  by 0–4%.
- **The no-LTO control is the outlier**, 23% slower, and up to 42% on the
  smallest operator benchmarks. Cross-crate inlining between `ltseq_core`,
  DataFusion and arrow is worth that much here.
- **Memory at runtime does not differ.** Peak RSS of the benchmark process
  ranged 191–257 MiB with every variant, and the ranges overlap.

The suite, a planning-heavy workload of small tables, showed the same
order:

| Variant | Outcome | Wall (s) | CPU user+sys (s) | vs `fat-cgu1` |
| --- | --- | --- | --- | --- |
| `fat-cgu1` | 25,578 passed, 67 skipped | 163.6 | 1,198 | |
| `thin-cgu1` | the same outcomes | 168.3 | 1,237 | +3.3% CPU |
| `thin-cgu16` | the same outcomes | 176.2 | 1,304 | +8.9% CPU |
| `off-cgu16` | the same outcomes | 199.3 | 1,479 | +23.4% CPU |

Each variant ran the suite once, in this order, one after the other, so
the load average at each start (10–12) was left by the run before it. Its CPU
times agree with `bench_core.py`'s ratios; one run each cannot separate
`thin-cgu1`'s 3% from noise on its own.

## Correctness and #242

`tools/xdist_bench.py compare` found the same node IDs with the same
outcomes and skip reasons in all four runs.

`transpiler::resolve` catches a panic in DataFusion's type coercion
(#242), which needs the unwinding panic strategy. No variant changes it:
none sets `panic`, the build logs kept (each variant's last cold and warm
build) show no `-C panic` flag, and every extension imports the
`_Unwind_*` functions it unwinds with. The overflow #242 was filed for
panics only in a debug build; a release build wraps it, so the tests that
exercise it (`test_a_type_datafusion_cannot_compute_is_an_ordinary_error`
and the rest of `test_literal_review_regressions.py`) checked each
variant's release behaviour, which was the same in all four, not the
catch itself. Whether any test makes a release build panic and recover
was not checked.

The release workflow's own gates, the Quickstart in a clean virtual
environment and the suite on Python 3.13, 3.14 and 3.15 on every
platform, were not run.

## For the owner

Nothing was changed. If the build's time or memory is worth 3% of runtime
on these benchmarks, `thin-cgu1` is the profile to try:
`lto = "thin"` with `codegen-units = 1` in `[profile.release]`, which the
`flamegraph` profile inherits. It would need, before adoption:

- **A dry run of `release.yml` on GitHub**, which a pull request touching
  `Cargo.toml` starts. It would show the wheel jobs' build time on the
  4-CPU Linux runners and the 3-CPU macOS one, and the macOS memory. None
  of that was measured here, and the release's wall time is set by the
  macOS runner queue more than by the builds (`docs/CI_RELEASE.md`).
- **A runtime check on the workloads that matter to users.** `bench_core`
  measures small, planning-bound calls; the ClickBench comparison
  (`bench_vs.py`) and the autoresearch keep/discard gate were not run.
  Their baselines would also need rebuilding under the new profile, since
  a comparison across profiles would show the 3% as a regression of
  whatever change it was measuring.

`thin-cgu16` and `off-cgu16` lose on size or speed for a build that is not
faster than `thin-cgu1`'s, except `off-cgu16`'s 38 s rebuild. That rebuild
might suit a separate profile for local iteration (as `flamegraph` is
separate), but its 23% slower runtime makes it unsuitable for measuring
performance, which is what a local release build is mostly for here.

## Limitations

- One machine and one architecture: x86-64 Linux, built on the host with
  rustc 1.97.1. The published wheels are built in the `manylinux_2_28`
  container on x86-64 and aarch64 Linux, and natively on arm64 macOS, with
  the runner's stable Rust; DataFusion 56 itself is built with 1.99.1,
  which was not installed here. Nothing ran on GitHub's runners.
- Two cold builds per variant on 8 CPUs, one on 4 CPUs for two variants.
  The 4-CPU figures are single runs.
- The suite ran once per variant, on Python 3.13 only.
- `bench_core.py` is the only runtime workload, beside the suite. Its
  timings are the mean of three calls each, many of them under 1 ms.
- Only `lto` and `codegen-units` varied. `opt-level`, `strip`, target CPU
  features and profile-guided optimization were not part of the question.
- The driver was written during the spike: the first 5 benchmark trials
  were discarded (their memory figure was wrong), and the first test runs
  were repeated after 33 tests failed in every variant alike because their
  subprocesses could not import the uninstalled package. The figures above
  are the repeated runs.
