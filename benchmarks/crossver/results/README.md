# Committed runs

Evidence for #599, not a baseline and not a performance claim about a release.
Each directory holds a run with every raw sample, and the diffs computed from
it; `test_crossver_benchmark.py` checks that the diffs are what the runs give.
How to read them: [BENCHMARK_CROSS_VERSION.md](../../../docs/BENCHMARK_CROSS_VERSION.md).

The raw files retain the earlier worker digests (`a5295552f38f5e36` for
foundation, `8820f38503608923` for public). That worker digested each result
between trials, so later RSS peaks can include memory retained by validation.
It also timed grouped scalar planning inside execution, let a probe run before
`setup_s` in some builds only, and accepted float sums within 1e-9 where the
suites now ask for 1e-11. The reports were
regenerated using paired block ratios; the samples were not remeasured.
Remeasure with the current worker before using these builds as baselines.

Measured on 2026-12-24, unless a section says otherwise, in an LXC container
with 8 of the CPUs of an Intel Core i7-8700K. The container shares its host, so
expect more noise than on a machine of its own.

## `revisions`: the same build twice, and two revisions

`v0.1.0`, `v0.1.0` again and `main` at `062b840`, interleaved in one run of
6 blocks, so the A/A pair shows the noise of the comparison beside it.

- [A/A](revisions/diff-v0.1.0-again.md): identical builds differ by up to 9.6% in
  paired wall time (`group_sum`, equivalent lane), and by up to 1.24 times
  in one block (`group_sum`).
- [`v0.1.0` against `main`](revisions/diff-main.md): `sort_tail` takes 0.08 times
  as long at 1,000,000 rows, and 0.40 times at
  10,000, which is what #582 changed. The other wall ratios of the equivalent
  lane are within 10% of 1, about what the A/A shows. In the defaults lane
  `session_count` has 1.075, but its blocks range from 0.81 to 1.31, so it shows
  nothing; `pattern_count` has no ratio: since #573 the call needs a declared
  order, so the two builds answer different contracts.

```bash
python benchmarks/crossver/cli.py run --subject v0.1.0=tag:v0.1.0 --subject v0.1.0-again=tag:v0.1.0 \
  --subject main=commit:062b84045a8116339e57978762e7bb3aa70601ef --blocks 6 --out OUT
```

## `public-data`: the dataset catalog

[`v0.1.0` against `main`](public-data/diff-main.md) on New York's yellow taxi
trips of January 2023, from release `v0.1.0` of the catalog, pinned to its commit
and manifest digest. Measured on 2026-12-25. The catalog's tool downloaded the
prepared files from the release, and they have the digests the manifest states.
The upstream file was in the cache and was checked as well. Paired wall ratios differ
from 1 by up to 8%. The run has no A/A pair, so it cannot say whether any of that is more than
noise.

It is the second run on this data. The first was set aside for its
`other_cpu_cores`, not its ratios: something else on the host used more than one
core beside 22 of its 96 processes, up to 7.4. Here the most was 0.7.

The float sums of `zone_totals` came out with two to five different last digits
among the five trials of each process. Each of those results was judged.

```bash
python benchmarks/crossver/cli.py run --suite public --subject v0.1.0=tag:v0.1.0 \
  --subject main=commit:062b84045a8116339e57978762e7bb3aa70601ef --out OUT
```

The same data then worked with `--offline`. Changed or missing data stopped the
command before any measurement, with exit status 2 (paths and digests
shortened; the last line is from the preparation step alone, with an empty store):

```text
error: taxi-small-ordered: the prepared file in the cache has the digest d9c2331d…, but the pinned manifest states 7f699902…: …
error: taxi-small-ordered: the source yellow_tripdata_2023_01 in the cache has the digest 40120d30…, but the pinned manifest states 32df6f67…: …
error: taxi-small-ordered: the catalog's tool refused: CACHE_MISSING_OFFLINE: Prepared variant 'original' missing locally in offline mode: …
error: taxi-small-ordered: the store lacks the catalog commit 9aaaeba4717dbabde67416efc0062de1c9bd22b1; name a clone with --catalog
```

## `broken-inputs`: wheels, good and broken

`v0.1.0` against three wheel files, at 10,000 rows. The broken ones are made
from the good one with `faults.py`.

- [A good wheel](broken-inputs/diff-main-wheel.md): compared like a revision. Its
  commit is known because the same store built it.
- [Broken behaviour](broken-inputs/diff-broken-behaviour.md): a wrong result, a
  failure, an unsupported workload and an equivalent adapter, side by side. Only
  the last and the untouched workloads have ratios.
- [Impossible dependencies](broken-inputs/diff-broken-dependencies.md): the
  environment cannot be made, so nothing was measured.

```bash
python benchmarks/crossver/faults.py GOOD.whl FAULTS
python benchmarks/crossver/cli.py run --subject v0.1.0=tag:v0.1.0 --subject main-wheel=wheel:GOOD.whl \
  --subject broken-behaviour=wheel:FAULTS/behaviour/GOOD.whl \
  --subject broken-dependencies=wheel:FAULTS/dependencies/GOOD.whl --workload '*_10k' --blocks 2 --out OUT
```

Inputs that name no usable build stop the command before any measurement, with
exit status 2:

```text
error: ltseq-0.1.0-cp313-abi3-linux_x86_64.whl: ltseq/__init__.py does not match the wheel's RECORD
error: ltseq-0.1.0-cp313-abi3-linux_x86_64.whl is not a readable wheel: File is not a zip file
error: the repository has no tag v9.9
```

With the checkout's `py-ltseq` added to a measured environment through a `.pth`
file, every process refused to run and reported an environment mismatch:
`sys.path entry $REPO/py-ltseq also holds an ltseq`.
