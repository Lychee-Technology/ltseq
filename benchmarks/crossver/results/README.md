# Committed runs

Evidence for #599, not a baseline and not a performance claim about a release.
Each directory holds a run with every raw sample, and the diffs computed from
it; `test_crossver_benchmark.py` checks that the diffs are what the runs give.
How to read them: [BENCHMARK_CROSS_VERSION.md](../../../docs/BENCHMARK_CROSS_VERSION.md).

Measured on 2026-12-24 in an LXC container with 8 of the CPUs of an Intel Core
i7-8700K. The container shares its host, so expect more noise than on a machine
of its own.

## `revisions`: the same build twice, and two revisions

`v0.1.0`, `v0.1.0` again and `main` at `062b840`, interleaved in one run of
6 blocks, so the A/A pair shows the noise of the comparison beside it.

- [A/A](revisions/diff-v0.1.0-again.md): identical builds differ by up to 7% in
  the median wall time (`session_count`, defaults lane), and by up to 1.24 times
  in one block (`group_sum`).
- [`v0.1.0` against `main`](revisions/diff-main.md): `sort_tail` takes 0.08 times
  as long at 1,000,000 rows, with half the peak memory, and 0.41 times at
  10,000, which is what #582 changed. The other wall ratios of the equivalent
  lane are within 8% of 1, about what the A/A shows. In the defaults lane
  `session_count` has 1.17, but its blocks range from 0.81 to 1.31, so it shows
  nothing; `pattern_count` has no ratio: since #573 the call needs a declared
  order, so the two builds answer different contracts.

```bash
python benchmarks/crossver/cli.py run --subject v0.1.0=tag:v0.1.0 --subject v0.1.0-again=tag:v0.1.0 \
  --subject main=commit:062b84045a8116339e57978762e7bb3aa70601ef --blocks 6 --out OUT
```

## `public-data`: the dataset catalog

[`v0.1.0` against `main`](public-data/diff-main.md) on New York's yellow taxi
trips of January 2023, pinned to a catalog commit and manifest digest. The
upstream file was downloaded and prepared on this machine, and the prepared
files have the digests the catalog states. Medians differ by up to 6%. The run
has no A/A pair, so it cannot say whether any of that is more than noise.

The float sums of `zone_totals` came out with two to five different last digits
among the five trials of each process. Each of those results was judged.

```bash
python benchmarks/crossver/cli.py run --suite public --subject v0.1.0=tag:v0.1.0 \
  --subject main=commit:062b84045a8116339e57978762e7bb3aa70601ef --out OUT
```

The catalog commit was taken from a local clone with `--catalog CLONE`. The same
data then worked with `--offline`. Changed data stopped the command before
any measurement, with exit status 2 (paths and digests shortened):

```text
error: taxi-small-ordered: the prepared file in the cache has the digest a637822e…, but the pinned manifest states badef3ba…: …
error: taxi-small-ordered: the source yellow_tripdata_2023_01 in the cache has the digest 40120d30…, but the pinned manifest states 32df6f67…: …
error: taxi-small-ordered: the catalog's tool refused: CACHE_MISSING_OFFLINE: Raw cache missing for 'yellow_tripdata_2023_01' in offline mode: …
error: taxi-small-ordered: the store lacks the catalog commit dbf96da95ef1b040a42f047a4c7f2851de717cb6; name a clone with --catalog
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
