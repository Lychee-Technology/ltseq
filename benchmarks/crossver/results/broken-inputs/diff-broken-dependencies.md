# `v0.1.0` against `broken-dependencies`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `ab57765a3f1e4685`
  - foundation v1 (`a5295552f38f5e36`): 2 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Candidate `broken-dependencies` (`wheel:ltseq-0.1.0-cp313-abi3-linux_x86_64.whl`): ltseq 0.1.0, commit not recorded, wheel `de181bf0155d96d8`, compiler not recorded; run `ab57765a3f1e4685`
  - foundation v1 (`a5295552f38f5e36`): 2 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Same build: no
- Interleaved: yes
- Data `events-10k`: file `e2c8ae1968dfd048`

Wall times show the median and 25th to 75th percentiles across trials.
Ratios are medians of within-block ratios of medians (candidate/base). The range covers wall ratios.
Other CPU shows the maximum cores used by other processes per side. Treat busy runs with caution.
Only validated answers to the same question get ratios. No threshold is applied.

## Equivalent contracts

Ratios require the same contract and pinned engine layout.

- Base layout: target_partitions 4, batch_size 8192
- Candidate layout: target_partitions 4, batch_size 8192

| Workload | Status | Base wall | Candidate wall | Other CPU (base / candidate) | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|---|
| filter_project_10k | environment mismatch | 1.77 ms (1.67 ms to 1.92 ms) | environment mismatch | 0.364 / n/a | suppressed |  |  |  |  |
| window_lag_10k | environment mismatch | 2.33 ms (2.27 ms to 2.40 ms) | environment mismatch | 0.267 / n/a | suppressed |  |  |  |  |
| group_sum_10k | environment mismatch | 2.97 ms (2.82 ms to 3.04 ms) | environment mismatch | 0.128 / n/a | suppressed |  |  |  |  |
| sort_tail_10k | environment mismatch | 9.06 ms (8.67 ms to 9.28 ms) | environment mismatch | 0.000 / n/a | suppressed |  |  |  |  |
| session_count_10k | environment mismatch | 0.68 ms (0.67 ms to 0.74 ms) | environment mismatch | 0.338 / n/a | suppressed |  |  |  |  |
| pattern_count_10k | environment mismatch | 0.97 ms (0.95 ms to 1.02 ms) | environment mismatch | 0.069 / n/a | suppressed |  |  |  |  |

- every workload: candidate: uv pip check --python failed (1): Using Python 3.13.18 environment at: envs/de181bf0155d96d8-11ecab28af4b59df-py3.13 Checked 3 packages in 0.33ms Found 1 incompatibility The package `ltseq` requires `pyarrow>=999`, but `26.0.1` is installed

## Defaults

Each build runs its own preferred adapter at its own default layout.

| Workload | Status | Base wall | Candidate wall | Other CPU (base / candidate) | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|---|
| filter_project_10k | environment mismatch | 1.72 ms (1.70 ms to 1.76 ms) | environment mismatch | 0.104 / n/a | suppressed |  |  |  |  |
| window_lag_10k | environment mismatch | 2.25 ms (2.19 ms to 2.31 ms) | environment mismatch | 0.077 / n/a | suppressed |  |  |  |  |
| group_sum_10k | environment mismatch | 2.67 ms (2.59 ms to 2.94 ms) | environment mismatch | 0.658 / n/a | suppressed |  |  |  |  |
| sort_tail_10k | environment mismatch | 9.20 ms (8.76 ms to 9.96 ms) | environment mismatch | 0.077 / n/a | suppressed |  |  |  |  |
| session_count_10k | environment mismatch | 0.67 ms (0.61 ms to 0.69 ms) | environment mismatch | 0.289 / n/a | suppressed |  |  |  |  |
| pattern_count_10k | environment mismatch | unverified | environment mismatch | 0.273 / n/a | suppressed |  |  |  |  |

- every workload: candidate: uv pip check --python failed (1): Using Python 3.13.18 environment at: envs/de181bf0155d96d8-11ecab28af4b59df-py3.13 Checked 3 packages in 0.33ms Found 1 incompatibility The package `ltseq` requires `pyarrow>=999`, but `26.0.1` is installed
- `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
