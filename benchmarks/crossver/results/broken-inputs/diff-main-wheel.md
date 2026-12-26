# `v0.1.0` against `main-wheel`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `ab57765a3f1e4685`
  - foundation v1 (`a5295552f38f5e36`): 2 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Candidate `main-wheel` (`wheel:ltseq-0.1.0-cp313-abi3-linux_x86_64.whl`): ltseq 0.1.0, commit `062b84045a8116339e57978762e7bb3aa70601ef`, wheel `105ec1a4781fba0b`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `ab57765a3f1e4685`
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
| filter_project_10k | comparable | 1.77 ms (1.67 ms to 1.92 ms) | 1.78 ms (1.67 ms to 1.85 ms) | 0.364 / 0.000 | 0.981 | 0.968 to 0.994 | 0.941 | 0.955 | 0.999 |
| window_lag_10k | comparable | 2.33 ms (2.27 ms to 2.40 ms) | 2.31 ms (2.27 ms to 2.42 ms) | 0.267 / 0.052 | 0.983 | 0.976 to 0.990 | 0.976 | 0.957 | 1.000 |
| group_sum_10k | comparable | 2.97 ms (2.82 ms to 3.04 ms) | 3.01 ms (2.85 ms to 3.19 ms) | 0.128 / 0.000 | 1.029 | 1.001 to 1.057 | 1.068 | 1.026 | 0.997 |
| sort_tail_10k | comparable | 9.06 ms (8.67 ms to 9.28 ms) | 3.71 ms (3.46 ms to 4.07 ms) | 0.000 / 0.377 | 0.415 | 0.389 to 0.441 | 0.417 | 0.415 | 0.912 |
| session_count_10k | comparable | 0.68 ms (0.67 ms to 0.74 ms) | 0.73 ms (0.71 ms to 0.74 ms) | 0.338 / 0.305 | 1.059 | 1.030 to 1.089 | 0.979 | n/a | 1.001 |
| pattern_count_10k | comparable | 0.97 ms (0.95 ms to 1.02 ms) | 1.02 ms (1.00 ms to 1.05 ms) | 0.069 / 0.000 | 1.047 | 1.032 to 1.063 | 1.031 | n/a | 0.997 |

## Defaults

Each build runs its own preferred adapter at its own default layout.

| Workload | Status | Base wall | Candidate wall | Other CPU (base / candidate) | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|---|
| filter_project_10k | comparable | 1.72 ms (1.70 ms to 1.76 ms) | 1.78 ms (1.71 ms to 1.82 ms) | 0.104 / 0.100 | 1.019 | 0.970 to 1.068 | 1.037 | 1.041 | 0.998 |
| window_lag_10k | comparable | 2.25 ms (2.19 ms to 2.31 ms) | 2.19 ms (2.14 ms to 2.28 ms) | 0.077 / 0.077 | 0.975 | 0.970 to 0.981 | 1.007 | 0.991 | 1.000 |
| group_sum_10k | comparable | 2.67 ms (2.59 ms to 2.94 ms) | 2.69 ms (2.49 ms to 2.76 ms) | 0.658 / 0.340 | 0.946 | 0.825 to 1.067 | 0.945 | 0.964 | 1.003 |
| sort_tail_10k | comparable | 9.20 ms (8.76 ms to 9.96 ms) | 3.39 ms (3.30 ms to 3.46 ms) | 0.077 / 0.565 | 0.361 | 0.329 to 0.393 | 0.384 | 0.361 | 0.892 |
| session_count_10k | comparable | 0.67 ms (0.61 ms to 0.69 ms) | 0.69 ms (0.64 ms to 0.76 ms) | 0.289 / 0.931 | 1.089 | 0.950 to 1.228 | 1.061 | n/a | 0.999 |
| pattern_count_10k | changed semantics | unverified | 1.00 ms (0.94 ms to 1.06 ms) | 0.273 / 0.368 | suppressed |  |  |  |  |

- `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
