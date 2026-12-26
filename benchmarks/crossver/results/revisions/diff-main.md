# `v0.1.0` against `main`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `a4bef64392433417`
  - foundation v1 (`a5295552f38f5e36`): 6 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Candidate `main` (`commit:062b84045a8116339e57978762e7bb3aa70601ef`): ltseq 0.1.0, commit `062b84045a8116339e57978762e7bb3aa70601ef`, wheel `105ec1a4781fba0b`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `a4bef64392433417`
  - foundation v1 (`a5295552f38f5e36`): 6 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Same build: no
- Interleaved: yes
- Data `events-1m`: file `6809fa4b55a13679`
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
| filter_project | comparable | 7.33 ms (6.98 ms to 7.95 ms) | 7.28 ms (6.94 ms to 8.01 ms) | 0.238 / 0.165 | 1.008 | 0.805 to 1.031 | 0.988 | 1.034 | 0.992 |
| window_lag | comparable | 64.66 ms (63.93 ms to 66.05 ms) | 65.14 ms (64.40 ms to 66.15 ms) | 0.735 / 0.060 | 0.997 | 0.984 to 1.027 | 1.009 | 1.035 | 0.992 |
| group_sum | comparable | 14.57 ms (14.36 ms to 14.90 ms) | 15.05 ms (14.66 ms to 18.92 ms) | 0.180 / 0.336 | 1.019 | 0.852 to 1.316 | 1.020 | 1.021 | 0.997 |
| sort_tail | comparable | 1.428 s (1.416 s to 1.447 s) | 116.02 ms (113.10 ms to 123.10 ms) | 0.082 / 0.170 | 0.081 | 0.078 to 0.087 | 0.143 | 0.081 | 0.498 |
| session_count | comparable | 6.69 ms (6.58 ms to 7.03 ms) | 6.69 ms (6.56 ms to 6.88 ms) | 0.255 / 0.345 | 0.978 | 0.909 to 1.529 | 0.953 | n/a | 1.009 |
| pattern_count | comparable | 7.18 ms (7.02 ms to 7.38 ms) | 7.52 ms (7.34 ms to 7.78 ms) | 0.774 / 1.148 | 1.062 | 0.993 to 1.196 | 1.061 | n/a | 1.003 |
| filter_project_10k | comparable | 1.83 ms (1.76 ms to 1.90 ms) | 1.80 ms (1.73 ms to 1.89 ms) | 0.152 / 0.181 | 0.970 | 0.918 to 1.077 | 0.989 | 0.992 | 0.998 |
| window_lag_10k | comparable | 2.23 ms (2.20 ms to 2.33 ms) | 2.33 ms (2.24 ms to 2.42 ms) | 0.090 / 0.390 | 1.045 | 0.960 to 1.074 | 1.052 | 1.032 | 0.998 |
| group_sum_10k | comparable | 2.91 ms (2.70 ms to 3.01 ms) | 3.12 ms (2.89 ms to 3.24 ms) | 0.327 / 0.339 | 1.094 | 0.956 to 1.243 | 1.138 | 1.098 | 0.998 |
| sort_tail_10k | comparable | 8.74 ms (8.05 ms to 9.12 ms) | 3.59 ms (3.45 ms to 3.72 ms) | 0.255 / 0.328 | 0.403 | 0.370 to 0.464 | 0.400 | 0.403 | 0.909 |
| session_count_10k | comparable | 0.73 ms (0.68 ms to 0.74 ms) | 0.73 ms (0.69 ms to 0.75 ms) | 0.308 / 0.327 | 1.005 | 0.970 to 1.084 | 0.989 | n/a | 0.999 |
| pattern_count_10k | comparable | 0.97 ms (0.94 ms to 1.00 ms) | 0.98 ms (0.97 ms to 1.03 ms) | 0.719 / 0.747 | 1.020 | 0.913 to 1.178 | 0.998 | n/a | 1.001 |

## Defaults

Each build runs its own preferred adapter at its own default layout.

| Workload | Status | Base wall | Candidate wall | Other CPU (base / candidate) | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|---|
| filter_project | comparable | 6.94 ms (6.64 ms to 7.80 ms) | 7.20 ms (6.65 ms to 7.79 ms) | 0.122 / 0.044 | 1.029 | 0.843 to 1.097 | 0.981 | 0.976 | 0.990 |
| window_lag | comparable | 65.26 ms (64.39 ms to 68.11 ms) | 66.11 ms (65.14 ms to 68.29 ms) | 0.818 / 0.870 | 1.016 | 0.948 to 1.037 | 1.013 | 1.019 | 0.992 |
| group_sum | comparable | 14.02 ms (13.35 ms to 14.70 ms) | 14.48 ms (13.67 ms to 15.08 ms) | 0.237 / 0.137 | 1.013 | 0.950 to 1.133 | 1.019 | 1.020 | 1.002 |
| sort_tail | comparable | 1.431 s (1.410 s to 1.441 s) | 113.65 ms (110.49 ms to 118.02 ms) | 0.100 / 0.157 | 0.080 | 0.075 to 0.082 | 0.151 | 0.080 | 0.482 |
| session_count | comparable | 5.50 ms (5.19 ms to 5.95 ms) | 6.43 ms (4.82 ms to 6.76 ms) | 0.611 / 0.637 | 1.075 | 0.805 to 1.310 | 1.015 | n/a | 0.997 |
| pattern_count | changed semantics | unverified | 7.51 ms (7.44 ms to 7.63 ms) | 0.128 / 0.867 | suppressed |  |  |  |  |
| filter_project_10k | comparable | 1.82 ms (1.76 ms to 1.85 ms) | 1.84 ms (1.73 ms to 1.90 ms) | 0.687 / 0.195 | 0.995 | 0.912 to 1.071 | 0.975 | 1.002 | 0.998 |
| window_lag_10k | comparable | 2.24 ms (2.19 ms to 2.31 ms) | 2.26 ms (2.19 ms to 2.36 ms) | 0.102 / 0.455 | 1.000 | 0.978 to 1.059 | 1.016 | 1.016 | 0.997 |
| group_sum_10k | comparable | 2.69 ms (2.61 ms to 2.78 ms) | 2.64 ms (2.59 ms to 2.82 ms) | 0.484 / 0.472 | 0.976 | 0.904 to 1.011 | 0.957 | 0.981 | 0.999 |
| sort_tail_10k | comparable | 8.71 ms (8.39 ms to 8.97 ms) | 3.51 ms (3.41 ms to 3.73 ms) | 0.607 / 0.252 | 0.404 | 0.386 to 0.432 | 0.440 | 0.403 | 0.902 |
| session_count_10k | comparable | 0.71 ms (0.67 ms to 0.75 ms) | 0.72 ms (0.68 ms to 0.75 ms) | 0.510 / 0.543 | 1.010 | 0.883 to 1.068 | 1.013 | n/a | 1.001 |
| pattern_count_10k | changed semantics | unverified | 1.00 ms (0.96 ms to 1.03 ms) | 0.559 / 0.678 | suppressed |  |  |  |  |

- `pattern_count`, `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count`, `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
