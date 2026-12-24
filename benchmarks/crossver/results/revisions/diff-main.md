# foundation v1: `v0.1.0` against `main`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `b8e930f0845c1ebc`
- Candidate `main` (`commit:062b84045a8116339e57978762e7bb3aa70601ef`): ltseq 0.1.0, commit `062b84045a8116339e57978762e7bb3aa70601ef`, wheel `105ec1a4781fba0b`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `b8e930f0845c1ebc`
- Same build: no
- Interleaved: yes
- 6 blocks of 5 trials after 2 warm-ups, each block a new process
- Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)

Times are medians with the 25th to 75th percentile. A ratio is candidate over base, below 1 where the
candidate is faster; the block range is its spread over the blocks. No ratio is given where the two
results do not answer the same, validated question. No threshold is applied.

## Equivalent contracts

Both builds answer the same contract at the same pinned engine layout.

Layout: target_partitions 4, batch_size 8192.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project | comparable | 7.61 ms (7.01 ms to 8.04 ms) | 8.04 ms (7.54 ms to 8.79 ms) | 1.055 | 0.994 to 1.206 | 1.052 | 1.019 | 1.002 |
| window_lag | comparable | 64.60 ms (63.94 ms to 66.60 ms) | 65.59 ms (64.72 ms to 67.67 ms) | 1.015 | 0.959 to 1.032 | 1.014 | 1.094 | 0.999 |
| group_sum | comparable | 14.78 ms (14.42 ms to 16.17 ms) | 14.82 ms (14.50 ms to 15.14 ms) | 1.003 | 0.833 to 1.053 | 1.019 | 1.003 | 1.011 |
| sort_tail | comparable | 1.461 s (1.439 s to 1.476 s) | 117.68 ms (114.00 ms to 125.53 ms) | 0.081 | 0.078 to 0.084 | 0.143 | 0.081 | 0.501 |
| session_count | comparable | 7.07 ms (6.55 ms to 8.13 ms) | 7.07 ms (6.55 ms to 8.50 ms) | 1.000 | 0.901 to 1.272 | 0.964 | n/a | 0.997 |
| pattern_count | comparable | 7.27 ms (7.12 ms to 7.48 ms) | 7.66 ms (7.45 ms to 8.34 ms) | 1.054 | 0.872 to 1.184 | 1.060 | n/a | 0.997 |
| filter_project_10k | comparable | 1.80 ms (1.74 ms to 1.90 ms) | 1.77 ms (1.71 ms to 1.81 ms) | 0.982 | 0.899 to 1.051 | 1.031 | 0.959 | 0.996 |
| window_lag_10k | comparable | 2.29 ms (2.22 ms to 2.39 ms) | 2.29 ms (2.20 ms to 2.42 ms) | 0.998 | 0.958 to 1.047 | 1.000 | 1.002 | 0.996 |
| group_sum_10k | comparable | 2.79 ms (2.68 ms to 2.95 ms) | 2.97 ms (2.86 ms to 3.19 ms) | 1.063 | 1.026 to 1.163 | 1.032 | 1.064 | 0.993 |
| sort_tail_10k | comparable | 8.37 ms (8.19 ms to 8.76 ms) | 3.55 ms (3.43 ms to 3.65 ms) | 0.425 | 0.406 to 0.434 | 0.421 | 0.424 | 0.913 |
| session_count_10k | comparable | 0.75 ms (0.69 ms to 0.77 ms) | 0.70 ms (0.67 ms to 0.74 ms) | 0.942 | 0.888 to 1.006 | 0.957 | n/a | 0.998 |
| pattern_count_10k | comparable | 0.99 ms (0.95 ms to 1.02 ms) | 0.94 ms (0.91 ms to 0.99 ms) | 0.953 | 0.906 to 1.068 | 0.985 | n/a | 0.997 |

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project | comparable | 7.02 ms (6.63 ms to 7.66 ms) | 7.03 ms (6.74 ms to 7.45 ms) | 1.001 | 0.945 to 1.143 | 1.025 | 0.957 | 0.982 |
| window_lag | comparable | 64.97 ms (64.25 ms to 67.35 ms) | 66.02 ms (64.92 ms to 68.41 ms) | 1.016 | 0.931 to 1.030 | 1.024 | 1.009 | 0.997 |
| group_sum | comparable | 13.53 ms (13.02 ms to 14.10 ms) | 14.13 ms (13.70 ms to 14.77 ms) | 1.045 | 0.996 to 1.120 | 1.008 | 1.044 | 0.995 |
| sort_tail | comparable | 1.452 s (1.436 s to 1.497 s) | 113.73 ms (107.74 ms to 117.09 ms) | 0.078 | 0.071 to 0.084 | 0.147 | 0.078 | 0.464 |
| session_count | comparable | 5.82 ms (5.33 ms to 6.39 ms) | 6.29 ms (5.66 ms to 6.70 ms) | 1.082 | 0.820 to 1.239 | 1.043 | n/a | 0.994 |
| pattern_count | changed semantics | unverified | 7.70 ms (7.53 ms to 7.95 ms) | suppressed |  |  |  |  |
| filter_project_10k | comparable | 1.83 ms (1.78 ms to 1.90 ms) | 1.87 ms (1.79 ms to 1.97 ms) | 1.021 | 0.907 to 1.049 | 1.020 | 1.033 | 0.996 |
| window_lag_10k | comparable | 2.23 ms (2.20 ms to 2.28 ms) | 2.24 ms (2.19 ms to 2.29 ms) | 1.004 | 0.984 to 1.052 | 1.017 | 1.000 | 0.997 |
| group_sum_10k | comparable | 2.64 ms (2.49 ms to 2.84 ms) | 2.64 ms (2.50 ms to 2.74 ms) | 0.999 | 0.896 to 1.091 | 0.993 | 1.003 | 0.998 |
| sort_tail_10k | comparable | 8.75 ms (8.31 ms to 9.07 ms) | 3.60 ms (3.41 ms to 3.71 ms) | 0.411 | 0.357 to 0.454 | 0.463 | 0.411 | 0.911 |
| session_count_10k | comparable | 0.68 ms (0.64 ms to 0.76 ms) | 0.69 ms (0.65 ms to 0.74 ms) | 1.017 | 0.837 to 1.106 | 1.063 | n/a | 1.001 |
| pattern_count_10k | changed semantics | unverified | 0.99 ms (0.92 ms to 1.03 ms) | suppressed |  |  |  |  |

- `pattern_count`, `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count`, `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
