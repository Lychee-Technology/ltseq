# foundation v1: `v0.1.0` against `main`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `a4bef64392433417`
- Candidate `main` (`commit:062b84045a8116339e57978762e7bb3aa70601ef`): ltseq 0.1.0, commit `062b84045a8116339e57978762e7bb3aa70601ef`, wheel `105ec1a4781fba0b`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `a4bef64392433417`
- Same build: no
- Interleaved: yes
- 6 blocks of 5 trials after 2 warm-ups, each block a new process
- Data `events-1m`: file `6809fa4b55a13679`
- Data `events-10k`: file `e2c8ae1968dfd048`
- Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)

Times are medians with the 25th to 75th percentile. A ratio is candidate over base, below 1 where the
candidate is faster; the block range is its spread over the blocks. No ratio is given where the two
results do not answer the same, validated question. No threshold is applied.

## Equivalent contracts

Both builds answer the same contract at the same pinned engine layout.

Layout: target_partitions 4, batch_size 8192.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project | comparable | 7.33 ms (6.98 ms to 7.95 ms) | 7.28 ms (6.94 ms to 8.01 ms) | 0.993 | 0.805 to 1.031 | 0.982 | 1.014 | 0.996 |
| window_lag | comparable | 64.66 ms (63.93 ms to 66.05 ms) | 65.14 ms (64.40 ms to 66.15 ms) | 1.007 | 0.984 to 1.027 | 1.005 | 1.010 | 0.993 |
| group_sum | comparable | 14.57 ms (14.36 ms to 14.90 ms) | 15.05 ms (14.66 ms to 18.92 ms) | 1.033 | 0.852 to 1.316 | 1.034 | 1.033 | 0.998 |
| sort_tail | comparable | 1.428 s (1.416 s to 1.447 s) | 116.02 ms (113.10 ms to 123.10 ms) | 0.081 | 0.078 to 0.087 | 0.145 | 0.081 | 0.482 |
| session_count | comparable | 6.69 ms (6.58 ms to 7.03 ms) | 6.69 ms (6.56 ms to 6.88 ms) | 0.999 | 0.909 to 1.529 | 0.994 | n/a | 1.006 |
| pattern_count | comparable | 7.18 ms (7.02 ms to 7.38 ms) | 7.52 ms (7.34 ms to 7.78 ms) | 1.047 | 0.993 to 1.196 | 1.067 | n/a | 1.003 |
| filter_project_10k | comparable | 1.83 ms (1.76 ms to 1.90 ms) | 1.80 ms (1.73 ms to 1.89 ms) | 0.982 | 0.918 to 1.077 | 0.987 | 0.989 | 0.998 |
| window_lag_10k | comparable | 2.23 ms (2.20 ms to 2.33 ms) | 2.33 ms (2.24 ms to 2.42 ms) | 1.041 | 0.960 to 1.074 | 1.054 | 1.039 | 0.998 |
| group_sum_10k | comparable | 2.91 ms (2.70 ms to 3.01 ms) | 3.12 ms (2.89 ms to 3.24 ms) | 1.073 | 0.956 to 1.243 | 1.108 | 1.069 | 0.998 |
| sort_tail_10k | comparable | 8.74 ms (8.05 ms to 9.12 ms) | 3.59 ms (3.45 ms to 3.72 ms) | 0.411 | 0.370 to 0.464 | 0.404 | 0.411 | 0.920 |
| session_count_10k | comparable | 0.73 ms (0.68 ms to 0.74 ms) | 0.73 ms (0.69 ms to 0.75 ms) | 0.999 | 0.970 to 1.084 | 0.982 | n/a | 1.001 |
| pattern_count_10k | comparable | 0.97 ms (0.94 ms to 1.00 ms) | 0.98 ms (0.97 ms to 1.03 ms) | 1.009 | 0.913 to 1.178 | 1.012 | n/a | 0.999 |

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project | comparable | 6.94 ms (6.64 ms to 7.80 ms) | 7.20 ms (6.65 ms to 7.79 ms) | 1.037 | 0.843 to 1.097 | 0.988 | 1.020 | 0.985 |
| window_lag | comparable | 65.26 ms (64.39 ms to 68.11 ms) | 66.11 ms (65.14 ms to 68.29 ms) | 1.013 | 0.948 to 1.037 | 1.020 | 1.014 | 1.000 |
| group_sum | comparable | 14.02 ms (13.35 ms to 14.70 ms) | 14.48 ms (13.67 ms to 15.08 ms) | 1.032 | 0.950 to 1.133 | 1.022 | 1.036 | 1.000 |
| sort_tail | comparable | 1.431 s (1.410 s to 1.441 s) | 113.65 ms (110.49 ms to 118.02 ms) | 0.079 | 0.075 to 0.082 | 0.151 | 0.079 | 0.465 |
| session_count | comparable | 5.50 ms (5.19 ms to 5.95 ms) | 6.43 ms (4.82 ms to 6.76 ms) | 1.168 | 0.805 to 1.310 | 1.068 | n/a | 0.997 |
| pattern_count | changed semantics | unverified | 7.51 ms (7.44 ms to 7.63 ms) | suppressed |  |  |  |  |
| filter_project_10k | comparable | 1.82 ms (1.76 ms to 1.85 ms) | 1.84 ms (1.73 ms to 1.90 ms) | 1.011 | 0.912 to 1.071 | 1.011 | 1.014 | 0.998 |
| window_lag_10k | comparable | 2.24 ms (2.19 ms to 2.31 ms) | 2.26 ms (2.19 ms to 2.36 ms) | 1.010 | 0.978 to 1.059 | 1.030 | 1.014 | 0.997 |
| group_sum_10k | comparable | 2.69 ms (2.61 ms to 2.78 ms) | 2.64 ms (2.59 ms to 2.82 ms) | 0.985 | 0.904 to 1.011 | 0.992 | 0.999 | 0.999 |
| sort_tail_10k | comparable | 8.71 ms (8.39 ms to 8.97 ms) | 3.51 ms (3.41 ms to 3.73 ms) | 0.403 | 0.386 to 0.432 | 0.435 | 0.403 | 0.906 |
| session_count_10k | comparable | 0.71 ms (0.67 ms to 0.75 ms) | 0.72 ms (0.68 ms to 0.75 ms) | 1.020 | 0.883 to 1.068 | 1.005 | n/a | 1.001 |
| pattern_count_10k | changed semantics | unverified | 1.00 ms (0.96 ms to 1.03 ms) | suppressed |  |  |  |  |

- `pattern_count`, `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count`, `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
