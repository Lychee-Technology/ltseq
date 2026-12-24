# foundation v1: `v0.1.0` against `v0.1.0-again`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `b8e930f0845c1ebc`
- Candidate `v0.1.0-again` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `b8e930f0845c1ebc`
- Same build: yes, so every ratio below is noise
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
| filter_project | comparable | 7.61 ms (7.01 ms to 8.04 ms) | 7.79 ms (7.10 ms to 8.42 ms) | 1.024 | 0.960 to 1.193 | 1.023 | 1.029 | 1.000 |
| window_lag | comparable | 64.60 ms (63.94 ms to 66.60 ms) | 65.05 ms (64.22 ms to 66.99 ms) | 1.007 | 0.949 to 1.036 | 1.004 | 1.044 | 1.001 |
| group_sum | comparable | 14.78 ms (14.42 ms to 16.17 ms) | 15.30 ms (14.54 ms to 17.51 ms) | 1.035 | 0.893 to 1.207 | 1.062 | 1.035 | 1.011 |
| sort_tail | comparable | 1.461 s (1.439 s to 1.476 s) | 1.461 s (1.447 s to 1.485 s) | 1.000 | 0.989 to 1.019 | 1.000 | 1.000 | 1.054 |
| session_count | comparable | 7.07 ms (6.55 ms to 8.13 ms) | 6.69 ms (6.58 ms to 7.08 ms) | 0.946 | 0.738 to 1.433 | 0.968 | n/a | 1.012 |
| pattern_count | comparable | 7.27 ms (7.12 ms to 7.48 ms) | 7.20 ms (6.97 ms to 7.43 ms) | 0.991 | 0.833 to 1.034 | 0.983 | n/a | 1.000 |
| filter_project_10k | comparable | 1.80 ms (1.74 ms to 1.90 ms) | 1.84 ms (1.77 ms to 1.90 ms) | 1.022 | 0.948 to 1.188 | 1.031 | 1.005 | 1.001 |
| window_lag_10k | comparable | 2.29 ms (2.22 ms to 2.39 ms) | 2.29 ms (2.24 ms to 2.37 ms) | 1.001 | 0.919 to 1.063 | 0.973 | 1.011 | 0.999 |
| group_sum_10k | comparable | 2.79 ms (2.68 ms to 2.95 ms) | 2.96 ms (2.73 ms to 3.14 ms) | 1.061 | 1.016 to 1.091 | 1.079 | 1.072 | 1.000 |
| sort_tail_10k | comparable | 8.37 ms (8.19 ms to 8.76 ms) | 8.95 ms (8.47 ms to 9.24 ms) | 1.070 | 1.018 to 1.118 | 1.086 | 1.070 | 0.999 |
| session_count_10k | comparable | 0.75 ms (0.69 ms to 0.77 ms) | 0.73 ms (0.68 ms to 0.76 ms) | 0.983 | 0.917 to 1.005 | 1.005 | n/a | 0.999 |
| pattern_count_10k | comparable | 0.99 ms (0.95 ms to 1.02 ms) | 0.97 ms (0.91 ms to 1.02 ms) | 0.984 | 0.896 to 1.042 | 0.971 | n/a | 0.999 |

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project | comparable | 7.02 ms (6.63 ms to 7.66 ms) | 6.96 ms (6.66 ms to 7.40 ms) | 0.990 | 0.922 to 1.143 | 1.003 | 0.956 | 0.988 |
| window_lag | comparable | 64.97 ms (64.25 ms to 67.35 ms) | 65.28 ms (64.67 ms to 67.16 ms) | 1.005 | 0.921 to 1.028 | 1.011 | 0.986 | 0.990 |
| group_sum | comparable | 13.53 ms (13.02 ms to 14.10 ms) | 13.58 ms (12.98 ms to 14.17 ms) | 1.004 | 0.926 to 1.073 | 0.977 | 1.004 | 1.008 |
| sort_tail | comparable | 1.452 s (1.436 s to 1.497 s) | 1.464 s (1.436 s to 1.491 s) | 1.009 | 0.949 to 1.025 | 1.007 | 1.009 | 1.060 |
| session_count | comparable | 5.82 ms (5.33 ms to 6.39 ms) | 5.89 ms (5.41 ms to 6.47 ms) | 1.013 | 0.960 to 1.200 | 1.002 | n/a | 1.000 |
| pattern_count | unverified | unverified | unverified | suppressed |  |  |  |  |
| filter_project_10k | comparable | 1.83 ms (1.78 ms to 1.90 ms) | 1.84 ms (1.75 ms to 1.93 ms) | 1.007 | 0.918 to 1.034 | 1.011 | 1.014 | 1.001 |
| window_lag_10k | comparable | 2.23 ms (2.20 ms to 2.28 ms) | 2.28 ms (2.17 ms to 2.39 ms) | 1.024 | 0.973 to 1.102 | 1.034 | 1.027 | 1.000 |
| group_sum_10k | comparable | 2.64 ms (2.49 ms to 2.84 ms) | 2.60 ms (2.48 ms to 2.69 ms) | 0.986 | 0.910 to 1.023 | 0.946 | 0.972 | 1.002 |
| sort_tail_10k | comparable | 8.75 ms (8.31 ms to 9.07 ms) | 8.69 ms (8.44 ms to 9.04 ms) | 0.993 | 0.895 to 1.122 | 1.009 | 0.993 | 0.999 |
| session_count_10k | comparable | 0.68 ms (0.64 ms to 0.76 ms) | 0.70 ms (0.66 ms to 0.72 ms) | 1.028 | 0.924 to 1.056 | 1.050 | n/a | 1.000 |
| pattern_count_10k | unverified | unverified | unverified | suppressed |  |  |  |  |

- `pattern_count`, `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
- `pattern_count`, `pattern_count_10k`: candidate: pattern-count-in-read-order/1 defines no single answer
