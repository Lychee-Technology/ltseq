# foundation v1: `v0.1.0` against `main-wheel`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `6c8bce74acbc86a0`
- Candidate `main-wheel` (`wheel:ltseq-0.1.0-cp313-abi3-linux_x86_64.whl`): ltseq 0.1.0, commit `062b84045a8116339e57978762e7bb3aa70601ef`, wheel `105ec1a4781fba0b`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `6c8bce74acbc86a0`
- Same build: no
- Interleaved: yes
- 2 blocks of 5 trials after 2 warm-ups, each block a new process
- Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)

Times are medians with the 25th to 75th percentile. A ratio is candidate over base, below 1 where the
candidate is faster; the block range is its spread over the blocks. No ratio is given where the two
results do not answer the same, validated question. No threshold is applied.

## Equivalent contracts

Both builds answer the same contract at the same pinned engine layout.

Layout: target_partitions 4, batch_size 8192.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project_10k | comparable | 1.71 ms (1.67 ms to 1.76 ms) | 1.74 ms (1.64 ms to 1.79 ms) | 1.017 | 0.967 to 1.018 | 1.015 | 1.050 | 0.997 |
| window_lag_10k | comparable | 2.32 ms (2.28 ms to 2.33 ms) | 2.28 ms (2.23 ms to 2.29 ms) | 0.984 | 0.979 to 0.980 | 0.992 | 0.969 | 0.995 |
| group_sum_10k | comparable | 2.86 ms (2.78 ms to 2.92 ms) | 2.83 ms (2.69 ms to 2.89 ms) | 0.991 | 0.980 to 1.016 | 1.051 | 0.980 | 0.995 |
| sort_tail_10k | comparable | 8.44 ms (8.31 ms to 8.90 ms) | 3.34 ms (3.30 ms to 3.47 ms) | 0.396 | 0.396 to 0.397 | 0.383 | 0.396 | 0.917 |
| session_count_10k | comparable | 0.70 ms (0.68 ms to 0.75 ms) | 0.70 ms (0.64 ms to 0.75 ms) | 0.997 | 0.991 to 1.078 | 1.019 | n/a | 1.003 |
| pattern_count_10k | comparable | 0.88 ms (0.84 ms to 0.98 ms) | 0.94 ms (0.92 ms to 1.04 ms) | 1.073 | 0.920 to 1.161 | 1.164 | n/a | 0.997 |

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project_10k | comparable | 1.92 ms (1.84 ms to 2.04 ms) | 1.81 ms (1.71 ms to 1.87 ms) | 0.945 | 0.871 to 0.986 | 0.980 | 0.980 | 0.999 |
| window_lag_10k | comparable | 2.45 ms (2.24 ms to 3.45 ms) | 2.21 ms (2.13 ms to 2.29 ms) | 0.900 | 0.595 to 0.988 | 0.934 | 0.926 | 0.996 |
| group_sum_10k | comparable | 2.65 ms (2.40 ms to 2.75 ms) | 2.47 ms (2.40 ms to 2.65 ms) | 0.931 | 0.881 to 1.105 | 0.997 | 0.927 | 0.994 |
| sort_tail_10k | comparable | 9.62 ms (9.23 ms to 9.66 ms) | 3.68 ms (3.48 ms to 3.90 ms) | 0.382 | 0.360 to 0.414 | 0.418 | 0.382 | 0.907 |
| session_count_10k | comparable | 0.63 ms (0.58 ms to 0.73 ms) | 0.74 ms (0.67 ms to 0.75 ms) | 1.174 | 1.182 to 1.241 | 1.293 | n/a | 0.997 |
| pattern_count_10k | changed semantics | unverified | 1.00 ms (0.98 ms to 1.09 ms) | suppressed |  |  |  |  |

- `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
