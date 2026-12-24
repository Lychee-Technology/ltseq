# foundation v1: `v0.1.0` against `broken-behaviour`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `6c8bce74acbc86a0`
- Candidate `broken-behaviour` (`wheel:ltseq-0.1.0-cp313-abi3-linux_x86_64.whl`): ltseq 0.1.0, commit not recorded, wheel `6b71e140a32d67bd`, compiler not recorded; run `6c8bce74acbc86a0`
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
| filter_project_10k | wrong result | 1.71 ms (1.67 ms to 1.76 ms) | wrong result | suppressed |  |  |  |  |
| window_lag_10k | comparable | 2.32 ms (2.28 ms to 2.33 ms) | 2.31 ms (2.19 ms to 2.35 ms) | 0.996 | 0.935 to 1.037 | 1.071 | 0.977 | 0.979 |
| group_sum_10k | execution failure | 2.86 ms (2.78 ms to 2.92 ms) | execution failure | suppressed |  |  |  |  |
| sort_tail_10k | equivalent adapter | 8.44 ms (8.31 ms to 8.90 ms) | 8.71 ms (8.38 ms to 8.82 ms) | 1.032 | 0.982 to 1.037 | 1.024 | 1.032 | 1.003 |
| session_count_10k | unsupported | 0.70 ms (0.68 ms to 0.75 ms) | unsupported | suppressed |  |  |  |  |
| pattern_count_10k | comparable | 0.88 ms (0.84 ms to 0.98 ms) | 0.97 ms (0.95 ms to 1.01 ms) | 1.105 | 1.029 to 1.143 | 1.202 | n/a | 0.991 |

- `filter_project_10k`: candidate: 6038 rows, expected 5012
- `group_sum_10k`: candidate: RuntimeError: broken on purpose
- `sort_tail_10k`: the base ran tail, the candidate slice-from-count
- `session_count_10k`: candidate: group-ordered needs LTSeq.group_ordered

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project_10k | wrong result | 1.92 ms (1.84 ms to 2.04 ms) | wrong result | suppressed |  |  |  |  |
| window_lag_10k | comparable | 2.45 ms (2.24 ms to 3.45 ms) | 2.26 ms (2.20 ms to 2.41 ms) | 0.922 | 0.596 to 1.061 | 0.895 | 0.931 | 0.980 |
| group_sum_10k | execution failure | 2.65 ms (2.40 ms to 2.75 ms) | execution failure | suppressed |  |  |  |  |
| sort_tail_10k | equivalent adapter | 9.62 ms (9.23 ms to 9.66 ms) | 8.82 ms (8.70 ms to 9.18 ms) | 0.916 | 0.898 to 0.966 | 0.922 | 0.916 | 1.005 |
| session_count_10k | unsupported | 0.63 ms (0.58 ms to 0.73 ms) | unsupported | suppressed |  |  |  |  |
| pattern_count_10k | changed semantics | unverified | 0.98 ms (0.94 ms to 1.02 ms) | suppressed |  |  |  |  |

- `filter_project_10k`: candidate: 6038 rows, expected 5012
- `group_sum_10k`: candidate: RuntimeError: broken on purpose
- `sort_tail_10k`: the base ran tail, the candidate slice-from-count
- `session_count_10k`: candidate: group-ordered needs LTSeq.group_ordered
- `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
