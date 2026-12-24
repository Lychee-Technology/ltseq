# foundation v1: `v0.1.0` against `broken-behaviour`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `ab57765a3f1e4685`
- Candidate `broken-behaviour` (`wheel:ltseq-0.1.0-cp313-abi3-linux_x86_64.whl`): ltseq 0.1.0, commit not recorded, wheel `6b71e140a32d67bd`, compiler not recorded; run `ab57765a3f1e4685`
- Same build: no
- Interleaved: yes
- 2 blocks of 5 trials after 2 warm-ups, each block a new process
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
| filter_project_10k | wrong result | 1.77 ms (1.67 ms to 1.92 ms) | wrong result | suppressed |  |  |  |  |
| window_lag_10k | comparable | 2.33 ms (2.27 ms to 2.40 ms) | 2.33 ms (2.26 ms to 2.47 ms) | 1.002 | 0.991 to 1.036 | 1.013 | 1.000 | 0.992 |
| group_sum_10k | execution failure | 2.97 ms (2.82 ms to 3.04 ms) | execution failure | suppressed |  |  |  |  |
| sort_tail_10k | equivalent adapter | 9.06 ms (8.67 ms to 9.28 ms) | 8.38 ms (8.16 ms to 8.47 ms) | 0.925 | 0.900 to 0.959 | 0.884 | 0.925 | 0.976 |
| session_count_10k | unsupported | 0.68 ms (0.67 ms to 0.74 ms) | unsupported | suppressed |  |  |  |  |
| pattern_count_10k | comparable | 0.97 ms (0.95 ms to 1.02 ms) | 0.88 ms (0.84 ms to 0.95 ms) | 0.908 | 0.810 to 0.999 | 0.900 | n/a | 0.991 |

- `filter_project_10k`: candidate: 6038 rows, expected 5012
- `group_sum_10k`: candidate: RuntimeError: broken on purpose
- `sort_tail_10k`: the base ran tail, the candidate slice-from-count
- `session_count_10k`: candidate: group-ordered needs LTSeq.group_ordered

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project_10k | wrong result | 1.72 ms (1.70 ms to 1.76 ms) | wrong result | suppressed |  |  |  |  |
| window_lag_10k | comparable | 2.25 ms (2.19 ms to 2.31 ms) | 2.26 ms (2.21 ms to 2.30 ms) | 1.002 | 0.997 to 1.006 | 1.007 | 1.009 | 0.992 |
| group_sum_10k | execution failure | 2.67 ms (2.59 ms to 2.94 ms) | execution failure | suppressed |  |  |  |  |
| sort_tail_10k | equivalent adapter | 9.20 ms (8.76 ms to 9.96 ms) | 8.56 ms (8.49 ms to 8.92 ms) | 0.931 | 0.856 to 0.979 | 0.872 | 0.932 | 0.975 |
| session_count_10k | unsupported | 0.67 ms (0.61 ms to 0.69 ms) | unsupported | suppressed |  |  |  |  |
| pattern_count_10k | changed semantics | unverified | 0.99 ms (0.95 ms to 1.02 ms) | suppressed |  |  |  |  |

- `filter_project_10k`: candidate: 6038 rows, expected 5012
- `group_sum_10k`: candidate: RuntimeError: broken on purpose
- `sort_tail_10k`: the base ran tail, the candidate slice-from-count
- `session_count_10k`: candidate: group-ordered needs LTSeq.group_ordered
- `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
