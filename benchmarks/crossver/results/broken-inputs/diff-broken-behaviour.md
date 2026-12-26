# `v0.1.0` against `broken-behaviour`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `ab57765a3f1e4685`
  - foundation v1 (`a5295552f38f5e36`): 2 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Candidate `broken-behaviour` (`wheel:ltseq-0.1.0-cp313-abi3-linux_x86_64.whl`): ltseq 0.1.0, commit not recorded, wheel `6b71e140a32d67bd`, compiler not recorded; run `ab57765a3f1e4685`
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
| filter_project_10k | wrong result | 1.77 ms (1.67 ms to 1.92 ms) | wrong result | 0.364 / 0.376 | suppressed |  |  |  |  |
| window_lag_10k | comparable | 2.33 ms (2.27 ms to 2.40 ms) | 2.33 ms (2.26 ms to 2.47 ms) | 0.267 / 0.462 | 1.013 | 0.991 to 1.036 | 1.028 | 1.004 | 0.991 |
| group_sum_10k | execution failure | 2.97 ms (2.82 ms to 3.04 ms) | execution failure | 0.128 / n/a | suppressed |  |  |  |  |
| sort_tail_10k | equivalent adapter | 9.06 ms (8.67 ms to 9.28 ms) | 8.38 ms (8.16 ms to 8.47 ms) | 0.000 / 0.210 | 0.929 | 0.900 to 0.959 | 0.883 | 0.929 | 0.974 |
| session_count_10k | unsupported | 0.68 ms (0.67 ms to 0.74 ms) | unsupported | 0.338 / n/a | suppressed |  |  |  |  |
| pattern_count_10k | comparable | 0.97 ms (0.95 ms to 1.02 ms) | 0.88 ms (0.84 ms to 0.95 ms) | 0.069 / 0.107 | 0.905 | 0.810 to 0.999 | 0.882 | n/a | 0.991 |

- `filter_project_10k`: candidate: 6038 rows, expected 5012
- `group_sum_10k`: candidate: RuntimeError: broken on purpose
- `sort_tail_10k`: the base ran tail, the candidate slice-from-count
- `session_count_10k`: candidate: group-ordered needs LTSeq.group_ordered

## Defaults

Each build runs its own preferred adapter at its own default layout.

| Workload | Status | Base wall | Candidate wall | Other CPU (base / candidate) | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|---|
| filter_project_10k | wrong result | 1.72 ms (1.70 ms to 1.76 ms) | wrong result | 0.104 / 0.119 | suppressed |  |  |  |  |
| window_lag_10k | comparable | 2.25 ms (2.19 ms to 2.31 ms) | 2.26 ms (2.21 ms to 2.30 ms) | 0.077 / 0.076 | 1.001 | 0.997 to 1.006 | 0.996 | 1.008 | 0.991 |
| group_sum_10k | execution failure | 2.67 ms (2.59 ms to 2.94 ms) | execution failure | 0.658 / n/a | suppressed |  |  |  |  |
| sort_tail_10k | equivalent adapter | 9.20 ms (8.76 ms to 9.96 ms) | 8.56 ms (8.49 ms to 8.92 ms) | 0.077 / 0.236 | 0.918 | 0.856 to 0.979 | 0.845 | 0.918 | 0.975 |
| session_count_10k | unsupported | 0.67 ms (0.61 ms to 0.69 ms) | unsupported | 0.289 / n/a | suppressed |  |  |  |  |
| pattern_count_10k | changed semantics | unverified | 0.99 ms (0.95 ms to 1.02 ms) | 0.273 / 0.420 | suppressed |  |  |  |  |

- `filter_project_10k`: candidate: 6038 rows, expected 5012
- `group_sum_10k`: candidate: RuntimeError: broken on purpose
- `sort_tail_10k`: the base ran tail, the candidate slice-from-count
- `session_count_10k`: candidate: group-ordered needs LTSeq.group_ordered
- `pattern_count_10k`: the base answers pattern-count-in-read-order/1, the candidate pattern-count-in-declared-order/1
- `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
