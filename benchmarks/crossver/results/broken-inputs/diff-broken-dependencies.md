# foundation v1: `v0.1.0` against `broken-dependencies`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `6c8bce74acbc86a0`
- Candidate `broken-dependencies` (`wheel:ltseq-0.1.0-cp313-abi3-linux_x86_64.whl`): ltseq 0.1.0, commit not recorded, wheel `de181bf0155d96d8`, compiler not recorded; run `6c8bce74acbc86a0`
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
| filter_project_10k | environment mismatch | 1.71 ms (1.67 ms to 1.76 ms) | environment mismatch | suppressed |  |  |  |  |
| window_lag_10k | environment mismatch | 2.32 ms (2.28 ms to 2.33 ms) | environment mismatch | suppressed |  |  |  |  |
| group_sum_10k | environment mismatch | 2.86 ms (2.78 ms to 2.92 ms) | environment mismatch | suppressed |  |  |  |  |
| sort_tail_10k | environment mismatch | 8.44 ms (8.31 ms to 8.90 ms) | environment mismatch | suppressed |  |  |  |  |
| session_count_10k | environment mismatch | 0.70 ms (0.68 ms to 0.75 ms) | environment mismatch | suppressed |  |  |  |  |
| pattern_count_10k | environment mismatch | 0.88 ms (0.84 ms to 0.98 ms) | environment mismatch | suppressed |  |  |  |  |

- every workload: candidate: uv pip check --python failed (1): Using Python 3.13.18 environment at: envs/de181bf0155d96d8-11ecab28af4b59df-py3.13 Checked 3 packages in 0.40ms Found 1 incompatibility The package `ltseq` requires `pyarrow>=999`, but `26.0.1` is installed

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| filter_project_10k | environment mismatch | 1.92 ms (1.84 ms to 2.04 ms) | environment mismatch | suppressed |  |  |  |  |
| window_lag_10k | environment mismatch | 2.45 ms (2.24 ms to 3.45 ms) | environment mismatch | suppressed |  |  |  |  |
| group_sum_10k | environment mismatch | 2.65 ms (2.40 ms to 2.75 ms) | environment mismatch | suppressed |  |  |  |  |
| sort_tail_10k | environment mismatch | 9.62 ms (9.23 ms to 9.66 ms) | environment mismatch | suppressed |  |  |  |  |
| session_count_10k | environment mismatch | 0.63 ms (0.58 ms to 0.73 ms) | environment mismatch | suppressed |  |  |  |  |
| pattern_count_10k | environment mismatch | unverified | environment mismatch | suppressed |  |  |  |  |

- every workload: candidate: uv pip check --python failed (1): Using Python 3.13.18 environment at: envs/de181bf0155d96d8-11ecab28af4b59df-py3.13 Checked 3 packages in 0.40ms Found 1 incompatibility The package `ltseq` requires `pyarrow>=999`, but `26.0.1` is installed
- `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
