# public v1: `v0.1.0` against `main`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `cc03e85969b2d805`
- Candidate `main` (`commit:062b84045a8116339e57978762e7bb3aa70601ef`): ltseq 0.1.0, commit `062b84045a8116339e57978762e7bb3aa70601ef`, wheel `105ec1a4781fba0b`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `cc03e85969b2d805`
- Same build: no
- Interleaved: yes
- 4 blocks of 5 trials after 2 warm-ups, each block a new process
- Data `taxi-small-original`: file `b407ac8d44e9fcb7`, nyc_tlc_yellow_2023 v0.1.0, small/original, from sources `32df6f67578fa86c`; catalog commit `dbf96da95ef1`, manifest `abf03211273ba2f4`
- Data `taxi-small-ordered`: file `badef3ba4ed8e53a`, nyc_tlc_yellow_2023 v0.1.0, small/ordered, from sources `32df6f67578fa86c`; catalog commit `dbf96da95ef1`, manifest `abf03211273ba2f4`
- Data `taxi-large-original`: file `21cf82c1333805c8`, nyc_tlc_yellow_2023 v0.1.0, large/original, from sources `32df6f67578fa86c`; catalog commit `dbf96da95ef1`, manifest `abf03211273ba2f4`
- Data `taxi-large-ordered`: file `e0c2aa3737f75023`, nyc_tlc_yellow_2023 v0.1.0, large/ordered, from sources `32df6f67578fa86c`; catalog commit `dbf96da95ef1`, manifest `abf03211273ba2f4`
- Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)

Times are medians with the 25th to 75th percentile. A ratio is candidate over base, below 1 where the
candidate is faster; the block range is its spread over the blocks. No ratio is given where the two
results do not answer the same, validated question. No threshold is applied.

## Equivalent contracts

Both builds answer the same contract at the same pinned engine layout.

Layout: target_partitions 4, batch_size 8192.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| long_trips_small | comparable | 2.76 ms (2.65 ms to 3.04 ms) | 2.90 ms (2.79 ms to 2.95 ms) | 1.049 | 0.966 to 1.081 | 0.999 | 1.043 | 0.998 |
| zone_totals_small | comparable | 2.81 ms (2.71 ms to 2.91 ms) | 2.68 ms (2.52 ms to 2.90 ms) | 0.952 | 0.883 to 1.046 | 0.933 | 0.961 | 1.001 |
| zone_runs_small | comparable | 31.83 ms (31.59 ms to 32.34 ms) | 32.60 ms (32.10 ms to 33.76 ms) | 1.024 | 0.991 to 1.056 | 1.006 | n/a | 1.002 |
| long_trips_large | comparable | 16.01 ms (15.08 ms to 16.92 ms) | 16.14 ms (15.12 ms to 16.65 ms) | 1.008 | 0.945 to 1.063 | 1.006 | 1.006 | 1.001 |
| zone_totals_large | comparable | 14.16 ms (13.22 ms to 15.15 ms) | 14.80 ms (13.51 ms to 16.11 ms) | 1.046 | 1.009 to 1.132 | 1.010 | 1.046 | 0.991 |
| zone_runs_large | comparable | 782.31 ms (773.46 ms to 789.27 ms) | 792.77 ms (783.38 ms to 798.20 ms) | 1.013 | 1.005 to 1.018 | 1.002 | n/a | 1.014 |

## Defaults

Each build runs its own preferred adapter at its own default layout. Not comparable with the table above.

| Workload | Status | Base wall | Candidate wall | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|
| long_trips_small | comparable | 2.49 ms (2.41 ms to 2.55 ms) | 2.63 ms (2.53 ms to 2.76 ms) | 1.056 | 1.018 to 1.152 | 1.016 | 1.037 | 1.001 |
| zone_totals_small | comparable | 2.80 ms (2.65 ms to 3.09 ms) | 2.89 ms (2.77 ms to 3.00 ms) | 1.036 | 0.864 to 1.096 | 1.013 | 1.021 | 1.001 |
| zone_runs_small | comparable | 36.53 ms (36.31 ms to 36.87 ms) | 37.30 ms (36.80 ms to 37.82 ms) | 1.021 | 1.021 to 1.025 | 1.018 | n/a | 0.997 |
| long_trips_large | comparable | 12.28 ms (11.70 ms to 12.89 ms) | 12.58 ms (11.38 ms to 13.21 ms) | 1.024 | 0.889 to 1.155 | 1.030 | 1.057 | 0.999 |
| zone_totals_large | comparable | 11.75 ms (10.75 ms to 12.76 ms) | 11.83 ms (11.07 ms to 12.49 ms) | 1.006 | 0.933 to 1.088 | 1.014 | 1.003 | 0.998 |
| zone_runs_large | comparable | 756.48 ms (749.84 ms to 763.42 ms) | 766.50 ms (763.77 ms to 780.97 ms) | 1.013 | 1.007 to 1.019 | 1.005 | n/a | 0.998 |
