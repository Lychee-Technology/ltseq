# `v0.1.0` against `main`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `aac76cdf8e21b876`
  - public v1 (`8820f38503608923`): 4 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Candidate `main` (`commit:062b84045a8116339e57978762e7bb3aa70601ef`): ltseq 0.1.0, commit `062b84045a8116339e57978762e7bb3aa70601ef`, wheel `105ec1a4781fba0b`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `aac76cdf8e21b876`
  - public v1 (`8820f38503608923`): 4 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Same build: no
- Interleaved: yes
- Data `taxi-small-original`: file `9243c3ef7ae2e94e`, nyc_tlc_yellow_2023 v0.1.0, small/original; catalog commit `9aaaeba4717d`, manifest `b94e09c8dc2f6593`, which states the sources `32df6f67578fa86c`
- Data `taxi-small-ordered`: file `7f6999028124406f`, nyc_tlc_yellow_2023 v0.1.0, small/ordered; catalog commit `9aaaeba4717d`, manifest `b94e09c8dc2f6593`, which states the sources `32df6f67578fa86c`
- Data `taxi-large-original`: file `88d6d0d7a1491ac8`, nyc_tlc_yellow_2023 v0.1.0, large/original; catalog commit `9aaaeba4717d`, manifest `b94e09c8dc2f6593`, which states the sources `32df6f67578fa86c`
- Data `taxi-large-ordered`: file `3a6baba762a1d20e`, nyc_tlc_yellow_2023 v0.1.0, large/ordered; catalog commit `9aaaeba4717d`, manifest `b94e09c8dc2f6593`, which states the sources `32df6f67578fa86c`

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
| long_trips_small | comparable | 2.65 ms (2.55 ms to 2.80 ms) | 2.70 ms (2.46 ms to 2.92 ms) | 0.047 / 0.687 | 1.076 | 0.817 to 1.137 | 1.113 | 1.056 | 0.999 |
| zone_totals_small | comparable | 2.69 ms (2.56 ms to 2.88 ms) | 2.69 ms (2.63 ms to 2.84 ms) | 0.545 / 0.472 | 1.033 | 1.003 to 1.061 | 0.969 | 1.021 | 0.998 |
| zone_runs_small | comparable | 31.47 ms (31.14 ms to 31.96 ms) | 32.07 ms (31.88 ms to 32.72 ms) | 0.087 / 0.146 | 1.020 | 1.009 to 1.030 | 0.997 | n/a | 1.023 |
| long_trips_large | comparable | 14.70 ms (13.98 ms to 15.30 ms) | 14.42 ms (13.89 ms to 14.88 ms) | 0.165 / 0.042 | 0.979 | 0.944 to 1.074 | 0.983 | 1.013 | 1.000 |
| zone_totals_large | comparable | 12.88 ms (12.64 ms to 13.07 ms) | 12.71 ms (12.48 ms to 14.21 ms) | 0.165 / 0.304 | 0.982 | 0.955 to 1.120 | 0.993 | 0.983 | 1.009 |
| zone_runs_large | comparable | 777.46 ms (765.61 ms to 798.92 ms) | 783.97 ms (775.32 ms to 803.59 ms) | 0.074 / 0.146 | 1.008 | 1.006 to 1.024 | 1.011 | n/a | 0.974 |

## Defaults

Each build runs its own preferred adapter at its own default layout.

| Workload | Status | Base wall | Candidate wall | Other CPU (base / candidate) | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|---|
| long_trips_small | comparable | 2.40 ms (2.33 ms to 2.48 ms) | 2.42 ms (2.35 ms to 2.47 ms) | 0.491 / 0.712 | 1.005 | 0.967 to 1.048 | 1.028 | 0.985 | 1.001 |
| zone_totals_small | comparable | 2.72 ms (2.64 ms to 2.84 ms) | 2.84 ms (2.65 ms to 3.24 ms) | 0.382 / 0.332 | 1.021 | 0.954 to 1.158 | 1.013 | 1.041 | 0.997 |
| zone_runs_small | comparable | 36.52 ms (36.26 ms to 36.82 ms) | 37.24 ms (36.96 ms to 37.73 ms) | 0.092 / 0.167 | 1.027 | 1.007 to 1.062 | 1.030 | n/a | 1.018 |
| long_trips_large | comparable | 11.20 ms (10.65 ms to 12.46 ms) | 11.66 ms (10.87 ms to 12.44 ms) | 0.189 / 0.229 | 1.060 | 0.895 to 1.124 | 0.999 | 0.980 | 0.997 |
| zone_totals_large | comparable | 11.13 ms (10.61 ms to 12.16 ms) | 10.85 ms (10.64 ms to 11.31 ms) | 0.327 / 0.113 | 0.970 | 0.895 to 1.014 | 1.030 | 0.973 | 1.002 |
| zone_runs_large | comparable | 760.01 ms (751.59 ms to 765.81 ms) | 760.91 ms (753.89 ms to 767.11 ms) | 0.090 / 0.043 | 1.002 | 0.995 to 1.008 | 1.005 | n/a | 0.916 |
