# `v0.1.0` against `v0.1.0-again`

- Base `v0.1.0` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `a4bef64392433417`
  - foundation v1 (`a5295552f38f5e36`): 6 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Candidate `v0.1.0-again` (`tag:v0.1.0`): ltseq 0.1.0, commit `7c268b64e9f0307d2b22257211ba2db4a405fa1f`, wheel `3a7a3b621b49e121`, rustc 1.99.1 (58cf8f9c3 2026-10-13); run `a4bef64392433417`
  - foundation v1 (`a5295552f38f5e36`): 6 blocks of 5 trials after 2 warm-ups
  - Intel(R) Core(TM) i7-8700K CPU @ 3.70GHz, 8 usable CPUs, Debian GNU/Linux 13 (trixie)
- Same build: yes, so every ratio below is noise
- Interleaved: yes
- Data `events-1m`: file `6809fa4b55a13679`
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
| filter_project | comparable | 7.33 ms (6.98 ms to 7.95 ms) | 7.43 ms (6.84 ms to 8.05 ms) | 0.238 / 0.426 | 0.987 | 0.804 to 1.168 | 0.973 | 1.015 | 0.996 |
| window_lag | comparable | 64.66 ms (63.93 ms to 66.05 ms) | 64.73 ms (63.77 ms to 65.33 ms) | 0.735 / 0.669 | 1.001 | 0.976 to 1.017 | 0.999 | 0.985 | 1.002 |
| group_sum | comparable | 14.57 ms (14.36 ms to 14.90 ms) | 15.41 ms (14.73 ms to 18.15 ms) | 0.180 / 0.210 | 1.096 | 0.835 to 1.243 | 1.130 | 1.097 | 1.007 |
| sort_tail | comparable | 1.428 s (1.416 s to 1.447 s) | 1.427 s (1.415 s to 1.452 s) | 0.082 / 0.090 | 1.001 | 0.983 to 1.021 | 1.000 | 1.001 | 1.022 |
| session_count | comparable | 6.69 ms (6.58 ms to 7.03 ms) | 6.75 ms (6.61 ms to 7.36 ms) | 0.255 / 0.492 | 1.016 | 0.920 to 1.092 | 1.011 | n/a | 1.008 |
| pattern_count | comparable | 7.18 ms (7.02 ms to 7.38 ms) | 7.26 ms (7.13 ms to 7.76 ms) | 0.774 / 0.453 | 1.024 | 0.936 to 1.149 | 1.003 | n/a | 0.999 |
| filter_project_10k | comparable | 1.83 ms (1.76 ms to 1.90 ms) | 1.85 ms (1.79 ms to 1.95 ms) | 0.152 / 0.558 | 1.027 | 0.955 to 1.065 | 0.983 | 1.024 | 1.001 |
| window_lag_10k | comparable | 2.23 ms (2.20 ms to 2.33 ms) | 2.23 ms (2.19 ms to 2.35 ms) | 0.090 / 0.066 | 1.004 | 0.941 to 1.060 | 1.020 | 0.997 | 0.999 |
| group_sum_10k | comparable | 2.91 ms (2.70 ms to 3.01 ms) | 2.92 ms (2.67 ms to 3.16 ms) | 0.327 / 1.112 | 1.004 | 0.928 to 1.140 | 1.035 | 0.996 | 1.004 |
| sort_tail_10k | comparable | 8.74 ms (8.05 ms to 9.12 ms) | 8.43 ms (8.14 ms to 9.11 ms) | 0.255 / 0.354 | 0.999 | 0.858 to 1.108 | 0.969 | 0.999 | 0.997 |
| session_count_10k | comparable | 0.73 ms (0.68 ms to 0.74 ms) | 0.70 ms (0.67 ms to 0.74 ms) | 0.308 / 1.033 | 0.978 | 0.920 to 1.015 | 0.998 | n/a | 0.999 |
| pattern_count_10k | comparable | 0.97 ms (0.94 ms to 1.00 ms) | 0.97 ms (0.93 ms to 1.01 ms) | 0.719 / 0.405 | 0.976 | 0.844 to 1.191 | 1.020 | n/a | 1.001 |

## Defaults

Each build runs its own preferred adapter at its own default layout.

| Workload | Status | Base wall | Candidate wall | Other CPU (base / candidate) | Wall ratio | Block range | CPU ratio | First output ratio | Peak RSS ratio |
|---|---|---|---|---|---|---|---|---|---|
| filter_project | comparable | 6.94 ms (6.64 ms to 7.80 ms) | 6.94 ms (6.74 ms to 7.53 ms) | 0.122 / 0.149 | 0.982 | 0.954 to 1.120 | 1.000 | 1.045 | 0.987 |
| window_lag | comparable | 65.26 ms (64.39 ms to 68.11 ms) | 64.38 ms (63.64 ms to 65.32 ms) | 0.818 / 0.104 | 0.980 | 0.932 to 1.006 | 0.979 | 0.992 | 0.998 |
| group_sum | comparable | 14.02 ms (13.35 ms to 14.70 ms) | 13.59 ms (13.11 ms to 14.22 ms) | 0.237 / 0.380 | 0.974 | 0.904 to 1.022 | 1.002 | 0.973 | 1.015 |
| sort_tail | comparable | 1.431 s (1.410 s to 1.441 s) | 1.428 s (1.413 s to 1.451 s) | 0.100 / 0.151 | 0.998 | 0.989 to 1.032 | 0.999 | 0.998 | 1.045 |
| session_count | comparable | 5.50 ms (5.19 ms to 5.95 ms) | 5.89 ms (5.40 ms to 6.28 ms) | 0.611 / 0.656 | 1.033 | 0.892 to 1.135 | 1.047 | n/a | 0.976 |
| pattern_count | unverified | unverified | unverified | 0.128 / 0.098 | suppressed |  |  |  |  |
| filter_project_10k | comparable | 1.82 ms (1.76 ms to 1.85 ms) | 1.80 ms (1.75 ms to 1.88 ms) | 0.687 / 0.077 | 0.979 | 0.942 to 1.085 | 1.011 | 0.985 | 1.000 |
| window_lag_10k | comparable | 2.24 ms (2.19 ms to 2.31 ms) | 2.23 ms (2.18 ms to 2.31 ms) | 0.102 / 1.074 | 0.994 | 0.952 to 1.069 | 1.022 | 1.014 | 0.999 |
| group_sum_10k | comparable | 2.69 ms (2.61 ms to 2.78 ms) | 2.79 ms (2.65 ms to 2.92 ms) | 0.484 / 0.350 | 0.998 | 0.959 to 1.127 | 1.007 | 1.006 | 1.000 |
| sort_tail_10k | comparable | 8.71 ms (8.39 ms to 8.97 ms) | 8.64 ms (8.37 ms to 9.21 ms) | 0.607 / 0.296 | 0.986 | 0.949 to 1.099 | 0.951 | 0.987 | 0.996 |
| session_count_10k | comparable | 0.71 ms (0.67 ms to 0.75 ms) | 0.72 ms (0.67 ms to 0.79 ms) | 0.510 / 0.127 | 1.007 | 0.938 to 1.069 | 0.988 | n/a | 1.000 |
| pattern_count_10k | unverified | unverified | unverified | 0.559 / 0.000 | suppressed |  |  |  |  |

- `pattern_count`, `pattern_count_10k`: base: pattern-count-in-read-order/1 defines no single answer
- `pattern_count`, `pattern_count_10k`: candidate: pattern-count-in-read-order/1 defines no single answer
