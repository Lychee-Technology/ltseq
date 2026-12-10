# M0 feasibility measurements (#251, #306)

Measurements that priced the v0.5 contract's costly commitments before they
were built: six from #251 (m1 to m6), and the two kernels #306 found
unpriced (m7, m8). The findings are in [REPORT.md](REPORT.md); the per-cell
tables are under [results/](results/).

| | Measurement | Prototype | Gates |
|---|---|---|---|
| m1 | Checked integer `+ - * **` and `sum` (`//` and `%` already raise today and are timed as controls) | `checked.rs` | M5, #221 |
| m2 | Exact Σx, Σx², Σab: sum, mean, var, std, cov, corr, rolling | `exact.rs`, `exact_acc.rs` | M13, M4, OD-W |
| m3 | Order-preserving merge, including TTFR with a slow partition | `ordered.rs` | M1, #148 |
| m4 | Masked `&`/`\|` with fallible operands (D10) | `masked.rs` | M16, #252 |
| m4b | Filter pushdown lost past sort, aggregate and distinct (D10a) | `pushdown.rs` | M16 |
| m5 | `assume_sorted` validated on every pair, no pruning (D7) | `validate.rs` | M3 |
| m6 | `string_view` normalized to `string` | `views.rs` | M18 |
| m7 | Decimal `/` and `%` through a 256-bit intermediate (#306) | `decimal.rs` | M6 |
| m8 | Exact `quantile` and `median` (#306) | `quantile.rs` | M13 |

## The prototypes and the harness are in git history

The prototypes (`src/m0/`, the `m0` cargo feature), the harness that ran
them (`run.py`, `selfcheck.py`, `report.py` and the files beside them, the
`exact_acc` reference crate) and the raw `results/*.json` were removed once
the measurements were reported (#486). The report and the pages under
`results/` name them as they were. The last commit that holds them is
`5fb8160`; to run a measurement again, check that commit out and follow the
README there:

```bash
git show 5fb8160:benchmarks/m0/README.md
```
