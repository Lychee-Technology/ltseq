# Ordered boundary kernel: the test suite

The ordered boundary kernel (#557) will find where runs of equal keys start, once, for every operation that needs it. A defect in it would make all of them agree on the same wrong answer, so comparing one consumer with another cannot find it. This suite was therefore written before the kernel (#597), and takes no comparator, canonicalization, mask or expected result from LTSeq.

There is no production kernel yet. What the suite has been run on are two test doubles, so its results so far say that the suite accepts a correct kernel and rejects the faulty ones listed below. They say nothing about LTSeq's current operations.

## What a kernel must answer

Row 0 of a nonempty stream starts a run, and so does every row whose key differs from the row before it under [contract §18](proposals/v0.5/contract/numeric-null-temporal.md#18-null-nan-and-boolean-logic). A stream is an ordered list of partitions, each an ordered list of batches; seams between them, and empty ones, change nothing. Each execution starts fresh.

The suite compares every form a kernel returns, out of the bitmap, the ordered offsets, the lengths and the count, and needs only one that has positions. Bits of the bitmap past the last row are not looked at.

Three things that are easily taken for one another are kept apart:

- **Runs are not groups.** `[A, A, B, A, A]` has starts `[0, 2, 3]` and two keys, A at `[0, 1, 3, 4]`. A consumer may take a run for a whole group only where the grouped columns are, as a set, the leading keys of the declared sort. The cases with a `contiguous` line in the fixture file are the refusals and acceptances to test in a consumer. They are written from the contract for the consumers named in #597 (#372, #508, #560, #561), not derived from those issues' own reproducers.
- **A violation of the declared order is not a boundary.** `[1, 2, 2, 1]` declared ascending is violated at row 3, which also starts a run; row 1 only starts one. `check="full"` and `"stats"` raise there and `"none"` does not ([§9.5](proposals/v0.5/contract/ordering.md#95-assume_sorted)); the kernel reports the same starts under all three.
- **A run's start is its first row.** The value a consumer reads there has its original bits, not the `0.0` or quiet NaN that stand for it in a grouping key.

## Where it is

- `py-ltseq/tests/fixtures/ordered_boundary.txt`: examples with hand-written answers, read by both halves.
- `py-ltseq/tests/boundary_kernel/`: the Python suite. Its reference works on Python values; its generator prints a minimized counterexample and the command that replays it.
- `src/ordered_boundary_suite.rs`: the Rust suite, compiled only under `cargo test`, with a reference of its own. It runs every sequence of length 1 to 8 over {NULL, 0, 1} in every cut on each `cargo test`.
- `py-ltseq/tests/boundary_kernel/mutants.toml`: each faulty kernel, what it gets wrong and the check that must reject it. A test runs that check on it, so the record cannot go stale. The Rust suite's faults and their checks are in `every_fault_is_rejected`.
- `benchmarks/boundary_inputs.py`: inputs for #158 (uniform, alternating, skewed, nullable, fragmented) with known starts. It times nothing, and neither does any test.

## Running it

CI runs the bounded Python suite and the whole Rust suite with the other tests. The bounded suite stops the exhaustive check at length 6 and generates 300 scenarios per path.

```bash
# as in CI
pytest py-ltseq/tests/boundary_kernel -n 4
cargo test ordered_boundary

# the full suite: every sequence to length 8 (839,808 cases at length 8 alone),
# 20,000 generated scenarios per path
LTSEQ_BOUNDARY_SUITE=full pytest py-ltseq/tests/boundary_kernel -n 4 --dist worksteal

# other scenarios
LTSEQ_BOUNDARY_SEED=1 LTSEQ_BOUNDARY_SCENARIOS=5000 pytest py-ltseq/tests/boundary_kernel -k generated
```

A counterexample found in a real kernel goes into `regressions.jsonl`, one scenario per line, and stays there.

## Connecting the production kernel

#557 adds an adapter to `KERNELS` in `test_kernels.py`, or to `kernels()` in the Rust suite, or both. An adapter lists the kernel's paths and runs a stream on the path a test names. Every check then runs on the path the kernel picks and on each path forced.

A forced run passes only with evidence that the path did the work: the path the dispatcher chose, and for each path the number of rows its own loop decided. The counts must add up to the stream, and another path may have taken no more than each batch's first row and the tail a whole step leaves over. This refuses a kernel that falls back silently and one that copies the requested name into its answer; both give the right starts, so nothing else would show it. The counts must be made inside each loop. A kernel that counts in its dispatcher can still lie, and this interface cannot detect that, so it is something to look at in #557's review.

A path the machine cannot run is reported with its reason by `test_an_unsupported_path_says_why`, and forcing it must fail.

#514's interface did not exist when this was written. The adapter asks for a path to force, the path chosen and the rows per path; whether #514 provides exactly that has to be checked when it lands.

## Evidence

Run on 2026-12-24 at commit `2c381a90e68fcda11add39b59ce6074350cf99ff`, on Linux x86-64 with Python 3.13.18 and pyarrow 26.0.1. That commit is on the pull request's branch and a squash merge leaves it behind, so these are the contents it was run with, as `git rev-parse COMMIT:PATH` prints them:

| Path | Object |
|---|---|
| `py-ltseq/tests/boundary_kernel` | `5847cdb0f92a73ff202328f5283393cd65fe8d4b` |
| `py-ltseq/tests/fixtures/ordered_boundary.txt` | `e7d64c38cb6e38a60ddc4e114a1949dbc1b30d13` |
| `src/ordered_boundary_suite.rs` | `a6d63ec2e7c2de08463deb79917b3f9b1ff5d46f` |

| Command | Seed | Outcome |
|---|---|---|
| `LTSEQ_BOUNDARY_SUITE=full pytest py-ltseq/tests/boundary_kernel -n 6 --dist worksteal` | 597 | 727 passed, none skipped |
| `pytest py-ltseq/tests/boundary_kernel -n 3 --dist worksteal` | 597 | 721 passed, none skipped |
| the same with `LTSEQ_BOUNDARY_SEED=1 LTSEQ_BOUNDARY_SCENARIOS=5000 -k "generated or invariants"` | 1 | 90 passed |
| `cargo test`, the whole crate | 597 to 996 | 286 passed, 5 of them this suite's |

Cases the Python checks ran on each path (the default choice, `scalar` forced, `wide` forced):

| Check | Bounded | Full |
|---|---|---|
| every sequence over {NULL, 0, 1} in every cut, and the empty stream | 27,994 | 1,007,770 |
| the same up to length 4 with empty batches and partitions | 4,682 | 4,682 |
| hand-written examples, over layouts and array offsets | 3,155 | 3,155 |
| lengths around vector and word widths | 1,558 | 1,558 |
| one NULL in such a batch | 183 | 759 |
| generated scenarios against the reference | 300 | 20,000 |
| generated scenarios against reversal, duplication and composite keys | 57 | 3,745 |

The recorded check rejected each of the 31 Python faults on every path the fault breaks (58 combinations). For the 30 that a single stream can show, the generator also found a counterexample by itself and reduced it to at most three rows, or ten where a whole eight-lane step is needed. The 16 Rust faults were rejected too.

**Not shown.** No production kernel and no SIMD path has been run, and nothing here was run on macOS or ARM. The `wide` path is a model of a vector kernel in Python integers: it shows that the checks notice lost lanes and leaked padding, not that a given instruction set is handled correctly. The independent review #597 asks for belongs on the pull request that adds the suite; this page does not stand in for it.
