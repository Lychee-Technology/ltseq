# Ordered boundary kernel: the test suite

The ordered boundary kernel (#557) will find where runs of equal keys start, once, for every operation that needs it. A defect in it would make all of them agree on the same wrong answer, so comparing one consumer with another cannot find it. This suite was therefore written before the kernel (#597), and takes no comparator, canonicalization, mask or expected result from SeqFrame.

There is no production kernel yet. What the suite has been run on are two test doubles, so its results so far say that the suite accepts a correct kernel and rejects the faulty ones listed below. They say nothing about SeqFrame's current operations.

## What a kernel must answer

Row 0 of a nonempty stream starts a run, and so does every row whose key differs from the row before it under [contract §18](proposals/v0.5/contract/numeric-null-temporal.md#18-null-nan-and-boolean-logic). A stream is an ordered list of partitions, each an ordered list of batches; seams between them, and empty ones, change nothing. Each execution starts fresh.

The suite compares every form a kernel returns, out of the bitmap, the ordered offsets, the lengths and the count, and needs only one that has positions. Bits of the bitmap past the last row are not looked at.

Three things that are easily taken for one another are kept apart:

- **Runs are not groups.** `[A, A, B, A, A]` has starts `[0, 2, 3]` and two keys, A at `[0, 1, 3, 4]`. A consumer may take a run for a whole group only where the grouped columns are, as a set, the leading keys of the declared sort. The cases with a `contiguous` line in the fixture file are the refusals and acceptances to test in a consumer. They are written from the contract for the consumers named in #597 (#372, #508, #560, #561), not derived from those issues' own reproducers.
- **A violation of the declared order is not a boundary.** `[1, 2, 2, 1]` declared ascending is violated at row 3, which also starts a run; row 1 only starts one. `check="full"` and `"stats"` raise there and `"none"` does not ([§9.5](proposals/v0.5/contract/ordering.md#95-assume_sorted)); the kernel reports the same starts under all three.
- **A run's start is its first row.** The value a consumer reads there has its original bits, not the `0.0` or quiet NaN that stand for it in a grouping key.

## Where it is

- `py-seqframe/tests/fixtures/ordered_boundary.txt`: examples with hand-written answers, read by both halves.
- `py-seqframe/tests/boundary_kernel/`: the Python suite. Its reference works on Python values; its generator prints a minimized counterexample and the command that replays it.
- `src/ordered_boundary_suite.rs`: the Rust suite, compiled only under `cargo test`, with a reference of its own. It runs every sequence of length 1 to 8 over {NULL, 0, 1} in every cut on each `cargo test`.
- `py-seqframe/tests/boundary_kernel/mutants.toml`: each faulty kernel, what it gets wrong and the check that must reject it. A test runs that check on it, so the record cannot go stale. The Rust suite's faults and their checks are in `every_fault_is_rejected`.
- `benchmarks/boundary_inputs.py`: inputs for #158 (uniform, alternating, skewed, nullable, fragmented) with known starts. It times nothing, and neither does any test.

## Running it

CI runs the bounded Python suite and the whole Rust suite with the other tests. The bounded suite stops the exhaustive check at length 6 and generates 300 scenarios per path.

```bash
# as in CI
pytest py-seqframe/tests/boundary_kernel -n 4
cargo test ordered_boundary

# the full suite: every sequence to length 8 (839,808 cases at length 8 alone),
# 20,000 generated scenarios per path
SEQFRAME_BOUNDARY_SUITE=full pytest py-seqframe/tests/boundary_kernel -n 4 --dist worksteal

# other scenarios
SEQFRAME_BOUNDARY_SEED=1 SEQFRAME_BOUNDARY_SCENARIOS=5000 pytest py-seqframe/tests/boundary_kernel -k generated
```

A counterexample found in a real kernel goes into `regressions.jsonl`, one scenario per line, and stays there.

## Connecting the production kernel

#557 adds an adapter to `KERNELS` in `test_kernels.py`, or to `kernels()` in the Rust suite, or both. An adapter lists the kernel's paths and runs a stream on the path a test names. Every check then runs on the path the kernel picks and on each path forced.

A forced run passes only with evidence that the path did the work: the path the dispatcher chose, and for each batch the number of rows each path's own loop decided. A batch's first row is left out, because comparing it across the seam is no vector step. The other rows of each batch must all be counted, and another path may have taken no more of them than whole steps leave over in that batch. Each batch is judged alone: in a sum over the stream, the tails of some batches would hide a whole step that another batch did elsewhere. This refuses a kernel that falls back silently, for the whole stream or for some batches, and one that copies the requested name into its answer; all of them give the right starts, so nothing else would show it.

Steps are counted from a batch's second row. A kernel that instead puts the previous batch's last key into the first lane has other tails, and may be refused although it is honest; it needs that rule changed, in both halves.

The counts must be made inside each loop. A kernel that counts in its dispatcher can still lie, and this interface cannot detect that, so it is something to look at in #557's review.

A path the machine cannot run is reported with its reason by `test_an_unsupported_path_says_why`, and forcing it must fail.

#514's interface did not exist when this was written. The adapter asks for a path to force, the path chosen and the rows per path; whether #514 provides exactly that has to be checked when it lands.

## Evidence

Run on 2026-12-24 at commit `1dfd8c2ea81d4f184405ded2c544ba34d78d70d6`, on Linux x86-64 with Python 3.13.18 and pyarrow 26.0.1. That commit is on the pull request's branch and a squash merge leaves it behind, so these are the contents it was run with, as `git rev-parse COMMIT:PATH` prints them:

| Path | Object |
|---|---|
| `py-seqframe/tests/boundary_kernel` | `129eb802228966081f9a4f83b518c3c5642d8c7f` |
| `py-seqframe/tests/fixtures/ordered_boundary.txt` | `d7d67dc58bea4d36bc30ba911d6cd261d149f36e` |
| `src/ordered_boundary_suite.rs` | `ce93a0740922357fc6d3ed956922a84a2a98401c` |

| Command | Seed | Outcome |
|---|---|---|
| `SEQFRAME_BOUNDARY_SUITE=full pytest py-seqframe/tests/boundary_kernel -n 6 --dist worksteal` | 597 | 783 passed, none skipped |
| `pytest py-seqframe/tests/boundary_kernel -n 3 --dist worksteal` | 597 | 777 passed, none skipped |
| the same with `SEQFRAME_BOUNDARY_SEED=1 SEQFRAME_BOUNDARY_SCENARIOS=5000 -k "generated or invariants"` | 1 | 131 passed |
| `cargo test`, the whole crate | 597 to 996 | 288 passed, 7 of them this suite's |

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

The recorded check rejected each of the 31 Python faults on every path the fault breaks (58 combinations). For the 30 that a single stream can show, the generator also found a counterexample by itself and reduced it to at most three rows, or ten where a whole eight-lane step is needed. The 18 Rust faults were rejected too, four of them dishonest only about the path.

**Not shown.** No production kernel and no SIMD path has been run, and nothing here was run on macOS or ARM. The `wide` path is a model of a vector kernel in Python integers: it shows that the checks notice lost lanes and leaked padding, not that a given instruction set is handled correctly. The independent review #597 asks for belongs on the pull request that adds the suite; this page does not stand in for it.
