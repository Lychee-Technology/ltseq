# Cancelling superseded pull-request runs

Issue #438 (CI-05 of EPIC #433) asked CI to stop spending runners on
commits a pull request has already moved past, without cancelling or
replacing anything whose result someone still needs: `main`'s runs, manual
runs, tags, release and publish runs, and other pull requests' runs. This
page records the policy `ci.yml` adopts, why it is shaped as it is, what was
verified, and what is still to be observed on GitHub.

Before this change neither workflow had a `concurrency` block, so every
push to a pull request ran the whole `ci.yml` matrix (two Linux and two
macOS suite jobs, the memory harness, then `platform-skips`) to completion
even after a newer commit had started its own run.

## Policy

`ci.yml` has one workflow-level block:

```yaml
concurrency:
  group: ${{ github.workflow }}-${{ github.event_name }}-${{ github.run_attempt == '1' && github.event.pull_request.number || format('run-{0}', github.run_id) }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' && github.run_attempt == '1' }}
```

What it does for each run `ci.yml` starts (its only triggers are `push` to
`main` and `pull_request` against `main`):

| Run | Group | Cancels the group's run in progress |
| --- | --- | --- |
| A push to pull request 7 (opened, synchronized, reopened) | `CI-pull_request-7` | yes |
| A re-run of a pull request's run (attempt 2 or later) | `CI-pull_request-run-<run ID>`, its own | nothing to cancel |
| A push to `main` | `CI-push-run-<run ID>`, its own | nothing to cancel |
| A re-run of a `main` run | the same, its own | nothing to cancel |

So a new commit on a pull request cancels that pull request's run in
progress, and its own run completes unless a still newer commit arrives.
Since every run in a pull request's group cancels on arrival, that group
never holds a pending run. Nothing else shares a group with anything:
re-runs, `main`'s runs, other pull requests' runs and every run of
`release.yml` are neither cancelled, nor held back, nor replaced. A group
keyed by a run ID never holds two runs, because GitHub starts a re-run only
of a run that has ended, so the run's attempts never overlap.

## Why it is shaped this way

**The pull request's number, not its head branch.** The common
`github.head_ref` key puts two forks' pull requests from branches of the
same name (each fork's `main`, say) into one group, so each would cancel
the other's run. The number is unique in the base repository, where fork
pull requests run.

**A group of its own for every other run.** `cancel-in-progress: false`
alone does not protect a run: a group holds one run in progress and one
pending, and a newly queued run cancels and replaces the pending one. Keying
`main`'s runs by branch would therefore drop the middle one of three quick
merges, and with it `main`'s record for that commit. Keyed by run ID, each
push to `main` runs at once and completes. The event name keeps a push's
group apart from a pull request's re-runs, the `run-` prefix keeps a
re-run's group apart from a pull request whose number equals its run ID,
and the workflow name keeps `ci.yml`'s groups apart from
any other workflow's (`test_ci_concurrency.py` checks the names are
unique).

**A re-run is a group of its own.** In the pull request's group a re-run
could only do harm. With `cancel-in-progress` true, re-running an old
commit's run would cancel the head's run. With it false (this block's first
version), the re-run waits as the group's pending run, and the next run
queued replaces it: an old commit's run in progress, a re-run of the head
waiting behind it, and another old re-run queued would cancel the head's
re-run, leaving its required checks cancelled. Keyed by its run ID, a
re-run starts at once and is never cancelled or replaced, and cancels
nothing. The price is that a later push does not cancel a re-run of a
commit it supersedes; a re-run is someone's explicit request, and they can
cancel it by hand.

**`release.yml` is left alone.** It runs on tags, by hand and on pull
requests that change the packaging files; the issue excludes release and
publish runs and asks for no change to release policy. Its pull-request
runs are dry runs of the release matrix, not publishes, and cancelling the
superseded ones would save the most runner time of any workflow, but they
are also the OD-L3 abi3 experiment's evidence, and whether a superseded
commit's results still matter there is a release decision, not this
issue's. `test_ci_concurrency.py` fails if a `concurrency` key appears in
`release.yml`, so changing that is an explicit decision.

## Required checks

Branch protection evaluates the checks of a pull request's head commit.
Only a first attempt for the same pull request with a newer event cancels a
run, and only a first attempt of a pull request's push can be cancelled, so
a cancelled run belongs to a superseded commit, whose checks no longer gate
anything, and a re-run of the head's run, made to replace a failed or
flaky check, is never cancelled or replaced by another run. The one case where the cancelled run is the head commit's
own is a close and reopen, which starts a fresh run of the same commit: its
check runs carry the same names and supersede the cancelled ones. This
change adds, removes and renames no job, so the set of check names is what
it was.

## What a cancelled run leaves behind

GitHub cancels a run's jobs mid-step. Steps guarded by `!cancelled()` (the
JUnit and timings uploads) do not run; the `Record the cargo cache state
and size` steps, guarded by `always()`, do, and print their `ci-metrics:`
line. `actions/cache` saves only after a successful job, so a cancelled job
saves no partial `target/`. `tools/ci_baseline.py` already counts
cancelled runs without timing them, so the baseline's figures keep their
meaning; the cancelled runs now show up in each group's conclusion counts.

## Verification

Checked locally, in `py-ltseq/tests/test_ci_concurrency.py`: the block is
read from `ci.yml`, and its two expressions are evaluated for each kind of
run above by a small evaluator of GitHub's expression syntax (loose `==`,
operand-returning `&&` and `||`, null for a missing property). A model of
GitHub's documented rule (one run in progress and one pending per group)
then plays sequences of runs through those groups: three pushes to one pull
request finish only the last; interleaved pushes to `main` and to other
pull requests, including two forks' `main` branches, all finish; a re-run
of an old commit runs beside the head's run instead of cancelling it; an
old commit's re-run in progress, a re-run of the head and another old
re-run all finish. The same model shows the last of these cancelling the
head's re-run under the block's first version, which kept re-runs in the
pull request's group. Every sequence of up to six steps over two pull
requests, `main`, re-runs and finishes is played too: a run is cancelled
only when it is a pull request's first attempt and a later first attempt of
the same pull request was queued, and every other run finishes.

These are the guarantees under GitHub's documented rule, as the model
encodes it. They hold on GitHub only as far as GitHub follows that rule and
evaluates the block afresh for each attempt, which the next two sections
address.

## Observed on GitHub so far

One observation has been reported, in the pull request that adds this
block: re-run CI #661, a run of commit `7c807c9` (this block's first
version), showed `This workflow is waiting for CI #662 to complete before
running`, where #662 is the run of the pull request's head `e1e50d5` (the
current version). This was reported, not checked from here, and it is not
evidence about the current version's re-run groups. GitHub runs a re-run
with the commit and ref of the original event, so it reads `ci.yml` as that
commit had it: #661's re-run evaluated the first version, which keyed
re-runs by the pull request's number with `cancel-in-progress` false. It
therefore joined `CI-pull_request-463` and waited as that group's pending
run, which is the first version's documented behaviour and the hazard the
current version removes. Had GitHub evaluated `run_attempt` as 1 for that
re-run, `cancel-in-progress` would have been true and it would have
cancelled #662 instead of waiting; so the report, if #662 completed, also
suggests that `run_attempt` is the new attempt's number when `concurrency`
is evaluated.

It follows that the guarantees above apply only to runs of commits whose
`ci.yml` has the current block. A re-run of a run made before it, or under
its first version, behaves as that commit's `ci.yml` says.

## Not yet observed on GitHub

The change was made without access to GitHub, so these remain open:

- A superseded run cancelled by a newer push, and the newer run completing.
- A re-run of a commit with the current block joining
  `CI-pull_request-run-<run ID>`: started at once beside the head's run,
  neither cancelling it nor waiting for it.
- Required checks: the head commit's checks reported by its own completed
  run, with no cancelled check left against it, while a superseded commit
  shows its cancelled checks.
- Resource savings. A cancelled run saves what its jobs would have spent
  after the cancellation, which depends on how soon the next push follows.
  `tools/ci_baseline.py collect` over pull-request runs made after this
  change saves the cancelled runs with their jobs' start and end times
  (`report` counts them but does not time them); comparing the time they
  ran with the baseline's runner minutes per run bounds the savings. No
  such figure exists yet.
- Fork pull requests from first-time contributors wait for approval before
  they run; whether such a run joins its group before or after approval
  was not checked.

### How to observe them

Each step needs push access to a pull request whose head has the current
block, and records the run numbers, run IDs and head commits it shows.

1. Push commit A, then, while A's run is in progress, push commit B. A's
   run ends `cancelled`, with GitHub's annotation naming the group
   `CI-pull_request-<number>`; B's run completes. The pull request's
   checks show B's results, A's commit its cancelled ones.
2. While B's run is in progress, re-run A's run. The re-run starts without
   waiting, and B's run is not cancelled. Re-run B's run after it ends: it
   starts at once too. (A re-run of a run from before the current block
   does not test this; see above.)
3. Push C while B's re-run is in progress: C's run starts, B's re-run is
   not cancelled.
4. Run `python tools/ci_baseline.py collect --repo <owner/name> --out <dir>`
   and `python tools/ci_baseline.py report <dir>`. Each cancelled run saved
   the baseline's runner minutes per pull-request run (`docs/CI_BASELINE.md`)
   less the minutes its jobs ran before the cancellation, which the
   collected jobs' start and end times give. That is the saving of those
   pushes, not a rate: the saving per pull request depends on how often
   its author pushes before a run ends.

A fork pull request (step 1 from a fork, ideally a first-time contributor's)
covers the last open point.
