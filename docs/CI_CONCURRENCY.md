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
  group: ${{ github.workflow }}-${{ github.event_name }}-${{ github.event.pull_request.number || github.run_id }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' && github.run_attempt == '1' }}
```

What it does for each run `ci.yml` starts (its only triggers are `push` to
`main` and `pull_request` against `main`):

| Run | Group | Cancels the group's run in progress |
| --- | --- | --- |
| A push to pull request 7 (opened, synchronized, reopened) | `CI-pull_request-7` | yes |
| A re-run of a pull request's run (attempt 2 or later) | `CI-pull_request-7` | no: it waits for the run in progress |
| A push to `main` | `CI-push-<run ID>`, its own | nothing to cancel |
| A re-run of a `main` run | the same, its own | nothing to cancel |

So a new commit on a pull request cancels that pull request's run in
progress and any run waiting behind it, and its own run completes unless a
still newer commit arrives. Nothing else shares a group with anything:
`main`'s runs, other pull requests' runs and every run of `release.yml` are
neither cancelled, nor held back, nor replaced.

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
group apart from a pull request's even when a run ID equals a pull
request's number, and the workflow name keeps `ci.yml`'s groups apart from
any other workflow's (`test_ci_concurrency.py` checks the names are
unique).

**Re-runs cancel nothing.** A re-run keeps its run's group, so with
`cancel-in-progress` true a re-run of an old commit's run would cancel the
run of the pull request's head. With it false, the re-run waits for any
run in progress, such as the head's, and then runs; a later push to the pull request still cancels
it, since it is obsolete by then.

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
Only a run for the same pull request with a newer event cancels a run, so
a cancelled run belongs to a superseded commit, whose checks no longer
gate anything. The one case where the cancelled run is the head commit's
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
of an old commit waits for the head's run instead of cancelling it.

Not yet observed on GitHub, because the change was made without access to
it:

- A superseded run cancelled by a newer push, and the newer run completing.
  The pull request that adds this block shows it on its second push.
- A re-run being evaluated with its new `run_attempt`. GitHub documents
  `run_attempt` in the `github` context that `concurrency` reads, but no
  re-run has been observed under this block.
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
