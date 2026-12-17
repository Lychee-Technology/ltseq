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

## Observed on GitHub

Runs of commits that carry the current block, on pull request #463 (`autoforge/438`), in the order they were made. Times are UTC.

| Run | Attempt | Commit | Outcome | What it shows |
| --- | --- | --- | --- | --- |
| [#662](https://github.com/Lychee-Technology/ltseq/actions/runs/47547646086) | 1 | `e1e50d5` | success | The first run of the current block on the head. Its jobs used 162 Linux and 124 macOS runner minutes, each job rounded up to the minute. |
| [#663](https://github.com/Lychee-Technology/ltseq/actions/runs/47583580671) | 1 | `242a888` | cancelled 23:40:09 | Cancelled while in progress by the push of `8a874e9` (run #664). Each job's annotation reads "Canceling since a higher priority waiting request for CI-pull_request-463 exists". All six of its checks show cancelled. |
| [#664](https://github.com/Lychee-Technology/ltseq/actions/runs/47583639879) | 1 | `8a874e9` | cancelled 23:40:32 | Cancelled while in progress by the push of `f18ea49` (run #665). |
| #664 | 2 | `8a874e9` | success 01:03:51 | Re-run, started at 23:41:27 while #665 was in progress. It did not wait, and it did not cancel #665. Its results replaced the cancelled attempt-1 checks under the same names. |
| [#665](https://github.com/Lychee-Technology/ltseq/actions/runs/47583678280) | 1 | `f18ea49` | success 01:06:04 | Ran to completion. |
| #665 | 2 | `f18ea49` | success 02:34:30 | Re-run, started at 01:06:28. The push of `e1e56bf` at 01:06:42 did not cancel it. |
| [#666](https://github.com/Lychee-Technology/ltseq/actions/runs/47591354374) | 1 | `e1e56bf` | success 02:21:28 | Started 12 seconds after its push, while #665's re-run was in progress. |

What the runs show. GitHub names a run's group only when the run is cancelled, in the annotation, so the group a re-run joined is inferred from its starting at once beside the pull request's own run in progress, not seen.

- A superseded run is cancelled by a newer push while in progress, and the newer run completes (#663 and #664 by the pushes after them, #665 completing).
- A re-run starts at once beside the pull request's run in progress and cancels nothing (#664 and #665, attempt 2).
- A push during a re-run leaves the re-run running (#665, attempt 2, when `e1e56bf` was pushed).
- A cancelled attempt's checks show cancelled on its commit (`242a888`). A re-run of the same commit replaces them under the same names (`8a874e9` now shows the re-run's success). The repository had no required checks then (`main` had no branch protection and no rulesets), so how required checks treat a cancelled run was not tested.

Savings. #663 and #664 (attempt 1) used, before they were cancelled, 2.13 and 0.95 Linux runner minutes and 1.45 and 0.62 macOS minutes; rounded up per job, that is 3 and 2 minutes per run. A full run of the current block, #662 (`e1e50d5`), used 162 Linux and 124 macOS minutes with each job rounded up. Taking #662 as what a cancelled run would have used, each cancellation saved about 159 Linux and 122 macOS minutes. That compares with one run of another commit, so it is an estimate for one cancellation, not a rate. Across a pull request the saving depends on how often a push lands before the run ends.

### Re-run CI #661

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

Two of the behaviours #438 asks to verify cannot be observed with what this
pull request was made with, and each needs a person to act.

**Fork pull requests.** A fork pull request from a first-time contributor
waits for a maintainer's approval before it runs. Whether that run joins
`CI-pull_request-<number>` before or after approval, and whether it cancels
or is replaced by a later run in that group, was not tested: no fork pull
request has run against this block (#464). Testing it needs a second GitHub
account that has not contributed to the repository (so that its run waits
for approval), a fork of the repository from that account, and a maintainer
to approve its runs.

1. From the fork, open a pull request against `main` whose head has the
   current block. Record whether its run waits for approval, and whether a
   run is listed as pending or in progress before approval.
2. Before approving, push commit B to the fork's branch. Record whether the
   first run is cancelled (its annotation names the group) or still waits.
3. Approve, and while B's run is in progress push commit C. B's run should
   end `cancelled` with an annotation naming `CI-pull_request-<number>`,
   and C's run should complete.

**Required checks.** When the runs above were made, `main` had no branch
protection and no rulesets, so no check was required, and how a required
check treats a cancelled run was not tested. Since 2026-12-17 `main`
requires one check, `ci-gate` (`docs/CI_CHANGE_AWARE.md`, "Required"). It
runs with `if: always()`, so a cancelled run still reports a failed
`ci-gate` for its commit. That is the case to watch: the pull request's
head must end with a passing gate from a later run of the same commit, not
keep the failed one. No scratch repository or policy change is needed to
test it any more. On any pull request:

1. Push A, then B while A's run is in progress. A's run is cancelled, and
   its `ci-gate` should fail on A only; the pull request's required check
   should be B's and should pass when B's run does.
2. Close and reopen the pull request while B's run is in progress. B's own
   run is cancelled by the reopen's run of the same commit; the required
   `ci-gate` should take the result of the reopen's run and pass with it,
   not stay failed.
3. Re-run a cancelled run of the head and record that its `ci-gate`
   replaces the failed one under the same name and satisfies the
   requirement.

**A measured saving over many pull requests.** The figure above is one
cancellation, estimated against one full run of another commit.
`python tools/ci_baseline.py collect` and `report` (`docs/CI_BASELINE.md`)
give the measured figure once enough pull requests have run under this
block: each cancelled run saved a full pull-request run less what its jobs
ran before the cancellation.
