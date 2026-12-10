# Continuous CI performance reporting

Issue #445 (CI-12 of EPIC #433) asks for CI's cost to be reported on every
run, not only when someone collects a baseline: machine-readable run
summaries and human-readable trends for wall time, critical path, queue,
runner minutes, cache, per-suite duration, failures and test inventory, with
regressions flagged against comparable runs but no new blocking threshold,
low overhead, no paid service and no secret exposed.

`docs/CI_BASELINE.md` (#434) answers "what did CI cost over these runs" once,
from a token-holder's machine. This page records what was added so that
every run answers it for itself, and how the results are meant to be read
and maintained.

## What runs

`ci.yml`'s last job, `ci-report`, needs `ci-gate` and runs unless the run
was cancelled. It calls `tools/ci_report.py run`, which reads the run's
attempt through the GitHub API, then:

1. writes `run.json`, the run's summary (schema `ci-run-summary/1`), and
   uploads it as the `ci-run-summary` artifact (90 days, the latest
   attempt's replacing an earlier one);
2. searches this repository's earlier `ci-run-summary` artifacts, newest
   first, until it holds what the comparison needs (see "Finding the
   history" below), compares the run with the earlier runs of its cohort,
   and writes the result to `trend.json`, `trend.md` and the job summary.

A regression is flagged in the job summary, never failed on. The job exits
non-zero only when it cannot read the run itself; a history it cannot read
is reported as missing and the summary still stands.

| Figure (issue's list) | Where it comes from |
| --- | --- |
| Wall time, first useful feedback | The attempt's jobs, as `ci_baseline.run_metrics` defines them |
| Critical path | The chain of jobs the run's end waited for: from the job that finished last back through `needs` (read from the checked-out `ci.yml`), taking at each link the needed job that finished last; each link's wait and execution add up to the wall time |
| Queue | Per job, `started_at − created_at`; the run's longest and total |
| Runner minutes | Per OS, each job rounded up to the minute, no OS multiplier |
| Cache | Each job's `ci-metrics:` line (#434): cargo cache state and `target/` size; the run's class is its worst job's, and a job with a cache step whose log is unreadable or states no cache result makes it `unknown` |
| Per-suite duration | Every step's time from the API, and each `pytest-*` JUnit report's summed test time and slowest tests |
| Failures | Failed jobs and their failed steps; failed test node IDs (up to 50 per suite); the share of failed runs among the latest 20 of the same kind |
| Test inventory | Per suite and test file: test count, summed time and a hash of the sorted node IDs; skip and xfail reasons with counts |
| Runner hardware | The `runner-cpus:` line of the test jobs, since ci.yml notes that runs of one commit differed by 20 minutes |

Every figure is a measurement of the run or n/a; nothing is estimated. The
reporting job itself is still running when it reads the run, so it is left
out of every figure and listed in `excluded_jobs`; the figures cover the
jobs up to and including the gate, which is when a pull request's result is
known.

Run-level figures (wall time, first feedback, runner minutes, critical
path) need an attempt that ran every job of the run (`attempt_scope`
`full`). The attempt's own job list is not trusted to say so: a re-run of
the failed jobs may list only the jobs it re-ran. So the list is checked
against evidence covering the whole run: every job the checked-out
`ci.yml` names must have a job in it, and for a re-run every job name of
the run's earlier attempts (the run's jobs read with `filter=all`, one more
request) must be in it too. An attempt that lacks one, or that lists a job
carried over from an earlier attempt, is `partial`; a re-run whose earlier
jobs could not be read is `unknown`. Either has no run-level figures, and
`missing_jobs` and `attempt_note` in `run.json` say why.

## Cohorts and the regression rule

A run is compared only with runs of its cohort: the same workflow, the same
run kind (push to `main`, pull request, ...), the same matrix identity (the
sorted job names, as in `docs/CI_BASELINE.md`) and the same cache class
(`exact`, `partial`, `cold`, `unknown`). A cold-cache run is never measured
against warm ones, and adding a job or a Python version starts a new cohort
instead of reading as a regression.

The baseline is a rolling window: the cohort's latest 10 earlier runs that
ran every job; a `partial` or `unknown` attempt is never part of a
baseline. A figure is compared once at least 5 of them hold it. Run-level figures come
only from successful attempts that ran every job, and a job's or step's only
from a successful one, because a failure ends them early. A suite's test
time needs the same evidence as its inventory (below): a report left by an
earlier attempt, or written by a test step that failed or never ran, holds
a time that is not this attempt's complete measurement, even when none of
its tests failed. Such a suite's time is unknown: it is listed with the
reason, as "unknown" in the job summary's suite table and in `trend.json`,
and is neither compared nor part of a later run's baseline.

| Kind of figure | Flagged "slower" when above the median by more than |
| --- | --- |
| Times (wall, first feedback, jobs, steps, suites) | 25 % and 120 s |
| Queue | 50 % and 300 s |
| Runner minutes | 25 % and 10 min |

Both margins must be exceeded, so a 10 s step doubling and a 40 min job
taking 42 min are both quiet. These numbers are a first setting, chosen
before any history existed, not fitted to data. The noise they need to
absorb is unmeasured, and runs of the same commit have differed by 20
minutes, so expect both false flags and missed regressions until they are
tuned (see the refresh policy below).

A suite can be missing or short in a run for reasons other than removed
tests: a build that failed before the tests ran, a collection error that
leaves a readable report of fewer tests, an upload that matched no file
(which only warns, so the run stays green), a report that could not be
read, a re-run that left an earlier attempt's report behind. Neither the
run's conclusion nor the presence of a report says which. So each suite
needs evidence of its own (`suite_evidence`, recorded per suite under
`inventory` in `run.json`). The suites a run should have are read from the
checked-out `ci.yml`: every `actions/upload-artifact` step uploading a
`pytest-*` artifact, with the step whose `--junitxml` writes the uploaded
file, its matrix values filled in from the job's name. A suite's report is
complete only when its job ran in this attempt, its test step succeeded
(pytest exits 0 only when it collected every test and none failed), its
upload step succeeded, an artifact of its name exists and was uploaded
after its job started (so it is not an earlier attempt's), and that
artifact was read and records no collection error. A run's inventory is
complete only when its attempt ran every job and every expected suite has
that evidence.

The inventory is compared with the latest earlier `main` run whose
inventory is complete, which is what a pull request is about to change,
or, without one, with the cohort's latest complete run; no other run is the
reference. A suite with evidence that lost tests is marked **fewer tests**,
and so is a suite missing from a run whose inventory is complete, which
means the workflow no longer uploads it. Every other suite is listed apart,
as not compared, with the reason. A suite whose tests failed is therefore
not compared either: a failed step does not say whether pytest ran every
test or stopped at a collection error.

## Finding the history

The history is not a fixed number of the latest summaries, which a burst of
other pull requests or another cache class could fill. The report lists the
`ci-run-summary` artifacts newest upload first and downloads them one by
one until it holds the cohort's 10 latest earlier full runs, a complete
`main` inventory and the 19 earlier runs of the workflow and kind the
failure rate needs.

Holding them is not enough to stop. The listing is ordered by upload, but
the comparisons take the latest runs by attempt start, and the two orders
differ when runs overlap or are re-run: a run that started later can
upload its summary sooner, and so be listed after runs that started before
it. A summary is always uploaded after its run's attempt started, so every
artifact not yet listed belongs to a run that started no later than the
oldest upload listed so far. The search therefore goes on until the oldest
run of each selection (the baseline's 10th run, the `main` reference, the
failure window's 19th run) started at or after that upload: only then can
no unread summary displace it (`history_unsettled`). Which cohort a summary belongs to is known only once it is
downloaded, so another cohort's summaries still cost a download each; but
an artifact whose branch cannot hold what is still missing is skipped
unread (a `main` run's cohort is on the default branch, and once only the
`main` inventory is missing only the default branch's artifacts are read).
An artifact whose branch the API does not give could be on the default
branch, so it is read like one; the skip and the uncertainty below use one
rule for this (`_could_hold`).

A summary that was listed but could not be read (its download or its zip
failed, or the artifact expired) is evidence the search lacks, not an
absent run: it is kept with its upload time and branch, and when the
search ends, however it ends, each is checked against every selection the
same way as the artifacts never listed (`history_uncertainty`). It could
belong to a selection its branch can hold that is not full yet, or to a
full one whose oldest run started before it was uploaded; such a selection
is reported as uncertain, even when the listing ended. One uploaded before
a full selection's oldest run started cannot change it. An artifact read
whole that holds no summary of this schema for its run is different: that
run has no summary the trend could ever use, so it is only counted.

The search is bounded: at most 60 downloads (`--history`) and 10 pages of
100 listed artifacts. When it stops at a bound while still lacking
something, or holds a selection that a summary it could not reach or could
not read may change, the trend says so (`history_scan` and `history_uncertain` in `trend.json`, and
a "History:" line in the job summary), so too few earlier runs caused by
the bound is not mistaken for too few runs, and a baseline that may not be
the latest is not presented as the latest. A run that started earlier but
has not uploaded its summary yet (it is still running) cannot be in the
history at all.

## Trust and secrets

The repository forbids `workflow_run` and `pull_request_target`
(`test_ci_rust_cache.py`): they run in the base repository's context on a
fork's behalf. So the report is a job of `ci.yml` itself, in the run's own
context. It holds `actions: read` and `contents: read` and nothing else,
uses only the job's own `GITHUB_TOKEN` (read-only on a fork's pull request
anyway), checks out with `persist-credentials: false`, and runs only this
checkout's tool on the runner's Python. It uses no secret.

Everything it reads from a run is treated as untrusted: names of jobs,
steps, tests and branches are escaped before they reach Markdown, only
numbers reach the log, and a JUnit report declaring a DOCTYPE or entity is
refused by the parser itself (expat, with handlers that raise on the
declaration), after it has decoded the document, so a report in UTF-16 or
any other encoding cannot slip one past it. A fork's pull request runs its own copy of `ci.yml` and could
upload any `ci-run-summary`, so history is read only from artifacts whose
run's head is in this repository, at most one per run, and only when the
summary names the run that uploaded it. A same-repository branch can still
upload a misleading summary; whoever can push a branch can also edit the
tool, so this is not a boundary the report tries to hold.

## Overhead

One `ubuntu-latest` job per run that is not cancelled, after the gate, so it
adds no time before a pull request's result and none to the critical path
it reports. Its wall time and runner minutes on GitHub are not measured yet;
the first runs of this change will show them in their own Actions data.
Computing a summary is cheap: a synthetic 25,000-test JUnit report (2 MB)
summarised in 0.12 s locally and adds about 19 KB to `run.json`.

Its API use is about 20 requests to read the run (the attempt, its jobs,
the jobs of every attempt for a re-run, 8 job logs, the artifact list, 7
JUnit artifacts) plus the history search: one request per page of the
summary list and one per summary downloaded, at most 10 and 60. It stops as
soon as it has what it needs and nothing unread can be more recent, which
should take some 20 to 30 summaries when most recent runs share a cohort
and upload in about the order they started (not yet measured); the bound is
about 90 requests. `GITHUB_TOKEN` allows
1,000 requests an hour per repository, shared with everything else the
workflows do, so at the bound about 11 runs an hour would exhaust it; lower
`--history` if CI gets that busy.

## How to read the history offline

The job summary shows the cohort's last 10 runs. For a longer view, or to
tune the rule, fetch the summaries and build the trend locally:

```bash
export GH_TOKEN=...   # read access to Actions, e.g. `gh auth token`
python tools/ci_report.py fetch --repo Lychee-Technology/ltseq --out summaries/ --limit 300
python tools/ci_report.py trend summaries/ --current summaries/RUN_ID/run.json --out trend/
```

## Ownership and refresh policy

What follows is proposed by this change for #433's owner to confirm or
amend; nothing here was decided elsewhere.

- **Owner.** The owner of EPIC #433 owns the report: the rule's numbers,
  this page, and whether a flag needs action. A PR that adds, removes or
  renames a job of `ci.yml`, or changes its matrix, should expect its first
  runs to start a new cohort and say so. Steps are not part of the cohort:
  a PR that adds or renames a step keeps it, and the new step's time is
  compared only once at least 5 of the cohort's latest 10 earlier runs
  hold that step.
- **Rolling baseline.** It refreshes itself: each run is compared with the
  cohort's latest 10. After a deliberate change in cost (more tests, a new
  step), the median follows after about 5 runs, and the flag stops. A
  change that keeps being flagged after 10 runs is no longer a regression in
  this rule's sense; it is the new baseline, and the owner decides whether
  it was acceptable.
- **The rule's thresholds.** Changed only by a PR to `tools/ci_report.py`'s
  `RULES` that cites the history it was tuned on (`fetch` and `trend`), with
  the false flags and misses before and after. A first review is due once
  `main` has 30 summaries of one cohort.
- **The `docs/CI_BASELINE.md` baseline.** Refreshed with
  `tools/ci_baseline.py collect` when a phase of #433 ends or the matrix
  changes, since it also covers what the summaries do not (the Release
  workflow, the cache inventory, rulesets). The summaries expire after 90
  days, so a phase's figures that should outlast them are fetched and
  posted on the phase's issue.
- **Blocking.** None. Making any figure fail a run, or adding `ci-report`
  to the gate, needs the owner's explicit approval and is out of scope here.

## What is not verified yet

The tool's arithmetic is tested on hand-written API records, logs and JUnit
reports (`py-ltseq/tests/test_ci_report.py`), including `run` end to end
against a fake API. It has not run on GitHub: the change was made without a
GitHub credential. The pull request's own run is the first test of what the
tests assume about the API, namely that a job still running is listed as
`in_progress`, that a completed job's log and an uploaded artifact can be
read while their run is still going, that the artifact list filters by
`name` and lists the newest upload first, that an artifact's `created_at`
is when it was uploaded, and that a run's jobs read with `filter=all` carry
their `run_attempt`. If one does not hold, `ci-report` fails visibly, blocks nothing, and
`problems` in `run.json` says what was missing.

Other limitations:

- Only `ci.yml` is reported. `release.yml` runs rarely and calls a reusable
  workflow, whose job names (`caller / callee`) the critical path does not
  map to job ids; `tools/ci_baseline.py` still covers it.
- A cancelled run is not reported, so the failure rate counts failures, not
  cancellations by a newer push.
- A partial re-run (only the failed jobs) has no run-level figures, as in
  `docs/CI_BASELINE.md`, and is never a baseline; its jobs' own times are
  still compared with the cohort's full runs when its job list matches
  their matrix.
- The history lives in artifacts. When they expire, or the repository's
  retention is shorter than 90 days, the window shrinks to what is left.
