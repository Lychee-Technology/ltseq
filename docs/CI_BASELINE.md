# CI performance baseline

Issue #434 (EPIC #433) asks for a reproducible baseline of what CI costs
and where its time goes, before anything is changed to make it faster, so
that each later change can be compared against numbers rather than
impressions. This page records how that baseline is collected, what was
measured for it so far, what was not, and the targets proposed against it.

## Status: what this baseline holds and what it does not

The run-history figures the issue asks for (at least ten recent runs per
workflow, queue and execution time, warm and cold caches, cache transfers,
runner minutes, first useful feedback, P50 and P95) come from GitHub's
Actions API and job logs. The change that added this page was made without
a GitHub credential, so the operator collected them with a read-only token,
using `tools/ci_baseline.py` at commit `c29a31c`, on 2026-12-01. They
are published on #434, unedited and split in two only for GitHub's comment
size limit:

- [part 1](https://github.com/Lychee-Technology/ltseq/issues/434#issuecomment-7305570734):
  the CI workflow;
- [part 2](https://github.com/Lychee-Technology/ltseq/issues/434#issuecomment-7305571335):
  the Release and macOS-probe workflows, the Actions caches, and the
  rulesets and branch protection.

[Collected baseline](#collected-baseline-2026-12-01) below lists the exact
runs and head commits each of those groups was computed from, corrects
their run kinds and the figures of the one group that holds re-runs
(Release, group 6), and records the limitations of the collection. Apart
from that correction, this page repeats none of the figures. The change
also provides:

- `tools/ci_baseline.py`, which collects them from GitHub and computes
  every figure the issue lists from the raw data it saves, so that anyone
  with read access can produce the baseline and anyone can recompute it
  from the same directory.
- Instrumentation in `ci.yml`, so that every run from now on records what
  the API alone cannot show: the cargo cache state and the size of
  `target/`, cargo's per-crate build timings, per-test durations and JUnit
  reports for every pytest invocation.
- A static inventory of the workflows and their critical path, and a local
  measurement of each step of the Linux job on one machine, which shows
  where the time is likely to go but is not a CI measurement.

## Collected baseline (2026-12-01)

The operator ran `collect --repo Lychee-Technology/ltseq --runs 10 --junit
--out ci-baseline/`, then `report ci-baseline/`, at commit `c29a31c`. The
raw directory (77 MB with logs and JUnit reports) stays on the operator's
machine and is not published. Its runs can be read again through the API
by the run IDs below, as long as GitHub keeps them. Their logs and
artifacts expire sooner.

### Run kinds in the published report

The collector at `c29a31c` labelled every push to a ref other than `main`
as a tag. The groups the published report heads `tag` are pushes to
branches, as the workflow file of each run's own head commit shows (a
workflow whose `push` trigger lists only `branches` does not run on a
tag). No tag push appears anywhere in the collection: the Release workflow,
which a version tag runs, counted no push outside `main`.

- `CI · tag · CPU (ubuntu-latest) + Docker CPU Image + GPU Build` (group 5
  below) is ten pushes to the `cudf` branch, from March and April 2026. The
  `ci.yml` of each of those commits runs on `push: branches: [main, cudf]`,
  not on tags. It is the old CPU/GPU workflow, not the current matrix.
- The two `macOS writer probe (#259, temporary) · tag` groups (8 and 9)
  are pushes to `scratch/259-macos-probe`. The checkout step of their logs
  fetched that branch, and the `probe.yml` of both commits runs only on
  `push: branches: [scratch/259-macos-probe]`.

Re-running `report --provenance` of `d7c499f` on the same directory gave
these kinds without any change to the data: the probe runs and every
`main` run read `branch` (shown as `main`) from their logs. The later
rule, which takes only a checkout given no `ref` as evidence (see
[Collecting the baseline](#collecting-the-baseline)), has not been re-run
on the operator's directory. Every checkout in the `ci.yml` and
`probe.yml` of those runs' head commits is an `actions/checkout@v7` step
given no `ref` or `repository`, so their logs' fetches count under it as
well. The `cudf` runs read
`push-unknown`: their logs have expired, and a push's kind comes only from
the run's own evidence (see [Collecting the baseline](#collecting-the-baseline)).
None reads `tag`. The coverage rows the published report shows as
`CI · tag` (11 available, 180 scanned) and `macOS writer probe · tag`
(2 available) are the query of every push to a ref other than `main`.

### Correction: Release · pr (group 6), re-run attempts

Two of the five runs of group 6 are re-runs of only their failed jobs:
[46379139300](https://github.com/Lychee-Technology/ltseq/actions/runs/46379139300)
(attempt 2, 22 of its 27 jobs carried over from attempt 1) and
[46544448413](https://github.com/Lychee-Technology/ltseq/actions/runs/46544448413)
(attempt 3, 24 of 27 carried over). The collector at `c29a31c` timed them
from the run's first creation, so their wall time and first feedback
included the hours between the attempts, and it counted the carried-over
jobs' queue time from the re-run's copy of them, which is negative (the
copy is created after the job first started). **The published wall time,
first feedback and runner minutes of group 6, and the queue times of its
macOS jobs, are wrong.** The other groups hold first attempts only and are
unchanged.

`report` now measures a run by its latest attempt, from that attempt's own
start, and leaves a partial re-run out of the run-level figures (see
[Collecting the baseline](#collecting-the-baseline)). Recomputed by it from
the same collected directory, read-only, so the run-level figures of group
6 come from its three first-attempt runs:

| Figure, group 6 | Published P50 / P95 | Corrected P50 / P95 |
| --- | --- | --- |
| Wall time | 281.2 / 640.2 min | 257.9 / 278.9 min (3 runs) |
| First useful feedback | 155.5 / 639.8 min | 123.8 / 152.4 min (3 runs) |
| Runner minutes, linux | 203 / 207 | 196 / 202 (3 runs) |
| Runner minutes, macos | 371 / 393 | 370 / 392 (3 runs) |
| Queue, `test (abi3, macos-15, 3.13)` | 4 s / 84.5 min | 63.2 / 87.2 min |
| Queue, `test (abi3, macos-15, 3.14)` | 5.1 / 67.1 min | 31.2 / 67.7 min |
| Queue, `test (abi3, macos-15-intel, 3.13)` | 3 s / 110.1 min | 73.9 / 114.7 min |
| Queue, `test (abi3, macos-15-intel, 3.14)` | 9.8 / 112.4 min | 86.7 / 115.6 min |
| Queue, `test (abi3, ubuntu-24.04, 3.13)` | 2 s / 3 s | 3 s / 3 s |
| Queue, `test (cp, macos-15, 3.14)` | 9.5 / 144.4 min | 88.5 / 151.4 min |
| Queue, `test (cp, macos-15-intel, 3.13)` | 4 s / 91.1 min | 69.0 / 93.9 min |
| Queue, `test (cp, macos-15-intel, 3.14)` | 12.2 / 98.4 min | 84.4 / 100.1 min |
| Queue, `wheels (abi3, macos-15, aarch64)` | 4 s / 83.3 min | 5 s / 93.7 min |
| Queue, `wheels (abi3, macos-15-intel, x86_64)` | 3.4 / 92.6 min | 60.3 / 96.7 min |
| Queue, `wheels (cp, macos-15, aarch64)` | 3 s / 76.9 min | 33.8 / 82.3 min |
| Queue, `wheels (cp, macos-15-intel, x86_64)` | 4 s / 34.5 min | 4 s / 38.8 min |
| Queue, `wheels (cp, ubuntu-24.04, x86_64, 2_28)` | 3 s / 20 s | 3 s / 22 s |

Every other figure of group 6 (each job's execution and step times) is
unchanged: a carried-over job's execution is a real run of it. The macOS
test jobs of the Release workflow waited for a runner for an hour or more
at the median; the published figures hid that.

### Runs and head commits per group

| Group | Workflow · kind (corrected) · matrix | Runs |
| --- | --- | --- |
| 1 | CI · main · current matrix: `build-and-test (3.13)`, `(3.14)`, `macos (3.13)`, `(3.14)`, `memory-harness`, `platform-skips (3.13)`, `(3.14)` | 1 |
| 2 | CI · main · previous matrix: `build-and-test (3.13)`, `(3.14)`, `macos`, `memory-harness` | 9 |
| 3 | CI · pr · current matrix | 3 |
| 4 | CI · pr · previous matrix | 7 |
| 5 | CI · push to `cudf` (published as `tag`) · `CPU (ubuntu-latest)`, `Docker CPU Image`, `GPU Build` | 10 |
| 6 | Release · pr · `cp` and `abi3` wheels and tests on four platforms, `sdist`, both publish jobs | 5 |
| 7 | Release · pr · the same without the `abi3` entries | 1 |
| 8 | macOS writer probe · push to `scratch/259-macos-probe` (published as `tag`) · `bench (macos-15)`, `bench (ubuntu-latest, --shim)`, `probe` | 1 |
| 9 | macOS writer probe · push to `scratch/259-macos-probe` (published as `tag`) · `probe` | 1 |

| Group | Run | Attempt | Ref | Head commit | Conclusion |
| --- | --- | --- | --- | --- | --- |
| 1 | [46590427390](https://github.com/Lychee-Technology/ltseq/actions/runs/46590427390) | 1 | `main` | `9c611d706c75bb35dcd087c9c06161239c4027dd` | success |
| 2 | [46063569342](https://github.com/Lychee-Technology/ltseq/actions/runs/46063569342) | 1 | `main` | `3773e844fedc8abdd8ce8cca03c87d0e3d5b9e82` | success |
| 2 | [46090091372](https://github.com/Lychee-Technology/ltseq/actions/runs/46090091372) | 1 | `main` | `cb4fd5829957f88817b90f7ac77431a9f23ca835` | success |
| 2 | [46161065667](https://github.com/Lychee-Technology/ltseq/actions/runs/46161065667) | 1 | `main` | `ca59086f848e295276d7eea01a46da0fcf0d566e` | success |
| 2 | [46222161892](https://github.com/Lychee-Technology/ltseq/actions/runs/46222161892) | 1 | `main` | `738af10a4f39431b9b871abc4eb34777ce155430` | success |
| 2 | [46239321830](https://github.com/Lychee-Technology/ltseq/actions/runs/46239321830) | 1 | `main` | `e43c47a6b933ecb3ed3c157c039d5d1c2ef57725` | success |
| 2 | [46319524464](https://github.com/Lychee-Technology/ltseq/actions/runs/46319524464) | 1 | `main` | `ab7b37e76cf919b5cf4d7c9c4a8786a6388f950a` | success |
| 2 | [46337851057](https://github.com/Lychee-Technology/ltseq/actions/runs/46337851057) | 1 | `main` | `8df7904394dfbd2e222f762a169ae5dac90caa49` | success |
| 2 | [46502560284](https://github.com/Lychee-Technology/ltseq/actions/runs/46502560284) | 1 | `main` | `48b7b5192aff9fb0cba22be542f023fd52ee176c` | success |
| 2 | [46535770932](https://github.com/Lychee-Technology/ltseq/actions/runs/46535770932) | 1 | `main` | `b0ae34eaff0330591a8471faed8ac07654d95b07` | success |
| 3 | [46540892949](https://github.com/Lychee-Technology/ltseq/actions/runs/46540892949) | 1 | `autoforge/329` | `95c02d639d9dbf0e405b9c3654b67d0d3b8766a5` | success |
| 3 | [46544080057](https://github.com/Lychee-Technology/ltseq/actions/runs/46544080057) | 1 | `autoforge/329` | `5153269e21deeb892bf05e0c9504d9bbccb29c57` | success |
| 3 | [46544448531](https://github.com/Lychee-Technology/ltseq/actions/runs/46544448531) | 1 | `autoforge/329` | `f28d1f3ea7b2d144783a645ea335ae2475399643` | success |
| 4 | [46299617601](https://github.com/Lychee-Technology/ltseq/actions/runs/46299617601) | 1 | `autoforge/167` | `ac993db1d948730b69e0dae9ef99cf2533712107` | success |
| 4 | [46323459120](https://github.com/Lychee-Technology/ltseq/actions/runs/46323459120) | 1 | `autoforge/348` | `fe9e95aa9118883d9c1e490b53e3e521047baf69` | success |
| 4 | [46324133355](https://github.com/Lychee-Technology/ltseq/actions/runs/46324133355) | 1 | `autoforge/348` | `e16f5bad83d94d734363311fb7c90fbfaee3532a` | success |
| 4 | [46348459214](https://github.com/Lychee-Technology/ltseq/actions/runs/46348459214) | 1 | `autoforge/328` | `2b5301a90adb5909066e7637da29be5ee76ee3ea` | success |
| 4 | [46351668786](https://github.com/Lychee-Technology/ltseq/actions/runs/46351668786) | 1 | `autoforge/328` | `62ce6b1f3c2f32e3f39d3b3de398228d0aff269c` | success |
| 4 | [46379139488](https://github.com/Lychee-Technology/ltseq/actions/runs/46379139488) | 1 | `autoforge/328` | `6892622e596be225149496512dd9ce360f753fea` | success |
| 4 | [46502825486](https://github.com/Lychee-Technology/ltseq/actions/runs/46502825486) | 1 | `gil-test-pinned-partitions` | `baac1149c41e9771cfdd8fc24205646f0547803d` | success |
| 5 | [22775893173](https://github.com/Lychee-Technology/ltseq/actions/runs/22775893173) | 1 | `cudf` | `ca50f44ef43a3f37f019dc3d15622c32cfcb4b87` | failure |
| 5 | [22779787900](https://github.com/Lychee-Technology/ltseq/actions/runs/22779787900) | 1 | `cudf` | `faf8fdf6c27a8544bfe60fac0d42b000f34528ae` | success |
| 5 | [22779904772](https://github.com/Lychee-Technology/ltseq/actions/runs/22779904772) | 1 | `cudf` | `a52d7e652969da3e25101c94c50ecd4ff1130567` | success |
| 5 | [24224880410](https://github.com/Lychee-Technology/ltseq/actions/runs/24224880410) | 1 | `cudf` | `194e4cf6a9ecbebb99fd0640c5ffa4a5756e9d49` | failure |
| 5 | [24226509132](https://github.com/Lychee-Technology/ltseq/actions/runs/24226509132) | 1 | `cudf` | `a01a2957c09219eb584897a69a1054234b931ed1` | failure |
| 5 | [24226600960](https://github.com/Lychee-Technology/ltseq/actions/runs/24226600960) | 1 | `cudf` | `93a226007e7a36c35837ee5ecea0156f5a017f07` | failure |
| 5 | [24227391037](https://github.com/Lychee-Technology/ltseq/actions/runs/24227391037) | 1 | `cudf` | `a6debee0c2696e10430511794e5b8194637de2fc` | failure |
| 5 | [24228477506](https://github.com/Lychee-Technology/ltseq/actions/runs/24228477506) | 1 | `cudf` | `7b5c1eaf97df334a1e3c5860d367c4eda57f6047` | failure |
| 5 | [24230738529](https://github.com/Lychee-Technology/ltseq/actions/runs/24230738529) | 1 | `cudf` | `3229a65a06d98fdea3801f00985bc5ba6c82976a` | failure |
| 5 | [24230870814](https://github.com/Lychee-Technology/ltseq/actions/runs/24230870814) | 1 | `cudf` | `1ede42e40cbd4dc6000d4aaf3228c76617e9eb09` | success |
| 6 | [46351668780](https://github.com/Lychee-Technology/ltseq/actions/runs/46351668780) | 1 | `autoforge/328` | `62ce6b1f3c2f32e3f39d3b3de398228d0aff269c` | failure |
| 6 | [46379139300](https://github.com/Lychee-Technology/ltseq/actions/runs/46379139300) | 2 (partial: 22 jobs carried over) | `autoforge/328` | `6892622e596be225149496512dd9ce360f753fea` | success |
| 6 | [46540892922](https://github.com/Lychee-Technology/ltseq/actions/runs/46540892922) | 1 | `autoforge/329` | `95c02d639d9dbf0e405b9c3654b67d0d3b8766a5` | failure |
| 6 | [46544080111](https://github.com/Lychee-Technology/ltseq/actions/runs/46544080111) | 1 | `autoforge/329` | `5153269e21deeb892bf05e0c9504d9bbccb29c57` | failure |
| 6 | [46544448413](https://github.com/Lychee-Technology/ltseq/actions/runs/46544448413) | 3 (partial: 24 jobs carried over) | `autoforge/329` | `f28d1f3ea7b2d144783a645ea335ae2475399643` | failure |
| 7 | [46348459267](https://github.com/Lychee-Technology/ltseq/actions/runs/46348459267) | 1 | `autoforge/328` | `2b5301a90adb5909066e7637da29be5ee76ee3ea` | failure |
| 8 | [39523192101](https://github.com/Lychee-Technology/ltseq/actions/runs/39523192101) | 1 | `scratch/259-macos-probe` | `148c07a170d7e5bad0ffae730e647a30f3ef7ecf` | success |
| 9 | [39520661712](https://github.com/Lychee-Technology/ltseq/actions/runs/39520661712) | 1 | `scratch/259-macos-probe` | `89616fae9d5687b82054bec7dc7669b6874a40d5` | success |

### Limitations of this collection

- `main` had one run of the current matrix (group 1), so its figures are
  one run's. The pull-request runs of #329's branch (group 3) are the rest
  of the current matrix's data. The earlier groups are a different matrix
  and are reported apart.
- The logs of the `cudf` runs returned HTTP 410 (expired), and some Release
  job logs HTTP 404, so their cache, compile and pytest figures are `n/a`.
- Two Release runs of group 6 are partial re-runs (attempts 2 and 3).
  They give no wall time, first feedback or runner minutes, so those of
  group 6 are three runs'; see the
  [correction above](#correction-release--pr-group-6-re-run-attempts).
- Rulesets and the rules that apply to `main` read as empty lists. Classic
  branch protection on `main` returned HTTP 404. GitHub returns 404 both
  for an unprotected branch and for a token without admin rights on the
  repository, so the collection cannot tell which applies here.

## Collecting the baseline

Export a token that can read the repository's Actions data as `GH_TOKEN`
(or `GITHUB_TOKEN`), for example the output of `gh auth token`, then:

```bash
python tools/ci_baseline.py collect \
    --repo Lychee-Technology/ltseq --runs 10 --junit --out ci-baseline/
python tools/ci_baseline.py report ci-baseline/ > ci-baseline/report.md
python tools/ci_baseline.py report ci-baseline/ --provenance > ci-baseline/provenance.md
```

`--out` must be a new or empty directory; `collect` refuses any other
before reading anything, so a second collection never mixes with an
earlier one. `meta.json` lists the runs collected (`run_ids`), and `report`
reads those and no others.

`collect` keeps, per workflow, the latest `--runs` completed runs of each
kind (push to `main`, pull request, push to a tag, push to another branch,
push of unknown ref type, manual, any other event), with their jobs and
steps, every job's log, the `pytest-*` JUnit artifacts (`--junit`), the
repository's Actions caches and cache usage, its rulesets, the rules that
apply to `main` and `main`'s branch protection. Each kind is read on a
query of its own (`event=push&branch=main`, `event=pull_request`, every
push for the other push kinds, `event=workflow_dispatch`, then every
run for other events),
each with its own `--max-scan` budget (default 300 runs), so a busy kind
cannot crowd out a quiet one. `scan.json` and the report's *Collection
coverage* table record per workflow and kind how many runs were kept, how
many of the kind were seen, how many the API holds, how many were read,
how many runs of other kinds each query read and why reading stopped; a
kind whose budget, or the API's 1000-run limit on a filtered list, ran out
before its history ended is marked truncated rather than reported as
having no more runs.

When GitHub refuses the cache list (`caches.json` then records the HTTP
status, as for the rules), the report's *Actions caches* section says the
inventory is unavailable and why, and the JSON report gives `entries` as
`null` with the reason in `unavailable`; only a list GitHub returned is
reported as the inventory, an empty one as empty. `collect` reads one page
of 100 caches, and the report says so when GitHub holds more.

A run record names a push's ref (`head_branch`) but not whether it is a
tag or a branch, and the repository's refs today do not say what a ref was
when a run started: a branch can be deleted and a tag of the same name
created later. So a push's kind comes only from what the run's own logs
state about the ref that triggered it, its event ref. Two things in a log
state it, and nothing else counts:

- the `ref=` and `sha=` of ci.yml's `ci-metrics:` line, the runner's own
  `GITHUB_REF` and `GITHUB_SHA` (runs from this change on);
- a fetch by an `actions/checkout` step whose inputs (the `with:` lines of
  its log) name no `ref`, in the run's own repository. By that action's
  contract such a step checks out the event's ref and commit, so whether
  it fetched `refs/tags/NAME` or `refs/remotes/origin/NAME` is the event
  ref's type.

A checkout given a `ref`, a checkout of another repository, or a `git
fetch` in any other step can fetch any ref, a branch named like the tag
that triggered the run included, so none of them is evidence, for or
against. The event ref is one ref for the whole run, so every statement of
it names the run's head (`head_branch` at `head_sha`) as the same type. A
push is `branch` (`main` when named like the default branch) or `tag`
only when at least one statement exists and all agree; a push whose logs
state nothing, or whose statements disagree or name another ref or
commit, is `push-unknown`, never a guess and never a majority. `collect`
reads that evidence for each push a query reads, before the run counts
against any kind's quota: it reads the log of every job that ran (it stops
early only at a conflict, which no further log can resolve) and records
the result in the run's file (`ref_evidence`, with the rule's version,
the jobs whose logs stated the event ref, and the logs it could not
read). `report` takes the kind from that record, so a run is sampled as
the kind it is reported as, and a kind is never filled by runs that the
report then moves elsewhere. Pushes with expired logs are counted in the
coverage (*Seen* of `push-unknown`), and the report says that the kinds
could not be sampled among them. `--no-logs` still reads and keeps the
logs read for a push's evidence. A collection made before this evidence
was recorded, or recorded under an earlier rule (which took any checkout
of the run's head as evidence), is classified again from all of its saved
logs; a `refs.json` an earlier collector wrote is ignored.

A run is measured by its latest attempt, the jobs `filter=latest` lists.
A first attempt starts at the run's `created_at`, a re-run at its
`run_started_at`. A re-run of only the failed jobs lists the others too,
carried over with their first `started_at` and `completed_at` and a
`created_at` of the re-run; `report` recognises a job that started before
it was created, or before its attempt began, as carried over. Such a
partial attempt has no wall time, first feedback or runner minutes, since
its jobs ran in different attempts with idle time between them, and its
provenance row says how many jobs were carried over. Each job keeps its
own execution and step times; a carried-over job has no queue time.

`report` lists, for each group, every run it holds: the run (linked), its
attempt, event, ref, where its ref type came from, its full head commit,
when it was created and how it ended. `--provenance` prints only that, with
the coverage and the rules, small enough to publish beside the figures.

`report` groups runs by workflow, kind and *matrix identity*: the sorted
full names of the run's jobs, e.g. `build-and-test (3.13) + build-and-test
(3.14) + macos (3.13) + macos (3.14) + memory-harness + platform-skips
(3.13) + platform-skips (3.14)`. GitHub names a matrix job after its job
id and all its matrix values unless the workflow sets `name:` (none of
`ci.yml`'s matrix jobs does), so a matrix that swaps one Python version for
another keeps its size but not its identity, and the two are not pooled.
A run holding two jobs of the same name (a `name:` that leaves out a matrix
value) cannot be split by the API; the report marks its group ambiguous.
Cancelled runs are counted but not timed. A figure the data does
not contain prints as `n/a`. The module docstring defines each figure; in
short:

| Figure | Definition |
| --- | --- |
| Queue | job `started_at` − job `created_at` |
| Execution | job `completed_at` − job `started_at` |
| Attempt start | run `created_at` for a first attempt, `run_started_at` for a re-run; a partial re-run gives no run-level figure |
| Wall | last job `completed_at` − attempt start |
| First useful feedback | first failed job's `completed_at` − attempt start; for a green run, the wall time |
| Runner minutes | per job, execution rounded up to the minute; summed per runner OS, no multiplier |
| Cache state | `exact` (primary key restored), `partial` (a restore key), `cold` (the cache step ran and restored nothing); from the `ci-metrics:` line also `unattempted` (the cache step was skipped, e.g. after a failed checkout) and `unknown` (the cache step failed or was cancelled), which are never counted as cold |
| Crates built | `Compiling` plus `Checking` lines per cargo step of the log |

The logs and artifacts expire after the repository's retention period (90
days by default), so the collected directory, not the report, is the
record; keep it with the issue the baseline serves. `tools/ci_baseline.py
junit FILE.xml` summarises a local JUnit report the same way (slowest node
IDs, time per file, skip and xfail reasons).

## Instrumentation added to `ci.yml`

Each addition is a flag or an extra step; no job, job name, trigger,
matrix entry or required check changed.

- `cargo clippy` and `cargo test` run with `--timings`, and the HTML
  reports are uploaded (`cargo-timings-linux`, `cargo-timings-macos`) and
  then deleted, so they are not saved into the cargo cache.
- Every pytest run writes a JUnit report and prints its slowest tests
  (`--durations`). The tutorial and memory-harness runs had no report
  before; they upload `pytest-tutorials-linux-py*` and `pytest-memory`.
  The report records each test's time and every skip and xfail reason with
  its node ID.
- The last step of each job that restores the cargo cache prints a
  `ci-metrics:` line with the cache state, from `actions/cache`'s own
  `cache-hit` output and the cache step's outcome (so a cache step skipped
  after an earlier failure reads `unattempted`, not `cold`), the size of `target/`, `~/.cargo/registry` and
  `~/.cargo/git`, and the ref and commit that triggered the run (`ref=`
  and `sha=`, the runner's `GITHUB_REF` and `GITHUB_SHA`), both to the
  log, where `report` reads it, and to the job summary.

`release.yml` is not instrumented: any change to it runs the whole release
matrix (8 wheel builds and 16 test jobs on four platforms) on the pull request that
makes it, and its jobs' step times are already in the API.

## Workflow inventory

As of commit `9c611d7`, the default-branch head this baseline starts from.
The `macos` and `platform-skips` jobs moved to `macos.yml` on 2026-12-26
(`docs/CI_CHANGE_AWARE.md`), which changes the matrix again.

`ci.yml` runs on every push to `main` and every pull request against it,
with no path filter and no `concurrency` group, so a push to a pull request
does not cancel the run it supersedes.

| Job | Runner | Matrix | Runs |
| --- | --- | --- | --- |
| `build-and-test` | `ubuntu-latest` | Python 3.13, 3.14 | 3.13 only: `cargo fmt --check`, clippy, Rust tests, clippy and Rust tests with `m0`. Both: `uv sync --group dev`, `maturin develop`, pyright twice, the Python suite, the tutorial Markdown check, the tutorial notebooks |
| `macos` | `macos-15` (arm64) | Python 3.13, 3.14 | 3.13 only: clippy, Rust tests. Both: `uv sync --no-install-project`, `maturin develop`, an import check, the Python suite |
| `platform-skips` | `ubuntu-latest` | Python 3.13, 3.14 | After `build-and-test` and `macos`: compares the two JUnit reports |
| `memory-harness` | `ubuntu-latest` | none | `uv sync`, `maturin develop`, the peak-memory harness |

`release.yml` runs on version tags, on pull requests that change the
packaging files it lists, and by hand: an sdist, then wheels on four
platforms (two kinds, `cp` and the non-gating `abi3`, except on a tag),
then each wheel's Quickstart and the Python suite on two Python versions,
then the TestPyPI and PyPI uploads on a tag.

What is not covered on every pull request: the release build (`--release`,
fat LTO) and the `manylinux` and Intel macOS wheels are built only when
`release.yml` runs; Rust clippy and tests run on Python 3.13 only, which is
sound because they do not depend on the Python version; the code under
`cfg(target_os = "macos")` is linted only by the macOS job.

Matrix history that the grouping by matrix identity has to separate: the 3.14 entry
was added in #254 (2026-11-07), the cargo cache key gained the runner
image and Python version in #401 (2026-11-17, every cache went cold), and
the macOS and `platform-skips` jobs were added in #329 (2026-11-30, the
start commit itself). So when this baseline was started, `main` had at
most one run of the current matrix, the one for the start commit: ten of
them accumulate only as more pull requests merge, and until then the
pull-request runs of #329's branch are most of the data for that matrix.

## Critical path

`platform-skips` needs both `build-and-test` and `macos`, so a green run
takes as long as the slower of the four suite jobs plus `platform-skips`;
`memory-harness` runs beside them. Within `build-and-test (3.13)` every step
is sequential, and the Rust steps sit before the Python suite, so a Python
failure is reported only after the whole Rust half has run.

The Linux job compiles the dependency graph in four separate forms, which
the cache has to hold and a cold run has to build:

1. `cargo clippy` checks every crate (metadata only).
2. `cargo test` builds every crate in the debug profile.
3. `uv sync --group dev` installs the project, which builds the extension
   through maturin's PEP 517 backend in the release profile, with fat LTO
   and one codegen unit (`[profile.release]`). The macOS job avoids this
   with `--no-install-project`, whose comment gives the reason; the Linux
   job does not.
4. `maturin develop` builds the extension again in the debug profile with
   `pyo3/extension-module`, a feature `cargo test` cannot use. Changing
   pyo3's features rebuilds pyo3 and every crate that depends on it: in the
   local run below, 34 crates, from `pyo3` through `arrow` to the
   DataFusion crates and `ltseq_core`.

Forms 1 and 2 are built in the 3.13 entry only. Forms 3 and 4 are built in
both entries, and each Python version keeps a cache of its own, so the 3.14
entry builds them against its own `target/`.

## Local measurement

One run of the Linux job's steps, in its order, on a cold `target/` and a
warm cargo registry, at commit `9c611d7` with this page's instrumentation
flags; the commands are in the table. Machine: 8 cores, 23 GiB of memory,
Linux, rustc 1.97.1, Python 3.13.18. GitHub's standard `ubuntu-latest` runner
has 4 vCPUs, so its times will differ; these figures are the
work each step does, not CI's timing. One run, so no percentiles.

| Step (command) | Time | Crates compiled / checked |
| --- | --- | --- |
| `uv sync --group dev` (release build of the extension; Python packages from a warm uv cache) | 772 s | not logged by uv |
| `cargo clippy --all-targets --timings -- -D warnings` | 57 s | 74 / 191 |
| `cargo test --timings` (262 tests pass in 7.5 s) | 112 s | 227 / 0 |
| `cargo clippy --features m0 …` and `cargo test --features m0 --lib m0::` | 50 s | 1 / 1 |
| `uv run maturin develop` | 90 s | 34 / 0 |
| `uv run pyright py-ltseq/ltseq`, then `py-ltseq/typecheck_tests` | 4 s, 1 s | |
| `uv run pytest py-ltseq/tests/ -rs --durations=0 --junitxml=…`, serially as CI runs it | stopped after 21 min at 15% of the tests | |
| the same with `pytest-xdist`, `-n 8`, without `test_is_in_literal_items.py` (see below) | 18.5 min (25,081 passed, 53 skipped) | |
| `pytest py-ltseq/tests/test_is_in_literal_items.py`, serially | 1 s (117 passed) | |
| `uv run pytest tutorials/ --junitxml=…` | 109 s (224 passed) | |

After these steps `target/` held 2.3 GB of debug and 0.48 GB of release
artifacts (2.8 GB in all), and the cargo registry 0.35 GB: roughly what
one Linux cache entry carries, per Python version.

In cargo's own timings, `cargo test`'s critical path is the dependency
chain into DataFusion: `datafusion-physical-plan` alone took 24 s and
`ltseq_core`'s test binary 33 s, and the build's wall time was 105 s
against 399 s of summed crate time, so it is bound by the chain, not by
cores. The clippy build spent 18 s and 17 s checking `ltseq_core` (test
and library targets), and 12 s running `zstd-sys`'s build script.

The serial suite was stopped after it had run 15% of the tests, by count,
in 21 min. Extrapolating by count gives over two hours, longer than the
session measuring it could wait, but the slow tests are concentrated in a
few files, so that is no estimate of the serial time. The parallel
run's JUnit report is the profile instead. Its per-test times were taken
with eight workers on eight cores, so each is inflated by contention, and
they sum to 113.6 min against 18.5 min of wall time:

- The time is concentrated: of 159 files, five hold 71% of the summed time
  and ten hold 89%. The largest are `test_declared_order.py` (27.0 min),
  `test_offset_slice.py` (20.7), `literal_grid/test_literal_grid.py` (13.5),
  `test_expression_depth.py` (12.3) and `literal_grid/test_kernel_parity.py`
  (6.7).
- One test bounds any parallel run:
  `test_expression_depth.py::test_operations_on_a_deep_plan_on_a_small_thread`
  took 501 s, 45% of the run's wall time on its own. The next are the
  `clean` and `nulls` cases of
  `literal_grid/test_kernel_parity.py::test_fast_count_matches_materialized_count`,
  187 s each.
- 53 tests skipped, for 8 reasons, and none xfailed. 36 of the skips are
  one layout case of `test_window_order_claims.py` ("this input layout reads
  x back as int64"); 6 are the macOS ACL tests; 4 need `duckdb`, which the
  `dev` group does not install; 2 need the `m0` feature; 2 are #239; and 3
  are window operations on empty or unsorted tables not implemented yet.
- `test_is_in_literal_items.py::test_a_literal_list_is_unchanged` has a
  parameter whose ID is an object's `repr`, with its memory address, so
  every process collects a different node ID for it. pytest-xdist refuses
  to run when its workers collect different IDs, which is why that file ran
  separately here; and a baseline that compares node IDs across runs sees
  that test as removed and a new one added each time.

AGENTS.md gives 34–38 min for a serial run and about 11 min with `-n 8`
(#218's run) on an eight-core machine; this run's 18.5 min on eight cores
suggests the suite has grown since, but one run on a shared machine does
not show by how much.

## Proposed targets

These are proposals for #433 to adopt or change, not measurements. Their
numbers are relative because the collected baseline holds one `main` run
and three pull-request runs of the current matrix (see
[Limitations of this collection](#limitations-of-this-collection)); each
becomes absolute once `collect` has run on ten runs of the current matrix.

- Pull-request first useful feedback, P50 and P95: halve both against the
  baseline.
- Pull-request wall time, P95: reduce by at least a third.
- Runner minutes per pull-request run, per OS: no increase, so that a
  faster wall time is not bought with more parallel jobs alone.
- Warm-cache runs: at least 90% of pull-request runs restore an exact or
  partial cargo cache.
- Coverage: the same test node IDs pass, and the same skip and xfail
  reasons stand, before and after each change (compare the JUnit reports);
  no platform, Python version, release gate or required check is dropped.

The local measurement suggests where to look first, to be confirmed or
refuted by the collected step times: the serial Python suite on each of
four entries, of which a few files and one 501 s test hold most of the
time; the release-profile build `uv sync` triggers on Linux; and the
pyo3-feature rebuild `maturin develop` triggers in every entry. Running
the suite in parallel needs the node ID above made deterministic first.

## Limitations

- This page repeats no GitHub figure but the corrected ones of group 6.
  They are in the two comments on #434 linked above, with the provenance,
  corrections and limitations listed under
  [Collected baseline](#collected-baseline-2026-12-01).
- The local run is one machine and one run, cold `target/`, warm registry,
  on a machine other work shared; the suite's per-test times are from a
  parallel run and inflated by contention.
- `runner minutes` applies no OS multiplier; GitHub's billing multipliers
  for macOS and the free allowance of public repositories are policy, not
  data, and the API's per-run billing endpoint is not read.
- The cache state comes from the `ci-metrics:` line only for runs after
  this change; before it, `report` reads the `actions/cache` messages in
  the log, which name a restored key but not why a save was skipped.
- A run re-attempted on GitHub is reported by its latest attempt only;
  earlier attempts are not read. A partial re-run adds its jobs' times but
  no run-level figure.
