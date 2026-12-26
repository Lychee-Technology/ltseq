# The release workflow's job graph and caching

Since #476 the release builds one abi3 wheel per platform, so the `kind`
dimension, the `cp` wheels and the non-gating abi3 jobs described below as
#443 left them are gone; the abi3 section's end records that switch. Since
#481 it builds no Intel macOS (x86-64) wheel; the runs and figures below
that name `macos-15-intel` predate that. Since #473 the wheels are built
by the compiler `rust-toolchain.toml` pins: the sdist ships the file, and
`release-platform.yml` reads the channel from the sdist's copy and names it
to `maturin-action`, where it used to name `stable`. It is named rather
than left to the file so that the compiler of a published wheel does not
depend on how the action treats a `rust-toolchain.toml`, which was not
verified; the runs described below were built with stable. Since 2026-12-26
a pull request's run leaves macOS out, so only a tag or a manual run builds
and tests every platform (`docs/CI_CHANGE_AWARE.md`, "macOS runs outside the
gate"); the pull-request runs below predate that.

Issue #443 (CI-10 of EPIC #433) asked for three things in `release.yml`:
per-platform build and test pipelines instead of one matrix barrier, an
evaluation of a cache for the manylinux container builds, and a review of
the OD-L3 abi3 evidence, all without changing what a release builds, tests
or publishes. This page records what changed, what was decided against,
and what is still unverified. It was written with the change, without
access to GitHub's run data. The OD-L3 review was added after review round
1 of the pull request, from GitHub's public API (issue #328 and the Release
workflow's runs, read on 2026-12-09). The results of the new graph's runs
were added after review round 2, from the operator's record of them on #443
([comment](https://github.com/Lychee-Technology/ltseq/issues/443#issuecomment-7543169381)).

## The barrier

Before #443, `release.yml` had a `wheels` matrix (kind × four platforms)
and a `test` matrix (kind × four platforms × Python 3.13 and 3.14), and
`test` declared `needs: wheels`. A `needs` on a matrix job waits for every
entry of that matrix, so no test started until the slowest wheel job of
any platform had finished, and a failed `cp` wheel on one platform skipped
every platform's tests.

#434's collection shows what that cost. In the Release runs of group 6
(`docs/CI_BASELINE.md`, corrected figures, three first-attempt runs), the
wall time was 258 / 279 min (P50 / P95) and first useful feedback 124 /
152 min. The macOS wheel jobs waited up to 97 min (P95) for a runner, and
the Linux x86-64 `cp` wheel job 3 s (P50); the Linux tests, which need only Linux
wheels and Linux runners, still could not start until the macOS wheels
were built.

## What changed

The two matrices become one job, `platform`, that calls
`.github/workflows/release-platform.yml` once per kind and platform. The
called workflow holds the `wheels` job and the `test` job (3.13 and 3.14)
of one platform, and `test` needs only that platform's `wheels`. So each
platform's tests start when its own wheels are built, and a platform whose
build fails stops its own tests only. `publish-testpypi` needs `sdist` and
every call of `platform`, and `publish-pypi` still needs
`publish-testpypi`.

A reusable workflow, rather than one job per platform that builds and then
tests, keeps each test on a fresh runner that never held the toolchain or
the build tree, and keeps 3.13 and 3.14 in parallel. Writing the four
platforms out as separate jobs would have done the same with four copies
of every step.

What did not change, and how it was checked:

- **Steps.** The steps of the called `wheels` and `test` jobs are those of
  the old jobs with `matrix.*` replaced by `inputs.*`; this was compared
  parsed, step by step, against the workflow at the start commit. The sdist
  job and both publish jobs are unchanged apart from the publish job's
  `needs`.
- **Platforms and Python versions.** The same four runner images and
  targets, the same manylinux_2_28 containers, the same `-i python3.13 -i
  python3.14` (cp) and `abi3-py313` arguments, the same two test Pythons.
- **Tested artifacts.** The wheels are uploaded as `wheels-<kind>-<os>` in
  the same workflow run (a called workflow's artifacts belong to the
  caller's run). The tests and the publish jobs download them by that name;
  publishing still takes only `wheels-cp-*`, the files the tests installed.
- **Publishing.** The publish jobs, their environments and their
  `id-token: write` stay in `release.yml`, so the trusted-publisher claim
  still names `release.yml`. The called workflow has `contents: read` and
  no secrets, environment or OIDC permission.
- **The deployment target.** A called workflow does not inherit the
  caller's `env`, so `MACOSX_DEPLOYMENT_TARGET` moved into
  `release-platform.yml`.
- **Triggers.** A pull request that changes `release-platform.yml` runs the
  release workflow, as one that changes `release.yml` does.
- **The abi3 experiment.** A job that calls a workflow cannot take
  `continue-on-error`, so the called `wheels` and `test` jobs carry
  `continue-on-error: ${{ inputs.kind == 'abi3' }}`, the same expression
  as before, on the same jobs. One thing was added after the forced-failure
  run below: the abi3 tests start only when their wheels were uploaded.

`test_release_workflow.py` holds this graph and these properties;
`test_ci_rust_cache.py` and `test_ci_concurrency.py` now check the called
workflow for caches and `concurrency` keys as they check `release.yml`.
actionlint 1.7.12 reports nothing on either file, and does report a call
whose inputs do not match the called workflow's.

### Measured effect

The job count does not change: one sdist, eight wheel jobs and sixteen
test jobs on a pull request, four and eight on a tag. The critical path
changes from the slowest wheel job plus the slowest test job, each taken
over all platforms, to the slowest platform's own wheel job plus its tests.

Two pull-request runs of the new graph completed on 2026-12-09, both
`success` with all 25 build and test jobs passing: four platforms, both
kinds, Python 3.13 and 3.14. `publish-testpypi` and `publish-pypi` were
skipped by their `if:`, as on every non-tag run; no tag was made. The
operator compared them with the two old-graph runs of the same week, not
with group 6, whose late-November macOS queue was longer:

| Graph | Run | Head | Wall | First test result | All Linux tests done |
| --- | --- | --- | --- | --- | --- |
| new | [48224908459](https://github.com/Lychee-Technology/ltseq/actions/runs/48224908459) | `740a2722772f` | 158.2 min | 25.6 min | 47.9 min |
| new | [48225588980](https://github.com/Lychee-Technology/ltseq/actions/runs/48225588980) | `8d8d50d2912e` | 164.0 min | 28.6 min | 45.0 min |
| old | [48154968604](https://github.com/Lychee-Technology/ltseq/actions/runs/48154968604) | `8964c82da820` | 143.2 min | 97.9 min | 104.1 min |
| old | [48198568715](https://github.com/Lychee-Technology/ltseq/actions/runs/48198568715) | `137bfa25cb0c` | 149.9 min | 112.5 min | 118.2 min |

- **The barrier is gone.** The first test result arrives after 26–29 min
  instead of 98–113, and every Linux result after 45–48 min instead of
  104–118.
- **The wall time is not shorter.** It was 158–164 min against 143–150 for
  the old graph, because the last macOS tests still set it; the macOS
  queues in the new runs were 33–57 min. That wait comes from how many
  macOS jobs GitHub runs at once for the repository, not from the job
  graph. The new runs are faster than group 6's 258 min P50, but that
  difference is the queue's.
- **Runner minutes** (`tools/ci_baseline.py`, P50 of the two new runs
  against old run 48198568715): Linux 200 against 174, macOS 396 against
  426. They differ by 15% at most, in both directions, with the job count
  unchanged; two runs cannot tell that from noise.

`ci_baseline.py`'s "first useful feedback" equals the wall time for these
runs, because none failed, so the "first test result" column is computed
from the jobs' completion times instead. Two runs per graph, on different
heads and different days' queues, measure the shape of the change, not its
P95. The raw collection is in the operator's state directory and is not
committed.

### What the runs showed, and what they did not

- **Every push to the pull request starts a Release run.** `pull_request`
  path filters match the pull request's whole diff against its base, not
  the last push, so once a pull request changes a listed file, each later
  commit starts a run, one that changes only this page included. Run
  48225588980 is one: its head changed only this page.
- **Check names change,** for example from `wheels (cp, ubuntu-24.04,
  x86_64, 2_28)` and `test (cp, ubuntu-24.04, 3.13)` to `cp ubuntu-24.04 /
  wheels` and `cp ubuntu-24.04 / test (3.13)`. No check was required
  then, and the one required since, `ci-gate`, belongs to `ci.yml`
  (`docs/CI_CHANGE_AWARE.md`), so nothing gates on the old names, but a
  comparison with #434's baseline has to map one set onto the other.
- **A failing abi3 job does not fail the run.** A throwaway manual run,
  [48231891578](https://github.com/Lychee-Technology/ltseq/actions/runs/48231891578)
  (`087f44bca6f5`, a branch since deleted), ran these workflows on the two
  Linux platforms only, with the suite cut to `test_core_api.py`, and with
  `exit 1` forced into `abi3 ubuntu-24.04 / test (3.13)` and `abi3
  ubuntu-24.04-arm / wheels`. It concluded `success`, each failed abi3 job
  showed as failed, and every `cp` job passed. So `continue-on-error`
  inside the called workflow keeps the run green, as on the old graph,
  where in run
  [46379139300](https://github.com/Lychee-Technology/ltseq/actions/runs/46379139300)
  (attempt 2) `test (abi3, macos-15, 3.14)` failed and the run concluded
  `success`. Those failures were forced; a real failure in a full run's
  suite has not been seen on the new graph.
- **A failed abi3 wheel job did not skip its tests.** In the same run both
  `abi3 ubuntu-24.04-arm / test` jobs started and failed at
  `actions/download-artifact`, because `continue-on-error` makes the failed
  `wheels` job count as succeeded for `needs`; a guard on
  `needs.wheels.result` would read `success` too. A broken abi3 build thus
  showed as three failures, two of them misleading. The `wheels` job now
  sets an output, `built`, from its last step, after the upload, and the
  abi3 tests run only when it is `true`. The `cp` tests keep the default
  condition: a guard that could skip them would let the publish jobs go
  ahead on untested wheels, because a skipped job does not fail its
  caller. `test_release_workflow.py` evaluates the guard for a failure at
  each step of the `wheels` job under GitHub's documented rules.
  The guard's failure path has not run on GitHub; that takes another
  forced-failure run like 48231891578. The pull request's next Release run
  shows only its passing path, the abi3 tests starting after an upload.
- **The publish gate was not exercised.** The publish jobs need `sdist`
  and every `platform` call, which `test_release_workflow.py` and
  actionlint check in the files. No run tested it: a non-tag run skips both
  publish jobs through their `if:`, and a tag run must not be made for
  this. That a failed `cp` job fails its `platform` call, and so skips
  publishing, is GitHub's documented behaviour for called workflows; no
  run here had a failing `cp` job.

## Caching the manylinux builds: evaluated, not adopted

The release workflow builds without a cache, and #443 leaves it so. Nothing
was prototyped or timed; this is a reasoned decision, open to a measured
proposal.

- **Provenance.** `release.yml` builds a published wheel from a clean tree
  (#328), and `test_ci_rust_cache.py` holds that. A tag run restores cache
  entries of its own ref and of `main`. A manual run of the workflow on
  `main` would save into `main`'s scope, so a tag's published wheels could
  link objects compiled by an earlier run that no one reviewed as a
  release. Keeping the cache to pull-request and manual runs would avoid
  that, but then the dry run would no longer build the way a tag builds,
  which is what the dry run is for.
- **What it could save is bounded.** The release profile uses fat LTO and
  one codegen unit (`[profile.release]`), so the final link optimizes the
  whole crate graph again on every build, and that step cannot be cached.
  A cache could skip only the dependencies' front-end compilation.
  `sccache` cannot cache the extension itself, a `cdylib`
  (`docs/CI_RUST_CACHE.md`). How the build time splits between those
  parts on GitHub's runners is not known; the one local figure, 772 s for
  the `uv sync` that built the extension in the release profile
  (`docs/CI_BASELINE.md`), is one machine and does not split it. #444
  later measured the profile itself on one 8-CPU machine
  (`benchmarks/release_profiles/REPORT.md`): a rebuild that recompiles
  only `ltseq_core` took 574 s on one thread, against 761–815 s for a
  cold build, so cached dependencies would have saved at most about a
  quarter of a build there.
- **The container makes it harder.** The Linux wheels build inside the
  manylinux container that `maturin-action` starts. A cache has to restore
  into paths that container sees and be keyed by the image as well as the
  lockfile. `maturin-action` pulls the image by a floating tag, so the key
  would have to name the image's digest. How `maturin-action` maps cargo's
  home into the container was not checked.
- **It is not where the time goes.** The macOS runner queue dominated
  group 6's wall time, and a cache shortens neither the queue nor the
  macOS builds, which run outside the container.

Caching the container image itself (saving and loading it through the
Actions cache instead of pulling it from quay.io) was not considered worth
measuring: the Linux wheel jobs are not on the critical path, and a cached
image would let a tag build in an image older than the one the tag names.

## The abi3 experiment (OD-L3)

#476 switched the release to abi3: each platform builds one `abi3-py313`
wheel, every run builds and tests exactly what a tag publishes, and no
release job is non-gating any more. The section below is #443's review of
the experiment as it stood before that switch, kept as the record the
decision rests on; "the switch (#476)" at its end has what was added.

This section records the OD-L3 evidence: the runs, their attempts, which
jobs passed, whether the heartbeat tests ran, and what the evidence cannot
show. It does not judge whether OD-L3's criterion is met. That judgment,
and the switch itself, belong to #476 (PR #479) and the owner
([owner decision on #443, 2026-12-09](https://github.com/Lychee-Technology/ltseq/issues/443#issuecomment-7544307641)).

**The criterion.** #328 (owner decision OD-L3, 2026-10-21) allows one
abi3 wheel per target only if, on every target, the `abi3-py313` wheel
builds, installs into clean 3.13 and 3.14 environments, imports, and
passes the full suite and the Quickstart, with the result and the CI links
recorded on #328. Otherwise the release ships cp313 and cp314 wheels per
target and says nothing about abi3.

**The recorded result.** The one result recorded on #328
([comment of 2026-11-30](https://github.com/Lychee-Technology/ltseq/issues/328#issuecomment-7270810305))
is run
[46351668780](https://github.com/Lychee-Technology/ltseq/actions/runs/46351668780)
at `62ce6b1f3c2f`: "not verified", and the release stays per-version. The
abi3 wheels built on all four targets, and the install and the Quickstart
passed in all eight abi3 test jobs, but the suite failed in five of eight:

- `test_expression_depth` on Linux arm64 (3.13 and 3.14): the runner
  rejects a 64 KiB `threading.stack_size`. It failed for `cp` too; a
  test-environment problem, fixed by #328's round-2 commit `6892622`.
- `test_group_ordered_and_cum_sum_across_batches` on macOS arm64 (both
  versions): a wrong group count, also failing for `cp`; a real bug in
  `group_ordered()` with tied sort keys, fixed by the same commit.
- The `test_gil_release` timing floors (`test_delete_row_releases_gil`,
  `test_is_subset_releases_gil`): 28–29 ms against a 30 ms floor, in four
  abi3 jobs and no `cp` job. One run per kind, so not evidence that abi3
  is slower, but #328 says it has to be checked before abi3 can be chosen.

**Pull-request runs since then.** The Release workflow's pull-request runs
after that one, read from GitHub's jobs API. A run's jobs are read from its
latest attempt. A re-run of failed jobs carries the jobs that passed
earlier into the new attempt, so a job counted as passed may have passed
only on a re-run, and an earlier attempt's failures do not show. The job
logs need a token and were not read for this page, so the failing tests
are not named from them, only the failing step, `Run tests`; the operator
read the logs of run 46544448413 (below). The last column is read from
each run's head commit, not from the run: whether its
`test_gil_release.py` carries the `pytest.mark.skip` that commit
`5153023` (2026-12-04 06:20 UTC, #460) put on all 18 heartbeat tests, the
file's timing tests, leaving one of its 19 tests to run.

Each run has twelve abi3 jobs: four wheel builds, one per platform, and
eight test jobs, one per platform and Python version. Only the test jobs
run the suite, so only they can run the heartbeat tests. The third
column counts all twelve; every failed job the table names is a test job.

| Run | Head | abi3 jobs passed | Failed jobs | Heartbeat tests |
| --- | --- | --- | --- | --- |
| 46379139300 (attempt 2) | `6892622e596b` | 11 / 12 | abi3 macos-15 3.14 | ran |
| 46540892922 | `95c02d639d9d` | 10 / 12 | abi3 macos-15 3.13, 3.14; cp macos-15 3.13; cp ubuntu-24.04-arm 3.13 | ran |
| 46544080111 | `5153269e21de` | 9 / 12 | abi3 macos-15 3.13, ubuntu-24.04 3.13, ubuntu-24.04-arm 3.14; cp macos-15 3.13, ubuntu-24.04-arm 3.13, 3.14 | ran |
| 46544448413 (attempt 3) | `f28d1f3ea7b2` | 12 / 12; 3 of the 8 test jobs only on a re-run | cp macos-15 3.13 | ran |
| 47238022522 | `a7f7abae1b9a` | 9 / 12 | abi3 ubuntu-24.04-arm 3.13, 3.14, macos-15 3.14; cp macos-15 3.14, ubuntu-24.04-arm 3.14 | ran |
| 47238744563 | `dfecd8787a19` | 9 / 12 | abi3 ubuntu-24.04-arm 3.13, 3.14, macos-15 3.13; cp ubuntu-24.04-arm 3.13 | ran |
| 47252867564 | `7e2b3b3b06ec` | 11 / 12 | abi3 macos-15 3.14; cp macos-15 3.13, 3.14 | ran |
| 47264501522 | `9a894c8ac856` | 9 / 12 | abi3 macos-15 3.13, 3.14, ubuntu-24.04-arm 3.13; cp macos-15 3.13, ubuntu-24.04-arm 3.13, 3.14 | ran |
| 47280543618 | `5153023f4450` | 12 / 12 | none | skipped |
| 47990145166 | `e0a2b10941e6` | 12 / 12 | none | skipped |
| 47999768935 | `864de82fc23e` | 12 / 12 | none | skipped |
| 48006144888 | `b9eaa0747afc` | 12 / 12 | none | skipped |
| 48154968604 | `8964c82da820` | 12 / 12 | none | skipped |
| 48198568715 | `137bfa25cb0c` | 12 / 12 | none | skipped |
| 48224908459 (new graph) | `740a2722772f` | 12 / 12 | none | skipped |
| 48225588980 (new graph) | `8d8d50d2912e` | 12 / 12 | none | skipped |

Run 48139293882 (`f1cc78d38c2e`) was cancelled during its macOS arm64
wheel builds and is left out. The heartbeat skip is the only unconditional
skip in any listed head's suite: `git grep -nE 'mark\.skip\(|mark\.xfail\('
<head> -- py-ltseq/tests` finds nothing else that runs (the `xfail` in
`test_pytest_shard.py` is in a sample suite that test writes out). The
other skips are `skipif` and `importorskip`, which depend on the platform
or on installed packages, not on the kind of wheel.

**Run 46544448413, from its job logs.** The operator read this run's job
logs
([comment on #443](https://github.com/Lychee-Technology/ltseq/issues/443#issuecomment-7544307641)).
It has three attempts, and attempts 2 and 3 re-ran only failed jobs.
The counts are of `test_gil_release.py`'s 19 tests, the 18 heartbeat
tests and one other, in each abi3 test job. The comment says three of
"the twelve" passed only on a re-run; its table, below, lists the eight
test jobs, and the twelve include the four wheel builds:

| abi3 test job | Attempt 1 | Re-run (attempt 2) |
| --- | --- | --- |
| ubuntu-24.04 3.13, 3.14 | 19/19 passed | — |
| macos-15-intel 3.13, 3.14 | 19/19 passed | — |
| macos-15 3.13 | 19/19 passed | — |
| macos-15 3.14 | 17/19; failed `test_delete_row_releases_gil`, `test_insert_row_releases_gil` | 19/19 passed |
| ubuntu-24.04-arm 3.13 | 18/19; failed `test_is_subset_releases_gil` | 19/19 passed |
| ubuntu-24.04-arm 3.14 | 18/19; failed `test_is_subset_releases_gil` | 19/19 passed |

So all eight abi3 test jobs of this run passed the full suite, the
heartbeat tests included, in some attempt: five in the first attempt,
three only on a re-run. The four abi3 wheel builds passed in the first
attempt: each platform's first-attempt test jobs installed the wheels
that the build's last step uploads. The run's "12 / 12" above counts
those four builds with the eight test jobs; the builds do not run the
suite. `test (cp, macos-15, 3.13)` failed in all three attempts. The
operator names the failures as the timing floors that #460 describes, in
both kinds.

**What the evidence shows, and what it cannot.**

- A passing heartbeat test is positive evidence that the call released
  the GIL: another thread ticked at least `MIN_TICKS` (5) times during a
  call of at least `MIN_ELAPSED_S` (30 ms). A failing one is not evidence
  that the GIL was held; a call shorter than the floor fails without
  saying anything about the GIL, as the #328 run's abi3 jobs did at
  28–29 ms. In run 46544448413 the abi3 wheels passed every heartbeat
  test on all four targets and both Python versions, in all eight abi3
  test jobs, three of the eight only on a re-run after a heartbeat
  failure.
- Both kinds failed the floors in that run: three abi3 jobs in the first
  attempt, then passing on a re-run, and one `cp` job in all three
  attempts. One run cannot tell whether abi3 fails the floors more often
  than `cp`, and no timing of the abi3 jobs against the `cp` ones was
  compared.
- In every other listed run whose head runs the heartbeat tests, at least
  one test job, abi3 or `cp`, failed in the latest attempt. Their logs
  were not read for this page, so it cannot tell an abi3 regression from a
  flaky test both kinds share in them. The operator's reading of the logs,
  recorded on #328
  ([comment](https://github.com/Lychee-Technology/ltseq/issues/328#issuecomment-7542447171)),
  names a heartbeat test as every failure since 2026-11-30, with `cp`
  failing as often as abi3; the job results agree with it.
- The eight runs whose heads skip the heartbeat tests all passed. They
  show that the abi3 wheels build, install into clean 3.13 and 3.14
  environments, import, and pass the Quickstart and the rest of the suite
  on all four targets. They show nothing about the heartbeat tests.
- The skip is read from the head commit a run tested; a run made with a
  modified test step would not show in it. Every run listed is a
  pull-request run of some branch, not of `main`.

**Decided elsewhere.** Whether any of these runs meets OD-L3's criterion,
and whether a pass on a re-run counts toward it, is for #476 and the
owner. Whatever that judgment, the criterion asks for the result and its
CI links to be recorded on #328, and switching needs a decision on the
free-threaded builds (3.13t, 3.14t), which an abi3 wheel cannot serve, and
the owner's explicit acceptance, which has not been given.

**Decision for this change.** The release keeps cp313 and cp314 wheels,
because abi3 has not been accepted. Switching to abi3 is #476, a separate
change to the `kind` list and to what a tag publishes.

**The switch (#476).** What #476 added to the record above:

- **The run.** Manual Release run
  [48252051265](https://github.com/Lychee-Technology/ltseq/actions/runs/48252051265)
  at `a0dcce4`, #476's first commit plus #478's fix, built one `cp313-abi3`
  wheel per target and passed all 12 test jobs: four targets on 3.13, 3.14
  and 3.15. On 3.15, 25,568 tests passed on Linux and 25,562 on macOS,
  with the 18 heartbeat tests deselected. The result and its links are
  recorded on #328
  ([comment](https://github.com/Lychee-Technology/ltseq/issues/328#issuecomment-7560116334)),
  as OD-L3 asks.

- **GIL release.** The heartbeat tests stay skipped until #460 lands a
  deterministic check. The owner decided (2026-12-09) that the switch does
  not wait for it: #460 goes ahead, and its check runs on the abi3 wheels
  once it lands. Until then the evidence is run 46544448413, in which every
  abi3 test job passed all 19 heartbeat tests in some attempt, three of
  twelve only on a re-run after a timing floor that `cp` missed too
  ([record on #443](https://github.com/Lychee-Technology/ltseq/issues/443#issuecomment-7544307641)).
- **Performance.** The release wheels of run 48224908459 were compared on
  Linux x86-64 (8 CPUs), cp313/cp314 against cp313-abi3, CPython 3.13.18
  and 3.14.10, 15 interleaved rounds. abi3/cp ratios of medians:

  | Workload | 3.13 | 3.14 |
  | --- | --- | --- |
  | Python↔Rust boundary micro-benchmark, geometric mean of 7 cases | 1.012 (0.999–1.022) | 0.992 (0.982–1.014) |
  | `bench_core.py`, geometric mean of 47 cases | 1.010 | 1.011 |

  An A/A split of each configuration's rounds varied by 0.84–1.21 per
  `bench_core.py` case, so no difference is detectable: below about 2% at
  the boundary, below the machine's noise for whole operations
  ([#476 comment](https://github.com/Lychee-Technology/ltseq/issues/476#issuecomment-7543221123)).
  macOS and arm64 were not measured.
- **Python 3.15.** The abi3 wheel installs on every later CPython, so the
  test matrix adds 3.15, the newest version with pyarrow and test
  dependency wheels. Locally, before #478, the abi3 wheel on 3.15.2 failed
  158 tests, all of the unrewritable `is None` check, which missed 3.15's
  `LOAD_COMMON_CONSTANT` (#477); the same wheel and the same dependency
  versions passed the whole suite on 3.14.10. A 3.15 user building from
  the sdist had the same bug. `ci.yml` does not test 3.15 yet (#480).
- **Free-threaded builds.** 3.13t and 3.14t cannot load an abi3 wheel. The
  cp wheels did not serve them either (they are `cp313`/`cp314`, not
  `cp313t`/`cp314t`), so they build from the sdist as before.
- **Owner acceptance.** OD-L3 makes the switch the owner's decision; #476
  merges only with it.

## Left for other issues

- The release test jobs run the suite serially. `ci.yml` runs it in
  pytest-xdist workers (#472), which was verified on Linux x86-64 and
  macOS arm64 but not on Linux arm64, the release workflow's other
  platform (Intel macOS, which it was not verified on either, was dropped
  in #481). Adopting it there changes the release
  gate's test run, so it is not part of this change.
- Cancelling superseded pull-request runs of the release workflow is a
  release decision `docs/CI_CONCURRENCY.md` leaves open; this change adds
  no `concurrency` key.
