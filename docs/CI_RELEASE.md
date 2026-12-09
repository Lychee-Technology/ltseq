# The release workflow's job graph and caching

Issue #443 (CI-10 of EPIC #433) asked for three things in `release.yml`:
per-platform build and test pipelines instead of one matrix barrier, an
evaluation of a cache for the manylinux container builds, and a review of
the OD-L3 abi3 evidence, all without changing what a release builds, tests
or publishes. This page records what changed, what was decided against,
and what is still unmeasured. It was written with the change, without
access to GitHub's run data.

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
  as before, on the same jobs.

`test_release_workflow.py` holds this graph and these properties;
`test_ci_rust_cache.py` and `test_ci_concurrency.py` now check the called
workflow for caches and `concurrency` keys as they check `release.yml`.
actionlint 1.7.12 reports nothing on either file, and does report a call
whose inputs do not match the called workflow's.

### Expected effect, not yet measured

The job count does not change: one sdist, eight wheel jobs and sixteen
test jobs on a pull request, four and eight on a tag. Runner minutes should
not change beyond noise. The critical path changes from the slowest wheel
job plus the slowest test job, each taken over all platforms, to the
slowest platform's own wheel job plus its tests. The Linux tests should
report about as soon as the Linux wheels are built, without waiting for
macOS wheels.

The macOS queue is not fixed by this. In group 6 the macOS test jobs
waited 31–89 min (P50) for a runner, and that wait comes from how many
macOS jobs GitHub runs at once for the repository, not from the job graph.
The last macOS platform to finish still sets the run's wall time.

### What is unverified

- **No run of the new graph has been observed.** The pull request that
  makes this change runs the Release workflow (it changes
  `release.yml`), without publishing; its result, its wall time and its
  first feedback are the "after" figures, to be collected with
  `tools/ci_baseline.py` and compared with group 6. A tag run has not been
  made and must not be made for this.
- **Check names change.** The jobs should now read `cp ubuntu-24.04 / wheels`
  and `cp ubuntu-24.04 / test (3.13)` instead of `wheels (cp, ubuntu-24.04,
  x86_64, 2_28)` and `test (cp, ubuntu-24.04, 3.13)`. No check is required
  (`docs/CI_CHANGE_AWARE.md`), so nothing gates on the old names, but a
  comparison with #434's baseline has to map one set onto the other.
- **The abi3 jobs' effect on the run's result.** GitHub documents that a
  job with `continue-on-error` does not fail its workflow. Whether a failed
  abi3 job inside a called workflow also leaves the calling job, and so
  the run, green has not been observed. If it does not, a failing abi3 job
  turns a pull-request run red where it was green before; a tag builds no
  abi3, so publishing is unaffected either way.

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
  (`docs/CI_BASELINE.md`), is one machine and does not split it.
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

The `kind` list is unchanged: a tag builds and publishes cp313 and cp314
wheels only, and every other run builds the abi3-py313 experiment beside
them, non-gating. The OD-L3 evidence on #328 was not available to this
change, so it was not reviewed here. Switching the release to abi3 still
needs every target's abi3 jobs to pass and the owner's explicit
acceptance, recorded on #328.

## Left for other issues

- The release test jobs run the suite serially. `ci.yml` runs it in
  pytest-xdist workers (#472), which was verified on Linux x86-64 and
  macOS arm64 but not on Linux arm64 or Intel macOS, the release
  workflow's other two platforms. Adopting it there changes the release
  gate's test run, so it is not part of this change.
- Cancelling superseded pull-request runs of the release workflow is a
  release decision `docs/CI_CONCURRENCY.md` leaves open; this change adds
  no `concurrency` key.
