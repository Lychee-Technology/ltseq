"""Prepared files of the independent dataset catalog, ``ltseq-benchmark-datasets``.

A suite pins a catalog commit and a manifest digest (``api.CatalogDataset``).
Everything else follows from those two and is checked in this order:

1. The manifest is read from the pinned commit, never from a working tree, and
   its canonical digest must be the pinned one, as must the digest the
   catalog's own snapshot index states.
2. A prepared file already in the cache is used only if its bytes have the
   digest the manifest states. Nothing else is needed, so this works offline.
3. Without one, the pinned commit's own tool downloads the released file or
   makes it from the upstream files, in the environment that commit locks (the
   bytes depend on the program that writes them), and the result is checked in
   the same way.
4. Upstream source files in the cache must have the manifest's digests too. They
   need not be there: a downloaded release leaves none, and then only the
   manifest vouches for them.

A mismatch stops the command before anything is measured. Nothing is repaired
or replaced. The cache has the layout of the catalog's manifest contract
(``docs/MANIFEST_CONTRACT.md`` there), so it can be shared with its command.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .api import CatalogDataset
from .subjects import PYTHON, InvalidInput, Store, run, sha256_file

MANIFEST_VERSION = 1


def canonical_digest(value: Any) -> str:
    """The catalog's digest of a JSON document: its content, not its formatting."""
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()


# --- The pinned commit --------------------------------------------------------


def pinned_repository(store: Store, dataset: CatalogDataset, clone: Path | None, offline: bool) -> Path:
    """A repository in the store that holds the pinned commit, fetched only if it is not there yet."""
    repository = store.root / "catalog.git"
    if not (repository / "HEAD").exists():
        run(["git", "init", "--quiet", "--bare", repository])
    git = ["git", "-C", repository]
    try:
        run([*git, "cat-file", "-e", f"{dataset.commit}^{{commit}}"])
    except InvalidInput:
        pass
    else:
        try:
            run([*git, "ls-tree", "-r", dataset.commit])
        except InvalidInput as error:
            raise InvalidInput(f"incomplete catalog tree; move {repository} away and fetch again") from error
        return repository
    if clone is None and offline:
        raise InvalidInput(
            f"{dataset.id}: the store lacks the catalog commit {dataset.commit}; name a clone with --catalog"
        )
    source = str(clone.expanduser().resolve()) if clone else dataset.repository
    try:
        # The reference keeps git from discarding a commit no branch of ours holds.
        run([*git, "fetch", "--quiet", "--no-tags", source, f"{dataset.commit}:refs/pinned/{dataset.commit}"])
    except InvalidInput as error:
        raise InvalidInput(f"{dataset.id}: {source} does not give the catalog commit {dataset.commit}: {error}") from error
    return repository


def read_manifest(repository: Path, dataset: CatalogDataset) -> dict[str, Any]:
    """The dataset's manifest at the pinned commit, refused unless every digest agrees."""

    where = f"{dataset.id}: {dataset.dataset} of the catalog's snapshot {dataset.snapshot}"

    def read(name: str) -> dict[str, Any]:
        path = f"manifests/snapshots/{dataset.snapshot}/{name}"
        try:
            text = run(["git", "-C", repository, "show", f"{dataset.commit}:{path}"])
        except InvalidInput as error:
            raise InvalidInput(f"{where} cannot be read: {error}") from error
        return json.loads(text)

    try:
        index = read("snapshot.json")
        entry = next((e for e in index["datasets"] if e["dataset_id"] == dataset.dataset), None)
        if entry is None:
            raise InvalidInput(f"{where} does not exist at {dataset.commit}")
        manifest = read(entry["manifest_file"])
        digest = canonical_digest(manifest)
        if not digest == entry["manifest_digest"] == dataset.manifest_digest:
            raise InvalidInput(
                f"{where} has the manifest digest {digest}, its index says {entry['manifest_digest']}, "
                f"and the suite pins {dataset.manifest_digest}"
            )
        if manifest["manifest_version"] != MANIFEST_VERSION:
            raise InvalidInput(f"{where} has manifest version {manifest['manifest_version']}, not {MANIFEST_VERSION}")
        if (manifest["snapshot_id"], manifest["dataset_id"]) != (dataset.snapshot, dataset.dataset):
            raise InvalidInput(f"{where} is described as {manifest['dataset_id']} of {manifest['snapshot_id']}")
        if dataset.variant not in manifest["profiles"].get(dataset.profile, {"variants": {}})["variants"]:
            raise InvalidInput(f"{where} has no profile {dataset.profile} with a variant {dataset.variant}")
    except (KeyError, TypeError, ValueError) as error:
        raise InvalidInput(f"{where} cannot be read: {type(error).__name__}: {error}") from error
    return manifest


# --- The files ----------------------------------------------------------------


def prepared_path(cache: Path, dataset: CatalogDataset, manifest: dict[str, Any]) -> Path:
    variant = manifest["profiles"][dataset.profile]["variants"][dataset.variant]
    version = Path(dataset.snapshot, dataset.dataset, dataset.manifest_digest[:16])
    return cache / "prepared" / version / dataset.profile / dataset.variant / variant["filename"]


def source_path(cache: Path, source: dict[str, Any]) -> Path:
    return cache / "raw" / source["sha256"][:2] / source["sha256"] / source["filename"]


def check_file(path: Path, sha256: str, what: str) -> None:
    if (found := sha256_file(path)) != sha256:
        raise InvalidInput(f"{what} in the cache has the digest {found}, but the pinned manifest states {sha256}: {path}")


def tool(store: Store, repository: Path, commit: str, offline: bool) -> tuple[Path, Path]:
    """The interpreter and the source tree of the pinned commit's preparation tool."""
    source = store.root / "src" / f"catalog-{commit}"
    if not source.exists():
        partial = source.with_name(source.name + ".partial")
        shutil.rmtree(partial, ignore_errors=True)
        partial.mkdir(parents=True)
        archive = partial.with_suffix(".tar")
        run(["git", "-C", repository, "archive", "--format=tar", "-o", archive, commit])
        run(["tar", "-xf", archive, "-C", partial])
        archive.unlink()
        partial.replace(source)
    root = store.root / "envs" / f"catalog-{commit[:16]}-py{PYTHON}"
    if not (root / "complete").exists() or not (root / "bin" / "python").is_file():
        shutil.rmtree(root, ignore_errors=True)
        sync = ["uv", "sync", "--frozen", "--no-dev", "--no-install-project", "--python", PYTHON, "--project", source]
        run([*sync, *(["--offline"] if offline else [])], env={**os.environ, "UV_PROJECT_ENVIRONMENT": str(root)})
        (root / "complete").touch()
    return root / "bin" / "python", source


def read_report(output: str) -> dict[str, Any]:
    """The JSON object that ends the tool's output, or an empty one.

    The tool of snapshot v0.1.0 lets DuckDB draw its progress bar on the same
    stream before the report, once a query takes a few seconds.
    """
    start = output.find("{")
    while start >= 0:
        try:
            return json.loads(output[start:])
        except ValueError:
            start = output.find("{", start + 1)
    return {}


def materialize(python: Path, source: Path, cache: Path, dataset: CatalogDataset, offline: bool) -> dict[str, Any]:
    """Have the catalog's tool download or prepare the profile; its report."""
    command = [python, "-m", "ltseq_datasets.cli", "materialize", dataset.dataset, "--json"]
    command += ["--snapshot", dataset.snapshot, "--profile", dataset.profile, "--catalog-root", source]
    command += ["--expected-manifest-digest", dataset.manifest_digest, "--cache-dir", cache]
    command += ["--offline"] if offline else []
    environment = {k: v for k, v in os.environ.items() if not k.startswith("PYTHON")}
    environment |= {"PYTHONPATH": str(source / "src"), "PYTHONSAFEPATH": "1", "PYTHONDONTWRITEBYTECODE": "1"}
    done = subprocess.run(
        command, capture_output=True, encoding="utf-8", errors="replace", check=False, env=environment
    )
    report = read_report(done.stdout)
    if not report:
        output = (done.stderr.strip() or done.stdout.strip())[-2000:]
        raise InvalidInput(f"{dataset.id}: the catalog's tool ended with {done.returncode} and no report: {output}")
    if done.returncode or report.get("status") != "ok":
        reason = report.get("message") or done.stderr.strip()[-2000:]
        raise InvalidInput(f"{dataset.id}: the catalog's tool refused: {report.get('reason_code')}: {reason}")
    return report


def describe(dataset: CatalogDataset, manifest: dict[str, Any]) -> dict[str, Any]:
    """What a run records of a catalog dataset, in the shape ``api.describe_generated`` gives."""
    profile = manifest["profiles"][dataset.profile]
    variant = profile["variants"][dataset.variant]
    return {
        "origin": "catalog",
        "catalog": {k: v for k, v in asdict(dataset).items() if k != "id"},
        "category": manifest["category"],
        "sources": [{k: s[k] for k in ("source_id", "revision", "size_bytes", "sha256")} for s in manifest["sources"]],
        "rows": variant["row_count"],
        "schema": [[c["name"], c["arrow_type"]] for c in manifest["schema"]],
        "ordering": variant["ordering"],
        "physical_layout": {
            **manifest["physical_layout"],
            "files": 1,
            "row_group_rows": profile["row_group_size"],
            # The manifest names the tools, not which of them wrote the file.
            "writer": ", ".join(f"{tool} {version}" for tool, version in sorted(manifest["tool_versions"].items())),
        },
        "sha256": variant["file_sha256"],
        "row_order_digest": variant["row_order_digest"],
    }


def prepare(
    store: Store, dataset: CatalogDataset, *, clone: Path | None, cache: Path, offline: bool
) -> tuple[Path, dict[str, Any], dict[str, Any]]:
    """The verified file, its description, and how it was obtained (never part of a measurement)."""
    started = time.perf_counter()
    cache = cache.expanduser().resolve()
    # The repository, the tool and what it writes to the cache are shared by all datasets.
    with store.making("catalog"):
        repository = pinned_repository(store, dataset, clone, offline)
        manifest = read_manifest(repository, dataset)
        description = describe(dataset, manifest)
        path = prepared_path(cache, dataset, manifest)

        def check_sources() -> list[str]:
            """Check the upstream files the cache holds, and name them."""
            held = [s for s in manifest["sources"] if source_path(cache, s).exists()]
            for source in held:
                check_file(source_path(cache, source), source["sha256"], f"{dataset.id}: the source {source['source_id']}")
            return [source["source_id"] for source in held]

        checked = check_sources()  # Before the tool reads them.
        replayed = path.exists()
        report: dict[str, Any] = {}
        if not replayed:
            python, source = tool(store, repository, dataset.commit, offline)
            report = materialize(python, source, cache, dataset, offline)
            checked = check_sources()
            if not path.exists():
                raise InvalidInput(f"{dataset.id}: the catalog's tool left no file at {path}")
    check_file(path, description["sha256"], f"{dataset.id}: the prepared file")
    return path, description, {
        "offline": offline,
        "from_prepared_cache": replayed,
        # How the tool got the file: "release_asset", "rebuilt_from_source" or "mixed".
        "obtained": report.get("materialization_mode"),
        # The upstream files whose bytes were checked here. For any other, the manifest's word is all there is.
        "sources_checked": checked,
        "tool_timing_s": report.get("timing_seconds"),
        "total_s": time.perf_counter() - started,
    }
