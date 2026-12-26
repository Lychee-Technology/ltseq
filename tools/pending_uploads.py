"""Make a release upload resumable at TestPyPI and PyPI (#328).

An index never accepts a second file under a name it already holds. A
publish job that stopped after the index took some of the release's files
would otherwise fail on every re-run. This compares the tested artifacts
with what the index already holds for their version, through the index's
JSON API:

    python tools/pending_uploads.py prune INDEX DIST UPLOAD
    python tools/pending_uploads.py verify INDEX DIST

``prune`` copies to UPLOAD the files of DIST the index does not have yet,
and writes ``pending=true`` or ``pending=false`` to ``$GITHUB_OUTPUT``. It
fails when the index holds a file of that name with other contents, or a
file for that version that DIST does not have: the index then holds a
different release, and only a human can decide what to do about it.

``verify`` runs after the upload and fails unless the index holds every file
of DIST, byte-identical. The JSON API can lag behind an upload by a little,
so it retries for a while before it fails.

INDEX is the index's base URL, ``https://pypi.org`` or
``https://test.pypi.org``. Only the standard library is used.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

PROJECT = "seqframe"
VERIFY_ATTEMPTS = 10
VERIFY_DELAY_SECONDS = 30


def release_version(names: list[str]) -> str:
    """The one version every artifact's filename names."""
    versions = set()
    for name in names:
        m = re.fullmatch(rf"{PROJECT}-([^-]+)(?:\.tar\.gz|-.+\.whl)", name)
        if m is None:
            raise SystemExit(f"{name} is not an {PROJECT} sdist or wheel")
        versions.add(m.group(1))
    if len(versions) != 1:
        raise SystemExit(f"the artifacts name {len(versions)} versions: {sorted(versions)}")
    return versions.pop()


def local_digests(dist: Path) -> dict[str, str]:
    files = sorted(p for p in dist.iterdir() if p.is_file())
    if not files:
        raise SystemExit(f"{dist} holds no artifacts")
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in files}


def index_digests(index: str, version: str) -> dict[str, str]:
    """The files the index holds for ``version``, by name; none if it has no such release."""
    url = f"{index.rstrip('/')}/pypi/{PROJECT}/{version}/json"
    request = urllib.request.Request(url, headers={"Accept": "application/json", "Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            release = json.load(response)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return {}
        raise
    return {f["filename"]: f["digests"]["sha256"] for f in release.get("urls", [])}


def pending(local: dict[str, str], remote: dict[str, str]) -> list[str]:
    """The local files the index lacks; fails if it holds any file that differs."""
    conflicts = [n for n in sorted(local) if n in remote and remote[n] != local[n]]
    foreign = sorted(set(remote) - set(local))
    if conflicts or foreign:
        raise SystemExit(
            "the index's release differs from the tested artifacts: "
            f"other contents under {conflicts}, files not among them {foreign}"
        )
    return [n for n in sorted(local) if n not in remote]


def prune(index: str, dist: Path, upload: Path) -> int:
    local = local_digests(dist)
    remote = index_digests(index, release_version(list(local)))
    todo = pending(local, remote)
    upload.mkdir(parents=True, exist_ok=True)
    for name in sorted(local):
        if name in todo:
            shutil.copy2(dist / name, upload / name)
            print(f"to upload: {name}")
        else:
            print(f"already on the index, identical: {name}")
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as f:
            f.write(f"pending={'true' if todo else 'false'}\n")
    return 0


def verify(index: str, dist: Path) -> int:
    local = local_digests(dist)
    version = release_version(list(local))
    missing = sorted(local)
    for attempt in range(1, VERIFY_ATTEMPTS + 1):
        missing = pending(local, index_digests(index, version))
        if not missing:
            print(f"the index holds all {len(local)} files of {PROJECT} {version}, identical")
            return 0
        print(f"attempt {attempt}: the index does not list {missing} yet")
        if attempt < VERIFY_ATTEMPTS:
            time.sleep(VERIFY_DELAY_SECONDS)
    raise SystemExit(f"the index still lacks {missing}")


def main(argv: list[str]) -> int:
    match argv[1:]:
        case ["prune", index, dist, upload]:
            return prune(index, Path(dist), Path(upload))
        case ["verify", index, dist]:
            return verify(index, Path(dist))
    raise SystemExit(__doc__)


if __name__ == "__main__":
    sys.exit(main(sys.argv))
