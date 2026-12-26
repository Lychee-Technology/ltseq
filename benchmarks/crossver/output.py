"""The one place this harness writes its records: runs, diffs, baselines, build records and kept wheels.

What else it leaves in the store (datasets, sources, environments) can be made again.

``write_new`` publishes what has a name of its own and ``keep`` stores content
under a name made from its digest. Neither can replace a file: the kernel refuses
an existing name, whatever is there and whenever it appeared. ``keep`` accepts one
that holds the same bytes, and no other. ``replace_json`` is for the
files that are meant to change: a baseline's history, and the checkpoint of a run
under a name only that run uses. It keeps readers from
half a history, not writers from each other: who reads, decides and replaces does
all three while holding ``locked``.

Everything goes through a temporary file that is created exclusively under a
random name, so that nobody reads half a file and no temporary name is one that
can already hold something.
"""

from __future__ import annotations

import fcntl
import json
import os
import uuid
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any


class OutputExists(Exception):
    """A file to be written is already there. It was not touched."""


def to_json(value: Any) -> bytes:
    return (json.dumps(value, indent=1) + "\n").encode()


def require_new(paths: Iterable[Path]) -> None:
    """Refuse existing names early. ``write_new`` does not depend on it."""
    for path in paths:
        if os.path.lexists(path):  # A dangling link is a name in use too.
            raise OutputExists(f"{path} exists; a file is never overwritten")


@contextmanager
def temporary(directory: Path, data: bytes) -> Iterator[Path]:
    """A new file in ``directory`` that holds ``data``, gone afterwards unless it was renamed."""
    path = directory / f".{uuid.uuid4().hex}.partial"
    file = path.open("xb")
    try:
        with file:
            file.write(data)
        yield path
    finally:
        path.unlink(missing_ok=True)


def publish(path: Path, data: bytes, mode: int | None) -> os.stat_result:
    """Create ``path`` with ``data``, or fail if the name is in use; which file it now is."""
    with temporary(path.parent, data) as partial:
        if mode is not None:
            partial.chmod(mode)
        created = partial.stat()
        try:
            os.link(partial, path)  # Unlike a rename, this never replaces.
            return created
        except FileExistsError as error:
            raise OutputExists(f"{path} exists; a file is never overwritten") from error
        except OSError:
            pass  # A file system without hard links.
    try:
        file = path.open("xb")
    except FileExistsError as error:
        raise OutputExists(f"{path} exists; a file is never overwritten") from error
    with file:
        created = os.fstat(file.fileno())
        try:
            file.write(data)
            file.flush()
        except OSError:
            withdraw(path, created)
            raise
    if mode is not None:
        path.chmod(mode)
    return created


def withdraw(path: Path, created: os.stat_result) -> None:
    """Remove a file this process created, unless the name now belongs to another."""
    if os.path.lexists(path) and os.path.samestat(os.lstat(path), created):
        path.unlink()


def write_new(files: dict[Path, bytes], mode: int | None = None) -> None:
    """Create all of ``files``, or none of them if one of the names is in use."""
    require_new(files)
    published: list[tuple[Path, os.stat_result]] = []
    try:
        for path, data in files.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            published.append((path, publish(path, data, mode)))
    except BaseException:
        for path, created in published:
            withdraw(path, created)
        raise


def keep(path: Path, data: bytes) -> None:
    """Store ``data`` read-only under a name made from its digest, so that ``path`` holds it on return.

    A file already there stays. The name alone does not say that it holds
    ``data``: it may have been changed since, and is then refused.
    """
    try:
        write_new({path: data}, mode=0o444)
    except OutputExists as error:
        try:
            held = path.read_bytes()
        except OSError:  # A dangling link, for one.
            held = None
        if held != data:
            raise OutputExists(
                f"{path} exists but is not what its name says: it was changed and is not overwritten; "
                "move it away to store the original again"
            ) from error


@contextmanager
def locked(directory: Path) -> Iterator[None]:
    """Hold ``directory``, made if it is missing, against every other process and thread that asks for it.

    It waits for its turn. The lock is on an open file and not the presence of one,
    so the kernel lifts it when its holder ends, however that happens. ``.lock``
    stays empty and is never removed: a waiter would then hold a file that the
    next one to come does not see.
    """
    directory.mkdir(parents=True, exist_ok=True)
    # Writable because NFS gives an exclusive lock on nothing less.
    file = os.open(directory / ".lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o666)
    try:
        fcntl.flock(file, fcntl.LOCK_EX)
        yield
    finally:
        os.close(file)


def replace_json(path: Path, value: Any) -> None:
    """Replace a file that is meant to change, whole or not at all."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with temporary(path.parent, to_json(value)) as partial:
        partial.replace(path)
