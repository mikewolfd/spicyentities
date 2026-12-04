"""Write a tree of files after checking every destination, without following symlinks.

Ported from RefSpec's pre-split `refspec.spicyentities.definitions` (the private
`_write_tree` family). RefSpec's shared-keys branch keeps only a single-directory
variant behind `sync_definitions_to`; the catalog declarations span nested layer
directories, so the multi-directory writer lives here.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from errno import ELOOP, ENOTDIR
from pathlib import Path
from uuid import uuid4


@contextmanager
def _open_sync_directory(dest: Path, *, create: bool) -> Iterator[int | None]:
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    root, *parts = dest.parts
    fd = os.open(root, flags)
    try:
        for part in parts:
            try:
                try:
                    child = os.open(part, flags, dir_fd=fd)
                except FileNotFoundError:
                    if not create:
                        yield None
                        return
                    with suppress(FileExistsError):
                        os.mkdir(part, dir_fd=fd)
                    child = os.open(part, flags, dir_fd=fd)
            except OSError as exc:
                if exc.errno in {ELOOP, ENOTDIR}:
                    raise ValueError(f"Destination crosses a symlink or non-directory: {dest}") from exc
                raise
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _check_regular_destination(directory: int, path: Path) -> None:
    try:
        info = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"Destination is a symlink or non-regular file: {path}")


def _replace_file(directory: int, path: Path, body: bytes) -> None:
    _check_regular_destination(directory, path)
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    except FileNotFoundError:
        pass
    else:
        with os.fdopen(fd, "rb") as existing:
            if existing.read(len(body) + 1) == body:
                return
    temp = f".spicyentities-{uuid4().hex}.tmp"
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666, dir_fd=directory)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(body)
        os.replace(temp, path.name, src_dir_fd=directory, dst_dir_fd=directory)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temp, dir_fd=directory)


def write_tree(root: Path, outputs: Mapping[Path, bytes]) -> None:
    """Check the complete destination tree, then write only the files whose bytes differ."""
    if ".." in root.parts:
        raise ValueError(f"Destination must use a path without parent traversal: {root}")
    directories: dict[Path, dict[Path, bytes]] = {root: {}}
    for relative, body in outputs.items():
        if relative.is_absolute() or ".." in relative.parts or not relative.name:
            raise ValueError(f"Expected an output path relative to {root}: {relative}")
        path = root / relative
        directories.setdefault(path.parent, {})[path] = body

    for dest, entries in directories.items():
        with _open_sync_directory(dest, create=False) as directory:
            if directory is None:
                continue
            for path in entries:
                _check_regular_destination(directory, path)

    for dest, entries in directories.items():
        with _open_sync_directory(dest, create=True) as directory:
            assert directory is not None
            for path, body in entries.items():
                _replace_file(directory, path, body)
