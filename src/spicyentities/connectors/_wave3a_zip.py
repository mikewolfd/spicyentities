"""Bounded safe-ZIP / XLSX / XLSB reading helpers shared by Wave 3A connectors.

Enforces fail-closed protection against:
- Corrupt/truncated/unsupported ZIP archives (``zipfile.BadZipFile`` / ``zlib.error`` -> ``ValueError``).
- Path traversal (``..`` segments), absolute paths (leading ``/``), backslash separators (``\\``),
  Windows drive prefixes, NUL bytes, and ZIP symlink entries across ALL ``zf.infolist()`` members.
- Zip bombs (both declared header sizes AND actual streamed decompressed byte counts, enforcing
  per-member and cumulative archive-wide budgets — never calling unbounded ``zf.read()``).
"""

from __future__ import annotations

import io
import zipfile
import zlib
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

DEFAULT_MAX_ZIP_ENTRIES: int = 10_000
DEFAULT_MAX_STREAM_MEMBER_BYTES: int = 2 * 1024 * 1024 * 1024  # 2 GiB (e.g. SAM V2 .dat)
DEFAULT_MAX_TOTAL_BYTES: int = 4 * 1024 * 1024 * 1024  # 4 GiB total archive budget
DEFAULT_MAX_MEMORY_MEMBER_BYTES: int = 64 * 1024 * 1024  # 64 MiB per in-memory member
DEFAULT_MAX_XLSB_TOTAL_BYTES: int = 256 * 1024 * 1024  # 256 MiB total for .xlsb
DEFAULT_MAX_XLSX_TOTAL_BYTES: int = 256 * 1024 * 1024  # 256 MiB total for .xlsx
DEFAULT_MAX_ZENODO_MEMBER_BYTES: int = 256 * 1024 * 1024  # 256 MiB per Zenodo member
DEFAULT_MAX_ZENODO_TOTAL_BYTES: int = 512 * 1024 * 1024  # 512 MiB total Zenodo archive

_CHUNK_SIZE: int = 65_536
_ZIP_SYMLINK_MODE: int = 0o120000
_ZIP_FILE_TYPE_MASK: int = 0o170000


def validate_zip_member_name(member_name: str, *, archive_name: str = "") -> None:
    """Refuse unsafe ZIP member paths (traversal, absolute paths, backslashes, NULs, drive prefixes)."""
    ctx = f" in {archive_name!r}" if archive_name else ""
    if not member_name or "\x00" in member_name:
        raise ValueError(f"ZIP archive contains empty or NUL member path{ctx}: {member_name!r}")
    if "\\" in member_name:
        raise ValueError(f"ZIP archive contains backslash in member path{ctx}: {member_name!r}")
    if member_name.startswith("/"):
        raise ValueError(f"ZIP archive contains absolute member path{ctx}: {member_name!r}")
    parts = member_name.split("/")
    if ".." in parts:
        raise ValueError(f"ZIP archive contains path traversal member{ctx}: {member_name!r}")
    if parts and ":" in parts[0]:
        raise ValueError(f"ZIP archive contains drive-prefixed member path{ctx}: {member_name!r}")


def validate_zip_info(
    info: zipfile.ZipInfo,
    *,
    archive_name: str,
    max_member_bytes: int,
) -> None:
    """Validate one ``ZipInfo`` entry for path safety, symlink refusal, and declared size cap."""
    validate_zip_member_name(info.filename, archive_name=archive_name)
    mode = (info.external_attr >> 16) & _ZIP_FILE_TYPE_MASK
    if mode == _ZIP_SYMLINK_MODE:
        raise ValueError(
            f"ZIP archive {archive_name!r} refuses symlink member: {info.filename!r}"
        )
    if info.file_size < 0 or info.file_size > max_member_bytes:
        raise ValueError(
            f"ZIP member {info.filename!r} in {archive_name!r} exceeds per-member byte limit "
            f"({info.file_size} > {max_member_bytes})"
        )


@contextmanager
def open_safe_zip(
    path: Path,
    *,
    max_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
    max_member_bytes: int = DEFAULT_MAX_STREAM_MEMBER_BYTES,
    max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES,
) -> Iterator[zipfile.ZipFile]:
    """Open a ZIP archive and validate ALL ``infolist()`` entries fail-closed before reading."""
    try:
        zf = zipfile.ZipFile(path, "r")
    except (zipfile.BadZipFile, zlib.error, EOFError, RuntimeError) as exc:
        raise ValueError(f"Corrupt or invalid ZIP archive {path.name!r}: {exc}") from exc

    try:
        infos = zf.infolist()
        if len(infos) > max_entries:
            raise ValueError(
                f"ZIP archive {path.name!r} exceeds max entry count ({len(infos)} > {max_entries})"
            )
        total_declared = 0
        for info in infos:
            validate_zip_info(info, archive_name=path.name, max_member_bytes=max_member_bytes)
            total_declared += info.file_size
            if total_declared > max_total_bytes:
                raise ValueError(
                    f"ZIP archive {path.name!r} exceeds total uncompressed byte limit "
                    f"({total_declared} > {max_total_bytes})"
                )
        yield zf
    finally:
        zf.close()


class _BoundedZipRawStream(io.RawIOBase):
    """Streaming ``RawIOBase`` wrapper enforcing actual decompressed per-member and total byte caps."""

    def __init__(
        self,
        inner: io.BufferedIOBase,
        *,
        member_name: str,
        max_bytes: int,
        total_budget: list[int] | None = None,
    ) -> None:
        self._inner = inner
        self._member_name = member_name
        self._max_bytes = max_bytes
        self._member_read = 0
        self._total_budget = total_budget

    def readable(self) -> bool:
        return True

    def readinto(self, b: bytearray | memoryview) -> int:  # type: ignore[override]
        mv = memoryview(b).cast("B")
        want = len(mv)
        if want == 0:
            return 0
        remaining_member = self._max_bytes - self._member_read
        remaining_total = (
            self._total_budget[0] if self._total_budget is not None else remaining_member
        )
        # Read at most min(want, min_remaining + 1) so an extra byte triggers fail-closed overflow immediately.
        limit_now = min(remaining_member, remaining_total)
        to_read = min(want, max(limit_now + 1, 1))
        try:
            chunk = self._inner.read(to_read)
        except (zipfile.BadZipFile, zlib.error, EOFError, RuntimeError) as exc:
            raise ValueError(
                f"Corrupt compressed stream in ZIP member {self._member_name!r}: {exc}"
            ) from exc
        if not chunk:
            return 0
        got = len(chunk)
        self._member_read += got
        if self._member_read > self._max_bytes:
            raise ValueError(
                f"ZIP member {self._member_name!r} exceeded actual uncompressed byte limit "
                f"({self._member_read} > {self._max_bytes})"
            )
        if self._total_budget is not None:
            self._total_budget[0] -= got
            if self._total_budget[0] < 0:
                raise ValueError(
                    f"ZIP archive exceeded cumulative uncompressed byte limit while reading {self._member_name!r}"
                )
        mv[:got] = chunk
        return got

    def close(self) -> None:
        try:
            self._inner.close()
        finally:
            super().close()


@contextmanager
def open_bounded_zip_member(
    zf: zipfile.ZipFile,
    member_name: str,
    *,
    max_bytes: int = DEFAULT_MAX_STREAM_MEMBER_BYTES,
    total_budget: list[int] | None = None,
) -> Iterator[io.BufferedReader]:
    """Open a ZIP member as a bounded byte-counted ``BufferedReader`` (safe for ``TextIOWrapper``)."""
    validate_zip_member_name(member_name)
    try:
        raw_fh = zf.open(member_name, "r")
    except (KeyError, zipfile.BadZipFile, zlib.error, EOFError, RuntimeError) as exc:
        raise ValueError(f"Failed to open ZIP member {member_name!r}: {exc}") from exc
    bounded = io.BufferedReader(
        _BoundedZipRawStream(
            raw_fh,
            member_name=member_name,
            max_bytes=max_bytes,
            total_budget=total_budget,
        ),
        buffer_size=_CHUNK_SIZE,
    )
    try:
        yield bounded
    finally:
        bounded.close()


def read_zip_member_bytes(
    zf: zipfile.ZipFile,
    member_name: str,
    *,
    max_bytes: int = DEFAULT_MAX_MEMORY_MEMBER_BYTES,
    total_budget: list[int] | None = None,
) -> bytes:
    """Read a ZIP member into memory via bounded streaming chunks (NEVER unbounded ``zf.read()``)."""
    out = bytearray()
    with open_bounded_zip_member(
        zf, member_name, max_bytes=max_bytes, total_budget=total_budget
    ) as fh:
        while True:
            chunk = fh.read(_CHUNK_SIZE)
            if not chunk:
                break
            out.extend(chunk)
    return bytes(out)


def extract_zip_member_to_file(
    zf: zipfile.ZipFile,
    member_name: str,
    dest_path: Path,
    *,
    max_bytes: int = DEFAULT_MAX_STREAM_MEMBER_BYTES,
    total_budget: list[int] | None = None,
) -> int:
    """Stream-extract a ZIP member to ``dest_path`` enforcing actual decompressed byte caps."""
    written = 0
    with (
        open_bounded_zip_member(
            zf, member_name, max_bytes=max_bytes, total_budget=total_budget
        ) as src,
        dest_path.open("wb") as dst,
    ):
        while True:
            chunk = src.read(_CHUNK_SIZE)
            if not chunk:
                break
            dst.write(chunk)
            written += len(chunk)
    return written


def validate_safe_xlsx_zip(
    path: Path,
    *,
    max_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
    max_member_bytes: int = DEFAULT_MAX_MEMORY_MEMBER_BYTES,
    max_total_bytes: int = DEFAULT_MAX_XLSX_TOTAL_BYTES,
) -> None:
    """Verify an ``.xlsx`` ZIP container's paths, symlinks, and actual decompressed byte totals before ``openpyxl``."""
    with open_safe_zip(
        path,
        max_entries=max_entries,
        max_member_bytes=max_member_bytes,
        max_total_bytes=max_total_bytes,
    ) as zf:
        total_budget = [max_total_bytes]
        for info in zf.infolist():
            if info.is_dir():
                continue
            with open_bounded_zip_member(
                zf,
                info.filename,
                max_bytes=max_member_bytes,
                total_budget=total_budget,
            ) as fh:
                while fh.read(_CHUNK_SIZE):
                    pass


__all__ = [
    "DEFAULT_MAX_MEMORY_MEMBER_BYTES",
    "DEFAULT_MAX_STREAM_MEMBER_BYTES",
    "DEFAULT_MAX_TOTAL_BYTES",
    "DEFAULT_MAX_XLSB_TOTAL_BYTES",
    "DEFAULT_MAX_XLSX_TOTAL_BYTES",
    "DEFAULT_MAX_ZENODO_MEMBER_BYTES",
    "DEFAULT_MAX_ZENODO_TOTAL_BYTES",
    "DEFAULT_MAX_ZIP_ENTRIES",
    "extract_zip_member_to_file",
    "open_bounded_zip_member",
    "open_safe_zip",
    "read_zip_member_bytes",
    "validate_safe_xlsx_zip",
    "validate_zip_info",
    "validate_zip_member_name",
]
