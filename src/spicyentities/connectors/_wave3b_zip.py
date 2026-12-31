"""Bounded, fail-closed ZIP and XLSX decompression & path-safety helpers for Wave 3B connectors.

Defeats:
- Remote URI schemes (RFC 3986 ``<scheme>://``, ``PosixPath``-collapsed ``<scheme>:/``,
  and ``md:`` / ``motherduck:``),
- Symbolic links on local input files and ZIP archive members (UNIX symlink mode),
- ZIP-slip path traversal via ``..`` segments, absolute paths, Windows drive prefixes,
  NUL bytes, or backslashes (``\\``) — inspecting EVERY entry in ``zf.infolist()``
  without early ``break``,
- ZIP and XLSX decompression bombs via both central-directory ``file_size`` caps AND
  live streaming byte counting (defeating spoofed ``file_size = 0`` headers).
"""

from __future__ import annotations

import io
import re
import stat
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

import openpyxl

DEFAULT_MAX_ZIP_ENTRIES = 2_048
DEFAULT_MAX_MEMBER_BYTES = 1_000_000_000  # 1 GiB per member (covers 278 MB FAA / 172 MB OCL CSVs)
DEFAULT_MAX_TOTAL_BYTES = 2_500_000_000   # 2.5 GiB aggregate uncompressed archive cap
DEFAULT_MAX_XLSX_ENTRIES = 512
DEFAULT_MAX_XLSX_BYTES = 250_000_000      # 250 MiB uncompressed XML cap per XLSX workbook

_REMOTE_URI_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+:/+|(?:md|motherduck):)")
_WIN_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_READ_CHUNK_BYTES = 65_536


def validate_local_path(path: Path | str, *, label: str) -> Path:
    """Validate that ``path`` is a local non-symlink path, refusing remote URIs fail-closed."""
    raw = str(path)
    if _REMOTE_URI_RE.match(raw):
        raise ValueError(f"{label}: refusing remote URI path: {raw!r}")
    p = Path(raw)
    if p.is_symlink():
        raise ValueError(f"{label}: refusing symlink path: {p}")
    return p


def _validate_member_name(name: str, *, label: str) -> None:
    if not name or "\x00" in name:
        raise ValueError(f"{label}: refusing empty or NUL ZIP member name: {name!r}")
    if "\\" in name:
        raise ValueError(f"{label}: refusing backslash traversal in ZIP member path: {name!r}")
    if name.startswith("/") or _WIN_DRIVE_RE.match(name):
        raise ValueError(f"{label}: refusing absolute ZIP member path: {name!r}")
    posix = PurePosixPath(name)
    if posix.is_absolute() or ".." in posix.parts:
        raise ValueError(f"{label}: refusing parent-traversal ZIP member path: {name!r}")


def _is_zip_symlink(info: zipfile.ZipInfo) -> bool:
    mode = info.external_attr >> 16
    return stat.S_ISLNK(mode)


def validate_zip_archive(
    zf: zipfile.ZipFile,
    *,
    label: str,
    max_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
    max_member_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
    max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES,
) -> list[zipfile.ZipInfo]:
    """Validate EVERY entry in ``zf.infolist()`` fail-closed without early breaks."""
    infos = zf.infolist()
    if len(infos) > max_entries:
        raise ValueError(
            f"{label}: ZIP archive exceeds entry cap ({len(infos)} > {max_entries})"
        )
    total_bytes = 0
    for info in infos:
        _validate_member_name(info.filename, label=label)
        if _is_zip_symlink(info):
            raise ValueError(
                f"{label}: refusing symbolic-link entry inside ZIP archive: {info.filename!r}"
            )
        if info.file_size < 0 or info.file_size > max_member_bytes:
            raise ValueError(
                f"{label}: ZIP member {info.filename!r} exceeds uncompressed byte cap "
                f"({info.file_size} > {max_member_bytes})"
            )
        total_bytes += info.file_size
        if total_bytes > max_total_bytes:
            raise ValueError(
                f"{label}: ZIP archive total uncompressed bytes exceed cap "
                f"({total_bytes} > {max_total_bytes})"
            )
    return infos


class _BoundedBinaryReader(io.RawIOBase):
    """Streaming wrapper enforcing a hard decompressed byte ceiling (defeats spoofed ZIP headers)."""

    def __init__(self, inner: io.BufferedIOBase, *, max_bytes: int, label: str) -> None:
        self._inner = inner
        self._max_bytes = max_bytes
        self._label = label
        self._read_total = 0

    def readable(self) -> bool:
        return True

    def _account(self, data: bytes) -> bytes:
        self._read_total += len(data)
        if self._read_total > self._max_bytes:
            raise ValueError(
                f"{self._label}: decompressed stream exceeded byte cap ({self._max_bytes} bytes)"
            )
        return data

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            chunks: list[bytes] = []
            while True:
                remaining = self._max_bytes - self._read_total
                step = min(_READ_CHUNK_BYTES, max(remaining + 1, 1))
                chunk = self._inner.read(step)
                if not chunk:
                    break
                chunks.append(self._account(chunk))
            return b"".join(chunks)
        remaining = self._max_bytes - self._read_total
        step = min(size, max(remaining + 1, 1))
        return self._account(self._inner.read(step))

    def readinto(self, b: bytearray | memoryview) -> int:  # type: ignore[override]
        remaining = self._max_bytes - self._read_total
        step = min(len(b), max(remaining + 1, 1))
        data = self._inner.read(step)
        if not data:
            return 0
        self._account(data)
        n = len(data)
        b[:n] = data
        return n

    def close(self) -> None:
        try:
            self._inner.close()
        finally:
            super().close()


def read_zip_member_bounded(
    zf: zipfile.ZipFile,
    member: str | zipfile.ZipInfo,
    *,
    label: str,
    max_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
) -> bytes:
    """Read a single ZIP member with live decompressed byte counting (defeats spoofed headers)."""
    info = member if isinstance(member, zipfile.ZipInfo) else zf.getinfo(member)
    _validate_member_name(info.filename, label=label)
    if _is_zip_symlink(info):
        raise ValueError(f"{label}: refusing symbolic-link ZIP member: {info.filename!r}")
    if info.file_size < 0 or info.file_size > max_bytes:
        raise ValueError(
            f"{label}: ZIP member {info.filename!r} declared size exceeds cap "
            f"({info.file_size} > {max_bytes})"
        )
    buf = bytearray()
    with zf.open(info, "r") as raw_bin:
        while True:
            remaining = max_bytes - len(buf)
            step = min(_READ_CHUNK_BYTES, max(remaining + 1, 1))
            chunk = raw_bin.read(step)
            if not chunk:
                break
            if len(buf) + len(chunk) > max_bytes:
                raise ValueError(
                    f"{label}: ZIP member {info.filename!r} actual decompressed bytes exceed cap "
                    f"({max_bytes} bytes)"
                )
            buf.extend(chunk)
    return bytes(buf)


def _iter_decoded_lines(
    raw_stream: io.BufferedReader,
    *,
    encoding: str,
    fallback_encodings: tuple[str, ...],
) -> Iterator[str]:
    """Stream raw bytes into universal-newline lines (``\\r\\n``, ``\\n``, bare ``\\r``),
    decoding each line strictly with ``encoding`` then ``fallback_encodings``."""
    first_line = True
    bom = b"\xef\xbb\xbf" if encoding.lower() in {"utf-8-sig", "utf_8_sig"} else b""
    primary = "utf-8" if bom else encoding
    encodings = (primary, *fallback_encodings)

    def _decode_one(raw_line: bytes) -> str:
        nonlocal first_line
        if first_line:
            first_line = False
            if bom and raw_line.startswith(bom):
                raw_line = raw_line[len(bom) :]
        for enc in encodings:
            try:
                return raw_line.decode(enc, errors="strict")
            except UnicodeDecodeError:
                continue
        raise UnicodeDecodeError(
            primary,
            raw_line,
            0,
            len(raw_line),
            f"failed to decode ZIP member line with encodings {encodings}",
        )

    buf = bytearray()
    while True:
        chunk = raw_stream.read(_READ_CHUNK_BYTES)
        if not chunk:
            if buf:
                yield _decode_one(bytes(buf))
            return
        buf.extend(chunk)
        start = 0
        n = len(buf)
        while start < n:
            idx_n = buf.find(b"\n", start)
            idx_r = buf.find(b"\r", start)
            if idx_n == -1 and idx_r == -1:
                break
            if idx_r != -1 and (idx_n == -1 or idx_r < idx_n):
                if idx_r + 1 == n:
                    # Wait for next chunk to distinguish bare \r from \r\n split across boundary.
                    break
                end = idx_r + 2 if buf[idx_r + 1] == 0x0A else idx_r + 1
            else:
                end = idx_n + 1
            yield _decode_one(bytes(buf[start:end]))
            start = end
        if start > 0:
            del buf[:start]


@contextmanager
def open_zip_member_bounded_text(
    zf: zipfile.ZipFile,
    member: str | zipfile.ZipInfo,
    *,
    label: str,
    max_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
    encoding: str = "utf-8-sig",
    fallback_encodings: tuple[str, ...] = (),
) -> Iterator[io.TextIOBase | Iterator[str]]:
    """Stream a ZIP member as text while enforcing a live decompressed byte ceiling.

    When ``fallback_encodings`` is provided, each raw line is decoded strictly using
    ``encoding`` first and then each fallback codec in order (e.g. ``("cp1252", "latin-1")``),
    preventing ``\\uFFFD`` replacement characters on valid Windows-1252 / Latin-1 exports.
    """
    info = member if isinstance(member, zipfile.ZipInfo) else zf.getinfo(member)
    _validate_member_name(info.filename, label=label)
    if _is_zip_symlink(info):
        raise ValueError(f"{label}: refusing symbolic-link ZIP member: {info.filename!r}")
    if info.file_size < 0 or info.file_size > max_bytes:
        raise ValueError(
            f"{label}: ZIP member {info.filename!r} declared size exceeds cap "
            f"({info.file_size} > {max_bytes})"
        )
    with zf.open(info, "r") as raw_bin:
        bounded = _BoundedBinaryReader(raw_bin, max_bytes=max_bytes, label=f"{label}:{info.filename}")
        buffered = io.BufferedReader(bounded)
        if fallback_encodings:
            yield _iter_decoded_lines(
                buffered,
                encoding=encoding,
                fallback_encodings=fallback_encodings,
            )
        else:
            with io.TextIOWrapper(buffered, encoding=encoding, errors="replace", newline="") as txt:
                yield txt


def validate_xlsx_zip_bytes(
    data: bytes,
    *,
    label: str,
    max_entries: int = DEFAULT_MAX_XLSX_ENTRIES,
    max_member_bytes: int = DEFAULT_MAX_XLSX_BYTES,
    max_total_bytes: int = DEFAULT_MAX_XLSX_BYTES,
) -> None:
    """Inspect an XLSX ZIP container fail-closed (traversal + live decompressed byte totals)."""
    if not zipfile.is_zipfile(io.BytesIO(data)):
        raise ValueError(f"{label}: input is not a valid XLSX ZIP container")
    with zipfile.ZipFile(io.BytesIO(data), "r") as zf:
        infos = validate_zip_archive(
            zf,
            label=label,
            max_entries=max_entries,
            max_member_bytes=max_member_bytes,
            max_total_bytes=max_total_bytes,
        )
        # Stream-verify actual decompressed bytes across all members (defeats spoofed XLSX headers!).
        running_total = 0
        for info in infos:
            if info.is_dir():
                continue
            member_total = 0
            with zf.open(info, "r") as handle:
                while True:
                    rem_member = max_member_bytes - member_total
                    rem_total = max_total_bytes - running_total
                    step = min(_READ_CHUNK_BYTES, max(min(rem_member, rem_total) + 1, 1))
                    chunk = handle.read(step)
                    if not chunk:
                        break
                    member_total += len(chunk)
                    running_total += len(chunk)
                    if member_total > max_member_bytes or running_total > max_total_bytes:
                        raise ValueError(
                            f"{label}: XLSX container actual decompressed size exceeded cap "
                            f"({max_total_bytes} bytes)"
                        )


def open_bounded_xlsx(
    source: Path | bytes,
    *,
    label: str,
    max_entries: int = DEFAULT_MAX_XLSX_ENTRIES,
    max_member_bytes: int = DEFAULT_MAX_XLSX_BYTES,
    max_total_bytes: int = DEFAULT_MAX_XLSX_BYTES,
) -> openpyxl.Workbook:
    """Validate an XLSX archive against traversal/bomb limits and open it read-only."""
    if isinstance(source, Path):
        local = validate_local_path(source, label=label)
        st_size = local.stat().st_size
        if st_size > max_total_bytes:
            raise ValueError(
                f"{label}: XLSX file byte size exceeds cap ({st_size} > {max_total_bytes})"
            )
        data = local.read_bytes()
    else:
        data = source
    validate_xlsx_zip_bytes(
        data,
        label=label,
        max_entries=max_entries,
        max_member_bytes=max_member_bytes,
        max_total_bytes=max_total_bytes,
    )
    return openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)


__all__ = [
    "DEFAULT_MAX_MEMBER_BYTES",
    "DEFAULT_MAX_TOTAL_BYTES",
    "DEFAULT_MAX_XLSX_BYTES",
    "DEFAULT_MAX_XLSX_ENTRIES",
    "DEFAULT_MAX_ZIP_ENTRIES",
    "open_bounded_xlsx",
    "open_zip_member_bounded_text",
    "read_zip_member_bounded",
    "validate_local_path",
    "validate_xlsx_zip_bytes",
    "validate_zip_archive",
]
