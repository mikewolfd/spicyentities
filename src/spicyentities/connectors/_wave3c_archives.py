"""Shared bounded archive, gzip, and local-path safety helpers for Wave 3C modules.

Design invariants:
- **Zero internal circular imports**: imports stdlib plus
  ``spicyentities.connectors._io._reject_remote_path`` only, so every Wave 3C
  connector and ``enclave_eval.py`` can share identical fail-closed guards.
- **Fail-closed remote URI & symlink-ancestor checks**: rejects RFC 3986
  ``<scheme>://``, MotherDuck ``md:``/``motherduck:``, and ``pathlib.Path``
  single-slash collapsed URIs (``https:/``, ``s3:/``, etc.), plus leaf symlinks
  and symlinked ancestor directories (exempting macOS system root links
  ``/var``, ``/tmp``, ``/etc``).
- **Decompression-bomb & path-traversal protection**: bounds member counts,
  declared member sizes, compression ratios, and *actual streamed uncompressed
  bytes* (protecting against spoofed ZIP/gzip/tar headers), rejects absolute
  paths, ``..`` segments, Windows drive prefixes, backslashes (``\\``),
  archive symlinks/hardlinks/device nodes, and normalizes ``BadZipFile`` /
  ``TarError`` / ``BadGzipFile`` / ``OSError`` to ``ValueError``.
"""

from __future__ import annotations

import gzip
import io
import re
import tarfile
import zipfile
import zlib
from collections.abc import Iterator
from pathlib import Path, PurePosixPath
from typing import BinaryIO

from spicyentities.connectors._io import _reject_remote_path

_SYSTEM_SYMLINK_ROOTS: frozenset[Path] = frozenset({Path("/var"), Path("/tmp"), Path("/etc")})
_PATH_NORMALIZED_REMOTE_RE = re.compile(
    r"(?i)^\s*(?:https?|s3[an]?|r2|gs|gcs|hf|az|abfss?|ftp|ftps|file|oci|wasbs?|hdfs|sftp):/"
)
_WIN_DRIVE_PREFIX_RE = re.compile(r"^[A-Za-z]:")

# Safe generous production defaults (accommodating real ~360 MB IL COBOL members
# and ~1 GB EPA/NHTSA archives) while still failing closed on decompression bombs.
DEFAULT_MAX_ARCHIVE_MEMBERS = 4_000
DEFAULT_MAX_MEMBER_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB
DEFAULT_MAX_TOTAL_BYTES = 4 * 1024 * 1024 * 1024  # 4 GiB
DEFAULT_MAX_COMPRESSION_RATIO = 250.0
DEFAULT_RATIO_MIN_UNCOMPRESSED_BYTES = 1 * 1024 * 1024  # 1 MiB
DEFAULT_MAX_GZIP_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB


def reject_remote_uri(path: Path | str) -> str:
    """Refuse remote URIs even after ``pathlib.Path`` collapses ``://`` to ``:/``."""
    raw = _reject_remote_path(path)
    if _PATH_NORMALIZED_REMOTE_RE.match(raw):
        raise ValueError(f"Refusing remote URI path: {raw!r}")
    return raw


def assert_safe_local_path(
    path: Path | str,
    *,
    label: str,
    require_file: bool = False,
    require_dir: bool = False,
) -> Path:
    """Validate a local path fail-closed (no remote URI, no leaf or ancestor symlinks)."""
    if not isinstance(path, (Path, str)):
        raise ValueError(f"{label} must be a Path or str, got {type(path).__name__}")
    raw = reject_remote_uri(path)
    if not raw.strip():
        raise ValueError(f"{label} must be a non-empty local path")
    target = Path(raw)
    if target.is_symlink():
        raise ValueError(f"Refusing symlink for {label}: {target}")
    probe = target
    chain: list[Path] = []
    while True:
        chain.append(probe)
        parent = probe.parent
        if parent == probe:
            break
        probe = parent
    for candidate in reversed(chain):
        if candidate in _SYSTEM_SYMLINK_ROOTS:
            continue
        if candidate.is_symlink():
            raise ValueError(
                f"Refusing symlink ancestor component at {candidate} for {label}: {target}"
            )
    if require_file:
        if not target.exists():
            raise FileNotFoundError(f"{label} does not exist: {target}")
        if not target.is_file():
            raise ValueError(f"{label} is not a regular file: {target}")
    if require_dir:
        if target.exists() and not target.is_dir():
            raise ValueError(f"{label} exists and is not a directory: {target}")
    return target


def validate_archive_member_path(member_name: str, *, archive_label: str) -> str:
    """Reject unsafe archive member paths (absolute, ``..``, ``\\``, NUL, or drive prefix)."""
    if not member_name or "\x00" in member_name:
        raise ValueError(f"Unsafe empty or NUL member path in {archive_label}: {member_name!r}")
    if "\\" in member_name:
        raise ValueError(f"Unsafe backslash in archive member path in {archive_label}: {member_name!r}")
    if member_name.startswith("/"):
        raise ValueError(f"Unsafe absolute archive member path in {archive_label}: {member_name!r}")
    if _WIN_DRIVE_PREFIX_RE.match(member_name):
        raise ValueError(f"Unsafe drive-prefixed archive member path in {archive_label}: {member_name!r}")
    parts = PurePosixPath(member_name).parts
    if ".." in parts:
        raise ValueError(f"Unsafe parent-traversal archive member path in {archive_label}: {member_name!r}")
    return member_name


class _ByteBudget:
    """Mutable shared byte counter enforcing cumulative archive decompression caps."""

    __slots__ = ("label", "max_total_bytes", "consumed")

    def __init__(self, *, label: str, max_total_bytes: int) -> None:
        self.label = label
        self.max_total_bytes = int(max_total_bytes)
        self.consumed = 0

    def add(self, n: int) -> None:
        self.consumed += n
        if self.consumed > self.max_total_bytes:
            raise ValueError(
                f"Archive decompression byte budget exceeded for {self.label}: "
                f"{self.consumed} > {self.max_total_bytes} bytes"
            )


class _BoundedBinaryStream(io.RawIOBase):
    """Streaming binary wrapper enforcing per-member and cumulative uncompressed byte caps."""

    def __init__(
        self,
        raw: BinaryIO,
        *,
        member_label: str,
        max_member_bytes: int,
        budget: _ByteBudget | None = None,
        compressed_size: int | None = None,
        max_ratio: float | None = None,
        ratio_min_bytes: int = DEFAULT_RATIO_MIN_UNCOMPRESSED_BYTES,
    ) -> None:
        self._raw = raw
        self._member_label = member_label
        self._max_member_bytes = int(max_member_bytes)
        self._budget = budget
        self._compressed_size = compressed_size
        self._max_ratio = max_ratio
        self._ratio_min_bytes = int(ratio_min_bytes)
        self._member_read = 0

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        chunk_size = 65_536 if size is None or size < 0 else size
        try:
            data = self._raw.read(chunk_size)
        except (
            zipfile.BadZipFile,
            tarfile.TarError,
            gzip.BadGzipFile,
            zlib.error,
            EOFError,
            RuntimeError,
            OSError,
        ) as exc:
            raise ValueError(f"Corrupt archive/compressed stream in {self._member_label}: {exc}") from exc
        if not data:
            return b""
        self._account(len(data))
        return data

    def readinto(self, b: bytearray | memoryview) -> int:  # type: ignore[override]
        try:
            data = self._raw.read(len(b))
        except (
            zipfile.BadZipFile,
            tarfile.TarError,
            gzip.BadGzipFile,
            zlib.error,
            EOFError,
            RuntimeError,
            OSError,
        ) as exc:
            raise ValueError(f"Corrupt archive/compressed stream in {self._member_label}: {exc}") from exc
        if not data:
            return 0
        n = len(data)
        self._account(n)
        b[:n] = data
        return n

    def _account(self, n: int) -> None:
        self._member_read += n
        if self._member_read > self._max_member_bytes:
            raise ValueError(
                f"Decompressed size limit exceeded for {self._member_label}: "
                f"{self._member_read} > {self._max_member_bytes} bytes"
            )
        if self._max_ratio is not None and self._compressed_size is not None:
            _check_compression_ratio(
                uncompressed_bytes=self._member_read,
                compressed_bytes=self._compressed_size,
                max_ratio=self._max_ratio,
                min_uncompressed_bytes=self._ratio_min_bytes,
                label=self._member_label,
            )
        if self._budget is not None:
            self._budget.add(n)

    def close(self) -> None:
        try:
            self._raw.close()
        finally:
            super().close()


def _check_compression_ratio(
    *,
    uncompressed_bytes: int,
    compressed_bytes: int,
    max_ratio: float,
    min_uncompressed_bytes: int,
    label: str,
) -> None:
    if uncompressed_bytes < min_uncompressed_bytes:
        return
    if compressed_bytes <= 0:
        raise ValueError(
            f"Suspicious zero-compressed-size archive member in {label} "
            f"(uncompressed={uncompressed_bytes})"
        )
    ratio = uncompressed_bytes / compressed_bytes
    if ratio > max_ratio:
        raise ValueError(
            f"Archive compression-ratio bomb refused in {label}: "
            f"ratio={ratio:.1f}x > {max_ratio:.1f}x "
            f"({uncompressed_bytes} / {compressed_bytes} bytes)"
        )


def iter_safe_zip_members(
    path: Path | str,
    *,
    member_filter: tuple[str, ...] = (),
    allowed_suffixes: tuple[str, ...] = (".csv", ".txt", ".tsv"),
    encoding: str = "utf-8-sig",
    max_members: int = DEFAULT_MAX_ARCHIVE_MEMBERS,
    max_member_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
    max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    ratio_min_bytes: int = DEFAULT_RATIO_MIN_UNCOMPRESSED_BYTES,
) -> Iterator[tuple[str, io.TextIOWrapper]]:
    """Safely stream text handles for validated ZIP members with strict bomb & traversal caps.

    Raises ``ValueError`` fail-closed on corrupt ZIPs, path traversal, archive
    symlinks, excessive member counts, oversize members, excessive compression
    ratios, or cumulative uncompressed byte overflows.
    """
    zip_path = assert_safe_local_path(path, label=f"zip[{Path(str(path)).name}]", require_file=True)
    budget = _ByteBudget(label=zip_path.name, max_total_bytes=max_total_bytes)

    try:
        zf = zipfile.ZipFile(zip_path, "r")
    except (zipfile.BadZipFile, OSError) as exc:
        raise ValueError(f"Invalid or unreadable ZIP archive {zip_path.name}: {exc}") from exc

    with zf:
        infos = sorted(zf.infolist(), key=lambda info: info.filename)
        if len(infos) > max_members:
            raise ValueError(
                f"ZIP member count limit exceeded in {zip_path.name}: {len(infos)} > {max_members}"
            )
        # Validate ALL member paths & metadata upfront so malicious unvisited members still fail closed.
        selected: list[zipfile.ZipInfo] = []
        for info in infos:
            name = info.filename
            if info.is_dir():
                if name.rstrip("/"):
                    validate_archive_member_path(name.rstrip("/"), archive_label=zip_path.name)
                continue
            validate_archive_member_path(name, archive_label=zip_path.name)
            unix_mode = (info.external_attr >> 16) & 0o170000
            if unix_mode == 0o120000:
                raise ValueError(f"Refusing symlink member in ZIP {zip_path.name}: {name!r}")
            if info.file_size < 0 or info.file_size > max_member_bytes:
                raise ValueError(
                    f"ZIP member size limit exceeded in {zip_path.name}:{name}: "
                    f"{info.file_size} > {max_member_bytes} bytes"
                )
            _check_compression_ratio(
                uncompressed_bytes=info.file_size,
                compressed_bytes=info.compress_size,
                max_ratio=max_compression_ratio,
                min_uncompressed_bytes=ratio_min_bytes,
                label=f"{zip_path.name}:{name}",
            )
            nl = name.lower()
            if allowed_suffixes and not nl.endswith(allowed_suffixes):
                continue
            if member_filter and not any(tok in nl for tok in member_filter):
                continue
            selected.append(info)

        for info in selected:
            try:
                raw_fh = zf.open(info, "r")
            except (zipfile.BadZipFile, RuntimeError, OSError) as exc:
                raise ValueError(
                    f"Failed reading ZIP member {zip_path.name}:{info.filename}: {exc}"
                ) from exc
            bounded = _BoundedBinaryStream(
                raw_fh,
                member_label=f"{zip_path.name}:{info.filename}",
                max_member_bytes=max_member_bytes,
                budget=budget,
                compressed_size=info.compress_size,
                max_ratio=max_compression_ratio,
                ratio_min_bytes=ratio_min_bytes,
            )
            text_fh = io.TextIOWrapper(
                io.BufferedReader(bounded),
                encoding=encoding,
                errors="replace",
                newline="",
            )
            try:
                yield info.filename, text_fh
            except (zipfile.BadZipFile, RuntimeError, OSError) as exc:
                raise ValueError(
                    f"Corrupt ZIP stream in {zip_path.name}:{info.filename}: {exc}"
                ) from exc
            finally:
                text_fh.close()


def iter_safe_tar_members(
    path: Path | str,
    *,
    member_filter: tuple[str, ...] = (),
    allowed_suffixes: tuple[str, ...] = (".txt", ".tsv", ".csv"),
    encoding: str = "utf-8",
    max_members: int = DEFAULT_MAX_ARCHIVE_MEMBERS,
    max_member_bytes: int = DEFAULT_MAX_MEMBER_BYTES,
    max_total_bytes: int = DEFAULT_MAX_TOTAL_BYTES,
) -> Iterator[tuple[str, io.TextIOWrapper]]:
    """Safely stream text handles for validated tarball members with strict bomb & traversal caps."""
    tar_path = assert_safe_local_path(path, label=f"tar[{Path(str(path)).name}]", require_file=True)
    budget = _ByteBudget(label=tar_path.name, max_total_bytes=max_total_bytes)

    try:
        tf = tarfile.open(tar_path, "r:*")
    except (tarfile.TarError, OSError) as exc:
        raise ValueError(f"Invalid or unreadable tar archive {tar_path.name}: {exc}") from exc

    with tf:
        try:
            members = sorted(tf.getmembers(), key=lambda m: m.name)
        except (tarfile.TarError, OSError) as exc:
            raise ValueError(f"Failed listing tar archive {tar_path.name}: {exc}") from exc

        if len(members) > max_members:
            raise ValueError(
                f"Tar member count limit exceeded in {tar_path.name}: {len(members)} > {max_members}"
            )
        selected: list[tarfile.TarInfo] = []
        for m in members:
            if m.issym() or m.islnk():
                raise ValueError(f"Refusing link member in tar {tar_path.name}: {m.name!r}")
            if m.isdev() or m.ischr() or m.isblk() or m.isfifo():
                raise ValueError(f"Refusing special device member in tar {tar_path.name}: {m.name!r}")
            if m.isdir():
                cleaned_dir = m.name.rstrip("/")
                if cleaned_dir and cleaned_dir != ".":
                    validate_archive_member_path(cleaned_dir, archive_label=tar_path.name)
                continue
            if not m.isfile():
                continue
            validate_archive_member_path(m.name, archive_label=tar_path.name)
            if m.size < 0 or m.size > max_member_bytes:
                raise ValueError(
                    f"Tar member size limit exceeded in {tar_path.name}:{m.name}: "
                    f"{m.size} > {max_member_bytes} bytes"
                )
            nl = m.name.lower()
            if allowed_suffixes and not nl.endswith(allowed_suffixes):
                continue
            if member_filter and not any(tok in nl for tok in member_filter):
                continue
            selected.append(m)

        for m in selected:
            try:
                raw_fh = tf.extractfile(m)
            except (tarfile.TarError, OSError) as exc:
                raise ValueError(
                    f"Failed reading tar member {tar_path.name}:{m.name}: {exc}"
                ) from exc
            if raw_fh is None:
                continue
            bounded = _BoundedBinaryStream(
                raw_fh,
                member_label=f"{tar_path.name}:{m.name}",
                max_member_bytes=max_member_bytes,
                budget=budget,
            )
            text_fh = io.TextIOWrapper(
                io.BufferedReader(bounded),
                encoding=encoding,
                errors="replace",
                newline="",
            )
            try:
                yield m.name, text_fh
            except (tarfile.TarError, OSError) as exc:
                raise ValueError(
                    f"Corrupt tar stream in {tar_path.name}:{m.name}: {exc}"
                ) from exc
            finally:
                text_fh.close()


def open_bounded_gzip_text(
    path: Path | str,
    *,
    encoding: str = "utf-8",
    max_bytes: int = DEFAULT_MAX_GZIP_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    ratio_min_bytes: int = DEFAULT_RATIO_MIN_UNCOMPRESSED_BYTES,
) -> io.TextIOWrapper:
    """Open a ``.gz`` file as bounded text, refusing symlinks/URIs/bombs/corrupt streams."""
    gz_path = assert_safe_local_path(path, label=f"gzip[{Path(str(path)).name}]", require_file=True)
    comp_size = gz_path.stat().st_size
    try:
        raw_gz = gzip.open(gz_path, "rb")
    except (gzip.BadGzipFile, OSError) as exc:
        raise ValueError(f"Invalid or unreadable gzip file {gz_path.name}: {exc}") from exc
    bounded = _BoundedBinaryStream(
        raw_gz,
        member_label=gz_path.name,
        max_member_bytes=max_bytes,
        compressed_size=comp_size,
        max_ratio=max_compression_ratio,
        ratio_min_bytes=ratio_min_bytes,
    )
    return io.TextIOWrapper(
        io.BufferedReader(bounded),
        encoding=encoding,
        errors="replace",
        newline="",
    )


__all__ = [
    "DEFAULT_MAX_ARCHIVE_MEMBERS",
    "DEFAULT_MAX_COMPRESSION_RATIO",
    "DEFAULT_MAX_GZIP_BYTES",
    "DEFAULT_MAX_MEMBER_BYTES",
    "DEFAULT_MAX_TOTAL_BYTES",
    "DEFAULT_RATIO_MIN_UNCOMPRESSED_BYTES",
    "assert_safe_local_path",
    "iter_safe_tar_members",
    "iter_safe_zip_members",
    "open_bounded_gzip_text",
    "reject_remote_uri",
    "validate_archive_member_path",
]
