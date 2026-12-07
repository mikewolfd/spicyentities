"""Shared receipt, hashing, path, and HTTP helpers for SpicyEntities acquisition pipelines.

Every acquisition module uses this module's explicit `USER_AGENT` and requires explicit
CLI/environment paths rather than developer-specific absolute paths. Nothing here performs
network or filesystem I/O at import time.
"""

from __future__ import annotations

import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

USER_AGENT = "spicyentities-acquire/1.0"
BUNDLES_ROOT_ENV = "SPICYENTITIES_BUNDLES_ROOT"


@dataclass(frozen=True, slots=True)
class CaptureReceipt:
    """One verified upstream capture or derived bundle file receipt."""

    path: str
    sha256: str
    bytes: int
    url: str | None = None
    fetched_at: str | None = None
    upstream_version: str | None = None
    extra: Mapping[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "path": self.path,
            "sha256": self.sha256,
            "bytes": self.bytes,
        }
        if self.url is not None:
            payload["url"] = self.url
        if self.fetched_at is not None:
            payload["fetched_at"] = self.fetched_at
        if self.upstream_version is not None:
            payload["upstream_version"] = self.upstream_version
        for key, value in self.extra.items():
            if key not in payload:
                payload[key] = value
        return payload


class HashingReader(io.RawIOBase):
    """Stream wrapper that hashes bytes with SHA-256 as they are read once."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw
        self._hasher = sha256()
        self.byte_count = 0

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int | None:
        n = self._raw.readinto(b)
        if n:
            self._hasher.update(memoryview(b)[:n])
            self.byte_count += n
        return n

    @property
    def hexdigest(self) -> str:
        return self._hasher.hexdigest()


def default_bundles_root(override: Path | str | None = None) -> Path:
    """Resolve the bundles root from an explicit override or `SPICYENTITIES_BUNDLES_ROOT`."""
    if override is not None:
        return Path(override).expanduser().resolve()
    env_value = os.environ.get(BUNDLES_ROOT_ENV)
    if env_value:
        return Path(env_value).expanduser().resolve()
    raise ValueError(
        f"No bundles root supplied; pass --bundles-root explicitly or set {BUNDLES_ROOT_ENV}"
    )


def utc_now_iso(*, timespec: str = "seconds") -> str:
    """Current UTC timestamp in canonical ISO-8601 `Z` format."""
    return datetime.now(UTC).isoformat(timespec=timespec).replace("+00:00", "Z")


def sha256_bytes(data: bytes) -> str:
    """Hex SHA-256 digest of `data`."""
    return sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    """Stream-compute hex SHA-256 digest of a file."""
    hasher = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def read_once_with_receipt(path: Path, *, root: Path | None = None) -> tuple[bytes, dict[str, Any]]:
    """Read `path` once and return `(bytes, {path, sha256, bytes})`."""
    body = path.read_bytes()
    rel = relative_posix(path, root) if root is not None else path.name
    return body, {"path": rel, "sha256": sha256_bytes(body), "bytes": len(body)}


def relative_posix(path: Path, root: Path) -> str:
    """POSIX relative path from `root` to `path`."""
    return Path(os.path.relpath(path.resolve(), root.resolve())).as_posix()


def atomic_write_bytes(path: Path, body: bytes) -> None:
    """Atomically write `body` to `path` via a sibling `.tmp` file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_name(path.name + ".tmp")
    staged.write_bytes(body)
    os.replace(staged, path)


def atomic_write_json(path: Path, payload: Any, *, indent: int = 2, sort_keys: bool = True) -> None:
    """Atomically serialize `payload` as UTF-8 JSON with a trailing newline."""
    text = json.dumps(payload, indent=indent, sort_keys=sort_keys, ensure_ascii=False) + "\n"
    atomic_write_bytes(path, text.encode("utf-8"))


def write_receipts_jsonl(path: Path, receipts: Iterable[CaptureReceipt | Mapping[str, Any]]) -> Path:
    """Write capture receipts as newline-delimited JSON."""
    lines = []
    for item in receipts:
        rec = item.as_dict() if isinstance(item, CaptureReceipt) else dict(item)
        lines.append(json.dumps(rec, sort_keys=True, ensure_ascii=False))
    atomic_write_bytes(path, ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8"))
    return path


def read_receipts_jsonl(path: Path) -> list[dict[str, Any]]:
    """Parse a JSONL receipts file, skipping blank lines."""
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def verify_receipt_digests(root: Path, receipts: Sequence[Mapping[str, Any]]) -> list[str]:
    """Verify every receipt entry's file exists under `root` with matching size and SHA-256.

    Returns a list of error strings (empty when every entry passes).
    """
    errors: list[str] = []
    for rec in receipts:
        rel = rec.get("path") or rec.get("file")
        expected_sha = rec.get("sha256")
        if not rel or not expected_sha:
            continue
        target = root / rel
        if not target.is_file():
            errors.append(f"missing: {rel}")
            continue
        body = target.read_bytes()
        expected_bytes = rec.get("bytes")
        if expected_bytes is not None and len(body) != int(expected_bytes):
            errors.append(f"size mismatch for {rel}: got {len(body)}, expected {expected_bytes}")
            continue
        actual_sha = sha256_bytes(body)
        if actual_sha != expected_sha:
            errors.append(f"sha256 mismatch for {rel}: got {actual_sha}, expected {expected_sha}")
    return errors


def http_get_bytes(
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    timeout: int = 60,
    retries: int = 4,
    backoff_base: float = 2.0,
    user_agent: str = USER_AGENT,
) -> tuple[int, dict[str, str], bytes]:
    """GET `url` with an explicit `User-Agent` and bounded exponential backoff on transient errors."""
    req_headers = {"User-Agent": user_agent, **(dict(headers) if headers else {})}
    last_exc: Exception | None = None
    for attempt in range(max(retries, 1)):
        req = urllib.request.Request(url, headers=req_headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code in (429, 500, 502, 503, 504) and attempt + 1 < retries:
                retry_after = exc.headers.get("Retry-After")
                delay = float(retry_after) if (retry_after and retry_after.isdigit()) else backoff_base**attempt
                time.sleep(delay)
                last_exc = exc
                continue
            return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(backoff_base**attempt)
    raise RuntimeError(f"GET {url} failed after {retries} attempts: {last_exc!r}")


def sparql_post_json(
    endpoint: str,
    query: str,
    *,
    timeout: int = 300,
    retries: int = 4,
    user_agent: str = USER_AGENT,
) -> tuple[int, dict[str, str], bytes]:
    """POST a SPARQL query expecting `application/sparql-results+json` with an explicit `User-Agent`."""
    data = urllib.parse.urlencode({"query": query, "format": "json"}).encode("utf-8")
    req_headers = {
        "User-Agent": user_agent,
        "Accept": "application/sparql-results+json",
        "Content-Type": "application/x-www-form-urlencoded",
    }
    last_exc: Exception | None = None
    for attempt in range(max(retries, 1)):
        req = urllib.request.Request(endpoint, data=data, headers=req_headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
        except urllib.error.HTTPError as exc:
            last_exc = exc
            if exc.code in (429, 500, 502, 503, 504) and attempt + 1 < retries:
                retry_after = exc.headers.get("Retry-After")
                delay = float(retry_after) if (retry_after and retry_after.isdigit()) else 20.0 * (attempt + 1)
                time.sleep(delay)
                continue
            raise
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(20.0 * (attempt + 1))
    raise RuntimeError(f"SPARQL POST {endpoint} failed after {retries} attempts: {last_exc!r}")
