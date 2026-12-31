"""Zero-copy DDK remote catalog sidecar and Iceberg v2 metadata publisher for SpicyEntities.

Publishes a strictly ``publishable``-only DDK remote catalog sidecar under
``ddk-catalogs/spicyentities/`` pointing zero-copy via Iceberg v2 metadata and DDK
``ddk-remote-pointer-v1`` pins at immutable entity-sorted ZSTD Parquet files under
``https://data.spicygov.ai/spicyentities/releases/<slug>/``.

Supports both single-file ``spicyentities.publication.v1`` and multi-part
``spicyentities.publication.v2`` (``parts[]`` with composite ``(key, shard_bucket)``
partitions), delegating static catalog metadata to ``spicyentities.catalog_meta`` and
Iceberg v2 Avro OCF, footer stats, name-mapping, staging, and readback to
``data-design-kit >= 0.3.5``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, field, replace as dc_replace
from datetime import UTC, datetime
from hashlib import sha256
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from typing import Any
import urllib.error
from urllib.parse import urlsplit
import urllib.request
from uuid import NAMESPACE_URL, uuid5

from ddk import iceberg_avro as _ia
from ddk.catalog import assemble_catalog
from ddk.catalog_access import CatalogError
from ddk.catalog_delivery import export_frozen_catalog_release
from ddk.documents import json_dumps
import ddk.publication as dp
from ddk.publication import IcebergAvroArtifact, IcebergDataFileSpec, ParquetFooterStats

from spicyentities import catalog_meta as _cm
from spicyentities import publish_public as pp
from spicyentities.catalog_meta import PublicTableMeta
from spicyentities.paths import REPO_ROOT

AVRO_CONTENT_TYPE = dp.AVRO_CONTENT_TYPE

SIDECAR_PREFIX = "ddk-catalogs/spicyentities"
SIDECAR_POINTER_KEY = f"{SIDECAR_PREFIX}/current.json"
SIDECAR_RELEASES_PREFIX = f"{SIDECAR_PREFIX}/releases"
SIDECAR_USER_AGENT = "spicyentities-ddk-sidecar/1.0"
ICEBERG_METADATA_FORMAT_REVISION = "v2-partitions-507-split-133-name-mapping"
MAX_PARQUET_FOOTER_BYTES = 128 << 20

DEFAULT_PUBLIC_BASE_URL = "https://data.spicygov.ai"
DEFAULT_PUBLICATION_URL = f"{DEFAULT_PUBLIC_BASE_URL}/spicyentities/publication.v2.json"
DEFAULT_BUCKET = "spicy-regs"
DEFAULT_DATASET = "spicyentities"
DEFAULT_CATALOG_ID = "urn:spicyentities:catalog:public"
DEFAULT_PROJECT_ID = "urn:spicyentities:project:public"
DEFAULT_AUTHORITY_ID = "urn:spicyentities:authority:spicygov"
DEFAULT_PRODUCT_ID = "urn:spicyentities:product:public"
UPSTREAM_PRODUCT_ID = "urn:spicyentities:product:upstream-registries"
DEFAULT_PURPOSE = "public-read"
DEFAULT_AUDIENCE = "public"
DEFAULT_VERSION = "1.0.0"

CACHE_CONTROL_POINTER = "no-store"
CACHE_CONTROL_IMMUTABLE = "public, max-age=31536000, immutable"

LOOKUP_KEYS_EXT = "urn:ddk:catalog:lookup-keys"
SEARCH_SOURCE_MAP_EXT = "urn:ddk:search:source-map"
DISCOVERY_EXT = "urn:ddk:publisher:discovery"
DERIVATIONS_EXT = "urn:ddk:lineage:derivations"
READ_PRESETS_EXT = "urn:ddk:read-presets"

PUBLICATION_V2_SCHEMA_VERSION = "spicyentities.publication.v2"
SUPPORTED_PUBLICATION_SCHEMAS: frozenset[str] = frozenset({pp.SCHEMA_VERSION, PUBLICATION_V2_SCHEMA_VERSION})

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_PART_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_SAFE_PART_WITH_EQ_RE = re.compile(r"^[A-Za-z0-9._=-]{1,128}$")
_SENTINEL: Any = object()

# Declarative catalog metadata externalized under datamap/catalog_meta/.
_CATALOG_META = _cm.load_catalog_meta()
STATUTORY_BOUNDARIES_DISCLOSURE: str = _CATALOG_META.statutory_boundaries_disclosure
PUBLIC_BOUNDARIES: str = _CATALOG_META.public_boundaries
PUBLIC_TABLE_META: Mapping[str, PublicTableMeta] = _CATALOG_META.public_table_meta
_UPSTREAM_L1_NOT_REHOSTED: str = _CATALOG_META.upstream_l1_not_rehosted
PUBLIC_L1_SOURCE_META: Mapping[str, PublicTableMeta] = _CATALOG_META.public_l1_source_meta
ALLOWED_PUBLIC_L1_TABLE_NAMES: frozenset[str] = _CATALOG_META.allowed_public_l1_table_names
ALL_PUBLIC_CATALOG_META: Mapping[str, PublicTableMeta] = _CATALOG_META.all_public_catalog_meta
ALL_PUBLIC_CATALOG_TABLE_NAMES: frozenset[str] = _CATALOG_META.all_public_catalog_table_names

# Tables whose rows only say that one thing goes with another. The viewer shows them
# inside the connections of the tables they join, not in the list of datasets.
LINKING_TAG = "kind:linking"
LINKING_TABLES = frozenset(
    {
        "entity_identifiers",
        "entity_judgements",
        "entity_redirects",
        "entity_resolution",
        "witness_appearance_decisions",
    }
)
_PUBLIC_RELATIONSHIPS: tuple[dict[str, Any], ...] = _CATALOG_META.public_relationships
_EPISODE_RELATIONSHIPS: tuple[dict[str, Any], ...] = _CATALOG_META.episode_relationships
_GOVERNMENT_RELATIONSHIPS: tuple[dict[str, Any], ...] = _CATALOG_META.government_relationships
_PUBLIC_RECIPE_SPECS: tuple[dict[str, Any], ...] = _CATALOG_META.public_recipe_specs
PUBLIC_RECIPE_IDS: frozenset[str] = _CATALOG_META.public_recipe_ids
_PUBLIC_DERIVATIONS: tuple[dict[str, str], ...] = _CATALOG_META.public_derivations
_EPISODE_DERIVATIONS: tuple[dict[str, str], ...] = _CATALOG_META.episode_derivations
_PUBLIC_LOOKUP_KEYS: tuple[dict[str, Any], ...] = _CATALOG_META.public_lookup_keys
_EPISODE_LOOKUP_KEYS: tuple[dict[str, Any], ...] = _CATALOG_META.episode_lookup_keys
_PUBLIC_SEARCH_SOURCE_MAP: Mapping[str, dict[str, Any]] = _CATALOG_META.public_search_source_map
_PUBLIC_READ_PRESETS: tuple[dict[str, Any], ...] = _CATALOG_META.public_read_presets

FORBIDDEN_SIDECAR_NAMES: frozenset[str] = frozenset({
    *pp.FORBIDDEN_INTERNAL_TABLES,
    "entity_relationships", "entity-relationships",
    "identifier_attributes", "identifier-attributes",
    "acquisitions", "originals",
    "normalized_entity_names", "normalized-entity-names",
})


class SidecarError(RuntimeError):
    """Raised fail-closed when DDK sidecar validation, privacy auditing, or publishing fails."""


def _wrap_ddk_avro(fn: Any) -> Any:
    def _wrapped(*args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except CatalogError as exc:
            if getattr(exc, "code", None) == "CATALOG-PUBLICATION":
                raise SidecarError(str(exc)) from exc
            raise
    _wrapped.__name__ = getattr(fn, "__name__", "_wrapped")
    return _wrapped


# Native ddk 0.3.5 Iceberg Avro OCF, Parquet footer leaf-ID stats, and name-mapping delegations.
inspect_avro_ocf_header = _wrap_ddk_avro(dp.inspect_avro_ocf_header)
build_iceberg_v2_manifest_and_list = _wrap_ddk_avro(dp.build_iceberg_v2_manifest_and_list)
decode_iceberg_manifest_list = _wrap_ddk_avro(dp.decode_iceberg_manifest_list)
decode_iceberg_manifest_data_files = _wrap_ddk_avro(dp.decode_iceberg_manifest_data_files)
_read_parquet_footer_stats = _wrap_ddk_avro(dp.read_parquet_footer_stats)
_build_iceberg_name_mapping = _wrap_ddk_avro(dp.build_iceberg_name_mapping)
_validate_iceberg_name_mapping = dp.validate_iceberg_name_mapping
_validate_iceberg_manifest_avro_schema = dp.validate_iceberg_manifest_avro_schema
_validate_iceberg_manifest_list_avro_schema = dp.validate_iceberg_manifest_list_avro_schema
_iceberg_leaf_field_ids = dp.iceberg_leaf_field_ids
_iceberg_schema_leaf_field_ids = dp.iceberg_schema_leaf_field_ids
_avro_encode_long = _wrap_ddk_avro(_ia._avro_encode_long)
_avro_encode_bytes = _wrap_ddk_avro(_ia._avro_encode_bytes)
_avro_encode_string = _wrap_ddk_avro(_ia._avro_encode_string)
_avro_encode_union = _wrap_ddk_avro(_ia._avro_encode_union)
_avro_encode_array = _wrap_ddk_avro(_ia._avro_encode_array)
_avro_encode_map = _wrap_ddk_avro(_ia._avro_encode_map)
_avro_encode_ocf = _wrap_ddk_avro(_ia._avro_encode_ocf)
_avro_read_long = _wrap_ddk_avro(_ia._avro_read_long)
_encode_optional_int_long_map = _wrap_ddk_avro(_ia._encode_optional_int_long_map)
_encode_optional_long_array = _wrap_ddk_avro(_ia._encode_optional_long_array)


def _is_non_bool_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _safe_rel_path(value: str, *, label: str = "key", allow_equals: bool = True) -> str:
    if not isinstance(value, str) or not value or value.startswith("/") or "\\" in value:
        raise ValueError(f"Unsafe {label}: {value!r}")
    pattern = _SAFE_PART_WITH_EQ_RE if allow_equals else _SAFE_PART_RE
    parts = value.split("/")
    if any(not part or part in {".", ".."} or not pattern.fullmatch(part) for part in parts):
        raise ValueError(f"Unsafe {label} segment in {value!r}")
    return "/".join(parts)


def validate_sidecar_prefix(prefix: str) -> str:
    """Hard-enforce that ALL sidecar R2 writes stay strictly inside ``ddk-catalogs/spicyentities``."""
    if not isinstance(prefix, str) or not prefix.strip():
        raise ValueError(f"Sidecar prefix must be a non-empty string, got {prefix!r}")
    clean = _safe_rel_path(prefix.strip("/"), label="sidecar_prefix", allow_equals=False)
    if clean != SIDECAR_PREFIX and not clean.startswith(f"{SIDECAR_PREFIX}/"):
        raise ValueError(
            f"Refusing sidecar prefix {clean!r}: ALL SpicyEntities DDK sidecar objects MUST reside "
            f"strictly under {SIDECAR_PREFIX!r} (never ddk-catalogs/spicy-regs/, spicyentities/, or generations/)"
        )
    if clean.lower().endswith(".parquet"):
        raise ValueError(f"Sidecar prefix must not end with .parquet: {clean!r}")
    return clean


def _is_loopback_host(host: str, ip_lit: ipaddress.IPv4Address | ipaddress.IPv6Address | None) -> bool:
    if ip_lit is not None:
        mapped = getattr(ip_lit, "ipv4_mapped", None)
        return bool((mapped or ip_lit).is_loopback)
    return host == "localhost" or host.endswith(".localhost")


def _validate_http_url(url: str, *, allow_insecure_http: bool = False, allow_path: bool = True) -> str:
    if not isinstance(url, str) or not url.strip():
        raise ValueError(f"URL must be a non-empty string, got {url!r}")
    raw = url.strip()
    if "?" in raw or "#" in raw:
        raise ValueError(f"URL must not contain query or fragment: {url!r}")
    parts = urlsplit(raw)
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise ValueError(f"URL must not contain credentials: {url!r}")
    if not allow_path and parts.path not in {"", "/"}:
        raise ValueError(f"public_base_url must not contain a path: {url!r}")
    if not parts.netloc or not parts.hostname:
        raise ValueError(f"URL requires host: {url!r}")
    host = parts.hostname.strip("[]").lower()
    try:
        ip_lit: ipaddress.IPv4Address | ipaddress.IPv6Address | None = ipaddress.ip_address(host)
    except ValueError:
        ip_lit = None
    if ip_lit is not None:
        eff_ip = getattr(ip_lit, "ipv4_mapped", None) or ip_lit
        disallowed = (not allow_insecure_http) if eff_ip.is_loopback else (
            not eff_ip.is_global or eff_ip.is_private or eff_ip.is_link_local or eff_ip.is_multicast or eff_ip.is_reserved or eff_ip.is_unspecified
        )
        if disallowed:
            raise ValueError(f"URL resolves to disallowed IP {ip_lit}: {url!r}")
    elif _is_loopback_host(host, None) and not allow_insecure_http:
        raise ValueError(f"Loopback URL requires allow_insecure_http=True: {url!r}")
    scheme = parts.scheme.lower()
    if scheme == "https" or (scheme == "http" and allow_insecure_http and _is_loopback_host(host, ip_lit)):
        return raw if allow_path else raw.rstrip("/")
    raise ValueError(f"URL must use https (or loopback http with allow_insecure_http=True): {url!r}")


def validate_public_base_url(url: str, *, allow_insecure_http: bool = False) -> str:
    return _validate_http_url(url, allow_insecure_http=allow_insecure_http, allow_path=False)


def _clean_etag(etag: Any) -> str | None:
    if etag is None:
        return None
    text = str(etag).strip()
    if text.startswith("W/"):
        text = text[2:].strip()
    return text.strip('"') or None


def _http_status_from_client_error(exc: Exception) -> int | None:
    resp = getattr(exc, "response", None)
    if not isinstance(resp, Mapping):
        return None
    err = resp.get("Error")
    if isinstance(err, Mapping):
        code = str(err.get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            return 404
        if code in {"409", "412", "PreconditionFailed", "ConditionalRequestConflict"}:
            return 412
    meta = resp.get("ResponseMetadata")
    if isinstance(meta, Mapping) and isinstance(meta.get("HTTPStatusCode"), int):
        return 412 if meta["HTTPStatusCode"] == 409 else meta["HTTPStatusCode"]
    return None


def _parse_utc_timestamp(value: str, *, label: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise SidecarError(f"{label} must be a non-empty ISO-8601 UTC timestamp, got {value!r}")
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise SidecarError(f"Invalid ISO-8601 timestamp for {label}: {value!r}") from exc
    return (dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt).astimezone(UTC)


def _format_utc_timestamp(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _is_forbidden_table_name(name: str) -> bool:
    low = name.strip().lower()
    return (
        low in FORBIDDEN_SIDECAR_NAMES
        or low.replace("-", "_") in FORBIDDEN_SIDECAR_NAMES
        or low.replace("_", "-") in FORBIDDEN_SIDECAR_NAMES
        or any(low.startswith(pref) for pref in pp.FORBIDDEN_TABLE_PREFIXES)
    )


class SidecarStorageAdapter:
    """DDK ``ObjectStoragePort`` over R2/S3 enforcing zero-copy and strict ``ddk-catalogs/spicyentities/`` isolation."""

    def __init__(self, client: Any, *, bucket: str = DEFAULT_BUCKET, sidecar_prefix: str = SIDECAR_PREFIX, pointer_key: str | None = None) -> None:
        for method_name in ("head_object", "get_object", "put_object"):
            if not callable(getattr(client, method_name, None)):
                raise TypeError(f"S3/R2 storage client requires callable {method_name}()")
        if not bucket.strip():
            raise ValueError(f"Invalid bucket: {bucket!r}")
        self.client, self.bucket, self.thread_safe = client, bucket.strip(), False
        self.sidecar_prefix = validate_sidecar_prefix(sidecar_prefix)
        self.releases_prefix = f"{self.sidecar_prefix}/releases"
        resolved_pointer = _safe_rel_path(pointer_key, label="pointer_key", allow_equals=False) if pointer_key is not None else f"{self.sidecar_prefix}/current.json"
        if not resolved_pointer.startswith(f"{self.sidecar_prefix}/") or resolved_pointer.lower().endswith(".parquet"):
            raise ValueError(f"pointer_key {resolved_pointer!r} must reside strictly under {self.sidecar_prefix + '/'!r} and must not be .parquet")
        self.pointer_key = resolved_pointer
        self.put_keys: list[str] = []
        self.put_records: list[dict[str, Any]] = []

    def head_object(self, key: str) -> dict[str, Any]:
        safe_key = _safe_rel_path(key, allow_equals=True)
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=safe_key)
        except Exception as exc:
            if _http_status_from_client_error(exc) == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            raise
        return {"key": safe_key, "etag": _clean_etag(resp.get("ETag")), "size": resp.get("ContentLength"), "contentType": resp.get("ContentType")}

    def get_bytes(self, key: str, *, byte_range: tuple[int, int] | None = None, if_match: str | None = None) -> bytes:
        safe_key = _safe_rel_path(key, allow_equals=True)
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Key": safe_key}
        if byte_range is not None:
            start, end = byte_range
            if not _is_non_bool_int(start) or not _is_non_bool_int(end) or start < 0 or end < start:
                raise ValueError(f"Invalid byte_range for {safe_key!r}: {byte_range!r}")
            kwargs["Range"] = f"bytes={start}-{end}"
        if if_match is not None:
            kwargs["IfMatch"] = _clean_etag(if_match) or if_match
        try:
            resp = self.client.get_object(**kwargs)
        except Exception as exc:
            status = _http_status_from_client_error(exc)
            if status == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            if status == 412:
                raise CatalogError("CATALOG-UPSTREAM-MUTATED", f"Precondition failed reading {safe_key}") from exc
            raise
        body = resp["Body"]
        try:
            return bytes(body.read())
        finally:
            if callable(close := getattr(body, "close", None)):
                close()

    def put_bytes(self, key: str, data: bytes, *, content_type: str = "application/octet-stream", if_match: str | None = None, if_none_match: bool = False) -> dict[str, Any]:
        safe_key = _safe_rel_path(key, allow_equals=True)
        if safe_key.lower().endswith(".parquet"):
            raise CatalogError("CATALOG-ZERO-COPY-VIOLATION", f"Zero-copy DDK sidecar forbids uploading Parquet objects: {safe_key!r}")
        if not safe_key.startswith(f"{self.sidecar_prefix}/"):
            raise CatalogError("CATALOG-WRITE-OUTSIDE-PREFIX", f"DDK sidecar refuses writes outside isolated prefix {self.sidecar_prefix + '/'!r}: {safe_key!r}")
        if if_match is not None and if_none_match:
            raise ValueError("Cannot specify both if_match and if_none_match")
        clean_if_match = _clean_etag(if_match) if if_match is not None else None
        if safe_key == self.pointer_key:
            if not if_none_match and not clean_if_match:
                raise CatalogError("CATALOG-REMOTE-CONFLICT", f"CAS precondition (if_none_match=True or if_match) is required when writing {safe_key!r}")
            cache_control = CACHE_CONTROL_POINTER
        else:
            if not safe_key.startswith(f"{self.releases_prefix}/"):
                raise CatalogError("CATALOG-WRITE-OUTSIDE-PREFIX", f"Non-pointer sidecar writes must live under {self.releases_prefix + '/'!r}: {safe_key!r}")
            if not if_none_match or clean_if_match is not None:
                raise CatalogError("CATALOG-REMOTE-CONFLICT", f"Immutable release artifact {safe_key!r} requires create-only if_none_match=True")
            cache_control = CACHE_CONTROL_IMMUTABLE

        payload = bytes(data)
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Key": safe_key, "Body": payload, "ContentType": content_type, "CacheControl": cache_control}
        if clean_if_match is not None:
            kwargs["IfMatch"] = clean_if_match
        if if_none_match:
            kwargs["IfNoneMatch"] = "*"
        try:
            resp = self.client.put_object(**kwargs)
        except Exception as exc:
            if _http_status_from_client_error(exc) == 412:
                raise CatalogError("CATALOG-REMOTE-CONFLICT", f"CAS precondition failed writing {safe_key}") from exc
            raise
        head = self.head_object(safe_key)
        if head.get("size") != len(payload):
            raise CatalogError("CATALOG-REMOTE-IO", f"Uploaded object {safe_key!r} failed HEAD size check ({head.get('size')} != {len(payload)})")
        etag, digest = _clean_etag(resp.get("ETag")) or head.get("etag"), sha256(payload).hexdigest()
        self.put_keys.append(safe_key)
        self.put_records.append({"key": safe_key, "etag": etag, "sha256": digest, "bytes": len(payload), "content_type": content_type, "cache_control": cache_control, "if_match": clean_if_match, "if_none_match": if_none_match})
        return {"key": safe_key, "etag": etag, "sha256": digest, "bytes": len(payload), "cacheControl": cache_control}

    def delete_object(self, key: str) -> None:
        raise CatalogError("CATALOG-READONLY-DELETE", f"DDK sidecar storage is strictly additive; refusing delete of {key!r}")


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        return None


class AnonymousPublicFetcher:
    """No-redirect anonymous HTTPS/HTTP fetcher with explicit ``User-Agent`` propagation."""

    thread_safe = True

    def __init__(self, public_base_url: str = DEFAULT_PUBLIC_BASE_URL, *, user_agent: str = SIDECAR_USER_AGENT, timeout: float = 30.0, allow_insecure_http: bool = False) -> None:
        self.public_base_url = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
        self.user_agent = (user_agent or "").strip() or SIDECAR_USER_AGENT
        self.timeout, self.allow_insecure_http = float(timeout), bool(allow_insecure_http)
        handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
        if self.allow_insecure_http:
            handlers.insert(0, urllib.request.ProxyHandler({}))
        self._opener = urllib.request.build_opener(*handlers)

    def url_for_key(self, rel_key: str) -> str:
        safe_key = _safe_rel_path(rel_key, allow_equals=True)
        url = f"{self.public_base_url}/{safe_key}"
        if not url.startswith(self.public_base_url + "/"):
            raise CatalogError("CATALOG-REMOTE-IO", f"Key {rel_key!r} escaped public_base_url")
        return url

    def _open(self, url: str, *, method: str, headers: dict[str, str], on_404_missing: bool = False) -> tuple[int, Any, bytes]:
        clean_url = _validate_http_url(url, allow_insecure_http=self.allow_insecure_http, allow_path=True)
        try:
            with self._opener.open(urllib.request.Request(clean_url, method=method, headers=headers), timeout=self.timeout) as resp:
                status = getattr(resp, "status", 200)
                if status in {301, 302, 303, 307, 308}:
                    raise CatalogError("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {status} redirect for {clean_url}")
                if method == "HEAD":
                    return status, resp.headers, b""
                if "Range" in headers:
                    if status != 206:
                        raise CatalogError("CATALOG-REMOTE-INCOMPLETE", f"Expected HTTP 206 Partial Content for range read of {clean_url}, got HTTP {status}")
                    start, end = (int(x) for x in headers["Range"].removeprefix("bytes=").split("-", 1))
                    size = end - start + 1
                    crange = resp.headers.get("Content-Range") or ""
                    body = resp.read(size + 1)
                    if not crange.startswith(f"bytes {start}-{end}/") or len(body) != size:
                        raise CatalogError("CATALOG-REMOTE-INCOMPLETE", f"Unexpected HTTP range for {clean_url}: {crange!r}")
                    return status, resp.headers, body
                return status, resp.headers, resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code in {301, 302, 303, 307, 308}:
                raise CatalogError("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {exc.code} redirect for {clean_url}") from exc
            if on_404_missing and exc.code == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing (HTTP 404): {clean_url}") from exc
            err = CatalogError("CATALOG-REMOTE-IO", f"HTTP {exc.code} on {method} {clean_url}")
            setattr(err, "http_status", exc.code)
            raise err from exc
        except urllib.error.URLError as exc:
            raise CatalogError("CATALOG-REMOTE-IO", f"Failed {method} {clean_url}: {exc.reason}") from exc

    def fetch_url(self, url: str, *, byte_range: tuple[int, int] | None = None) -> tuple[bytes, str | None]:
        headers = {"User-Agent": self.user_agent, "Cache-Control": "no-cache", "Accept-Encoding": "identity"}
        if byte_range is not None:
            start, end = byte_range
            if not _is_non_bool_int(start) or not _is_non_bool_int(end) or start < 0 or end < start:
                raise ValueError(f"Invalid byte_range: {byte_range!r}")
            headers["Range"] = f"bytes={start}-{end}"
        _, resp_headers, body = self._open(url, method="GET", headers=headers)
        return body, _clean_etag(resp_headers.get("ETag"))

    def head_url(self, url: str) -> dict[str, Any]:
        clean_url = _validate_http_url(url, allow_insecure_http=self.allow_insecure_http, allow_path=True)
        status, hdrs, _ = self._open(clean_url, method="HEAD", headers={"User-Agent": self.user_agent, "Accept-Encoding": "identity"}, on_404_missing=True)
        if status not in {200, 206}:
            err = CatalogError("CATALOG-REMOTE-IO", f"HTTP {status} on HEAD {clean_url}")
            setattr(err, "http_status", status)
            raise err
        raw_len = hdrs.get("Content-Length")
        return {"url": clean_url, "status": status, "etag": _clean_etag(hdrs.get("ETag")), "size": int(raw_len) if raw_len is not None and raw_len.isdigit() else None, "contentType": hdrs.get("Content-Type")}

    def head_key(self, rel_key: str) -> dict[str, Any]:
        safe_key = _safe_rel_path(rel_key, allow_equals=True)
        meta = self.head_url(self.url_for_key(safe_key))
        return {"key": safe_key, "etag": meta["etag"], "size": meta["size"], "contentType": meta["contentType"]}

    def get_range(self, rel_key: str, start: int, end: int) -> bytes:
        try:
            return self.fetch_url(self.url_for_key(rel_key), byte_range=(start, end))[0]
        except Exception as exc:
            if getattr(exc, "http_status", None) == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {rel_key}") from exc
            raise

    def __call__(self, rel_key: str) -> tuple[bytes, str | None]:
        return self.fetch_url(self.url_for_key(rel_key))


class PublicHttpReadOnlyStorage:
    """Read-only ``ObjectStoragePort`` over anonymous public HTTPS for dry-runs and Range parity checks."""

    thread_safe = True

    def __init__(self, fetcher: AnonymousPublicFetcher) -> None:
        self.fetcher = fetcher

    def head_object(self, key: str) -> dict[str, Any]:
        return self.fetcher.head_key(key)

    def get_bytes(self, key: str, *, byte_range: tuple[int, int] | None = None, if_match: str | None = None) -> bytes:
        safe_key = _safe_rel_path(key, allow_equals=True)
        if byte_range is not None:
            if byte_range[1] - byte_range[0] + 1 > MAX_PARQUET_FOOTER_BYTES:
                raise SidecarError(f"Parquet range exceeds {MAX_PARQUET_FOOTER_BYTES}-byte budget for {safe_key}")
            return self.fetcher.get_range(safe_key, byte_range[0], byte_range[1])
        try:
            return self.fetcher(safe_key)[0]
        except Exception as exc:
            if getattr(exc, "http_status", None) == 404:
                raise CatalogError("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            raise

    def put_bytes(self, key: str, data: bytes, *, content_type: str = "application/octet-stream", if_match: str | None = None, if_none_match: bool = False) -> dict[str, Any]:
        raise CatalogError("CATALOG-READONLY-DRYRUN", f"Read-only dry-run storage forbids writes (refused PUT {key!r})")


@dataclass(frozen=True, slots=True)
class ValidatedPublicTablePart:
    part_id: str
    remote_key: str
    url: str
    sha256: str
    size: int
    rows: int
    row_groups: int
    partition_values: Mapping[str, str] = field(default_factory=dict)
    local_path: Path | None = None


@dataclass(frozen=True, slots=True)
class ValidatedPublicTable:
    table_name: str
    meta: PublicTableMeta
    remote_key: str
    url: str
    sha256: str
    size: int
    rows: int
    row_groups: int
    sort_key: tuple[str, ...]
    local_path: Path | None = None
    partition_keys: tuple[str, ...] = ()
    parts: tuple[ValidatedPublicTablePart, ...] = ()


@dataclass(frozen=True, slots=True)
class ValidatedPublication:
    release_id: str
    lock_sha256: str
    published_at: str
    base_url: str
    prefix: str
    public_base_url: str
    privacy_audit: Mapping[str, Any]
    tables: Mapping[str, ValidatedPublicTable]
    raw_manifest: Mapping[str, Any]
    schema_version: str = pp.SCHEMA_VERSION


def _validate_release_url(
    raw_url: Any, *, clean_origin: str, req_prefix: str, label: str, allow_insecure_http: bool, allow_equals: bool = False, suffix: str | None = None
) -> tuple[str, str]:
    try:
        clean_url = _validate_http_url(str(raw_url or "").strip(), allow_insecure_http=allow_insecure_http, allow_path=True)
    except ValueError as exc:
        raise SidecarError(f"Fail-closed URL refusal: {label}.url: {exc}") from exc
    if not clean_url.startswith(req_prefix):
        raise SidecarError(f"Fail-closed URL refusal: {label}.url {clean_url!r} must start with {req_prefix!r}")
    if suffix is not None and not clean_url.endswith(suffix):
        raise SidecarError(f"{label}.url {clean_url!r} must end with {suffix!r}")
    try:
        rkey = _safe_rel_path(clean_url[len(clean_origin) + 1 :], label=f"{label}.remote_key", allow_equals=allow_equals)
    except ValueError as exc:
        raise SidecarError(f"Fail-closed URL refusal: {exc}") from exc
    if not rkey.startswith("spicyentities/releases/"):
        raise SidecarError(f"{label} remote_key {rkey!r} must stay under 'spicyentities/releases/'")
    return clean_url, rkey


def _validate_rel_path(raw_path: Any, *, label: str, allow_equals: bool = False, suffix: str | None = None) -> str:
    try:
        rel = _safe_rel_path(raw_path if isinstance(raw_path, str) else "", label=label, allow_equals=allow_equals)
    except ValueError as exc:
        raise SidecarError(f"Invalid {label}: {exc}") from exc
    if not rel.startswith("releases/") or (suffix is not None and not rel.endswith(suffix)):
        raise SidecarError(f"{label} {rel!r} must stay under 'releases/'" + (f" and end with {suffix!r}" if suffix else ""))
    return rel


def _validate_file_pin(
    entry: Any, *, label: str, suffix: str, clean_origin: str, req_prefix: str, allow_insecure_http: bool, require_rows: bool = False, require_url: bool = False
) -> None:
    if not isinstance(entry, Mapping):
        raise SidecarError(f"{label} must be a JSON object")
    sha, size = entry.get("sha256"), entry.get("bytes")
    if not isinstance(sha, str) or not _HEX64_RE.fullmatch(sha):
        raise SidecarError(f"{label} has invalid sha256: {sha!r}")
    if not _is_non_bool_int(size) or size <= 0:
        raise SidecarError(f"{label} has invalid byte size: {size!r}")
    if require_rows and (not _is_non_bool_int(entry.get("rows")) or entry["rows"] < 0):
        raise SidecarError(f"{label} has invalid row count: {entry.get('rows')!r}")
    rel = _validate_rel_path(entry.get("path"), label=f"{label}.path", allow_equals=False, suffix=suffix)
    if require_url or "url" in entry:
        _, rkey = _validate_release_url(entry.get("url"), clean_origin=clean_origin, req_prefix=req_prefix, label=label, allow_insecure_http=allow_insecure_http, allow_equals=False, suffix=suffix)
        if rkey != f"spicyentities/{rel}":
            raise SidecarError(f"{label}.path {rel!r} disagrees with {label}.url remote_key {rkey!r}")


def validate_publication_manifest(
    manifest: Mapping[str, Any],
    *,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    public_dir: Path | None = None,
    allow_insecure_http: bool = False,
) -> ValidatedPublication:
    """Fail-closed validation of ``publication.v1.json`` or multi-part ``publication.v2.json``."""
    clean_origin = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
    if not isinstance(manifest, Mapping):
        raise SidecarError("publication manifest must be a JSON object")
    schema_version = manifest.get("schemaVersion")
    if schema_version not in SUPPORTED_PUBLICATION_SCHEMAS:
        raise SidecarError(f"Unsupported publication schemaVersion {schema_version!r}; expected {pp.SCHEMA_VERSION!r} or {PUBLICATION_V2_SCHEMA_VERSION!r}")
    is_v2 = schema_version == PUBLICATION_V2_SCHEMA_VERSION

    audit = manifest.get("privacyAudit")
    if not isinstance(audit, Mapping) or audit.get("passed") is not True:
        raise SidecarError("Fail-closed privacy refusal: publication manifest is missing privacyAudit.passed == true")
    if manifest.get("searchEntities") is not None and audit.get("searchEntitiesAudited") is not True:
        raise SidecarError(
            "Fail-closed privacy refusal: publication manifest includes searchEntities but privacyAudit.searchEntitiesAudited != true"
        )
    release_id, lock_sha256 = manifest.get("releaseId"), manifest.get("lockSha256")
    if not isinstance(release_id, str) or not release_id.strip():
        raise SidecarError("publication manifest missing valid releaseId")
    if not isinstance(lock_sha256, str) or not _HEX64_RE.fullmatch(lock_sha256):
        raise SidecarError(f"publication manifest has invalid lockSha256: {lock_sha256!r}")
    eff_published_at = _format_utc_timestamp(_parse_utc_timestamp(str(manifest.get("publishedAt") or ""), label="publishedAt"))

    raw_tables = manifest.get("tables")
    if not isinstance(raw_tables, Mapping) or not raw_tables:
        raise SidecarError("publication manifest missing non-empty tables mapping")
    expected_specs = pp.publication_tables(release_id)
    expected_names = {s.name for s in expected_specs}
    for name in sorted(raw_tables):
        if _is_forbidden_table_name(name):
            raise SidecarError(f"Fail-closed privacy refusal: forbidden internal/quarantine table {name!r} in publication manifest")
        if name not in expected_names:
            raise SidecarError(f"Fail-closed privacy refusal: non-allowlisted table {name!r} in publication manifest")
    if missing := sorted(expected_names - set(raw_tables)):
        raise SidecarError(f"publication manifest is missing required public table(s): {', '.join(missing)}")

    req_prefix = f"{clean_origin}/spicyentities/releases/"
    resolved_dir = Path(public_dir).resolve(strict=True) if public_dir is not None else None
    validated_tables: dict[str, ValidatedPublicTable] = {}

    for spec in expected_specs:
        name, entry = spec.name, raw_tables[spec.name]
        if not isinstance(entry, Mapping):
            raise SidecarError(f"Table entry {name!r} must be a JSON object")
        if entry.get("audience") != "publishable":
            raise SidecarError(f"Fail-closed privacy refusal: table {name!r} has audience={entry.get('audience')!r}, expected 'publishable'")
        t_bytes, t_rows = entry.get("bytes"), entry.get("rows")
        if not _is_non_bool_int(t_bytes) or t_bytes <= 0:
            raise SidecarError(f"Table {name!r} has invalid byte size: {t_bytes!r}")
        if not _is_non_bool_int(t_rows) or t_rows < 0:
            raise SidecarError(f"Table {name!r} has invalid row count: {t_rows!r}")
        sort_key = tuple(str(k) for k in (entry.get("sortKey") or spec.sort_keys))

        if is_v2:
            raw_pkeys = entry.get("partitionKeys", [])
            if not isinstance(raw_pkeys, list) or not all(isinstance(k, str) and k.strip() for k in raw_pkeys) or len(set(raw_pkeys)) != len(raw_pkeys):
                raise SidecarError(f"Table {name!r} has invalid partitionKeys: {raw_pkeys!r}")
            partition_keys = tuple(raw_pkeys)
            raw_parts = entry.get("parts")
            if not isinstance(raw_parts, list) or not raw_parts:
                raise SidecarError(f"Table {name!r} in publication.v2 must declare non-empty parts[]")
        else:
            partition_keys = ()
            raw_parts = [{
                "partId": "single",
                "partitionValues": {},
                "path": entry.get("path"),
                "url": entry.get("url"),
                "sha256": entry.get("sha256"),
                "bytes": t_bytes,
                "rows": t_rows,
                "rowGroups": entry.get("rowGroups", 1),
            }]

        parts: list[ValidatedPublicTablePart] = []
        seen_ids: set[str] = set()
        seen_pvals: set[tuple[tuple[str, str], ...]] = set()
        seen_rkeys: set[str] = set()
        expected_pkey_set = set(partition_keys)
        for idx, part in enumerate(raw_parts):
            if not isinstance(part, Mapping):
                raise SidecarError(f"Table {name!r}.parts[{idx}] must be a JSON object")
            pid, p_sha, p_bytes, p_rows = part.get("partId"), part.get("sha256"), part.get("bytes"), part.get("rows")
            if not isinstance(pid, str) or not pid.strip() or pid in seen_ids:
                raise SidecarError(f"Table {name!r}.parts[{idx}] has missing or duplicate partId: {pid!r}")
            seen_ids.add(pid)
            if not isinstance(p_sha, str) or not _HEX64_RE.fullmatch(p_sha):
                raise SidecarError(f"Table {name!r} has invalid sha256: {p_sha!r}")
            if not _is_non_bool_int(p_bytes) or p_bytes <= 0 or not _is_non_bool_int(p_rows) or p_rows < 0:
                raise SidecarError(f"Table {name!r}.parts[{idx}] has invalid bytes/rows")
            raw_pvals = part.get("partitionValues", {})
            if not isinstance(raw_pvals, Mapping):
                raise SidecarError(f"Table {name!r}.parts[{idx}].partitionValues must be a JSON object")
            pvals = {str(k): str(v) for k, v in raw_pvals.items()}
            if set(pvals) != expected_pkey_set:
                raise SidecarError(f"Table {name!r}.parts[{idx}].partitionValues keys {sorted(pvals)} != {sorted(expected_pkey_set)}")
            pv_key = tuple(sorted(pvals.items()))
            if pv_key in seen_pvals:
                raise SidecarError(f"Table {name!r} has duplicate partitionValues {pvals!r} across parts[]")
            seen_pvals.add(pv_key)
            allow_eq = is_v2
            suffix = f"/{name}.parquet" if (not partition_keys and len(raw_parts) == 1) else ".parquet"
            p_url, p_rkey = _validate_release_url(part.get("url"), clean_origin=clean_origin, req_prefix=req_prefix, label=f"table {name!r}", allow_insecure_http=allow_insecure_http, allow_equals=allow_eq, suffix=suffix)
            if p_rkey in seen_rkeys:
                raise SidecarError(f"Table {name!r} has duplicate remote_key {p_rkey!r}")
            seen_rkeys.add(p_rkey)
            if is_v2:
                p_rel = _validate_rel_path(part.get("path"), label=f"{name}.parts[{idx}].path", allow_equals=True, suffix=suffix)
                if p_rkey != f"spicyentities/{p_rel}":
                    raise SidecarError(f"Table {name!r}.parts[{idx}].path {p_rel!r} disagrees with url remote_key {p_rkey!r}")
            local_path: Path | None = None
            if resolved_dir is not None and isinstance(part.get("path"), str) and part["path"].strip():
                cand = (resolved_dir / _safe_rel_path(part["path"], label=f"{name}.path", allow_equals=allow_eq)).resolve()
                if not cand.is_relative_to(resolved_dir):
                    raise SidecarError(f"Local table path escapes public_dir: {part['path']!r}")
                if cand.is_file():
                    local_path = cand
            parts.append(ValidatedPublicTablePart(part_id=pid, remote_key=p_rkey, url=p_url, sha256=p_sha, size=p_bytes, rows=p_rows, row_groups=int(part.get("rowGroups") or 1), partition_values=pvals, local_path=local_path))

        if sum(p.rows for p in parts) != t_rows or sum(p.size for p in parts) != t_bytes:
            raise SidecarError(f"Table {name!r} parts totals disagree with table rows/bytes")
        top_sha = entry.get("sha256")
        if top_sha is not None and (not isinstance(top_sha, str) or not _HEX64_RE.fullmatch(top_sha)):
            raise SidecarError(f"Table {name!r} has invalid sha256: {top_sha!r}")
        if len(parts) == 1 and top_sha is not None and top_sha != parts[0].sha256:
            raise SidecarError(f"Table {name!r} top-level sha256 {top_sha!r} disagrees with part sha256 {parts[0].sha256!r}")
        t_sha = top_sha or (parts[0].sha256 if len(parts) == 1 else sha256("\n".join(f"{p.part_id}:{p.sha256}:{p.size}:{p.rows}" for p in parts).encode("utf-8")).hexdigest())
        validated_tables[name] = ValidatedPublicTable(
            table_name=name, meta=PUBLIC_TABLE_META[name], remote_key=parts[0].remote_key, url=parts[0].url,
            sha256=t_sha, size=t_bytes, rows=t_rows, row_groups=sum(p.row_groups for p in parts),
            sort_key=sort_key, local_path=parts[0].local_path if len(parts) == 1 else None,
            partition_keys=partition_keys, parts=tuple(parts),
        )

    if (se := manifest.get("searchEntities")) is not None:
        if not isinstance(se, Mapping):
            raise SidecarError("publication searchEntities must be a JSON object")
        if se.get("audience") != "publishable":
            raise SidecarError(f"Fail-closed privacy refusal: searchEntities has audience={se.get('audience')!r}, expected 'publishable'")
        if not _is_non_bool_int(se.get("bytes")) or se["bytes"] <= 0 or not _is_non_bool_int(se.get("rows")) or se["rows"] < 0:
            raise SidecarError("searchEntities has invalid bytes/rows")
        raw_sources: list[str] | None = None
        if "sources" in se:
            cand_sources = se["sources"]
            if not isinstance(cand_sources, list) or not cand_sources or not all(isinstance(s, str) for s in cand_sources):
                raise SidecarError("searchEntities.sources must be a non-empty list of source IDs")
            if len(set(cand_sources)) != len(cand_sources):
                raise SidecarError(f"searchEntities.sources contains duplicate source ID(s): {cand_sources!r}")
            for src in cand_sources:
                if _is_forbidden_table_name(src) or src not in pp.SEARCH_ENTITIES_SOURCES:
                    raise SidecarError(f"Fail-closed privacy refusal: disallowed searchEntities source {src!r}")
            raw_sources = cand_sources
        raw_enc: Mapping[str, Any] | None = None
        if "keyEncoding" in se:
            cand_enc = se["keyEncoding"]
            if not isinstance(cand_enc, Mapping) or not cand_enc:
                raise SidecarError(f"searchEntities.keyEncoding must be a non-empty JSON object, got {cand_enc!r}")
            for src, enc in cand_enc.items():
                if not isinstance(src, str) or _is_forbidden_table_name(src) or src not in pp.SEARCH_ENTITIES_SOURCES:
                    raise SidecarError(
                        f"Fail-closed privacy refusal: disallowed searchEntities.keyEncoding key {src!r}"
                    )
                expected_enc = pp.SEARCH_ENTITIES_KEY_ENCODING[src]
                if enc != expected_enc:
                    raise SidecarError(
                        f"searchEntities.keyEncoding must be {expected_enc!r} for {src!r}, got {enc!r}"
                    )
            if raw_sources is not None and set(cand_enc) != set(raw_sources):
                raise SidecarError(f"searchEntities.keyEncoding keys {sorted(cand_enc)} != searchEntities.sources {sorted(raw_sources)}")
            raw_enc = cand_enc
        if is_v2 and isinstance(se.get("parts"), list):
            if not se["parts"]:
                raise SidecarError("searchEntities.parts must be non-empty")
            raw_se_pkeys = se.get("partitionKeys", [])
            if not isinstance(raw_se_pkeys, list) or not all(isinstance(k, str) and k.strip() for k in raw_se_pkeys) or len(set(raw_se_pkeys)) != len(raw_se_pkeys):
                raise SidecarError(f"searchEntities has invalid partitionKeys: {raw_se_pkeys!r}")
            expected_se_pkeys = set(raw_se_pkeys)
            seen_se_ids: set[str] = set()
            seen_se_pv: set[tuple[tuple[str, str], ...]] = set()
            seen_se_rkeys: set[str] = set()
            s_rows = s_bytes = 0
            for idx, part in enumerate(se["parts"]):
                if not isinstance(part, Mapping) or not isinstance(part.get("sha256"), str) or not _HEX64_RE.fullmatch(part["sha256"]):
                    raise SidecarError(f"searchEntities.parts[{idx}] has invalid sha256")
                spid = part.get("partId")
                if not isinstance(spid, str) or not spid.strip() or spid in seen_se_ids:
                    raise SidecarError(f"searchEntities.parts[{idx}] has missing or duplicate partId: {spid!r}")
                seen_se_ids.add(spid)
                if not _is_non_bool_int(part.get("bytes")) or part["bytes"] <= 0 or not _is_non_bool_int(part.get("rows")) or part["rows"] < 0:
                    raise SidecarError(f"searchEntities.parts[{idx}] has invalid bytes/rows")
                raw_se_pv = part.get("partitionValues", {})
                if not isinstance(raw_se_pv, Mapping):
                    raise SidecarError(f"searchEntities.parts[{idx}].partitionValues must be a JSON object")
                se_pvals = {str(k): str(v) for k, v in raw_se_pv.items()}
                if set(se_pvals) != expected_se_pkeys:
                    raise SidecarError(f"searchEntities.parts[{idx}].partitionValues keys {sorted(se_pvals)} != {sorted(expected_se_pkeys)}")
                if "source_id" in se_pvals:
                    part_src = se_pvals["source_id"]
                    if (
                        not isinstance(raw_se_pv.get("source_id"), str)
                        or _is_forbidden_table_name(part_src)
                        or part_src not in pp.SEARCH_ENTITIES_SOURCES
                    ):
                        raise SidecarError(
                            f"Fail-closed privacy refusal: disallowed searchEntities.parts[{idx}] source_id {raw_se_pv.get('source_id')!r}"
                        )
                    if raw_sources is not None and part_src not in set(raw_sources):
                        raise SidecarError(
                            f"searchEntities.parts[{idx}] source_id {part_src!r} not in searchEntities.sources {sorted(raw_sources)}"
                        )
                    if raw_enc is not None and part_src not in set(raw_enc):
                        raise SidecarError(
                            f"searchEntities.parts[{idx}] source_id {part_src!r} not in searchEntities.keyEncoding {sorted(raw_enc)}"
                        )
                pv = tuple(sorted(se_pvals.items()))
                if pv in seen_se_pv:
                    raise SidecarError(f"searchEntities has duplicate partitionValues {se_pvals!r}")
                seen_se_pv.add(pv)
                sfx = f"/part-{part['sha256'][:12]}.parquet"
                _, se_rkey = _validate_release_url(part.get("url"), clean_origin=clean_origin, req_prefix=req_prefix, label=f"searchEntities.parts[{idx}]", allow_insecure_http=allow_insecure_http, allow_equals=True, suffix=sfx)
                if se_rkey in seen_se_rkeys:
                    raise SidecarError(f"searchEntities has duplicate remote_key {se_rkey!r}")
                seen_se_rkeys.add(se_rkey)
                se_rel = _validate_rel_path(part.get("path"), label=f"searchEntities.parts[{idx}].path", allow_equals=True, suffix=sfx)
                if se_rkey != f"spicyentities/{se_rel}":
                    raise SidecarError(f"searchEntities.parts[{idx}].path {se_rel!r} disagrees with url remote_key {se_rkey!r}")
                s_rows += part["rows"]
                s_bytes += part["bytes"]
            if s_rows != se["rows"] or s_bytes != se["bytes"]:
                raise SidecarError("searchEntities parts totals disagree with top-level rows/bytes")
        else:
            se_sha = se.get("sha256")
            if not isinstance(se_sha, str) or not _HEX64_RE.fullmatch(se_sha):
                raise SidecarError(f"searchEntities has invalid sha256: {se_sha!r}")
            sfx = f"/{pp.SEARCH_ENTITIES_DIR}/part-{se_sha[:12]}.parquet"
            _, se_rkey = _validate_release_url(se.get("url"), clean_origin=clean_origin, req_prefix=req_prefix, label="searchEntities", allow_insecure_http=allow_insecure_http, allow_equals=False, suffix=sfx)
            if "path" in se:
                se_rel = _validate_rel_path(se.get("path"), label="searchEntities.path", allow_equals=False, suffix=sfx)
                if se_rkey != f"spicyentities/{se_rel}":
                    raise SidecarError(f"searchEntities.path {se_rel!r} disagrees with url remote_key {se_rkey!r}")
        if "datasetManifest" in se:
            _validate_file_pin(se.get("datasetManifest"), label="searchEntities.datasetManifest", suffix=f"/{pp.SEARCH_ENTITIES_DIR}/{pp.SEARCH_ENTITIES_DATASET_FILENAME}", clean_origin=clean_origin, req_prefix=req_prefix, allow_insecure_http=allow_insecure_http)

    if (cl := manifest.get("coverageLedger")) is not None:
        _validate_file_pin(cl, label="coverageLedger", suffix=f"/{pp.COVERAGE_LEDGER_FILENAME}", clean_origin=clean_origin, req_prefix=req_prefix, allow_insecure_http=allow_insecure_http)

    if is_v2 and (ga := manifest.get("graphArtifacts")) is not None:
        if not isinstance(ga, Mapping) or ga.get("audience") != "publishable":
            raise SidecarError("Fail-closed privacy refusal: graphArtifacts must be a publishable JSON object")
        allowed_ga_keys = {"audience", "topology", "nodes", "familyShards", "active"}
        if unknown_ga := sorted(set(ga) - allowed_ga_keys):
            raise SidecarError(f"Fail-closed privacy refusal: disallowed graphArtifacts key(s): {', '.join(unknown_ga)}")
        for gkey, gfile in (("topology", "graph_topology.parquet"), ("nodes", "graph_nodes.parquet")):
            gitem = ga.get(gkey)
            _validate_file_pin(gitem, label=f"graphArtifacts.{gkey}", suffix=f"/{gfile}", clean_origin=clean_origin, req_prefix=req_prefix, allow_insecure_http=allow_insecure_http, require_rows=True, require_url=True)
            if resolved_dir is not None and isinstance(gitem, Mapping) and isinstance(gitem.get("path"), str):
                cur_gpath = resolved_dir
                for seg in _safe_rel_path(gitem["path"], label=f"graphArtifacts.{gkey}.path", allow_equals=False).split("/"):
                    cur_gpath = cur_gpath / seg
                    if cur_gpath.is_symlink():
                        raise SidecarError(f"Local graphArtifacts.{gkey}.path traverses or targets a symlink: {gitem['path']!r}")
        if "active" in ga:
            raw_active = ga["active"]
            if not isinstance(raw_active, Mapping):
                raise SidecarError("graphArtifacts.active must be a JSON object")
            if unknown_act := sorted(set(raw_active) - {"topology", "nodes"}):
                raise SidecarError(
                    f"Fail-closed privacy refusal: disallowed graphArtifacts.active key(s): {', '.join(unknown_act)}"
                )
            for akey, afile in (("topology", "graph_topology_active.parquet"), ("nodes", "graph_nodes_active.parquet")):
                aitem = raw_active.get(akey)
                if not isinstance(aitem, Mapping):
                    raise SidecarError(f"graphArtifacts.active.{akey} must be a JSON object")
                if "audience" in aitem and aitem["audience"] != "publishable":
                    raise SidecarError(
                        f"Fail-closed privacy refusal: graphArtifacts.active.{akey}.audience != 'publishable'"
                    )
                _validate_file_pin(
                    aitem,
                    label=f"graphArtifacts.active.{akey}",
                    suffix=f"/{afile}",
                    clean_origin=clean_origin,
                    req_prefix=req_prefix,
                    allow_insecure_http=allow_insecure_http,
                    require_rows=True,
                    require_url=True,
                )
                if resolved_dir is not None and isinstance(aitem.get("path"), str):
                    cur_apath = resolved_dir
                    for seg in _safe_rel_path(aitem["path"], label=f"graphArtifacts.active.{akey}.path", allow_equals=False).split("/"):
                        cur_apath = cur_apath / seg
                        if cur_apath.is_symlink():
                            raise SidecarError(
                                f"Local graphArtifacts.active.{akey}.path traverses or targets a symlink: {aitem['path']!r}"
                            )
        if "familyShards" in ga:
            raw_shards = ga["familyShards"]
            if not isinstance(raw_shards, Mapping) or not raw_shards:
                raise SidecarError("graphArtifacts.familyShards must be a non-empty JSON object")
            for fam_key, fam_entry in raw_shards.items():
                if not isinstance(fam_key, str) or fam_key not in pp.GRAPH_FAMILY_SHARD_FILENAMES:
                    raise SidecarError(
                        f"Fail-closed privacy refusal: disallowed graphArtifacts.familyShards key {fam_key!r}"
                    )
                if not isinstance(fam_entry, Mapping):
                    raise SidecarError(f"graphArtifacts.familyShards.{fam_key} must be a JSON object")
                if "audience" in fam_entry and fam_entry["audience"] != "publishable":
                    raise SidecarError(
                        f"Fail-closed privacy refusal: graphArtifacts.familyShards.{fam_key}.audience != 'publishable'"
                    )
                fam_suffix = f"/{pp.GRAPH_FAMILY_SHARDS_DIR}/{pp.GRAPH_FAMILY_SHARD_FILENAMES[fam_key]}"
                _validate_file_pin(
                    fam_entry,
                    label=f"graphArtifacts.familyShards.{fam_key}",
                    suffix=fam_suffix,
                    clean_origin=clean_origin,
                    req_prefix=req_prefix,
                    allow_insecure_http=allow_insecure_http,
                    require_rows=True,
                    require_url=True,
                )
                if fam_entry["bytes"] > pp.GRAPH_FAMILY_SHARD_MAX_BYTES:
                    raise SidecarError(
                        f"graphArtifacts.familyShards.{fam_key}.bytes ({fam_entry['bytes']}) exceeds "
                        f"max family shard cap ({pp.GRAPH_FAMILY_SHARD_MAX_BYTES})"
                    )
                if resolved_dir is not None and isinstance(fam_entry.get("path"), str):
                    cur_fpath = resolved_dir
                    for seg in _safe_rel_path(fam_entry["path"], label=f"graphArtifacts.familyShards.{fam_key}.path", allow_equals=False).split("/"):
                        cur_fpath = cur_fpath / seg
                        if cur_fpath.is_symlink():
                            raise SidecarError(
                                f"Local graphArtifacts.familyShards.{fam_key}.path traverses or targets a symlink: {fam_entry['path']!r}"
                            )

    if is_v2 and (dt := manifest.get("derivedTables")) is not None:
        if not isinstance(dt, Mapping) or dt.get("audience") != "publishable":
            raise SidecarError("Fail-closed privacy refusal: derivedTables must be a publishable JSON object")
        allowed_dt_keys = {"audience", *pp.DERIVED_TABLE_FILENAMES.keys()}
        if unknown_dt := sorted(set(dt) - allowed_dt_keys):
            raise SidecarError(f"Fail-closed privacy refusal: disallowed derivedTables key(s): {', '.join(unknown_dt)}")
        present_dkeys = [dkey for dkey in pp.DERIVED_TABLE_FILENAMES if dkey in dt]
        if not present_dkeys:
            raise SidecarError("derivedTables must declare at least one derived table")
        for dkey in present_dkeys:
            dfile = pp.DERIVED_TABLE_FILENAMES[dkey]
            ditem = dt[dkey]
            if not isinstance(ditem, Mapping):
                raise SidecarError(f"derivedTables.{dkey} must be a JSON object")
            if ditem.get("assertionBasis") != "derived":
                raise SidecarError(f"Fail-closed privacy refusal: derivedTables.{dkey}.assertionBasis != 'derived'")
            if not isinstance(ditem.get("methodVersion"), str) or not ditem["methodVersion"].strip():
                raise SidecarError(f"derivedTables.{dkey} missing valid methodVersion")
            _validate_file_pin(ditem, label=f"derivedTables.{dkey}", suffix=f"/{dfile}", clean_origin=clean_origin, req_prefix=req_prefix, allow_insecure_http=allow_insecure_http, require_rows=True, require_url=True)
            if resolved_dir is not None and isinstance(ditem.get("path"), str):
                cur_dpath = resolved_dir
                for seg in _safe_rel_path(ditem["path"], label=f"derivedTables.{dkey}.path", allow_equals=False).split("/"):
                    cur_dpath = cur_dpath / seg
                    if cur_dpath.is_symlink():
                        raise SidecarError(f"Local derivedTables.{dkey}.path traverses or targets a symlink: {ditem['path']!r}")

    if is_v2 and (pd := manifest.get("powerDiff")) is not None:
        if not isinstance(pd, Mapping) or pd.get("audience") != "publishable":
            raise SidecarError("Fail-closed privacy refusal: powerDiff must be a publishable JSON object")
        allowed_pd_keys = {"audience", "latest", "index", "history"}
        if unknown_pd := sorted(set(pd) - allowed_pd_keys):
            raise SidecarError(f"Fail-closed privacy refusal: disallowed powerDiff key(s): {', '.join(unknown_pd)}")
        rel_pfx_clean = str(manifest.get("prefix") or "").strip("/")

        def _validate_pd_json_pin(entry: Any, *, label: str, required_suffix: str = ".json") -> None:
            if not isinstance(entry, Mapping):
                raise SidecarError(f"{label} must be a JSON object")
            if "audience" in entry and entry["audience"] != "publishable":
                raise SidecarError(f"Fail-closed privacy refusal: {label}.audience != 'publishable'")
            sha = entry.get("sha256")
            if not isinstance(sha, str) or not _HEX64_RE.fullmatch(sha):
                raise SidecarError(f"{label} has invalid sha256: {sha!r}")
            size = entry.get("bytes")
            if not _is_non_bool_int(size) or size <= 0 or size > pp.MAX_POWER_DIFF_JSON_BYTES:
                raise SidecarError(f"{label} has invalid byte size: {size!r}")
            raw_path = entry.get("path")
            try:
                rel = _safe_rel_path(raw_path if isinstance(raw_path, str) else "", label=f"{label}.path", allow_equals=False)
            except ValueError as exc:
                raise SidecarError(f"Invalid {label}.path: {exc}") from exc
            allowed_prefixes = (f"{rel_pfx_clean}/", f"{pp.POWER_DIFF_DIR}/") if rel_pfx_clean else (f"{pp.POWER_DIFF_DIR}/",)
            if not rel.startswith(allowed_prefixes) or not rel.endswith(required_suffix):
                raise SidecarError(
                    f"{label}.path {rel!r} must stay under {allowed_prefixes!r} and end with {required_suffix!r}"
                )
            try:
                clean_url = _validate_http_url(str(entry.get("url") or "").strip(), allow_insecure_http=allow_insecure_http, allow_path=True)
            except ValueError as exc:
                raise SidecarError(f"Fail-closed URL refusal: {label}.url: {exc}") from exc
            expected_url = f"{clean_origin}/spicyentities/{rel}"
            if clean_url != expected_url:
                raise SidecarError(f"Fail-closed URL refusal: {label}.url {clean_url!r} != {expected_url!r}")
            for camel_k, snake_k in (("prevReleaseId", "prev_release_id"), ("currReleaseId", "curr_release_id")):
                vals: list[str] = []
                for k in (camel_k, snake_k):
                    if k in entry:
                        v = entry[k]
                        if not isinstance(v, str) or not v.strip() or any(ord(ch) < 32 or ch.isspace() for ch in v):
                            raise SidecarError(f"Invalid {label}.{k}: {v!r}")
                        vals.append(v.strip())
                if len(vals) == 2 and vals[0] != vals[1]:
                    raise SidecarError(f"Conflicting {label}.{camel_k} and {label}.{snake_k}")
            if resolved_dir is not None:
                cur_p = resolved_dir
                for seg in rel.split("/"):
                    cur_p = cur_p / seg
                    if cur_p.is_symlink():
                        raise SidecarError(f"Local {label}.path traverses or targets a symlink: {rel!r}")
                if not cur_p.resolve().is_relative_to(resolved_dir):
                    raise SidecarError(f"Local {label}.path escapes public_dir: {rel!r}")

        has_any_pd = False
        if "latest" in pd:
            _validate_pd_json_pin(pd["latest"], label="powerDiff.latest")
            has_any_pd = True
        if "index" in pd:
            _validate_pd_json_pin(pd["index"], label="powerDiff.index", required_suffix="/index.json")
            has_any_pd = True
        if "history" in pd:
            raw_hist = pd["history"]
            if isinstance(raw_hist, (list, tuple)):
                if len(raw_hist) > pp.MAX_POWER_DIFF_HISTORY:
                    raise SidecarError(f"powerDiff.history exceeds max entries ({pp.MAX_POWER_DIFF_HISTORY})")
                for idx, hitem in enumerate(raw_hist):
                    _validate_pd_json_pin(hitem, label=f"powerDiff.history[{idx}]")
                if raw_hist:
                    has_any_pd = True
            elif isinstance(raw_hist, Mapping):
                if len(raw_hist) > pp.MAX_POWER_DIFF_HISTORY:
                    raise SidecarError(f"powerDiff.history exceeds max entries ({pp.MAX_POWER_DIFF_HISTORY})")
                for hkey, hitem in raw_hist.items():
                    _validate_pd_json_pin(hitem, label=f"powerDiff.history[{hkey!r}]")
                if raw_hist:
                    has_any_pd = True
            else:
                raise SidecarError("powerDiff.history must be a list or JSON object")
        if not has_any_pd:
            raise SidecarError("powerDiff must declare at least one of latest, index, or non-empty history")

    return ValidatedPublication(
        release_id=release_id.strip(), lock_sha256=lock_sha256, published_at=eff_published_at,
        base_url=str(manifest.get("baseUrl") or f"{clean_origin}/spicyentities").rstrip("/"),
        prefix=str(manifest.get("prefix") or "").strip("/"), public_base_url=clean_origin,
        privacy_audit=dict(audit), tables=validated_tables, raw_manifest=dict(manifest), schema_version=schema_version,
    )


def _disclosed_field_paths(properties: Sequence[Mapping[str, Any]]) -> list[list[dict[str, Any]]]:
    paths: list[list[dict[str, Any]]] = []
    def _walk(node: Mapping[str, Any], prefix: list[dict[str, Any]]) -> None:
        paths.append(prefix)
        logical = str(node.get("logicalType") or "").lower()
        if logical == "object" and isinstance(node.get("properties"), Sequence):
            for child in node["properties"]:
                if isinstance(child, Mapping) and "name" in child:
                    _walk(child, [*prefix, {"field": str(child["name"])}])
        elif logical == "array" and isinstance(node.get("items"), Mapping):
            _walk(node["items"], [*prefix, {"each": True}])
    for prop in properties:
        if isinstance(prop, Mapping) and "name" in prop:
            _walk(prop, [{"field": str(prop["name"])}])
    return paths


_PUBLIC_SUPPLEMENTAL_CONCEPTS: Mapping[tuple[str, str], tuple[str, str, str]] = {
    ("witness_appearance_decisions", "lda_lobbyist_id"): ("urn:ddk:lobbying:concept:lda-lobbyist-id", "identifier", "Senate Lobbying Disclosure Act identifier for a registered individual lobbyist."),
    ("witness_appearance_decisions", "meeting_event_id"): ("urn:ddk:legislative:concept:event-id", "identifier", "Congress.gov identifier for a congressional meeting or hearing."),
    ("witness_appearance_decisions", "house_event_id"): ("urn:ddk:legislative:concept:event-id", "identifier", "Congress.gov identifier for a congressional meeting or hearing."),
    ("organization_crosswalk", "agency_id"): ("urn:ddk:regulatory:concept:federal-register-agency", "identifier", "Agency slug as represented by the Federal Register's agency registry."),
    ("federal_agencies", "agency_id"): ("urn:ddk:regulatory:concept:federal-register-agency", "identifier", "Agency slug as represented by the Federal Register's agency registry."),
}
_ARROW_PHYS: Mapping[str, str] = {"string": "utf8", "integer": "int64", "number": "float64", "boolean": "bool", "date": "date32", "timestamp": "timestamp<microsecond,UTC>"}


def _convert_property_for_public_odcs(prop: Mapping[str, Any], defs: Mapping[str, Mapping[str, Any]], *, table_name: str = "") -> dict[str, Any]:
    out = deepcopy(dict(prop))
    logical = out.get("logicalType")
    if logical in _ARROW_PHYS:
        out["physicalType"] = _ARROW_PHYS[logical]
    elif logical == "array":
        if isinstance(raw_items := out.get("items"), Mapping):
            items = _convert_property_for_public_odcs(raw_items, defs)
            out["items"] = items
            item_phys = items.get("physicalType")
            out["physicalType"] = f"list<{item_phys.strip()}>" if isinstance(item_phys, str) and item_phys.strip() else "list"
        else:
            out["physicalType"] = "list"
    cprops = [deepcopy(cp) for cp in (out.get("customProperties") or ()) if isinstance(cp, Mapping)]
    seen = {cp.get("property") for cp in cprops if cp.get("vendor") == "ddk" and isinstance(cp.get("property"), str)}
    for item in out.get("authoritativeDefinitions") or ():
        if isinstance(item, Mapping) and item.get("type") == "definition" and str(item.get("url") or "").strip().startswith("../definitions/"):
            def_doc = defs.get(str(item["url"]).strip().removeprefix("../definitions/"))
            if def_doc is None:
                continue
            if "conceptDescription" not in seen and isinstance(def_doc.get("description"), str):
                cprops.append({"vendor": "ddk", "property": "conceptDescription", "value": def_doc["description"].strip()})
                seen.add("conceptDescription")
            for cp in def_doc.get("customProperties") or ():
                if isinstance(cp, Mapping) and cp.get("vendor") == "ddk" and isinstance(cp.get("property"), str) and cp["property"] not in seen:
                    cprops.append(deepcopy(dict(cp)))
                    seen.add(cp["property"])
    if (supp := _PUBLIC_SUPPLEMENTAL_CONCEPTS.get((table_name, str(out.get("name") or "")))) and "concept" not in seen:
        cprops.extend([{"vendor": "ddk", "property": k, "value": v} for k, v in zip(("concept", "conceptKind", "conceptDescription"), supp, strict=True)])
    out.pop("authoritativeDefinitions", None)
    if cprops:
        out["customProperties"] = cprops
    else:
        out.pop("customProperties", None)
    return out


def load_public_odcs_contracts(*, release_id: str = "", datamap_dir: Path = REPO_ROOT / "datamap", version: str = DEFAULT_VERSION) -> dict[str, dict[str, Any]]:
    """Build clean ODCS ``v3.2.0`` contracts for the hosted public tables and 13 public L1 upstream registries."""
    paths = (datamap_dir / "source/registries.odcs.json", datamap_dir / "linked/linked.odcs.json", datamap_dir / "answers/answers.odcs.json")
    if not all(p.is_file() for p in paths):
        raise SidecarError(f"Missing SpicyEntities ODCS contracts under {datamap_dir}")
    raw_schemas = {s["name"]: s for p in paths for s in (json.loads(p.read_text(encoding="utf-8")).get("schema") or ()) if isinstance(s, Mapping) and isinstance(s.get("name"), str)}
    defs_dir = datamap_dir / "definitions"
    defs = {p.name: json.loads(p.read_text(encoding="utf-8")) for p in sorted(defs_dir.glob("*.json"))} if defs_dir.is_dir() else {}
    revision = pp.seed_revision(release_id)
    introduced = {
        ("person_crosswalk", "icpsr_id"): 52, ("projected_relationships", "date_precision"): 54,
        ("entity_identifiers", "audience"): 68, ("projected_relationships", "observation_span_mismatch"): 68,
        ("person_crosswalk", "fec_candidate_ids"): 68, ("person_crosswalk", "has_multiple_fec_candidates"): 68,
        ("person_crosswalk", "icpsr_ids"): 68, ("organization_crosswalk", "regulations_gov_agency_codes"): 68,
        # J1-4 expanded person_crosswalk & organization_crosswalk columns (seed-v70+; preserves seed-v30..seed-v69)
        ("person_crosswalk", "ct_witness_appearance_key"): 70,
        ("person_crosswalk", "lda_lobbyist_id"): 70,
        ("person_crosswalk", "sec_person_cik"): 70,
        ("person_crosswalk", "ocd_person_id"): 70,
        ("person_crosswalk", "wikidata_id"): 70,
        ("person_crosswalk", "senate_nomination_id"): 70,
        ("person_crosswalk", "opm_plum_appointee_id"): 70,
        ("organization_crosswalk", "state_charter_id"): 70,
        ("organization_crosswalk", "fcc_frn"): 70,
        ("organization_crosswalk", "lei"): 70,
        ("organization_crosswalk", "cms_pac_id"): 70,
        ("organization_crosswalk", "gleif_ra_entity"): 70,
        ("organization_crosswalk", "cms_ccn"): 70,
        ("organization_crosswalk", "sec_crd"): 70,
        ("organization_crosswalk", "sec_adv_file"): 70,
        ("organization_crosswalk", "org_npi"): 70,
        ("organization_crosswalk", "bic"): 70,
        ("organization_crosswalk", "dotgov_domain"): 70,
        ("organization_crosswalk", "ofac_uid"): 70,
        ("organization_crosswalk", "ipeds_unitid"): 70,
        ("organization_crosswalk", "opeid"): 70,
        ("organization_crosswalk", "fara_reg"): 70,
        ("organization_crosswalk", "ror_id"): 70,
        ("organization_crosswalk", "fdic_cert"): 70,
        ("organization_crosswalk", "ocd_organization_id"): 70,
        ("organization_crosswalk", "epa_tri_facility_id"): 70,
        ("organization_crosswalk", "epa_frs_id"): 70,
        ("organization_crosswalk", "mic"): 70,
    }
    # Historical column spliced back strictly for immutable releases seed-v54..seed-v68.
    retired_ep_ev = {
        "name": "episode_evidence", "logicalType": "string", "physicalType": "VARCHAR",
        "description": "Publishable episodes separated by ASCII 30. Fields separated by ASCII 31 are valid_from, valid_through (blank if open), date_precision, validity_basis, asserted_by and evidence_locator.",
    }
    contracts: dict[str, dict[str, Any]] = {}
    for tname in [*(s.name for s in pp.publication_tables(release_id)), *PUBLIC_L1_SOURCE_META.keys()]:
        if tname not in raw_schemas:
            raise SidecarError(f"Public table {tname!r} missing from {datamap_dir} ODCS contracts")
        meta, raw_schema = ALL_PUBLIC_CATALOG_META[tname], raw_schemas[tname]
        raw_props = [p for p in (raw_schema.get("properties") or ()) if isinstance(p, Mapping) and (revision is None or introduced.get((tname, p["name"]), 0) <= revision)]
        if revision is not None and tname == "projected_relationships" and 54 <= revision <= 68 and not any(p.get("name") == "episode_evidence" for p in raw_props):
            idx = next((i + 1 for i, p in enumerate(raw_props) if p.get("name") == "date_precision"), len(raw_props))
            raw_props.insert(idx, retired_ep_ev)
        tags = [
            "ddk-domain:spicyentities",
            "audience:publishable",
            f"layer:{meta.layer}",
            *(() if meta.hosted_parquet else ("custody:upstream-reference",)),
            *((LINKING_TAG,) if tname in LINKING_TABLES else ()),
        ]
        contracts[tname] = {
            "apiVersion": "v3.2.0", "kind": "DataContract", "id": f"urn:spicyentities:contract:{meta.alias}",
            "version": version, "name": meta.title, "status": "active", "domain": "spicyentities",
            "description": {"purpose": meta.purpose, "usage": meta.usage, "limitations": meta.limitations},
            "tags": tags,
            "schema": [{
                "id": tname, "name": tname, "businessName": meta.title, "logicalType": "object", "physicalType": "table",
                "dataGranularityDescription": meta.row_meaning,
                "description": meta.purpose,
                "customProperties": [
                    {
                        "vendor": "spicyentities",
                        "property": "technicalNotes",
                        "value": f"{meta.technical_notes} {STATUTORY_BOUNDARIES_DISCLOSURE}",
                    }
                ],
                "tags": tags,
                "properties": [_convert_property_for_public_odcs(p, defs, table_name=tname) for p in raw_props],
            }],
        }
    return contracts


def _synthesize_concept_definitions(contracts: Mapping[str, Mapping[str, Any]], reserved_aliases: set[str]) -> list[dict[str, Any]]:
    by_iri: dict[str, dict[str, Any]] = {}
    for contract in contracts.values():
        for prop in ((contract.get("schema") or [{}])[0]).get("properties") or ():
            if not isinstance(prop, Mapping):
                continue
            iri = kind = desc = None
            exact: list[str] = []
            close: list[str] = []
            for cp in prop.get("customProperties") or ():
                if not isinstance(cp, Mapping) or cp.get("vendor") != "ddk":
                    continue
                pname, val = cp.get("property"), cp.get("value")
                if pname == "concept" and isinstance(val, str) and val.strip():
                    iri = val.strip()
                elif pname == "conceptKind" and val in {"identifier", "attribute"}:
                    kind = val
                elif pname == "conceptDescription" and isinstance(val, str) and val.strip():
                    desc = val.strip()
                elif pname in {"exactMatch", "closeMatch"}:
                    vals = [val] if isinstance(val, str) else list(val) if isinstance(val, Sequence) else []
                    (exact if pname == "exactMatch" else close).extend(v.strip() for v in vals if isinstance(v, str) and v.strip())
            if iri is not None:
                b = by_iri.setdefault(iri, {"kinds": [], "descriptions": [], "exact": set(), "close": set()})
                if kind:
                    b["kinds"].append(kind)
                if desc:
                    b["descriptions"].append(desc)
                b["exact"].update(exact)
                b["close"].update(close)
    used = set(reserved_aliases) | {"product"}
    out: list[dict[str, Any]] = []
    for iri in sorted(by_iri):
        info = by_iri[iri]
        tail = re.sub(r"[^a-z0-9-]+", "-", iri.rsplit(":", 1)[-1].lower()).strip("-") or "concept"
        alias, n = f"concept-{tail}", 2
        while alias in used:
            alias, n = f"concept-{tail}-{n}", n + 1
        used.add(alias)
        ckind = info["kinds"][0] if info["kinds"] else "attribute"
        cprops: list[dict[str, Any]] = [{"vendor": "ddk", "property": "concept", "value": iri}, {"vendor": "ddk", "property": "conceptKind", "value": ckind}]
        extra: set[str] = {iri}
        for mk in ("exactMatch", "closeMatch"):
            if info[mk.removesuffix("Match")]:
                vals = sorted(info[mk.removesuffix("Match")])
                cprops.append({"vendor": "ddk", "property": mk, "value": vals})
                extra.update(vals)
        doc = {**({"description": info["descriptions"][0]} if info["descriptions"] else {}), "customProperties": cprops}
        out.append({"alias": alias, "concept": iri, "conceptKind": ckind, "document": doc, "extra_ids": sorted(extra)})
    return out


def _attach_concept_links(contract_doc: dict[str, Any], concept_alias_by_iri: Mapping[str, str]) -> None:
    for schema_obj in contract_doc.get("schema") or ():
        if not isinstance(schema_obj, dict):
            continue
        for prop in schema_obj.get("properties") or ():
            if not isinstance(prop, dict):
                continue
            iri = next((cp["value"].strip() for cp in (prop.get("customProperties") or ()) if isinstance(cp, Mapping) and cp.get("vendor") == "ddk" and cp.get("property") == "concept" and isinstance(cp.get("value"), str) and cp["value"].strip()), None)
            if iri and iri in concept_alias_by_iri:
                prop["authoritativeDefinitions"] = [{"type": "definition", "url": f"../definitions/{concept_alias_by_iri[iri]}.json"}]


def _build_public_discovery_extension(*, publication: ValidatedPublication, contracts: Mapping[str, Mapping[str, Any]], contract_sha256_by_table: Mapping[str, str], observed_at: str, version: str) -> dict[str, Any]:
    mname = "publication.v2.json" if publication.schema_version == PUBLICATION_V2_SCHEMA_VERSION else "publication.v1.json"
    evidence = [{"label": f"List of files in this release ({publication.release_id})", "url": f"{publication.base_url.rstrip('/')}/{mname}", "sourceVersion": publication.release_id}]
    coverage = {
        "population": (
            "U.S. people in public life (members of Congress, federal judges and approved hearing "
            "witnesses) and organizations (federal agencies, congressional committees, courts, "
            "contractors and grant recipients registered with SAM.gov, companies that file with the SEC, "
            "political committees, lobbying firms, schools and banks)."
        ),
        "inclusion": (
            f"Only records cleared for the public in release {publication.release_id}. "
            "An automatic privacy check runs before each release is published."
        ),
        "exclusions": PUBLIC_BOUNDARIES,
    }
    upstream_cov = {
        "population": (
            "Public lists from U.S. federal agencies that SpicyEntities uses to identify people and "
            "organizations."
        ),
        "inclusion": (
            f"Descriptions and column lists for the 13 federal lists used in release "
            f"{publication.release_id}. The rows aren't here. Get them from the agency that publishes each list."
        ),
        "exclusions": PUBLIC_BOUNDARIES,
    }
    def _tgt(tn: str) -> dict[str, Any]:
        meta, c = ALL_PUBLIC_CATALOG_META[tn], contracts[tn]
        return {"kind": "dataset", "datasetId": meta.catalog_id, "definition": {"contractId": str(c["id"]), "version": str(c.get("version") or version), "object": tn, "sourceSha256": contract_sha256_by_table[tn]}}
    def _terms(tn: str, meta: PublicTableMeta) -> list[dict[str, str]]:
        if meta.hosted_parquet:
            return [{
                "label": (
                    "Built from U.S. government works in the public domain (17 U.S.C. § 105) and "
                    "lists released under CC0 1.0 (ROR, Wikidata, congress-legislators). Federal law "
                    "limits some uses of campaign finance and financial disclosure records "
                    "(52 U.S.C. § 30111(a)(4), 5 U.S.C. § 13107)."
                ),
                "scope": "derivedView",
                "url": "https://creativecommons.org/publicdomain/zero/1.0/",
            }]
        if tn == "bioguide_members_ref":
            return [{
                "label": (
                    "U.S. government work in the public domain (17 U.S.C. § 105), with additions from "
                    "the congress-legislators project, released under CC0 1.0."
                ),
                "scope": "data",
                "url": "https://creativecommons.org/publicdomain/zero/1.0/",
            }]
        if tn in {"fec_candidates_ref", "fec_committees_ref"}:
            return [{
                "label": (
                    "U.S. government work in the public domain (17 U.S.C. § 105). Federal law limits "
                    "some uses of these records (52 U.S.C. § 30111(a)(4))."
                ),
                "scope": "data",
                "url": "https://www.law.cornell.edu/uscode/text/52/30111",
            }]
        return [{
            "label": (
                "U.S. government work in the public domain (17 U.S.C. § 105). Check the cautions "
                "before you reuse it."
            ),
            "scope": "data",
            "url": "https://www.law.cornell.edu/uscode/text/17/105",
        }]

    records: list[dict[str, Any]] = []
    for tn in [*(s.name for s in pp.publication_tables(publication.release_id)), *PUBLIC_L1_SOURCE_META.keys()]:
        meta = ALL_PUBLIC_CATALOG_META[tn]
        rec: dict[str, Any] = {
            "target": _tgt(tn), "coverage": coverage if meta.hosted_parquet else upstream_cov,
            "dates": [{"kind": "dataUpdated", "value": observed_at}],
            "publishers": [{"name": p.name, **({"url": p.url} if p.url else {})} for p in meta.publishers],
            "terms": _terms(tn, meta), "cautions": [{"summary": meta.caution_summary, "evidence": evidence}],
            "unknowns": [{
                "fact": "Whether the list is complete and up to date",
                "reason": (
                    "This shows what the sources said when the release was made, not what they say "
                    "today. Sources that weren't collected and records that aren't public are missing."
                    if meta.hosted_parquet
                    else (
                        "The rows aren't in this catalog, so they can't be checked here. The people "
                        "and organizations datasets show what was taken from this list."
                    )
                ),
            }],
        }
        if meta.hosted_parquet:
            rec["citation"] = {"text": f"SpicyEntities civic entity catalog ({meta.title}), release {publication.release_id} (lock SHA-256 {publication.lock_sha256[:16]}).", "originalIdentifier": meta.catalog_id}
        records.append(rec)

    titles = {name: meta.title for name, meta in PUBLIC_TABLE_META.items()}

    def _dataset_link(table_name: str) -> dict[str, Any]:
        return {
            "label": titles[table_name],
            "purpose": PUBLIC_TABLE_META[table_name].purpose,
            "target": _tgt(table_name),
        }

    guides = [
        {
            "id": "urn:spicyentities:guide:public-crosswalks",
            "title": "Find a person or organization from an ID number",
            "question": "I have an ID number from a federal source. Which person or organization does it belong to?",
            "summary": (
                f"Look up the number in '{titles['entity_identifiers']}', which has old and current numbers. "
                "Search by the source and the number together, because two sources can use the same number. "
                f"To see a person's or organization's current numbers side by side, open "
                f"'{titles['person_crosswalk']}' or '{titles['organization_crosswalk']}'. "
                f"If you have an older SpicyEntities ID, '{titles['entity_resolution']}' shows whether it was "
                "replaced or split."
            ),
            "author": {"name": "SpicyEntities"}, "reviewedOn": observed_at[:10],
            "reviewTrigger": "Review when the columns or the privacy rules change.",
            "coverage": coverage, "evidence": evidence,
            "links": [
                _dataset_link("people"),
                _dataset_link("organizations"),
                _dataset_link("person_crosswalk"),
                _dataset_link("organization_crosswalk"),
                _dataset_link("entity_identifiers"),
                _dataset_link("entity_resolution"),
                _dataset_link("entity_redirects"),
            ],
        },
        {
            "id": "urn:spicyentities:guide:public-relationships-and-evidence",
            "title": "See how people and organizations are connected, and why records were matched",
            "question": "Who is connected to whom, how do we know two records are the same, and what is left out?",
            "summary": (
                f"'{titles['projected_relationships']}' lists roles, committee seats, campaign committees and "
                f"parent companies. '{titles['entity_judgements']}' shows how strong the evidence for each match "
                f"is. '{titles['entity_lifecycle_events']}' and '{titles['entity_labels']}' cover renames and "
                f"splits. '{titles['witness_appearance_decisions']}' has approved matches only. Campaign "
                "contributions and personal financial disclosures are left out because of limits in federal law."
            ),
            "author": {"name": "SpicyEntities"}, "reviewedOn": observed_at[:10],
            "reviewTrigger": "Review when the rules for what can be published change.",
            "coverage": coverage, "evidence": evidence,
            "links": [
                _dataset_link("projected_relationships"),
                _dataset_link("entity_judgements"),
                _dataset_link("entity_lifecycle_events"),
                _dataset_link("entity_labels"),
                _dataset_link("witness_appearance_decisions"),
            ],
        },
    ]
    return {"schemaVersion": 1, "records": records, "guides": guides}


def _build_odps_products(*, publication: ValidatedPublication, contracts: Mapping[str, Mapping[str, Any]], sidecar_prefix: str, observed_at: str, version: str) -> tuple[dict[str, Any], dict[str, Any]]:
    mname = "publication.v2.json" if publication.schema_version == PUBLICATION_V2_SCHEMA_VERSION else "publication.v1.json"
    public_prod = {
        "apiVersion": "v1.1.0", "kind": "DataProduct", "id": DEFAULT_PRODUCT_ID, "name": "SpicyEntities", "version": version, "status": "active", "domain": "spicyentities",
        "description": {
            "purpose": (
                "People and organizations in U.S. public life, their ID numbers in different federal "
                "sources, how they are connected, and why records were matched."
            ),
            "usage": (
                "Find every dataset, its column descriptions, ready-made questions and download links "
                f"from {publication.public_base_url}/{sidecar_prefix}/current.json."
            ),
            "limitations": PUBLIC_BOUNDARIES,
        },
        "outputPorts": [{"name": PUBLIC_TABLE_META[s.name].alias, "version": str(contracts[s.name].get("version") or version), "contractId": str(contracts[s.name]["id"])} for s in pp.publication_tables(publication.release_id)],
        "customProperties": [
            {"property": "zeroCopySidecar", "value": True}, {"property": "sidecarPrefix", "value": sidecar_prefix},
            {"property": "sourceReleaseId", "value": publication.release_id}, {"property": "sourceLockSha256", "value": publication.lock_sha256},
            {"property": "publicationManifestUrl", "value": f"{publication.base_url}/{mname}"}, {"property": "observedAt", "value": observed_at},
            {"property": "audienceScope", "value": "publishable"},
        ],
    }
    upstream_prod = {
        "apiVersion": "v1.1.0", "kind": "DataProduct", "id": UPSTREAM_PRODUCT_ID, "name": "Upstream Federal Registries", "version": version, "status": "active", "type": "source-aligned", "domain": "spicyentities",
        "description": {
            "purpose": (
                "Descriptions of the 13 public federal lists that SpicyEntities uses to identify people "
                "and organizations."
            ),
            "usage": (
                "Use these to see where a person, organization or ID number came from. Get the rows "
                "from the agency that publishes each list."
            ),
            "limitations": f"{_UPSTREAM_L1_NOT_REHOSTED} {PUBLIC_BOUNDARIES}",
        },
        "outputPorts": [{"name": m.alias, "version": str(contracts[tn].get("version") or version), "contractId": str(contracts[tn]["id"])} for tn, m in PUBLIC_L1_SOURCE_META.items()],
        "customProperties": [{"property": "metadataOnlyProvenance", "value": True}, {"property": "sourceReleaseId", "value": publication.release_id}, {"property": "observedAt", "value": observed_at}, {"property": "audienceScope", "value": "publishable"}],
    }
    return public_prod, upstream_prod


@dataclass(frozen=True)
class SidecarBundle:
    bundle: dp.ExternalGenerationBundle
    publication: ValidatedPublication
    iceberg_avro_artifacts: tuple[IcebergAvroArtifact, ...]
    footer_stats_by_table: Mapping[str, ParquetFooterStats]
    sidecar_prefix: str
    observed_at: str


def make_sidecar_destination(*, bucket: str = DEFAULT_BUCKET, sidecar_prefix: str = SIDECAR_PREFIX, public_base_url: str = DEFAULT_PUBLIC_BASE_URL, allow_insecure_http: bool = False) -> dp.RemoteDestination:
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    clean_base = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
    if not bucket.strip():
        raise ValueError(f"Invalid bucket: {bucket!r}")
    return dp.RemoteDestination(owned_prefix=f"s3://{bucket.strip()}", release_prefix=f"{clean_prefix}/releases", pointer_key=f"{clean_prefix}/current.json", properties={"public_base_url": clean_base, "bucket": bucket.strip()})


def _canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _valid_public_families() -> tuple[frozenset[str], ...]:
    return (pp.ALLOWED_PUBLIC_TABLE_NAMES, pp.ALLOWED_PUBLIC_TABLE_NAMES | pp.GOVERNMENT_NAMES, frozenset(pp.PUBLIC_TABLE_MAP))


def _check_catalog_datasets(cat_doc: Mapping[str, Any], hosted: set[str], *, label: str) -> tuple[set[str], set[str], list[str]]:
    violations: list[str] = []
    if cat_doc.get("audience") != "public":
        violations.append(f"{label} catalog.ddk.json audience is {cat_doc.get('audience')!r}, expected 'public'")
    catalog_tables = hosted | ALLOWED_PUBLIC_L1_TABLE_NAMES
    allowed_aliases = {ALL_PUBLIC_CATALOG_META[t].alias for t in catalog_tables}
    hosted_aliases = {PUBLIC_TABLE_META[t].alias for t in hosted}
    seen_aliases: set[str] = set()
    for ds_entry in cat_doc.get("datasets") or ():
        alias, obj_name = str(ds_entry.get("alias") or ""), str((ds_entry.get("definition") or {}).get("object") or "")
        seen_aliases.add(alias)
        if _is_forbidden_table_name(alias) or _is_forbidden_table_name(obj_name):
            violations.append(f"Forbidden internal dataset in {label} catalog.ddk.json: alias={alias!r}, object={obj_name!r}")
        if alias not in allowed_aliases or obj_name not in catalog_tables:
            violations.append(f"Non-allowlisted dataset in {label} catalog.ddk.json: alias={alias!r}, object={obj_name!r}")
    if seen_aliases != allowed_aliases:
        violations.append(f"{label} catalog.ddk.json datasets {sorted(seen_aliases)} != expected public catalog datasets")
    if {str(v.get("dataset") or "") for v in (cat_doc.get("versions") or ())} != hosted_aliases:
        violations.append(f"{label} catalog.ddk.json versions != expected hosted public tables")
    return seen_aliases, hosted_aliases, violations


def _verify_iceberg_table_artifacts(
    *, table_name: str, meta_bytes: bytes | None, ml_bytes: bytes, man_bytes: bytes, expected_man_url: str | None, expected_data_files: int, req_parquet_prefix: str, non_leaf_label: str = "non-leaf field ID(s)"
) -> list[str]:
    violations: list[str] = []
    expected_schema: Mapping[str, Any] | None = None
    valid_leaf_ids: set[int] = set()
    part_spec: list[Mapping[str, Any]] = []
    if meta_bytes is None:
        violations.append(f"Iceberg table metadata.json schema missing for {table_name!r}; cannot verify Avro manifest")
    else:
        dp.inspect_iceberg_table_metadata(meta_bytes)
        meta_doc = json.loads(meta_bytes)
        schemas = meta_doc.get("schemas") if isinstance(meta_doc, Mapping) else None
        if not isinstance(schemas, Sequence) or not schemas or not isinstance(schemas[0], Mapping):
            violations.append(f"Iceberg table metadata.json schema missing for {table_name!r}; cannot verify Avro manifest")
        else:
            expected_schema = schemas[0]
            valid_leaf_ids = set(_iceberg_schema_leaf_field_ids(expected_schema))
            if not valid_leaf_ids:
                violations.append(f"Iceberg table metadata.json schema for {table_name!r} has no primitive leaf field IDs")
            violations.extend(_validate_iceberg_name_mapping(meta_doc, expected_schema, table_name=table_name))
        pspecs = meta_doc.get("partition-specs") if isinstance(meta_doc, Mapping) else None
        if isinstance(pspecs, Sequence) and pspecs and isinstance(pspecs[0], Mapping) and isinstance(pspecs[0].get("fields"), Sequence):
            part_spec = [f for f in pspecs[0]["fields"] if isinstance(f, Mapping)]

    ml_ocf = inspect_avro_ocf_header(ml_bytes)
    violations.extend(_validate_iceberg_manifest_list_avro_schema(ml_ocf["schema"], table_name=table_name))
    ml_entries = decode_iceberg_manifest_list(ml_bytes)
    ml0: Mapping[str, Any] | None = ml_entries[0] if len(ml_entries) == 1 else None
    if ml0 is None:
        violations.append(f"Iceberg manifest_list for {table_name!r} has {len(ml_entries)} manifest entries, expected 1")
    else:
        if not part_spec:
            if ml0["partition_spec_id"] != 0 or ml0["partitions"] != []:
                violations.append(f"Iceberg manifest_list for {table_name!r} must declare partition_spec_id=0 and partitions=[]")
        elif ml0["partition_spec_id"] != 0 or not isinstance(ml0["partitions"], list) or len(ml0["partitions"]) != len(part_spec):
            violations.append(f"Iceberg manifest_list for {table_name!r} partitions summary disagrees with partition_spec")
        if expected_man_url is not None and ml0["manifest_path"] != expected_man_url:
            violations.append(f"Iceberg manifest_list for {table_name!r} manifest_path {ml0['manifest_path']!r} != {expected_man_url!r}")
        if not man_bytes.startswith(b"Obj\x01") and ml0["manifest_length"] != len(man_bytes):
            violations.append(f"Iceberg manifest_list for {table_name!r} manifest_length {ml0['manifest_length']} != {len(man_bytes)}")
            return violations

    man_ocf = inspect_avro_ocf_header(man_bytes)
    violations.extend(_validate_iceberg_manifest_avro_schema(man_ocf["schema"], table_name=table_name))
    man_schema_raw = man_ocf["metadata"].get("schema")
    if not isinstance(man_schema_raw, str) or not man_schema_raw.strip():
        violations.append(f"Iceberg Avro manifest for {table_name!r} is missing required OCF 'schema' metadata")
    else:
        try:
            man_schema = json.loads(man_schema_raw)
        except ValueError as exc:
            violations.append(f"Iceberg Avro manifest for {table_name!r} has invalid OCF 'schema' JSON: {exc}")
        else:
            if expected_schema is not None and man_schema != expected_schema:
                violations.append(f"Iceberg Avro manifest schema for {table_name!r} disagrees with table metadata.json schema")

    entries = decode_iceberg_manifest_data_files(man_bytes, partition_spec=part_spec)
    if len(entries) != expected_data_files:
        violations.append(f"Iceberg manifest for {table_name!r} has {len(entries)} data files, expected {expected_data_files}")
    for df in entries:
        fp = str(df.get("file_path") or "")
        if not fp.startswith(req_parquet_prefix):
            violations.append(f"Iceberg data_file URL {fp!r} for {table_name!r} outside {req_parquet_prefix!r}")
        if df.get("file_format") != "PARQUET":
            violations.append(f"Iceberg data_file format for {table_name!r} is {df.get('file_format')!r}")
        for mname in ("column_sizes", "value_counts", "null_value_counts"):
            if isinstance(mmap := df.get(mname), Mapping) and (bad := sorted(set(mmap) - valid_leaf_ids)):
                violations.append(f"Iceberg Avro manifest {mname} for {table_name!r} contains {non_leaf_label}: {bad}")
    if ml0 is not None and ml0["manifest_length"] != len(man_bytes):
        violations.append(f"Iceberg manifest_list for {table_name!r} manifest_length {ml0['manifest_length']} != {len(man_bytes)}")
    return violations


def audit_sidecar_bundle(sidecar: SidecarBundle) -> dict[str, Any]:
    """Fail-closed privacy, allowlist, zero-copy URL, and prefix isolation audit of a built sidecar bundle."""
    req_parquet_prefix = f"{sidecar.publication.public_base_url}/spicyentities/releases/"
    req_sidecar_prefix = f"{sidecar.sidecar_prefix}/"
    hosted = {spec.name for spec in pp.publication_tables(sidecar.publication.release_id)}
    cat_doc = json.loads((sidecar.bundle.catalog_dir / "catalog.ddk.json").read_bytes())
    _, hosted_aliases, violations = _check_catalog_datasets(cat_doc, hosted, label="bundle")
    if sidecar.publication.privacy_audit.get("passed") is not True:
        violations.append("publication manifest privacyAudit.passed is not True")
    if sidecar.publication.raw_manifest.get("searchEntities") is not None and sidecar.publication.privacy_audit.get("searchEntitiesAudited") is not True:
        violations.append("publication manifest includes searchEntities but privacyAudit.searchEntitiesAudited is not True")
    for rep in cat_doc.get("representations") or ():
        if not str(rep.get("location") or "").startswith(req_parquet_prefix):
            violations.append(f"Representation {rep.get('id')!r} location outside {req_parquet_prefix!r}")

    asm_ext = (cat_doc.get("extensions") or {}).get("urn:ddk:catalog:assembly") or {}
    allowed_ds_ids = {ALL_PUBLIC_CATALOG_META[t].catalog_id for t in (hosted | ALLOWED_PUBLIC_L1_TABLE_NAMES)}
    found_discovery = False
    for pe in asm_ext.get("projectExtensions") or ():
        if isinstance(exts := pe.get("extensions") if isinstance(pe, Mapping) else None, Mapping) and DISCOVERY_EXT in exts:
            found_discovery = True
            disc = exts[DISCOVERY_EXT]
            rec_ids = set()
            for rec in disc.get("records") or ():
                tgt = rec.get("target") or {}
                ds_id, obj_name = str(tgt.get("datasetId") or ""), str((tgt.get("definition") or {}).get("object") or "")
                rec_ids.add(ds_id)
                if ds_id not in allowed_ds_ids or _is_forbidden_table_name(obj_name):
                    violations.append(f"Forbidden dataset in urn:ddk:publisher:discovery: {ds_id!r}")
            if rec_ids != allowed_ds_ids:
                violations.append("urn:ddk:publisher:discovery records do not match exact public catalog datasets")
            for guide in disc.get("guides") or ():
                for lnk in guide.get("links") or ():
                    if (tgt := lnk.get("target") or {}).get("kind") == "dataset" and tgt.get("datasetId") not in allowed_ds_ids:
                        violations.append(f"Forbidden dataset link in discovery guide: {tgt.get('datasetId')!r}")
    if not found_discovery:
        violations.append("catalog.ddk.json is missing urn:ddk:publisher:discovery project extension")

    req_index_prefix = f"{sidecar.publication.public_base_url}/{sidecar.sidecar_prefix}/key-indexes/v1/"
    for entry in ((cat_doc.get("extensions") or {}).get(dp.KEY_INDEXES_EXT) or {}).get("indexes") or ():
        if entry["dataset"] not in hosted_aliases or entry["url"] != f"{req_index_prefix}{entry['sha256']}.parquet":
            violations.append(f"Key index {entry['dataset']!r} {entry['columns']!r} is outside {req_index_prefix!r} or a non-hosted dataset")

    search_map = (cat_doc.get("extensions") or {}).get(SEARCH_SOURCE_MAP_EXT)
    dataset_defs = asm_ext.get("datasetDefinitions") or {}
    if not isinstance(search_map, Mapping) or set(search_map) != set(pp.SEARCH_ENTITIES_SOURCES):
        violations.append(f"catalog.ddk.json {SEARCH_SOURCE_MAP_EXT} must map exact public search sources")
    else:
        for sid, target in search_map.items():
            if not isinstance(target, Mapping):
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} must be an object")
                continue
            ds_alias = str(target.get("dataset") or "")
            if ds_alias not in hosted_aliases or _is_forbidden_table_name(ds_alias):
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} references non-hosted dataset {ds_alias!r}")
            ds_cols = {str(p.get("name") or "") for p in ((dataset_defs.get(ds_alias) or {}).get("properties") or ()) if isinstance(p, Mapping) and p.get("name")} if isinstance(dataset_defs, Mapping) else set()
            snips, derived = target.get("snippetSourceFields"), target.get("derivedFieldSources")
            if not isinstance(snips, Mapping) or not all(snips.get(k) for k in ("title", "summary", "body")):
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} missing snippetSourceFields")
            elif ds_cols and any(not isinstance(c, list) or not c or any(x not in ds_cols for x in c) for c in snips.values()):
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid}.snippetSourceFields references undisclosed column")
            if not isinstance(derived, Mapping) or not derived:
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} missing derivedFieldSources")
            elif ds_cols and any(not isinstance(c, list) or not c or any(x not in ds_cols for x in c) for c in derived.values()):
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid}.derivedFieldSources references undisclosed column")
        for sid, expected_enc in pp.SEARCH_ENTITIES_KEY_ENCODING.items():
            if search_map.get(sid, {}).get("keyEncoding") != expected_enc:
                violations.append(f"{SEARCH_SOURCE_MAP_EXT}.{sid} must declare keyEncoding={expected_enc!r}")

    cat_recipes = cat_doc.get("recipes") or ()
    if {str(r.get("id") or "") for r in cat_recipes if isinstance(r, Mapping)} != set(PUBLIC_RECIPE_IDS):
        violations.append("catalog.ddk.json recipes do not match expected PUBLIC_RECIPE_IDS")
    cat_rel_ids = {str(r.get("id") or "") for r in (cat_doc.get("relationships") or ()) if isinstance(r, Mapping)}
    for recipe in cat_recipes:
        if not isinstance(recipe, Mapping):
            continue
        rid = str(recipe.get("id") or "")
        for inp_name, inp_ref in (recipe.get("inputs") or {}).items():
            if not isinstance(inp_ref, str) or inp_ref not in hosted_aliases or _is_forbidden_table_name(inp_ref):
                violations.append(f"Recipe {rid!r} input {inp_name!r} references non-hosted dataset {inp_ref!r}")
        for rel_id in recipe.get("relationships") or ():
            if rel_id not in cat_rel_ids:
                violations.append(f"Recipe {rid!r} references undisclosed relationship {rel_id!r}")
        if (res_ds := recipe.get("resultDataset")) is not None and (res_ds not in hosted_aliases or _is_forbidden_table_name(str(res_ds))):
            violations.append(f"Recipe {rid!r} resultDataset references non-hosted dataset {res_ds!r}")

    pointer_doc = json.loads(sidecar.bundle.plan.pointer_bytes)
    manifest_doc = json.loads(sidecar.bundle.plan.manifest_bytes)
    if pointer_doc.get("schema_version") != "ddk-remote-pointer-v1":
        violations.append(f"Pointer schema_version is {pointer_doc.get('schema_version')!r}, expected 'ddk-remote-pointer-v1'")
    logical_tables = manifest_doc.get("logical_tables") or ()
    if {t.get("table_name") for t in logical_tables} != hosted:
        violations.append("release.manifest.json logical_tables != public tables")
    member_counts = {}
    for lt in logical_tables:
        tn = str(lt.get("table_name") or "")
        members = lt.get("members") or ()
        member_counts[tn] = len(members)
        if _is_forbidden_table_name(tn) or any(not str(m.get("url") or "").startswith(req_parquet_prefix) for m in members):
            violations.append(f"Logical table {tn!r} has forbidden name or member URL outside {req_parquet_prefix!r}")
    for lbl, snaps in (("current.json", pointer_doc.get("iceberg_snapshots") or ()), ("release.manifest.json", manifest_doc.get("iceberg_snapshots") or ())):
        if {s.get("table_name") for s in snaps} != hosted:
            violations.append(f"{lbl} iceberg_snapshots != public tables")
        for snap in snaps:
            if _is_forbidden_table_name(str(snap.get("table_name") or "")) or not str(snap.get("remote_key") or "").startswith(req_sidecar_prefix):
                violations.append(f"{lbl} iceberg_snapshot {snap.get('table_name')!r} violates prefix or allowlist")

    meta_bytes_by_table = {s.table_name: s.metadata_bytes for s in sidecar.bundle.iceberg_snapshots if s.table_name}
    avro_by_table: dict[str, dict[str, IcebergAvroArtifact]] = {}
    for art in sidecar.iceberg_avro_artifacts:
        rkey = art.remote_key or ""
        if not rkey.startswith(req_sidecar_prefix) or rkey.lower().endswith(".parquet") or _is_forbidden_table_name(art.table_name) or art.table_name not in hosted:
            violations.append(f"Avro artifact {rkey!r} ({art.table_name!r}) violates zero-copy/prefix/allowlist")
        avro_by_table.setdefault(art.table_name, {})[art.kind] = art
    for tn in sorted(hosted):
        arts = avro_by_table.get(tn) or {}
        if set(arts) != {"manifest", "manifest_list"}:
            violations.append(f"Table {tn!r} missing Iceberg Avro manifest or manifest_list")
            continue
        violations.extend(_verify_iceberg_table_artifacts(table_name=tn, meta_bytes=meta_bytes_by_table.get(tn), ml_bytes=arts["manifest_list"].data, man_bytes=arts["manifest"].data, expected_man_url=arts["manifest"].url, expected_data_files=member_counts.get(tn, 1), req_parquet_prefix=req_parquet_prefix, non_leaf_label="non-leaf/unknown field ID(s)"))

    for art in sidecar.bundle.plan.publish_command.get("catalog_artifacts") or ():
        rkey = str(art.get("remote_key") or "")
        if not rkey.startswith(f"{sidecar.sidecar_prefix}/releases/") or rkey.lower().endswith(".parquet"):
            violations.append(f"Planned catalog artifact {rkey!r} violates zero-copy or sidecar prefix")
    if (sidecar.bundle.plan.publish_command.get("destination") or {}).get("pointer_key") != f"{sidecar.sidecar_prefix}/current.json":
        violations.append("Pointer key != sidecar_prefix/current.json")
    if violations:
        raise SidecarError("Sidecar fail-closed privacy/safety audit failed:\n- " + "\n- ".join(violations))
    return {"passed": True, "audience": "public", "tables": len(hosted), "icebergSnapshots": len(sidecar.bundle.iceberg_snapshots), "icebergAvroArtifacts": len(sidecar.iceberg_avro_artifacts), "sidecarPrefix": sidecar.sidecar_prefix, "sourceReleaseId": sidecar.publication.release_id}


def load_publication_manifest(
    *, publication_manifest: Path | None = None, public_dir: Path | None = None, publication_url: str = DEFAULT_PUBLICATION_URL,
    fetcher: AnonymousPublicFetcher | None = None, public_base_url: str = DEFAULT_PUBLIC_BASE_URL, user_agent: str = SIDECAR_USER_AGENT,
    allow_insecure_http: bool = False, verify_local_export: bool = True,
) -> ValidatedPublication:
    eff_dir = public_dir
    if publication_manifest is not None:
        mpath = Path(publication_manifest).resolve(strict=True)
        raw = json.loads(mpath.read_text(encoding="utf-8"))
        if eff_dir is None and (mpath.parent / str(raw.get("prefix") or "")).is_dir():
            eff_dir = mpath.parent
    elif public_dir is not None:
        pdir = Path(public_dir).resolve(strict=True)
        v2, v1 = pdir / "publication.v2.json", pdir / "publication.v1.json"
        if verify_local_export and (v1.is_file() or v2.is_file()):
            verified = pp.verify_export_dir(pdir)
            raw = json.loads(v2.read_text(encoding="utf-8")) if v2.is_file() else verified["manifest"]
        else:
            raw = json.loads((v2 if v2.is_file() else v1).read_text(encoding="utf-8"))
    else:
        active = fetcher or AnonymousPublicFetcher(public_base_url, user_agent=user_agent, allow_insecure_http=allow_insecure_http)
        raw = json.loads(active.fetch_url(publication_url)[0])
    return validate_publication_manifest(raw, public_base_url=public_base_url, public_dir=eff_dir, allow_insecure_http=allow_insecure_http)


def _resolve_docspec_binary(docspec: Path | str | None = None) -> Path | None:
    if docspec is not None:
        p = Path(docspec).expanduser()
        if not p.is_file() or not os.access(p, os.X_OK):
            raise SidecarError(f"Requested DocSpec binary is not executable: {p}")
        return p.resolve()
    cands = [Path(raw.strip()).expanduser() for ev in ("DDK_DOCSPEC_BINARY", "SPICYENTITIES_DOCSPEC_BIN") if (raw := os.environ.get(ev)) and raw.strip()]
    if which := shutil.which("docspec"):
        cands.append(Path(which))
    try:
        from spicyentities.build import DOCSPEC_FALLBACK
        cands.append(Path(DOCSPEC_FALLBACK))
    except Exception:
        pass
    return next((c.resolve() for c in cands if c.is_file() and os.access(c, os.X_OK)), None)


def _validate_peer_imports(peer_imports: Mapping[str, Mapping[str, Any]] | None) -> dict[str, dict[str, str]]:
    if not peer_imports:
        return {}
    clean: dict[str, dict[str, str]] = {}
    for alias, decl in sorted(peer_imports.items()):
        if not isinstance(alias, str) or not re.fullmatch(r"[a-z][a-z0-9-]*", alias) or not isinstance(decl, Mapping):
            raise SidecarError(f"Invalid peer import {alias!r}")
        pid, aud, lsha = str(decl.get("id") or "").strip(), str(decl.get("audience") or "").strip(), str(decl.get("lockSha256") or "").strip()
        if not pid or not _HEX64_RE.fullmatch(lsha):
            raise SidecarError(f"Peer import {alias!r} requires non-empty id and 64-hex lockSha256")
        if aud != "public":
            raise SidecarError(f"Fail-closed privacy refusal: public sidecar peer import {alias!r} must have audience='public', got {aud!r}")
        clean[alias] = {"id": pid, "audience": "public", "lockSha256": lsha}
    return clean


def _lookup_key(entry: object) -> tuple[str, tuple[str, ...]]:
    """A rebuild may change the file, but must retain the table and ordered key."""
    if not isinstance(entry, Mapping):
        raise SidecarError("Each --key-indexes entry must be a JSON object")
    dataset, columns = entry.get("dataset"), entry.get("columns")
    if not isinstance(dataset, str) or not dataset.strip():
        raise SidecarError("Each --key-indexes entry needs a non-empty dataset name")
    if (
        not isinstance(columns, Sequence)
        or isinstance(columns, (str, bytes, bytearray))
        or not columns
        or any(not isinstance(col, str) or not col.strip() for col in columns)
    ):
        raise SidecarError(f"Key index {dataset!r} needs a non-empty list of column names")
    return dataset, tuple(columns)


def build_sidecar_bundle(
    publication: ValidatedPublication,
    *,
    output_dir: Path | str,
    bundle_dir: Path | str | None = None,
    bucket: str = DEFAULT_BUCKET,
    sidecar_prefix: str = SIDECAR_PREFIX,
    dataset: str = DEFAULT_DATASET,
    catalog_id: str = DEFAULT_CATALOG_ID,
    project_id: str = DEFAULT_PROJECT_ID,
    authority: str = DEFAULT_AUTHORITY_ID,
    purpose: str = DEFAULT_PURPOSE,
    version: str = DEFAULT_VERSION,
    datamap_dir: Path = REPO_ROOT / "datamap",
    expected_prior_release_id: Any = _SENTINEL,
    expected_pointer: dp.ExpectedPointer | None = None,
    storage: Any | None = None,
    pointer_storage: Any | None = None,
    verify_schema_parity: bool = True,
    observed_at: str | None = None,
    user_agent: str = SIDECAR_USER_AGENT,
    allow_insecure_http: bool = False,
    docspec: Path | str | None = None,
    require_docspec_recipe_gate: bool = False,
    peer_imports: Mapping[str, Mapping[str, Any]] | None = None,
    peer_catalogs: Mapping[str, Any] | None = None,
    key_indexes: Sequence[Mapping[str, Any]] = (),
) -> SidecarBundle:
    """Build and fail-closed audit a zero-copy DDK remote catalog sidecar bundle over v1 or v2 public tables."""
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    clean_base = validate_public_base_url(publication.public_base_url, allow_insecure_http=allow_insecure_http)
    clean_peer_imports = _validate_peer_imports(peer_imports)
    # Lookup files: sorted keys that point at rows of the release's own files. Uploaded by content name beside this catalog.
    located_key_indexes = []
    rows_by_alias = {t.meta.alias: t.rows for t in publication.tables.values()}
    for entry in key_indexes:
        dataset, columns = _lookup_key(entry)
        digest, rows = entry.get("sha256"), entry.get("rows")
        if not isinstance(digest, str) or not _HEX64_RE.fullmatch(digest):
            raise SidecarError(f"Key index {dataset!r} has invalid sha256")
        if not _is_non_bool_int(entry.get("byteSize")) or entry["byteSize"] <= 0:
            raise SidecarError(f"Key index {dataset!r} has invalid byteSize")
        if not _is_non_bool_int(rows) or rows != rows_by_alias.get(dataset):
            raise SidecarError(
                f"Key index {dataset!r} {columns!r} covers {rows} rows, "
                f"but this release has {rows_by_alias.get(dataset)}"
            )
        url = f"{clean_base}/{clean_prefix}/key-indexes/v1/{digest}.parquet"
        located_key_indexes.append({**entry, "url": url})
    resolved_docspec = _resolve_docspec_binary(docspec)
    if require_docspec_recipe_gate and resolved_docspec is None:
        raise SidecarError("DocSpec binary is required for recipe SQL gating (pass --docspec or set DDK_DOCSPEC_BINARY).")
    eff_observed_at = _format_utc_timestamp(_parse_utc_timestamp(observed_at, label="observed_at")) if observed_at is not None else publication.published_at
    destination = make_sidecar_destination(bucket=bucket, sidecar_prefix=clean_prefix, public_base_url=clean_base, allow_insecure_http=allow_insecure_http)
    contracts = load_public_odcs_contracts(datamap_dir=datamap_dir, version=version, release_id=publication.release_id)
    eff_storage = storage or (PublicHttpReadOnlyStorage(AnonymousPublicFetcher(clean_base, user_agent=user_agent, allow_insecure_http=allow_insecure_http)) if any(p.local_path is None for t in publication.tables.values() for p in t.parts) else None)

    parity_reports: list[dict[str, Any]] = []
    footer_stats_by_part: dict[tuple[str, str], ParquetFooterStats] = {}
    footer_stats_by_table: dict[str, ParquetFooterStats] = {}
    external_tables: list[dp.ExternalTableSpec] = []
    pub_specs = pp.publication_tables(publication.release_id)

    for spec in pub_specs:
        tname, ptbl = spec.name, publication.tables[spec.name]
        meta, contract, schema_obj = ptbl.meta, contracts[tname], contracts[tname]["schema"][0]
        leaf_ids = _iceberg_leaf_field_ids(schema_obj["properties"])
        is_single = len(ptbl.parts) == 1 and not ptbl.partition_keys
        ext_members: list[dp.ExternalParquetObjectSpec] = []
        for idx, part in enumerate(ptbl.parts):
            fstats: ParquetFooterStats | None = None
            if part.local_path is not None or eff_storage is not None:
                fstats = _read_parquet_footer_stats(local_path=part.local_path, storage=eff_storage, remote_key=part.remote_key, expected_size=part.size, leaf_field_ids=leaf_ids, strict_column_count=verify_schema_parity)
                if fstats.num_rows != part.rows:
                    raise SidecarError(f"Parquet footer row count {fstats.num_rows} != publication rows {part.rows} for {tname!r}/{part.part_id!r}")
                footer_stats_by_part[(tname, part.remote_key)] = fstats
                if idx == 0:
                    footer_stats_by_table[tname] = fstats
            if verify_schema_parity:
                target = part.local_path if part.local_path is not None else (part.remote_key if eff_storage is not None else part.url)
                p_kwargs: dict[str, Any] = {"table_name": tname, "profile": None, "expected_size": part.size, "expected_footer_sha256": fstats.footer_sha256 if fstats else None, "normalize_arrow_encodings": False, "check_column_order": True}
                if part.local_path is None and eff_storage is not None:
                    p_kwargs.update(storage=eff_storage, remote_key=part.remote_key)
                elif part.local_path is None:
                    p_kwargs.update(allow_insecure_http=allow_insecure_http, user_agent=user_agent)
                parity_reports.append({"remote_key": part.remote_key, **dp.verify_parquet_schema_parity(target, schema_obj, **p_kwargs)})
            ext_members.append(dp.ExternalParquetObjectSpec(table_name=tname, remote_key=part.remote_key, sha256=part.sha256, size=part.size, rows=part.rows, url=part.url, footer_sha256=fstats.footer_sha256 if fstats else None, partition_values=dict(part.partition_values), output_name=tname if is_single else f"{tname}__part_{idx:04d}", allow_insecure_http=allow_insecure_http))
        external_tables.append(dp.ExternalTableSpec(table_name=tname, contract=contract, members=tuple(ext_members), partition_keys=ptbl.partition_keys, contract_object=tname, catalog_id=meta.catalog_id, title=meta.title, description=meta.purpose, default_integer="long", schema_profile=None, normalize_arrow_encodings=False, check_column_order=True, source_mode="pinned", role=meta.role, origin=meta.origin, layer=meta.layer, row_meaning=str(schema_obj["dataGranularityDescription"])))

    ordered_names = [*(s.name for s in pub_specs), *PUBLIC_L1_SOURCE_META.keys()]
    has_ep = "relationship_episodes" in set(ordered_names)
    active_rels = (
        *_PUBLIC_RELATIONSHIPS,
        *(_EPISODE_RELATIONSHIPS if has_ep else ()),
        *(_GOVERNMENT_RELATIONSHIPS if pp.GOVERNMENT_NAMES <= set(ordered_names) else ()),
    )
    active_derivs = (*_PUBLIC_DERIVATIONS, *_EPISODE_DERIVATIONS) if has_ep else _PUBLIC_DERIVATIONS
    active_lks = (*_PUBLIC_LOOKUP_KEYS, *_EPISODE_LOOKUP_KEYS) if has_ep else _PUBLIC_LOOKUP_KEYS

    concepts = _synthesize_concept_definitions(contracts, {ALL_PUBLIC_CATALOG_META[n].alias for n in ordered_names} | {"upstream-registries"})
    concept_alias = {c["concept"]: c["alias"] for c in concepts}
    staged_bytes: dict[str, bytes] = {}
    staged_sha: dict[str, str] = {}
    for tn in ordered_names:
        c_copy = deepcopy(contracts[tn])
        _attach_concept_links(c_copy, concept_alias)
        staged_bytes[tn] = (json_dumps(c_copy) + "\n").encode("utf-8")
        staged_sha[tn] = sha256(staged_bytes[tn]).hexdigest()

    discovery_ext = _build_public_discovery_extension(publication=publication, contracts=contracts, contract_sha256_by_table=staged_sha, observed_at=eff_observed_at, version=version)
    product_doc, upstream_prod = _build_odps_products(publication=publication, contracts=contracts, sidecar_prefix=clean_prefix, observed_at=eff_observed_at, version=version)

    seed_hex = sha256(_canonical_json_bytes({
        "dataset": dataset, "catalog_id": catalog_id, "project_id": project_id, "version": version, "authority": authority,
        "purpose": purpose, "observed_at": eff_observed_at, "audience": DEFAULT_AUDIENCE, "source_release_id": publication.release_id,
        "source_lock_sha256": publication.lock_sha256, "iceberg_format_revision": ICEBERG_METADATA_FORMAT_REVISION,
        "sidecar_prefix": clean_prefix, "public_base_url": clean_base, "bucket": bucket, "relationships": list(active_rels),
        "recipes": [{"id": s["id"], "title": s["title"], "inputs": dict(s["inputs"]), "relationships": list(s["relationships"]), "parameters": deepcopy(s["parameters"]), "resultDataset": s["resultDataset"], "sql_sha256": sha256(s["sql_text"].encode("utf-8")).hexdigest()} for s in _PUBLIC_RECIPE_SPECS],
        **({"peer_imports": clean_peer_imports} if clean_peer_imports else {}),
        **({"key_indexes": located_key_indexes} if located_key_indexes else {}),
        "derivations": list(active_derivs), "read_presets": list(_PUBLIC_READ_PRESETS), "lookup_keys": list(active_lks),
        "search_source_map": deepcopy(dict(_PUBLIC_SEARCH_SOURCE_MAP)), "discovery": discovery_ext, "product": product_doc,
        "upstream_product": upstream_prod, "concepts": [{"alias": c["alias"], "document": c["document"]} for c in concepts],
        "upstream_l1_contracts": [{"table_name": tn, "contract_sha256": staged_sha[tn]} for tn in PUBLIC_L1_SOURCE_META],
        "tables": [{"table_name": s.name, "contract_sha256": staged_sha[s.name], "partition_keys": list(publication.tables[s.name].partition_keys), "parts": [{"part_id": p.part_id, "remote_key": p.remote_key, "url": p.url, "sha256": p.sha256, "size": p.size, "rows": p.rows, "partition_values": dict(p.partition_values), "footer_sha256": footer_stats_by_part[(s.name, p.remote_key)].footer_sha256 if (s.name, p.remote_key) in footer_stats_by_part else None} for p in publication.tables[s.name].parts]} for s in pub_specs],
    })).hexdigest()
    eff_operation = f"external-{seed_hex[:16]}"
    ts_ms = int(_parse_utc_timestamp(eff_observed_at, label="observed_at").timestamp() * 1000)

    iceberg_specs: list[dp.IcebergTableSnapshotSpec] = []
    iceberg_by_table: dict[str, dp.IcebergTableSnapshotSpec] = {}
    avro_artifacts: list[IcebergAvroArtifact] = []
    rel_prefix_url = f"{clean_base}/{destination.release_prefix}/{seed_hex}"
    for ext_table in external_tables:
        tname, ptbl = ext_table.table_name, publication.tables[ext_table.table_name]
        rel_meta, rel_man, rel_list = f"iceberg/{tname}/metadata/{seed_hex[:16]}.metadata.json", f"iceberg/{tname}/metadata/manifest-{seed_hex[:16]}.avro", f"iceberg/{tname}/metadata/snap-{seed_hex[:16]}.avro"
        snap_id = (int.from_bytes(sha256(_canonical_json_bytes({"table": tname, "members": [{"remote_key": p.remote_key, "sha256": p.sha256, "size": p.size, "rows": p.rows} for p in ptbl.parts]})).digest()[:8], "big") & ((1 << 63) - 1)) or 1
        data_files = tuple(IcebergDataFileSpec(file_path=p.url, file_size_in_bytes=p.size, record_count=p.rows, partition_values=dict(p.partition_values), footer_stats=footer_stats_by_part.get((tname, p.remote_key))) for p in ptbl.parts)
        raw_snap = dp.synthesize_iceberg_v2_snapshot(
            table_name=tname, properties=contracts[tname]["schema"][0]["properties"], table_location=f"{rel_prefix_url}/iceberg/{tname}",
            metadata_location=f"{rel_prefix_url}/{rel_meta}", table_uuid=str(uuid5(NAMESPACE_URL, f"{catalog_id}:{tname}")),
            snapshot_id=snap_id, timestamp_ms=ts_ms, manifest_list=f"{rel_prefix_url}/{rel_list}", partition_keys=ptbl.partition_keys,
            summary={"operation": "append", "total-records": str(ptbl.rows), "total-data-files": str(len(ptbl.parts)), "total-files-size": str(ptbl.size), "ddk.external-custody": "immutable-zero-copy", "spicyentities.audience": "publishable", "spicyentities.source-release": publication.release_id},
            remote_rel_key=rel_meta, include_bytes=True, default_integer="long", include_name_mapping=True,
            data_files=data_files, manifest_url=f"{rel_prefix_url}/{rel_man}", manifest_rel_key=rel_man, manifest_list_rel_key=rel_list,
        )
        pinned_avro = tuple(dc_replace(a, remote_key=f"{destination.release_prefix}/{seed_hex}/{a.rel_key}") for a in raw_snap.avro_artifacts)
        snap = dc_replace(raw_snap, avro_artifacts=pinned_avro)
        iceberg_specs.append(snap)
        iceberg_by_table[tname] = snap
        avro_artifacts.extend(pinned_avro)

    cat_dir = Path(output_dir).resolve()
    cat_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="spicyentities-ddk-sidecar-") as tmp_dir:
        stage = Path(tmp_dir)
        (stage / "contracts").mkdir(parents=True, exist_ok=True)
        artifacts_cfg: dict[str, Any] = {"product": {"kind": "product", "path": "product.odps.json"}, "upstream-registries": {"kind": "product", "path": "upstream-registries.odps.json"}}
        catalog_ports: list[dict[str, Any]] = []
        ds_ids: dict[str, str] = {}
        disclosed_defs: dict[str, list[list[dict[str, Any]]]] = {}
        extra_aliases: set[str] = {"upstream-registries"}
        extra_ids: set[str] = {str(r["id"]) for r in active_rels}
        if concepts:
            (stage / "definitions").mkdir(parents=True, exist_ok=True)
            for c in concepts:
                (stage / f"definitions/{c['alias']}.json").write_text(json_dumps(c["document"]) + "\n", encoding="utf-8")
                artifacts_cfg[c["alias"]] = {"kind": "definition", "path": f"definitions/{c['alias']}.json"}
                extra_aliases.add(c["alias"])
                extra_ids.update(c["extra_ids"])
        for tn in ordered_names:
            meta = ALL_PUBLIC_CATALOG_META[tn]
            (stage / f"contracts/{meta.alias}.odcs.json").write_bytes(staged_bytes[tn])
            artifacts_cfg[meta.alias] = {"kind": "dataset", "path": f"contracts/{meta.alias}.odcs.json", "object": tn, "catalogId": meta.catalog_id, "role": meta.role, "origin": meta.origin}
            catalog_ports.append({"product": "product" if meta.hosted_parquet else "upstream-registries", "direction": "output", "port": meta.alias, "version": version, "dataset": meta.alias})
            ds_ids[meta.alias] = meta.catalog_id
            extra_aliases.update((meta.alias, tn))
            extra_ids.add(str(contracts[tn]["id"]))
            disclosed_defs[meta.catalog_id] = _disclosed_field_paths(contracts[tn]["schema"][0]["properties"])
        (stage / "product.odps.json").write_text(json_dumps(product_doc) + "\n", encoding="utf-8")
        (stage / "upstream-registries.odps.json").write_text(json_dumps(upstream_prod) + "\n", encoding="utf-8")
        (stage / "recipes").mkdir(parents=True, exist_ok=True)
        staged_recipes = []
        for rs in _PUBLIC_RECIPE_SPECS:
            (stage / f"recipes/{rs['filename']}").write_text(rs["sql_text"], encoding="utf-8")
            staged_recipes.append({"id": rs["id"], "title": rs["title"], "notes": list(rs["notes"]), "sql": f"recipes/{rs['filename']}", "dialect": rs["dialect"], "inputs": dict(rs["inputs"]), "relationships": list(rs["relationships"]), "parameters": deepcopy(rs["parameters"]), "resultDataset": rs["resultDataset"]})
            extra_ids.add(str(rs["id"]))
        project_extensions = {LOOKUP_KEYS_EXT: list(active_lks), SEARCH_SOURCE_MAP_EXT: deepcopy(dict(_PUBLIC_SEARCH_SOURCE_MAP)), DERIVATIONS_EXT: list(active_derivs), READ_PRESETS_EXT: list(_PUBLIC_READ_PRESETS), DISCOVERY_EXT: discovery_ext}
        if located_key_indexes:
            project_extensions[dp.KEY_INDEXES_EXT] = {"schemaVersion": 1, "indexes": located_key_indexes}
        catalog_cfg: dict[str, Any] = {"id": catalog_id, "ports": catalog_ports, "relationships": list(active_rels), "recipes": staged_recipes}
        if clean_peer_imports:
            catalog_cfg["imports"] = deepcopy(clean_peer_imports)
            extra_ids.update(d["id"] for d in clean_peer_imports.values())
        project_path = stage / "project.ddk.json"
        project_path.write_text(json_dumps({"specVersion": "0.1", "kind": "project", "id": project_id, "version": version, "extensions": project_extensions, "artifacts": artifacts_cfg, "imports": {}, "requiredChecks": ["core.documents", "core.references", "core.datasets", "core.policies"], "catalog": catalog_cfg}) + "\n", encoding="utf-8")

        meta_rec = {"uri": f"urn:ddk:external-metadata:{seed_hex}"}
        meta_versions, meta_reps, version_ids, rep_ids, granted_locs = [], [], [], [], []
        for spec in pub_specs:
            tn, ptbl = spec.name, publication.tables[spec.name]
            alias, single = ptbl.meta.alias, len(ptbl.parts) == 1 and not ptbl.partition_keys
            if single:
                p0 = ptbl.parts[0]
                ver_digest, loc = p0.sha256, p0.url
                ref_val: dict[str, Any] = {"location": loc, "sha256": p0.sha256, "remoteKey": p0.remote_key, **({"footerSha256": footer_stats_by_part[(tn, p0.remote_key)].footer_sha256} if (tn, p0.remote_key) in footer_stats_by_part else {})}
            else:
                ver_digest = sha256(_canonical_json_bytes([[p.remote_key, p.sha256, p.size, p.rows] for p in ptbl.parts])).hexdigest()
                loc = f"{clean_base}/spicyentities/{publication.prefix}/{tn}" if publication.prefix.startswith("releases/") else ptbl.parts[0].url
                ref_val = {"location": loc, "sha256": ver_digest}
            vid, rid = f"urn:ddk:version:external:{alias}:{ver_digest[:16]}", f"urn:ddk:rep:external:{alias}:{ver_digest[:16]}"
            version_ids.append(vid)
            rep_ids.append(rid)
            granted_locs.extend([loc, *(p.url for p in ptbl.parts)])
            meta_versions.append({"id": vid, "dataset": alias, "reference": {"scheme": "urn:ddk:version:external-parquet-sha256", "authority": authority, "value": ref_val}, "retention": "present", "scope": f"External immutable publishable Parquet release for {tn} ({publication.release_id})", "record": meta_rec, "sources": []})
            rep_entry: dict[str, Any] = {"id": rid, "version": vid, "kind": "table", "availability": "available", "location": loc, "mediaType": "application/vnd.apache.parquet", "byteSize": ptbl.size, "rowCount": ptbl.rows, "record": meta_rec, "icebergSnapshot": iceberg_by_table[tn].to_catalog_dict()}
            if single and (tn, ptbl.parts[0].remote_key) in footer_stats_by_part:
                rep_entry["footerSha256"] = footer_stats_by_part[(tn, ptbl.parts[0].remote_key)].footer_sha256
            if not single:
                rep_entry["members"] = [{"path": p.url, "sha256": p.sha256, "byteSize": p.size, "rowCount": p.rows, **({"footerSha256": footer_stats_by_part[(tn, p.remote_key)].footer_sha256} if (tn, p.remote_key) in footer_stats_by_part else {}), **({"partitionValues": dict(p.partition_values)} if p.partition_values else {})} for p in ptbl.parts]
            meta_reps.append(rep_entry)

        ext_rel_id = f"urn:ddk:release:external:{seed_hex[:24]}"
        meta_path, policy_path = stage / "metadata.json", stage / "disclosure.policy.json"
        meta_path.write_text(json_dumps({"versions": meta_versions, "representations": meta_reps, "releases": [{"id": ext_rel_id, "reference": {"scheme": "urn:ddk:external-release", "authority": authority, "value": publication.release_id}, "members": sorted(version_ids), "membership": "complete", "record": meta_rec}], "selections": [{"authority": authority, "purpose": purpose, "release": ext_rel_id, "observedAt": eff_observed_at, "record": meta_rec}]}) + "\n", encoding="utf-8")
        policy_path.write_text(json_dumps({"identifiers": sorted({catalog_id, project_id, DEFAULT_PRODUCT_ID, UPSTREAM_PRODUCT_ID, authority, ext_rel_id, *ds_ids.values(), *version_ids, *rep_ids, *extra_ids}), "aliases": sorted(extra_aliases), "locations": sorted(set(granted_locs)), "nativeReferences": sorted({*version_ids, ext_rel_id}), "definitionFields": disclosed_defs, "recipes": sorted(str(r["id"]) for r in _PUBLIC_RECIPE_SPECS), "descriptions": True, "projectExtensions": [{"project": {"id": project_id, "version": version}, "extensions": sorted(project_extensions)}]}) + "\n", encoding="utf-8")

        akw: dict[str, Any] = {"metadata": meta_path, "metadata_adapter": "local", "exports": ("dcat", "graph"), "output": cat_dir, "current_selection": (authority, purpose), "audience": DEFAULT_AUDIENCE, "disclosure_policy": policy_path, "permitted_roots": (stage,)}
        if resolved_docspec is not None:
            akw.update(docspec=resolved_docspec, required_groups=("catalog.recipes",))
        if peer_catalogs:
            akw["peer_catalogs"] = peer_catalogs
        assembled = assemble_catalog(project_path, **akw)
        if assembled.report.get("decision") != "passed":
            raise SidecarError(f"DDK public catalog assembly failed: {json_dumps(assembled.report)}")
    # Assembly silently drops an index on a column that the catalog doesn't disclose.
    kept_indexes = (json.loads((cat_dir / "catalog.ddk.json").read_bytes())["extensions"].get(dp.KEY_INDEXES_EXT) or {}).get("indexes") or []
    if kept_indexes != located_key_indexes:
        raise SidecarError(f"Catalog keeps {len(kept_indexes)} of {len(located_key_indexes)} key indexes; check their column names")

    (cat_dir / "catalog.lock.json").write_bytes(dp.bind_iceberg_snapshots_to_lock((cat_dir / "catalog.lock.json").read_bytes(), iceberg_specs))
    frozen_release = export_frozen_catalog_release(cat_dir)

    completed_outputs: dict[str, dict[str, Any]] = {}
    logical_tables: list[dp.LogicalTableSpec] = []
    for ext_table in external_tables:
        tname = ext_table.table_name
        l_members = []
        for m in ext_table.members:
            out_name = m.output_name or tname
            completed_outputs[out_name] = {"sha256": m.sha256, "size": m.size, "rows": m.rows}
            l_members.append(dp.LogicalTableMemberSpec(output_name=out_name, partition_values=dict(m.partition_values), remote_rel_key=m.remote_key, content_type="application/vnd.apache.parquet", external_url=m.url, preserve_remote_key=True, footer_sha256=m.footer_sha256, allow_insecure_http=allow_insecure_http))
        logical_tables.append(dp.LogicalTableSpec(table_name=tname, partition_keys=ext_table.partition_keys, members=tuple(l_members), iceberg_snapshot=iceberg_by_table[tname], source_mode="pinned"))

    has_exp_ptr = (expected_pointer is not None) or (expected_prior_release_id is not _SENTINEL)
    if expected_pointer is not None:
        eff_exp_ptr = expected_pointer
    elif expected_prior_release_id in (_SENTINEL, None):
        eff_exp_ptr = dp.ExpectedPointer.absent()
    else:
        ptr_s = pointer_storage if pointer_storage is not None else eff_storage
        if ptr_s is not None:
            raw_ptr, etag = ptr_s.get_bytes(destination.pointer_key), ptr_s.head_object(destination.pointer_key).get("etag")
            if not etag:
                raise SidecarError(f"Live pointer {destination.pointer_key!r} is missing ETag required for CAS")
            eff_exp_ptr = dp.ExpectedPointer.present(etag, sha256(raw_ptr).hexdigest(), len(raw_ptr))
        else:
            eff_exp_ptr = dp.ExpectedPointer.absent()

    plan = dp.build_remote_publication_plan(
        job_inputs={"dataset": dataset, "operation": eff_operation, "expected_epoch": 1, "expected_selection_revision": 1, "job_request_digest": seed_hex, "policy_id": "urn:ddk:policy:external-generation-bridge:1", "candidate": {"manifest": {"digest": seed_hex}}, "accepted_qualification": {"status": "passed", "mode": "external-generation-bridge"}, "completed_outputs": completed_outputs},
        catalog_release=frozen_release, logical_tables=logical_tables, destination=destination, operation=eff_operation, expected_pointer=eff_exp_ptr, release_id=seed_hex, compact_pointer=True,
    )
    if bundle_dir is not None:
        bdir = Path(bundle_dir).resolve()
        bdir.mkdir(parents=True, exist_ok=True)
        (bdir / "current.json").write_bytes(plan.pointer_bytes)
        (bdir / "release.manifest.json").write_bytes(plan.manifest_bytes)
        for snap in iceberg_specs:
            if snap.metadata_bytes is not None and snap.remote_rel_key:
                p = bdir / snap.remote_rel_key
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(snap.metadata_bytes)
            for art in snap.avro_artifacts:
                p = bdir / art.rel_key
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(art.data)

    sidecar = SidecarBundle(
        bundle=dp.ExternalGenerationBundle(release_id=plan.release_id, dataset=dataset, operation=eff_operation, destination=destination, catalog_dir=cat_dir, catalog_release=frozen_release, plan=plan, tables=tuple(external_tables), iceberg_snapshots=tuple(iceberg_specs), schema_parity=tuple(parity_reports), lock_sha256=frozen_release.lock_sha256, catalog_sha256=frozen_release.catalog_sha256, expected_prior_release_id=... if expected_prior_release_id is _SENTINEL else expected_prior_release_id, has_explicit_expected_pointer=has_exp_ptr),
        publication=publication, iceberg_avro_artifacts=tuple(avro_artifacts), footer_stats_by_table=footer_stats_by_table, sidecar_prefix=clean_prefix, observed_at=eff_observed_at,
    )
    audit_sidecar_bundle(sidecar)
    return sidecar


def _read_pointer_release(pointer_key: str, *, storage: Any | None = None, fetcher: AnonymousPublicFetcher | None = None, require_etag: bool = False) -> tuple[str | None, dp.ExpectedPointer]:
    try:
        head_ptr = storage.head_object(pointer_key) if (require_etag and storage is not None) else {}
        raw_ptr = storage.get_bytes(pointer_key) if storage is not None else (fetcher(pointer_key)[0] if fetcher is not None else None)
    except Exception as exc:
        if getattr(exc, "http_status", None) == 404 or getattr(exc, "code", None) == "CATALOG-OBJECT-MISSING":
            return None, dp.ExpectedPointer.absent()
        raise
    if raw_ptr is None:
        return None, dp.ExpectedPointer.absent()
    doc = json.loads(raw_ptr)
    if not isinstance(doc, Mapping) or not isinstance(doc.get("release_id"), str):
        raise SidecarError(f"Existing live pointer {pointer_key!r} is missing valid release_id")
    if not require_etag:
        return doc["release_id"], dp.ExpectedPointer.absent()
    if not (etag := head_ptr.get("etag")):
        raise SidecarError(f"Live pointer {pointer_key!r} is missing ETag required for CAS")
    return doc["release_id"], dp.ExpectedPointer.present(etag, sha256(raw_ptr).hexdigest(), len(raw_ptr))


def _resolve_origin_pointer_state(pointer_key: str, *, storage: Any) -> tuple[str | None, dp.ExpectedPointer]:
    return _read_pointer_release(pointer_key, storage=storage, require_etag=True)


def _resolve_live_prior_release_id(pointer_key: str, *, storage: Any | None = None, fetcher: AnonymousPublicFetcher | None = None) -> str | None:
    return _read_pointer_release(pointer_key, storage=storage, fetcher=fetcher, require_etag=False)[0]


def dry_run_sidecar(
    *, publication_manifest: Path | None = None, public_dir: Path | None = None, publication_url: str = DEFAULT_PUBLICATION_URL,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL, sidecar_prefix: str = SIDECAR_PREFIX, bucket: str = DEFAULT_BUCKET,
    storage: Any | None = None, fetcher: AnonymousPublicFetcher | None = None, output_dir: Path | str | None = None,
    bundle_dir: Path | str | None = None, expected_prior_release_id: Any = "auto", observed_at: str | None = None,
    user_agent: str = SIDECAR_USER_AGENT, allow_insecure_http: bool = False, docspec: Path | str | None = None, require_docspec_recipe_gate: bool = False, key_indexes: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    active_fetcher = fetcher or AnonymousPublicFetcher(public_base_url, user_agent=user_agent, allow_insecure_http=allow_insecure_http)
    active_storage = storage if storage is not None else PublicHttpReadOnlyStorage(active_fetcher)
    publication = load_publication_manifest(publication_manifest=publication_manifest, public_dir=public_dir, publication_url=publication_url, fetcher=active_fetcher, public_base_url=public_base_url, user_agent=user_agent, allow_insecure_http=allow_insecure_http)
    pointer_key = f"{validate_sidecar_prefix(sidecar_prefix)}/current.json"
    eff_prior = _resolve_live_prior_release_id(pointer_key, storage=active_storage, fetcher=active_fetcher) if expected_prior_release_id == "auto" else (None if expected_prior_release_id == "none" else expected_prior_release_id)
    with tempfile.TemporaryDirectory(prefix="spicyentities-ddk-dryrun-") as tmp_dir:
        sidecar = build_sidecar_bundle(publication, key_indexes=key_indexes, output_dir=Path(output_dir) if output_dir is not None else Path(tmp_dir) / "catalog", bundle_dir=bundle_dir, bucket=bucket, sidecar_prefix=sidecar_prefix, expected_prior_release_id=eff_prior, storage=active_storage, pointer_storage=storage if storage is not None else active_storage, verify_schema_parity=True, observed_at=observed_at, user_agent=user_agent, allow_insecure_http=allow_insecure_http, docspec=docspec, require_docspec_recipe_gate=require_docspec_recipe_gate)
        dry_receipt = dp.dry_run_remote_publication(sidecar.bundle, storage=active_storage, expected_prior_release_id=eff_prior, verify_schema_parity=False, allow_insecure_http=allow_insecure_http)
    return {**dry_receipt, "dry_run": True, "source_release_id": publication.release_id, "source_lock_sha256": publication.lock_sha256, "tables": len(publication.tables), "iceberg_snapshots": len(sidecar.bundle.iceberg_snapshots), "iceberg_avro_artifacts": len(sidecar.iceberg_avro_artifacts), "planned_avro_keys": [a.remote_key for a in sidecar.iceberg_avro_artifacts], "schema_parity_passed": len(sidecar.bundle.schema_parity), "lock_sha256": sidecar.bundle.lock_sha256, "catalog_sha256": sidecar.bundle.catalog_sha256, "observed_at": sidecar.observed_at}


def _storage_has_key(storage: Any, key: str) -> bool:
    try:
        storage.head_object(key)
        return True
    except Exception:
        return False


def _require_live_lookups(
    storage: Any,
    destination: dp.RemoteDestination,
    prior: str,
    pointer: dp.ExpectedPointer,
    key_indexes: Sequence[Mapping[str, Any]],
    *,
    allow_insecure_http: bool,
) -> None:
    """Read the same origin generation as the conditional write, never a cached CDN copy."""
    def fetch(key: str) -> tuple[bytes, str | None]:
        if key == destination.pointer_key:
            return storage.get_bytes(key, if_match=pointer.etag), pointer.etag
        return storage.get_bytes(key), None

    catalog = dp.verify_http_consumer_readback(
        fetch,
        destination,
        expected_release_id=prior,
        verify_member_head=False,
        allow_insecure_http=allow_insecure_http,
    )["catalog"]
    supplied = {_lookup_key(entry) for entry in key_indexes}
    extension = catalog["extensions"].get(dp.KEY_INDEXES_EXT)
    if extension is None:
        return
    if (
        not isinstance(extension, Mapping)
        or extension.get("schemaVersion") != 1
        or not isinstance(extension.get("indexes"), list)
    ):
        raise SidecarError("Cannot verify the live key indexes")
    missing = {_lookup_key(entry) for entry in extension["indexes"]} - supplied
    if missing:
        raise SidecarError(
            f"Refusing to drop live key indexes {sorted(missing)}. "
            "Pass --key-indexes with lookup files rebuilt for this release."
        )


def check_sidecar_replacement(
    *,
    storage: Any,
    bucket: str,
    sidecar_prefix: str,
    public_base_url: str,
    expected_prior_release_id: str | None,
    key_indexes: Sequence[Mapping[str, Any]],
    staged_dir: Path | None = None,
    allow_insecure_http: bool = False,
) -> tuple[str | None, dp.ExpectedPointer]:
    """Check the origin before any upload. An omitted ID permits an empty destination only."""
    if expected_prior_release_id not in (None, "none") and not _HEX64_RE.fullmatch(expected_prior_release_id):
        raise SidecarError("Expected the exact prior DDK release ID or none for an empty destination")
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    pointer_key = f"{clean_prefix}/current.json"
    live_prior, origin_ptr = _resolve_origin_pointer_state(pointer_key, storage=storage)
    eff_prior = None if expected_prior_release_id == "none" else expected_prior_release_id
    if live_prior != eff_prior:
        raise CatalogError(
            "CATALOG-REMOTE-CONFLICT",
            f"CAS precondition failed: live release_id {live_prior!r} differs from expected {eff_prior!r}",
        )
    if live_prior is not None:
        destination = make_sidecar_destination(
            bucket=bucket, sidecar_prefix=clean_prefix, public_base_url=public_base_url,
            allow_insecure_http=allow_insecure_http,
        )
        _require_live_lookups(
            storage, destination, live_prior, origin_ptr, key_indexes,
            allow_insecure_http=allow_insecure_http,
        )
    # Refresh moves the public selection first. Verify the proposed indexes
    # against the staged files and their uploaded objects before that write.
    if staged_dir is not None and key_indexes:
        publication = load_publication_manifest(
            publication_manifest=staged_dir / "publication.v2.json", public_dir=staged_dir,
            public_base_url=public_base_url, allow_insecure_http=allow_insecure_http,
        )
        with tempfile.TemporaryDirectory(prefix="spicyentities-index-check-") as tmp_dir:
            sidecar = build_sidecar_bundle(
                publication, output_dir=Path(tmp_dir) / "catalog", bucket=bucket,
                sidecar_prefix=clean_prefix, key_indexes=key_indexes, verify_schema_parity=True,
                expected_prior_release_id=live_prior, expected_pointer=origin_ptr,
                allow_insecure_http=allow_insecure_http,
            )
            _check_key_index_files(
                json.loads((sidecar.bundle.catalog_dir / "catalog.ddk.json").read_bytes()),
                fetcher=AnonymousPublicFetcher(public_base_url, allow_insecure_http=allow_insecure_http),
                storage=storage,
            )
    return live_prior, origin_ptr


def publish_sidecar(
    *, storage: SidecarStorageAdapter | Any, publication_manifest: Path | None = None, public_dir: Path | None = None,
    publication_url: str = DEFAULT_PUBLICATION_URL, public_base_url: str = DEFAULT_PUBLIC_BASE_URL, sidecar_prefix: str = SIDECAR_PREFIX,
    bucket: str = DEFAULT_BUCKET, fetcher: AnonymousPublicFetcher | None = None, output_dir: Path | str | None = None,
    bundle_dir: Path | str | None = None, expected_prior_release_id: str | None = None, observed_at: str | None = None,
    user_agent: str = SIDECAR_USER_AGENT, allow_insecure_http: bool = False, docspec: Path | str | None = None, require_docspec_recipe_gate: bool = False, key_indexes: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    clean_prefix = validate_sidecar_prefix(sidecar_prefix)
    eff_prior, origin_ptr = check_sidecar_replacement(
        storage=storage, bucket=bucket, sidecar_prefix=clean_prefix, public_base_url=public_base_url,
        expected_prior_release_id=expected_prior_release_id, key_indexes=key_indexes,
        allow_insecure_http=allow_insecure_http,
    )
    active_fetcher = fetcher or AnonymousPublicFetcher(public_base_url, user_agent=user_agent, allow_insecure_http=allow_insecure_http)
    publication = load_publication_manifest(publication_manifest=publication_manifest, public_dir=public_dir, publication_url=publication_url, fetcher=active_fetcher, public_base_url=public_base_url, user_agent=user_agent, allow_insecure_http=allow_insecure_http)
    read_storage = storage if all(p.local_path is None for t in publication.tables.values() for p in t.parts) and _storage_has_key(storage, publication.tables["people"].parts[0].remote_key) else PublicHttpReadOnlyStorage(active_fetcher)
    with tempfile.TemporaryDirectory(prefix="spicyentities-ddk-publish-") as tmp_dir:
        sidecar = build_sidecar_bundle(publication, key_indexes=key_indexes, output_dir=Path(output_dir) if output_dir is not None else Path(tmp_dir) / "catalog", bundle_dir=bundle_dir, bucket=bucket, sidecar_prefix=clean_prefix, expected_prior_release_id=eff_prior, expected_pointer=origin_ptr, storage=read_storage, pointer_storage=storage, verify_schema_parity=True, observed_at=observed_at, user_agent=user_agent, allow_insecure_http=allow_insecure_http, docspec=docspec, require_docspec_recipe_gate=require_docspec_recipe_gate)
        _check_key_index_files(
            json.loads((sidecar.bundle.catalog_dir / "catalog.ddk.json").read_bytes()),
            fetcher=active_fetcher, storage=storage,
        )
        pub_receipt = dp.publish_and_verify_remote_publication(sidecar.bundle, storage=storage, anonymous_fetch=active_fetcher, expected_prior_release_id=eff_prior, verify_schema_parity=False, verify_member_bytes=False, allow_insecure_http=allow_insecure_http, user_agent=active_fetcher.user_agent)

    avro_keys = {a.remote_key for a in sidecar.iceberg_avro_artifacts if a.remote_key is not None}
    return {
        **pub_receipt, "pointer_sha256": sidecar.bundle.plan.pointer_sha256, "lock_sha256": sidecar.bundle.lock_sha256,
        "catalog_sha256": sidecar.bundle.catalog_sha256, "source_release_id": publication.release_id, "source_lock_sha256": publication.lock_sha256,
        "tables": len(publication.tables), "iceberg_snapshots": len(sidecar.bundle.iceberg_snapshots),
        "iceberg_avro_uploaded": [k for k in pub_receipt.get("uploaded_keys", ()) if k in avro_keys],
        "iceberg_avro_reused": [k for k in pub_receipt.get("reused_keys", ()) if k in avro_keys],
        "iceberg_avro_verified": len(sidecar.iceberg_avro_artifacts), "observed_at": sidecar.observed_at,
    }


def verify_local_bundle(bundle_dir: Path | str, *, public_base_url: str = DEFAULT_PUBLIC_BASE_URL) -> dict[str, Any]:
    root = Path(bundle_dir).resolve(strict=True)
    for rel in ("current.json", "release.manifest.json", "catalog/catalog.ddk.json", "catalog/catalog.lock.json"):
        if not (root / rel).is_file():
            raise SidecarError(f"Missing required sidecar bundle artifact: {root / rel}")
    pointer_doc = json.loads((root / "current.json").read_bytes())
    manifest_bytes = (root / "release.manifest.json").read_bytes()
    manifest_doc, cat_doc = json.loads(manifest_bytes), json.loads((root / "catalog/catalog.ddk.json").read_bytes())
    if pointer_doc.get("schema_version") != "ddk-remote-pointer-v1":
        raise SidecarError(f"Invalid pointer schema_version: {pointer_doc.get('schema_version')!r}")
    if sha256(manifest_bytes).hexdigest() != (pointer_doc.get("release_manifest") or {}).get("sha256"):
        raise SidecarError("release.manifest.json SHA-256 disagrees with current.json pin")
    logical_tables = manifest_doc.get("logical_tables", [])
    hosted = {t.get("table_name") for t in logical_tables}
    if hosted not in _valid_public_families():
        raise SidecarError("Unexpected public table family")
    seen_aliases, hosted_aliases, cat_violations = _check_catalog_datasets(cat_doc, hosted, label="local")
    if cat_violations:
        raise SidecarError(cat_violations[0])

    member_counts = {str(t.get("table_name") or ""): len(t.get("members") or ()) for t in logical_tables}
    req_parquet_prefix, req_sidecar_prefix, rel_id = f"{public_base_url.rstrip('/')}/spicyentities/releases/", f"{public_base_url.rstrip('/')}/{SIDECAR_PREFIX}/", pointer_doc["release_id"]
    avro_checked = 0
    for snap in pointer_doc.get("iceberg_snapshots") or ():
        tn = str(snap.get("table_name") or "")
        if _is_forbidden_table_name(tn) or tn not in hosted:
            raise SidecarError(f"Forbidden table in Iceberg snapshots: {tn!r}")
        rel_meta, rel_list, rel_man = f"iceberg/{tn}/metadata/{rel_id[:16]}.metadata.json", f"iceberg/{tn}/metadata/snap-{rel_id[:16]}.avro", f"iceberg/{tn}/metadata/manifest-{rel_id[:16]}.avro"
        meta_bytes = (root / rel_meta).read_bytes()
        if sha256(meta_bytes).hexdigest() != snap.get("metadata_sha256"):
            raise SidecarError(f"Iceberg metadata SHA-256 mismatch for {tn!r}")
        ml_url = str(snap.get("manifest_list") or "")
        if not ml_url.startswith(req_sidecar_prefix) or not ml_url.endswith(f"/releases/{rel_id}/{rel_list}"):
            raise SidecarError(f"Iceberg snapshot manifest_list URL {ml_url!r} is invalid for {tn!r}")
        if violations := _verify_iceberg_table_artifacts(table_name=tn, meta_bytes=meta_bytes, ml_bytes=(root / rel_list).read_bytes(), man_bytes=(root / rel_man).read_bytes(), expected_man_url=ml_url[: -len(rel_list)] + rel_man, expected_data_files=member_counts.get(tn, 1), req_parquet_prefix=req_parquet_prefix):
            raise SidecarError(violations[0])
        avro_checked += 2
    return {"verified": True, "release_id": rel_id, "tables": len(hosted_aliases), "catalog_datasets": len(seen_aliases), "upstream_l1_sources": len(PUBLIC_L1_SOURCE_META), "iceberg_snapshots": len(pointer_doc.get("iceberg_snapshots") or ()), "iceberg_avro_checked": avro_checked}


def _check_key_index_files(
    cat_doc: Mapping[str, Any], *, fetcher: AnonymousPublicFetcher, storage: SidecarStorageAdapter | None = None,
) -> int:
    """Check the origin when publishing, then require the declared size at the public address."""
    entries = ((cat_doc.get("extensions") or {}).get(dp.KEY_INDEXES_EXT) or {}).get("indexes") or ()
    for entry in entries:
        if storage is not None:
            key = urlsplit(entry["url"]).path.lstrip("/")
            size = storage.head_object(key)["size"]
            if size != entry["byteSize"]:
                raise SidecarError(f"Key index {key!r} has {size} bytes at origin, expected {entry['byteSize']}")
        size = fetcher.head_url(entry["url"])["size"]
        if size != entry["byteSize"]:
            raise SidecarError(f"Key index {entry['dataset']!r} {entry['columns']!r} has {size} bytes at {entry['url']!r}, expected {entry['byteSize']}")
    return len(entries)


def verify_live_sidecar(
    *, public_base_url: str = DEFAULT_PUBLIC_BASE_URL, sidecar_prefix: str = SIDECAR_PREFIX, bucket: str = DEFAULT_BUCKET,
    fetcher: AnonymousPublicFetcher | None = None, expected_release_id: str | None = None, user_agent: str = SIDECAR_USER_AGENT,
    timeout: float = 30.0, allow_insecure_http: bool = False,
) -> dict[str, Any]:
    clean_base, clean_prefix = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http), validate_sidecar_prefix(sidecar_prefix)
    active = fetcher or AnonymousPublicFetcher(clean_base, user_agent=user_agent, timeout=timeout, allow_insecure_http=allow_insecure_http)
    dest = make_sidecar_destination(bucket=bucket, sidecar_prefix=clean_prefix, public_base_url=clean_base, allow_insecure_http=allow_insecure_http)
    try:
        readback = dp.verify_http_consumer_readback(active, dest, expected_release_id=expected_release_id, verify_member_bytes=False, allow_insecure_http=allow_insecure_http, user_agent=active.user_agent, timeout=timeout)
    except CatalogError:
        raise
    except ValueError as exc:
        raise SidecarError(str(exc)) from exc

    manifest_doc, cat_doc = readback["manifest"], readback["catalog"]
    logical_tables = manifest_doc.get("logical_tables", [])
    hosted = {t.get("table_name") for t in logical_tables}
    if hosted not in _valid_public_families():
        raise SidecarError("Unexpected public table family")
    live_aliases, hosted_aliases, cat_violations = _check_catalog_datasets(cat_doc, hosted, label="live")
    if cat_violations:
        raise SidecarError(cat_violations[0])

    req_parquet_prefix, req_rel_prefix = f"{clean_base}/spicyentities/releases/", f"{clean_base}/{clean_prefix}/releases/{readback['release_id']}/"
    member_counts = {str(t.get("table_name") or ""): len(t.get("members") or ()) for t in logical_tables}
    ml_verified = man_verified = 0
    for snap in manifest_doc.get("iceberg_snapshots") or ():
        tn = str(snap.get("table_name") or "")
        if _is_forbidden_table_name(tn) or tn not in hosted:
            raise SidecarError(f"Live Iceberg snapshot contains forbidden table {tn!r}")
        meta_url, ml_url = str(snap.get("metadata_location") or ""), str(snap.get("manifest_list") or "")
        if not meta_url.startswith(req_rel_prefix) or not ml_url.startswith(req_rel_prefix):
            raise SidecarError(f"Live Iceberg URL for {tn!r} outside {req_rel_prefix!r}")
        meta_bytes, ml_bytes = active.fetch_url(meta_url)[0], active.fetch_url(ml_url)[0]
        ml_entries = decode_iceberg_manifest_list(ml_bytes)
        if len(ml_entries) != 1 or not ml_entries[0]["manifest_path"].startswith(req_rel_prefix):
            raise SidecarError(f"Live Iceberg manifest_list for {tn!r} invalid")
        man_url = ml_entries[0]["manifest_path"]
        ml_verified += 1
        man_bytes = active.fetch_url(man_url)[0]
        if violations := _verify_iceberg_table_artifacts(table_name=tn, meta_bytes=meta_bytes, ml_bytes=ml_bytes, man_bytes=man_bytes, expected_man_url=man_url, expected_data_files=member_counts.get(tn, 1), req_parquet_prefix=req_parquet_prefix):
            raise SidecarError(violations[0])
        man_verified += 1
    if any(not str(m.get("url") or "").startswith(req_parquet_prefix) for lt in logical_tables for m in (lt.get("members") or ())):
        raise SidecarError(f"Live member URL outside {req_parquet_prefix!r}")
    key_indexes_verified = _check_key_index_files(cat_doc, fetcher=active)
    return {"verified": True, "release_id": readback["release_id"], "pointer_key": dest.pointer_key, "pointer_url": f"{clean_base}/{dest.pointer_key}", "tables": len(hosted_aliases), "catalog_datasets": len(live_aliases), "upstream_l1_sources": len(PUBLIC_L1_SOURCE_META), "verified_iceberg_snapshots": len(readback["verified_iceberg_snapshots"]), "verified_manifest_lists": ml_verified, "verified_manifests": man_verified, "verified_key_indexes": key_indexes_verified, "verified_members": len(readback["verified_members"]), "public_bytes_read": readback["public_bytes_read"]}


def _json_safe(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return sorted(_json_safe(i) for i in value)
    if isinstance(value, (list, tuple)):
        return [_json_safe(i) for i in value]
    return str(value) if isinstance(value, Path) else value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m spicyentities.ddk_sidecar", description="Build, verify, and publish SpicyEntities zero-copy DDK remote catalog sidecar.")
    sub = parser.add_subparsers(dest="command", required=True)
    def _src(p: argparse.ArgumentParser) -> None:
        p.add_argument("--publication-manifest", type=Path)
        p.add_argument("--public-dir", type=Path)
        p.add_argument("--catalog-dir", type=Path)
        p.add_argument("--data-dir", type=Path)
        p.add_argument("--publication-url", default=DEFAULT_PUBLICATION_URL)
        p.add_argument("--public-base-url", default=DEFAULT_PUBLIC_BASE_URL)
        p.add_argument("--sidecar-prefix", default=SIDECAR_PREFIX)
        p.add_argument("--bucket", default=os.environ.get("R2_BUCKET_NAME") or DEFAULT_BUCKET)
        p.add_argument("--observed-at", default=None)
        p.add_argument("--user-agent", default=SIDECAR_USER_AGENT)
        p.add_argument("--docspec", type=Path, default=None)
        p.add_argument("--allow-insecure-http", action="store_true")
        p.add_argument("--key-indexes", type=Path, default=None, help="JSON list of lookup files to declare")
    bld = sub.add_parser("build", help="Build and audit a local zero-copy DDK sidecar bundle")
    _src(bld)
    bld.add_argument("--output-dir", type=Path, required=True)
    ver = sub.add_parser("verify", help="Verify a local sidecar bundle or live HTTPS readback")
    vm = ver.add_mutually_exclusive_group(required=True)
    vm.add_argument("--bundle-dir", type=Path)
    vm.add_argument("--live", action="store_true")
    ver.add_argument("--public-base-url", default=DEFAULT_PUBLIC_BASE_URL)
    ver.add_argument("--sidecar-prefix", default=SIDECAR_PREFIX)
    ver.add_argument("--bucket", default=os.environ.get("R2_BUCKET_NAME") or DEFAULT_BUCKET)
    ver.add_argument("--expected-release-id", default=None)
    ver.add_argument("--user-agent", default=SIDECAR_USER_AGENT)
    ver.add_argument("--allow-insecure-http", action="store_true")
    pub = sub.add_parser("publish", help="Dry-run or publish zero-copy DDK sidecar atomically to R2")
    _src(pub)
    pub.add_argument("--endpoint", default=os.environ.get("R2_ENDPOINT"))
    pub.add_argument("--bundle-dir", type=Path, default=None)
    pub.add_argument("--expect-prior-release-id", help="Live DDK release ID, or none for an empty destination")
    pub.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "publish":
        if args.dry_run and args.expect_prior_release_id is None:
            args.expect_prior_release_id = "auto"
        elif not args.dry_run and args.expect_prior_release_id != "none" and not _HEX64_RE.fullmatch(args.expect_prior_release_id or ""):
            parser.error("publish requires --expect-prior-release-id with the exact DDK release ID or none for an empty destination")
    try:
        if args.command in {"build", "publish"} and getattr(args, "catalog_dir", None) is not None:
            with tempfile.TemporaryDirectory(prefix="spicyentities-sidecar-export-") as stage_export:
                stage_dir = Path(stage_export)
                pp.export_public_release(args.catalog_dir, stage_dir, data_dir=args.data_dir, base_url=f"{args.public_base_url.rstrip('/')}/spicyentities")
                return _run_with_public_dir(args, parser, public_dir=stage_dir)
        return _run_with_public_dir(args, parser, public_dir=getattr(args, "public_dir", None))
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


def _run_with_public_dir(args: argparse.Namespace, parser: argparse.ArgumentParser, *, public_dir: Path | None) -> int:
    key_indexes = json.loads(args.key_indexes.read_bytes()) if getattr(args, "key_indexes", None) else ()
    if getattr(args, "key_indexes", None) and not isinstance(key_indexes, list):
        raise SidecarError("--key-indexes must contain a JSON list")
    common = dict(key_indexes=key_indexes, publication_manifest=getattr(args, "publication_manifest", None), public_dir=public_dir, publication_url=getattr(args, "publication_url", DEFAULT_PUBLICATION_URL), public_base_url=args.public_base_url, sidecar_prefix=args.sidecar_prefix, bucket=args.bucket, observed_at=getattr(args, "observed_at", None), user_agent=args.user_agent, allow_insecure_http=args.allow_insecure_http, docspec=getattr(args, "docspec", None))
    if args.command == "build":
        out_root = args.output_dir.resolve()
        pub = load_publication_manifest(publication_manifest=args.publication_manifest, public_dir=public_dir, publication_url=args.publication_url, public_base_url=args.public_base_url, user_agent=args.user_agent, allow_insecure_http=args.allow_insecure_http)
        sc = build_sidecar_bundle(pub, key_indexes=key_indexes, output_dir=out_root / "catalog", bundle_dir=out_root, bucket=args.bucket, sidecar_prefix=args.sidecar_prefix, observed_at=args.observed_at, user_agent=args.user_agent, allow_insecure_http=args.allow_insecure_http, docspec=args.docspec)
        result: dict[str, Any] = {"status": "built", "output_dir": str(out_root), "release_id": sc.bundle.release_id, "source_release_id": pub.release_id, "lock_sha256": sc.bundle.lock_sha256, "catalog_sha256": sc.bundle.catalog_sha256, "tables": len(pub.tables), "iceberg_snapshots": len(sc.bundle.iceberg_snapshots), "iceberg_avro_artifacts": len(sc.iceberg_avro_artifacts), "schema_parity_passed": len(sc.bundle.schema_parity)}
    elif args.command == "verify":
        result = verify_local_bundle(args.bundle_dir, public_base_url=args.public_base_url) if args.bundle_dir is not None else verify_live_sidecar(public_base_url=args.public_base_url, sidecar_prefix=args.sidecar_prefix, bucket=args.bucket, expected_release_id=args.expected_release_id, user_agent=args.user_agent, allow_insecure_http=args.allow_insecure_http)
    else:
        validate_sidecar_prefix(args.sidecar_prefix)
        if args.dry_run:
            result = dry_run_sidecar(**common, bundle_dir=args.bundle_dir, expected_prior_release_id=args.expect_prior_release_id)
        else:
            if not args.endpoint:
                parser.error("publish requires --endpoint or R2_ENDPOINT (unless --dry-run)")
            storage = SidecarStorageAdapter(pp.make_r2_client(args.endpoint), bucket=args.bucket, sidecar_prefix=args.sidecar_prefix)
            result = publish_sidecar(storage=storage, **common, bundle_dir=args.bundle_dir, expected_prior_release_id=args.expect_prior_release_id)
    sys.stdout.write(json.dumps(_json_safe(result), indent=2, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
