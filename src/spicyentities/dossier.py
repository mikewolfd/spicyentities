"""Universal entity dossier reader over static SpicyEntities Parquet and Iceberg releases.

Supports three fail-closed read modes via :class:`DossierSource`:
- ``local_parquet``: local ``publication.v1.json`` or sharded ``publication.v2.json`` (``parts[]``)
  read through a hardened DuckDB ``:memory:`` connection with exact ``allowed_paths`` and
  ``enable_external_access=false``.
- ``http_range``: remote HTTPS ``publication.v1.json`` / ``publication.v2.json`` read via DuckDB
  ``httpfs`` HTTP Range requests with partition-pruned ``parts[]`` and explicit ``User-Agent``.
- ``iceberg_scan``: remote HTTPS ``ddk-catalogs/spicyentities/current.json`` pointer read via
  DuckDB ``iceberg_scan(...)`` after fail-closed ``metadata_sha256`` verification.

Privacy invariant (fail-closed): every queried table enforces ``audience = 'publishable'``.
Private individuals and ``internal_evidence_only`` rows are never surfaced, even on malformed
inputs. Default relationship queries enforce ``strict_links`` semantics
(``include_assumed_open=False``) and always surface explicit ``conflict`` flags.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict, defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, Literal

import duckdb

SCHEMA_VERSION = "spicyentities.dossier.v1"
SUPPORTED_PUBLICATION_SCHEMAS = frozenset(
    {
        "spicyentities.publication.v1",
        "spicyentities.publication.v2",
    }
)
DEFAULT_USER_AGENT = "spicyentities-dossier/1.0 (+https://spicygov.ai)"
DEFAULT_STATUTORY_NOTICE = (
    "Public SpicyEntities export containing strictly audience='publishable' entities, "
    "identifiers, positive crosswalk judgements, ratified witness decisions, and eligible "
    "standing relationships. Private individuals, quarantined/internal review records, "
    "campaign contribution edges (52 U.S.C. 30111(a)(4)), and financial-disclosure edges "
    "(5 U.S.C. 13107) are excluded and enforced fail-closed."
)

# Mirror publish_public.FORBIDDEN_INTERNAL_TABLES fail-closed without cross-stream coupling.
_FORBIDDEN_INTERNAL_TABLES = frozenset(
    {
        "identity_review_events",
        "identity-review-events",
        "ct_witness_appearances",
        "ct-witness-appearances",
        "review_queue",
        "review-queue",
        "bundle_identifier_claims",
        "bundle-identifier-claims",
        "relationship_mentions",
        "relationship-mentions",
        "entity_overrides",
        "entity-overrides",
        "entity_matches",
        "entity-matches",
        "ct_meetings",
        "ct-meetings",
        "witness_public_mint_admissions",
        "witness-public-mint-admissions",
    }
)
_FORBIDDEN_TABLE_PREFIXES = ("quarantine",)

# Tables that MUST carry an explicit `audience` column in SpicyEntities exports.
_AUDIENCE_REQUIRED_TABLES = frozenset(
    {
        "people",
        "organizations",
        "entity_resolution",
        "person_crosswalk",
        "organization_crosswalk",
        "entity_identifiers",
        "projected_relationships",
        "relationship_episodes",
        "government_units",
        "government_unit_codes",
        "government_unit_events",
        "entity_judgements",
        "witness_appearance_decisions",
    }
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_MAX_MANIFEST_BYTES = 32 * 1024 * 1024
_DEFAULT_HTTP_TIMEOUT = 30.0
_SOURCE_CACHE_MAX = 16

# Relationship bucket classifiers shared with power_diff.py.
CHILD_TO_PARENT_PREDICATES = frozenset(
    {
        "ultimate_parent",
        "subsidiary_of",
        "owned_by",
        "majority_owned_by",
    }
)
PARENT_TO_CHILD_PREDICATES = frozenset({"parent_of"})
OWNERSHIP_TREE_PREDICATES = CHILD_TO_PARENT_PREDICATES | PARENT_TO_CHILD_PREDICATES
OWNERSHIP_BUCKET_PREDICATES = OWNERSHIP_TREE_PREDICATES | frozenset(
    {
        "ten_percent_owner_of",
        "beneficial_owner_of",
    }
)
LEADERSHIP_PREDICATES = frozenset(
    {
        "director_of",
        "officer_of",
        "insider_other_role_of",
        "former_insider_role_of",
        "committee_member",
        "judge_of",
        "appointed_by",
        "appointed_to",
        "former_official_of",
        "executive_of",
        "board_member_of",
        "trustee_of",
        "chair_of",
        "member_of",
    }
)
LOBBYING_AND_FARA_PREDICATES = frozenset(
    {
        "lobbies_for",
        "lobbyist_at",
        "lobbied_for",
        "affiliated_organization",
        "foreign_entity_interest",
        "fara_agent_for",
        "fara_foreign_principal",
        "fara_registered_for",
        "represents_foreign_principal",
    }
)
SANCTIONS_AND_EXCLUSIONS_PREDICATES = frozenset(
    {
        "sanctioned_by",
        "excluded_by",
        "debarred_by",
        "ofac_sdn",
        "sam_exclusion",
        "blocked_by",
        "designated_by",
    }
)

ReadMode = Literal["local_parquet", "http_range", "iceberg_scan"]

MCP_TOOL_SCHEMAS: dict[str, dict[str, Any]] = {
    "get_entity_dossier": {
        "name": "get_entity_dossier",
        "description": (
            "Retrieve a complete publishable dossier for a SpicyEntities person, organization, "
            "or government unit, including 1-hop redirect resolution, crosswalk IDs, identifiers, "
            "labels, cycle-safe ownership tree, categorized relationships, lifecycle events, "
            "and verbatim primary-source locators."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "entity_id": {
                    "type": "string",
                    "description": "Canonical or superseded entity ID (e.g. 'org:...', 'person:...').",
                },
                "as_of": {
                    "type": "string",
                    "description": "Optional ISO-8601 date (YYYY-MM-DD) for temporal evaluation.",
                },
                "include_assumed_open": {
                    "type": "boolean",
                    "default": False,
                    "description": "Include assumed_open edges (default False uses strict_links).",
                },
                "include_historical": {
                    "type": "boolean",
                    "default": False,
                    "description": "Include historical (non-current) relationships.",
                },
                "max_relationships_per_type": {
                    "type": "integer",
                    "default": 50,
                    "minimum": 1,
                    "maximum": 1000,
                },
            },
            "required": ["entity_id"],
            "additionalProperties": False,
        },
    }
}


class DossierSourceError(ValueError):
    """Raised fail-closed when a publication manifest, URL, or Iceberg pointer is invalid."""


class PrivacyViolationError(ValueError):
    """Raised fail-closed when a source violates publishable-only audience guarantees."""


@dataclass(frozen=True, slots=True)
class DossierSource:
    """Pin to a SpicyEntities public release via local directory, HTTPS manifest, or Iceberg pointer."""

    public_dir: Path | None = None
    publication_url: str | None = None
    iceberg_pointer_url: str | None = None
    user_agent: str = DEFAULT_USER_AGENT
    allow_insecure_http: bool = False

    def __post_init__(self) -> None:
        set_count = sum(
            item is not None
            for item in (self.public_dir, self.publication_url, self.iceberg_pointer_url)
        )
        if set_count != 1:
            raise DossierSourceError(
                "DossierSource requires exactly one of public_dir, publication_url, or iceberg_pointer_url"
            )
        if not isinstance(self.user_agent, str) or not self.user_agent.strip():
            raise DossierSourceError("DossierSource.user_agent must be a non-empty string")
        if self.public_dir is not None and not isinstance(self.public_dir, Path):
            object.__setattr__(self, "public_dir", Path(self.public_dir))


@dataclass(frozen=True, slots=True)
class _TablePartSpec:
    location: str
    partition_values: Mapping[str, str]
    sha256: str | None = None
    size: int | None = None
    rows: int | None = None


@dataclass(frozen=True, slots=True)
class _ResolvedTable:
    name: str
    mode: ReadMode
    parts: tuple[_TablePartSpec, ...] = ()
    partition_keys: tuple[str, ...] = ()
    iceberg_metadata_url: str | None = None
    iceberg_metadata_sha256: str | None = None


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail-closed redirect blocker refusing HTTP 3xx redirects."""

    def redirect_request(
        self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


def _sql_lit(value: str) -> str:
    """Escape a Python string as a single-quoted DuckDB SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _is_forbidden_table_name(name: str) -> bool:
    low = name.strip().lower()
    if low in _FORBIDDEN_INTERNAL_TABLES:
        return True
    return any(low.startswith(prefix) for prefix in _FORBIDDEN_TABLE_PREFIXES)


def _safe_rel_path(raw: Any, *, label: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise DossierSourceError(f"Invalid empty relative path for {label}")
    clean = raw.strip()
    if clean.startswith("/") or "\\" in clean or "\x00" in clean:
        raise DossierSourceError(f"Unsafe relative path for {label}: {clean!r}")
    parts = clean.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise DossierSourceError(f"Path traversal or empty segment in {label}: {clean!r}")
    return clean


def _validate_url(url: Any, *, allow_insecure_http: bool, label: str = "url") -> str:
    if not isinstance(url, str) or not url.strip():
        raise DossierSourceError(f"Missing {label}")
    clean = url.strip()
    if any(ch.isspace() or ord(ch) < 32 for ch in clean):
        raise DossierSourceError(f"Invalid control/whitespace characters in {label}: {clean!r}")
    parsed = urllib.parse.urlsplit(clean)
    scheme = parsed.scheme.lower()
    if scheme == "https":
        pass
    elif scheme == "http":
        if not allow_insecure_http:
            raise DossierSourceError(
                f"Fail-closed HTTPS refusal for {label}: {clean!r} (set allow_insecure_http=True only for tests)"
            )
    else:
        raise DossierSourceError(f"Unsupported URL scheme {scheme!r} for {label}: {clean!r}")
    if not parsed.hostname:
        raise DossierSourceError(f"Missing hostname in {label}: {clean!r}")
    if parsed.username is not None or parsed.password is not None:
        raise DossierSourceError(f"Credentials are forbidden in {label}: {clean!r}")
    if parsed.fragment:
        raise DossierSourceError(f"Fragments are forbidden in {label}: {clean!r}")
    return clean


def _url_origin(url: str) -> tuple[str, str, int]:
    parsed = urllib.parse.urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port or (443 if scheme == "https" else 80)
    return (scheme, host, port)


def _http_get_bytes(
    url: str,
    *,
    user_agent: str,
    allow_insecure_http: bool,
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> bytes:
    clean_url = _validate_url(url, allow_insecure_http=allow_insecure_http, label="url")
    handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
    if allow_insecure_http:
        handlers.insert(0, urllib.request.ProxyHandler({}))
    opener = urllib.request.build_opener(*handlers)
    req = urllib.request.Request(
        clean_url,
        method="GET",
        headers={
            "User-Agent": user_agent.strip(),
            "Accept": "application/json",
            "Cache-Control": "no-cache",
            "Accept-Encoding": "identity",
        },
    )
    try:
        with opener.open(req, timeout=timeout) as resp:
            status = getattr(resp, "status", 200)
            if status in {301, 302, 303, 307, 308}:
                raise DossierSourceError(f"Refusing HTTP {status} redirect for {clean_url}")
            if status != 200:
                raise DossierSourceError(f"Unexpected HTTP {status} fetching {clean_url}")
            body = resp.read(_MAX_MANIFEST_BYTES + 1)
            if len(body) > _MAX_MANIFEST_BYTES:
                raise DossierSourceError(f"Response exceeded {_MAX_MANIFEST_BYTES} bytes for {clean_url}")
            return body
    except urllib.error.HTTPError as exc:
        if exc.code in {301, 302, 303, 307, 308}:
            raise DossierSourceError(f"Refusing HTTP {exc.code} redirect for {clean_url}") from exc
        raise DossierSourceError(f"HTTP {exc.code} fetching {clean_url}") from exc
    except urllib.error.URLError as exc:
        raise DossierSourceError(f"Network error fetching {clean_url}: {exc.reason}") from exc


def _locate_local_manifest(public_dir: Path) -> tuple[Path, Path]:
    """Locate ``publication.v2.json`` or ``publication.v1.json`` and its root directory.

    Supports both the export root (containing ``publication.v{2,1}.json`` and ``releases/<id>/``)
    and passing a release subdirectory directly (e.g. ``.../releases/seed-v68-.../``) when its
    ancestor manifest's ``prefix`` resolves back to ``public_dir``.
    """
    pdir = public_dir.expanduser().resolve(strict=True)
    if not pdir.is_dir():
        raise DossierSourceError(f"public_dir is not a directory: {pdir}")

    for filename in ("publication.v2.json", "publication.v1.json"):
        cand = pdir / filename
        if cand.is_file():
            return cand, pdir

    for ancestor in (pdir.parent, pdir.parent.parent):
        if ancestor == pdir:
            continue
        for filename in ("publication.v2.json", "publication.v1.json"):
            cand = ancestor / filename
            if not cand.is_file():
                continue
            try:
                raw = json.loads(cand.read_bytes())
            except Exception:
                continue
            prefix = raw.get("prefix")
            if isinstance(prefix, str) and prefix.strip():
                try:
                    safe_prefix = _safe_rel_path(prefix, label="prefix")
                    if (ancestor / safe_prefix).resolve() == pdir:
                        return cand, ancestor
                except (DossierSourceError, OSError):
                    continue

    raise DossierSourceError(
        f"No publication.v2.json or publication.v1.json found in {pdir} (or matching parent release root)"
    )


def _parse_publication_manifest(
    manifest: Any,
    *,
    mode: Literal["local_parquet", "http_range"],
    manifest_root: Path | None = None,
    manifest_url: str | None = None,
    allow_insecure_http: bool = False,
) -> tuple[str, str, str, str, dict[str, _ResolvedTable]]:
    if not isinstance(manifest, Mapping):
        raise DossierSourceError("Publication manifest must be a JSON object")
    schema_version = manifest.get("schemaVersion")
    if schema_version not in SUPPORTED_PUBLICATION_SCHEMAS:
        raise DossierSourceError(
            f"Unsupported publication schemaVersion {schema_version!r}; "
            f"expected one of {sorted(SUPPORTED_PUBLICATION_SCHEMAS)}"
        )

    audit = manifest.get("privacyAudit")
    if not isinstance(audit, Mapping) or audit.get("passed") is not True:
        raise PrivacyViolationError(
            "Fail-closed privacy refusal: publication manifest missing privacyAudit.passed == true"
        )

    release_id = str(manifest.get("releaseId") or "").strip()
    lock_sha256 = str(manifest.get("lockSha256") or "").strip()
    published_at = str(manifest.get("publishedAt") or "").strip()
    if not release_id:
        raise DossierSourceError("Publication manifest missing releaseId")
    if not _HEX64_RE.fullmatch(lock_sha256):
        raise DossierSourceError(f"Publication manifest has invalid lockSha256: {lock_sha256!r}")
    statutory_notice = str(manifest.get("statutoryNotice") or "").strip() or DEFAULT_STATUTORY_NOTICE
    prefix = str(manifest.get("prefix") or "").strip()
    if prefix:
        prefix = _safe_rel_path(prefix, label="prefix")

    raw_tables = manifest.get("tables")
    if not isinstance(raw_tables, Mapping) or not raw_tables:
        raise DossierSourceError("Publication manifest missing non-empty tables mapping")

    expected_origin = _url_origin(manifest_url) if manifest_url else None
    resolved_tables: dict[str, _ResolvedTable] = {}

    for tname, entry in sorted(raw_tables.items()):
        if not isinstance(tname, str) or not tname.strip():
            raise DossierSourceError(f"Invalid table name: {tname!r}")
        if _is_forbidden_table_name(tname):
            raise PrivacyViolationError(
                f"Fail-closed privacy refusal: forbidden internal table {tname!r} in publication manifest"
            )
        if not isinstance(entry, Mapping):
            raise DossierSourceError(f"Table entry {tname!r} must be a JSON object")
        if entry.get("audience") != "publishable":
            raise PrivacyViolationError(
                f"Fail-closed privacy refusal: table {tname!r} has audience={entry.get('audience')!r}"
            )

        partition_keys = tuple(str(k) for k in (entry.get("partitionKeys") or ()))
        raw_parts = entry.get("parts")
        parts: list[_TablePartSpec] = []

        if raw_parts is not None:
            if not isinstance(raw_parts, Sequence) or isinstance(raw_parts, (str, bytes)) or not raw_parts:
                raise DossierSourceError(f"Table {tname!r} parts[] must be a non-empty list")
            seen_part_keys: set[tuple[tuple[str, str], ...]] = set()
            sum_rows = 0
            sum_bytes = 0
            has_all_rows = True
            has_all_bytes = True

            for idx, part in enumerate(raw_parts):
                if not isinstance(part, Mapping):
                    raise DossierSourceError(f"Table {tname!r} parts[{idx}] must be an object")
                raw_pvals = part.get("partitionValues") or {}
                if not isinstance(raw_pvals, Mapping):
                    raise DossierSourceError(f"Table {tname!r} parts[{idx}].partitionValues must be an object")
                pvals = {str(k): str(v) for k, v in raw_pvals.items()}
                if partition_keys:
                    pv_key = tuple(sorted(pvals.items()))
                    if pv_key in seen_part_keys:
                        raise DossierSourceError(
                            f"Duplicate partitionValues {pvals!r} in table {tname!r}"
                        )
                    seen_part_keys.add(pv_key)

                p_sha = part.get("sha256")
                if p_sha is not None and (not isinstance(p_sha, str) or not _HEX64_RE.fullmatch(p_sha)):
                    raise DossierSourceError(f"Table {tname!r} parts[{idx}] invalid sha256: {p_sha!r}")
                p_rows = part.get("rows")
                p_bytes = part.get("bytes")
                if p_rows is None:
                    has_all_rows = False
                elif isinstance(p_rows, bool) or not isinstance(p_rows, int) or p_rows < 0:
                    raise DossierSourceError(f"Table {tname!r} parts[{idx}] invalid rows: {p_rows!r}")
                else:
                    sum_rows += p_rows
                if p_bytes is None:
                    has_all_bytes = False
                elif isinstance(p_bytes, bool) or not isinstance(p_bytes, int) or p_bytes <= 0:
                    raise DossierSourceError(f"Table {tname!r} parts[{idx}] invalid bytes: {p_bytes!r}")
                else:
                    sum_bytes += p_bytes

                location = _resolve_part_location(
                    tname=tname,
                    mode=mode,
                    rel_path=part.get("path"),
                    url=part.get("url"),
                    manifest_root=manifest_root,
                    expected_origin=expected_origin,
                    allow_insecure_http=allow_insecure_http,
                )
                parts.append(
                    _TablePartSpec(
                        location=location,
                        partition_values=pvals,
                        sha256=p_sha,
                        size=p_bytes,
                        rows=p_rows,
                    )
                )

            if has_all_rows and isinstance(entry.get("rows"), int) and sum_rows != entry["rows"]:
                raise DossierSourceError(
                    f"Table {tname!r} sum(parts.rows)={sum_rows} != table.rows={entry['rows']}"
                )
            if has_all_bytes and isinstance(entry.get("bytes"), int) and sum_bytes != entry["bytes"]:
                raise DossierSourceError(
                    f"Table {tname!r} sum(parts.bytes)={sum_bytes} != table.bytes={entry['bytes']}"
                )
        else:
            p_sha = entry.get("sha256")
            if p_sha is not None and (not isinstance(p_sha, str) or not _HEX64_RE.fullmatch(p_sha)):
                raise DossierSourceError(f"Table {tname!r} invalid sha256: {p_sha!r}")
            location = _resolve_part_location(
                tname=tname,
                mode=mode,
                rel_path=entry.get("path"),
                url=entry.get("url"),
                manifest_root=manifest_root,
                expected_origin=expected_origin,
                allow_insecure_http=allow_insecure_http,
            )
            parts.append(
                _TablePartSpec(
                    location=location,
                    partition_values={},
                    sha256=p_sha,
                    size=entry.get("bytes") if isinstance(entry.get("bytes"), int) else None,
                    rows=entry.get("rows") if isinstance(entry.get("rows"), int) else None,
                )
            )

        resolved_tables[tname] = _ResolvedTable(
            name=tname,
            mode=mode,
            parts=tuple(parts),
            partition_keys=partition_keys,
        )

    return release_id, lock_sha256, published_at, statutory_notice, resolved_tables


def _resolve_part_location(
    *,
    tname: str,
    mode: Literal["local_parquet", "http_range"],
    rel_path: Any,
    url: Any,
    manifest_root: Path | None,
    expected_origin: tuple[str, str, int] | None,
    allow_insecure_http: bool,
) -> str:
    if mode == "local_parquet":
        assert manifest_root is not None
        safe_rel = _safe_rel_path(rel_path, label=f"{tname}.path")
        cand = (manifest_root / safe_rel).resolve()
        try:
            cand.relative_to(manifest_root)
        except ValueError as exc:
            raise DossierSourceError(f"Table {tname!r} path escapes public_dir: {safe_rel!r}") from exc
        if not cand.is_file():
            raise DossierSourceError(f"Missing local Parquet file for {tname!r}: {cand}")
        return str(cand)

    clean_url = _validate_url(url, allow_insecure_http=allow_insecure_http, label=f"{tname}.url")
    if expected_origin is not None and _url_origin(clean_url) != expected_origin:
        raise DossierSourceError(
            f"Fail-closed cross-origin refusal for {tname!r}: {clean_url!r} does not match manifest origin"
        )
    if not clean_url.lower().endswith(".parquet"):
        raise DossierSourceError(f"Table {tname!r} URL must target a .parquet file: {clean_url!r}")
    return clean_url


def _parse_iceberg_pointer(
    pointer: Any,
    *,
    pointer_url: str,
    allow_insecure_http: bool,
) -> tuple[str, str, str, str, dict[str, _ResolvedTable]]:
    if not isinstance(pointer, Mapping):
        raise DossierSourceError("Iceberg pointer JSON must be an object")
    schema_version = pointer.get("schema_version")
    if schema_version is not None and schema_version != "ddk-remote-pointer-v1":
        raise DossierSourceError(f"Unsupported Iceberg pointer schema_version: {schema_version!r}")

    release_id = str(pointer.get("release_id") or pointer.get("releaseId") or "").strip()
    if not release_id:
        raise DossierSourceError("Iceberg pointer missing release_id")
    rm = pointer.get("release_manifest")
    rm_sha = str(rm.get("sha256") or "").strip() if isinstance(rm, Mapping) else ""
    lock_sha256 = str(
        pointer.get("lock_sha256") or pointer.get("lockSha256") or rm_sha or release_id
    ).strip()
    published_at = str(pointer.get("published_at") or pointer.get("publishedAt") or "").strip()
    statutory_notice = str(pointer.get("statutoryNotice") or "").strip() or DEFAULT_STATUTORY_NOTICE

    raw_snaps = pointer.get("iceberg_snapshots")
    snap_items: list[tuple[str, Mapping[str, Any]]] = []
    if isinstance(raw_snaps, Mapping):
        for tname, entry in sorted(raw_snaps.items()):
            if not isinstance(entry, Mapping):
                raise DossierSourceError(f"Iceberg snapshot for {tname!r} must be an object")
            snap_items.append((str(tname), entry))
    elif isinstance(raw_snaps, Sequence) and not isinstance(raw_snaps, (str, bytes)):
        for idx, entry in enumerate(raw_snaps):
            if not isinstance(entry, Mapping):
                raise DossierSourceError(f"Iceberg snapshot[{idx}] must be an object")
            tname = str(entry.get("table_name") or "").strip()
            if not tname:
                raise DossierSourceError(f"Iceberg snapshot[{idx}] missing table_name")
            snap_items.append((tname, entry))
    else:
        raise DossierSourceError("Iceberg pointer missing iceberg_snapshots")

    if not snap_items:
        raise DossierSourceError("Iceberg pointer contains zero iceberg_snapshots")

    expected_origin = _url_origin(pointer_url)
    resolved_tables: dict[str, _ResolvedTable] = {}
    for tname, entry in snap_items:
        if _is_forbidden_table_name(tname):
            raise PrivacyViolationError(
                f"Fail-closed privacy refusal: forbidden internal table {tname!r} in Iceberg pointer"
            )
        meta_url = _validate_url(
            entry.get("metadata_location"),
            allow_insecure_http=allow_insecure_http,
            label=f"{tname}.metadata_location",
        )
        if _url_origin(meta_url) != expected_origin:
            raise DossierSourceError(
                f"Fail-closed cross-origin refusal for Iceberg {tname!r}: {meta_url!r}"
            )
        meta_sha = entry.get("metadata_sha256")
        if not isinstance(meta_sha, str) or not _HEX64_RE.fullmatch(meta_sha):
            raise DossierSourceError(
                f"Iceberg snapshot {tname!r} missing valid 64-hex metadata_sha256: {meta_sha!r}"
            )
        resolved_tables[tname] = _ResolvedTable(
            name=tname,
            mode="iceberg_scan",
            iceberg_metadata_url=meta_url,
            iceberg_metadata_sha256=meta_sha,
        )

    return release_id, lock_sha256, published_at, statutory_notice, resolved_tables


class _SourceHandle:
    """Thread-safe resolved release handle with hardened DuckDB connection."""

    def __init__(
        self,
        *,
        source: DossierSource,
        read_mode: ReadMode,
        release_id: str,
        lock_sha256: str,
        published_at: str,
        statutory_notice: str,
        tables: dict[str, _ResolvedTable],
    ) -> None:
        self.source = source
        self.read_mode = read_mode
        self.release_id = release_id
        self.lock_sha256 = lock_sha256
        self.published_at = published_at
        self.statutory_notice = statutory_notice
        self.tables = tables
        self.lock = threading.RLock()
        self._columns_cache: dict[str, frozenset[str]] = {}
        self._verified_iceberg_tables: set[str] = set()
        self.con = self._build_connection()

    def _build_connection(self) -> duckdb.DuckDBPyConnection:
        if self.read_mode == "local_parquet":
            allowed_files = sorted(
                {part.location for tbl in self.tables.values() for part in tbl.parts}
            )
            con = duckdb.connect(":memory:", config={"threads": 4})
            allowed_sql = "[" + ", ".join(_sql_lit(p) for p in allowed_files) + "]"
            con.execute(f"SET allowed_paths = {allowed_sql}")
            con.execute("SET enable_external_access = false")
            con.execute("SET lock_configuration = true")
            return con

        con = duckdb.connect(
            ":memory:",
            config={
                "threads": 4,
                "custom_user_agent": self.source.user_agent.strip(),
            },
        )
        con.execute("LOAD httpfs")
        con.execute("SET http_keep_alive = true")
        con.execute("SET enable_http_metadata_cache = true")
        if self.read_mode == "iceberg_scan":
            con.execute("LOAD iceberg")
        return con

    def close(self) -> None:
        with self.lock:
            try:
                self.con.close()
            except Exception:
                pass

    def local_allowed_paths(self) -> list[str]:
        if self.read_mode != "local_parquet":
            return []
        return sorted({part.location for tbl in self.tables.values() for part in tbl.parts})

    def has_table(self, table_name: str) -> bool:
        return table_name in self.tables

    def ensure_iceberg_verified(self, table_name: str) -> None:
        tbl = self.tables[table_name]
        if tbl.mode != "iceberg_scan" or table_name in self._verified_iceberg_tables:
            return
        assert tbl.iceberg_metadata_url is not None and tbl.iceberg_metadata_sha256 is not None
        meta_bytes = _http_get_bytes(
            tbl.iceberg_metadata_url,
            user_agent=self.source.user_agent,
            allow_insecure_http=self.source.allow_insecure_http,
        )
        actual = sha256(meta_bytes).hexdigest()
        if actual != tbl.iceberg_metadata_sha256:
            raise DossierSourceError(
                f"Fail-closed Iceberg metadata SHA-256 mismatch for {table_name!r}: "
                f"got {actual}, expected {tbl.iceberg_metadata_sha256}"
            )
        self._verified_iceberg_tables.add(table_name)

    def table_expr(
        self,
        table_name: str,
        *,
        partition_filter: Mapping[str, str | Collection[str]] | None = None,
    ) -> str | None:
        """Build a DuckDB table expression with Python-side ``parts[]`` partition pruning."""
        tbl = self.tables.get(table_name)
        if tbl is None:
            return None
        if tbl.mode == "iceberg_scan":
            self.ensure_iceberg_verified(table_name)
            assert tbl.iceberg_metadata_url is not None
            return f"iceberg_scan({_sql_lit(tbl.iceberg_metadata_url)})"

        matched: list[str] = []
        for part in tbl.parts:
            if partition_filter and part.partition_values:
                keep = True
                for key, wanted in partition_filter.items():
                    if key not in part.partition_values:
                        continue
                    allowed_vals = {wanted} if isinstance(wanted, str) else set(wanted)
                    if part.partition_values[key] not in allowed_vals:
                        keep = False
                        break
                if not keep:
                    continue
            matched.append(part.location)

        if not matched:
            return None
        urls_sql = "[" + ", ".join(_sql_lit(loc) for loc in matched) + "]"
        return f"read_parquet({urls_sql}, hive_partitioning=false)"

    def table_columns(
        self,
        table_name: str,
        *,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> frozenset[str]:
        cached = self._columns_cache.get(table_name)
        if cached is not None:
            return cached
        expr = self.table_expr(table_name)
        if expr is None:
            return frozenset()
        active_con = con or self.con
        rows = active_con.execute(f"DESCRIBE SELECT * FROM {expr} LIMIT 0").fetchall()
        cols = frozenset(str(row[0]) for row in rows)
        if table_name in _AUDIENCE_REQUIRED_TABLES and "audience" not in cols:
            raise PrivacyViolationError(
                f"Fail-closed privacy refusal: required 'audience' column missing in table {table_name!r}"
            )
        self._columns_cache[table_name] = cols
        return cols

    def audience_predicate(
        self,
        table_name: str,
        *,
        alias: str = "",
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> str:
        """Return ``audience = 'publishable'`` SQL clause, failing closed if required column is missing."""
        cols = self.table_columns(table_name, con=con)
        prefix = f"{alias}." if alias else ""
        if "audience" in cols:
            return f"{prefix}audience = 'publishable'"
        if table_name in _AUDIENCE_REQUIRED_TABLES:
            raise PrivacyViolationError(
                f"Fail-closed privacy refusal: required 'audience' column missing in table {table_name!r}"
            )
        return "TRUE"


_SOURCE_CACHE_LOCK = threading.Lock()
_SOURCE_CACHE: OrderedDict[tuple[Any, ...], _SourceHandle] = OrderedDict()


def clear_source_cache() -> None:
    """Clear cached DuckDB handles and release metadata."""
    with _SOURCE_CACHE_LOCK:
        handles = list(_SOURCE_CACHE.values())
        _SOURCE_CACHE.clear()
    for handle in handles:
        handle.close()


def _open_source(source: DossierSource) -> _SourceHandle:
    if source.public_dir is not None:
        manifest_path, manifest_root = _locate_local_manifest(source.public_dir)
        st = manifest_path.stat()
        cache_key: tuple[Any, ...] = (
            "local_parquet",
            str(manifest_path),
            st.st_mtime_ns,
            st.st_size,
        )
    elif source.publication_url is not None:
        clean_url = _validate_url(
            source.publication_url,
            allow_insecure_http=source.allow_insecure_http,
            label="publication_url",
        )
        cache_key = (
            "http_range",
            clean_url,
            source.user_agent.strip(),
            bool(source.allow_insecure_http),
        )
    else:
        assert source.iceberg_pointer_url is not None
        clean_url = _validate_url(
            source.iceberg_pointer_url,
            allow_insecure_http=source.allow_insecure_http,
            label="iceberg_pointer_url",
        )
        cache_key = (
            "iceberg_scan",
            clean_url,
            source.user_agent.strip(),
            bool(source.allow_insecure_http),
        )

    with _SOURCE_CACHE_LOCK:
        existing = _SOURCE_CACHE.get(cache_key)
        if existing is not None:
            _SOURCE_CACHE.move_to_end(cache_key)
            return existing

    if source.public_dir is not None:
        manifest_bytes = manifest_path.read_bytes()
        try:
            raw_manifest = json.loads(manifest_bytes)
        except ValueError as exc:
            raise DossierSourceError(f"Invalid JSON in {manifest_path}: {exc}") from exc
        rel_id, lock_sha, pub_at, notice, tables = _parse_publication_manifest(
            raw_manifest,
            mode="local_parquet",
            manifest_root=manifest_root,
            allow_insecure_http=source.allow_insecure_http,
        )
        handle = _SourceHandle(
            source=source,
            read_mode="local_parquet",
            release_id=rel_id,
            lock_sha256=lock_sha,
            published_at=pub_at,
            statutory_notice=notice,
            tables=tables,
        )
    elif source.publication_url is not None:
        manifest_bytes = _http_get_bytes(
            clean_url,
            user_agent=source.user_agent,
            allow_insecure_http=source.allow_insecure_http,
        )
        try:
            raw_manifest = json.loads(manifest_bytes)
        except ValueError as exc:
            raise DossierSourceError(f"Invalid JSON from {clean_url}: {exc}") from exc
        rel_id, lock_sha, pub_at, notice, tables = _parse_publication_manifest(
            raw_manifest,
            mode="http_range",
            manifest_url=clean_url,
            allow_insecure_http=source.allow_insecure_http,
        )
        handle = _SourceHandle(
            source=source,
            read_mode="http_range",
            release_id=rel_id,
            lock_sha256=lock_sha,
            published_at=pub_at,
            statutory_notice=notice,
            tables=tables,
        )
    else:
        pointer_bytes = _http_get_bytes(
            clean_url,
            user_agent=source.user_agent,
            allow_insecure_http=source.allow_insecure_http,
        )
        try:
            raw_pointer = json.loads(pointer_bytes)
        except ValueError as exc:
            raise DossierSourceError(f"Invalid JSON from {clean_url}: {exc}") from exc
        rel_id, lock_sha, pub_at, notice, tables = _parse_iceberg_pointer(
            raw_pointer,
            pointer_url=clean_url,
            allow_insecure_http=source.allow_insecure_http,
        )
        handle = _SourceHandle(
            source=source,
            read_mode="iceberg_scan",
            release_id=rel_id,
            lock_sha256=lock_sha,
            published_at=pub_at,
            statutory_notice=notice,
            tables=tables,
        )

    evicted: _SourceHandle | None = None
    with _SOURCE_CACHE_LOCK:
        _SOURCE_CACHE[cache_key] = handle
        _SOURCE_CACHE.move_to_end(cache_key)
        if len(_SOURCE_CACHE) > _SOURCE_CACHE_MAX:
            _, evicted = _SOURCE_CACHE.popitem(last=False)
    if evicted is not None:
        evicted.close()
    return handle


def _to_iso_date(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date().isoformat()
    if isinstance(val, date):
        return val.isoformat()
    text = str(val).strip()
    return text or None


def _parse_as_of_arg(as_of: date | str | None) -> date | None:
    if as_of is None:
        return None
    if isinstance(as_of, datetime):
        return as_of.date()
    if isinstance(as_of, date):
        return as_of
    if isinstance(as_of, str):
        clean = as_of.strip()
        if not clean:
            return None
        return date.fromisoformat(clean)
    raise ValueError(f"Invalid as_of value: {as_of!r}")


def _parse_date_opt(val: Any) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    text = str(val).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _parse_split_ids(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        items = [str(item).strip() for item in raw if str(item).strip()]
    else:
        items = [tok.strip() for tok in re.split(r"[\s,]+", str(raw)) if tok.strip()]
    return sorted(set(items))


def classify_relationship_bucket(relationship_type: str) -> str:
    """Classify a relationship_type into a dossier / power_diff domain bucket."""
    rtype = relationship_type.strip().lower()
    if rtype in LEADERSHIP_PREDICATES:
        return "leadership_and_roles"
    if rtype in LOBBYING_AND_FARA_PREDICATES or rtype.startswith(("fara_", "lobby")):
        return "lobbying_and_fara"
    if rtype in SANCTIONS_AND_EXCLUSIONS_PREDICATES or any(
        tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac")
    ):
        return "sanctions_and_exclusions"
    return "other_relationships"


def classify_power_diff_bucket(relationship_type: str) -> str | None:
    """Classify a relationship_type into one of the four power_diff summary buckets."""
    rtype = relationship_type.strip().lower()
    if rtype in OWNERSHIP_BUCKET_PREDICATES:
        return "ownership"
    if rtype in LEADERSHIP_PREDICATES:
        return "leadership"
    if rtype in LOBBYING_AND_FARA_PREDICATES or rtype.startswith(("fara_", "lobby")):
        return "lobbying"
    if rtype in SANCTIONS_AND_EXCLUSIONS_PREDICATES or any(
        tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac")
    ):
        return "sanctions_exclusions"
    return None


def _is_edge_active_at(
    *,
    valid_from: date | None,
    valid_through: date | None,
    is_current: bool,
    assumed_open: bool,
    target_date: date | None,
    release_as_of: date | None,
    include_assumed_open: bool,
) -> bool:
    if target_date is None or (release_as_of is not None and target_date == release_as_of):
        return bool(is_current)
    if valid_from is not None and valid_from > target_date:
        return False
    if valid_through is None or valid_through >= target_date:
        return True
    if assumed_open and include_assumed_open and is_current:
        if release_as_of is None or target_date <= release_as_of:
            return True
    return False


def _empty_dossier(
    *,
    requested_entity_id: str,
    handle: _SourceHandle,
    as_of_iso: str | None,
    resolution_status: str = "not_found",
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "found": False,
        "requested_entity_id": requested_entity_id,
        "resolved_entity_id": None,
        "entity_kind": None,
        "as_of": as_of_iso,
        "entity": None,
        "resolution": {
            "resolution_status": resolution_status,
            "redirected_from": [],
            "split_successors": [],
        },
        "crosswalk": {},
        "identifiers": [],
        "labels": [],
        "ownership_tree": {"parents": [], "subsidiaries": []},
        "leadership_and_roles": [],
        "lobbying_and_fara": [],
        "sanctions_and_exclusions": [],
        "other_relationships": [],
        "lifecycle_events": [],
        "locators": [],
        "privacy": {
            "audience": "publishable",
            "contains_private_individuals": False,
            "statutory_notice": handle.statutory_notice,
        },
        "provenance": {
            "release_id": handle.release_id,
            "lock_sha256": handle.lock_sha256,
            "published_at": handle.published_at,
            "read_mode": handle.read_mode,
        },
    }


def _fetch_publishable_entity_summary_map(
    handle: _SourceHandle,
    entity_ids_by_kind: Mapping[str, set[str]],
) -> dict[str, dict[str, Any]]:
    """Resolve publishable entity names/kinds/statuses for counterparty & ownership nodes."""
    out: dict[str, dict[str, Any]] = {}
    con = handle.con

    org_ids = sorted(entity_ids_by_kind.get("organization", set()))
    if org_ids and handle.has_table("organizations"):
        expr = handle.table_expr("organizations")
        if expr is not None:
            aud = handle.audience_predicate("organizations")
            ph = ", ".join(["?"] * len(org_ids))
            rows = con.execute(
                f"SELECT org_id, canonical_name, org_kind, status "
                f"FROM {expr} WHERE org_id IN ({ph}) AND {aud}",
                org_ids,
            ).fetchall()
            for org_id, cname, okind, status in rows:
                out[str(org_id)] = {
                    "entity_id": str(org_id),
                    "entity_kind": "organization",
                    "canonical_name": cname,
                    "role_or_kind": okind,
                    "status": status,
                }

    person_ids = sorted(entity_ids_by_kind.get("person", set()))
    if person_ids and handle.has_table("people"):
        expr = handle.table_expr("people")
        if expr is not None:
            aud = handle.audience_predicate("people")
            ph = ", ".join(["?"] * len(person_ids))
            rows = con.execute(
                f"SELECT person_id, canonical_name, primary_role, status "
                f"FROM {expr} WHERE person_id IN ({ph}) AND {aud}",
                person_ids,
            ).fetchall()
            for pid, cname, prole, status in rows:
                out[str(pid)] = {
                    "entity_id": str(pid),
                    "entity_kind": "person",
                    "canonical_name": cname,
                    "role_or_kind": prole,
                    "status": status,
                }

    gov_ids = sorted(entity_ids_by_kind.get("gov_unit", set()))
    if gov_ids and handle.has_table("government_units"):
        expr = handle.table_expr("government_units")
        if expr is not None:
            aud = handle.audience_predicate("government_units")
            ph = ", ".join(["?"] * len(gov_ids))
            rows = con.execute(
                f"SELECT gov_unit_id, canonical_name, unit_kind "
                f"FROM {expr} WHERE gov_unit_id IN ({ph}) AND {aud}",
                gov_ids,
            ).fetchall()
            for gid, cname, ukind in rows:
                out[str(gid)] = {
                    "entity_id": str(gid),
                    "entity_kind": "gov_unit",
                    "canonical_name": cname,
                    "role_or_kind": ukind,
                    "status": "active",
                }

    return out


def _fetch_episode_locators(
    handle: _SourceHandle,
    relationship_keys: Collection[str],
    *,
    relationship_types: Collection[str] | None = None,
) -> dict[str, list[str]]:
    """Fetch deduplicated sorted verbatim evidence_locator strings from relationship_episodes."""
    keys = sorted({k for k in relationship_keys if k})
    if not keys or not handle.has_table("relationship_episodes"):
        return {}
    pfilter = (
        {"relationship_type": set(relationship_types)}
        if relationship_types
        else None
    )
    expr = handle.table_expr("relationship_episodes", partition_filter=pfilter)
    if expr is None:
        return {}
    aud = handle.audience_predicate("relationship_episodes")
    ph = ", ".join(["?"] * len(keys))
    rows = handle.con.execute(
        f"SELECT relationship_key, evidence_locator "
        f"FROM {expr} "
        f"WHERE relationship_key >= ? AND relationship_key <= ? "
        f"  AND relationship_key IN ({ph}) AND {aud}",
        [keys[0], keys[-1], *keys],
    ).fetchall()
    by_key: dict[str, set[str]] = defaultdict(set)
    for rkey, loc in rows:
        if loc is not None and str(loc).strip():
            by_key[str(rkey)].add(str(loc))
    return {k: sorted(v) for k, v in by_key.items()}


def _filter_publishable_ids(handle: _SourceHandle, candidate_ids: Sequence[str]) -> set[str]:
    """Return subset of candidate_ids that are verified audience='publishable' in entity_resolution."""
    unique = sorted({cid for cid in candidate_ids if cid})
    if not unique or not handle.has_table("entity_resolution"):
        return set(unique)
    expr = handle.table_expr("entity_resolution")
    if expr is None:
        return set()
    aud = handle.audience_predicate("entity_resolution")
    ph = ", ".join(["?"] * len(unique))
    rows = handle.con.execute(
        f"SELECT entity_id FROM {expr} WHERE entity_id IN ({ph}) AND {aud}",
        unique,
    ).fetchall()
    return {str(r[0]) for r in rows}


def _has_non_publishable_resolution_row(handle: _SourceHandle, entity_id: str) -> bool:
    """Detect whether an entity exists with non-publishable audience (without returning its fields)."""
    if not handle.has_table("entity_resolution"):
        return False
    expr = handle.table_expr("entity_resolution")
    if expr is None:
        return False
    cols = handle.table_columns("entity_resolution")
    if "audience" not in cols:
        raise PrivacyViolationError("Required 'audience' column missing in entity_resolution")
    row = handle.con.execute(
        f"SELECT 1 FROM {expr} WHERE entity_id = ? AND (audience IS NULL OR audience <> 'publishable') LIMIT 1",
        [entity_id],
    ).fetchone()
    return row is not None


def _load_entity_record(
    handle: _SourceHandle,
    entity_id: str,
    entity_kind: str,
) -> dict[str, Any] | None:
    con = handle.con
    if entity_kind == "organization":
        if not handle.has_table("organizations"):
            return None
        expr = handle.table_expr("organizations")
        if expr is None:
            return None
        aud = handle.audience_predicate("organizations")
        row = con.execute(
            f"SELECT org_id, canonical_name, org_kind, parent_org_id, state, country, status, audience "
            f"FROM {expr} WHERE org_id = ? AND {aud} LIMIT 1",
            [entity_id],
        ).fetchone()
        if row is None:
            return None
        return {
            "entity_id": str(row[0]),
            "canonical_name": row[1],
            "org_kind": row[2],
            "parent_org_id": row[3],
            "state": row[4],
            "country": row[5],
            "status": row[6],
            "audience": "publishable",
        }

    if entity_kind == "person":
        if not handle.has_table("people"):
            return None
        expr = handle.table_expr("people")
        if expr is None:
            return None
        aud = handle.audience_predicate("people")
        cols = handle.table_columns("people")
        norm_col = "normalized_name" if "normalized_name" in cols else "NULL"
        birth_col = "birth_year" if "birth_year" in cols else "NULL"
        row = con.execute(
            f"SELECT person_id, canonical_name, {norm_col}, {birth_col}, primary_role, status, audience "
            f"FROM {expr} WHERE person_id = ? AND {aud} LIMIT 1",
            [entity_id],
        ).fetchone()
        if row is None:
            return None
        return {
            "entity_id": str(row[0]),
            "canonical_name": row[1],
            "normalized_name": row[2],
            "birth_year": int(row[3]) if row[3] is not None else None,
            "primary_role": row[4],
            "status": row[5],
            "audience": "publishable",
        }

    if entity_kind == "gov_unit":
        if not handle.has_table("government_units"):
            return None
        expr = handle.table_expr("government_units")
        if expr is None:
            return None
        aud = handle.audience_predicate("government_units")
        row = con.execute(
            f"SELECT gov_unit_id, canonical_name, unit_kind, parent_gov_unit_id, valid_from, valid_through, audience "
            f"FROM {expr} WHERE gov_unit_id = ? AND {aud} LIMIT 1",
            [entity_id],
        ).fetchone()
        if row is None:
            return None
        return {
            "entity_id": str(row[0]),
            "canonical_name": row[1],
            "unit_kind": row[2],
            "parent_gov_unit_id": row[3],
            "valid_from": _to_iso_date(row[4]),
            "valid_through": _to_iso_date(row[5]),
            "status": "active",
            "audience": "publishable",
        }

    return None


def _load_crosswalk(
    handle: _SourceHandle,
    entity_id: str,
    entity_kind: str,
) -> dict[str, Any]:
    con = handle.con
    if entity_kind == "organization" and handle.has_table("organization_crosswalk"):
        expr = handle.table_expr("organization_crosswalk")
        if expr is None:
            return {}
        aud = handle.audience_predicate("organization_crosswalk")
        cols = handle.table_columns("organization_crosswalk")
        desired = [
            "uei",
            "sec_cik",
            "ein",
            "fec_committee_id",
            "agency_code",
            "agency_id",
            "lda_registrant_id",
            "lda_client_id",
            "regulations_gov_agency_codes",
        ]
        present = [c for c in desired if c in cols]
        if not present:
            return {}
        row = con.execute(
            f"SELECT {', '.join(present)} FROM {expr} WHERE org_id = ? AND {aud} LIMIT 1",
            [entity_id],
        ).fetchone()
        if row is None:
            return {}
        out: dict[str, Any] = {}
        for col, val in zip(present, row, strict=True):
            if isinstance(val, list):
                out[col] = sorted(str(x) for x in val if x is not None)
            else:
                out[col] = val
        return out

    if entity_kind == "person" and handle.has_table("person_crosswalk"):
        expr = handle.table_expr("person_crosswalk")
        if expr is None:
            return {}
        aud = handle.audience_predicate("person_crosswalk")
        cols = handle.table_columns("person_crosswalk")
        desired = [
            "bioguide_id",
            "fjc_nid",
            "courtlistener_person_id",
            "scdb_justice_id",
            "fec_candidate_id",
            "fec_candidate_ids",
            "npi",
            "icpsr_id",
            "icpsr_ids",
        ]
        present = [c for c in desired if c in cols]
        if not present:
            return {}
        row = con.execute(
            f"SELECT {', '.join(present)} FROM {expr} WHERE person_id = ? AND {aud} LIMIT 1",
            [entity_id],
        ).fetchone()
        if row is None:
            return {}
        out = {}
        for col, val in zip(present, row, strict=True):
            if isinstance(val, list):
                out[col] = sorted(str(x) for x in val if x is not None)
            else:
                out[col] = val
        return out

    return {}


def _load_identifiers(
    handle: _SourceHandle,
    entity_id: str,
    entity_kind: str,
    *,
    as_of_date: date | None,
    explicit_as_of: bool,
    include_historical: bool,
) -> list[dict[str, Any]]:
    con = handle.con
    if entity_kind == "gov_unit":
        if not handle.has_table("government_unit_codes"):
            return []
        expr = handle.table_expr("government_unit_codes")
        if expr is None:
            return []
        aud = handle.audience_predicate("government_unit_codes")
        rows = con.execute(
            f"SELECT source_system, source_identifier, valid_from, valid_through "
            f"FROM {expr} WHERE gov_unit_id = ? AND {aud}",
            [entity_id],
        ).fetchall()
        items = []
        for ssys, sid, vfrom, vthru in rows:
            if explicit_as_of and not include_historical and as_of_date is not None:
                vf = _parse_date_opt(vfrom)
                vt = _parse_date_opt(vthru)
                if (vf is not None and vf > as_of_date) or (vt is not None and vt < as_of_date):
                    continue
            items.append(
                {
                    "source_system": str(ssys),
                    "source_identifier": str(sid),
                    "is_primary": False,
                    "valid_from": _to_iso_date(vfrom),
                    "valid_through": _to_iso_date(vthru),
                }
            )
        items.sort(key=lambda r: (r["source_system"], r["source_identifier"], r["valid_from"] or ""))
        return items

    if not handle.has_table("entity_identifiers"):
        return []
    expr = handle.table_expr("entity_identifiers", partition_filter={"entity_kind": entity_kind})
    if expr is None:
        return []
    aud = handle.audience_predicate("entity_identifiers")
    id_col = "org_id" if entity_kind == "organization" else "person_id"
    rows = con.execute(
        f"SELECT source_system, source_identifier, is_primary, valid_from, valid_through "
        f"FROM {expr} WHERE entity_kind = ? AND {id_col} = ? AND {aud}",
        [entity_kind, entity_id],
    ).fetchall()
    items = []
    for ssys, sid, is_prim, vfrom, vthru in rows:
        if explicit_as_of and not include_historical and as_of_date is not None:
            vf = _parse_date_opt(vfrom)
            vt = _parse_date_opt(vthru)
            if (vf is not None and vf > as_of_date) or (vt is not None and vt < as_of_date):
                continue
        items.append(
            {
                "source_system": str(ssys),
                "source_identifier": str(sid),
                "is_primary": bool(is_prim),
                "valid_from": _to_iso_date(vfrom),
                "valid_through": _to_iso_date(vthru),
            }
        )
    items.sort(
        key=lambda r: (
            not r["is_primary"],
            r["source_system"],
            r["source_identifier"],
            r["valid_from"] or "",
        )
    )
    return items


def _load_labels(
    handle: _SourceHandle,
    entity_id: str,
    entity_kind: str,
    *,
    as_of_date: date | None,
    explicit_as_of: bool,
    include_historical: bool,
) -> list[dict[str, Any]]:
    if not handle.has_table("entity_labels"):
        return []
    expr = handle.table_expr("entity_labels", partition_filter={"entity_kind": entity_kind})
    if expr is None:
        return []
    aud = handle.audience_predicate("entity_labels")
    rows = handle.con.execute(
        f"SELECT label_kind, label, tenure, valid_from, valid_through "
        f"FROM {expr} WHERE entity_id = ? AND {aud}",
        [entity_id],
    ).fetchall()
    items = []
    for lkind, label, tenure, vfrom, vthru in rows:
        if explicit_as_of and not include_historical and as_of_date is not None:
            vf = _parse_date_opt(vfrom)
            vt = _parse_date_opt(vthru)
            if (vf is not None and vf > as_of_date) or (vt is not None and vt < as_of_date):
                continue
        items.append(
            {
                "label_kind": str(lkind),
                "label": str(label),
                "tenure": int(tenure) if tenure is not None else 0,
                "valid_from": _to_iso_date(vfrom),
                "valid_through": _to_iso_date(vthru),
            }
        )
    items.sort(key=lambda r: (r["label_kind"], r["tenure"], r["label"], r["valid_from"] or ""))
    return items


def _load_lifecycle_events(
    handle: _SourceHandle,
    entity_id: str,
    entity_kind: str,
    *,
    as_of_date: date | None,
    explicit_as_of: bool,
) -> list[dict[str, Any]]:
    if entity_kind == "gov_unit":
        if not handle.has_table("government_unit_events"):
            return []
        expr = handle.table_expr("government_unit_events")
        if expr is None:
            return []
        aud = handle.audience_predicate("government_unit_events")
        rows = handle.con.execute(
            f"SELECT event_kind, effective_on, successor_id, evidence_locator "
            f"FROM {expr} WHERE gov_unit_id = ? AND {aud}",
            [entity_id],
        ).fetchall()
        related_candidates = [str(r[2]) for r in rows if r[2]]
        pub_related = _filter_publishable_ids(handle, related_candidates) if related_candidates else set()
        items = []
        for idx, (ekind, eff_on, succ_id, ev) in enumerate(rows):
            if explicit_as_of and as_of_date is not None:
                ed = _parse_date_opt(eff_on)
                if ed is not None and ed > as_of_date:
                    continue
            rel_id = str(succ_id) if succ_id and str(succ_id) in pub_related else None
            items.append(
                {
                    "event_id": f"{entity_id}:{ekind}:{_to_iso_date(eff_on) or idx}",
                    "event_kind": str(ekind),
                    "effective_on": _to_iso_date(eff_on),
                    "related_entity_id": rel_id,
                    "evidence": str(ev) if ev is not None else None,
                }
            )
        items.sort(key=lambda r: (r["effective_on"] or "", r["event_kind"], r["event_id"]))
        return items

    if not handle.has_table("entity_lifecycle_events"):
        return []
    expr = handle.table_expr("entity_lifecycle_events")
    if expr is None:
        return []
    aud = handle.audience_predicate("entity_lifecycle_events")
    rows = handle.con.execute(
        f"SELECT event_id, event_kind, effective_on, related_entity_id, evidence "
        f"FROM {expr} WHERE entity_id = ? AND {aud}",
        [entity_id],
    ).fetchall()
    related_candidates = [str(r[3]) for r in rows if r[3]]
    pub_related = _filter_publishable_ids(handle, related_candidates) if related_candidates else set()
    items = []
    for eid, ekind, eff_on, rel_id, ev in rows:
        if explicit_as_of and as_of_date is not None:
            ed = _parse_date_opt(eff_on)
            if ed is not None and ed > as_of_date:
                continue
        safe_rel = str(rel_id) if rel_id and str(rel_id) in pub_related else None
        items.append(
            {
                "event_id": str(eid),
                "event_kind": str(ekind),
                "effective_on": _to_iso_date(eff_on),
                "related_entity_id": safe_rel,
                "evidence": str(ev) if ev is not None else None,
            }
        )
    items.sort(key=lambda r: (r["effective_on"] or "", r["event_kind"], r["event_id"]))
    return items


def _walk_ownership_tree(
    handle: _SourceHandle,
    *,
    root_entity_id: str,
    direct_ownership_rows: Sequence[dict[str, Any]],
    as_of_date: date | None,
    release_as_of: date | None,
    include_assumed_open: bool,
    include_historical: bool,
    max_ownership_depth: int,
    max_relationships_per_type: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], set[str], dict[str, set[str]]]:
    """Cycle-safe BFS up the ownership parent chain plus direct subsidiaries.

    Returns ``(parents, subsidiaries, ownership_rkeys, needed_entity_ids_by_kind)``.
    """
    parents: list[dict[str, Any]] = []
    subsidiaries: list[dict[str, Any]] = []
    rkeys: set[str] = set()
    needed_ids: dict[str, set[str]] = defaultdict(set)

    # Extract direct (depth=1) parent candidates and subsidiaries from already-fetched direct rows.
    visited: set[str] = {root_entity_id}
    depth1_parents: list[dict[str, Any]] = []

    for row in direct_ownership_rows:
        rtype = row["relationship_type"]
        if row["direction"] == "outgoing" and rtype in CHILD_TO_PARENT_PREDICATES:
            target_id = row["counterparty_id"]
            if target_id == root_entity_id:
                continue  # Self-parent cycle skipped cleanly.
            depth1_parents.append(row)
        elif row["direction"] == "incoming" and rtype in PARENT_TO_CHILD_PREDICATES:
            target_id = row["counterparty_id"]
            if target_id == root_entity_id:
                continue
            depth1_parents.append(row)
        elif (row["direction"] == "incoming" and rtype in CHILD_TO_PARENT_PREDICATES) or (
            row["direction"] == "outgoing" and rtype in PARENT_TO_CHILD_PREDICATES
        ):
            child_id = row["counterparty_id"]
            if child_id == root_entity_id:
                continue
            subsidiaries.append(
                {
                    "depth": 1,
                    "entity_id": child_id,
                    "_entity_kind": row["counterparty_kind"],
                    "canonical_name": None,
                    "relationship_type": rtype,
                    "valid_from": _to_iso_date(row["valid_from"]),
                    "valid_through": _to_iso_date(row["valid_through"]),
                    "is_current": row["effective_is_current"],
                    "assumed_open": row["assumed_open"],
                    "conflict": row["conflict"],
                    "_relationship_key": row["relationship_key"],
                    "locators": [],
                }
            )
            rkeys.add(row["relationship_key"])
            needed_ids[row["counterparty_kind"]].add(child_id)

    subsidiaries.sort(
        key=lambda r: (
            not r["is_current"],
            r["conflict"],
            r["entity_id"],
            r["relationship_type"],
            r["valid_from"] or "",
            r["_relationship_key"],
        )
    )
    subsidiaries = subsidiaries[:max_relationships_per_type]

    if max_ownership_depth <= 0:
        return parents, subsidiaries, rkeys, needed_ids

    # Seed depth=1 parents and BFS up to max_ownership_depth.
    next_frontier: list[str] = []
    depth1_parents.sort(
        key=lambda r: (
            not r["effective_is_current"],
            r["conflict"],
            r["counterparty_id"],
            r["relationship_type"],
            r["valid_from"] or "",
            r["relationship_key"],
        )
    )
    depth1_pub_ids = (
        _filter_publishable_ids(handle, [r["counterparty_id"] for r in depth1_parents])
        if depth1_parents
        else set()
    )
    for row in depth1_parents:
        pid = row["counterparty_id"]
        if pid in visited or pid not in depth1_pub_ids:
            continue
        visited.add(pid)
        parents.append(
            {
                "depth": 1,
                "entity_id": pid,
                "_entity_kind": row["counterparty_kind"],
                "canonical_name": None,
                "relationship_type": row["relationship_type"],
                "valid_from": _to_iso_date(row["valid_from"]),
                "valid_through": _to_iso_date(row["valid_through"]),
                "is_current": row["effective_is_current"],
                "assumed_open": row["assumed_open"],
                "conflict": row["conflict"],
                "_relationship_key": row["relationship_key"],
                "locators": [],
            }
        )
        rkeys.add(row["relationship_key"])
        needed_ids[row["counterparty_kind"]].add(pid)
        # Never walk transitive grandparents through a conflicted edge.
        if not row["conflict"]:
            next_frontier.append(pid)

    if not next_frontier or max_ownership_depth <= 1 or not handle.has_table("projected_relationships"):
        return parents, subsidiaries, rkeys, needed_ids

    expr = handle.table_expr(
        "projected_relationships",
        partition_filter={"relationship_type": OWNERSHIP_TREE_PREDICATES},
    )
    if expr is None:
        return parents, subsidiaries, rkeys, needed_ids
    aud = handle.audience_predicate("projected_relationships")
    child_pred_list = sorted(CHILD_TO_PARENT_PREDICATES)
    parent_pred_list = sorted(PARENT_TO_CHILD_PREDICATES)
    c_ph = ", ".join(["?"] * len(child_pred_list))
    p_ph = ", ".join(["?"] * len(parent_pred_list))

    for depth in range(2, max_ownership_depth + 1):
        if not next_frontier:
            break
        frontier = sorted(set(next_frontier))
        next_frontier = []
        f_ph = ", ".join(["?"] * len(frontier))
        raw_edges = handle.con.execute(
            f"SELECT relationship_key, relationship_type, object_kind, object_entity_id, "
            f"       valid_from, valid_through, is_current, assumed_open, conflict "
            f"FROM {expr} "
            f"WHERE subject_entity_id IN ({f_ph}) "
            f"  AND relationship_type IN ({c_ph}) AND {aud} "
            f"UNION ALL "
            f"SELECT relationship_key, relationship_type, subject_kind, subject_entity_id, "
            f"       valid_from, valid_through, is_current, assumed_open, conflict "
            f"FROM {expr} "
            f"WHERE object_entity_id IN ({f_ph}) "
            f"  AND relationship_type IN ({p_ph}) AND {aud}",
            [*frontier, *child_pred_list, *frontier, *parent_pred_list],
        ).fetchall()

        hop_candidates: list[dict[str, Any]] = []
        for rk, rtype, pkind, pid, vf_raw, vt_raw, is_cur, aopen, confl in raw_edges:
            if not include_assumed_open and bool(aopen):
                continue
            vf = _parse_date_opt(vf_raw)
            vt = _parse_date_opt(vt_raw)
            eff_cur = _is_edge_active_at(
                valid_from=vf,
                valid_through=vt,
                is_current=bool(is_cur),
                assumed_open=bool(aopen),
                target_date=as_of_date,
                release_as_of=release_as_of,
                include_assumed_open=include_assumed_open,
            )
            if not include_historical and not eff_cur:
                continue
            if include_historical and as_of_date is not None and vf is not None and vf > as_of_date:
                continue
            hop_candidates.append(
                {
                    "relationship_key": str(rk),
                    "relationship_type": str(rtype),
                    "parent_kind": str(pkind),
                    "parent_id": str(pid),
                    "valid_from": vf,
                    "valid_through": vt,
                    "effective_is_current": eff_cur,
                    "assumed_open": bool(aopen),
                    "conflict": bool(confl),
                }
            )

        hop_candidates.sort(
            key=lambda r: (
                not r["effective_is_current"],
                r["conflict"],
                r["parent_id"],
                r["relationship_type"],
                _to_iso_date(r["valid_from"]) or "",
                r["relationship_key"],
            )
        )
        hop_pub_ids = _filter_publishable_ids(
            handle,
            [c["parent_id"] for c in hop_candidates if c["parent_id"] not in visited],
        )
        for cand in hop_candidates:
            pid = cand["parent_id"]
            if pid in visited or pid not in hop_pub_ids:
                continue  # Strictly cycle-safe and publishable-only!
            visited.add(pid)
            parents.append(
                {
                    "depth": depth,
                    "entity_id": pid,
                    "_entity_kind": cand["parent_kind"],
                    "canonical_name": None,
                    "relationship_type": cand["relationship_type"],
                    "valid_from": _to_iso_date(cand["valid_from"]),
                    "valid_through": _to_iso_date(cand["valid_through"]),
                    "is_current": cand["effective_is_current"],
                    "assumed_open": cand["assumed_open"],
                    "conflict": cand["conflict"],
                    "_relationship_key": cand["relationship_key"],
                    "locators": [],
                }
            )
            rkeys.add(cand["relationship_key"])
            needed_ids[cand["parent_kind"]].add(pid)
            if not cand["conflict"]:
                next_frontier.append(pid)

    return parents, subsidiaries, rkeys, needed_ids


def dossier(
    entity_id: str,
    *,
    source: DossierSource,
    as_of: date | str | None = None,
    include_assumed_open: bool = False,
    include_historical: bool = False,
    max_relationships_per_type: int = 100,
    max_ownership_depth: int = 5,
) -> dict[str, Any]:
    """Assemble the complete ``spicyentities.dossier.v1`` record for ``entity_id``."""
    requested_id = str(entity_id).strip()
    if not requested_id:
        raise ValueError("entity_id must be a non-empty string")
    if max_relationships_per_type < 1:
        raise ValueError("max_relationships_per_type must be >= 1")
    if max_ownership_depth < 0:
        raise ValueError("max_ownership_depth must be >= 0")

    explicit_as_of_date = _parse_as_of_arg(as_of)
    handle = _open_source(source)

    with handle.lock:
        con = handle.con
        release_as_of: date | None = None
        res_row: tuple[Any, ...] | None = None

        if handle.has_table("entity_resolution"):
            res_expr = handle.table_expr("entity_resolution")
            if res_expr is not None:
                aud = handle.audience_predicate("entity_resolution")
                res_row = con.execute(
                    f"SELECT entity_id, entity_kind, status, resolution_status, "
                    f"       current_entity_id, successor_entity_ids, current_successor_entity_ids, as_of "
                    f"FROM {res_expr} WHERE entity_id = ? AND {aud} LIMIT 1",
                    [requested_id],
                ).fetchone()

        resolution_status = "not_found"
        resolved_id: str | None = None
        entity_kind: str | None = None
        split_successors: list[str] = []
        redirected_from_seed: set[str] = set()

        if res_row is not None:
            entity_kind = str(res_row[1])
            resolution_status = str(res_row[3] or "current")
            curr_eid = str(res_row[4]) if res_row[4] is not None else None
            release_as_of = _parse_date_opt(res_row[7])
            raw_succ = res_row[6] if res_row[6] is not None else res_row[5]

            if resolution_status == "redirected" and curr_eid and curr_eid != requested_id:
                # 1-hop redirect resolution: verify target is publishable!
                target_ok = curr_eid in _filter_publishable_ids(handle, [curr_eid])
                if not target_ok:
                    return _empty_dossier(
                        requested_entity_id=requested_id,
                        handle=handle,
                        as_of_iso=_to_iso_date(explicit_as_of_date or release_as_of),
                    )
                resolved_id = curr_eid
                redirected_from_seed.add(requested_id)
            elif resolution_status == "split":
                resolved_id = requested_id
                cand_succ = _parse_split_ids(raw_succ)
                if cand_succ:
                    pub_succ = _filter_publishable_ids(handle, cand_succ)
                    split_successors = sorted(s for s in cand_succ if s in pub_succ)
            else:
                resolved_id = curr_eid or requested_id
        else:
            # Fail-closed privacy guard: if requested_id exists as non-publishable in entity_resolution,
            # NEVER disclose its redirect or existence.
            if _has_non_publishable_resolution_row(handle, requested_id):
                return _empty_dossier(
                    requested_entity_id=requested_id,
                    handle=handle,
                    as_of_iso=_to_iso_date(explicit_as_of_date) or (handle.published_at[:10] or None),
                )
            # Fallback 1-hop lookup via entity_redirects when entity_resolution omits superseded_id.
            if handle.has_table("entity_redirects"):
                redir_expr = handle.table_expr("entity_redirects")
                if redir_expr is not None:
                    redir_aud = handle.audience_predicate("entity_redirects")
                    rrow = con.execute(
                        f"SELECT entity_kind, current_id FROM {redir_expr} "
                        f"WHERE superseded_id = ? AND {redir_aud} LIMIT 1",
                        [requested_id],
                    ).fetchone()
                    if rrow is not None and rrow[1]:
                        target_id = str(rrow[1])
                        if target_id in _filter_publishable_ids(handle, [target_id]):
                            entity_kind = str(rrow[0])
                            resolved_id = target_id
                            resolution_status = "redirected"
                            redirected_from_seed.add(requested_id)

        if resolved_id is None or entity_kind is None:
            fallback_as_of = _to_iso_date(explicit_as_of_date or release_as_of) or (
                handle.published_at[:10] if handle.published_at else None
            )
            return _empty_dossier(
                requested_entity_id=requested_id,
                handle=handle,
                as_of_iso=fallback_as_of,
            )

        entity_record = _load_entity_record(handle, resolved_id, entity_kind)
        if entity_record is None:
            # Fail closed if the target entity does not exist as audience='publishable' in its entity table.
            fallback_as_of = _to_iso_date(explicit_as_of_date or release_as_of) or (
                handle.published_at[:10] if handle.published_at else None
            )
            return _empty_dossier(
                requested_entity_id=requested_id,
                handle=handle,
                as_of_iso=fallback_as_of,
            )

        # Gather all publishable superseded IDs redirecting into resolved_id.
        redirected_from = set(redirected_from_seed)
        if handle.has_table("entity_redirects"):
            redir_expr = handle.table_expr("entity_redirects")
            if redir_expr is not None:
                redir_aud = handle.audience_predicate("entity_redirects")
                rrows = con.execute(
                    f"SELECT superseded_id FROM {redir_expr} "
                    f"WHERE current_id = ? AND {redir_aud}",
                    [resolved_id],
                ).fetchall()
                raw_preds = [str(r[0]) for r in rrows if r[0]]
                if raw_preds:
                    # Exclude any superseded_id that is explicitly non-publishable in entity_resolution.
                    if handle.has_table("entity_resolution"):
                        res_expr = handle.table_expr("entity_resolution")
                        if res_expr is not None:
                            ph = ", ".join(["?"] * len(raw_preds))
                            bad_rows = con.execute(
                                f"SELECT entity_id FROM {res_expr} "
                                f"WHERE entity_id IN ({ph}) AND (audience IS NULL OR audience <> 'publishable')",
                                raw_preds,
                            ).fetchall()
                            bad_set = {str(r[0]) for r in bad_rows}
                            redirected_from.update(p for p in raw_preds if p not in bad_set)
                    else:
                        redirected_from.update(raw_preds)

        effective_as_of_date = explicit_as_of_date or release_as_of
        crosswalk = _load_crosswalk(handle, resolved_id, entity_kind)
        identifiers = _load_identifiers(
            handle,
            resolved_id,
            entity_kind,
            as_of_date=effective_as_of_date,
            explicit_as_of=explicit_as_of_date is not None,
            include_historical=include_historical,
        )
        labels = _load_labels(
            handle,
            resolved_id,
            entity_kind,
            as_of_date=effective_as_of_date,
            explicit_as_of=explicit_as_of_date is not None,
            include_historical=include_historical,
        )
        lifecycle_events = _load_lifecycle_events(
            handle,
            resolved_id,
            entity_kind,
            as_of_date=effective_as_of_date,
            explicit_as_of=explicit_as_of_date is not None,
        )

        # Query direct relationships using UNION ALL so DuckDB pushes row-group min/max pruning
        # independently onto subject_entity_id and object_entity_id!
        direct_rels: list[dict[str, Any]] = []
        direct_ownership_rows: list[dict[str, Any]] = []
        rel_types_touched: set[str] = set()

        if handle.has_table("projected_relationships"):
            pr_expr = handle.table_expr("projected_relationships")
            if pr_expr is not None:
                pr_aud = handle.audience_predicate("projected_relationships")
                pr_cols = handle.table_columns("projected_relationships")
                as_of_col = "as_of" if "as_of" in pr_cols else "NULL"
                raw_rels = con.execute(
                    f"SELECT 'outgoing' AS dir, relationship_key, relationship_type, "
                    f"       object_kind, object_entity_id, role_detail, valid_from, valid_through, "
                    f"       is_current, assumed_open, conflict, asserted_by, {as_of_col} "
                    f"FROM {pr_expr} WHERE subject_entity_id = ? AND {pr_aud} "
                    f"UNION ALL "
                    f"SELECT 'incoming' AS dir, relationship_key, relationship_type, "
                    f"       subject_kind, subject_entity_id, role_detail, valid_from, valid_through, "
                    f"       is_current, assumed_open, conflict, asserted_by, {as_of_col} "
                    f"FROM {pr_expr} WHERE object_entity_id = ? AND {pr_aud}",
                    [resolved_id, resolved_id],
                ).fetchall()

                for (
                    direction,
                    rkey,
                    rtype,
                    cp_kind,
                    cp_id,
                    role_detail,
                    vf_raw,
                    vt_raw,
                    is_cur,
                    aopen,
                    confl,
                    asserted_by,
                    row_as_of,
                ) in raw_rels:
                    if release_as_of is None and row_as_of is not None:
                        release_as_of = _parse_date_opt(row_as_of)
                    if not include_assumed_open and bool(aopen):
                        continue
                    vf = _parse_date_opt(vf_raw)
                    vt = _parse_date_opt(vt_raw)
                    eff_cur = _is_edge_active_at(
                        valid_from=vf,
                        valid_through=vt,
                        is_current=bool(is_cur),
                        assumed_open=bool(aopen),
                        target_date=explicit_as_of_date,
                        release_as_of=release_as_of,
                        include_assumed_open=include_assumed_open,
                    )
                    if not include_historical and not eff_cur:
                        continue
                    if (
                        include_historical
                        and explicit_as_of_date is not None
                        and vf is not None
                        and vf > explicit_as_of_date
                    ):
                        continue
                    rec = {
                        "direction": str(direction),
                        "relationship_key": str(rkey),
                        "relationship_type": str(rtype),
                        "counterparty_kind": str(cp_kind),
                        "counterparty_id": str(cp_id),
                        "role_detail": role_detail,
                        "valid_from": vf,
                        "valid_through": vt,
                        "effective_is_current": eff_cur,
                        "assumed_open": bool(aopen),
                        "conflict": bool(confl),
                        "asserted_by": str(asserted_by) if asserted_by is not None else None,
                    }
                    if str(rtype) in OWNERSHIP_TREE_PREDICATES:
                        direct_ownership_rows.append(rec)
                    else:
                        direct_rels.append(rec)

        # Build cycle-safe ownership tree.
        parents, subsidiaries, ownership_rkeys, needed_entities = _walk_ownership_tree(
            handle,
            root_entity_id=resolved_id,
            direct_ownership_rows=direct_ownership_rows,
            as_of_date=explicit_as_of_date,
            release_as_of=release_as_of,
            include_assumed_open=include_assumed_open,
            include_historical=include_historical,
            max_ownership_depth=max_ownership_depth,
            max_relationships_per_type=max_relationships_per_type,
        )

        # Deterministic sorting & per-type capping on non-ownership relationships.
        direct_rels.sort(
            key=lambda r: (
                not r["effective_is_current"],
                r["conflict"],
                r["relationship_type"],
                r["direction"],
                r["counterparty_id"],
                _to_iso_date(r["valid_from"]) or "",
                r["relationship_key"],
            )
        )
        per_type_counts: dict[str, int] = defaultdict(int)
        kept_rels: list[dict[str, Any]] = []
        for rec in direct_rels:
            rt = rec["relationship_type"]
            if per_type_counts[rt] >= max_relationships_per_type:
                continue
            per_type_counts[rt] += 1
            kept_rels.append(rec)
            needed_entities[rec["counterparty_kind"]].add(rec["counterparty_id"])
            rel_types_touched.add(rt)

        # Resolve counterparties & ownership nodes strictly from audience='publishable' entity tables!
        # Defense in depth: drop any edge whose counterparty is NOT publishable!
        pub_summaries = _fetch_publishable_entity_summary_map(handle, needed_entities)

        all_rkeys: set[str] = set()
        safe_parents: list[dict[str, Any]] = []
        for item in parents:
            summary = pub_summaries.get(item["entity_id"])
            if summary is None:
                continue  # Never leak edges pointing to non-publishable entities!
            all_rkeys.add(item["_relationship_key"])
            rel_types_touched.add(item["relationship_type"])
            safe_parents.append(item)

        safe_subsidiaries: list[dict[str, Any]] = []
        for item in subsidiaries:
            summary = pub_summaries.get(item["entity_id"])
            if summary is None:
                continue
            all_rkeys.add(item["_relationship_key"])
            rel_types_touched.add(item["relationship_type"])
            safe_subsidiaries.append(item)

        safe_rels: list[dict[str, Any]] = []
        for rec in kept_rels:
            summary = pub_summaries.get(rec["counterparty_id"])
            if summary is None:
                continue  # Drop edges whose counterparty is missing or internal_evidence_only!
            all_rkeys.add(rec["relationship_key"])
            safe_rels.append(rec)

        locators_by_rkey = _fetch_episode_locators(
            handle,
            all_rkeys,
            relationship_types=rel_types_touched if rel_types_touched else None,
        )
        all_locators: set[str] = set()

        final_parents: list[dict[str, Any]] = []
        for item in safe_parents:
            rk = item["_relationship_key"]
            locs = locators_by_rkey.get(rk, [])
            all_locators.update(locs)
            final_parents.append(
                {
                    "depth": item["depth"],
                    "entity_id": item["entity_id"],
                    "canonical_name": pub_summaries[item["entity_id"]]["canonical_name"],
                    "relationship_type": item["relationship_type"],
                    "valid_from": item["valid_from"],
                    "valid_through": item["valid_through"],
                    "is_current": item["is_current"],
                    "assumed_open": item["assumed_open"],
                    "conflict": item["conflict"],
                    "locators": locs,
                }
            )

        final_subsidiaries: list[dict[str, Any]] = []
        for item in safe_subsidiaries:
            rk = item["_relationship_key"]
            locs = locators_by_rkey.get(rk, [])
            all_locators.update(locs)
            final_subsidiaries.append(
                {
                    "depth": item["depth"],
                    "entity_id": item["entity_id"],
                    "canonical_name": pub_summaries[item["entity_id"]]["canonical_name"],
                    "relationship_type": item["relationship_type"],
                    "valid_from": item["valid_from"],
                    "valid_through": item["valid_through"],
                    "is_current": item["is_current"],
                    "assumed_open": item["assumed_open"],
                    "conflict": item["conflict"],
                    "locators": locs,
                }
            )

        buckets: dict[str, list[dict[str, Any]]] = {
            "leadership_and_roles": [],
            "lobbying_and_fara": [],
            "sanctions_and_exclusions": [],
            "other_relationships": [],
        }
        for rec in safe_rels:
            rk = rec["relationship_key"]
            locs = locators_by_rkey.get(rk, [])
            all_locators.update(locs)
            bucket_name = classify_relationship_bucket(rec["relationship_type"])
            buckets[bucket_name].append(
                {
                    "direction": rec["direction"],
                    "relationship_type": rec["relationship_type"],
                    "counterparty": dict(pub_summaries[rec["counterparty_id"]]),
                    "role_detail": rec["role_detail"],
                    "valid_from": _to_iso_date(rec["valid_from"]),
                    "valid_through": _to_iso_date(rec["valid_through"]),
                    "is_current": rec["effective_is_current"],
                    "assumed_open": rec["assumed_open"],
                    "conflict": rec["conflict"],
                    "asserted_by": rec["asserted_by"],
                    "relationship_key": rk,
                    "locators": locs,
                }
            )

        final_as_of = _to_iso_date(explicit_as_of_date or release_as_of) or (
            handle.published_at[:10] if handle.published_at else None
        )

        return {
            "schema_version": SCHEMA_VERSION,
            "found": True,
            "requested_entity_id": requested_id,
            "resolved_entity_id": resolved_id,
            "entity_kind": entity_kind,
            "as_of": final_as_of,
            "entity": entity_record,
            "resolution": {
                "resolution_status": resolution_status,
                "redirected_from": sorted(redirected_from),
                "split_successors": split_successors,
            },
            "crosswalk": crosswalk,
            "identifiers": identifiers,
            "labels": labels,
            "ownership_tree": {
                "parents": final_parents,
                "subsidiaries": final_subsidiaries,
            },
            "leadership_and_roles": buckets["leadership_and_roles"],
            "lobbying_and_fara": buckets["lobbying_and_fara"],
            "sanctions_and_exclusions": buckets["sanctions_and_exclusions"],
            "other_relationships": buckets["other_relationships"],
            "lifecycle_events": lifecycle_events,
            "locators": sorted(all_locators),
            "privacy": {
                "audience": "publishable",
                "contains_private_individuals": False,
                "statutory_notice": handle.statutory_notice,
            },
            "provenance": {
                "release_id": handle.release_id,
                "lock_sha256": handle.lock_sha256,
                "published_at": handle.published_at,
                "read_mode": handle.read_mode,
            },
        }


def _render_dossier_text(doc: Mapping[str, Any]) -> str:
    if not doc.get("found"):
        return f"Entity not found (publishable): {doc.get('requested_entity_id')}"
    ent = doc.get("entity") or {}
    lines = [
        f"Entity: {ent.get('canonical_name')} ({doc.get('resolved_entity_id')}) [{doc.get('entity_kind')}]",
        f"As of: {doc.get('as_of')} | Status: {ent.get('status')} | Resolution: {(doc.get('resolution') or {}).get('resolution_status')}",
    ]
    if doc.get("requested_entity_id") != doc.get("resolved_entity_id"):
        lines.append(f"Redirected from: {doc.get('requested_entity_id')}")
    ot = doc.get("ownership_tree") or {}
    lines.append(
        f"Identifiers: {len(doc.get('identifiers') or ())} | Labels: {len(doc.get('labels') or ())} | "
        f"Parents: {len(ot.get('parents') or ())} | Subsidiaries: {len(ot.get('subsidiaries') or ())}"
    )
    lines.append(
        f"Leadership/Roles: {len(doc.get('leadership_and_roles') or ())} | "
        f"Lobbying/FARA: {len(doc.get('lobbying_and_fara') or ())} | "
        f"Sanctions/Exclusions: {len(doc.get('sanctions_and_exclusions') or ())} | "
        f"Other: {len(doc.get('other_relationships') or ())} | "
        f"Locators: {len(doc.get('locators') or ())}"
    )
    return "\n".join(lines)


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.dossier",
        description="Query a publishable SpicyEntities dossier over local Parquet, HTTPS Range, or Iceberg.",
    )
    parser.add_argument("entity_id", help="Canonical or superseded SpicyEntities entity ID")
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--public-dir", type=Path, help="Local public export directory or release directory")
    src.add_argument("--publication-url", help="HTTPS URL to publication.v1.json or publication.v2.json")
    src.add_argument("--iceberg-pointer", help="HTTPS URL to ddk-catalogs/spicyentities/current.json")
    parser.add_argument("--as-of", default=None, help="Optional ISO date (YYYY-MM-DD)")
    parser.add_argument("--include-assumed-open", action="store_true", help="Include assumed_open edges")
    parser.add_argument("--include-historical", action="store_true", help="Include historical edges")
    parser.add_argument("--max-relationships-per-type", type=int, default=100)
    parser.add_argument("--max-ownership-depth", type=int, default=5)
    parser.add_argument("--user-agent", default=DEFAULT_USER_AGENT)
    parser.add_argument(
        "--allow-insecure-http",
        action="store_true",
        help="Allow plain http:// URLs (for local loopback testing only)",
    )
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)
    source = DossierSource(
        public_dir=args.public_dir,
        publication_url=args.publication_url,
        iceberg_pointer_url=args.iceberg_pointer,
        user_agent=args.user_agent,
        allow_insecure_http=bool(args.allow_insecure_http),
    )
    result = dossier(
        args.entity_id,
        source=source,
        as_of=args.as_of,
        include_assumed_open=bool(args.include_assumed_open),
        include_historical=bool(args.include_historical),
        max_relationships_per_type=args.max_relationships_per_type,
        max_ownership_depth=args.max_ownership_depth,
    )
    if args.as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print(_render_dossier_text(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
