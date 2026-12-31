"""Public `publishable`-only entity-sorted Parquet exporter, fail-closed privacy auditor, and R2 publisher.

Exports ONLY `audience == 'publishable'` rows from a compiled SpicyEntities catalog into
ZSTD-compressed, dictionary-encoded, entity-ID-sorted Parquet files with 32,768-row groups
optimized for DuckDB HTTP Range point lookups (`ss-y27e`, `ss-vwxj`).

Every export and every publish unconditionally runs `audit_export_dir()` before writing
`publication.v1.json` or uploading to Cloudflare R2. Any leak of an `internal_evidence_only`
row, an orphan/internal entity ID reference, a negative/quarantined judgement, a forbidden
internal table, or a statutorily prohibited relationship predicate (`52 U.S.C. 30111(a)(4)`,
`5 U.S.C. 13107`) raises `PrivacyAuditError` and aborts fail-closed.

CLI usage:
    python -m spicyentities.publish_public export         --catalog-dir <dir> --output-dir <dir>
    python -m spicyentities.publish_public audit          --export-dir <dir>
    python -m spicyentities.publish_public verify         --export-dir <dir>
    python -m spicyentities.publish_public publish        --catalog-dir <dir> [--emit-v2] [--dry-run]
    python -m spicyentities.publish_public publish-export --export-dir <dir> [--dry-run]
"""

from __future__ import annotations

import argparse
import base64
import copy
import fnmatch
import hashlib
import inspect
import io
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import urllib.parse
from collections.abc import Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, BinaryIO

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicyentities import schema_contract as _schema_contract
from spicyentities import site_shards as _site_shards
from spicyentities.guards import (
    CONTRIBUTION_TABLE_PATTERNS,
    DISCLOSURE_TABLE_PATTERNS,
    DISPUTED_HEARING_UEIS,
    EPISODE_END_KINDS,
    PUBLIC_EXCLUDED_LABEL_KINDS,
    RELATIONSHIP_AUDIENCE_RULES,
    REPRESENTATION_HOLDS,
    SENTINEL_DATES,
    WITNESS_REVISION_HOLDS,
)
from spicyentities.search_export import (
    write_search_entities_duckdb,
    write_search_entities_sharded,
)

SCHEMA_VERSION = "spicyentities.publication.v1"
SCHEMA_VERSION_V2 = "spicyentities.publication.v2"
DEFAULT_V2_SHARD_MAX_BYTES = 64 * 1024 * 1024
DEFAULT_COALESCE_TINY_PARTITION_BYTES = 1 * 1024 * 1024
_SHARD_MAX_BYTES_DEFAULT: Any = object()
_GLOB_METACHARS = frozenset("*?[]")
SHARDED_TABLE_PARTITION_COLUMNS: Mapping[str, str] = {
    "projected_relationships": "relationship_type",
    "relationship_episodes": "relationship_type",
    "organization_crosswalk": "org_kind",
    "organizations": "org_kind",
    "entity_identifiers": "entity_kind",
    "entity_labels": "entity_kind",
    "entity_resolution": "entity_kind",
}
GRAPH_ARTIFACT_FILENAMES: frozenset[str] = frozenset({"graph_topology.parquet", "graph_nodes.parquet"})
GRAPH_ACTIVE_ARTIFACT_FILENAMES: frozenset[str] = frozenset(
    {"graph_topology_active.parquet", "graph_nodes_active.parquet"}
)
GRAPH_FAMILY_SHARDS_DIR = "graph"
GRAPH_FAMILY_SHARD_MAX_BYTES = 64 * 1024 * 1024
GRAPH_FAMILY_SHARD_FILENAMES: Mapping[str, str] = {
    "lobbying_fara": "graph_topology_lobbying_fara.parquet",
    "boards_leadership": "graph_topology_boards_leadership.parquet",
    "ownership_control": "graph_topology_ownership_control.parquet",
    "sanctions_exclusions": "graph_topology_sanctions_exclusions.parquet",
    "revolving_door_hearings": "graph_topology_revolving_door_hearings.parquet",
    "grants_payments": "graph_topology_grants_payments.parquet",
}
_FALLBACK_GRAPH_NODES_ACTIVE_SCHEMA = pa.schema(
    [
        pa.field("node_idx", pa.int32(), nullable=False),
        pa.field("entity_id", pa.string(), nullable=False),
        pa.field("entity_kind", pa.int8(), nullable=False),
        pa.field("out_offset", pa.int32(), nullable=False),
        pa.field("current_out_degree", pa.int32(), nullable=False),
        pa.field("out_degree", pa.int32(), nullable=False),
        pa.field("in_degree", pa.int32(), nullable=False),
        pa.field("link_degree", pa.int32(), nullable=False),
        pa.field("strict_degree", pa.int32(), nullable=False),
        pa.field("hub_class", pa.string(), nullable=False),
        pa.field("canonical_name", pa.string(), nullable=False),
    ]
)
POWER_DIFF_DIR = "power_diff"
MAX_POWER_DIFF_HISTORY = 256
MAX_POWER_DIFF_JSON_BYTES = 16 * 1024 * 1024
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
DERIVED_TABLE_FILENAMES: Mapping[str, str] = {
    "ultimate_controllers": "derived_ultimate_controllers.parquet",
}
_SAFE_PARTITION_VAL_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_SHARD_BUCKET_DIR_RE = re.compile(r"^shard_bucket=([0-9]{2,6})$")
COVERAGE_LEDGER_SCHEMA_VERSION = "spicyentities.coverage_ledger.v1"
COVERAGE_LEDGER_FILENAME = "coverage_ledger.json"
DEFAULT_BASE_URL = "https://data.spicygov.ai/spicyentities"
DEFAULT_R2_PREFIX = "spicyentities"
_SYNTHETIC_SEED_EIN = "999999902"
_SYNTHETIC_SEED_ORG_NAME = "Example Medical Association"
_FORBIDDEN_LEDGER_PATH_RE = re.compile(
    r"(?:/[Uu]sers/|/[Hh]ome/|\x7e/|\.[g]emini\b|\b[a]ntigravity\b|file://|/[p]rivate/)",
    re.IGNORECASE,
)
_OPAQUE_ENTITY_ID_RE = re.compile(r"\b(?:person|org|ref_person|ref_org|gov_unit):[0-9a-f]{16}\b", re.IGNORECASE)
_HEX16_TOKEN_RE = re.compile(r"\b[0-9a-f]{16}\b", re.IGNORECASE)
_HELD_WITNESS_SET: frozenset[str] = frozenset(k.lower() for k in WITNESS_REVISION_HOLDS)

# Parquet optimization parameters (ss-y27e, ss-bx9u): ZSTD level 6, selective
# low-cardinality dictionary encoding (<64 KiB dictionary pages), row-group
# statistics, 100% column/offset page indexes, and bounded row groups
# (<= 32,768 rows and <= 32 MiB uncompressed) for fast HTTP Range point lookups.
PARQUET_COMPRESSION = "zstd"
PARQUET_COMPRESSION_LEVEL = 6
PARQUET_ROW_GROUP_SIZE = 32_768
PARQUET_ROW_GROUP_MAX_BYTES = 32 * 1024 * 1024
PARQUET_WRITE_STATISTICS = True
PARQUET_WRITE_PAGE_INDEX = True
PARQUET_DICTIONARY_MAX_DISTINCT = 4_096
PARQUET_DICTIONARY_MAX_RATIO = 0.25
PARQUET_DICTIONARY_PAGE_SIZE_LIMIT = 48 * 1024
# High-cardinality IDs, names, locators, and free-text blobs MUST NOT be
# dictionary-encoded so point-lookup range reads never fetch bloated dictionary pages.
PARQUET_NO_DICTIONARY_COLUMNS: frozenset[str] = frozenset(
    {
        "entity_id",
        "org_id",
        "person_id",
        "gov_unit_id",
        "parent_org_id",
        "parent_gov_unit_id",
        "current_entity_id",
        "current_id",
        "superseded_id",
        "successor_id",
        "related_entity_id",
        "target_entity_id",
        "subject_entity_id",
        "object_entity_id",
        "left_entity_id",
        "right_entity_id",
        "successor_entity_ids",
        "current_successor_entity_ids",
        "canonical_name",
        "normalized_name",
        "label",
        "title",
        "summary",
        "body",
        "rationale",
        "evidence",
        "evidence_locator",
        "role_detail",
        "occasion",
        "ct_person_key_display",
        "relationship_key",
        "judgement_id",
        "event_id",
        "decision_event_id",
        "queue_id",
        "member_key",
        "source_sha256",
        "source_identifier",
        "left_source_identifier",
        "right_source_identifier",
        "subject_identifier",
        "object_identifier",
        "witness_key",
        "witness_key_current",
        "lda_lobbyist_id",
        "identifiers",
        "agency_id",
        "agency_code",
        "uei",
        "ein",
        "sec_cik",
        "fec_committee_id",
        "lda_registrant_id",
        "lda_client_id",
        "bioguide_id",
        "fjc_nid",
        "courtlistener_person_id",
        "scdb_justice_id",
        "fec_candidate_id",
        "fec_candidate_ids",
        "npi",
        "icpsr_id",
        "icpsr_ids",
        "regulations_gov_agency_codes",
        "meeting_event_id",
        "house_event_id",
        # J1-4 expanded person_crosswalk & organization_crosswalk high-cardinality IDs
        "ct_witness_appearance_key",
        "sec_person_cik",
        "ocd_person_id",
        "wikidata_id",
        "senate_nomination_id",
        "opm_plum_appointee_id",
        "state_charter_id",
        "fcc_frn",
        "lei",
        "cms_pac_id",
        "gleif_ra_entity",
        "cms_ccn",
        "sec_crd",
        "sec_adv_file",
        "org_npi",
        "bic",
        "dotgov_domain",
        "ofac_uid",
        "ipeds_unitid",
        "opeid",
        "fara_reg",
        "ror_id",
        "fdic_cert",
        "ocd_organization_id",
        "epa_tri_facility_id",
        "epa_frs_id",
        "mic",
        # Wave 2 / seed-v73 RefSpec high-cardinality organization identifier schemes
        "cage",
        "duns",
        "fed_rssd",
        "permid",
        "qcc",
        "nrc_docket",
        "faa_n_number",
        "fcc_facility_id",
        "pcaob_firm_id",
        "olms_file_num",
        "faca_committee_id",
        "ncua_charter",
        "ferc_cid",
        "dol_ebsa_ein_pn",
    }
)
_NO_DICTIONARY_SUFFIXES: tuple[str, ...] = (
    "_id",
    "_ids",
    "_key",
    "_identifier",
    "_locator",
    "_evidence",
    "_name",
    "_sha256",
)
_LOW_CARDINALITY_ID_EXCEPTIONS: frozenset[str] = frozenset({"source_id"})

# Unified search_entities pack parameters (ss-dtum): PyArrow ZSTD level 3,
# page index enabled, deterministic (source_id, member_key) sort order, and
# bounded row groups (<= 32,768 rows and <= 32 MiB uncompressed).
SEARCH_ENTITIES_DIR = "search_entities"
SEARCH_ENTITIES_COLLECTION = "spicy_entities"
SEARCH_ENTITIES_DATASET_FILENAME = "dataset.json"
SEARCH_ENTITIES_SORT_KEYS: tuple[str, ...] = ("source_id", "member_key")
LEGACY_SEARCH_ENTITIES_SOURCES: frozenset[str] = frozenset({"organizations", "entity_labels", "people"})
LEGACY_SEARCH_ENTITIES_KEY_ENCODING: Mapping[str, str] = {
    "organizations": "raw",
    "entity_labels": "at",
    "people": "raw",
}
SEARCH_ENTITIES_SOURCES: frozenset[str] = frozenset(
    {"organizations", "people", "entity_labels", "entity_identifiers", "entity_redirects"}
)
SEARCH_ENTITIES_RING1_SOURCES: frozenset[str] = frozenset({"organizations", "people"})
SEARCH_ENTITIES_RING1_KEY_ENCODING: Mapping[str, str] = {
    "organizations": "raw",
    "people": "raw",
}
SEARCH_ENTITIES_KEY_ENCODING: Mapping[str, str] = {
    "organizations": "raw",
    "people": "raw",
    "entity_labels": "at",
    "entity_identifiers": "at",
    "entity_redirects": "raw",
}
SEARCH_PARQUET_COMPRESSION = "zstd"
SEARCH_PARQUET_COMPRESSION_LEVEL = 3
SEARCH_PARQUET_ROW_GROUP_SIZE = 32_768
SEARCH_PARQUET_ROW_GROUP_MAX_BYTES = 32 * 1024 * 1024
SEARCH_PARQUET_WRITE_PAGE_INDEX = True
SEARCH_MAX_KEY_CHARS = 1_000
SEARCH_MAX_LIST_ELEMENTS = 4_096
SEARCH_MAX_ROW_TEXT_BYTES = 16 * 1024 * 1024
_SEARCH_PART_FILENAME_RE = re.compile(r"^part-([0-9a-f]{12})\.parquet$")
_SEARCH_SOURCE_ID_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")

SEARCH_ENTITIES_SCHEMA = pa.schema(
    [
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("member_key", pa.string(), nullable=False),
        pa.field("title", pa.string(), nullable=True),
        pa.field("summary", pa.string(), nullable=True),
        pa.field("body", pa.string(), nullable=True),
        pa.field("entity_kinds", pa.list_(pa.string()), nullable=False),
        pa.field("org_kinds", pa.list_(pa.string()), nullable=False),
        pa.field("states", pa.list_(pa.string()), nullable=False),
        pa.field("identifier_schemes", pa.list_(pa.string()), nullable=False),
        pa.field("identifiers", pa.list_(pa.string()), nullable=False),
        pa.field("entity_id", pa.string(), nullable=False),
        # Unassigned ODCS PK & core display columns (zero scalar/list filter collisions)
        pa.field("org_id", pa.string(), nullable=True),
        pa.field("person_id", pa.string(), nullable=True),
        pa.field("canonical_name", pa.string(), nullable=True),
        pa.field("org_kind", pa.string(), nullable=True),
        pa.field("state", pa.string(), nullable=True),
        pa.field("primary_role", pa.string(), nullable=True),
        pa.field("status", pa.string(), nullable=True),
        pa.field("entity_kind", pa.string(), nullable=True),
        pa.field("label_kind", pa.string(), nullable=True),
        pa.field("label", pa.string(), nullable=True),
        pa.field("tenure", pa.int64(), nullable=True),
        pa.field("source_system", pa.string(), nullable=True),
        pa.field("source_identifier", pa.string(), nullable=True),
        pa.field("superseded_id", pa.string(), nullable=True),
        pa.field("current_id", pa.string(), nullable=True),
        pa.field("reason", pa.string(), nullable=True),
    ]
)

_ALLOWED_DATASET_MANIFEST_KEYS: frozenset[str] = frozenset(
    {
        "input",
        "input_options",
        "fields",
        "label",
        "release_id",
        "facet_labels",
        "facet_aliases",
        "facet_help",
        "cited_reference_coverage",
        "text_storage",
        "text_compression",
        "row_group_size",
        "source_links",
        "excerpt_key",
        "view_filters",
        "tablespace",
    }
)

CACHE_CONTROL_IMMUTABLE = "public, max-age=31536000, immutable"
CACHE_CONTROL_MANIFEST = "no-store"

STATUTORY_NOTICE = (
    "Public SpicyEntities export containing strictly audience='publishable' entities, "
    "identifiers, positive crosswalk judgements, ratified witness decisions, and eligible "
    "standing relationships. Private individuals, quarantined/internal review records, "
    "campaign contribution edges (52 U.S.C. 30111(a)(4)), and financial-disclosure edges "
    "(5 U.S.C. 13107) are excluded and enforced fail-closed."
)


class PublicationReadbackError(RuntimeError):
    """The store acknowledged the pointer write but its selection could not be verified."""

    def __init__(self, receipt: dict[str, Any], *, manifest_key: str | None = None) -> None:
        self.receipt = receipt
        target_key = manifest_key or receipt["manifestKey"]
        super().__init__(f"Public manifest readback failed for {target_key}")


class PrivacyAuditError(ValueError):
    """Raised fail-closed whenever an exported directory violates any privacy or statutory invariant."""


@dataclass(frozen=True, slots=True)
class PublicTableSpec:
    """Mapping from one public export table name to its compiled catalog source path and sort key."""

    name: str
    layer: str
    source_filename: str
    sort_keys: tuple[str, ...]
    required: bool = True

    @property
    def dataset_key(self) -> str:
        return f"{self.layer}/{self.source_filename.removesuffix('.parquet')}"

    @property
    def output_filename(self) -> str:
        return f"{self.name}.parquet"


PUBLIC_TABLES: tuple[PublicTableSpec, ...] = (
    PublicTableSpec("people", "linked", "people.parquet", ("person_id",)),
    PublicTableSpec("organizations", "linked", "organizations.parquet", ("org_id",)),
    PublicTableSpec("entity_resolution", "answers", "entity-resolution.parquet", ("entity_id",)),
    PublicTableSpec("person_crosswalk", "answers", "person-crosswalk.parquet", ("person_id",)),
    PublicTableSpec("organization_crosswalk", "answers", "organization-crosswalk.parquet", ("org_id",)),
    PublicTableSpec(
        "entity_identifiers",
        "linked",
        "entity-identifiers.parquet",
        ("entity_kind", "org_id", "person_id", "source_system", "source_identifier"),
    ),
    PublicTableSpec("entity_labels", "linked", "entity-labels.parquet", ("entity_id", "label_kind", "label", "tenure")),
    PublicTableSpec(
        "entity_lifecycle_events",
        "linked",
        "entity-lifecycle-events.parquet",
        ("entity_id", "effective_on", "event_id"),
    ),
    PublicTableSpec("entity_redirects", "linked", "entity-redirects.parquet", ("superseded_id",)),
    PublicTableSpec(
        "entity_judgements",
        "linked",
        "entity-judgements.parquet",
        ("entity_kind", "left_source_system", "left_source_identifier", "judgement_id"),
    ),
    PublicTableSpec(
        "projected_relationships",
        "answers",
        "projected-relationships.parquet",
        ("subject_entity_id", "object_entity_id", "relationship_type", "relationship_key"),
    ),
    PublicTableSpec(
        "witness_appearance_decisions",
        "answers",
        "witness-appearance-decisions.parquet",
        ("witness_key", "decision_event_id"),
    ),
)
GOVERNMENT_TABLES = (
    PublicTableSpec("government_units", "linked", "government-units.parquet", ("gov_unit_id",)),
    PublicTableSpec("government_unit_codes", "linked", "government-unit-codes.parquet",
                    ("source_system", "source_identifier", "gov_unit_id")),
    PublicTableSpec("government_unit_events", "linked", "government-unit-events.parquet",
                    ("gov_unit_id", "effective_on", "successor_id", "event_kind")),
)
EPISODE_TABLES = (
    PublicTableSpec(
        "relationship_episodes",
        "answers",
        "relationship-episodes.parquet",
        ("relationship_key", "asserted_by", "episode_ordinal"),
    ),
)
PUBLIC_TABLE_MAP: Mapping[str, PublicTableSpec] = {
    spec.name: spec for spec in (*PUBLIC_TABLES, *GOVERNMENT_TABLES, *EPISODE_TABLES)
}
ALLOWED_PUBLIC_TABLE_NAMES = frozenset(spec.name for spec in PUBLIC_TABLES)
GOVERNMENT_NAMES = frozenset(spec.name for spec in GOVERNMENT_TABLES)
EPISODE_NAMES = frozenset(spec.name for spec in EPISODE_TABLES)
RELATIONSHIP_EPISODES_REQUIRED_COLUMNS: frozenset[str] = frozenset(
    {
        "relationship_key",
        "asserted_by",
        "episode_ordinal",
        "as_of",
        "relationship_type",
        "subject_kind",
        "subject_system",
        "subject_identifier",
        "subject_entity_id",
        "object_kind",
        "object_system",
        "object_identifier",
        "object_entity_id",
        "role_detail",
        "valid_from",
        "valid_through",
        "end_kind",
        "date_precision",
        "date_basis",
        "observed_at",
        "evidence_locator",
        "audience",
    }
)


def seed_revision(release_id: str) -> int | None:
    seed = re.search(r"(?:^|:)seed-v(\d+)(?::|$)", release_id)
    return int(seed[1]) if seed else None


def publication_tables(release_id: str) -> tuple[PublicTableSpec, ...]:
    """A release must carry all tables introduced by its seed revision."""
    rev = seed_revision(release_id) or 0
    if rev >= 68:
        return (*PUBLIC_TABLES, *GOVERNMENT_TABLES, *EPISODE_TABLES)
    if rev >= 59:
        return (*PUBLIC_TABLES, *GOVERNMENT_TABLES)
    return PUBLIC_TABLES


# Internal/quarantine table stems synced from canonical spicyentities.schema_contract
# that MUST NEVER appear in any public export.
_SCHEMA_CONTRACT = _schema_contract.load_schema_contract()
FORBIDDEN_INTERNAL_TABLES = _schema_contract.forbidden_internal_tables(_SCHEMA_CONTRACT)
FORBIDDEN_TABLE_PREFIXES = _schema_contract.forbidden_table_prefixes(_SCHEMA_CONTRACT)

# Statutorily forbidden predicate/asserter patterns (52 U.S.C. 30111(a)(4), 5 U.S.C. 13107).
FORBIDDEN_PREDICATE_PATTERNS = (
    "*contribut*",
    "*donor*",
    "*donation*",
    "*financial_disclosure*",
    "*disclosure*",
    "*receipt*",
    "*itcont*",
    "*small_donor*",
    "*campaign_gift*",
)
FORBIDDEN_ASSERTER_PATTERNS = (
    "*contribut*",
    "*receipt*",
    "*itcont*",
    "*indiv*",
    "*donor*",
    "*donation*",
    "dime*",
    "*financial_disclosure*",
    "*disclosure*",
    "oge*",
)
ALLOWED_RELATIONSHIP_TYPES = frozenset(RELATIONSHIP_AUDIENCE_RULES)


_AUDIT_CACHE_MAX = 32
_AUDIT_CACHE_LOCK = threading.Lock()
_AUDIT_CACHE: dict[tuple[Any, ...], tuple[bool, bool, dict[str, Any]]] = {}


class _HashingFileSink:
    """Sequential write-only file wrapper computing SHA-256 and byte count on write."""

    def __init__(self, fh: BinaryIO) -> None:
        self._fh = fh
        self._hasher = sha256()
        self.bytes_written = 0

    def write(self, data: Any) -> int:
        mv = memoryview(data).cast("B")
        total = len(mv)
        offset = 0
        while offset < total:
            written = self._fh.write(mv[offset:])
            if written is None or written <= 0:
                raise OSError(f"Short write to staged Parquet sink ({offset}/{total} bytes written)")
            self._hasher.update(mv[offset : offset + written])
            self.bytes_written += written
            offset += written
        return total

    def tell(self) -> int:
        return self._fh.tell()

    def flush(self) -> None:
        self._fh.flush()

    def seekable(self) -> bool:
        return False

    def writable(self) -> bool:
        return True

    def readable(self) -> bool:
        return False

    @property
    def closed(self) -> bool:
        return self._fh.closed

    @property
    def hexdigest(self) -> str:
        return self._hasher.hexdigest()


def _put_bounded_cache(cache: dict[Any, Any], key: Any, value: Any, max_entries: int) -> None:
    if key in cache:
        del cache[key]
    elif len(cache) >= max_entries:
        del cache[next(iter(cache))]
    cache[key] = value


def _sha256_file(path: Path) -> str:
    h = sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _dir_sha256_key(
    root: Path,
    *,
    known_hashes: Mapping[Path, str] | None = None,
) -> tuple[tuple[Any, ...], dict[Path, str]]:
    """Build a full-content SHA-256 directory key for every Parquet file under `root`.

    Every file absent from `known_hashes` is hashed in full via `_sha256_file`; no partial-byte
    sampling or stat-only shortcut is ever used to bypass byte-level integrity.
    """
    resolved_root = root.resolve()
    parquet_files = sorted(resolved_root.rglob("*.parquet"))
    resolved_hashes: dict[Path, str] = {}
    entries: list[tuple[str, int, str]] = []
    for p in parquet_files:
        rp = p.resolve()
        size = rp.stat().st_size
        digest = known_hashes.get(rp) if known_hashes is not None else None
        if digest is None:
            digest = _sha256_file(rp)
        resolved_hashes[rp] = digest
        entries.append((p.relative_to(resolved_root).as_posix(), size, digest))

    ss_dir = resolved_root / _site_shards.SITE_SHARDS_DIRNAME
    if ss_dir.is_symlink():
        ss_cache_sig: Any = ("symlink",)
    elif ss_dir.exists():
        ss_items: list[tuple[str, Any]] = []
        for rel_check in (
            _site_shards.MANIFEST_FILENAME,
            f"{_site_shards.EXAMPLE_NAMES_FILE}.json.gz",
            f"{_site_shards.CONNECTIONS_PREFIX}/00/0000.json.gz",
        ):
            cur = ss_dir
            is_sym = False
            for seg in rel_check.split("/"):
                cur = cur / seg
                if cur.is_symlink():
                    is_sym = True
                    break
            if is_sym:
                ss_items.append((rel_check, "symlink"))
            elif cur.is_file():
                rcur = cur.resolve()
                d_val = (known_hashes.get(rcur) if known_hashes is not None else None) or _sha256_file(rcur)
                resolved_hashes[rcur] = d_val
                ss_items.append((rel_check, (rcur.stat().st_size, d_val)))
            else:
                ss_items.append((rel_check, "missing"))
        ss_cache_sig = tuple(ss_items)
    else:
        ss_cache_sig = None

    key = (str(resolved_root), (resolved_root / SEARCH_ENTITIES_DIR).exists(), ss_cache_sig, tuple(entries))
    return key, resolved_hashes


def _lookup_cached_audit(
    root: Path,
    *,
    require_zstd_and_sort: bool,
    require_search_entities: bool,
    known_hashes: Mapping[Path, str] | None = None,
) -> tuple[tuple[Any, ...], dict[Path, str], dict[str, Any] | None]:
    dir_key, resolved_hashes = _dir_sha256_key(root, known_hashes=known_hashes)
    with _AUDIT_CACHE_LOCK:
        cached = _AUDIT_CACHE.get(dir_key)
        if cached is not None:
            cached_zstd, cached_search, report = cached
            if (cached_zstd or not require_zstd_and_sort) and (cached_search or not require_search_entities):
                return dir_key, resolved_hashes, copy.deepcopy(report)
    return dir_key, resolved_hashes, None


def _store_cached_audit(
    dir_key: tuple[Any, ...],
    *,
    require_zstd_and_sort: bool,
    require_search_entities: bool,
    report: dict[str, Any],
) -> None:
    with _AUDIT_CACHE_LOCK:
        prev = _AUDIT_CACHE.get(dir_key)
        eff_zstd = require_zstd_and_sort or (prev[0] if prev is not None else False)
        eff_search = require_search_entities or (prev[1] if prev is not None else False)
        _put_bounded_cache(_AUDIT_CACHE, dir_key, (eff_zstd, eff_search, copy.deepcopy(report)), _AUDIT_CACHE_MAX)


_IMMUTABLE_MULTIPART_THRESHOLD = 4 * 1024 * 1024 * 1024  # 4 GiB (< 5 GiB S3/R2 PutObject cap)
_IMMUTABLE_MULTIPART_PART_SIZE = 128 * 1024 * 1024  # 128 MiB (>= 5 MiB S3 min part size)


@dataclass(frozen=True, slots=True)
class _FileDigest:
    """Single-pass verified file digest bundle (SHA-256 + MD5 + optional multipart ETag + stat identity)."""

    size: int
    sha256: str
    md5: str
    etag: str
    part_size: int | None
    part_md5s: tuple[bytes, ...]
    dev: int
    ino: int
    mtime_ns: int
    ctime_ns: int


def hash_file_single_pass(
    path: Path,
    *,
    multipart_threshold: int | None = None,
    part_size: int | None = None,
) -> _FileDigest:
    """Compute SHA-256, MD5, and (if > threshold) S3 multipart ETag in ONE streaming file read."""
    eff_threshold = _IMMUTABLE_MULTIPART_THRESHOLD if multipart_threshold is None else multipart_threshold
    eff_part_size = _IMMUTABLE_MULTIPART_PART_SIZE if part_size is None else part_size
    if eff_part_size <= 0:
        raise ValueError("part_size must be positive")
    with path.open("rb") as fh:
        st = os.fstat(fh.fileno())
        expected_size = st.st_size
        use_mp = expected_size > eff_threshold
        sha_h = sha256()
        md5_h = hashlib.md5(usedforsecurity=False)
        part_md5s: list[bytes] = []
        part_h = hashlib.md5(usedforsecurity=False) if use_mp else None
        part_read = 0
        total_read = 0
        while True:
            chunk_limit = min(1 << 20, eff_part_size - part_read) if use_mp else (1 << 20)
            chunk = fh.read(chunk_limit)
            if not chunk:
                break
            sha_h.update(chunk)
            md5_h.update(chunk)
            total_read += len(chunk)
            if use_mp and part_h is not None:
                part_h.update(chunk)
                part_read += len(chunk)
                if part_read == eff_part_size:
                    part_md5s.append(part_h.digest())
                    part_h = hashlib.md5(usedforsecurity=False)
                    part_read = 0
        if total_read != expected_size:
            raise RuntimeError(
                f"Local file size changed during single-pass hashing of {path}: "
                f"stat={expected_size}, read={total_read}"
            )
        full_md5 = md5_h.hexdigest()
        if use_mp and part_h is not None:
            if part_read > 0 or not part_md5s:
                part_md5s.append(part_h.digest())
            combined = hashlib.md5(b"".join(part_md5s), usedforsecurity=False).hexdigest()
            etag = f"{combined}-{len(part_md5s)}"
            out_part_size: int | None = eff_part_size
            out_part_md5s: tuple[bytes, ...] = tuple(part_md5s)
        else:
            etag = full_md5
            out_part_size = None
            out_part_md5s = ()
        return _FileDigest(
            size=expected_size,
            sha256=sha_h.hexdigest(),
            md5=full_md5,
            etag=etag,
            part_size=out_part_size,
            part_md5s=out_part_md5s,
            dev=st.st_dev,
            ino=st.st_ino,
            mtime_ns=st.st_mtime_ns,
            ctime_ns=st.st_ctime_ns,
        )


def _digest_matches_open_file(
    pre: _FileDigest | None,
    st: os.stat_result,
    *,
    size: int,
    digest: str,
    use_multipart: bool,
    part_size: int,
) -> bool:
    """True only when a precomputed single-pass digest matches the open file's exact stat identity and mode."""
    return (
        pre is not None
        and pre.size == size
        and pre.sha256 == digest
        and pre.dev == st.st_dev
        and pre.ino == st.st_ino
        and pre.mtime_ns == st.st_mtime_ns
        and pre.ctime_ns == st.st_ctime_ns
        and (pre.part_size is not None) == use_multipart
        and (not use_multipart or pre.part_size == part_size)
    )


def _verified_upload_etag(fh: BinaryIO, size: int, digest: str) -> str:
    """Check the opened file against the audit and compute its single-PUT ETag in one pass."""
    proof = sha256()
    etag = hashlib.md5(usedforsecurity=False)
    for chunk in iter(lambda: fh.read(1 << 20), b""):
        proof.update(chunk)
        etag.update(chunk)
    if fh.tell() != size or proof.hexdigest() != digest:
        raise RuntimeError(f"Local release file changed after verification: {fh.name}")
    fh.seek(0)
    return etag.hexdigest()


def _verified_multipart_etags(
    fh: BinaryIO, size: int, digest: str, part_size: int
) -> tuple[str, list[bytes]]:
    """Verify opened file against audit and compute deterministic S3/R2 multipart ETag."""
    if part_size <= 0:
        raise ValueError("part_size must be positive")
    proof = sha256()
    part_md5s: list[bytes] = []
    part_hash = hashlib.md5(usedforsecurity=False)
    part_read = 0
    for chunk in iter(lambda: fh.read(min(1 << 20, part_size - part_read)), b""):
        proof.update(chunk)
        part_hash.update(chunk)
        part_read += len(chunk)
        if part_read == part_size:
            part_md5s.append(part_hash.digest())
            part_hash = hashlib.md5(usedforsecurity=False)
            part_read = 0
    if part_read > 0 or not part_md5s:
        part_md5s.append(part_hash.digest())
    if fh.tell() != size or proof.hexdigest() != digest:
        raise RuntimeError(f"Local release file changed after verification: {fh.name}")
    fh.seek(0)
    combined = hashlib.md5(b"".join(part_md5s), usedforsecurity=False).hexdigest()
    return f"{combined}-{len(part_md5s)}", part_md5s


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _slugify_release(release_id: str, lock_sha256: str) -> str:
    """Derive a clean, URL-safe, content-addressed release directory slug."""
    # e.g. 'urn:spicyentities:release:seed-v29:0d7b3f5e8e91' -> 'seed-v29-2e74f2548a40'
    parts = [p for p in release_id.split(":") if p]
    revision = next((p for p in parts if p.startswith("seed-")), parts[-1] if parts else "release")
    safe_rev = re.sub(r"[^a-zA-Z0-9._-]+", "-", revision).strip("-") or "release"
    return f"{safe_rev}-{lock_sha256[:12]}"


def validate_r2_prefix(prefix: str) -> str:
    """Enforce that R2 uploads stay strictly inside `spicyentities/` (never bucket root or `generations/`)."""
    if not isinstance(prefix, str):
        raise ValueError("R2 prefix must be a string")
    raw = prefix.strip()
    if not raw or raw in ("/", "."):
        raise ValueError("Refusing empty or root R2 prefix; prefix must be 'spicyentities' or 'spicyentities/...'")
    cleaned = raw.strip("/")
    segments = [seg for seg in cleaned.split("/") if seg]
    if not segments or ".." in segments or "." in segments:
        raise ValueError(f"Invalid R2 prefix {prefix!r}: path traversal or empty segments refused")
    if segments[0] != "spicyentities":
        raise ValueError(
            f"Refusing R2 prefix {prefix!r}: public SpicyEntities uploads MUST stay under 'spicyentities/' "
            "so sibling bucket prefixes (e.g. spicy-regs 'generations/') are never modified"
        )
    return "/".join(segments)


def resolve_catalog_data_dir(catalog_dir: Path, data_dir: Path | None = None) -> Path:
    """Locate the companion data directory holding `tables/` for a compiled SpicyEntities catalog."""
    if data_dir is not None:
        resolved = Path(data_dir).resolve(strict=True)
        if not (resolved / "tables").is_dir() and not (resolved / "data").is_dir():
            raise ValueError(f"Data directory {resolved} does not contain a tables/ or data/ folder")
        return resolved

    cat_raw = Path(catalog_dir)
    cat_resolved = cat_raw.resolve(strict=True)
    candidates = [
        cat_resolved.parent / "data",  # .spicyentities-cat.generations/current/{catalog,data}
        cat_raw.with_name(cat_raw.name + "-data"),  # spicyentities-cat -> spicyentities-cat-data
        cat_resolved.with_name(cat_resolved.name + "-data"),
        cat_resolved,  # single-directory synthetic catalog with tables/ or data/ inside catalog_dir
    ]
    for cand in candidates:
        if (cand / "tables").is_dir() or (cand / "data").is_dir():
            return cand.resolve(strict=True)
    raise ValueError(
        f"Could not locate companion tables directory for catalog {catalog_dir}; pass --data-dir explicitly"
    )


def _locate_source_parquet(data_dir: Path, spec: PublicTableSpec) -> Path:
    """Locate a source Parquet file in either DDK (`tables/<layer>/<kebab>.parquet`) or flat (`data/<snake>.parquet`) layout."""
    candidates = [
        data_dir / "tables" / spec.layer / spec.source_filename,
        data_dir / "tables" / spec.layer / spec.output_filename,
        data_dir / "data" / spec.output_filename,
        data_dir / "data" / spec.source_filename,
        data_dir / spec.output_filename,
        data_dir / spec.source_filename,
    ]
    for path in candidates:
        if path.is_file():
            return path
    raise FileNotFoundError(
        f"Compiled catalog table {spec.name!r} not found under {data_dir} "
        f"(checked tables/{spec.layer}/{spec.source_filename} and data/{spec.output_filename})"
    )


@dataclass(frozen=True, slots=True)
class VerifiedCatalog:
    """Metadata and verified source file map extracted from a compiled SpicyEntities catalog."""

    catalog_dir: Path
    data_dir: Path
    release_id: str
    lock_sha256: str
    table_paths: Mapping[str, Path]


def verify_compiled_catalog(
    catalog_dir: Path,
    *,
    data_dir: Path | None = None,
    expected_lock_sha256: str | None = None,
) -> VerifiedCatalog:
    """Verify `catalog.lock.json`, `releaseId`, `lockSha256`, and all pinned file SHA-256 digests."""
    cat = Path(catalog_dir).resolve(strict=True)
    data = resolve_catalog_data_dir(catalog_dir, data_dir)

    lock_path = cat / "catalog.lock.json"
    if not lock_path.is_file():
        raise FileNotFoundError(f"Missing catalog.lock.json in {cat}")
    lock_bytes = lock_path.read_bytes()
    lock_sha256 = sha256(lock_bytes).hexdigest()
    if expected_lock_sha256 is not None and lock_sha256 != expected_lock_sha256:
        raise ValueError(f"catalog.lock.json SHA-256 {lock_sha256} != expected {expected_lock_sha256}")

    lock_doc = json.loads(lock_bytes)
    hashed_files: dict[Path, str] = {}

    def _hash_once(p: Path) -> str:
        rp = p.resolve()
        digest = hashed_files.get(rp)
        if digest is None:
            digest = _sha256_file(rp)
            hashed_files[rp] = digest
        return digest

    # 1. Verify every output-set artifact pinned by catalog.lock.json (catalog.ddk.json, recipes, etc.)
    output_set = (lock_doc.get("extensions") or {}).get("urn:ddk:catalog:output-set") or []
    for entry in output_set:
        rel_path = entry.get("path")
        expected_sha = entry.get("sha256")
        if not rel_path or not expected_sha:
            continue
        target = cat / rel_path
        if not target.is_file():
            raise ValueError(f"Pinned catalog output missing: {rel_path}")
        actual_sha = _hash_once(target)
        if actual_sha != expected_sha:
            raise ValueError(f"Pinned catalog output {rel_path} SHA-256 {actual_sha} != {expected_sha}")

    # 2. Verify any file:// or local file digests recorded in catalog.lock.json["files"]
    lock_file_digests: dict[str, str] = {}
    for entry in lock_doc.get("files") or ():
        raw_path = entry.get("path")
        expected_sha = entry.get("sha256")
        if not raw_path or not expected_sha:
            continue
        if raw_path.startswith("file://"):
            parsed = urllib.parse.urlsplit(raw_path)
            local = Path(urllib.parse.unquote(parsed.path))
            if local.is_file():
                actual_sha = _hash_once(local)
                if actual_sha != expected_sha:
                    raise ValueError(f"Pinned file {local} SHA-256 {actual_sha} != {expected_sha}")
                lock_file_digests[str(local.resolve())] = expected_sha
        elif raw_path.endswith(".parquet"):
            for base in (cat, data):
                cand = base / raw_path
                if cand.is_file():
                    actual_sha = _hash_once(cand)
                    if actual_sha != expected_sha:
                        raise ValueError(f"Pinned parquet {raw_path} SHA-256 {actual_sha} != {expected_sha}")
                    lock_file_digests[str(cand.resolve())] = expected_sha
                    break

    # 3. Extract releaseId and dataset Parquet SHA-256 pins from release-summary.json & catalog.ddk.json
    release_id: str | None = lock_doc.get("releaseId")
    dataset_digests: dict[str, str] = {}

    summary_path = data / "release-summary.json"
    if summary_path.is_file():
        summary = json.loads(summary_path.read_bytes())
        if summary.get("lockSha256") and summary["lockSha256"] != lock_sha256:
            raise ValueError(
                f"release-summary.json lockSha256 {summary['lockSha256']} != catalog.lock.json {lock_sha256}"
            )
        release_id = release_id or summary.get("releaseId")

    ddk_path = cat / "catalog.ddk.json"
    if ddk_path.is_file():
        ddk_doc = json.loads(ddk_path.read_bytes())
        if not release_id and ddk_doc.get("releases"):
            release_id = ddk_doc["releases"][0].get("id")
        for ver in ddk_doc.get("versions") or ():
            dataset = ver.get("dataset")
            ref_val = (ver.get("reference") or {}).get("value") or {}
            ver_sha = ref_val.get("sha256")
            if dataset and ver_sha:
                dataset_digests[dataset] = ver_sha

    if not release_id:
        raise ValueError(f"Could not determine releaseId from {lock_path}, release-summary.json, or catalog.ddk.json")

    # 4. Resolve and digest-verify every public source Parquet table (fail closed if unpinned)
    table_paths: dict[str, Path] = {}
    for spec in publication_tables(release_id):
        src_path = _locate_source_parquet(data, spec)
        expected_sha = dataset_digests.get(spec.dataset_key) or lock_file_digests.get(str(src_path.resolve()))
        if expected_sha is None:
            raise ValueError(
                f"Source table {spec.name} ({spec.dataset_key}, {src_path}) has no pinned SHA-256 digest in "
                "catalog.ddk.json or catalog.lock.json"
            )
        actual_sha = _hash_once(src_path)
        if actual_sha != expected_sha:
            raise ValueError(
                f"Source table {spec.name} ({src_path}) SHA-256 {actual_sha} != pinned {expected_sha}"
            )
        table_paths[spec.name] = src_path

    return VerifiedCatalog(
        catalog_dir=cat,
        data_dir=data,
        release_id=release_id,
        lock_sha256=lock_sha256,
        table_paths=table_paths,
    )


def _active_sort_keys(table: pa.Table, desired: Sequence[str]) -> tuple[str, ...]:
    """Select the subset of `desired` sort columns present in `table` (fallback to entity_id if present)."""
    cols = set(table.column_names)
    keys = tuple(c for c in desired if c in cols)
    if keys:
        return keys
    for fallback in ("entity_id", "person_id", "org_id", "subject_entity_id"):
        if fallback in cols:
            return (fallback,)
    return (table.column_names[0],) if table.column_names else ()


@dataclass(frozen=True, slots=True)
class _ParquetWriteResult:
    """Metadata and hash-on-write digest returned after writing a bounded Parquet file."""

    path: Path
    sha256: str
    bytes: int
    rows: int
    num_row_groups: int
    max_row_group_rows: int
    max_row_group_uncompressed_bytes: int


def _is_dictionary_excluded(column_name: str) -> bool:
    if column_name in _LOW_CARDINALITY_ID_EXCEPTIONS:
        return False
    if column_name in PARQUET_NO_DICTIONARY_COLUMNS:
        return True
    return column_name.endswith(_NO_DICTIONARY_SUFFIXES)


def _select_dictionary_columns(
    table: pa.Table,
    *,
    max_distinct: int = PARQUET_DICTIONARY_MAX_DISTINCT,
    max_ratio: float = PARQUET_DICTIONARY_MAX_RATIO,
    max_unique_bytes: int = PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
) -> list[str]:
    """Return Parquet leaf column paths eligible for low-cardinality dictionary encoding.

    Excludes unique IDs, names, locators, and text blobs, skips booleans/nulls, and
    only enables dictionary encoding when distinct non-null values stay within
    `min(max_distinct, int(max_ratio * non_null))` and `max_unique_bytes` (< 64 KiB).
    For nested `list<primitive>` columns, emits `<name>.list.element` matching PyArrow's
    compliant Parquet leaf column path.
    """
    if table.num_rows == 0:
        return []
    selected: list[str] = []
    for field in table.schema:
        if _is_dictionary_excluded(field.name):
            continue
        ftype = field.type
        if pa.types.is_boolean(ftype) or pa.types.is_null(ftype):
            continue
        col = table[field.name]
        if pa.types.is_list(ftype) or pa.types.is_large_list(ftype):
            val_type = ftype.value_type
            if not (
                pa.types.is_string(val_type)
                or pa.types.is_large_string(val_type)
                or pa.types.is_integer(val_type)
            ):
                continue
            vals = pc.list_flatten(col)
            parquet_path = f"{field.name}.list.element"
        elif pa.types.is_nested(ftype):
            continue
        else:
            vals = pc.dictionary_decode(col) if pa.types.is_dictionary(ftype) else col
            parquet_path = field.name
        non_null = len(vals) - vals.null_count
        if non_null == 0:
            continue
        cap = min(max_distinct, int(max_ratio * non_null))
        if cap < 1:
            continue
        uniq = pc.unique(pc.drop_null(vals))
        n_distinct = len(uniq)
        if 1 <= n_distinct <= cap and uniq.nbytes <= max_unique_bytes:
            selected.append(parquet_path)
    return selected


def _write_bounded_parquet(
    table: pa.Table,
    staged: Path,
    *,
    compression: str,
    compression_level: int,
    max_row_group_rows: int,
    max_row_group_bytes: int,
    write_page_index: bool = PARQUET_WRITE_PAGE_INDEX,
    write_statistics: bool = PARQUET_WRITE_STATISTICS,
) -> tuple[str, int]:
    """Write `table` to `staged` with selective dictionary, page index, bounded RGs, and hash-on-write."""
    if max_row_group_rows < 1:
        raise ValueError("max_row_group_rows must be >= 1")
    if max_row_group_bytes < 1:
        raise ValueError("max_row_group_bytes must be >= 1")

    staged.parent.mkdir(parents=True, exist_ok=True)
    dict_cols = _select_dictionary_columns(table)
    # Use a 5% headroom margin on Arrow buffer nbytes so Parquet uncompressed row-group size stays <= ceiling.
    target_arrow_bytes = max(1, int(max_row_group_bytes * 0.95)) if max_row_group_bytes >= 1024 else max_row_group_bytes

    try:
        with staged.open("wb") as raw_fh:
            sink = _HashingFileSink(raw_fh)
            with pq.ParquetWriter(
                sink,
                table.schema,
                compression=compression,
                compression_level=compression_level,
                use_dictionary=dict_cols,
                dictionary_pagesize_limit=PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
                write_statistics=write_statistics,
                write_page_index=write_page_index,
            ) as writer:
                n = table.num_rows
                if n == 0:
                    writer.write_table(table)
                else:
                    offset = 0
                    while offset < n:
                        take = min(max_row_group_rows, n - offset)
                        chunk = table.slice(offset, take)
                        while take > 1 and chunk.nbytes > target_arrow_bytes:
                            est = max(1, int(take * (target_arrow_bytes / chunk.nbytes) * 0.9))
                            take = min(take // 2, est) if est >= take else est
                            chunk = table.slice(offset, take)
                        writer.write_table(chunk, row_group_size=take)
                        offset += take
    except BaseException:
        try:
            staged.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return sink.hexdigest, sink.bytes_written


def _write_optimized_parquet_with_meta(
    table: pa.Table,
    dest: Path,
    sort_keys: Sequence[str],
    *,
    max_row_group_rows: int = PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = PARQUET_ROW_GROUP_MAX_BYTES,
) -> tuple[tuple[str, ...], _ParquetWriteResult]:
    """Sort `table` on `sort_keys` and write bounded ZSTD-6 Parquet with selective dict, page index, and hash-on-write."""
    actual_keys = _active_sort_keys(table, sort_keys)
    if table.num_rows > 1 and actual_keys:
        table = table.sort_by([(col, "ascending", "at_end") for col in actual_keys])
    dest.parent.mkdir(parents=True, exist_ok=True)
    staged = dest.with_name(dest.name + ".tmp")
    digest, file_bytes = _write_bounded_parquet(
        table,
        staged,
        compression=PARQUET_COMPRESSION,
        compression_level=PARQUET_COMPRESSION_LEVEL,
        max_row_group_rows=max_row_group_rows,
        max_row_group_bytes=max_row_group_bytes,
        write_page_index=PARQUET_WRITE_PAGE_INDEX,
        write_statistics=PARQUET_WRITE_STATISTICS,
    )
    os.replace(staged, dest)
    meta = pq.ParquetFile(dest).metadata
    num_rgs = meta.num_row_groups
    max_rg_rows = max((meta.row_group(i).num_rows for i in range(num_rgs)), default=0)
    max_rg_uncompressed = max((meta.row_group(i).total_byte_size for i in range(num_rgs)), default=0)
    return (
        actual_keys,
        _ParquetWriteResult(
            path=dest,
            sha256=digest,
            bytes=file_bytes,
            rows=meta.num_rows,
            num_row_groups=num_rgs,
            max_row_group_rows=max_rg_rows,
            max_row_group_uncompressed_bytes=max_rg_uncompressed,
        ),
    )


def _write_optimized_parquet(
    table: pa.Table,
    dest: Path,
    sort_keys: Sequence[str],
    *,
    max_row_group_rows: int = PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = PARQUET_ROW_GROUP_MAX_BYTES,
) -> tuple[tuple[str, ...], int]:
    """Sort `table` on `sort_keys` and write ZSTD-6 selective-dict+page-index Parquet with bounded row groups."""
    actual_keys, written = _write_optimized_parquet_with_meta(
        table,
        dest,
        sort_keys,
        max_row_group_rows=max_row_group_rows,
        max_row_group_bytes=max_row_group_bytes,
    )
    return actual_keys, written.num_row_groups


def _constant_string_array(value: str, n: int) -> pa.Array:
    if n == 0:
        return pa.array([], type=pa.string())
    return pa.repeat(pa.scalar(value, type=pa.string()), n)


def _constant_singleton_list_array(value: str, n: int) -> pa.Array:
    if n == 0:
        return pa.array([], type=pa.list_(pa.string()))
    offsets = pa.array(range(n + 1), type=pa.int32())
    values = _constant_string_array(value, n)
    return pa.ListArray.from_arrays(offsets, values, type=pa.list_(pa.string()))


def _empty_list_array(n: int) -> pa.Array:
    if n == 0:
        return pa.array([], type=pa.list_(pa.string()))
    offsets = pa.repeat(pa.scalar(0, type=pa.int32()), n + 1)
    values = pa.array([], type=pa.string())
    return pa.ListArray.from_arrays(offsets, values, type=pa.list_(pa.string()))


def _scalar_to_singleton_list(col: pa.ChunkedArray | pa.Array | None, n: int) -> pa.Array:
    """Project a scalar string column to `[val]` when non-blank and <= 1000 chars, else `[]`."""
    if col is None or n == 0:
        return _empty_list_array(n)
    s = _as_string_col(col)
    if isinstance(s, pa.ChunkedArray):
        s = s.combine_chunks()
    trimmed_len = pc.utf8_length(pc.utf8_trim_whitespace(s))
    raw_len = pc.utf8_length(s)
    keep = pc.fill_null(
        pc.and_kleene(
            pc.is_valid(s),
            pc.and_kleene(pc.greater(trimmed_len, 0), pc.less_equal(raw_len, SEARCH_MAX_KEY_CHARS)),
        ),
        False,
    )
    values = pc.filter(s, keep)
    cum = pc.cumulative_sum(keep.cast(pa.int32()))
    offsets = pa.concat_arrays([pa.array([0], type=pa.int32()), cum])
    return pa.ListArray.from_arrays(offsets, values, type=pa.list_(pa.string()))


def _assert_publishable_input(table: pa.Table, label: str, *, require_column: bool = False) -> None:
    """Fail closed if any input table passed to the search pack contains non-publishable rows."""
    if table.num_rows == 0:
        return
    if "audience" not in table.column_names:
        if require_column:
            raise PrivacyAuditError(
                f"search_entities builder refused {label}: required 'audience' column is missing"
            )
        return
    bad = pc.or_kleene(pc.is_null(table["audience"]), pc.not_equal(table["audience"], "publishable"))
    if pc.any(bad).as_py():
        raise PrivacyAuditError(
            f"search_entities builder refused {label}: contains row(s) with audience != 'publishable'"
        )


def _assert_valid_spine_ids(ids: pa.Array, label: str) -> None:
    """Verify spine entity IDs are non-null, non-blank, <= 1000 chars, and unique."""
    n = len(ids)
    if n == 0:
        return
    if ids.null_count > 0:
        raise PrivacyAuditError(f"search_entities builder refused {label}: NULL entity ID present")
    trimmed_len = pc.utf8_length(pc.utf8_trim_whitespace(ids))
    raw_len = pc.utf8_length(ids)
    bad = pc.or_kleene(pc.less(trimmed_len, 1), pc.greater(raw_len, SEARCH_MAX_KEY_CHARS))
    if pc.any(bad).as_py():
        raise PrivacyAuditError(
            f"search_entities builder refused {label}: blank or over-{SEARCH_MAX_KEY_CHARS}-char entity ID present"
        )
    if len(pc.unique(ids)) != n:
        raise PrivacyAuditError(f"search_entities builder refused {label}: duplicate entity ID present")


def _empty_search_entities_table() -> pa.Table:
    return pa.table(
        {field.name: pa.array([], type=field.type) for field in SEARCH_ENTITIES_SCHEMA},
        schema=SEARCH_ENTITIES_SCHEMA,
    )


def _optional_string_list(table: pa.Table, col: str) -> list[str | None]:
    if col not in table.column_names or table.num_rows == 0:
        return [None] * table.num_rows
    return _as_string_col(table[col]).to_pylist()


def _clean_list_token(raw: str | None) -> str | None:
    if raw is None:
        return None
    val = str(raw).strip()
    if not val or len(val) > SEARCH_MAX_KEY_CHARS:
        return None
    return val


def _dedup_bounded_tokens(tokens: Sequence[str | None]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in tokens:
        tok = _clean_list_token(raw)
        if tok is not None and tok not in seen:
            seen.add(tok)
            out.append(tok)
            if len(out) >= SEARCH_MAX_LIST_ELEMENTS:
                break
    return out


def _clean_text_part(raw: Any) -> str | None:
    if raw is None:
        return None
    val = str(raw).strip()
    return val if val else None


def _parse_int64_or_none(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    s = str(raw).strip()
    if not s:
        return None
    try:
        return int(s)
    except ValueError:
        return None


def _make_search_part(cols: Mapping[str, Any], n: int) -> pa.Table:
    """Build a schema-aligned table chunk filling any omitted nullable ODCS columns with typed NULLs."""
    full: dict[str, Any] = {}
    for field in SEARCH_ENTITIES_SCHEMA:
        if field.name in cols:
            full[field.name] = cols[field.name]
        elif field.nullable:
            full[field.name] = pa.nulls(n, type=field.type)
        elif pa.types.is_list(field.type):
            full[field.name] = _empty_list_array(n)
        else:
            raise ValueError(f"Missing required non-null search_entities column {field.name!r}")
    return pa.table(full, schema=SEARCH_ENTITIES_SCHEMA)


def build_search_entities_table(
    organizations: pa.Table,
    entity_labels: pa.Table,
    people: pa.Table,
    entity_identifiers: pa.Table | None = None,
    entity_redirects: pa.Table | None = None,
) -> tuple[pa.Table, dict[str, Any]]:
    """Build the unified, deterministically sorted 5-source `search_entities` table.

    Covers publishable `organizations`, `people`, `entity_labels`, `entity_identifiers`, and
    `entity_redirects` using plural `VARCHAR[]` facet columns (`entity_kinds`, `org_kinds`,
    `states`, `identifier_schemes`) to eliminate scalar-vs-list collisions in DDK policy,
    enriches `organizations` and `people` `identifiers` / `identifier_schemes` from
    `entity_identifiers`, enforces strict `audience == 'publishable'` privacy invariants,
    uses `@` encoding for `entity_labels` and `entity_identifiers` (`keyEncoding='at'`) and
    raw keys for `organizations`, `people`, and `entity_redirects`, and deterministically
    deduplicates NULL-tenure collisions while recording exact stats.
    """
    _assert_publishable_input(organizations, "organizations", require_column=True)
    _assert_publishable_input(entity_labels, "entity_labels", require_column=False)
    _assert_publishable_input(people, "people", require_column=True)
    if entity_identifiers is not None:
        _assert_publishable_input(entity_identifiers, "entity_identifiers", require_column=False)
    if entity_redirects is not None:
        _assert_publishable_input(entity_redirects, "entity_redirects", require_column=False)

    n_orgs = organizations.num_rows
    org_id = _as_string_col(organizations["org_id"]).combine_chunks() if n_orgs else pa.array([], type=pa.string())
    _assert_valid_spine_ids(org_id, "organizations")
    org_name = (
        _as_string_col(organizations["canonical_name"]).combine_chunks()
        if n_orgs
        else pa.array([], type=pa.string())
    )

    n_people = people.num_rows
    person_id = _as_string_col(people["person_id"]).combine_chunks() if n_people else pa.array([], type=pa.string())
    _assert_valid_spine_ids(person_id, "people")
    person_name = (
        _as_string_col(people["canonical_name"]).combine_chunks()
        if n_people
        else pa.array([], type=pa.string())
    )

    pub_orgs_arr = pc.unique(org_id) if n_orgs else pa.array([], type=pa.string())
    pub_people_arr = pc.unique(person_id) if n_people else pa.array([], type=pa.string())
    pub_entities_arr = (
        pc.unique(pa.chunked_array([org_id, person_id]))
        if (n_orgs + n_people) > 0
        else pa.array([], type=pa.string())
    )

    dropped_invalid = 0
    dropped_overlong = 0
    deduped_rows = 0

    # Pre-scan entity_identifiers once (fail-closed privacy check + per-entity enrichment + identifier docs)
    idents_by_entity: dict[str, list[tuple[str, str]]] = {}
    if entity_identifiers is None or entity_identifiers.num_rows == 0:
        identifiers_part = _empty_search_entities_table()
    else:
        n_id_in = entity_identifiers.num_rows
        id_cols = set(entity_identifiers.column_names)
        if "person_id" in id_cols and entity_identifiers["person_id"].null_count < n_id_in:
            pid_c = _as_string_col(entity_identifiers["person_id"]).combine_chunks()
            bad_p = pc.and_kleene(pc.is_valid(pid_c), pc.invert(pc.is_in(pid_c, value_set=pub_people_arr)))
            if pc.any(bad_p).as_py():
                bad_ids = sorted(pc.unique(pc.filter(pid_c, bad_p)).to_pylist())[:5]
                raise PrivacyAuditError(
                    f"search_entities builder refused entity_identifiers referencing non-publishable person_id(s): {bad_ids}"
                )
        if "org_id" in id_cols and entity_identifiers["org_id"].null_count < n_id_in:
            oid_c = _as_string_col(entity_identifiers["org_id"]).combine_chunks()
            bad_o = pc.and_kleene(pc.is_valid(oid_c), pc.invert(pc.is_in(oid_c, value_set=pub_orgs_arr)))
            if pc.any(bad_o).as_py():
                bad_ids = sorted(pc.unique(pc.filter(oid_c, bad_o)).to_pylist())[:5]
                raise PrivacyAuditError(
                    f"search_entities builder refused entity_identifiers referencing non-publishable org_id(s): {bad_ids}"
                )

        ek_list = _optional_string_list(entity_identifiers, "entity_kind")
        sys_list = _optional_string_list(entity_identifiers, "source_system")
        val_list = _optional_string_list(entity_identifiers, "source_identifier")
        pid_list = _optional_string_list(entity_identifiers, "person_id")
        oid_list = _optional_string_list(entity_identifiers, "org_id")
        pub_entity_set = set(pub_entities_arr.to_pylist())

        id_mk: list[str] = []
        id_title: list[str] = []
        id_summary: list[str] = []
        id_body: list[str] = []
        id_schemes: list[list[str]] = []
        id_ident_lists: list[list[str]] = []
        id_eid: list[str] = []
        id_oid: list[str | None] = []
        id_pid: list[str | None] = []
        id_ek: list[str] = []
        id_ss: list[str] = []
        id_sv: list[str] = []

        for ek, ss, sv, pid, oid in zip(ek_list, sys_list, val_list, pid_list, oid_list, strict=True):
            holder = pid if (ek == "person" or (pid and not oid)) else oid
            if holder is None or holder not in pub_entity_set:
                raise PrivacyAuditError(
                    f"search_entities builder refused entity_identifiers referencing non-publishable holder: {holder!r}"
                )
            if ek is None or ss is None or sv is None or not ek.strip() or not ss.strip() or not sv.strip():
                dropped_invalid += 1
                continue
            if "@" in ek or "@" in ss or "@" in sv:
                dropped_invalid += 1
                continue
            idents_by_entity.setdefault(holder, []).append((ss, sv))
            mk_val = f"{ek}@{ss}@{sv}"
            if not (1 <= len(mk_val) <= SEARCH_MAX_KEY_CHARS):
                dropped_overlong += 1
                continue
            scheme_val = f"{ss}:{sv}"
            id_mk.append(mk_val)
            id_title.append(scheme_val)
            id_summary.append(f"{ss} identifier {sv} ({ek})")
            id_body.append(f"{scheme_val} {sv} {ek} {holder}")
            id_schemes.append(_dedup_bounded_tokens([ss]))
            id_ident_lists.append(_dedup_bounded_tokens([holder, scheme_val, sv]))
            id_eid.append(holder)
            id_oid.append(oid)
            id_pid.append(pid)
            id_ek.append(ek)
            id_ss.append(ss)
            id_sv.append(sv)

        n_id_kept = len(id_mk)
        if n_id_kept == 0:
            identifiers_part = _empty_search_entities_table()
        else:
            identifiers_part = _make_search_part(
                {
                    "source_id": _constant_string_array("entity_identifiers", n_id_kept),
                    "member_key": pa.array(id_mk, type=pa.string()),
                    "title": pa.array(id_title, type=pa.string()),
                    "summary": pa.array(id_summary, type=pa.string()),
                    "body": pa.array(id_body, type=pa.string()),
                    "entity_kinds": _constant_singleton_list_array("identifier", n_id_kept),
                    "org_kinds": _empty_list_array(n_id_kept),
                    "states": _empty_list_array(n_id_kept),
                    "identifier_schemes": pa.array(id_schemes, type=pa.list_(pa.string())),
                    "identifiers": pa.array(id_ident_lists, type=pa.list_(pa.string())),
                    "entity_id": pa.array(id_eid, type=pa.string()),
                    "org_id": pa.array(id_oid, type=pa.string()),
                    "person_id": pa.array(id_pid, type=pa.string()),
                    "entity_kind": pa.array(id_ek, type=pa.string()),
                    "source_system": pa.array(id_ss, type=pa.string()),
                    "source_identifier": pa.array(id_sv, type=pa.string()),
                },
                n_id_kept,
            )

    # 1. organizations
    if n_orgs == 0:
        orgs_part = _empty_search_entities_table()
    else:
        org_ids_py = org_id.to_pylist()
        org_names_py = org_name.to_pylist()
        org_kinds_py = _optional_string_list(organizations, "org_kind")
        org_states_py = _optional_string_list(organizations, "state")
        org_countries_py = _optional_string_list(organizations, "country")
        org_statuses_py = _optional_string_list(organizations, "status")

        org_summaries: list[str | None] = []
        org_bodies: list[str | None] = []
        org_schemes_col: list[list[str]] = []
        org_idents_col: list[list[str]] = []

        for oid, cname, okind, st, ctry, stat in zip(
            org_ids_py, org_names_py, org_kinds_py, org_states_py, org_countries_py, org_statuses_py, strict=True
        ):
            c_clean = _clean_text_part(cname)
            ok_clean = _clean_text_part(okind)
            st_clean = _clean_text_part(st)
            ctry_clean = _clean_text_part(ctry)
            stat_clean = _clean_text_part(stat)
            meta_parts = [p for p in (ok_clean, st_clean) if p]
            if c_clean and meta_parts:
                org_summaries.append(f"{c_clean} ({', '.join(meta_parts)})")
            elif c_clean:
                org_summaries.append(c_clean)
            elif meta_parts:
                org_summaries.append(", ".join(meta_parts))
            else:
                org_summaries.append(None)
            body_parts = [p for p in (c_clean, ok_clean, st_clean, ctry_clean, stat_clean) if p]
            org_bodies.append(" ".join(body_parts) if body_parts else None)

            linked_pairs = idents_by_entity.get(oid)
            if linked_pairs:
                schemes = sorted({s for s, _ in linked_pairs if _clean_list_token(s)})
                toks: list[str | None] = [oid]
                for ss, sv in sorted(linked_pairs):
                    toks.append(f"{ss}:{sv}")
                    toks.append(sv)
                org_schemes_col.append(_dedup_bounded_tokens(schemes))
                org_idents_col.append(_dedup_bounded_tokens(toks))
            else:
                org_schemes_col.append([])
                org_idents_col.append(_dedup_bounded_tokens([oid]))

        orgs_part = _make_search_part(
            {
                "source_id": _constant_string_array("organizations", n_orgs),
                "member_key": org_id,
                "title": org_name,
                "summary": pa.array(org_summaries, type=pa.string()),
                "body": pa.array(org_bodies, type=pa.string()),
                "entity_kinds": _constant_singleton_list_array("organization", n_orgs),
                "org_kinds": _scalar_to_singleton_list(
                    organizations["org_kind"] if "org_kind" in organizations.column_names else None,
                    n_orgs,
                ),
                "states": _scalar_to_singleton_list(
                    organizations["state"] if "state" in organizations.column_names else None,
                    n_orgs,
                ),
                "identifier_schemes": pa.array(org_schemes_col, type=pa.list_(pa.string())),
                "identifiers": pa.array(org_idents_col, type=pa.list_(pa.string())),
                "entity_id": org_id,
                "org_id": org_id,
                "canonical_name": org_name,
                "org_kind": _as_string_col(organizations["org_kind"]).combine_chunks()
                if "org_kind" in organizations.column_names
                else pa.nulls(n_orgs, type=pa.string()),
                "state": _as_string_col(organizations["state"]).combine_chunks()
                if "state" in organizations.column_names
                else pa.nulls(n_orgs, type=pa.string()),
                "status": _as_string_col(organizations["status"]).combine_chunks()
                if "status" in organizations.column_names
                else pa.nulls(n_orgs, type=pa.string()),
            },
            n_orgs,
        )

    # 2. people
    if n_people == 0:
        people_part = _empty_search_entities_table()
    else:
        ppl_ids_py = person_id.to_pylist()
        ppl_names_py = person_name.to_pylist()
        ppl_norm_py = _optional_string_list(people, "normalized_name")
        ppl_roles_py = _optional_string_list(people, "primary_role")
        ppl_statuses_py = _optional_string_list(people, "status")

        ppl_summaries: list[str | None] = []
        ppl_bodies: list[str | None] = []
        ppl_schemes_col: list[list[str]] = []
        ppl_idents_col: list[list[str]] = []

        for pid, cname, nname, role, stat in zip(
            ppl_ids_py, ppl_names_py, ppl_norm_py, ppl_roles_py, ppl_statuses_py, strict=True
        ):
            c_clean = _clean_text_part(cname)
            n_clean = _clean_text_part(nname)
            r_clean = _clean_text_part(role)
            stat_clean = _clean_text_part(stat)
            if c_clean and r_clean:
                ppl_summaries.append(f"{c_clean} ({r_clean})")
            elif c_clean:
                ppl_summaries.append(c_clean)
            else:
                ppl_summaries.append(r_clean)
            body_parts: list[str] = []
            if c_clean:
                body_parts.append(c_clean)
            if n_clean and (not c_clean or n_clean.lower() != c_clean.lower()):
                body_parts.append(n_clean)
            if r_clean:
                body_parts.append(r_clean)
            if stat_clean:
                body_parts.append(stat_clean)
            ppl_bodies.append(" ".join(body_parts) if body_parts else None)

            linked_pairs = idents_by_entity.get(pid)
            if linked_pairs:
                schemes = sorted({s for s, _ in linked_pairs if _clean_list_token(s)})
                toks = [pid]
                for ss, sv in sorted(linked_pairs):
                    toks.append(f"{ss}:{sv}")
                    toks.append(sv)
                ppl_schemes_col.append(_dedup_bounded_tokens(schemes))
                ppl_idents_col.append(_dedup_bounded_tokens(toks))
            else:
                ppl_schemes_col.append([])
                ppl_idents_col.append(_dedup_bounded_tokens([pid]))

        people_part = _make_search_part(
            {
                "source_id": _constant_string_array("people", n_people),
                "member_key": person_id,
                "title": person_name,
                "summary": pa.array(ppl_summaries, type=pa.string()),
                "body": pa.array(ppl_bodies, type=pa.string()),
                "entity_kinds": _constant_singleton_list_array("person", n_people),
                "org_kinds": _scalar_to_singleton_list(
                    people["primary_role"] if "primary_role" in people.column_names else None,
                    n_people,
                ),
                "states": _empty_list_array(n_people),
                "identifier_schemes": pa.array(ppl_schemes_col, type=pa.list_(pa.string())),
                "identifiers": pa.array(ppl_idents_col, type=pa.list_(pa.string())),
                "entity_id": person_id,
                "person_id": person_id,
                "canonical_name": person_name,
                "primary_role": _as_string_col(people["primary_role"]).combine_chunks()
                if "primary_role" in people.column_names
                else pa.nulls(n_people, type=pa.string()),
                "status": _as_string_col(people["status"]).combine_chunks()
                if "status" in people.column_names
                else pa.nulls(n_people, type=pa.string()),
            },
            n_people,
        )

    # 3. entity_labels (strictly publishable entity_id references, '@' encoding, <= 1000 chars, deterministic dedup)
    n_labels_in = entity_labels.num_rows
    if n_labels_in == 0:
        labels_part = _empty_search_entities_table()
    else:
        raw_eid = _as_string_col(entity_labels["entity_id"]).combine_chunks()
        if raw_eid.null_count < n_labels_in:
            non_pub_lbl = pc.and_kleene(
                pc.is_valid(raw_eid),
                pc.invert(pc.is_in(raw_eid, value_set=pub_entities_arr)),
            )
            if pc.any(non_pub_lbl).as_py():
                bad_ids = sorted(pc.unique(pc.filter(raw_eid, non_pub_lbl)).to_pylist())[:5]
                raise PrivacyAuditError(
                    f"search_entities builder refused entity_labels referencing non-publishable entity_id(s): {bad_ids}"
                )

        raw_lkind = _as_string_col(entity_labels["label_kind"]).combine_chunks()
        raw_lbl = _as_string_col(entity_labels["label"]).combine_chunks()
        if "entity_kind" in entity_labels.column_names:
            raw_ekind = _as_string_col(entity_labels["entity_kind"]).combine_chunks()
        else:
            raw_ekind = pa.array(
                [
                    "person" if (e and e.startswith("person:")) else ("organization" if (e and e.startswith("org:")) else None)
                    for e in raw_eid.to_pylist()
                ],
                type=pa.string(),
            )
        if "tenure" in entity_labels.column_names:
            raw_tenure = entity_labels["tenure"].combine_chunks()
            tenure_is_null = pc.is_null(raw_tenure)
            tenure_s = pc.fill_null(_as_string_col(raw_tenure), "")
            if pa.types.is_integer(raw_tenure.type):
                tenure_int = raw_tenure.cast(pa.int64())
            else:
                tenure_int = pa.array([_parse_int64_or_none(v) for v in raw_tenure.to_pylist()], type=pa.int64())
        else:
            tenure_is_null = pa.repeat(pa.scalar(True, type=pa.bool_()), n_labels_in)
            tenure_s = _constant_string_array("", n_labels_in)
            tenure_int = pa.nulls(n_labels_in, type=pa.int64())

        eid_ok = pc.fill_null(
            pc.and_kleene(
                pc.is_valid(raw_eid),
                pc.and_kleene(
                    pc.greater(pc.utf8_length(pc.utf8_trim_whitespace(raw_eid)), 0),
                    pc.less_equal(pc.utf8_length(raw_eid), SEARCH_MAX_KEY_CHARS),
                ),
            ),
            False,
        )
        base_valid = pc.fill_null(
            pc.and_kleene(
                eid_ok,
                pc.and_kleene(
                    pc.and_kleene(
                        pc.is_valid(raw_lkind),
                        # P1-3 (P5 D6): `matching_alias` is kept for matching only, never displayed in public search_entities.
                        pc.invert(
                            pc.is_in(
                                pc.utf8_lower(pc.utf8_trim_whitespace(raw_lkind)),
                                value_set=pa.array(PUBLIC_EXCLUDED_LABEL_KINDS, type=pa.string()),
                            )
                        ),
                    ),
                    pc.is_valid(raw_lbl),
                ),
            ),
            False,
        )
        if "export_public" in entity_labels.column_names:
            base_valid = pc.fill_null(
                pc.and_kleene(base_valid, _to_fail_closed_bool_array(entity_labels["export_public"])),
                False,
            )
        valid_count = int(pc.sum(base_valid).as_py() or 0)
        lbl_dropped_invalid = n_labels_in - valid_count
        dropped_invalid += lbl_dropped_invalid

        if valid_count == 0:
            labels_part = _empty_search_entities_table()
        else:
            if lbl_dropped_invalid > 0:
                f_eid = pc.filter(raw_eid, base_valid)
                f_lkind = pc.filter(raw_lkind, base_valid)
                f_lbl = pc.filter(raw_lbl, base_valid)
                f_ekind = pc.filter(raw_ekind, base_valid)
                f_tnull = pc.filter(tenure_is_null, base_valid)
                f_tstr = pc.filter(tenure_s, base_valid)
                f_tint = pc.filter(tenure_int, base_valid)
            else:
                f_eid, f_lkind, f_lbl, f_ekind, f_tnull, f_tstr, f_tint = (
                    raw_eid,
                    raw_lkind,
                    raw_lbl,
                    raw_ekind,
                    tenure_is_null,
                    tenure_s,
                    tenure_int,
                )

            mk = pc.binary_join_element_wise(f_eid, f_lkind, f_lbl, f_tstr, "@")
            mk_len = pc.utf8_length(mk)
            len_ok = pc.fill_null(
                pc.and_kleene(pc.greater_equal(mk_len, 1), pc.less_equal(mk_len, SEARCH_MAX_KEY_CHARS)),
                False,
            )
            len_ok_count = int(pc.sum(len_ok).as_py() or 0)
            lbl_dropped_overlong = valid_count - len_ok_count
            dropped_overlong += lbl_dropped_overlong

            if len_ok_count == 0:
                labels_part = _empty_search_entities_table()
            else:
                work = pa.table(
                    {
                        "member_key": mk,
                        "entity_id": f_eid,
                        "label_kind": f_lkind,
                        "label": f_lbl,
                        "entity_kind": f_ekind,
                        "tenure_is_null": f_tnull,
                        "tenure_s": f_tstr,
                        "tenure_int": f_tint,
                    }
                )
                if lbl_dropped_overlong > 0:
                    work = work.filter(len_ok)

                # Deterministic sort before deduplicating so non-null tenure precedes NULL tenure
                # on any NULL-tenure collision and output order is byte-for-byte reproducible.
                if work.num_rows > 1:
                    work = work.sort_by(
                        [
                            ("member_key", "ascending", "at_end"),
                            ("entity_id", "ascending", "at_end"),
                            ("label_kind", "ascending", "at_end"),
                            ("label", "ascending", "at_end"),
                            ("tenure_is_null", "ascending", "at_end"),
                            ("tenure_s", "ascending", "at_end"),
                        ]
                    )
                    mk_sorted = work["member_key"].combine_chunks()
                    is_new = pc.not_equal(mk_sorted.slice(1), mk_sorted.slice(0, work.num_rows - 1))
                    keep_first = pa.concat_arrays([pa.array([True], type=pa.bool_()), is_new])
                    kept_count = int(pc.sum(keep_first).as_py() or 0)
                    lbl_deduped = work.num_rows - kept_count
                    deduped_rows += lbl_deduped
                    if lbl_deduped > 0:
                        work = work.filter(keep_first)

                n_lab = work.num_rows
                w_mk = work["member_key"].combine_chunks()
                w_eid = work["entity_id"].combine_chunks()
                w_lkind = work["label_kind"].combine_chunks()
                w_lbl = work["label"].combine_chunks()
                w_ekind = work["entity_kind"].combine_chunks()
                w_tint = work["tenure_int"].combine_chunks()

                # Cleanly distinguish label records so canonical organizations/people naturally outrank
                # DBA/alias labels in BM25 while preserving exact recall for former/DBA/alias names.
                lbl_titles = [
                    f"{lbl} ({lk} label)" for lbl, lk in zip(w_lbl.to_pylist(), w_lkind.to_pylist(), strict=True)
                ]
                lbl_summaries = [
                    f"{lk} {ek or 'entity'} label for {eid}"
                    for lk, ek, eid in zip(w_lkind.to_pylist(), w_ekind.to_pylist(), w_eid.to_pylist(), strict=True)
                ]
                lbl_bodies = [
                    f"{lbl} — {lk} {ek or 'entity'} label for {eid}"
                    for lbl, lk, ek, eid in zip(
                        w_lbl.to_pylist(), w_lkind.to_pylist(), w_ekind.to_pylist(), w_eid.to_pylist(), strict=True
                    )
                ]
                labels_part = _make_search_part(
                    {
                        "source_id": _constant_string_array("entity_labels", n_lab),
                        "member_key": w_mk,
                        "title": pa.array(lbl_titles, type=pa.string()),
                        "summary": pa.array(lbl_summaries, type=pa.string()),
                        "body": pa.array(lbl_bodies, type=pa.string()),
                        "entity_kinds": _constant_singleton_list_array("label", n_lab),
                        "org_kinds": _scalar_to_singleton_list(w_lkind, n_lab),
                        "states": _empty_list_array(n_lab),
                        "identifier_schemes": _empty_list_array(n_lab),
                        "identifiers": _scalar_to_singleton_list(w_eid, n_lab),
                        "entity_id": w_eid,
                        "entity_kind": w_ekind,
                        "label_kind": w_lkind,
                        "label": w_lbl,
                        "tenure": w_tint,
                    },
                    n_lab,
                )

    # 4. entity_redirects (strictly publishable superseded_id and current_id references)
    if entity_redirects is None or entity_redirects.num_rows == 0:
        redirects_part = _empty_search_entities_table()
    else:
        n_rd = entity_redirects.num_rows
        sup_col = _as_string_col(entity_redirects["superseded_id"]).combine_chunks()
        cur_col = _as_string_col(entity_redirects["current_id"]).combine_chunks()
        _assert_valid_spine_ids(sup_col, "entity_redirects.superseded_id")
        bad_sup = pc.invert(pc.is_in(sup_col, value_set=pub_entities_arr))
        if pc.any(bad_sup).as_py():
            bad_ids = sorted(pc.unique(pc.filter(sup_col, bad_sup)).to_pylist())[:5]
            raise PrivacyAuditError(
                f"search_entities builder refused entity_redirects with non-publishable superseded_id(s): {bad_ids}"
            )
        bad_cur = pc.or_kleene(pc.is_null(cur_col), pc.invert(pc.is_in(cur_col, value_set=pub_entities_arr)))
        if pc.any(bad_cur).as_py():
            bad_ids = sorted(pc.unique(pc.filter(cur_col, bad_cur)).to_pylist())[:5]
            raise PrivacyAuditError(
                f"search_entities builder refused entity_redirects with non-publishable current_id(s): {bad_ids}"
            )

        rd_sup_py = sup_col.to_pylist()
        rd_cur_py = cur_col.to_pylist()
        rd_ek_py = _optional_string_list(entity_redirects, "entity_kind")
        rd_reason_py = _optional_string_list(entity_redirects, "reason")
        rd_since_py = _optional_string_list(entity_redirects, "since")

        rd_titles = [f"{s} -> {c}" for s, c in zip(rd_sup_py, rd_cur_py, strict=True)]
        rd_summaries = [
            f"Superseded {ek or 'entity'} ({rsn or 'redirected'}) -> {c}"
            for ek, rsn, c in zip(rd_ek_py, rd_reason_py, rd_cur_py, strict=True)
        ]
        rd_bodies = [
            f"{s} superseded by {c} ({ek or 'entity'}, {rsn or 'redirected'}"
            + (f", since {sn})" if sn else ")")
            for s, c, ek, rsn, sn in zip(rd_sup_py, rd_cur_py, rd_ek_py, rd_reason_py, rd_since_py, strict=True)
        ]
        rd_idents = [_dedup_bounded_tokens([s, c]) for s, c in zip(rd_sup_py, rd_cur_py, strict=True)]
        redirects_part = _make_search_part(
            {
                "source_id": _constant_string_array("entity_redirects", n_rd),
                "member_key": sup_col,
                "title": pa.array(rd_titles, type=pa.string()),
                "summary": pa.array(rd_summaries, type=pa.string()),
                "body": pa.array(rd_bodies, type=pa.string()),
                "entity_kinds": _constant_singleton_list_array("redirect", n_rd),
                "org_kinds": _empty_list_array(n_rd),
                "states": _empty_list_array(n_rd),
                "identifier_schemes": _empty_list_array(n_rd),
                "identifiers": pa.array(rd_idents, type=pa.list_(pa.string())),
                "entity_id": sup_col,
                "entity_kind": _as_string_col(entity_redirects["entity_kind"]).combine_chunks()
                if "entity_kind" in entity_redirects.column_names
                else pa.nulls(n_rd, type=pa.string()),
                "superseded_id": sup_col,
                "current_id": cur_col,
                "reason": _as_string_col(entity_redirects["reason"]).combine_chunks()
                if "reason" in entity_redirects.column_names
                else pa.nulls(n_rd, type=pa.string()),
            },
            n_rd,
        )

    unified = pa.concat_tables([orgs_part, labels_part, people_part, identifiers_part, redirects_part])
    if unified.num_rows > 1:
        unified = unified.sort_by([(col, "ascending", "at_end") for col in SEARCH_ENTITIES_SORT_KEYS])

    # Final fail-closed assertions: unique (source_id, member_key), valid lengths, bounded text.
    if unified.num_rows > 0:
        sid_col = unified["source_id"].combine_chunks()
        mk_col = unified["member_key"].combine_chunks()
        if sid_col.null_count > 0 or mk_col.null_count > 0:
            raise PrivacyAuditError("search_entities produced NULL source_id or member_key")
        mk_lens = pc.utf8_length(mk_col)
        if pc.any(pc.or_kleene(pc.less(mk_lens, 1), pc.greater(mk_lens, SEARCH_MAX_KEY_CHARS))).as_py():
            raise PrivacyAuditError(
                f"search_entities produced member_key outside 1..{SEARCH_MAX_KEY_CHARS} characters"
            )
        if unified.num_rows > 1:
            same_sid = pc.equal(sid_col.slice(1), sid_col.slice(0, unified.num_rows - 1))
            same_mk = pc.equal(mk_col.slice(1), mk_col.slice(0, unified.num_rows - 1))
            if pc.any(pc.and_(same_sid, same_mk)).as_py():
                raise PrivacyAuditError("search_entities contains duplicate (source_id, member_key) identity")
        row_bytes: pa.Array | None = None
        for tcol in ("title", "summary", "body"):
            b = pc.fill_null(pc.binary_length(_as_string_col(unified[tcol]).combine_chunks()), 0).cast(pa.int64())
            row_bytes = b if row_bytes is None else pc.add(row_bytes, b)
        if row_bytes is not None and pc.any(pc.greater(row_bytes, SEARCH_MAX_ROW_TEXT_BYTES)).as_py():
            raise PrivacyAuditError(
                f"search_entities row text size exceeds {SEARCH_MAX_ROW_TEXT_BYTES} bytes"
            )

    stats = {
        "rowsTotal": unified.num_rows,
        "rowsBySource": {
            "entity_identifiers": identifiers_part.num_rows,
            "entity_labels": labels_part.num_rows,
            "entity_redirects": redirects_part.num_rows,
            "organizations": orgs_part.num_rows,
            "people": people_part.num_rows,
        },
        "droppedOverlongKeys": dropped_overlong,
        "droppedInvalidRows": dropped_invalid,
        "dedupedRows": deduped_rows,
    }
    return unified, stats


def _write_search_entities_parquet(
    table: pa.Table,
    search_dir: Path,
    *,
    max_row_group_rows: int = SEARCH_PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = SEARCH_PARQUET_ROW_GROUP_MAX_BYTES,
) -> dict[str, Any]:
    """Write content-addressed `part-<sha12>.parquet` via PyArrow (ZSTD-3, selective dict, page index, bounded RGs)."""
    if table.num_rows > 1:
        table = table.sort_by([(col, "ascending", "at_end") for col in SEARCH_ENTITIES_SORT_KEYS])

    search_dir.mkdir(parents=True, exist_ok=True)
    staged = search_dir / ".part.parquet.tmp"
    digest, file_bytes = _write_bounded_parquet(
        table,
        staged,
        compression=SEARCH_PARQUET_COMPRESSION,
        compression_level=SEARCH_PARQUET_COMPRESSION_LEVEL,
        max_row_group_rows=max_row_group_rows,
        max_row_group_bytes=max_row_group_bytes,
        write_page_index=SEARCH_PARQUET_WRITE_PAGE_INDEX,
        write_statistics=PARQUET_WRITE_STATISTICS,
    )
    filename = f"part-{digest[:12]}.parquet"
    dest = search_dir / filename
    for stale in search_dir.glob("part-*.parquet"):
        if stale.name != filename:
            stale.unlink()
    os.replace(staged, dest)

    pf = pq.ParquetFile(dest)
    meta = pf.metadata
    num_rgs = meta.num_row_groups
    max_rg_rows = max((meta.row_group(i).num_rows for i in range(num_rgs)), default=0)
    max_rg_uncompressed = max((meta.row_group(i).total_byte_size for i in range(num_rgs)), default=0)
    return {
        "path": dest,
        "filename": filename,
        "sha256": digest,
        "bytes": file_bytes,
        "rows": meta.num_rows,
        "rowGroups": num_rgs,
        "maxRowGroupRows": max_rg_rows,
        "maxRowGroupUncompressedBytes": max_rg_uncompressed,
        "sortKey": list(SEARCH_ENTITIES_SORT_KEYS),
    }


def _validate_spicyengine_input_location(location: str) -> str:
    """Validate `input.parquet` against `spicyengine.indexing.dataset.manifest()` rules."""
    if not isinstance(location, str) or not location or len(location) > 4096:
        raise ValueError("search_entities dataset.json input.parquet must be a non-empty path or URL (<= 4096 chars)")
    parsed = urllib.parse.urlsplit(location)
    if parsed.scheme:
        if parsed.scheme not in {"https", "s3", "r2"}:
            raise ValueError(
                f"search_entities dataset.json input.parquet scheme {parsed.scheme!r} must be https, s3, or r2"
            )
        if parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment:
            raise ValueError("search_entities dataset.json input.parquet must not contain credentials, query, or fragment")
        if not parsed.hostname:
            raise ValueError("search_entities dataset.json input.parquet remote URL requires a host or bucket")
    elif not Path(location).is_absolute():
        raise ValueError("search_entities dataset.json input.parquet must be an absolute path or https/s3/r2 URL")
    return location


def build_search_entities_dataset_manifest(
    parquet_location: str,
    *,
    release_id: str,
    release_slug: str,
    text_storage: str = "source",
) -> dict[str, Any]:
    """Build a `spicyengine`-compatible 5-source `search_entities/dataset.json` manifest.

    Uses plural `VARCHAR[]` facet columns (`entity_kinds`, `org_kinds`, `states`,
    `identifier_schemes`) and dedicated `identifiers` (`VARCHAR[]`) while leaving scalar ODCS PK
    columns unassigned so DDK `getAllowed()` never misclassifies any scalar column as a list and
    `pk_disclosed` remains `True` across all five sources.
    """
    clean_loc = _validate_spicyengine_input_location(parquet_location)
    if text_storage not in {"auto", "source"}:
        raise ValueError(f"search_entities dataset.json text_storage must be 'auto' or 'source', got {text_storage!r}")
    if (
        not isinstance(release_id, str)
        or not 0 < len(release_id) <= 200
        or not release_id.strip()
        or not release_id.isprintable()
    ):
        raise ValueError("search_entities dataset.json release_id must be a printable 1..200 character string")
    label = f"SpicyEntities ({release_slug})"[:200]
    return {
        "input": {"parquet": clean_loc},
        "label": label,
        "release_id": release_id,
        "text_storage": text_storage,
        "fields": {
            "title": "title",
            "text": ["summary", "body"],
            "identifiers": "identifiers",
            "labels": {
                "entity_kinds": "Entity kind",
                "org_kinds": "Organization / role kind",
                "states": "State",
                "identifier_schemes": "Identifier scheme",
            },
        },
    }


def _validate_search_dataset_manifest_doc(doc: Any, *, require_remote_input: bool = False) -> None:
    """Validate a parsed `search_entities/dataset.json` document against the SpicyEngine contract."""
    if not isinstance(doc, Mapping):
        raise ValueError("search_entities/dataset.json must be a JSON object")
    extra_keys = sorted(set(doc) - _ALLOWED_DATASET_MANIFEST_KEYS)
    if extra_keys:
        raise ValueError(f"search_entities/dataset.json contains unsupported top-level key(s): {extra_keys}")
    if "text_compression" in doc:
        raise ValueError("search_entities/dataset.json must not specify text_compression alongside text_storage")
    inp = doc.get("input")
    if not isinstance(inp, Mapping) or set(inp) != {"parquet"}:
        raise ValueError("search_entities/dataset.json input must specify only 'parquet'")
    raw_parquet = inp["parquet"]
    if not isinstance(raw_parquet, str):
        raise ValueError("search_entities/dataset.json input.parquet must be a string")
    clean_loc = _validate_spicyengine_input_location(raw_parquet)
    if require_remote_input:
        scheme = urllib.parse.urlsplit(clean_loc).scheme
        if scheme not in {"https", "s3", "r2"}:
            raise ValueError(
                f"Refusing to publish search_entities/dataset.json to R2 with non-remote input.parquet "
                f"{clean_loc!r}; pass --search-input-uri or r2_bucket so dataset.json uses an r2://, s3://, or https:// URI"
            )
    label = doc.get("label")
    if not isinstance(label, str) or not 0 < len(label) <= 200:
        raise ValueError("search_entities/dataset.json label must be a 1..200 character string")
    release_id = doc.get("release_id")
    if (
        not isinstance(release_id, str)
        or not 0 < len(release_id) <= 200
        or not release_id.strip()
        or not release_id.isprintable()
    ):
        raise ValueError("search_entities/dataset.json release_id must be a printable 1..200 character string")
    if doc.get("text_storage") not in {"auto", "source"}:
        raise ValueError(
            f"search_entities/dataset.json text_storage must be 'auto' or 'source', got {doc.get('text_storage')!r}"
        )
    fields = doc.get("fields")
    if not isinstance(fields, Mapping):
        raise ValueError("search_entities/dataset.json fields must be an object")
    if fields.get("title") != "title":
        raise ValueError(f"search_entities/dataset.json fields.title must be 'title', got {fields.get('title')!r}")
    if fields.get("text") != ["summary", "body"]:
        raise ValueError(
            f"search_entities/dataset.json fields.text must be ['summary', 'body'], got {fields.get('text')!r}"
        )
    if fields.get("identifiers") != "identifiers":
        raise ValueError(
            f"search_entities/dataset.json fields.identifiers must be 'identifiers', got {fields.get('identifiers')!r}"
        )


def _filter_publishable_audience(table: pa.Table) -> pa.Table:
    if "audience" not in table.column_names:
        return table
    mask = pc.and_kleene(pc.is_valid(table["audience"]), pc.equal(table["audience"], "publishable"))
    return table.filter(mask)


def _to_fail_closed_bool_array(col: pa.Array | pa.ChunkedArray) -> pa.Array | pa.ChunkedArray:
    """Normalize bool/int/string ``export_public`` values fail-closed (invalid/empty/NULL -> False)."""
    if pa.types.is_boolean(col.type):
        return pc.fill_null(col, False)
    if pa.types.is_integer(col.type):
        return pc.fill_null(pc.not_equal(col, 0), False)
    if pa.types.is_string(col.type) or pa.types.is_large_string(col.type):
        norm = pc.utf8_lower(pc.utf8_trim_whitespace(col))
        return pc.fill_null(pc.is_in(norm, value_set=pa.array(["true", "1", "yes", "t", "y"], type=norm.type)), False)
    return pa.repeat(pa.scalar(False, type=pa.bool_()), len(col))


def _entity_labels_excluded_mask(table: pa.Table) -> pa.Array | pa.ChunkedArray | None:
    """Return boolean mask for non-public ``entity_labels`` rows (``matching_alias`` or ``export_public != True``)."""
    if table.num_rows == 0:
        return None
    bad: pa.Array | pa.ChunkedArray | None = None
    if "label_kind" in table.column_names:
        lk = pc.utf8_lower(pc.utf8_trim_whitespace(_as_string_col(table["label_kind"])))
        exc = pa.array(PUBLIC_EXCLUDED_LABEL_KINDS, type=pa.string())
        bad = pc.fill_null(pc.is_in(lk, value_set=exc), False)
    if "export_public" in table.column_names:
        bad_exp = pc.invert(_to_fail_closed_bool_array(table["export_public"]))
        bad = bad_exp if bad is None else pc.or_(bad, bad_exp)
    return bad


def _filter_public_entity_labels(table: pa.Table) -> pa.Table:
    """Drop ``matching_alias`` and ``export_public != True`` rows fail-closed before public export."""
    bad = _entity_labels_excluded_mask(table)
    if bad is None or not pc.any(bad).as_py():
        return table
    return table.filter(pc.invert(bad))


def _parse_optional_iso_date(raw: object) -> date | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    text = str(raw).strip()
    if len(text) >= 10:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    return None


def _coerce_date32_for_sentinel(col: pa.Array | pa.ChunkedArray) -> pa.Array | pa.ChunkedArray | None:
    """Project date, UTC timestamp, or ISO date-string columns to ``date32`` (non-dates -> NULL)."""
    if len(col) == 0:
        return None
    if pa.types.is_date(col.type):
        return col.cast(pa.date32()) if col.type != pa.date32() else col
    if pa.types.is_timestamp(col.type):
        ts_utc = col.cast(pa.timestamp(col.type.unit, tz="UTC")) if col.type.tz else pc.assume_timezone(col, "UTC")
        return ts_utc.cast(pa.date32())
    if pa.types.is_string(col.type) or pa.types.is_large_string(col.type):
        return pa.array([_parse_optional_iso_date(v) for v in col.to_pylist()], type=pa.date32())
    return None


def _temporal_sentinel_mask(
    col: pa.Array | pa.ChunkedArray,
    *,
    max_date_col: pa.Array | pa.ChunkedArray | None = None,
    max_date_scalar: date | None = None,
    reject_far_future_sentinels: bool = False,
) -> pa.Array | pa.ChunkedArray | None:
    """Return boolean mask of sentinel dates (``1753-01-01``, ``1899-12-30``, optional future cutoff)."""
    c32 = _coerce_date32_for_sentinel(col)
    if c32 is None:
        return None
    sentinels = list(SENTINEL_DATES)
    if reject_far_future_sentinels:
        sentinels.extend([date(2099, 12, 31), date(9999, 12, 31)])
    bad = pc.fill_null(pc.is_in(c32, value_set=pa.array(sentinels, type=pa.date32())), False)
    m32 = _coerce_date32_for_sentinel(max_date_col) if max_date_col is not None else None
    if m32 is not None and max_date_scalar is not None:
        m32 = pc.fill_null(m32, pa.scalar(max_date_scalar, type=pa.date32()))
    if m32 is not None:
        bad_fut = pc.fill_null(pc.and_kleene(pc.is_valid(c32), pc.and_kleene(pc.is_valid(m32), pc.greater(c32, m32))), False)
        bad = pc.or_(bad, bad_fut)
    elif max_date_scalar is not None:
        bad_fut = pc.fill_null(pc.and_kleene(pc.is_valid(c32), pc.greater(c32, pa.scalar(max_date_scalar, type=pa.date32()))), False)
        bad = pc.or_(bad, bad_fut)
    return bad


def _scrub_public_temporal_sentinels(
    table: pa.Table,
    *,
    table_name: str,
    release_as_of: date | None,
) -> pa.Table:
    """Null impossible sentinel dates while keeping legitimate scheduled future ``valid_through``."""
    if table.num_rows == 0:
        return table
    out = table
    if table_name == "entity_identifiers":
        for col_name in ("valid_from", "valid_through"):
            if col_name not in out.column_names:
                continue
            bad = _temporal_sentinel_mask(out[col_name])
            if bad is not None and pc.any(bad).as_py():
                idx = out.schema.get_field_index(col_name)
                field = out.schema.field(idx)
                cleaned = pc.if_else(bad, pa.scalar(None, type=field.type), out[col_name])
                out = out.set_column(idx, field, cleaned)
        if "observed_at" in out.column_names:
            bad = _temporal_sentinel_mask(
                out["observed_at"],
                max_date_scalar=release_as_of,
                reject_far_future_sentinels=True,
            )
            if bad is not None and pc.any(bad).as_py():
                idx = out.schema.get_field_index("observed_at")
                field = out.schema.field(idx)
                cleaned = pc.if_else(bad, pa.scalar(None, type=field.type), out["observed_at"])
                out = out.set_column(idx, field, cleaned)
    elif table_name == "relationship_episodes" and "observed_at" in out.column_names:
        as_of_col = out["as_of"] if "as_of" in out.column_names else None
        bad = _temporal_sentinel_mask(
            out["observed_at"],
            max_date_col=as_of_col,
            max_date_scalar=release_as_of,
            reject_far_future_sentinels=True,
        )
        if bad is not None and pc.any(bad).as_py():
            idx = out.schema.get_field_index("observed_at")
            field = out.schema.field(idx)
            cleaned = pc.if_else(bad, pa.scalar(None, type=field.type), out["observed_at"])
            out = out.set_column(idx, field, cleaned)
    return out


def _temporal_sentinel_violations(
    table: pa.Table,
    *,
    table_name: str,
    label: str,
    release_as_of: date | None,
) -> list[str]:
    """Fail-closed audit check rejecting sentinel dates in public identifiers and episode ``observed_at``."""
    violations: list[str] = []
    if table.num_rows == 0:
        return violations
    if table_name == "entity_identifiers":
        for col_name in ("valid_from", "valid_through"):
            if col_name not in table.column_names:
                continue
            bad = _temporal_sentinel_mask(table[col_name])
            if bad is not None and pc.any(bad).as_py():
                cnt = int(pc.sum(bad).as_py() or 0)
                violations.append(f"{label}.{col_name} contains {cnt} sentinel date(s) (1753-01-01 / 1899-12-30)")
        if "observed_at" in table.column_names:
            bad = _temporal_sentinel_mask(
                table["observed_at"],
                max_date_scalar=release_as_of,
                reject_far_future_sentinels=True,
            )
            if bad is not None and pc.any(bad).as_py():
                cnt = int(pc.sum(bad).as_py() or 0)
                violations.append(f"{label}.observed_at contains {cnt} sentinel or future date(s)")
    elif table_name == "relationship_episodes" and "observed_at" in table.column_names:
        as_of_col = table["as_of"] if "as_of" in table.column_names else None
        bad = _temporal_sentinel_mask(
            table["observed_at"],
            max_date_col=as_of_col,
            max_date_scalar=release_as_of,
            reject_far_future_sentinels=True,
        )
        if bad is not None and pc.any(bad).as_py():
            cnt = int(pc.sum(bad).as_py() or 0)
            violations.append(f"{label}.observed_at contains {cnt} sentinel or future date(s) (> as_of)")
    return violations


def _held_witness(system, identifier):
    return pc.and_(pc.fill_null(pc.equal(system, "ct_witness_appearance"), False),
                   pc.is_in(identifier, value_set=pa.array(WITNESS_REVISION_HOLDS)))


def _grouped_audience_counts(
    raw_tbl: pa.Table,
    pub_tbl: pa.Table,
    key_col: str,
) -> dict[str, dict[str, int]]:
    """Compute strictly aggregate total/publishable/internal row counts grouped by a closed-vocabulary column."""
    if key_col not in raw_tbl.column_names:
        return {}

    def _counts(tbl: pa.Table) -> dict[str, int]:
        if tbl.num_rows == 0 or key_col not in tbl.column_names:
            return {}
        out: dict[str, int] = {}
        vc = pc.value_counts(_as_string_col(tbl[key_col]).combine_chunks())
        for entry in vc.to_pylist():
            val = entry["values"]
            k = str(val).strip() if val is not None and str(val).strip() else "unknown"
            out[k] = out.get(k, 0) + int(entry["counts"])
        return out

    raw_counts = _counts(raw_tbl)
    pub_counts = _counts(pub_tbl)
    all_keys = sorted(set(raw_counts) | set(pub_counts))
    return {
        k: {
            "total": raw_counts.get(k, 0),
            "publishable": pub_counts.get(k, 0),
            "internal": raw_counts.get(k, 0) - pub_counts.get(k, 0),
        }
        for k in all_keys
    }


def _extract_as_of(table: pa.Table) -> str | None:
    if "as_of" not in table.column_names or table.num_rows == 0:
        return None
    col = pc.drop_null(table["as_of"])
    if len(col) == 0:
        return None
    max_val = pc.max(col).as_py()
    if max_val is None:
        return None
    return max_val.isoformat() if hasattr(max_val, "isoformat") else str(max_val)


def _count_matching_rows(table: pa.Table, column: str, value: str) -> int:
    if column not in table.column_names or table.num_rows == 0:
        return 0
    mask = pc.fill_null(pc.equal(_as_string_col(table[column]), value), False)
    return int(pc.sum(mask).as_py() or 0)


def _count_system_identifier_rows(table: pa.Table, system: str, identifier: str) -> int:
    if not {"source_system", "source_identifier"} <= set(table.column_names) or table.num_rows == 0:
        return 0
    mask = pc.and_(
        pc.fill_null(pc.equal(_as_string_col(table["source_system"]), system), False),
        pc.fill_null(pc.equal(_as_string_col(table["source_identifier"]), identifier), False),
    )
    return int(pc.sum(mask).as_py() or 0)


def _aggregate_pending_review_counts(data_dir: Path) -> dict[str, Any] | None:
    """Read ONLY ``category`` and ``disposition`` from ``linked/review-queue`` and return safe aggregate held counts.

    Never reads private row IDs, locators, identifiers, or detail text.
    """
    candidates = (
        data_dir / "tables" / "linked" / "review-queue.parquet",
        data_dir / "tables" / "linked" / "review_queue.parquet",
        data_dir / "data" / "review_queue.parquet",
        data_dir / "data" / "review-queue.parquet",
        data_dir / "review_queue.parquet",
        data_dir / "review-queue.parquet",
    )
    rq_path = next((p for p in candidates if p.is_file()), None)
    if rq_path is None:
        return None
    pf = pq.ParquetFile(rq_path)
    cols = set(pf.schema_arrow.names)
    if not {"category", "disposition"} <= cols:
        return None
    by_category: dict[str, int] = {}
    for batch in pf.iter_batches(batch_size=65_536, columns=["category", "disposition"]):
        cats = batch.column("category").to_pylist()
        disps = batch.column("disposition").to_pylist()
        for cat, disp in zip(cats, disps, strict=True):
            if disp != "held":
                continue
            cat_str = str(cat or "uncategorized").strip() or "uncategorized"
            by_category[cat_str] = by_category.get(cat_str, 0) + 1
    sorted_by_cat = dict(sorted(by_category.items()))
    return {
        "total": sum(sorted_by_cat.values()),
        "byCategory": sorted_by_cat,
    }


def _build_coverage_ledger(
    *,
    release_id: str,
    lock_sha256: str,
    as_of: str,
    generated_at: str,
    people_total: int,
    people_publishable: int,
    people_by_role: Mapping[str, Mapping[str, int]],
    orgs_total: int,
    orgs_publishable: int,
    orgs_by_kind: Mapping[str, Mapping[str, int]],
    identifiers_total: int,
    identifiers_publishable: int,
    held_witness_revision_keys: int,
    relationships_total: int,
    relationships_publishable: int,
    relationships_by_type: Mapping[str, Mapping[str, int]],
    episodes_counts: Mapping[str, int] | None,
    synthetic_internal_rows: int,
    ein_total: int,
    ein_publishable: int,
    pending_review_counts: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the strictly aggregate, zero-PII ``coverage_ledger.json`` sidecar document."""
    relationships_section: dict[str, Any] = {
        "total": relationships_total,
        "publishable": relationships_publishable,
        "internal": relationships_total - relationships_publishable,
        "byRelationshipType": {k: dict(v) for k, v in sorted(relationships_by_type.items())},
    }
    if episodes_counts is not None:
        relationships_section["episodes"] = dict(episodes_counts)
    doc: dict[str, Any] = {
        "schemaVersion": COVERAGE_LEDGER_SCHEMA_VERSION,
        "releaseId": release_id,
        "lockSha256": lock_sha256,
        "asOf": as_of,
        "generatedAt": generated_at,
        "entities": {
            "people": {
                "total": people_total,
                "publishable": people_publishable,
                "internal": people_total - people_publishable,
                "byPrimaryRole": {k: dict(v) for k, v in sorted(people_by_role.items())},
            },
            "organizations": {
                "total": orgs_total,
                "publishable": orgs_publishable,
                "internal": orgs_total - orgs_publishable,
                "byOrgKind": {k: dict(v) for k, v in sorted(orgs_by_kind.items())},
            },
        },
        "identifiers": {
            "total": identifiers_total,
            "publishable": identifiers_publishable,
            "internal": identifiers_total - identifiers_publishable,
            "heldWitnessRevisionKeys": held_witness_revision_keys,
        },
        "relationships": relationships_section,
        "syntheticSeedNotes": {
            "constructedFixtures": [
                {
                    "identifierScheme": "ein",
                    "identifierValue": _SYNTHETIC_SEED_EIN,
                    "label": _SYNTHETIC_SEED_ORG_NAME,
                    "audience": "internal_evidence_only",
                    "internalRows": synthetic_internal_rows,
                    "publicRows": 0,
                    "note": (
                        "Constructed internal seed fixture (ein=999999902, Example Medical Association) "
                        "used for EIN non-merge-key guard coverage; strictly excluded from public exports."
                    ),
                }
            ],
            "irsRosterEinIdentifiers": {
                "sourceSystem": "ein",
                "total": ein_total,
                "publishable": ein_publishable,
                "internal": ein_total - ein_publishable,
            },
            "publicRows": 0,
        },
    }
    if pending_review_counts is not None:
        by_cat_raw = pending_review_counts.get("byCategory") or {}
        by_cat = {str(k): int(v) for k, v in sorted(by_cat_raw.items())}
        doc["pending_review_counts"] = {
            "total": int(pending_review_counts.get("total", sum(by_cat.values()))),
            "byCategory": by_cat,
        }
    return doc


def _validate_coverage_ledger_doc(
    doc: Any,
    raw_text: str,
    *,
    expected_release_id: str | None = None,
    expected_lock_sha256: str | None = None,
) -> None:
    """Fail-closed validation of ``coverage_ledger.json`` schema, aggregate counts, and zero private paths/PII."""
    if not isinstance(doc, Mapping):
        raise ValueError("coverage_ledger.json must be a JSON object")
    if doc.get("schemaVersion") != COVERAGE_LEDGER_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported coverage_ledger.json schemaVersion {doc.get('schemaVersion')!r}; "
            f"expected {COVERAGE_LEDGER_SCHEMA_VERSION!r}"
        )
    if expected_release_id is not None and doc.get("releaseId") != expected_release_id:
        raise ValueError(
            f"coverage_ledger.json releaseId {doc.get('releaseId')!r} != manifest {expected_release_id!r}"
        )
    if expected_lock_sha256 is not None and doc.get("lockSha256") != expected_lock_sha256:
        raise ValueError(
            f"coverage_ledger.json lockSha256 {doc.get('lockSha256')!r} != manifest {expected_lock_sha256!r}"
        )
    for key in ("releaseId", "lockSha256", "asOf", "generatedAt"):
        val = doc.get(key)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"coverage_ledger.json missing valid {key!r}")

    bad_match = _FORBIDDEN_LEDGER_PATH_RE.search(raw_text)
    if bad_match is not None:
        raise PrivacyAuditError(f"coverage_ledger.json contains forbidden private path/string {bad_match.group(0)!r}")
    if _OPAQUE_ENTITY_ID_RE.search(raw_text):
        raise PrivacyAuditError("coverage_ledger.json must contain strictly aggregate counts, not entity IDs")
    for token in _HEX16_TOKEN_RE.findall(raw_text):
        if token.lower() in _HELD_WITNESS_SET:
            raise PrivacyAuditError("coverage_ledger.json must not disclose held witness revision keys")

    def _check_keys(
        obj: Any,
        *,
        required: frozenset[str],
        allowed: frozenset[str],
        label: str,
    ) -> Mapping[str, Any]:
        if not isinstance(obj, Mapping):
            raise ValueError(f"coverage_ledger.json {label} must be an object")
        keys = frozenset(obj.keys())
        extra = sorted(keys - allowed)
        if extra:
            raise ValueError(f"coverage_ledger.json {label} contains unexpected key(s): {extra}")
        missing = sorted(required - keys)
        if missing:
            raise ValueError(f"coverage_ledger.json {label} missing required key(s): {missing}")
        return obj

    def _check_nonneg_int(val: Any, label: str) -> int:
        if isinstance(val, bool) or not isinstance(val, int) or val < 0:
            raise ValueError(f"coverage_ledger.json {label} must be a non-negative integer, got {val!r}")
        return val

    def _check_tpi(
        section: Any,
        label: str,
        *,
        extra_required: frozenset[str] = frozenset(),
        extra_allowed: frozenset[str] = frozenset(),
    ) -> tuple[int, int, int]:
        base = frozenset({"total", "publishable", "internal"})
        sec = _check_keys(
            section,
            required=base | extra_required,
            allowed=base | extra_required | extra_allowed,
            label=label,
        )
        total = _check_nonneg_int(sec.get("total"), f"{label}.total")
        pub = _check_nonneg_int(sec.get("publishable"), f"{label}.publishable")
        internal = _check_nonneg_int(sec.get("internal"), f"{label}.internal")
        if total != pub + internal:
            raise ValueError(f"coverage_ledger.json {label}: total ({total}) != publishable ({pub}) + internal ({internal})")
        return total, pub, internal

    top_keys = frozenset(
        {
            "schemaVersion",
            "releaseId",
            "lockSha256",
            "asOf",
            "generatedAt",
            "entities",
            "identifiers",
            "relationships",
            "syntheticSeedNotes",
        }
    )
    _check_keys(
        doc,
        required=top_keys,
        allowed=top_keys | frozenset({"pending_review_counts"}),
        label="top-level",
    )
    if "pending_review_counts" in doc:
        prc = _check_keys(
            doc.get("pending_review_counts"),
            required=frozenset({"total", "byCategory"}),
            allowed=frozenset({"total", "byCategory"}),
            label="pending_review_counts",
        )
        prc_total = _check_nonneg_int(prc.get("total"), "pending_review_counts.total")
        by_cat = prc.get("byCategory")
        if not isinstance(by_cat, Mapping):
            raise ValueError("coverage_ledger.json pending_review_counts.byCategory must be an object")
        cat_sum = 0
        for cname, cval in by_cat.items():
            if not isinstance(cname, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,80}", cname):
                raise ValueError(
                    f"coverage_ledger.json pending_review_counts.byCategory has invalid category {cname!r}"
                )
            cat_sum += _check_nonneg_int(cval, f"pending_review_counts.byCategory[{cname!r}]")
        if cat_sum != prc_total:
            raise ValueError(
                f"coverage_ledger.json pending_review_counts.total ({prc_total}) != sum(byCategory) ({cat_sum})"
            )

    entities = _check_keys(
        doc.get("entities"),
        required=frozenset({"people", "organizations"}),
        allowed=frozenset({"people", "organizations"}),
        label="entities",
    )
    for sub, group_key in (("people", "byPrimaryRole"), ("organizations", "byOrgKind")):
        sec = entities.get(sub)
        p_tot, p_pub, p_int = _check_tpi(sec, f"entities.{sub}", extra_required=frozenset({group_key}))
        groups = sec.get(group_key)
        if not isinstance(groups, Mapping):
            raise ValueError(f"coverage_ledger.json entities.{sub}.{group_key} must be an object")
        g_tot = g_pub = g_int = 0
        for gname, gcounts in groups.items():
            if not isinstance(gname, str) or not gname.strip():
                raise ValueError(f"coverage_ledger.json entities.{sub}.{group_key} has invalid key {gname!r}")
            t_i, p_i, i_i = _check_tpi(gcounts, f"entities.{sub}.{group_key}.{gname}")
            g_tot += t_i
            g_pub += p_i
            g_int += i_i
        if groups and (g_tot != p_tot or g_pub != p_pub or g_int != p_int):
            raise ValueError(
                f"coverage_ledger.json entities.{sub}.{group_key} sums ({g_tot}/{g_pub}/{g_int}) "
                f"!= parent ({p_tot}/{p_pub}/{p_int})"
            )

    identifiers = doc.get("identifiers")
    _check_tpi(identifiers, "identifiers", extra_required=frozenset({"heldWitnessRevisionKeys"}))
    _check_nonneg_int(identifiers.get("heldWitnessRevisionKeys"), "identifiers.heldWitnessRevisionKeys")

    relationships = doc.get("relationships")
    r_tot, r_pub, r_int = _check_tpi(
        relationships,
        "relationships",
        extra_required=frozenset({"byRelationshipType"}),
        extra_allowed=frozenset({"episodes"}),
    )
    by_rtype = relationships.get("byRelationshipType")
    if not isinstance(by_rtype, Mapping):
        raise ValueError("coverage_ledger.json relationships.byRelationshipType must be an object")
    rt_tot = rt_pub = rt_int = 0
    for rtype, rcounts in by_rtype.items():
        if not isinstance(rtype, str) or not rtype.strip():
            raise ValueError(f"coverage_ledger.json relationships.byRelationshipType has invalid key {rtype!r}")
        t_i, p_i, i_i = _check_tpi(rcounts, f"relationships.byRelationshipType.{rtype}")
        rt_tot += t_i
        rt_pub += p_i
        rt_int += i_i
    if by_rtype and (rt_tot != r_tot or rt_pub != r_pub or rt_int != r_int):
        raise ValueError(
            f"coverage_ledger.json relationships.byRelationshipType sums ({rt_tot}/{rt_pub}/{rt_int}) "
            f"!= parent ({r_tot}/{r_pub}/{r_int})"
        )
    if "episodes" in relationships:
        _check_tpi(relationships.get("episodes"), "relationships.episodes")

    synth_keys = frozenset({"constructedFixtures", "irsRosterEinIdentifiers", "publicRows"})
    synth = _check_keys(doc.get("syntheticSeedNotes"), required=synth_keys, allowed=synth_keys, label="syntheticSeedNotes")
    if synth.get("publicRows") != 0 or isinstance(synth.get("publicRows"), bool):
        raise PrivacyAuditError(f"coverage_ledger.json syntheticSeedNotes.publicRows must be 0, got {synth.get('publicRows')!r}")
    fixtures = synth.get("constructedFixtures")
    if not isinstance(fixtures, list) or not fixtures:
        raise ValueError("coverage_ledger.json syntheticSeedNotes.constructedFixtures must be a non-empty list")
    fixture_keys = frozenset(
        {"identifierScheme", "identifierValue", "label", "audience", "internalRows", "publicRows", "note"}
    )
    for idx, item in enumerate(fixtures):
        item_m = _check_keys(
            item,
            required=fixture_keys,
            allowed=fixture_keys,
            label=f"syntheticSeedNotes.constructedFixtures[{idx}]",
        )
        if item_m.get("audience") != "internal_evidence_only":
            raise PrivacyAuditError(
                f"coverage_ledger.json syntheticSeedNotes.constructedFixtures[{idx}].audience must be "
                f"'internal_evidence_only', got {item_m.get('audience')!r}"
            )
        for str_k in ("identifierScheme", "identifierValue", "label", "note"):
            sv = item_m.get(str_k)
            if not isinstance(sv, str) or not sv.strip():
                raise ValueError(
                    f"coverage_ledger.json syntheticSeedNotes.constructedFixtures[{idx}].{str_k} must be a non-empty string"
                )
        if item_m.get("publicRows") != 0 or isinstance(item_m.get("publicRows"), bool):
            raise PrivacyAuditError(
                f"coverage_ledger.json syntheticSeedNotes.constructedFixtures[{idx}].publicRows must be 0"
            )
        _check_nonneg_int(item_m.get("internalRows"), f"syntheticSeedNotes.constructedFixtures[{idx}].internalRows")
    irs_ein = synth.get("irsRosterEinIdentifiers")
    _check_tpi(
        irs_ein,
        "syntheticSeedNotes.irsRosterEinIdentifiers",
        extra_required=frozenset({"sourceSystem"}),
    )
    if irs_ein.get("sourceSystem") != "ein":
        raise ValueError(
            f"coverage_ledger.json syntheticSeedNotes.irsRosterEinIdentifiers.sourceSystem must be 'ein', "
            f"got {irs_ein.get('sourceSystem')!r}"
        )


def _filter_in_set(table: pa.Table, column: str, allowed: pa.Array, *, allow_null: bool = False) -> pa.Table:
    if column not in table.column_names:
        return table
    col = table[column]
    in_set = pc.is_in(col, value_set=allowed)
    if allow_null:
        mask = pc.or_kleene(pc.is_null(col), in_set)
    else:
        mask = pc.and_kleene(pc.is_valid(col), in_set)
    return table.filter(mask)


_EXPORT_DUCKDB_SIZE_RE = re.compile(
    r"^[1-9][0-9]*(?:\.[0-9]+)?\s*(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)$"
)
_MACOS_SYSTEM_ROOT_SYMLINKS = frozenset({Path("/var"), Path("/tmp"), Path("/etc")})


def _validate_local_path_no_symlinks(
    raw: Path | str,
    *,
    label: str,
    expect_dir: bool = True,
) -> Path:
    """Validate a local filesystem path, rejecting blank strings, remote URI schemes, and symlinks across ancestors."""
    try:
        raw_str = os.fspath(raw)
    except TypeError as exc:
        raise ValueError(f"{label} must be a local path, got {raw!r}") from exc
    if not isinstance(raw_str, str) or not raw_str.strip():
        raise ValueError(f"{label} must be a non-empty local path")
    if "\x00" in raw_str:
        raise ValueError(f"{label} must not contain NUL bytes")
    stripped = raw_str.strip()
    low = stripped.lower()
    parsed = urllib.parse.urlsplit(stripped)
    if (
        "://" in stripped
        or low.startswith(("file:", "md:", "motherduck:"))
        or (parsed.scheme and len(parsed.scheme) > 1)
    ):
        raise ValueError(f"{label} must be a local path (remote URI refused): {raw_str!r}")
    candidate = Path(raw_str).absolute()
    for part in (candidate, *candidate.parents):
        if part.is_symlink():
            if (
                sys.platform == "darwin"
                and part != candidate
                and part in _MACOS_SYSTEM_ROOT_SYMLINKS
            ):
                continue
            raise ValueError(f"Refusing symlink in {label}: {part}")
    if expect_dir and candidate.exists() and not candidate.is_dir():
        raise ValueError(f"{label} exists and is not a directory: {candidate}")
    if not expect_dir and candidate.exists() and not candidate.is_file():
        raise ValueError(f"{label} exists and is not a regular file: {candidate}")
    return candidate.resolve(strict=False)


def _open_bounded_export_duckdb(temp_dir: Path) -> Any:
    """Open a bounded, single-threaded DuckDB connection with explicit spill temp_directory."""
    import duckdb

    raw_mem = os.environ.get("SPICYENTITIES_EXPORT_DUCKDB_MEMORY_LIMIT")
    if raw_mem is None or raw_mem == "":
        mem_limit = "4GB"
    else:
        mem_limit = raw_mem.strip()
        if not _EXPORT_DUCKDB_SIZE_RE.fullmatch(mem_limit):
            raise ValueError(
                "SPICYENTITIES_EXPORT_DUCKDB_MEMORY_LIMIT must be a valid DuckDB byte size "
                f"(e.g. '4GB', '512MB'), got {raw_mem!r}"
            )
    clean_temp = _validate_local_path_no_symlinks(
        temp_dir, label="export DuckDB temp_dir", expect_dir=True
    )
    clean_temp.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(
        ":memory:",
        config={
            "threads": 1,
            "memory_limit": mem_limit,
            "temp_directory": str(clean_temp),
            "preserve_insertion_order": False,
        },
    )


def _filter_space_separated_ids_duckdb(
    con: Any,
    table: pa.Table,
    column: str,
    allowed_parquet_paths: Sequence[tuple[Path, str]],
) -> pa.Table:
    """Keep rows where `column` is NULL/blank or every whitespace-delimited ID token exists in `allowed_parquet_paths`."""
    if column not in table.column_names or table.num_rows == 0:
        return table
    col = table[column]
    if col.null_count == table.num_rows:
        return table
    if not allowed_parquet_paths:
        # No allowed IDs -> keep only NULL/blank rows
        s_col = _as_string_col(col)
        keep_mask = pc.or_kleene(pc.is_null(s_col), pc.equal(pc.utf8_length(pc.utf8_trim_whitespace(s_col)), 0))
        return table.filter(keep_mask)

    union_parts: list[str] = []
    params: list[str] = []
    for p, id_col in allowed_parquet_paths:
        union_parts.append(f"SELECT CAST({id_col} AS VARCHAR) AS id FROM read_parquet(?, hive_partitioning=false)")
        params.append(str(p))
    allowed_sql = " UNION ALL ".join(union_parts)

    proj = pa.table(
        {
            "_rid": pa.array(range(table.num_rows), type=pa.int64()),
            "_val": _as_string_col(col),
        }
    )
    con.register("_ss_input", proj)
    try:
        bad_tbl = con.execute(
            f"""
            WITH allowed AS ({allowed_sql}),
            tokens AS (
                SELECT _rid, unnest(string_split_regex(trim(_val), '\\s+')) AS tok
                FROM _ss_input
                WHERE _val IS NOT NULL AND trim(_val) <> ''
            )
            SELECT DISTINCT t._rid
            FROM tokens t
            WHERE t.tok <> ''
              AND NOT EXISTS (SELECT 1 FROM allowed a WHERE a.id = t.tok)
            """,
            params,
        ).to_arrow_table()
    finally:
        con.unregister("_ss_input")

    if bad_tbl.num_rows == 0:
        return table
    bad_rids = bad_tbl["_rid"].combine_chunks()
    keep_mask = pc.invert(pc.is_in(pa.array(range(table.num_rows), type=pa.int64()), value_set=bad_rids))
    return table.filter(keep_mask)


def _normalize_parquet_paths(source: Path | Sequence[Path]) -> list[Path]:
    if isinstance(source, Path):
        return [source]
    paths = [Path(p) for p in source]
    if not paths:
        raise ValueError("Expected at least one Parquet path")
    return paths


def _register_duckdb_parquet_view(
    con: Any,
    view_name: str,
    raw_name: str,
    paths: Sequence[Path],
) -> bool:
    """Bind 1+ literal Parquet paths to a DuckDB TEMP VIEW without glob metacharacter expansion."""
    import pyarrow.dataset as ds

    if any(any(ch in _GLOB_METACHARS for ch in p.as_posix()) for p in paths):
        con.register(raw_name, ds.dataset([p.as_posix() for p in paths], format="parquet"))
        con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT * FROM {raw_name}")
        return True
    quoted = ", ".join("'" + p.as_posix().replace("'", "''") + "'" for p in paths)
    src_sql = f"read_parquet({quoted}, hive_partitioning=false)" if len(paths) == 1 else f"read_parquet([{quoted}], hive_partitioning=false)"
    con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT * FROM {src_sql}")
    return False


def _filter_judgements_by_identifiers_duckdb(
    con: Any,
    ej_pub: pa.Table,
    ident_parquet: Path | Sequence[Path],
) -> pa.Table:
    """Stream-filter `entity_judgements` against publishable `entity_identifiers` Parquet file(s) via DuckDB SQL."""
    req_ej = {
        "entity_kind",
        "left_source_system",
        "left_source_identifier",
        "right_source_system",
        "right_source_identifier",
    }
    if ej_pub.num_rows == 0 or not (req_ej <= set(ej_pub.column_names)):
        return ej_pub
    ident_paths = _normalize_parquet_paths(ident_parquet)
    ident_cols = set(pq.ParquetFile(ident_paths[0]).schema_arrow.names)
    if not ({"entity_kind", "source_system", "source_identifier"} <= ident_cols):
        return ej_pub.slice(0, 0)

    proj = pa.table(
        {
            "_rid": pa.array(range(ej_pub.num_rows), type=pa.int64()),
            "entity_kind": _as_string_col(ej_pub["entity_kind"]),
            "left_source_system": _as_string_col(ej_pub["left_source_system"]),
            "left_source_identifier": _as_string_col(ej_pub["left_source_identifier"]),
            "right_source_system": _as_string_col(ej_pub["right_source_system"]),
            "right_source_identifier": _as_string_col(ej_pub["right_source_identifier"]),
        }
    )
    con.register("_ej_input", proj)
    reg_raw = _register_duckdb_parquet_view(con, "_ej_ident_src", "_ej_ident_raw", ident_paths)
    try:
        keep_tbl = con.execute(
            """
            WITH idents AS (
                SELECT DISTINCT
                    CAST(entity_kind AS VARCHAR) AS ek,
                    CAST(source_system AS VARCHAR) AS ss,
                    CAST(source_identifier AS VARCHAR) AS si
                FROM _ej_ident_src
            )
            SELECT j._rid
            FROM _ej_input j
            WHERE EXISTS (
                SELECT 1 FROM idents li
                WHERE li.ek IS NOT DISTINCT FROM j.entity_kind
                  AND li.ss IS NOT DISTINCT FROM j.left_source_system
                  AND li.si IS NOT DISTINCT FROM j.left_source_identifier
            )
              AND EXISTS (
                SELECT 1 FROM idents ri
                WHERE ri.ek IS NOT DISTINCT FROM j.entity_kind
                  AND ri.ss IS NOT DISTINCT FROM j.right_source_system
                  AND ri.si IS NOT DISTINCT FROM j.right_source_identifier
            )
            ORDER BY j._rid
            """,
        ).to_arrow_table()
    finally:
        con.execute("DROP VIEW IF EXISTS _ej_ident_src")
        if reg_raw:
            con.unregister("_ej_ident_raw")
        con.unregister("_ej_input")

    if keep_tbl.num_rows == ej_pub.num_rows:
        return ej_pub
    return ej_pub.take(keep_tbl["_rid"].combine_chunks())


def _filter_witness_decisions_by_identifiers_duckdb(
    con: Any,
    wd_pub: pa.Table,
    ident_parquet: Path | Sequence[Path],
) -> pa.Table:
    """Stream-filter `witness_appearance_decisions` against publishable `entity_identifiers` Parquet file(s) via DuckDB SQL."""
    if wd_pub.num_rows == 0 or "witness_key" not in wd_pub.column_names:
        return wd_pub
    ident_paths = _normalize_parquet_paths(ident_parquet)
    ident_cols = set(pq.ParquetFile(ident_paths[0]).schema_arrow.names)
    if not ({"entity_kind", "source_system", "source_identifier"} <= ident_cols):
        return wd_pub.slice(0, 0)

    lob_col = (
        _as_string_col(wd_pub["lda_lobbyist_id"])
        if "lda_lobbyist_id" in wd_pub.column_names
        else pa.nulls(wd_pub.num_rows, type=pa.string())
    )
    proj = pa.table(
        {
            "_rid": pa.array(range(wd_pub.num_rows), type=pa.int64()),
            "witness_key": _as_string_col(wd_pub["witness_key"]),
            "lda_lobbyist_id": lob_col,
        }
    )
    con.register("_wd_input", proj)
    reg_raw = _register_duckdb_parquet_view(con, "_wd_ident_src", "_wd_ident_raw", ident_paths)
    try:
        keep_tbl = con.execute(
            """
            WITH wkeys AS (
                SELECT DISTINCT CAST(source_identifier AS VARCHAR) AS k
                FROM _wd_ident_src
                WHERE source_system = 'ct_witness_appearance'
            ),
            lids AS (
                SELECT DISTINCT CAST(source_identifier AS VARCHAR) AS k
                FROM _wd_ident_src
                WHERE source_system = 'lda_lobbyist'
            )
            SELECT w._rid
            FROM _wd_input w
            WHERE EXISTS (SELECT 1 FROM wkeys wk WHERE wk.k IS NOT DISTINCT FROM w.witness_key)
              AND (
                w.lda_lobbyist_id IS NULL
                OR EXISTS (SELECT 1 FROM lids lk WHERE lk.k IS NOT DISTINCT FROM w.lda_lobbyist_id)
              )
            ORDER BY w._rid
            """,
        ).to_arrow_table()
    finally:
        con.execute("DROP VIEW IF EXISTS _wd_ident_src")
        if reg_raw:
            con.unregister("_wd_ident_raw")
        con.unregister("_wd_input")

    if keep_tbl.num_rows == wd_pub.num_rows:
        return wd_pub
    return wd_pub.take(keep_tbl["_rid"].combine_chunks())


def _filter_space_separated_ids(table: pa.Table, column: str, allowed_set: set[str]) -> pa.Table:
    """Keep rows where `column` is NULL or every whitespace-delimited ID token belongs to `allowed_set`."""
    if column not in table.column_names or table.num_rows == 0:
        return table
    vals = table[column].to_pylist()
    keep = [
        True if (v is None or not str(v).strip()) else all(tok in allowed_set for tok in str(v).split())
        for v in vals
    ]
    if all(keep):
        return table
    return table.filter(pa.array(keep, type=pa.bool_()))


def _matches_any_glob(value: str, patterns: Sequence[str]) -> bool:
    low = value.lower()
    return any(fnmatch.fnmatchcase(low, pat.replace("%", "*").lower()) for pat in patterns)


def _locator_table_name(locator: str) -> str:
    """Extract the table/dataset segment from an evidence locator (mirrors `guards._LOCATOR_TABLE`)."""
    low = locator.lower().strip()
    m_seed = re.match(r"^seed:([a-z0-9_-]+)(?:#.*)?$", low, re.S)
    if m_seed:
        return m_seed.group(1).replace("-", "_")
    m_pub = re.match(r"^[a-z][a-z-]*:([a-z0-9_-]+)@.*$", low, re.S)
    if m_pub:
        return m_pub.group(1).replace("-", "_")
    return low.replace("-", "_")


def _relationship_statutory_violations(table: pa.Table, label: str) -> list[str]:
    """Check relationship rows for statutorily forbidden predicates, asserters, or locators."""
    violations: list[str] = []
    if table.num_rows == 0:
        return violations
    cols = set(table.column_names)
    pred_col = "relationship_type" if "relationship_type" in cols else ("predicate" if "predicate" in cols else None)
    if pred_col is not None:
        distinct_preds = pc.unique(table[pred_col]).to_pylist()
        for pred in distinct_preds:
            if pred is None:
                violations.append(f"{label}: NULL {pred_col} value present")
                continue
            pred_s = str(pred)
            if pred_s not in ALLOWED_RELATIONSHIP_TYPES or _matches_any_glob(pred_s, FORBIDDEN_PREDICATE_PATTERNS):
                violations.append(f"{label}: forbidden or unregistered relationship predicate {pred_s!r}")

    if "asserted_by" in cols:
        for asserter_str in pc.unique(table["asserted_by"]).to_pylist():
            if asserter_str is None:
                continue
            for part in str(asserter_str).split(";"):
                tok = part.strip()
                if tok and _matches_any_glob(tok, FORBIDDEN_ASSERTER_PATTERNS):
                    violations.append(f"{label}: statutorily forbidden asserted_by {tok!r}")

    if "asserted_by" in cols and ("subject_system" in cols or "object_system" in cols):
        ab_col = table["asserted_by"]
        if ab_col.null_count < table.num_rows:
            is_fec = pc.fill_null(pc.match_substring(pc.utf8_lower(_as_string_col(ab_col)), "fec:"), False)
            pm_masks = [
                pc.fill_null(pc.equal(_as_string_col(table[c]), "person_mention"), False)
                for c in ("subject_system", "object_system")
                if c in cols and table[c].null_count < table.num_rows
            ]
            if pm_masks:
                has_pm = pm_masks[0] if len(pm_masks) == 1 else pc.or_(pm_masks[0], pm_masks[1])
                if pc.any(pc.and_(is_fec, has_pm)).as_py():
                    violations.append(f"{label}: FEC edge with person_mention endpoint (52 U.S.C. 30111(a)(4))")

    checked: set[str] = set()

    def check_locator(loc: str) -> None:
        tbl_name = _locator_table_name(loc)
        if tbl_name in checked:
            return
        checked.add(tbl_name)
        if _matches_any_glob(tbl_name, CONTRIBUTION_TABLE_PATTERNS):
            violations.append(f"{label}: contribution evidence_locator {loc!r} (52 U.S.C. 30111(a)(4))")
        if _matches_any_glob(tbl_name, DISCLOSURE_TABLE_PATTERNS):
            violations.append(f"{label}: financial disclosure evidence_locator {loc!r} (5 U.S.C. 13107)")

    if "evidence_locator" in cols:
        for loc in pc.unique(table["evidence_locator"]).to_pylist():
            if loc is not None:
                check_locator(str(loc))

    return violations


def _relationship_episode_parity_violations(pr_tbl: pa.Table, ep_tbl: pa.Table) -> list[str]:
    """Verify cross-table key, (relationship_key, asserted_by), and episode_count parity."""
    violations: list[str] = []
    if "relationship_key" not in pr_tbl.column_names:
        return [
            "projected_relationships.parquet missing required 'relationship_key' column for episode FK check"
        ]
    if "relationship_key" not in ep_tbl.column_names:
        return violations

    pr_keys_raw = _as_string_col(pr_tbl["relationship_key"])
    ep_keys_raw = _as_string_col(ep_tbl["relationship_key"])
    if pr_keys_raw.null_count > 0:
        violations.append("projected_relationships.parquet contains NULL relationship_key values")
    if ep_keys_raw.null_count > 0:
        violations.append("relationship_episodes.parquet contains NULL relationship_key values")
    pr_keys_arr = pc.unique(pc.drop_null(pr_keys_raw))
    ep_keys_arr = pc.unique(pc.drop_null(ep_keys_raw))
    if len(ep_keys_arr) > 0:
        orphan_ep_mask = pc.invert(pc.is_in(ep_keys_arr, value_set=pr_keys_arr))
        if pc.any(orphan_ep_mask).as_py():
            orphan_keys = sorted(ep_keys_arr.filter(orphan_ep_mask).to_pylist())
            violations.append(
                f"relationship_episodes.parquet references relationship_key(s) absent from "
                f"projected_relationships.parquet: {orphan_keys[:5]}"
            )
    if len(pr_keys_arr) > 0:
        missing_ep_mask = pc.invert(pc.is_in(pr_keys_arr, value_set=ep_keys_arr))
        if pc.any(missing_ep_mask).as_py():
            missing_keys = sorted(pr_keys_arr.filter(missing_ep_mask).to_pylist())
            violations.append(
                f"projected_relationships.parquet has relationship_key(s) with no matching row in "
                f"relationship_episodes.parquet: {missing_keys[:5]}"
            )

    # Cross-table (relationship_key, asserted_by) parity: every episode asserter must appear
    # in its parent projected_relationships.asserted_by semicolon-delimited set (and vice versa).
    if "asserted_by" in pr_tbl.column_names and "asserted_by" in ep_tbl.column_names:
        ep_ab_trim = pc.utf8_trim_whitespace(_as_string_col(ep_tbl["asserted_by"]))
        if ep_tbl.num_rows > 0:
            bad_ep_ab = pc.or_kleene(pc.is_null(ep_ab_trim), pc.equal(ep_ab_trim, ""))
            if pc.any(bad_ep_ab).as_py():
                violations.append("relationship_episodes.parquet contains NULL or blank asserted_by values")

        pr_ab_raw = _as_string_col(pr_tbl["asserted_by"])
        if pr_tbl.num_rows > 0:
            pr_ab_trim = pc.utf8_trim_whitespace(pr_ab_raw)
            bad_pr_ab = pc.or_kleene(pc.is_null(pr_ab_trim), pc.equal(pr_ab_trim, ""))
            if pc.any(bad_pr_ab).as_py():
                violations.append("projected_relationships.parquet contains NULL or blank asserted_by values")

        if pr_tbl.num_rows > 0 or ep_tbl.num_rows > 0:
            ab_list = pc.split_pattern(pr_ab_raw, ";")
            flat_ab = pc.utf8_trim_whitespace(pc.list_flatten(ab_list))
            parent_idx = pc.list_parent_indices(ab_list)
            parent_keys = pc.take(pr_keys_raw, parent_idx)
            valid_parent_pair = pc.and_kleene(
                pc.is_valid(parent_keys),
                pc.and_kleene(pc.is_valid(flat_ab), pc.not_equal(flat_ab, "")),
            )
            allowed_pairs = pc.unique(
                pc.binary_join_element_wise(
                    parent_keys.filter(valid_parent_pair),
                    flat_ab.filter(valid_parent_pair),
                    "\x1f",
                )
            )
            valid_ep_pair = pc.and_kleene(
                pc.is_valid(ep_keys_raw),
                pc.and_kleene(pc.is_valid(ep_ab_trim), pc.not_equal(ep_ab_trim, "")),
            )
            ep_pairs = pc.unique(
                pc.binary_join_element_wise(
                    ep_keys_raw.filter(valid_ep_pair),
                    ep_ab_trim.filter(valid_ep_pair),
                    "\x1f",
                )
            )
            if len(ep_pairs) > 0:
                unlisted_mask = pc.invert(pc.is_in(ep_pairs, value_set=allowed_pairs))
                if pc.any(unlisted_mask).as_py():
                    samples = [
                        tuple(item.split("\x1f", 1))
                        for item in sorted(ep_pairs.filter(unlisted_mask).to_pylist())[:5]
                    ]
                    violations.append(
                        f"relationship_episodes.parquet has unlisted episode asserter(s) absent from "
                        f"projected_relationships.asserted_by: {samples}"
                    )
            if len(allowed_pairs) > 0:
                missing_asserter_mask = pc.invert(pc.is_in(allowed_pairs, value_set=ep_pairs))
                if pc.any(missing_asserter_mask).as_py():
                    samples = [
                        tuple(item.split("\x1f", 1))
                        for item in sorted(allowed_pairs.filter(missing_asserter_mask).to_pylist())[:5]
                    ]
                    violations.append(
                        f"projected_relationships.parquet lists asserted_by value(s) absent from "
                        f"relationship_episodes.parquet: {samples}"
                    )

    # Per-key episode_count parity between projected_relationships and relationship_episodes.
    if "episode_count" in pr_tbl.column_names and pr_tbl.num_rows > 0:
        pr_ec = pr_tbl["episode_count"]
        bad_ec = pc.or_kleene(pc.is_null(pr_ec), pc.less(pr_ec, 1))
        if pc.any(bad_ec).as_py():
            violations.append("projected_relationships.parquet contains NULL or < 1 episode_count values")
        valid_pr_mask = pc.and_kleene(pc.is_valid(pr_keys_raw), pc.is_valid(pr_ec))
        pr_counts_tbl = pa.table(
            {
                "relationship_key": pr_keys_raw.filter(valid_pr_mask),
                "episode_count": pr_ec.filter(valid_pr_mask).cast(pa.int64()),
            }
        )
        ep_valid_keys = ep_keys_raw.filter(pc.is_valid(ep_keys_raw))
        if len(ep_valid_keys) > 0:
            ep_counts_tbl = (
                pa.table({"relationship_key": ep_valid_keys})
                .group_by("relationship_key")
                .aggregate([("relationship_key", "count")])
            )
            joined = pr_counts_tbl.join(ep_counts_tbl, keys="relationship_key", join_type="left outer")
            actual_col = joined["relationship_key_count"]
            mismatch = pc.or_kleene(pc.is_null(actual_col), pc.not_equal(joined["episode_count"], actual_col))
            if pc.any(mismatch).as_py():
                bad_rows = joined.filter(mismatch).slice(0, 5).to_pylist()
                details = [
                    f"{r['relationship_key']} (expected={r['episode_count']}, actual={r['relationship_key_count'] or 0})"
                    for r in bad_rows
                ]
                violations.append(
                    f"projected_relationships.episode_count disagrees with relationship_episodes.parquet: {details}"
                )
        elif pr_counts_tbl.num_rows > 0:
            violations.append(
                "projected_relationships.episode_count disagrees with empty relationship_episodes.parquet"
            )

    return violations


def _build_duckdb_examples(
    base_url: str,
    prefix: str,
    *,
    search_entities_filename: str | None = None,
) -> list[dict[str, str]]:
    root_url = f"{base_url.rstrip('/')}/{prefix.strip('/')}"
    examples = [
        {
            "title": "Point lookup of one person by canonical ID (uses Parquet row-group pruning over HTTPS)",
            "sql": (
                f"SELECT * FROM read_parquet('{root_url}/people.parquet') "
                "WHERE person_id = 'person:0000000000000000';"
            ),
        },
        {
            "title": "Resolve a Bioguide ID through entity_identifiers to canonical entity_resolution",
            "sql": (
                f"SELECT i.source_identifier AS bioguide_id, r.entity_id, r.current_entity_id, p.canonical_name "
                f"FROM read_parquet('{root_url}/entity_identifiers.parquet') AS i "
                f"JOIN read_parquet('{root_url}/entity_resolution.parquet') AS r ON r.entity_id = i.person_id "
                f"JOIN read_parquet('{root_url}/people.parquet') AS p ON p.person_id = r.current_entity_id "
                "WHERE i.source_system = 'bioguide' AND i.source_identifier = 'P000197';"
            ),
        },
        {
            "title": "Inspect publishable standing relationships for one organization",
            "sql": (
                f"SELECT relationship_type, subject_entity_id, object_entity_id, valid_from, valid_through, is_current "
                f"FROM read_parquet('{root_url}/projected_relationships.parquet') "
                "WHERE subject_entity_id = 'org:0000000000000000' OR object_entity_id = 'org:0000000000000000';"
            ),
        },
    ]
    if search_entities_filename:
        examples.append(
            {
                "title": "Count unified publishable search_entities rows by source_id",
                "sql": (
                    f"SELECT source_id, count(*) AS rows "
                    f"FROM read_parquet('{root_url}/{SEARCH_ENTITIES_DIR}/{search_entities_filename}') "
                    "GROUP BY source_id ORDER BY source_id;"
                ),
            }
        )
    return examples


def _as_string_col(col: pa.ChunkedArray | pa.Array) -> pa.ChunkedArray | pa.Array:
    """Return `col` as Arrow `string` (avoiding casts when already `pa.string()`)."""
    return col if pa.types.is_string(col.type) else col.cast(pa.string())


def _composite_keys(table: pa.Table, columns: Sequence[str]) -> pa.ChunkedArray | pa.Array:
    """Join string columns with `\\x1f` into a collision-free composite key vector for `pc.is_in`."""
    cols = [_as_string_col(table[c]) for c in columns]
    if len(cols) == 1:
        return cols[0]
    escaped = list(cols)
    for idx in range(len(cols) - 1):
        col = cols[idx]
        if col.null_count < len(col) and pc.any(
            pc.or_kleene(pc.match_substring(col, "\x1f"), pc.match_substring(col, "%"))
        ).as_py():
            escaped[idx] = pc.replace_substring(pc.replace_substring(col, "%", "%25"), "\x1f", "%1F")
    return pc.binary_join_element_wise(*escaped, "\x1f")


def _first_unsorted_row(table: pa.Table, sort_keys: Sequence[str], *, batch_size: int = 65_536) -> int | None:
    """Return the first 0-based row index violating ascending nulls-at-end order on `sort_keys`, or None.

    Uses chunked adjacent PyArrow vector comparisons (bounded O(batch_size) temporary memory) matching
    `table.sort_by([(col, 'ascending', 'at_end') for col in sort_keys])`.
    """
    if batch_size < 2:
        raise ValueError("batch_size must be >= 2")
    n = table.num_rows
    if n <= 1 or not sort_keys:
        return None
    cols: list[pa.ChunkedArray | pa.Array] = []
    for name in sort_keys:
        col = table[name]
        if pa.types.is_dictionary(col.type):
            col = pc.dictionary_decode(col)
        cols.append(col)

    start = 0
    while start < n - 1:
        end = min(start + batch_size, n)
        length = end - start - 1
        tied: pa.Array | None = None
        any_bad: pa.Array | None = None
        for idx, col in enumerate(cols):
            window = col.slice(start, end - start).combine_chunks()
            if window.null_count == len(window) or pa.types.is_null(window.type):
                continue  # all NULLs compare equal: no violation, ties unchanged
            prev = window.slice(0, length)
            curr = window.slice(1, length)
            need_ties = idx + 1 < len(cols)
            if window.null_count == 0:
                col_lt = pc.less(curr, prev)
                col_eq = pc.equal(curr, prev) if need_ties else None
            else:
                prev_null = pc.is_null(prev)
                curr_null = pc.is_null(curr)
                # Nulls belong at end: (prev is NULL and curr is valid) or (both valid and curr < prev).
                col_lt = pc.or_(
                    pc.and_(prev_null, pc.invert(curr_null)),
                    pc.fill_null(pc.less(curr, prev), False),
                )
                col_eq = (
                    pc.or_(
                        pc.and_(prev_null, curr_null),
                        pc.fill_null(pc.equal(curr, prev), False),
                    )
                    if need_ties
                    else None
                )
            bad = col_lt if tied is None else pc.and_(tied, col_lt)
            any_bad = bad if any_bad is None else pc.or_(any_bad, bad)
            if need_ties and col_eq is not None:
                tied = col_eq if tied is None else pc.and_(tied, col_eq)
                if not pc.any(tied).as_py():
                    break
        if any_bad is not None and pc.any(any_bad).as_py():
            return start + pc.index(any_bad, True).as_py() + 1
        start = end - 1
    return None


def _check_sorted_and_stats(
    path: Path,
    table: pa.Table,
    sort_keys: Sequence[str],
    label: str,
    *,
    max_row_group_rows: int = PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = PARQUET_ROW_GROUP_MAX_BYTES,
) -> list[str]:
    """Verify Parquet ZSTD compression, page indexes, bounded row groups, sort-key stats, and row order."""
    violations: list[str] = []
    pf = pq.ParquetFile(path)
    meta = pf.metadata
    if table.num_rows == 0:
        return violations

    active_keys = _active_sort_keys(table, sort_keys)
    active_key_set = set(active_keys)
    schema_names = pf.schema_arrow.names
    # Check compression, page indexes, row-group bounds, and sort-key statistics across row groups
    for rg_idx in range(meta.num_row_groups):
        rg = meta.row_group(rg_idx)
        for col_idx in range(rg.num_columns):
            col_meta = rg.column(col_idx)
            if col_meta.compression != "ZSTD":
                violations.append(
                    f"{label}: row group {rg_idx} column {col_meta.path_in_schema} compression is "
                    f"{col_meta.compression}, expected ZSTD"
                )
                break
        if rg.num_rows > 0:
            for col_idx in range(rg.num_columns):
                col_meta = rg.column(col_idx)
                if not col_meta.has_offset_index:
                    violations.append(
                        f"{label}: row group {rg_idx} column {col_meta.path_in_schema} missing Parquet page index "
                        "(must be written via PyArrow write_page_index=True)"
                    )
                    break
                # PyArrow disables column-index min/max on columns containing >4096-byte strings
                # (kDefaultMaxStatisticsSize), while still emitting has_offset_index=True. Require
                # has_column_index whenever min/max statistics exist or on non-null sort-key columns.
                col_stats = col_meta.statistics if col_meta.is_stats_set else None
                has_min_max = bool(col_stats is not None and col_stats.has_min_max)
                is_non_null_sort_key = (
                    col_meta.path_in_schema in active_key_set
                    and (col_stats is None or col_stats.null_count < rg.num_rows)
                )
                if (has_min_max or is_non_null_sort_key) and not col_meta.has_column_index:
                    violations.append(
                        f"{label}: row group {rg_idx} column {col_meta.path_in_schema} missing Parquet page index "
                        "(must be written via PyArrow write_page_index=True)"
                    )
                    break
        if rg.num_rows > max_row_group_rows:
            violations.append(
                f"{label}: row group {rg_idx} has {rg.num_rows} rows, exceeding ceiling {max_row_group_rows}"
            )
        if rg.num_rows > 1 and rg.total_byte_size > max_row_group_bytes:
            violations.append(
                f"{label}: row group {rg_idx} uncompressed size {rg.total_byte_size} bytes exceeds "
                f"{max_row_group_bytes} bytes"
            )
        for key_col in active_keys:
            if key_col in schema_names:
                c_idx = schema_names.index(key_col)
                c_meta = rg.column(c_idx)
                if not c_meta.is_stats_set or (
                    c_meta.statistics is not None
                    and c_meta.statistics.null_count < rg.num_rows
                    and not c_meta.statistics.has_min_max
                ):
                    violations.append(
                        f"{label}: row group {rg_idx} missing Parquet min/max statistics on sort column {key_col!r}"
                    )

    # Verify non-decreasing sort order (nulls last) on active_keys via vectorized PyArrow compute
    bad_row = _first_unsorted_row(table, active_keys)
    if bad_row is not None:
        violations.append(f"{label}: not sorted ascending on {list(active_keys)} at row {bad_row}")

    return violations


def _audit_search_entities_parquet(
    path: Path,
    *,
    pub_orgs_arr: pa.Array | None = None,
    pub_people_arr: pa.Array | None = None,
    pub_entities_arr: pa.Array | None = None,
    pub_orgs_set: frozenset[str] | set[str] | None = None,
    pub_people_set: frozenset[str] | set[str] | None = None,
    orgs_rows: int,
    people_rows: int,
    labels_rows: int | None,
    identifiers_rows: int | None = None,
    redirects_rows: int | None = None,
    require_zstd_and_sort: bool,
    known_sha256: str | None = None,
    expected_source_id: str | None = None,
    label_override: str | None = None,
) -> tuple[int, list[str]]:
    """Fail-closed streaming privacy, schema, key-uniqueness, and Parquet audit for `search_entities/part-*.parquet`.

    Reads one row group at a time (<= 32,768 rows / <= 32 MiB) so 30M+ row packs never hit PyArrow's
    2 GiB 32-bit string offset overflow or materialize multi-gigabyte tables in RAM, while enforcing
    100% of privacy, encoding, sort-order, and uniqueness invariants fail-closed.
    """
    violations: list[str] = []
    seen_violations: set[str] = set()

    def _add_violation(msg: str) -> None:
        if msg not in seen_violations:
            seen_violations.add(msg)
            violations.append(msg)

    label = label_override or f"{SEARCH_ENTITIES_DIR}/{path.name}"

    m = _SEARCH_PART_FILENAME_RE.fullmatch(path.name)
    if m is None:
        _add_violation(
            f"{label}: filename must match 'part-<sha12>.parquet' content-addressed naming"
        )
    else:
        actual_sha12 = (known_sha256 if known_sha256 is not None else _sha256_file(path))[:12]
        if m.group(1) != actual_sha12:
            _add_violation(
                f"{label}: content-addressed hash prefix {m.group(1)!r} != actual SHA-256 prefix {actual_sha12!r}"
            )

    pf = pq.ParquetFile(path)
    meta = pf.metadata
    schema = pf.schema_arrow
    expected_cols = [f.name for f in SEARCH_ENTITIES_SCHEMA]
    if schema.names != expected_cols:
        _add_violation(f"{label}: columns {schema.names} != expected {expected_cols}")
        return meta.num_rows, violations

    schema_bad = False
    for field in SEARCH_ENTITIES_SCHEMA:
        actual_type = schema.field(field.name).type
        if pa.types.is_list(field.type):
            if not (pa.types.is_list(actual_type) and pa.types.is_string(actual_type.value_type)):
                _add_violation(f"{label}: column {field.name!r} has type {actual_type}, expected list<string>")
                schema_bad = True
        elif pa.types.is_integer(field.type):
            if not pa.types.is_integer(actual_type):
                _add_violation(f"{label}: column {field.name!r} has type {actual_type}, expected integer")
                schema_bad = True
        elif not pa.types.is_string(actual_type):
            _add_violation(f"{label}: column {field.name!r} has type {actual_type}, expected string")
            schema_bad = True
    if schema_bad:
        return meta.num_rows, violations

    n = meta.num_rows
    if n > 0:
        if require_zstd_and_sort:
            active_key_set = set(SEARCH_ENTITIES_SORT_KEYS)
            schema_names = schema.names
            for rg_idx in range(meta.num_row_groups):
                rg = meta.row_group(rg_idx)
                for col_idx in range(rg.num_columns):
                    col_meta = rg.column(col_idx)
                    if col_meta.compression != "ZSTD":
                        _add_violation(
                            f"{label}: row group {rg_idx} column {col_meta.path_in_schema} compression is "
                            f"{col_meta.compression}, expected ZSTD"
                        )
                        break
                if rg.num_rows > 0:
                    for col_idx in range(rg.num_columns):
                        col_meta = rg.column(col_idx)
                        if not col_meta.has_offset_index:
                            _add_violation(
                                f"{label}: row group {rg_idx} column {col_meta.path_in_schema} missing Parquet page index "
                                "(must be written via PyArrow write_page_index=True)"
                            )
                            break
                        col_stats = col_meta.statistics if col_meta.is_stats_set else None
                        has_min_max = bool(col_stats is not None and col_stats.has_min_max)
                        is_non_null_sort_key = (
                            col_meta.path_in_schema in active_key_set
                            and (col_stats is None or col_stats.null_count < rg.num_rows)
                        )
                        if (has_min_max or is_non_null_sort_key) and not col_meta.has_column_index:
                            _add_violation(
                                f"{label}: row group {rg_idx} column {col_meta.path_in_schema} missing Parquet page index "
                                "(must be written via PyArrow write_page_index=True)"
                            )
                            break
                if rg.num_rows > SEARCH_PARQUET_ROW_GROUP_SIZE:
                    _add_violation(
                        f"{label}: row group {rg_idx} has {rg.num_rows} rows, exceeding ceiling {SEARCH_PARQUET_ROW_GROUP_SIZE}"
                    )
                if rg.num_rows > 1 and rg.total_byte_size > SEARCH_PARQUET_ROW_GROUP_MAX_BYTES:
                    _add_violation(
                        f"{label}: row group {rg_idx} uncompressed size {rg.total_byte_size} bytes exceeds "
                        f"{SEARCH_PARQUET_ROW_GROUP_MAX_BYTES} bytes"
                    )
                for key_col in SEARCH_ENTITIES_SORT_KEYS:
                    if key_col in schema_names:
                        c_idx = schema_names.index(key_col)
                        c_meta = rg.column(c_idx)
                        if not c_meta.is_stats_set or (
                            c_meta.statistics is not None
                            and c_meta.statistics.null_count < rg.num_rows
                            and not c_meta.statistics.has_min_max
                        ):
                            _add_violation(
                                f"{label}: row group {rg_idx} missing Parquet min/max statistics on sort column {key_col!r}"
                            )

        held_members = pa.array([f"person@ct_witness_appearance@{key}" for key in WITNESS_REVISION_HOLDS])
        held_tokens = pa.array(
            [token for key in WITNESS_REVISION_HOLDS for token in (key, f"ct_witness_appearance:{key}")]
        )

        distinct_sids: set[str] = set()
        any_null_sid = False
        any_null_mk = False
        org_count = ppl_count = lbl_count = id_count = rd_count = 0
        bad_sort_row: int | None = None
        dup_key_found = False
        prev_last_key: tuple[str, str] | None = None
        row_offset = 0

        # Buffer compact entity_id arrays up to 2M rows before pc.is_in() so we don't rebuild the
        # 10M-element Arrow hash set 1,000+ times across row groups.
        _ISIN_FLUSH_ROWS = 2_000_000
        org_eid_buf: list[pa.Array] = []
        org_eid_buf_n = 0
        ppl_eid_buf: list[pa.Array] = []
        ppl_eid_buf_n = 0
        lbl_eid_buf: list[pa.Array] = []
        lbl_eid_buf_n = 0
        id_eid_buf: list[pa.Array] = []
        id_eid_buf_n = 0
        rd_eid_buf: list[pa.Array] = []
        rd_eid_buf_n = 0
        rd_cur_buf: list[pa.Array] = []
        rd_cur_buf_n = 0

        def _flush_isin(
            buf: list[pa.Array],
            allowed_arr: pa.Array | None,
            msg_prefix: str,
            *,
            allowed_sets: tuple[frozenset[str] | set[str], ...] | None = None,
            include_sample: bool = True,
        ) -> None:
            if not buf:
                return
            if allowed_sets is not None:
                bad_list: list[str] = []
                if len(allowed_sets) == 1:
                    s0 = allowed_sets[0]
                    for part in buf:
                        for v in part.to_pylist():
                            if v not in s0:
                                bad_list.append(v)
                else:
                    s0, s1 = allowed_sets
                    for part in buf:
                        for v in part.to_pylist():
                            if v not in s0 and v not in s1:
                                bad_list.append(v)
                if bad_list:
                    if include_sample:
                        _add_violation(f"{label}: {msg_prefix}: {sorted(set(bad_list))[:5]}")
                    else:
                        _add_violation(f"{label}: {msg_prefix}")
                buf.clear()
                return
            assert allowed_arr is not None
            arr = pa.concat_arrays(buf) if len(buf) > 1 else buf[0]
            bad_mask = pc.invert(pc.is_in(arr, value_set=allowed_arr))
            if pc.any(bad_mask).as_py():
                if include_sample:
                    bad = sorted(pc.unique(pc.filter(arr, bad_mask)).to_pylist())[:5]
                    _add_violation(f"{label}: {msg_prefix}: {bad}")
                else:
                    _add_violation(f"{label}: {msg_prefix}")
            buf.clear()

        orgs_sets = (pub_orgs_set,) if pub_orgs_set is not None else None
        people_sets = (pub_people_set,) if pub_people_set is not None else None
        entities_sets = (
            (pub_orgs_set, pub_people_set)
            if (pub_orgs_set is not None and pub_people_set is not None)
            else None
        )

        for rg_idx in range(meta.num_row_groups):
            tbl = pf.read_row_group(rg_idx)
            rg_n = tbl.num_rows
            if rg_n == 0:
                continue

            sid = _as_string_col(tbl["source_id"]).combine_chunks()
            mk = _as_string_col(tbl["member_key"]).combine_chunks()
            eid = _as_string_col(tbl["entity_id"]).combine_chunks()

            if (
                pc.any(_held_witness(tbl["source_system"], tbl["source_identifier"])).as_py()
                or pc.any(pc.is_in(mk, value_set=held_members)).as_py()
            ):
                _add_violation(f"{label}: revised witness appearance in public search")

            if sid.null_count > 0:
                any_null_sid = True
                _add_violation(f"{label}: contains NULL source_id values")
            else:
                distinct_sids.update(pc.unique(sid).to_pylist())

            if mk.null_count > 0:
                any_null_mk = True
                _add_violation(f"{label}: contains NULL member_key values")
            else:
                mk_lens = pc.utf8_length(mk)
                mk_trim_lens = pc.utf8_length(pc.utf8_trim_whitespace(mk))
                if pc.any(pc.or_kleene(pc.less(mk_trim_lens, 1), pc.greater(mk_lens, SEARCH_MAX_KEY_CHARS))).as_py():
                    _add_violation(
                        f"{label}: contains blank or over-{SEARCH_MAX_KEY_CHARS}-character member_key"
                    )

            if eid.null_count > 0:
                _add_violation(f"{label}: contains NULL entity_id values")
            else:
                eid_lens = pc.utf8_length(eid)
                if pc.any(pc.or_kleene(pc.less(eid_lens, 1), pc.greater(eid_lens, SEARCH_MAX_KEY_CHARS))).as_py():
                    _add_violation(
                        f"{label}: contains blank or over-{SEARCH_MAX_KEY_CHARS}-character entity_id"
                    )

            # Streaming ascending sort order & adjacent duplicate check across (source_id, member_key)
            if sid.null_count == 0 and mk.null_count == 0:
                first_key = (sid[0].as_py(), mk[0].as_py())
                if prev_last_key is not None:
                    if first_key == prev_last_key:
                        dup_key_found = True
                    elif first_key < prev_last_key and bad_sort_row is None:
                        bad_sort_row = row_offset
                if rg_n > 1:
                    s_prev = sid.slice(0, rg_n - 1)
                    s_curr = sid.slice(1)
                    m_prev = mk.slice(0, rg_n - 1)
                    m_curr = mk.slice(1)
                    s_eq = pc.equal(s_curr, s_prev)
                    out_of_order = pc.or_(pc.less(s_curr, s_prev), pc.and_(s_eq, pc.less(m_curr, m_prev)))
                    if bad_sort_row is None and pc.any(out_of_order).as_py():
                        bad_sort_row = row_offset + pc.index(out_of_order, True).as_py() + 1
                    if not dup_key_found and pc.any(pc.and_(s_eq, pc.equal(m_curr, m_prev))).as_py():
                        dup_key_found = True
                prev_last_key = (sid[rg_n - 1].as_py(), mk[rg_n - 1].as_py())
            elif bad_sort_row is None:
                local_bad = _first_unsorted_row(tbl, SEARCH_ENTITIES_SORT_KEYS)
                if local_bad is not None:
                    bad_sort_row = row_offset + local_bad

            # Per-source privacy & encoding invariants
            if sid.null_count == 0 and eid.null_count == 0 and mk.null_count == 0:
                lbl_col = _as_string_col(tbl["label"]).combine_chunks()
                ek_col = tbl["entity_kinds"].combine_chunks()

                org_mask = pc.equal(sid, "organizations")
                c = int(pc.sum(org_mask).as_py() or 0)
                if c > 0:
                    org_count += c
                    org_eids = pc.filter(eid, org_mask)
                    org_mks = pc.filter(mk, org_mask)
                    org_lbls = pc.filter(lbl_col, org_mask)
                    org_eks = pc.filter(ek_col, org_mask)
                    org_eid_buf.append(org_eids)
                    org_eid_buf_n += c
                    if org_eid_buf_n >= _ISIN_FLUSH_ROWS:
                        _flush_isin(
                            org_eid_buf,
                            pub_orgs_arr,
                            "organizations rows reference non-publishable org_id(s)",
                            allowed_sets=orgs_sets,
                        )
                        org_eid_buf_n = 0
                    if pc.any(pc.not_equal(org_mks, org_eids)).as_py():
                        _add_violation(f"{label}: organizations member_key must equal entity_id (org_id)")
                    if org_lbls.null_count != c:
                        _add_violation(f"{label}: organizations rows must have NULL label")
                    if pc.any(pc.not_equal(pc.list_value_length(org_eks), 1)).as_py() or pc.any(
                        pc.not_equal(pc.list_element(org_eks, 0), "organization")
                    ).as_py():
                        _add_violation(f"{label}: organizations rows must have entity_kinds=['organization']")

                ppl_mask = pc.equal(sid, "people")
                c = int(pc.sum(ppl_mask).as_py() or 0)
                if c > 0:
                    ppl_count += c
                    ppl_eids = pc.filter(eid, ppl_mask)
                    ppl_mks = pc.filter(mk, ppl_mask)
                    ppl_lbls = pc.filter(lbl_col, ppl_mask)
                    ppl_eks = pc.filter(ek_col, ppl_mask)
                    ppl_eid_buf.append(ppl_eids)
                    ppl_eid_buf_n += c
                    if ppl_eid_buf_n >= _ISIN_FLUSH_ROWS:
                        _flush_isin(
                            ppl_eid_buf,
                            pub_people_arr,
                            "people rows reference non-publishable person_id(s)",
                            allowed_sets=people_sets,
                        )
                        ppl_eid_buf_n = 0
                    if pc.any(pc.not_equal(ppl_mks, ppl_eids)).as_py():
                        _add_violation(f"{label}: people member_key must equal entity_id (person_id)")
                    if ppl_lbls.null_count != c:
                        _add_violation(f"{label}: people rows must have NULL label")
                    if pc.any(pc.not_equal(pc.list_value_length(ppl_eks), 1)).as_py() or pc.any(
                        pc.not_equal(pc.list_element(ppl_eks, 0), "person")
                    ).as_py():
                        _add_violation(f"{label}: people rows must have entity_kinds=['person']")

                lbl_mask = pc.equal(sid, "entity_labels")
                c = int(pc.sum(lbl_mask).as_py() or 0)
                if c > 0:
                    lbl_count += c
                    lbl_eids = pc.filter(eid, lbl_mask)
                    lbl_mks = pc.filter(mk, lbl_mask)
                    lbl_eks = pc.filter(ek_col, lbl_mask)
                    lbl_eid_buf.append(lbl_eids)
                    lbl_eid_buf_n += c
                    if lbl_eid_buf_n >= _ISIN_FLUSH_ROWS:
                        _flush_isin(
                            lbl_eid_buf,
                            pub_entities_arr,
                            "entity_labels rows reference non-publishable entity_id(s)",
                            allowed_sets=entities_sets,
                        )
                        lbl_eid_buf_n = 0
                    sp1 = pc.split_pattern(lbl_mks, "@", max_splits=1)
                    sp3 = pc.split_pattern(lbl_mks, "@", max_splits=3)
                    prefix_ok = pc.and_kleene(
                        pc.equal(pc.list_value_length(sp1), 2),
                        pc.and_kleene(
                            pc.equal(pc.list_element(sp1, 0), lbl_eids),
                            pc.equal(pc.list_value_length(sp3), 4),
                        ),
                    )
                    if pc.any(pc.invert(pc.fill_null(prefix_ok, False))).as_py():
                        _add_violation(
                            f"{label}: entity_labels member_key must use '@' delimiter starting with '<entity_id>@' (keyEncoding='at')"
                        )
                    if pc.any(pc.not_equal(pc.list_value_length(lbl_eks), 1)).as_py() or pc.any(
                        pc.not_equal(pc.list_element(lbl_eks, 0), "label")
                    ).as_py():
                        _add_violation(f"{label}: entity_labels rows must have entity_kinds=['label']")
                    lbl_kinds = pc.filter(_as_string_col(tbl["label_kind"]).combine_chunks(), lbl_mask)
                    lbl_norm_kinds = pc.utf8_lower(pc.utf8_trim_whitespace(lbl_kinds))
                    if pc.any(pc.is_in(lbl_norm_kinds, value_set=pa.array(PUBLIC_EXCLUDED_LABEL_KINDS, type=pa.string()))).as_py():
                        _add_violation(
                            f"{label}: matching_alias labels must never be displayed in public search_entities (P5 D6)"
                        )
                if "export_public" in tbl.column_names:
                    if pc.any(pc.invert(_to_fail_closed_bool_array(tbl["export_public"].combine_chunks()))).as_py():
                        _add_violation(
                            f"{label}: export_public=False rows must never appear in public search_entities"
                        )
                if "audience" in tbl.column_names:
                    aud_col = _as_string_col(tbl["audience"]).combine_chunks()
                    if pc.any(pc.or_kleene(pc.is_null(aud_col), pc.not_equal(aud_col, "publishable"))).as_py():
                        _add_violation(
                            f"{label}: non-publishable audience rows must never appear in public search_entities"
                        )

                id_mask = pc.equal(sid, "entity_identifiers")
                c = int(pc.sum(id_mask).as_py() or 0)
                if c > 0:
                    id_count += c
                    id_eids = pc.filter(eid, id_mask)
                    id_mks = pc.filter(mk, id_mask)
                    id_eks = pc.filter(ek_col, id_mask)
                    id_eid_buf.append(id_eids)
                    id_eid_buf_n += c
                    if id_eid_buf_n >= _ISIN_FLUSH_ROWS:
                        _flush_isin(
                            id_eid_buf,
                            pub_entities_arr,
                            "entity_identifiers rows reference non-publishable entity_id(s)",
                            allowed_sets=entities_sets,
                        )
                        id_eid_buf_n = 0
                    id_parts = pc.split_pattern(id_mks, "@")
                    if pc.any(pc.not_equal(pc.list_value_length(id_parts), 3)).as_py():
                        _add_violation(
                            f"{label}: entity_identifiers member_key must have 3 '@' parts (keyEncoding='at')"
                        )
                    if pc.any(pc.not_equal(pc.list_value_length(id_eks), 1)).as_py() or pc.any(
                        pc.not_equal(pc.list_element(id_eks, 0), "identifier")
                    ).as_py():
                        _add_violation(f"{label}: entity_identifiers rows must have entity_kinds=['identifier']")

                rd_mask = pc.equal(sid, "entity_redirects")
                c = int(pc.sum(rd_mask).as_py() or 0)
                if c > 0:
                    rd_count += c
                    rd_eids = pc.filter(eid, rd_mask)
                    rd_mks = pc.filter(mk, rd_mask)
                    rd_eks = pc.filter(ek_col, rd_mask)
                    rd_cur = pc.filter(_as_string_col(tbl["current_id"]).combine_chunks(), rd_mask)
                    rd_eid_buf.append(rd_eids)
                    rd_eid_buf_n += c
                    if rd_cur.null_count > 0:
                        _add_violation(f"{label}: entity_redirects rows reference non-publishable current_id")
                    else:
                        rd_cur_buf.append(rd_cur)
                        rd_cur_buf_n += c
                    if rd_eid_buf_n >= _ISIN_FLUSH_ROWS:
                        _flush_isin(
                            rd_eid_buf,
                            pub_entities_arr,
                            "entity_redirects rows reference non-publishable superseded_id(s)",
                            allowed_sets=entities_sets,
                        )
                        rd_eid_buf_n = 0
                    if rd_cur_buf_n >= _ISIN_FLUSH_ROWS:
                        _flush_isin(
                            rd_cur_buf,
                            pub_entities_arr,
                            "entity_redirects rows reference non-publishable current_id",
                            allowed_sets=entities_sets,
                            include_sample=False,
                        )
                        rd_cur_buf_n = 0
                    if pc.any(pc.not_equal(rd_mks, rd_eids)).as_py():
                        _add_violation(f"{label}: entity_redirects member_key must equal entity_id (superseded_id)")
                    if pc.any(pc.not_equal(pc.list_value_length(rd_eks), 1)).as_py() or pc.any(
                        pc.not_equal(pc.list_element(rd_eks, 0), "redirect")
                    ).as_py():
                        _add_violation(f"{label}: entity_redirects rows must have entity_kinds=['redirect']")

            # Bounded VARCHAR[] plural facet & identifier array validation
            for list_col in ("entity_kinds", "org_kinds", "states", "identifier_schemes", "identifiers"):
                arr = tbl[list_col].combine_chunks()
                if arr.null_count > 0:
                    _add_violation(f"{label}: list column {list_col!r} contains NULL list(s)")
                    continue
                lens = pc.list_value_length(arr)
                if pc.any(pc.greater(lens, SEARCH_MAX_LIST_ELEMENTS)).as_py():
                    _add_violation(f"{label}: list column {list_col!r} exceeds {SEARCH_MAX_LIST_ELEMENTS} elements")
                flat = pc.list_flatten(arr)
                if list_col == "identifiers":
                    if pc.any(pc.is_in(flat, value_set=held_tokens)).as_py():
                        _add_violation(f"{label}: revised witness appearance in search identifiers")
                if len(flat) > 0:
                    if flat.null_count > 0:
                        _add_violation(f"{label}: list column {list_col!r} contains NULL element(s)")
                    else:
                        elens = pc.utf8_length(flat)
                        if pc.any(pc.or_kleene(pc.less(elens, 1), pc.greater(elens, SEARCH_MAX_KEY_CHARS))).as_py():
                            _add_violation(
                                f"{label}: list column {list_col!r} contains element outside 1..{SEARCH_MAX_KEY_CHARS} chars"
                            )

            # Dedicated `identifiers` column must hold entity_id at index 0 on every row
            if eid.null_count == 0:
                ident_arr = tbl["identifiers"].combine_chunks()
                if ident_arr.null_count == 0:
                    if pc.any(pc.less(pc.list_value_length(ident_arr), 1)).as_py() or pc.any(
                        pc.not_equal(pc.list_element(ident_arr, 0), eid)
                    ).as_py():
                        _add_violation(f"{label}: identifiers column must begin with entity_id on every row")

            # Bounded row text bytes (<= 16 MiB per row; row-group scoped so strings never overflow 2 GiB!)
            row_bytes: pa.Array | None = None
            for tcol in ("title", "summary", "body"):
                b = pc.fill_null(pc.binary_length(_as_string_col(tbl[tcol]).combine_chunks()), 0).cast(pa.int64())
                row_bytes = b if row_bytes is None else pc.add(row_bytes, b)
            if row_bytes is not None and pc.any(pc.greater(row_bytes, SEARCH_MAX_ROW_TEXT_BYTES)).as_py():
                _add_violation(f"{label}: row text size exceeds {SEARCH_MAX_ROW_TEXT_BYTES} bytes")

            row_offset += rg_n

        # Flush remaining buffered entity_id membership checks
        _flush_isin(
            org_eid_buf,
            pub_orgs_arr,
            "organizations rows reference non-publishable org_id(s)",
            allowed_sets=orgs_sets,
        )
        _flush_isin(
            ppl_eid_buf,
            pub_people_arr,
            "people rows reference non-publishable person_id(s)",
            allowed_sets=people_sets,
        )
        _flush_isin(
            lbl_eid_buf,
            pub_entities_arr,
            "entity_labels rows reference non-publishable entity_id(s)",
            allowed_sets=entities_sets,
        )
        _flush_isin(
            id_eid_buf,
            pub_entities_arr,
            "entity_identifiers rows reference non-publishable entity_id(s)",
            allowed_sets=entities_sets,
        )
        _flush_isin(
            rd_eid_buf,
            pub_entities_arr,
            "entity_redirects rows reference non-publishable superseded_id(s)",
            allowed_sets=entities_sets,
        )
        _flush_isin(
            rd_cur_buf,
            pub_entities_arr,
            "entity_redirects rows reference non-publishable current_id",
            allowed_sets=entities_sets,
            include_sample=False,
        )

        if not any_null_sid:
            bad_sids = sorted(distinct_sids - SEARCH_ENTITIES_SOURCES)
            if bad_sids:
                _add_violation(f"{label}: unexpected source_id value(s): {bad_sids}")
            if expected_source_id is not None and distinct_sids != {expected_source_id}:
                _add_violation(
                    f"{label}: contains source_id value(s) {sorted(distinct_sids)} != expected {expected_source_id!r}"
                )

        # If keys were out of ascending order and no adjacent duplicate was seen, still verify global
        # uniqueness spillably via DuckDB so unsorted malformed packs can never slip duplicates past.
        if not any_null_sid and not any_null_mk:
            if not dup_key_found and bad_sort_row is not None:
                import duckdb

                with tempfile.TemporaryDirectory(prefix="spicyentities-dup-spill-") as dup_spill_dir:
                    con_dup = duckdb.connect(":memory:", config={"threads": 2})
                    try:
                        con_dup.execute(
                            "SET memory_limit = '512MB'; SET preserve_insertion_order = false; "
                            f"SET temp_directory = '{dup_spill_dir.replace(chr(39), chr(39) * 2)}';"
                        )
                        has_dup = con_dup.execute(
                            "SELECT 1 FROM read_parquet(?, hive_partitioning=false) "
                            "GROUP BY source_id, member_key HAVING COUNT(*) > 1 LIMIT 1",
                            [str(path)],
                        ).fetchone()
                        if has_dup is not None:
                            dup_key_found = True
                    finally:
                        con_dup.close()
            if dup_key_found:
                _add_violation(f"{label}: duplicate (source_id, member_key) identity present")

        if expected_source_id is None and not any_null_sid and not any_null_mk:
            is_ring1_subset = distinct_sids <= SEARCH_ENTITIES_RING1_SOURCES
            if ppl_count != people_rows:
                _add_violation(
                    f"{label}: people row count {ppl_count} != publishable people.parquet {people_rows}"
                )
            if is_ring1_subset:
                if orgs_rows == 0:
                    if org_count != 0:
                        _add_violation(
                            f"{label}: organizations row count {org_count} != publishable organizations.parquet 0"
                        )
                elif org_count <= 0 or org_count > orgs_rows:
                    _add_violation(
                        f"{label}: Ring-1 organizations row count {org_count} outside valid range [1, {orgs_rows}]"
                    )
            else:
                if org_count != orgs_rows:
                    _add_violation(
                        f"{label}: organizations row count {org_count} != publishable organizations.parquet {orgs_rows}"
                    )
                if labels_rows is not None and lbl_count > labels_rows:
                    _add_violation(
                        f"{label}: entity_labels row count {lbl_count} exceeds publishable entity_labels.parquet {labels_rows}"
                    )
                if identifiers_rows is not None and id_count > identifiers_rows:
                    _add_violation(
                        f"{label}: entity_identifiers row count {id_count} exceeds publishable entity_identifiers.parquet {identifiers_rows}"
                    )
                if redirects_rows is not None and rd_count != redirects_rows:
                    _add_violation(
                        f"{label}: entity_redirects row count {rd_count} != publishable entity_redirects.parquet {redirects_rows}"
                    )

        if require_zstd_and_sort and bad_sort_row is not None:
            _add_violation(f"{label}: not sorted ascending on {list(SEARCH_ENTITIES_SORT_KEYS)} at row {bad_sort_row}")
    else:
        if expected_source_id is None:
            if orgs_rows > 0:
                _add_violation(
                    f"{label}: empty search_entities pack missing {orgs_rows} publishable organization row(s)"
                )
            if people_rows > 0:
                _add_violation(
                    f"{label}: empty search_entities pack missing {people_rows} publishable people row(s)"
                )

    return n, violations


def _run_audit_export_dir(
    root: Path,
    *,
    require_zstd_and_sort: bool = True,
    require_search_entities: bool = False,
    known_hashes: Mapping[Path, str] | None = None,
) -> dict[str, Any]:
    """Execute the full PyArrow fail-closed privacy, statutory, and Parquet audit of `root`."""
    parquet_files = sorted(root.rglob("*.parquet"))
    if not parquet_files:
        raise PrivacyAuditError(f"No Parquet files found under export directory {root}")

    violations: list[str] = []
    by_name: dict[str, Path] = {}
    search_parquet_files: list[Path] = []
    v2_table_shards: dict[str, list[tuple[str, str, str, Path]]] = {}
    v2_search_shards: list[tuple[str, str, Path]] = []
    graph_artifact_files: dict[str, Path] = {}
    graph_active_artifact_files: dict[str, Path] = {}
    graph_family_shard_files: dict[str, Path] = {}
    derived_table_files: dict[str, Path] = {}
    _allowed_family_fnames = set(GRAPH_FAMILY_SHARD_FILENAMES.values())
    for path in parquet_files:
        rel = path.relative_to(root)
        rel_posix = rel.as_posix()
        stem = path.stem
        low_stem = stem.lower()
        if low_stem in FORBIDDEN_INTERNAL_TABLES or any(low_stem.startswith(pref) for pref in FORBIDDEN_TABLE_PREFIXES):
            violations.append(f"Forbidden internal/quarantine table present in export: {rel_posix}")
            continue
        if len(rel.parts) == 1 and rel.parts[0] in GRAPH_ARTIFACT_FILENAMES:
            graph_artifact_files[rel.parts[0]] = path
            continue
        if len(rel.parts) == 1 and rel.parts[0] in GRAPH_ACTIVE_ARTIFACT_FILENAMES:
            graph_active_artifact_files[rel.parts[0]] = path
            continue
        if len(rel.parts) == 2 and rel.parts[0] == GRAPH_FAMILY_SHARDS_DIR and rel.parts[1] in _allowed_family_fnames:
            graph_family_shard_files[rel.parts[1]] = path
            continue
        if len(rel.parts) == 1 and rel.parts[0] in DERIVED_TABLE_FILENAMES.values():
            derived_table_files[rel.parts[0]] = path
            continue
        if len(rel.parts) == 2 and rel.parts[0] == SEARCH_ENTITIES_DIR:
            search_parquet_files.append(path)
            continue
        if (
            len(rel.parts) == 4
            and rel.parts[0] == SEARCH_ENTITIES_DIR
            and rel.parts[1].startswith("source_id=")
            and _SHARD_BUCKET_DIR_RE.fullmatch(rel.parts[2])
            and _SEARCH_PART_FILENAME_RE.fullmatch(rel.parts[3])
        ):
            src_val = rel.parts[1].removeprefix("source_id=")
            if src_val not in SEARCH_ENTITIES_SOURCES:
                violations.append(f"Disallowed search_entities shard source_id={src_val!r}: {rel_posix}")
            else:
                v2_search_shards.append((src_val, rel.parts[2].removeprefix("shard_bucket="), path))
            continue
        if (
            len(rel.parts) == 3
            and rel.parts[0] in SHARDED_TABLE_PARTITION_COLUMNS
            and _SHARD_BUCKET_DIR_RE.fullmatch(rel.parts[1])
            and _SEARCH_PART_FILENAME_RE.fullmatch(rel.parts[2])
        ):
            v2_table_shards.setdefault(rel.parts[0], []).append(
                ("", "", rel.parts[1].removeprefix("shard_bucket="), path)
            )
            continue
        if (
            len(rel.parts) == 4
            and rel.parts[0] in SHARDED_TABLE_PARTITION_COLUMNS
            and _SHARD_BUCKET_DIR_RE.fullmatch(rel.parts[2])
            and _SEARCH_PART_FILENAME_RE.fullmatch(rel.parts[3])
        ):
            dom_col = SHARDED_TABLE_PARTITION_COLUMNS[rel.parts[0]]
            prefix_eq = f"{dom_col}="
            if rel.parts[1].startswith(prefix_eq):
                dom_val = rel.parts[1].removeprefix(prefix_eq)
                if _SAFE_PARTITION_VAL_RE.fullmatch(dom_val):
                    v2_table_shards.setdefault(rel.parts[0], []).append(
                        (dom_col, dom_val, rel.parts[2].removeprefix("shard_bucket="), path)
                    )
                    continue
        if len(rel.parts) != 1:
            violations.append(f"Unexpected nested Parquet file in export: {rel_posix}")
            continue
        if stem in by_name:
            violations.append(f"Duplicate Parquet table {stem!r} found at {rel_posix}")
            continue
        by_name[stem] = path

    if len(search_parquet_files) > 1:
        violations.append(
            f"Multiple Parquet shards found under {SEARCH_ENTITIES_DIR}/: "
            + ", ".join(p.name for p in search_parquet_files)
        )
    search_parquet_path: Path | None = search_parquet_files[0] if len(search_parquet_files) == 1 else None
    if search_parquet_path is None and not v2_search_shards and (require_search_entities or (root / SEARCH_ENTITIES_DIR).exists()):
        violations.append(f"Missing required unified search pack under {SEARCH_ENTITIES_DIR}/part-<sha12>.parquet")

    if "people" not in by_name:
        violations.append("Missing required publishable spine table: people.parquet")
    if "organizations" not in by_name and "organizations" not in v2_table_shards:
        violations.append("Missing required publishable spine table: organizations.parquet")
    if violations:
        raise PrivacyAuditError("Privacy audit failed:\n- " + "\n- ".join(violations))

    # Load all tables with PyArrow (including v2-only sharded tables when emit_legacy_v1=False).
    tables: dict[str, pa.Table] = {name: pq.read_table(path) for name, path in by_name.items()}
    v2_only_tables: set[str] = set()
    for tname, shard_items in sorted(v2_table_shards.items()):
        if tname not in tables and tname in PUBLIC_TABLE_MAP:
            shard_tables = [pq.read_table(sp) for _, _, _, sp in shard_items]
            if shard_tables:
                first_schema = shard_tables[0].schema.remove_metadata()
                if all(st.schema.remove_metadata() == first_schema for st in shard_tables[1:]):
                    tables[tname] = pa.concat_tables(shard_tables)
                    v2_only_tables.add(tname)
                else:
                    violations.append(f"v2-only sharded table {tname!r} has inconsistent shard schemas")
    if "people" not in tables or "organizations" not in tables:
        raise PrivacyAuditError("Privacy audit failed:\n- " + "\n- ".join(violations))

    # 1. Universal audience check: ZERO non-'publishable' rows in ANY table carrying an `audience` column
    for name, tbl in tables.items():
        if "audience" in tbl.column_names and tbl.num_rows > 0:
            non_pub = tbl.filter(
                pc.or_kleene(pc.is_null(tbl["audience"]), pc.not_equal(tbl["audience"], "publishable"))
            )
            if non_pub.num_rows > 0:
                bad_vals = sorted({str(v) for v in pc.unique(non_pub["audience"]).to_pylist()})
                violations.append(
                    f"{name}.parquet contains {non_pub.num_rows} row(s) with audience != 'publishable' ({bad_vals})"
                )

    # 2. Build authoritative exported publishable entity ID sets from people + organizations (vectorized Arrow)
    people_tbl = tables["people"]
    orgs_tbl = tables["organizations"]
    people_id_col = _as_string_col(people_tbl["person_id"])
    orgs_id_col = _as_string_col(orgs_tbl["org_id"])
    pub_people_arr = pc.unique(pc.drop_null(people_id_col))
    pub_orgs_arr = pc.unique(pc.drop_null(orgs_id_col))
    if people_id_col.null_count > 0 or len(pub_people_arr) != people_tbl.num_rows:
        violations.append("people.parquet contains NULL or duplicate person_id values")
    if orgs_id_col.null_count > 0 or len(pub_orgs_arr) != orgs_tbl.num_rows:
        violations.append("organizations.parquet contains NULL or duplicate org_id values")
    pub_entities_arr = pc.unique(pa.chunked_array([pub_people_arr, pub_orgs_arr]))

    if "parent_org_id" in orgs_tbl.column_names and orgs_tbl.num_rows > 0:
        pcol = orgs_tbl["parent_org_id"]
        if pcol.null_count < orgs_tbl.num_rows:
            pcol_s = _as_string_col(pcol)
            bad_mask = pc.and_kleene(pc.is_valid(pcol_s), pc.invert(pc.is_in(pcol_s, value_set=pub_orgs_arr)))
            if pc.any(bad_mask).as_py():
                bad_parents = pc.unique(pcol_s.filter(bad_mask)).to_pylist()
                violations.append(
                    f"organizations.parquet references {len(bad_parents)} non-publishable parent_org_id(s): "
                    f"{sorted(bad_parents)[:5]}"
                )

    # Helper to verify an entity-ID column against an allowed Arrow value set
    def check_id_col(name: str, tbl: pa.Table, col: str, allowed: pa.Array, *, allow_null: bool = False) -> None:
        if col not in tbl.column_names or tbl.num_rows == 0:
            return
        arr = tbl[col]
        if not allow_null and arr.null_count > 0:
            violations.append(f"{name}.parquet has NULL values in required ID column {col!r}")
        if arr.null_count == tbl.num_rows:
            return
        arr_s = _as_string_col(arr)
        bad_mask = pc.and_kleene(pc.is_valid(arr_s), pc.invert(pc.is_in(arr_s, value_set=allowed)))
        if pc.any(bad_mask).as_py():
            bad = pc.unique(arr_s.filter(bad_mask)).to_pylist()
            violations.append(
                f"{name}.parquet.{col} references {len(bad)} entity ID(s) outside publishable set: {sorted(bad)[:5]}"
            )

    # 3. Verify exported entity_identifiers and prepare lazy Arrow lookup vectors
    id_tbl = tables.get("entity_identifiers")
    id_valid_tbl: pa.Table | None = None
    if id_tbl is not None:
        cols = set(id_tbl.column_names)
        if {"source_system", "source_identifier"} <= cols and pc.any(
            _held_witness(id_tbl["source_system"], id_tbl["source_identifier"])
        ).as_py():
            violations.append("Revised witness appearance in public identifiers")
        if "person_id" in cols:
            check_id_col("entity_identifiers", id_tbl, "person_id", pub_people_arr, allow_null=True)
        if "org_id" in cols:
            check_id_col("entity_identifiers", id_tbl, "org_id", pub_orgs_arr, allow_null=True)
        if "entity_id" in cols:
            check_id_col("entity_identifiers", id_tbl, "entity_id", pub_entities_arr, allow_null=False)
        if id_tbl.num_rows > 0:
            eid_cols: list[pa.ChunkedArray | pa.Array] = []
            for c in ("entity_id", "person_id", "org_id"):
                if c in cols:
                    raw_c = id_tbl[c]
                    if raw_c.null_count == id_tbl.num_rows:
                        eid_cols.append(pa.nulls(id_tbl.num_rows, pa.string()))
                    else:
                        s_c = _as_string_col(raw_c)
                        eid_cols.append(pc.if_else(pc.equal(s_c, ""), None, s_c))
            if len(eid_cols) > 1:
                eid_col: pa.ChunkedArray | pa.Array = pc.coalesce(*eid_cols)
            elif len(eid_cols) == 1:
                eid_col = eid_cols[0]
            else:
                eid_col = pa.nulls(id_tbl.num_rows, pa.string())
            valid_eid_mask = pc.and_kleene(pc.is_valid(eid_col), pc.is_in(eid_col, value_set=pub_entities_arr))
            bad_eid_mask = pc.invert(valid_eid_mask)
            if pc.any(bad_eid_mask).as_py():
                first_bad = pc.index(bad_eid_mask, True).as_py()
                bad_val = eid_col[first_bad].as_py()
                violations.append(f"entity_identifiers.parquet row references non-publishable entity {bad_val!r}")
                id_valid_tbl = id_tbl.filter(valid_eid_mask)
            else:
                id_valid_tbl = id_tbl
        else:
            id_valid_tbl = id_tbl

    ident_triples_arr: pa.Array | None = None
    ident_pairs_arr: pa.Array | None = None

    def get_ident_triples() -> pa.Array:
        nonlocal ident_triples_arr
        if ident_triples_arr is None:
            if (
                id_valid_tbl is not None
                and id_valid_tbl.num_rows > 0
                and {"entity_kind", "source_system", "source_identifier"} <= set(id_valid_tbl.column_names)
            ):
                ident_triples_arr = pc.unique(
                    pc.drop_null(_composite_keys(id_valid_tbl, ("entity_kind", "source_system", "source_identifier")))
                )
            else:
                ident_triples_arr = pa.array([], type=pa.string())
        return ident_triples_arr

    def get_ident_pairs() -> pa.Array:
        nonlocal ident_pairs_arr
        if ident_pairs_arr is None:
            if (
                id_valid_tbl is not None
                and id_valid_tbl.num_rows > 0
                and {"source_system", "source_identifier"} <= set(id_valid_tbl.column_names)
            ):
                ident_pairs_arr = pc.unique(
                    pc.drop_null(_composite_keys(id_valid_tbl, ("source_system", "source_identifier")))
                )
            else:
                ident_pairs_arr = pa.array([], type=pa.string())
        return ident_pairs_arr

    def check_resolution_rows(er: pa.Table, resolution_ids: pa.Array) -> None:
        check_id_col("entity_resolution", er, "entity_id", resolution_ids, allow_null=False)
        check_id_col("entity_resolution", er, "current_entity_id", resolution_ids, allow_null=True)
        for col in ("successor_entity_ids", "current_successor_entity_ids"):
            if col not in er.column_names or er[col].null_count == er.num_rows:
                continue
            non_null = pc.drop_null(_as_string_col(er[col]))
            tokens = pc.list_flatten(pc.utf8_split_whitespace(non_null))
            tokens = tokens.filter(pc.not_equal(tokens, ""))
            if len(tokens):
                invalid = pc.invert(pc.is_in(tokens, value_set=resolution_ids))
                if pc.any(invalid).as_py():
                    bad_ids = sorted(pc.unique(tokens.filter(invalid)).to_pylist())
                    violations.append(
                        f"entity_resolution.parquet.{col} references non-publishable or wrong-kind ID(s): {bad_ids[:5]}"
                    )

    # 4. Per-table referential integrity and statutory checks
    # Rekinding may cross between people and organizations. Government units
    # have their own ID set for every resolution column, including split lists.
    answers = tables.get("entity_resolution")
    if GOVERNMENT_NAMES.intersection(tables):
        if not GOVERNMENT_NAMES.issubset(tables):
            raise PrivacyAuditError("Incomplete government table family")
        units = tables["government_units"]
        unit_ids = pc.unique(pc.drop_null(_as_string_col(units["gov_unit_id"])))
        if len(unit_ids) != units.num_rows or not all(re.fullmatch(r"gov_unit:[a-f0-9]{16}", x)
                                                       for x in unit_ids.to_pylist()):
            violations.append("Invalid or duplicate government ID")
        for key in GOVERNMENT_NAMES:
            _assert_publishable_input(tables[key], key, require_column=True)
            check_id_col(key, tables[key], "gov_unit_id", unit_ids, allow_null=False)
        check_id_col("government_units", units, "parent_gov_unit_id", unit_ids, allow_null=True)
        check_id_col("government_unit_events", tables["government_unit_events"], "successor_id", unit_ids, allow_null=False)
        if answers is not None:
            is_unit = pc.fill_null(pc.equal(answers["entity_kind"], "gov_unit"), False)
            endpoints = answers.select(
                ["entity_id", "current_entity_id", "successor_entity_ids", "current_successor_entity_ids"]
            )
            unit_rows = endpoints.filter(is_unit)
            if unit_rows.num_rows != len(unit_ids) or set(unit_rows["entity_id"].to_pylist()) != set(unit_ids.to_pylist()):
                violations.append("Government ID resolution is incomplete or crosses entity kinds")
            check_resolution_rows(unit_rows, unit_ids)
            answers = endpoints.filter(pc.invert(is_unit))
    if answers is not None:
        check_resolution_rows(answers, pub_entities_arr)

    if "person_crosswalk" in tables:
        check_id_col("person_crosswalk", tables["person_crosswalk"], "person_id", pub_people_arr, allow_null=False)

    if "organization_crosswalk" in tables:
        oc = tables["organization_crosswalk"]
        check_id_col("organization_crosswalk", oc, "org_id", pub_orgs_arr, allow_null=False)
        check_id_col("organization_crosswalk", oc, "parent_org_id", pub_orgs_arr, allow_null=True)

    audit_as_of: date | None = None
    for candidate_tname in ("person_crosswalk", "entity_resolution", "projected_relationships", "relationship_episodes"):
        if candidate_tname in tables:
            audit_as_of = _parse_optional_iso_date(_extract_as_of(tables[candidate_tname]))
            if audit_as_of is not None:
                break

    if "entity_identifiers" in tables:
        violations.extend(
            _temporal_sentinel_violations(
                tables["entity_identifiers"],
                table_name="entity_identifiers",
                label="entity_identifiers.parquet",
                release_as_of=audit_as_of,
            )
        )

    if "entity_labels" in tables:
        el_tbl = tables["entity_labels"]
        check_id_col("entity_labels", el_tbl, "entity_id", pub_entities_arr, allow_null=False)
        el_bad = _entity_labels_excluded_mask(el_tbl)
        if el_bad is not None and pc.any(el_bad).as_py():
            el_bad_cnt = int(pc.sum(el_bad).as_py() or 0)
            violations.append(
                f"entity_labels.parquet contains {el_bad_cnt} non-public row(s) "
                "(matching_alias or export_public != true)"
            )

    if "entity_lifecycle_events" in tables:
        le = tables["entity_lifecycle_events"]
        check_id_col("entity_lifecycle_events", le, "entity_id", pub_entities_arr, allow_null=False)
        check_id_col("entity_lifecycle_events", le, "related_entity_id", pub_entities_arr, allow_null=True)

    if "entity_redirects" in tables:
        rd = tables["entity_redirects"]
        check_id_col("entity_redirects", rd, "superseded_id", pub_entities_arr, allow_null=False)
        check_id_col("entity_redirects", rd, "current_id", pub_entities_arr, allow_null=False)
        check_id_col("entity_redirects", rd, "target_entity_id", pub_entities_arr, allow_null=True)
        check_id_col("entity_redirects", rd, "entity_id", pub_entities_arr, allow_null=True)

    if "entity_judgements" in tables:
        ej = tables["entity_judgements"]
        if "judgement" in ej.column_names and ej.num_rows > 0:
            non_pos = ej.filter(pc.or_kleene(pc.is_null(ej["judgement"]), pc.not_equal(ej["judgement"], "positive")))
            if non_pos.num_rows > 0:
                bad_j = sorted({str(v) for v in pc.unique(non_pos["judgement"]).to_pylist()})
                violations.append(
                    f"entity_judgements.parquet contains {non_pos.num_rows} non-positive judgement(s) ({bad_j}); "
                    "negative/unsure/quarantined judgements must never be exported"
                )
        if "retracted_at" in ej.column_names and ej.num_rows > 0:
            retracted = ej.filter(pc.is_valid(ej["retracted_at"]))
            if retracted.num_rows > 0:
                violations.append(
                    f"entity_judgements.parquet contains {retracted.num_rows} retracted judgement(s) "
                    "(non-null retracted_at); retracted judgements must never be exported"
                )
        check_id_col("entity_judgements", ej, "left_entity_id", pub_entities_arr, allow_null=True)
        check_id_col("entity_judgements", ej, "right_entity_id", pub_entities_arr, allow_null=True)
        if (
            ej.num_rows > 0
            and {"entity_kind", "left_source_system", "left_source_identifier", "right_source_system", "right_source_identifier"} <= set(ej.column_names)
        ):
            if "entity_identifiers" not in tables:
                violations.append(
                    "entity_judgements.parquet is non-empty but entity_identifiers.parquet is missing for endpoint verification"
                )
            else:
                triples = get_ident_triples()
                left_keys = _composite_keys(ej, ("entity_kind", "left_source_system", "left_source_identifier"))
                right_keys = _composite_keys(ej, ("entity_kind", "right_source_system", "right_source_identifier"))
                bad_ej = pc.or_kleene(
                    pc.or_kleene(pc.is_null(left_keys), pc.invert(pc.is_in(left_keys, value_set=triples))),
                    pc.or_kleene(pc.is_null(right_keys), pc.invert(pc.is_in(right_keys, value_set=triples))),
                )
                if pc.any(bad_ej).as_py():
                    idx = pc.index(bad_ej, True).as_py()
                    lk = (
                        ej["entity_kind"][idx].as_py(),
                        ej["left_source_system"][idx].as_py(),
                        ej["left_source_identifier"][idx].as_py(),
                    )
                    rk = (
                        ej["entity_kind"][idx].as_py(),
                        ej["right_source_system"][idx].as_py(),
                        ej["right_source_identifier"][idx].as_py(),
                    )
                    violations.append(
                        f"entity_judgements.parquet references identifier pair not in exported publishable "
                        f"entity_identifiers: {lk} ~ {rk}"
                    )

    # Check projected_relationships, relationship_episodes (rev >= 68), AND entity_relationships (if planted)
    rel_count = 0
    valid_end_kinds_arr = pa.array(EPISODE_END_KINDS, type=pa.string())

    def _audit_rel_rows(rel_name: str, rt: pa.Table, file_label: str) -> None:
        if rel_name == "relationship_episodes":
            missing_ep_cols = sorted(RELATIONSHIP_EPISODES_REQUIRED_COLUMNS - set(rt.column_names))
            if missing_ep_cols:
                violations.append(f"{file_label} missing required column(s): {missing_ep_cols}")
            if "end_kind" in rt.column_names and rt.num_rows > 0:
                ek_col = _as_string_col(rt["end_kind"])
                bad_ek = pc.or_kleene(pc.is_null(ek_col), pc.invert(pc.is_in(ek_col, value_set=valid_end_kinds_arr)))
                if pc.any(bad_ek).as_py():
                    bad_vals = sorted({str(v) for v in pc.unique(rt.filter(bad_ek)["end_kind"]).to_pylist()})
                    violations.append(f"{file_label} contains invalid end_kind value(s): {bad_vals}")
        if {"subject_system", "subject_identifier"} <= set(rt.column_names) and pc.any(
            _held_witness(rt["subject_system"], rt["subject_identifier"])
        ).as_py():
            violations.append(f"{file_label}: Revised witness appearance in public relationships")
        if {"object_system", "object_identifier"} <= set(rt.column_names) and pc.any(
            _held_witness(rt["object_system"], rt["object_identifier"])
        ).as_py():
            violations.append(f"{file_label}: Revised witness appearance in public relationships")
        if {"subject_identifier", "relationship_type"} <= set(rt.column_names) and pc.any(
            pc.and_kleene(pc.equal(rt["relationship_type"], "testified_representing"),
                          pc.is_in(rt["subject_identifier"], value_set=pa.array(REPRESENTATION_HOLDS)))
        ).as_py():
            violations.append(f"{file_label}: Unsupported hearing representation in public relationships")
        if (
            rt.num_rows > 0
            and {"object_system", "object_identifier", "relationship_type"} <= set(rt.column_names)
            and rt["object_system"].null_count < rt.num_rows
            and rt["object_identifier"].null_count < rt.num_rows
            and rt["relationship_type"].null_count < rt.num_rows
        ):
            disputed_ueis_arr = pa.array([u.strip().upper() for u in DISPUTED_HEARING_UEIS], type=pa.string())
            rel_type_norm = pc.utf8_lower(pc.utf8_trim_whitespace(_as_string_col(rt["relationship_type"])))
            obj_sys_norm = pc.utf8_lower(pc.utf8_trim_whitespace(_as_string_col(rt["object_system"])))
            obj_id_norm = pc.utf8_upper(pc.utf8_trim_whitespace(_as_string_col(rt["object_identifier"])))
            is_disputed_uei = pc.and_(
                pc.fill_null(pc.equal(rel_type_norm, "testified_representing"), False),
                pc.and_(
                    pc.fill_null(pc.equal(obj_sys_norm, "sam"), False),
                    pc.fill_null(pc.is_in(obj_id_norm, value_set=disputed_ueis_arr), False),
                ),
            )
            if pc.any(is_disputed_uei).as_py():
                violations.append(f"{file_label}: Disputed hearing target UEI in public relationships")
        check_id_col(file_label.removesuffix(".parquet"), rt, "subject_entity_id", pub_entities_arr, allow_null=False)
        check_id_col(file_label.removesuffix(".parquet"), rt, "object_entity_id", pub_entities_arr, allow_null=False)
        if (
            rt.num_rows > 0
            and "subject_entity_id" not in rt.column_names
            and {"subject_system", "subject_identifier", "object_system", "object_identifier"} <= set(rt.column_names)
        ):
            pairs = get_ident_pairs()
            subj_keys = _composite_keys(rt, ("subject_system", "subject_identifier"))
            obj_keys = _composite_keys(rt, ("object_system", "object_identifier"))
            bad_rt = pc.or_kleene(
                pc.or_kleene(pc.is_null(subj_keys), pc.invert(pc.is_in(subj_keys, value_set=pairs))),
                pc.or_kleene(pc.is_null(obj_keys), pc.invert(pc.is_in(obj_keys, value_set=pairs))),
            )
            if pc.any(bad_rt).as_py():
                idx = pc.index(bad_rt, True).as_py()
                sk = (rt["subject_system"][idx].as_py(), rt["subject_identifier"][idx].as_py())
                ok = (rt["object_system"][idx].as_py(), rt["object_identifier"][idx].as_py())
                violations.append(
                    f"{file_label} references non-publishable/unresolved endpoint(s): {sk} -> {ok}"
                )
        violations.extend(_relationship_statutory_violations(rt, file_label))

    for rel_name in ("projected_relationships", "relationship_episodes", "entity_relationships"):
        if rel_name not in tables:
            continue
        rt = tables[rel_name]
        if rel_name == "projected_relationships":
            rel_count = rt.num_rows
        _audit_rel_rows(rel_name, rt, f"{rel_name}.parquet")

    ep_tbl: pa.Table | None = None
    pr_tbl: pa.Table | None = None
    if "relationship_episodes" in tables:
        violations.extend(
            _temporal_sentinel_violations(
                tables["relationship_episodes"],
                table_name="relationship_episodes",
                label="relationship_episodes.parquet",
                release_as_of=audit_as_of,
            )
        )
    if "relationship_episodes" in tables and "projected_relationships" in tables:
        ep_tbl = tables["relationship_episodes"]
        pr_tbl = tables["projected_relationships"]
        violations.extend(_relationship_episode_parity_violations(pr_tbl, ep_tbl))

    if "witness_appearance_decisions" in tables:
        wd = tables["witness_appearance_decisions"]
        if wd.num_rows > 0:
            held_wit_arr = pa.array(WITNESS_REVISION_HOLDS, type=pa.string())
            for wcol in ("witness_key", "witness_key_current"):
                if wcol in wd.column_names:
                    ws = _as_string_col(wd[wcol])
                    if pc.any(pc.fill_null(pc.is_in(ws, value_set=held_wit_arr), False)).as_py():
                        violations.append(
                            f"witness_appearance_decisions.parquet.{wcol}: Revised witness appearance in public witness decisions"
                        )
        if "decision" in wd.column_names and wd.num_rows > 0:
            non_acc = wd.filter(pc.or_kleene(pc.is_null(wd["decision"]), pc.not_equal(wd["decision"], "accepted")))
            if non_acc.num_rows > 0:
                violations.append(
                    f"witness_appearance_decisions.parquet contains {non_acc.num_rows} non-accepted decision(s)"
                )
        check_id_col("witness_appearance_decisions", wd, "entity_id", pub_people_arr, allow_null=True)
        check_id_col("witness_appearance_decisions", wd, "person_id", pub_people_arr, allow_null=True)
        if wd.num_rows > 0 and "witness_key" in wd.column_names:
            if "entity_identifiers" not in tables:
                violations.append(
                    "witness_appearance_decisions.parquet is non-empty but entity_identifiers.parquet is missing for endpoint verification"
                )
            else:
                if (
                    id_valid_tbl is not None
                    and id_valid_tbl.num_rows > 0
                    and {"source_system", "source_identifier"} <= set(id_valid_tbl.column_names)
                ):
                    id_sys = _as_string_col(id_valid_tbl["source_system"])
                    id_val = _as_string_col(id_valid_tbl["source_identifier"])
                    pub_wit_arr = pc.unique(
                        pc.drop_null(id_val.filter(pc.and_kleene(pc.is_valid(id_sys), pc.equal(id_sys, "ct_witness_appearance"))))
                    )
                    pub_lob_arr = pc.unique(
                        pc.drop_null(id_val.filter(pc.and_kleene(pc.is_valid(id_sys), pc.equal(id_sys, "lda_lobbyist"))))
                    )
                else:
                    pub_wit_arr = pa.array([], type=pa.string())
                    pub_lob_arr = pa.array([], type=pa.string())

                wk_col = wd["witness_key"]
                wk_s = _as_string_col(wk_col) if wk_col.null_count < wd.num_rows else pa.nulls(wd.num_rows, pa.string())
                bad_wk = pc.or_kleene(pc.is_null(wk_s), pc.invert(pc.is_in(wk_s, value_set=pub_wit_arr)))
                if pc.any(bad_wk).as_py():
                    idx = pc.index(bad_wk, True).as_py()
                    wk = wk_s[idx].as_py()
                    violations.append(
                        f"witness_appearance_decisions.parquet references witness_key {wk!r} outside publishable people"
                    )
                elif "lda_lobbyist_id" in wd.column_names and wd["lda_lobbyist_id"].null_count < wd.num_rows:
                    lob_s = _as_string_col(wd["lda_lobbyist_id"])
                    bad_lob = pc.and_kleene(pc.is_valid(lob_s), pc.invert(pc.is_in(lob_s, value_set=pub_lob_arr)))
                    if pc.any(bad_lob).as_py():
                        idx = pc.index(bad_lob, True).as_py()
                        lob = lob_s[idx].as_py()
                        violations.append(
                            f"witness_appearance_decisions.parquet references lda_lobbyist_id {lob!r} outside publishable people"
                        )

    # 5. Fail-closed allowlist check (after detailed leak checks so planted bad tables report exact causes too)
    for name in sorted(by_name):
        if name not in PUBLIC_TABLE_MAP:
            violations.append(f"Table {name}.parquet is not in the public export allowlist")

    # 6. Parquet optimization & sort-order verification
    if require_zstd_and_sort:
        for name, path in sorted(by_name.items()):
            spec = PUBLIC_TABLE_MAP.get(name)
            if spec is not None:
                violations.extend(_check_sorted_and_stats(path, tables[name], spec.sort_keys, f"{name}.parquet"))

    # 7. Unified search_entities pack audit (strict publishable privacy + key encoding + page index)
    # Release ALL public Arrow tables and local references before reading the large search_entities
    # Parquet table so peak audit RAM stays bounded.
    orgs_rows = orgs_tbl.num_rows
    # Audit any v2 composite-sharded table parts present in release_dir.
    for tname, shard_items in sorted(v2_table_shards.items()):
        total_shard_rows = 0
        spec_for_shard = PUBLIC_TABLE_MAP.get(tname)
        seen_shard_keys: set[tuple[str, str]] = set()
        expected_schema = tables[tname].schema.remove_metadata() if tname in tables else None
        if expected_schema is None and tname not in v2_only_tables:
            violations.append(f"v2 shards present for {tname!r} without matching unsharded {tname}.parquet")
        for dom_col, dom_val, bucket, spath in shard_items:
            rel_s = spath.relative_to(root).as_posix()
            skey = (dom_val, bucket)
            if skey in seen_shard_keys:
                dup_label = f"{dom_col}={dom_val!r}, " if dom_col else ""
                violations.append(f"v2 shard duplicate ({dup_label}shard_bucket={bucket!r}) in {tname!r}: {rel_s}")
            seen_shard_keys.add(skey)
            sm = _SEARCH_PART_FILENAME_RE.fullmatch(spath.name)
            s_sha = (known_hashes.get(spath.resolve()) if known_hashes is not None else None) or _sha256_file(spath)
            if sm is None or sm.group(1) != s_sha[:12]:
                violations.append(f"v2 shard {rel_s} filename hash disagrees with SHA-256")
            stbl = pq.read_table(spath)
            total_shard_rows += stbl.num_rows
            if expected_schema is not None and stbl.schema.remove_metadata() != expected_schema:
                violations.append(f"v2 shard {rel_s} schema disagrees with {tname}.parquet")
            if "audience" in stbl.column_names and stbl.num_rows > 0:
                bad_aud = stbl.filter(pc.or_kleene(pc.is_null(stbl["audience"]), pc.not_equal(stbl["audience"], "publishable")))
                if bad_aud.num_rows > 0:
                    violations.append(f"v2 shard {rel_s} contains non-publishable rows")
            if dom_col:
                if dom_col not in stbl.column_names:
                    violations.append(f"v2 shard {rel_s} dropped physical partition column {dom_col!r}")
                elif stbl.num_rows > 0:
                    bad_dom = stbl.filter(pc.or_kleene(pc.is_null(stbl[dom_col]), pc.not_equal(stbl[dom_col], dom_val)))
                    if bad_dom.num_rows > 0:
                        violations.append(f"v2 shard {rel_s} contains values outside {dom_col}={dom_val!r}")
            if tname in {"projected_relationships", "relationship_episodes"}:
                _audit_rel_rows(tname, stbl, rel_s)
                if tname == "relationship_episodes":
                    violations.extend(
                        _temporal_sentinel_violations(
                            stbl, table_name=tname, label=rel_s, release_as_of=audit_as_of
                        )
                    )
            elif tname in {"organization_crosswalk", "organizations"}:
                check_id_col(rel_s.removesuffix(".parquet"), stbl, "org_id", pub_orgs_arr, allow_null=False)
                if "parent_org_id" in stbl.column_names:
                    check_id_col(rel_s.removesuffix(".parquet"), stbl, "parent_org_id", pub_orgs_arr, allow_null=True)
            elif tname == "entity_identifiers":
                if {"source_system", "source_identifier"} <= set(stbl.column_names) and pc.any(
                    _held_witness(stbl["source_system"], stbl["source_identifier"])
                ).as_py():
                    violations.append(f"v2 shard {rel_s}: Revised witness appearance in public identifiers")
                check_id_col(rel_s.removesuffix(".parquet"), stbl, "person_id", pub_people_arr, allow_null=True)
                check_id_col(rel_s.removesuffix(".parquet"), stbl, "org_id", pub_orgs_arr, allow_null=True)
                check_id_col(rel_s.removesuffix(".parquet"), stbl, "entity_id", pub_entities_arr, allow_null=False)
                violations.extend(
                    _temporal_sentinel_violations(
                        stbl, table_name=tname, label=rel_s, release_as_of=audit_as_of
                    )
                )
            elif tname == "entity_labels":
                check_id_col(rel_s.removesuffix(".parquet"), stbl, "entity_id", pub_entities_arr, allow_null=False)
                shard_lbl_bad = _entity_labels_excluded_mask(stbl)
                if shard_lbl_bad is not None and pc.any(shard_lbl_bad).as_py():
                    cnt = int(pc.sum(shard_lbl_bad).as_py() or 0)
                    violations.append(
                        f"v2 shard {rel_s} contains {cnt} non-public row(s) "
                        "(matching_alias or export_public != true)"
                    )
            elif tname == "entity_resolution":
                if dom_col:
                    allowed_er = unit_ids if (dom_val == "gov_unit" and GOVERNMENT_NAMES.intersection(tables)) else pub_entities_arr
                    check_resolution_rows(stbl, allowed_er)
                elif GOVERNMENT_NAMES.intersection(tables) and "entity_kind" in stbl.column_names:
                    is_u = pc.fill_null(pc.equal(stbl["entity_kind"], "gov_unit"), False)
                    check_resolution_rows(stbl.filter(is_u), unit_ids)
                    check_resolution_rows(stbl.filter(pc.invert(is_u)), pub_entities_arr)
                else:
                    check_resolution_rows(stbl, pub_entities_arr)
            if require_zstd_and_sort and spec_for_shard is not None:
                violations.extend(_check_sorted_and_stats(spath, stbl, spec_for_shard.sort_keys, rel_s))
        if tname in tables and total_shard_rows != tables[tname].num_rows:
            violations.append(f"v2 shards for {tname!r} row count {total_shard_rows} != unsharded table rows {tables[tname].num_rows}")

    # Audit CSR graph artifacts (strict schema + publishable entity containment; zero private/internal nodes).
    if graph_artifact_files or graph_active_artifact_files or graph_family_shard_files:
        from spicyentities import entity_graph as _eg
        from spicyentities import schema_contract as _sc

        GRAPH_NODES_SCHEMA = _eg.GRAPH_NODES_SCHEMA
        GRAPH_NODES_LEGACY_SCHEMA = getattr(_eg, "GRAPH_NODES_LEGACY_SCHEMA", None)
        GRAPH_TOPOLOGY_SCHEMA = _eg.GRAPH_TOPOLOGY_SCHEMA
        GRAPH_NODES_ACTIVE_SCHEMA = getattr(_eg, "GRAPH_NODES_ACTIVE_SCHEMA", _FALLBACK_GRAPH_NODES_ACTIVE_SCHEMA)
        HUB_CLASSES = getattr(_eg, "HUB_CLASSES", _sc.CANONICAL_HUB_CLASSES)
        _validate_topology_flags = _eg._validate_topology_flags
        validate_csr_directory = getattr(_eg, "validate_csr_directory", None)

        missing_ga = sorted(set(GRAPH_ARTIFACT_FILENAMES) - set(graph_artifact_files))
        if missing_ga:
            violations.append(f"Incomplete CSR graph artifacts (missing {missing_ga})")
        gn_num_rows: int | None = None
        if "graph_nodes.parquet" in graph_artifact_files:
            gn_tbl = pq.read_table(graph_artifact_files["graph_nodes.parquet"])
            gn_bare = gn_tbl.schema.remove_metadata()
            valid_gn_schemas = [GRAPH_NODES_SCHEMA] + (
                [GRAPH_NODES_LEGACY_SCHEMA] if GRAPH_NODES_LEGACY_SCHEMA is not None else []
            )
            if gn_bare not in valid_gn_schemas:
                violations.append("graph_nodes.parquet schema disagrees with entity_graph.GRAPH_NODES_SCHEMA")
            else:
                gn_num_rows = gn_tbl.num_rows
                check_id_col("graph_nodes", gn_tbl, "entity_id", pub_entities_arr, allow_null=False)
        if "graph_topology.parquet" in graph_artifact_files:
            gt_tbl = pq.read_table(graph_artifact_files["graph_topology.parquet"])
            if gt_tbl.schema.remove_metadata() != GRAPH_TOPOLOGY_SCHEMA:
                violations.append("graph_topology.parquet schema disagrees with entity_graph.GRAPH_TOPOLOGY_SCHEMA")
            elif gn_num_rows is not None and gt_tbl.num_rows > 0:
                for idx_col in ("src_idx", "dst_idx"):
                    arr = gt_tbl[idx_col]
                    bad_idx = pc.or_kleene(
                        pc.is_null(arr),
                        pc.or_kleene(pc.less(arr, 0), pc.greater_equal(arr, gn_num_rows)),
                    )
                    if pc.any(bad_idx).as_py():
                        violations.append(f"graph_topology.parquet.{idx_col} out of range [0, {gn_num_rows - 1}]")
        if graph_active_artifact_files:
            missing_active_ga = sorted(set(GRAPH_ACTIVE_ARTIFACT_FILENAMES) - set(graph_active_artifact_files))
            if missing_active_ga:
                violations.append(f"Incomplete active CSR graph artifacts (missing {missing_active_ga})")
            gn_act_tbl: pa.Table | None = None
            gt_act_tbl: pa.Table | None = None
            gn_active_rows: int | None = None
            if "graph_nodes_active.parquet" in graph_active_artifact_files:
                gn_act_path = graph_active_artifact_files["graph_nodes_active.parquet"]
                if gn_act_path.is_symlink():
                    violations.append("graph_nodes_active.parquet must not be a symlink")
                else:
                    gn_act_tbl = pq.read_table(gn_act_path)
                    if gn_act_tbl.schema.remove_metadata() != GRAPH_NODES_ACTIVE_SCHEMA:
                        violations.append(
                            "graph_nodes_active.parquet schema disagrees with entity_graph.GRAPH_NODES_ACTIVE_SCHEMA"
                        )
                        gn_act_tbl = None
                    else:
                        gn_active_rows = gn_act_tbl.num_rows
                        check_id_col("graph_nodes_active", gn_act_tbl, "entity_id", pub_entities_arr, allow_null=False)
                        if gn_active_rows > 0:
                            hub_col = gn_act_tbl["hub_class"].combine_chunks()
                            if hub_col.null_count > 0 or not pc.all(
                                pc.is_in(hub_col, value_set=pa.array(HUB_CLASSES, type=pa.string()))
                            ).as_py():
                                violations.append(
                                    f"graph_nodes_active.parquet.hub_class contains value outside {HUB_CLASSES!r}"
                                )
            if "graph_topology_active.parquet" in graph_active_artifact_files:
                gt_act_path = graph_active_artifact_files["graph_topology_active.parquet"]
                if gt_act_path.is_symlink():
                    violations.append("graph_topology_active.parquet must not be a symlink")
                else:
                    gt_act_tbl = pq.read_table(gt_act_path)
                    if gt_act_tbl.schema.remove_metadata() != GRAPH_TOPOLOGY_SCHEMA:
                        violations.append(
                            "graph_topology_active.parquet schema disagrees with entity_graph.GRAPH_TOPOLOGY_SCHEMA"
                        )
                        gt_act_tbl = None
                    else:
                        gt_act_meta = gt_act_tbl.schema.metadata or {}
                        parsed_vocab: list[str] | None = None
                        if b"spicyentities.rel_type_vocab" not in gt_act_meta:
                            violations.append(
                                "graph_topology_active.parquet missing spicyentities.rel_type_vocab metadata"
                            )
                        else:
                            try:
                                raw_vocab = json.loads(
                                    gt_act_meta[b"spicyentities.rel_type_vocab"].decode("utf-8")
                                )
                                if not isinstance(raw_vocab, list) or not all(
                                    isinstance(v, str) and v.strip() for v in raw_vocab
                                ):
                                    violations.append(
                                        "graph_topology_active.parquet spicyentities.rel_type_vocab must be a JSON list of non-empty strings"
                                    )
                                else:
                                    parsed_vocab = raw_vocab
                            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                                violations.append(
                                    f"graph_topology_active.parquet invalid spicyentities.rel_type_vocab metadata: {exc}"
                                )
                        try:
                            _validate_topology_flags(gt_act_tbl["flags"])
                        except ValueError as exc:
                            violations.append(f"graph_topology_active.parquet: {exc}")
                        if gt_act_tbl.num_rows > 0:
                            flags_arr = gt_act_tbl["flags"].combine_chunks()
                            active_bits = pc.bit_wise_and(flags_arr, pa.scalar(32, type=pa.uint8()))
                            if pc.any(pc.equal(active_bits, 0)).as_py():
                                violations.append(
                                    "graph_topology_active.parquet contains non-active edge with (flags & 32) == 0"
                                )
                            if parsed_vocab is not None:
                                rel_arr = gt_act_tbl["rel_type_id"]
                                bad_rel = pc.or_kleene(
                                    pc.is_null(rel_arr),
                                    pc.or_kleene(
                                        pc.less(rel_arr, 0),
                                        pc.greater_equal(rel_arr, len(parsed_vocab)),
                                    ),
                                )
                                if pc.any(bad_rel).as_py():
                                    violations.append(
                                        f"graph_topology_active.parquet.rel_type_id out of range [0, {len(parsed_vocab) - 1}]"
                                    )
                        if gn_active_rows is not None and gt_act_tbl.num_rows > 0:
                            for idx_col in ("src_idx", "dst_idx"):
                                arr = gt_act_tbl[idx_col]
                                bad_idx = pc.or_kleene(
                                    pc.is_null(arr),
                                    pc.or_kleene(pc.less(arr, 0), pc.greater_equal(arr, gn_active_rows)),
                                )
                                if pc.any(bad_idx).as_py():
                                    violations.append(
                                        f"graph_topology_active.parquet.{idx_col} out of range [0, {gn_active_rows - 1}]"
                                    )
            if gn_act_tbl is not None and gt_act_tbl is not None and validate_csr_directory is not None:
                try:
                    validate_csr_directory(gn_act_tbl, gt_act_tbl, require_v2_metadata=True)
                except ValueError as exc:
                    violations.append(f"active CSR directory validation failed: {exc}")
        for fname, fpath in sorted(graph_family_shard_files.items()):
            fsize = fpath.stat().st_size
            if fsize > GRAPH_FAMILY_SHARD_MAX_BYTES:
                violations.append(
                    f"{GRAPH_FAMILY_SHARDS_DIR}/{fname} ({fsize} bytes) exceeds {GRAPH_FAMILY_SHARD_MAX_BYTES}-byte shard cap"
                )
            ftbl = pq.read_table(fpath)
            if ftbl.schema.remove_metadata() != GRAPH_TOPOLOGY_SCHEMA:
                violations.append(
                    f"{GRAPH_FAMILY_SHARDS_DIR}/{fname} schema disagrees with entity_graph.GRAPH_TOPOLOGY_SCHEMA"
                )
                continue
            fmeta = ftbl.schema.metadata or {}
            if b"spicyentities.rel_type_vocab" not in fmeta:
                violations.append(f"{GRAPH_FAMILY_SHARDS_DIR}/{fname} missing spicyentities.rel_type_vocab metadata")
            try:
                _validate_topology_flags(ftbl["flags"])
            except ValueError as exc:
                violations.append(f"{GRAPH_FAMILY_SHARDS_DIR}/{fname}: {exc}")
            if gn_num_rows is not None and ftbl.num_rows > 0:
                for idx_col in ("src_idx", "dst_idx"):
                    arr = ftbl[idx_col]
                    bad_idx = pc.or_kleene(
                        pc.is_null(arr),
                        pc.or_kleene(pc.less(arr, 0), pc.greater_equal(arr, gn_num_rows)),
                    )
                    if pc.any(bad_idx).as_py():
                        violations.append(
                            f"{GRAPH_FAMILY_SHARDS_DIR}/{fname}.{idx_col} out of range [0, {gn_num_rows - 1}]"
                        )

    # Audit derived analytical tables (strict schema, assertion_basis='derived', audience='publishable',
    # publishable entity containment; strictly isolated from projected_relationships and CSR graph).
    if "derived_ultimate_controllers.parquet" in derived_table_files:
        from spicyentities.derived.alpha_icon import (
            ALPHA_ICON_METHOD_VERSION,
            CONSTANT_ASSERTION_BASIS,
            CONTROL_STATUSES,
            DERIVED_ULTIMATE_CONTROLLERS_SCHEMA,
        )

        duc_tbl = pq.read_table(derived_table_files["derived_ultimate_controllers.parquet"])
        if duc_tbl.schema.remove_metadata() != DERIVED_ULTIMATE_CONTROLLERS_SCHEMA:
            violations.append(
                "derived_ultimate_controllers.parquet schema disagrees with alpha_icon.DERIVED_ULTIMATE_CONTROLLERS_SCHEMA"
            )
        else:
            check_id_col("derived_ultimate_controllers", duc_tbl, "subject_entity_id", pub_entities_arr, allow_null=False)
            check_id_col(
                "derived_ultimate_controllers",
                duc_tbl,
                "ultimate_controller_entity_id",
                pub_entities_arr,
                allow_null=True,
            )
            if duc_tbl.num_rows > 0:
                if pc.any(
                    pc.or_kleene(
                        pc.is_null(duc_tbl["assertion_basis"]),
                        pc.not_equal(duc_tbl["assertion_basis"], CONSTANT_ASSERTION_BASIS),
                    )
                ).as_py():
                    violations.append("derived_ultimate_controllers.parquet contains assertion_basis != 'derived'")
                if pc.any(
                    pc.or_kleene(
                        pc.is_null(duc_tbl["audience"]),
                        pc.not_equal(duc_tbl["audience"], "publishable"),
                    )
                ).as_py():
                    violations.append("derived_ultimate_controllers.parquet contains audience != 'publishable'")
                if pc.any(
                    pc.or_kleene(
                        pc.is_null(duc_tbl["method_version"]),
                        pc.not_equal(duc_tbl["method_version"], ALPHA_ICON_METHOD_VERSION),
                    )
                ).as_py():
                    violations.append("derived_ultimate_controllers.parquet contains unexpected method_version")
                if pc.any(
                    pc.or_kleene(
                        pc.is_null(duc_tbl["control_status"]),
                        pc.invert(pc.is_in(duc_tbl["control_status"], value_set=pa.array(sorted(CONTROL_STATUSES)))),
                    )
                ).as_py():
                    violations.append("derived_ultimate_controllers.parquet contains invalid control_status")
                if duc_tbl["conduit_entity_ids"].null_count > 0:
                    violations.append("derived_ultimate_controllers.parquet contains NULL conduit_entity_ids list")
                if duc_tbl["supporting_relationship_keys"].null_count > 0:
                    violations.append(
                        "derived_ultimate_controllers.parquet contains NULL supporting_relationship_keys list"
                    )
                subj_arr = duc_tbl["subject_entity_id"].combine_chunks()
                ctrl_arr = duc_tbl["ultimate_controller_entity_id"].combine_chunks()
                conduits_arr = duc_tbl["conduit_entity_ids"].combine_chunks()
                sup_arr = duc_tbl["supporting_relationship_keys"].combine_chunks()
                has_ctrl = pc.is_valid(ctrl_arr)
                if pc.any(pc.and_kleene(has_ctrl, pc.equal(ctrl_arr, subj_arr))).as_py():
                    violations.append(
                        "derived_ultimate_controllers.parquet contains self-controller row (ultimate_controller_entity_id == subject_entity_id)"
                    )
                sup_lens = pc.list_value_length(sup_arr)
                if pc.any(
                    pc.and_kleene(has_ctrl, pc.or_kleene(pc.is_null(sup_lens), pc.equal(sup_lens, 0)))
                ).as_py():
                    violations.append(
                        "derived_ultimate_controllers.parquet contains resolved controller with empty supporting_relationship_keys"
                    )
                conduits_flat = pc.list_flatten(conduits_arr)
                if len(conduits_flat) > 0:
                    if pc.any(
                        pc.or_kleene(
                            pc.is_null(conduits_flat),
                            pc.invert(pc.is_in(conduits_flat, value_set=pub_entities_arr)),
                        )
                    ).as_py():
                        violations.append(
                            "derived_ultimate_controllers.parquet.conduit_entity_ids references non-publishable entity"
                        )
                    parent_subjs = pc.take(subj_arr, pc.list_parent_indices(conduits_arr))
                    if pc.any(pc.equal(conduits_flat, parent_subjs)).as_py():
                        violations.append(
                            "derived_ultimate_controllers.parquet.conduit_entity_ids contains subject_entity_id"
                        )
                sup_flat = pc.list_flatten(sup_arr)
                if len(sup_flat) > 0:
                    if "projected_relationships" not in tables:
                        violations.append(
                            "derived_ultimate_controllers.parquet references supporting_relationship_keys without projected_relationships.parquet"
                        )
                    else:
                        pub_rel_keys_arr = pc.unique(
                            pc.drop_null(_as_string_col(tables["projected_relationships"]["relationship_key"]))
                        )
                        if pc.any(
                            pc.or_kleene(
                                pc.is_null(sup_flat),
                                pc.invert(pc.is_in(sup_flat, value_set=pub_rel_keys_arr)),
                            )
                        ).as_py():
                            violations.append(
                                "derived_ultimate_controllers.parquet.supporting_relationship_keys references non-publishable or absent relationship_key"
                            )

    people_rows = people_tbl.num_rows
    labels_rows = tables["entity_labels"].num_rows if "entity_labels" in tables else None
    identifiers_rows = tables["entity_identifiers"].num_rows if "entity_identifiers" in tables else None
    redirects_rows = tables["entity_redirects"].num_rows if "entity_redirects" in tables else None
    tables_audited = sorted(by_name)
    tables.clear()
    tbl = None
    non_pub = None
    people_tbl = None
    orgs_tbl = None
    people_id_col = None
    orgs_id_col = None
    id_tbl = None
    id_valid_tbl = None
    ident_triples_arr = None
    ident_pairs_arr = None
    answers = None
    units = None
    endpoints = None
    unit_rows = None
    oc = None
    le = None
    rd = None
    ej = None
    non_pos = None
    retracted = None
    rt = None
    ep_tbl = None
    pr_tbl = None
    wd = None
    non_acc = None

    pub_people_count = len(pub_people_arr)
    pub_orgs_count = len(pub_orgs_arr)
    search_entities_rows = 0
    pub_orgs_set: set[str] | None = None
    pub_people_set: set[str] | None = None
    if search_parquet_path is not None or v2_search_shards:
        # Build one reusable hash set per entity kind instead of rebuilding 10M+ element Arrow
        # pc.is_in() hash tables across every search row-group batch and every v2 search shard.
        pub_orgs_set = set(pub_orgs_arr.to_pylist())
        pub_people_set = set(pub_people_arr.to_pylist())
        pub_orgs_arr = None  # type: ignore[assignment]
        pub_people_arr = None  # type: ignore[assignment]
        pub_entities_arr = None  # type: ignore[assignment]
        pa.default_memory_pool().release_unused()

    search_entities_audited = False
    if search_parquet_path is not None:
        search_known_sha = known_hashes.get(search_parquet_path.resolve()) if known_hashes is not None else None
        search_entities_rows, se_violations = _audit_search_entities_parquet(
            search_parquet_path,
            pub_orgs_set=pub_orgs_set,
            pub_people_set=pub_people_set,
            orgs_rows=orgs_rows,
            people_rows=people_rows,
            labels_rows=labels_rows,
            identifiers_rows=identifiers_rows,
            redirects_rows=redirects_rows,
            require_zstd_and_sort=require_zstd_and_sort,
            known_sha256=search_known_sha,
        )
        violations.extend(se_violations)
        search_entities_audited = not se_violations

    if v2_search_shards:
        seen_se_keys: set[tuple[str, str]] = set()
        v2_se_total_rows = 0
        v2_se_rows_by_src: dict[str, int] = {}
        v2_se_violations_count = 0
        for src_val, bucket, spath in v2_search_shards:
            rel_s = spath.relative_to(root).as_posix()
            skey = (src_val, bucket)
            if skey in seen_se_keys:
                violations.append(f"v2 search shard duplicate (source_id={src_val!r}, shard_bucket={bucket!r}): {rel_s}")
                v2_se_violations_count += 1
            seen_se_keys.add(skey)
            s_known_sha = known_hashes.get(spath.resolve()) if known_hashes is not None else None
            s_rows, s_violations = _audit_search_entities_parquet(
                spath,
                pub_orgs_set=pub_orgs_set,
                pub_people_set=pub_people_set,
                orgs_rows=orgs_rows,
                people_rows=people_rows,
                labels_rows=labels_rows,
                identifiers_rows=identifiers_rows,
                redirects_rows=redirects_rows,
                require_zstd_and_sort=require_zstd_and_sort,
                known_sha256=s_known_sha,
                expected_source_id=src_val,
                label_override=rel_s,
            )
            violations.extend(s_violations)
            v2_se_violations_count += len(s_violations)
            v2_se_total_rows += s_rows
            v2_se_rows_by_src[src_val] = v2_se_rows_by_src.get(src_val, 0) + s_rows
        if v2_se_violations_count == 0 and (search_parquet_path is None or search_entities_audited):
            search_entities_audited = True
        else:
            search_entities_audited = False
        if search_parquet_path is not None and v2_se_total_rows != search_entities_rows:
            violations.append(
                f"v2 search_entities shards total rows {v2_se_total_rows} != unsharded search_entities rows {search_entities_rows}"
            )
        if search_parquet_path is None:
            search_entities_rows = v2_se_total_rows
        v2_se_sids = set(v2_se_rows_by_src)
        v2_is_ring1_subset = bool(v2_se_sids) and v2_se_sids <= SEARCH_ENTITIES_RING1_SOURCES
        if v2_se_rows_by_src.get("people", 0) != people_rows:
            violations.append(
                f"v2 search_entities people rows {v2_se_rows_by_src.get('people', 0)} != publishable people.parquet {people_rows}"
            )
        if v2_is_ring1_subset:
            v2_org_cnt = v2_se_rows_by_src.get("organizations", 0)
            if orgs_rows == 0:
                if v2_org_cnt != 0:
                    violations.append(
                        f"v2 search_entities organizations rows {v2_org_cnt} != publishable organizations.parquet 0"
                    )
            elif v2_org_cnt <= 0 or v2_org_cnt > orgs_rows:
                violations.append(
                    f"v2 search_entities Ring-1 organizations rows {v2_org_cnt} outside valid range [1, {orgs_rows}]"
                )
        else:
            if v2_se_rows_by_src.get("organizations", 0) != orgs_rows:
                violations.append(
                    f"v2 search_entities organizations rows {v2_se_rows_by_src.get('organizations', 0)} != publishable organizations.parquet {orgs_rows}"
                )
            if redirects_rows is not None and v2_se_rows_by_src.get("entity_redirects", 0) != redirects_rows:
                violations.append(
                    f"v2 search_entities entity_redirects rows {v2_se_rows_by_src.get('entity_redirects', 0)} != publishable entity_redirects.parquet {redirects_rows}"
                )
            if labels_rows is not None and v2_se_rows_by_src.get("entity_labels", 0) > labels_rows:
                violations.append(
                    f"v2 search_entities entity_labels rows {v2_se_rows_by_src.get('entity_labels', 0)} exceeds publishable entity_labels.parquet {labels_rows}"
                )
            if identifiers_rows is not None and v2_se_rows_by_src.get("entity_identifiers", 0) > identifiers_rows:
                violations.append(
                    f"v2 search_entities entity_identifiers rows {v2_se_rows_by_src.get('entity_identifiers', 0)} exceeds publishable entity_identifiers.parquet {identifiers_rows}"
                )

    site_shards_audited = False
    ss_dir_raw = root / _site_shards.SITE_SHARDS_DIRNAME
    if ss_dir_raw.is_symlink():
        violations.append(f"{_site_shards.SITE_SHARDS_DIRNAME} must not be a symlink")
    elif ss_dir_raw.exists():
        if not ss_dir_raw.is_dir():
            violations.append(f"{_site_shards.SITE_SHARDS_DIRNAME} must be a directory")
        else:
            try:
                ss_dir_resolved = ss_dir_raw.resolve(strict=True)
                ss_manifest_path = _resolve_no_symlink_under(
                    ss_dir_resolved,
                    _site_shards.MANIFEST_FILENAME,
                    boundary=ss_dir_resolved,
                    label=f"{_site_shards.SITE_SHARDS_DIRNAME}/{_site_shards.MANIFEST_FILENAME}",
                )
                if not ss_manifest_path.is_file():
                    raise FileNotFoundError(
                        f"Missing {_site_shards.SITE_SHARDS_DIRNAME}/{_site_shards.MANIFEST_FILENAME}"
                    )
                ss_raw_text = ss_manifest_path.read_bytes().decode("utf-8")
                _ss_doc, ss_shards_map, ss_conn_pref, _ss_names_pref, ss_examples_rel = (
                    _validate_site_shards_manifest_doc(json.loads(ss_raw_text), ss_raw_text)
                )
                _verify_site_shards_sentinels(
                    ss_dir_resolved,
                    ss_shards_map,
                    conn_prefix=ss_conn_pref,
                    examples_rel=ss_examples_rel,
                )
                site_shards_audited = True
            except Exception as exc:
                violations.append(f"{_site_shards.SITE_SHARDS_DIRNAME} audit failed: {exc}")

    search_entities_present = (
        search_parquet_path is not None
        or bool(v2_search_shards)
        or require_search_entities
        or (root / SEARCH_ENTITIES_DIR).exists()
    )
    if search_entities_present and not search_entities_audited:
        violations.append("search_entities is present/required but searchEntitiesAudited is False")

    if violations:
        raise PrivacyAuditError("Privacy audit failed:\n- " + "\n- ".join(violations))

    return {
        "passed": True,
        "publishablePeople": pub_people_count,
        "publishableOrganizations": pub_orgs_count,
        "publishableRelationships": rel_count,
        "publishableSearchEntities": search_entities_rows,
        "searchEntitiesAudited": search_entities_audited,
        "siteShardsAudited": site_shards_audited,
        "tablesAudited": tables_audited,
        "verifiedAt": _utc_now_iso(),
    }


def _audit_export_dir_impl(
    export_dir: Path,
    *,
    require_zstd_and_sort: bool = True,
    require_search_entities: bool = False,
    known_hashes: Mapping[Path, str] | None = None,
) -> dict[str, Any]:
    root = Path(export_dir).resolve(strict=True)
    dir_key, resolved_hashes, cached = _lookup_cached_audit(
        root,
        require_zstd_and_sort=require_zstd_and_sort,
        require_search_entities=require_search_entities,
        known_hashes=known_hashes,
    )
    if cached is not None:
        return cached
    report = _run_audit_export_dir(
        root,
        require_zstd_and_sort=require_zstd_and_sort,
        require_search_entities=require_search_entities,
        known_hashes=resolved_hashes,
    )
    _store_cached_audit(
        dir_key,
        require_zstd_and_sort=require_zstd_and_sort,
        require_search_entities=require_search_entities,
        report=report,
    )
    return report


def audit_export_dir(
    export_dir: Path,
    *,
    require_zstd_and_sort: bool = True,
    require_search_entities: bool = False,
) -> dict[str, Any]:
    """Fail-closed privacy, referential-integrity, statutory-wall, and Parquet audit of an export dir.

    Hashes EVERY Parquet file under `export_dir` in full and raises `PrivacyAuditError` on ANY
    violation. Reuses an in-process verified audit result only when every Parquet file's full
    SHA-256 digest matches a previously verified export with at least as strong flags.
    """
    return _audit_export_dir_impl(
        export_dir,
        require_zstd_and_sort=require_zstd_and_sort,
        require_search_entities=require_search_entities,
        known_hashes=None,
    )


_AUDIT_EXPORT_DIR_IMPL = audit_export_dir


_MIN_STRICT_SHARD_BYTES = 16 * 1024  # Below 16 KiB, a 41-col Parquet footer alone exceeds cap (legacy tiny-cap fixtures)


def _write_sharded_partition_streaming(
    sub: pa.Table,
    *,
    table_name: str,
    domain_col: str,
    dom_val: str,
    stage_dir: Path,
    max_shard_bytes: int,
    max_row_group_rows: int = PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = PARQUET_ROW_GROUP_MAX_BYTES,
    min_row_group_rows: int = 1,
    strict_shard_bytes: bool | None = None,
    seq: list[int],
) -> list[tuple[Path, _ParquetWriteResult]]:
    """Single-pass streaming Parquet row-group shard writer (eliminates recursive binary-split write amp).

    Streams bounded row groups directly into `_HashingFileSink` + `pq.ParquetWriter`, tracking exact
    compressed bytes written and rolling cleanly to the next shard before exceeding `max_shard_bytes`
    while computing exact `(sha256, bytes, rows, rowGroups)` in the same write pass.

    Fail-closed valid control: whenever a single row group exceeds `max_shard_bytes` under strict mode
    (`strict_shard_bytes=True`, or `strict_shard_bytes is None` with `max_shard_bytes >= 16 KiB` or
    `rg_rows > 1`), raises `ValueError` immediately.
    """
    if max_row_group_rows < 1:
        raise ValueError("max_row_group_rows must be >= 1")
    if max_row_group_bytes < 1:
        raise ValueError("max_row_group_bytes must be >= 1")
    if min_row_group_rows < 1 or min_row_group_rows > max_row_group_rows:
        raise ValueError("min_row_group_rows must be in [1, max_row_group_rows]")

    is_strict = (
        strict_shard_bytes
        if strict_shard_bytes is not None
        else (max_shard_bytes >= _MIN_STRICT_SHARD_BYTES)
    )
    dict_cols = _select_dictionary_columns(sub)

    # Measure exact empty-schema Parquet header+footer bytes (~0.05 ms in-memory) and real
    # per-row-group footer + ColumnIndex + OffsetIndex overhead on actual data samples so wide
    # string tables (e.g. 41-col organization_crosswalk with 15-86 KiB/RG footers) never
    # underestimate footer overhead.
    _empty_buf = io.BytesIO()
    pq.write_table(
        sub.slice(0, 0),
        _empty_buf,
        compression=PARQUET_COMPRESSION,
        compression_level=PARQUET_COMPRESSION_LEVEL,
        use_dictionary=dict_cols,
        dictionary_pagesize_limit=PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
        write_statistics=PARQUET_WRITE_STATISTICS,
        write_page_index=PARQUET_WRITE_PAGE_INDEX,
    )
    base_footer_bytes = _empty_buf.tell()
    if sub.num_rows > 0:
        s0 = sub.slice(0, 1)
        _b1 = io.BytesIO()
        _w1 = pq.ParquetWriter(
            _b1,
            sub.schema,
            compression=PARQUET_COMPRESSION,
            compression_level=PARQUET_COMPRESSION_LEVEL,
            use_dictionary=dict_cols,
            dictionary_pagesize_limit=PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
            write_statistics=PARQUET_WRITE_STATISTICS,
            write_page_index=PARQUET_WRITE_PAGE_INDEX,
        )
        _w1.write_table(s0, row_group_size=1)
        _pre1 = _b1.tell()
        _w1.close()
        _f1 = max(0, _b1.tell() - _pre1)

        s1 = sub.slice(sub.num_rows - 1, 1)
        _b2 = io.BytesIO()
        _w2 = pq.ParquetWriter(
            _b2,
            sub.schema,
            compression=PARQUET_COMPRESSION,
            compression_level=PARQUET_COMPRESSION_LEVEL,
            use_dictionary=dict_cols,
            dictionary_pagesize_limit=PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
            write_statistics=PARQUET_WRITE_STATISTICS,
            write_page_index=PARQUET_WRITE_PAGE_INDEX,
        )
        _w2.write_table(s0, row_group_size=1)
        _w2.write_table(s1, row_group_size=1)
        _pre2 = _b2.tell()
        _w2.close()
        _f2 = max(0, _b2.tell() - _pre2)

        est_per_rg_footer = max(256, _f2 - _f1, _f1 - base_footer_bytes)
        est_base_footer = max(base_footer_bytes, _f1 - est_per_rg_footer)
    else:
        est_base_footer = base_footer_bytes
        est_per_rg_footer = max(256, base_footer_bytes // 2)

    # Size each row group cleanly relative to max_shard_bytes:
    # - Production (>= 2x RG cap, e.g. 64 MiB): full 32,768 rows / 32 MiB uncompressed RGs.
    # - Caps above footer overhead: scale uncompressed RG budget to ~50% of available payload budget
    #   for tight 1-pass packing (keeping small test caps like 4096 packing multiple rows per shard).
    # - Legacy sub-footer fixture caps (e.g. 1 or 1024 with strict_shard_bytes is None): 1 row per shard.
    payload_budget = max_shard_bytes - est_base_footer - est_per_rg_footer
    if not is_strict and payload_budget <= 0:
        eff_rg_rows = max(min_row_group_rows, 1)
        target_arrow_bytes = 1
    else:
        eff_rg_rows = max_row_group_rows
        if max_shard_bytes >= max_row_group_bytes * 2:
            target_arrow_bytes = (
                max(1, int(max_row_group_bytes * 0.95))
                if max_row_group_bytes >= 1024
                else max_row_group_bytes
            )
        else:
            avail = max(1, payload_budget if payload_budget > 0 else max_shard_bytes)
            target_arrow_bytes = min(max_row_group_bytes, max(1, int(avail * 0.50)))

    def _open_shard() -> tuple[Path, BinaryIO, _HashingFileSink, pq.ParquetWriter]:
        seq[0] += 1
        tmp_path = stage_dir / f".part-{seq[0]:06d}.parquet.tmp"
        raw_fh = tmp_path.open("wb")
        sink = _HashingFileSink(raw_fh)
        try:
            writer = pq.ParquetWriter(
                sink,
                sub.schema,
                compression=PARQUET_COMPRESSION,
                compression_level=PARQUET_COMPRESSION_LEVEL,
                use_dictionary=dict_cols,
                dictionary_pagesize_limit=PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
                write_statistics=PARQUET_WRITE_STATISTICS,
                write_page_index=PARQUET_WRITE_PAGE_INDEX,
            )
        except BaseException:
            raw_fh.close()
            tmp_path.unlink(missing_ok=True)
            raise
        return tmp_path, raw_fh, sink, writer

    def _close_shard(
        tmp_path: Path,
        raw_fh: BinaryIO,
        sink: _HashingFileSink,
        writer: pq.ParquetWriter,
    ) -> tuple[_ParquetWriteResult, int]:
        pre_close_bytes = sink.bytes_written
        try:
            try:
                writer.close()
            finally:
                if not raw_fh.closed:
                    raw_fh.close()
            final_bytes = sink.bytes_written
            footer_bytes = max(0, final_bytes - pre_close_bytes)
            meta = pq.ParquetFile(tmp_path).metadata
            num_rgs = meta.num_row_groups
            max_rg_r = max((meta.row_group(i).num_rows for i in range(num_rgs)), default=0)
            max_rg_b = max((meta.row_group(i).total_byte_size for i in range(num_rgs)), default=0)
            res = _ParquetWriteResult(
                path=tmp_path,
                sha256=sink.hexdigest,
                bytes=final_bytes,
                rows=meta.num_rows,
                num_row_groups=num_rgs,
                max_row_group_rows=max_rg_r,
                max_row_group_uncompressed_bytes=max_rg_b,
            )
            return res, footer_bytes
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise

    def _rewrite_prefix_slices(prefix_slices: Sequence[tuple[int, int]]) -> tuple[Path, _ParquetWriteResult]:
        p_path, p_fh, p_sink, p_writer = _open_shard()
        try:
            for s_off, s_take in prefix_slices:
                p_writer.write_table(sub.slice(s_off, s_take), row_group_size=s_take)
            p_res, _ = _close_shard(p_path, p_fh, p_sink, p_writer)
            return p_path, p_res
        except BaseException:
            try:
                p_writer.close()
            except Exception:
                pass
            if not p_fh.closed:
                p_fh.close()
            p_path.unlink(missing_ok=True)
            raise

    slices: list[tuple[Path, _ParquetWriteResult]] = []
    n = sub.num_rows
    if n == 0:
        tmp_path, raw_fh, sink, writer = _open_shard()
        try:
            writer.write_table(sub)
            res, _ = _close_shard(tmp_path, raw_fh, sink, writer)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise
        if is_strict and res.bytes > max_shard_bytes:
            tmp_path.unlink(missing_ok=True)
            raise ValueError(
                f"Single empty shard ({res.bytes} bytes) in {table_name}.{domain_col}={dom_val!r} "
                f"exceeds max_shard_bytes ({max_shard_bytes})"
            )
        return [(tmp_path, res)]

    cur_handle: tuple[Path, BinaryIO, _HashingFileSink, pq.ParquetWriter] | None = None
    shard_rows = 0
    shard_rgs = 0
    shard_rg_slices: list[tuple[int, int]] = []
    max_obs_rg_bytes = 0
    max_obs_ratio = 0.0
    obs_base_footer = est_base_footer
    obs_per_rg_footer = est_per_rg_footer

    def _check_single_rg_oversize(rg_rows: int, actual_bytes: int, tmp_path: Path) -> None:
        if actual_bytes <= max_shard_bytes:
            return
        if is_strict or rg_rows > 1:
            tmp_path.unlink(missing_ok=True)
            raise ValueError(
                f"Single row group ({rg_rows} rows, {actual_bytes} bytes) in "
                f"{table_name}.{domain_col}={dom_val!r} exceeds max_shard_bytes ({max_shard_bytes})"
            )

    def _emit_or_peel_closed(
        tmp_path: Path,
        res: _ParquetWriteResult,
        footer_bytes: int,
        rg_slices: list[tuple[int, int]],
    ) -> int | None:
        """Finalize a closed shard; returns rewind offset if trailing RG(s) spilled over cap."""
        nonlocal obs_base_footer, obs_per_rg_footer
        if res.num_row_groups >= 1:
            net_rg_footer = max(0, footer_bytes - base_footer_bytes)
            per_rg = (net_rg_footer + res.num_row_groups - 1) // res.num_row_groups
            obs_per_rg_footer = max(obs_per_rg_footer, per_rg)
            obs_base_footer = max(obs_base_footer, base_footer_bytes + 256)
        if res.bytes <= max_shard_bytes:
            slices.append((tmp_path, res))
            return None
        if len(rg_slices) == 1:
            if not is_strict and rg_slices[0][1] > 1:
                # Tiny legacy cap (< 16 KiB) where schema+RG metadata exceeded cap on a small multi-row slice:
                # shrink to single-row slices for that boundary rather than failing legacy fixture tests.
                tmp_path.unlink(missing_ok=True)
                s_off, s_take = rg_slices[0]
                for r_idx in range(s_take):
                    if len(slices) >= 100:
                        raise ValueError(
                            f"Partition {table_name}.{domain_col}={dom_val!r} split into >100 shards "
                            "(max 100 for 2-digit shard_bucket '00'..'99'); increase shard_max_bytes"
                        )
                    r_path, r_res = _rewrite_prefix_slices([(s_off + r_idx, 1)])
                    slices.append((r_path, r_res))
                return None
            _check_single_rg_oversize(rg_slices[0][1], res.bytes, tmp_path)
            slices.append((tmp_path, res))
            return None

        # Multi-RG shard exceeded max_shard_bytes (entropy spike or wide-table footer growth).
        # Try peeling 1 trailing RG first; if that still exceeds max_shard_bytes, binary-search
        # the largest fitting prefix rg_slices[:k] (1 <= k < len(rg_slices)) and rewind to rg_slices[k][0].
        tmp_path.unlink(missing_ok=True)
        k_try = len(rg_slices) - 1
        cand_path, cand_res = _rewrite_prefix_slices(rg_slices[:k_try])
        if cand_res.bytes <= max_shard_bytes:
            slices.append((cand_path, cand_res))
            return rg_slices[k_try][0]

        best_k = 0
        best_pair: tuple[Path, _ParquetWriteResult] | None = None
        first_fail: tuple[Path, _ParquetWriteResult] | None = None
        if k_try == 1:
            first_fail = (cand_path, cand_res)
        else:
            cand_path.unlink(missing_ok=True)
            lo = 1
            hi = k_try - 1
            try:
                while lo <= hi:
                    mid = (lo + hi) // 2
                    m_path, m_res = _rewrite_prefix_slices(rg_slices[:mid])
                    if m_res.bytes <= max_shard_bytes:
                        if best_pair is not None:
                            best_pair[0].unlink(missing_ok=True)
                        best_k = mid
                        best_pair = (m_path, m_res)
                        lo = mid + 1
                    else:
                        if mid == 1:
                            if first_fail is not None:
                                first_fail[0].unlink(missing_ok=True)
                            first_fail = (m_path, m_res)
                        else:
                            m_path.unlink(missing_ok=True)
                        hi = mid - 1
            except BaseException:
                if best_pair is not None:
                    best_pair[0].unlink(missing_ok=True)
                if first_fail is not None:
                    first_fail[0].unlink(missing_ok=True)
                raise

        if best_pair is not None:
            if first_fail is not None:
                first_fail[0].unlink(missing_ok=True)
            slices.append(best_pair)
            return rg_slices[best_k][0]

        # Even a single RG (rg_slices[:1]) exceeded max_shard_bytes.
        if first_fail is None:
            first_path, first_res = _rewrite_prefix_slices(rg_slices[:1])
        else:
            first_path, first_res = first_fail
        if not is_strict and rg_slices[0][1] > 1:
            first_path.unlink(missing_ok=True)
            s_off, s_take = rg_slices[0]
            for r_idx in range(s_take):
                if len(slices) >= 100:
                    raise ValueError(
                        f"Partition {table_name}.{domain_col}={dom_val!r} split into >100 shards "
                        "(max 100 for 2-digit shard_bucket '00'..'99'); increase shard_max_bytes"
                    )
                r_path, r_res = _rewrite_prefix_slices([(s_off + r_idx, 1)])
                slices.append((r_path, r_res))
            return rg_slices[1][0]
        _check_single_rg_oversize(rg_slices[0][1], first_res.bytes, first_path)
        slices.append((first_path, first_res))
        return rg_slices[1][0]

    try:
        offset = 0
        while offset < n:
            if len(slices) >= 100:
                raise ValueError(
                    f"Partition {table_name}.{domain_col}={dom_val!r} split into >100 shards "
                    "(max 100 for 2-digit shard_bucket '00'..'99'); increase shard_max_bytes"
                )
            take = min(eff_rg_rows, n - offset)
            chunk = sub.slice(offset, take)
            while take > min_row_group_rows and chunk.nbytes > target_arrow_bytes:
                est = max(min_row_group_rows, int(take * (target_arrow_bytes / chunk.nbytes) * 0.9))
                take = min(max(min_row_group_rows, take // 2), est) if est >= take else est
                chunk = sub.slice(offset, take)

            # Roll cleanly to the next shard BEFORE writing `chunk` if adding it would exceed cap.
            if cur_handle is not None and shard_rows > 0:
                tmp_p, r_fh, s_sink, p_wr = cur_handle
                est_next_rg = max(max_obs_rg_bytes, int(chunk.nbytes * max_obs_ratio * 1.15) + 64)
                est_footer = obs_base_footer + obs_per_rg_footer * (shard_rgs + 1)
                if s_sink.bytes_written + est_next_rg + est_footer > max_shard_bytes:
                    cur_handle = None
                    res, f_bytes = _close_shard(tmp_p, r_fh, s_sink, p_wr)
                    rewind_off = _emit_or_peel_closed(tmp_p, res, f_bytes, shard_rg_slices)
                    shard_rows = 0
                    shard_rgs = 0
                    shard_rg_slices = []
                    if rewind_off is not None:
                        offset = rewind_off
                        continue
                    if len(slices) >= 100:
                        raise ValueError(
                            f"Partition {table_name}.{domain_col}={dom_val!r} split into >100 shards "
                            "(max 100 for 2-digit shard_bucket '00'..'99'); increase shard_max_bytes"
                        )

            if cur_handle is None:
                cur_handle = _open_shard()
                shard_rows = 0
                shard_rgs = 0
                shard_rg_slices = []

            tmp_p, r_fh, s_sink, p_wr = cur_handle
            before_bytes = s_sink.bytes_written
            p_wr.write_table(chunk, row_group_size=take)
            rg_written = s_sink.bytes_written - before_bytes
            shard_rows += take
            shard_rgs += 1
            shard_rg_slices.append((offset, take))
            max_obs_rg_bytes = max(max_obs_rg_bytes, rg_written)
            max_obs_ratio = max(max_obs_ratio, rg_written / max(1, chunk.nbytes))
            offset += take

            # Close now if at/over budget OR if we just wrote the final rows of the partition;
            # any peeled tail RGs rewind `offset` and re-enter the unified main loop.
            est_footer_now = obs_base_footer + obs_per_rg_footer * shard_rgs
            if offset >= n or s_sink.bytes_written + est_footer_now > max_shard_bytes:
                cur_handle = None
                res, f_bytes = _close_shard(tmp_p, r_fh, s_sink, p_wr)
                rewind_off = _emit_or_peel_closed(tmp_p, res, f_bytes, shard_rg_slices)
                shard_rows = 0
                shard_rgs = 0
                shard_rg_slices = []
                if rewind_off is not None:
                    offset = rewind_off
    except BaseException:
        if cur_handle is not None:
            tmp_p, r_fh, _s_sink, p_wr = cur_handle
            try:
                p_wr.close()
            except Exception:
                pass
            if not r_fh.closed:
                r_fh.close()
            tmp_p.unlink(missing_ok=True)
        for p, _ in slices:
            p.unlink(missing_ok=True)
        raise

    return slices


def _write_sharded_public_table(
    tbl: pa.Table,
    *,
    table_name: str,
    domain_col: str,
    sort_keys: tuple[str, ...],
    release_dir: Path,
    rel_prefix: str,
    clean_base: str,
    max_shard_bytes: int,
    written_hashes: dict[Path, str],
    max_row_group_rows: int = PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = PARQUET_ROW_GROUP_MAX_BYTES,
    min_row_group_rows: int = 1,
    strict_shard_bytes: bool | None = None,
) -> dict[str, Any]:
    """Shard a publishable table into composite `(domain_col, shard_bucket)` Parquet parts (`<= max_shard_bytes`).

    Uses a single-pass streaming Parquet row-group shard writer (`_write_sharded_partition_streaming`)
    that computes exact `(sha256, bytes, rows)` in the same write pass with zero binary-split write
    amplification. Keeps `domain_col` physically inside every Parquet part and guarantees unique
    `(domain_col, shard_bucket)` tuples compatible with DDK and DocSpec.
    """
    if isinstance(max_shard_bytes, bool) or not isinstance(max_shard_bytes, int) or max_shard_bytes < 1:
        raise ValueError(f"shard_max_bytes must be a positive integer >= 1, got {max_shard_bytes!r}")
    if domain_col not in tbl.column_names:
        raise ValueError(f"Cannot shard {table_name!r}: missing partition column {domain_col!r}")
    col = tbl[domain_col]
    if col.null_count > 0:
        raise ValueError(f"Cannot shard {table_name!r}: NULL value in partition column {domain_col!r}")
    distinct_vals = sorted({str(v) for v in pc.unique(col).to_pylist()})
    for val in distinct_vals:
        if not _SAFE_PARTITION_VAL_RE.fullmatch(val):
            raise ValueError(f"Unsafe partition value {val!r} in {table_name}.{domain_col}")

    actual_keys = _active_sort_keys(tbl, sort_keys)
    table_dir = release_dir / table_name
    table_dir.mkdir(parents=True, exist_ok=True)
    parts: list[dict[str, Any]] = []
    seq = [0]

    # Coalesce to sorted `shard_bucket` parts ONLY when every domain partition is estimated tiny
    # (< DEFAULT_COALESCE_TINY_PARTITION_BYTES) using a bounded <=4,096-row sample probe. Whenever
    # any domain partition is >= 1 MiB, keep `[domain_col, "shard_bucket"]` to preserve HTTP
    # partition pruning and per-domain 100-shard headroom.
    use_coalesced_buckets = False
    if max_shard_bytes >= DEFAULT_COALESCE_TINY_PARTITION_BYTES and len(distinct_vals) > 1:
        vc = pc.value_counts(col)
        largest_idx = max(range(len(vc)), key=lambda i: int(vc[i]["counts"].as_py()))
        largest_val = str(vc[largest_idx]["values"].as_py())
        largest_rows = int(vc[largest_idx]["counts"].as_py())
        largest_tbl = tbl.filter(pc.equal(tbl[domain_col], largest_val))
        sample_n = min(largest_rows, 4_096)
        sample_tbl = largest_tbl.slice(0, sample_n) if largest_rows > sample_n else largest_tbl
        probe_buf = io.BytesIO()
        pq.write_table(
            sample_tbl,
            probe_buf,
            compression=PARQUET_COMPRESSION,
            compression_level=PARQUET_COMPRESSION_LEVEL,
            use_dictionary=_select_dictionary_columns(sample_tbl),
            dictionary_pagesize_limit=PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
            write_statistics=PARQUET_WRITE_STATISTICS,
            write_page_index=PARQUET_WRITE_PAGE_INDEX,
        )
        est_largest_bytes = int(probe_buf.tell() * (largest_rows / max(1, sample_n)))
        if est_largest_bytes < DEFAULT_COALESCE_TINY_PARTITION_BYTES:
            use_coalesced_buckets = True

    with tempfile.TemporaryDirectory(prefix=f".shard-{table_name}-", dir=table_dir) as tmp_stage:
        stage_dir = Path(tmp_stage)
        if use_coalesced_buckets:
            ordered = tbl.sort_by([(k, "ascending", "at_end") for k in actual_keys]) if (actual_keys and tbl.num_rows > 1) else tbl
            slices = _write_sharded_partition_streaming(
                ordered,
                table_name=table_name,
                domain_col="shard_bucket",
                dom_val="all",
                stage_dir=stage_dir,
                max_shard_bytes=max_shard_bytes,
                max_row_group_rows=max_row_group_rows,
                max_row_group_bytes=max_row_group_bytes,
                min_row_group_rows=min_row_group_rows,
                strict_shard_bytes=strict_shard_bytes,
                seq=seq,
            )
            if len(slices) > 100:
                raise ValueError(
                    f"Table {table_name!r} split into {len(slices)} shards "
                    "(max 100 for 2-digit shard_bucket '00'..'99'); increase shard_max_bytes"
                )
            for b_idx, (tmp_path, written) in enumerate(slices):
                bucket = f"{b_idx:02d}"
                part_id = f"shard_bucket={bucket}"
                fname = f"part-{written.sha256[:12]}.parquet"
                dest = table_dir / part_id / fname
                dest.parent.mkdir(parents=True, exist_ok=True)
                os.replace(tmp_path, dest)
                written_hashes[dest.resolve()] = written.sha256
                part_rel = f"{rel_prefix}/{table_name}/{part_id}/{fname}"
                parts.append(
                    {
                        "partId": part_id,
                        "partitionValues": {"shard_bucket": bucket},
                        "path": part_rel,
                        "url": f"{clean_base}/{part_rel}",
                        "sha256": written.sha256,
                        "bytes": written.bytes,
                        "rows": written.rows,
                        "rowGroups": written.num_row_groups,
                    }
                )
            return {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in parts),
                "bytes": sum(p["bytes"] for p in parts),
                "sortKey": list(actual_keys),
                "partitionKeys": ["shard_bucket"],
                "parts": parts,
            }

        seen_pvals: set[tuple[str, str]] = set()
        for dom_val in distinct_vals:
            sub = tbl.filter(pc.equal(tbl[domain_col], dom_val))
            if actual_keys and sub.num_rows > 1:
                sub = sub.sort_by([(k, "ascending", "at_end") for k in actual_keys])
            slices = _write_sharded_partition_streaming(
                sub,
                table_name=table_name,
                domain_col=domain_col,
                dom_val=dom_val,
                stage_dir=stage_dir,
                max_shard_bytes=max_shard_bytes,
                max_row_group_rows=max_row_group_rows,
                max_row_group_bytes=max_row_group_bytes,
                min_row_group_rows=min_row_group_rows,
                strict_shard_bytes=strict_shard_bytes,
                seq=seq,
            )
            if len(slices) > 100:
                raise ValueError(
                    f"Partition {table_name}.{domain_col}={dom_val!r} split into {len(slices)} shards "
                    "(max 100 for 2-digit shard_bucket '00'..'99'); increase shard_max_bytes"
                )
            for b_idx, (tmp_path, written) in enumerate(slices):
                bucket = f"{b_idx:02d}"
                pkey = (dom_val, bucket)
                if pkey in seen_pvals:
                    raise RuntimeError(f"Duplicate partition tuple {pkey!r} in {table_name!r}")
                seen_pvals.add(pkey)
                part_id = f"{domain_col}={dom_val}/shard_bucket={bucket}"
                fname = f"part-{written.sha256[:12]}.parquet"
                dest = table_dir / f"{domain_col}={dom_val}" / f"shard_bucket={bucket}" / fname
                dest.parent.mkdir(parents=True, exist_ok=True)
                os.replace(tmp_path, dest)
                written_hashes[dest.resolve()] = written.sha256
                part_rel = f"{rel_prefix}/{table_name}/{part_id}/{fname}"
                parts.append(
                    {
                        "partId": part_id,
                        "partitionValues": {domain_col: dom_val, "shard_bucket": bucket},
                        "path": part_rel,
                        "url": f"{clean_base}/{part_rel}",
                        "sha256": written.sha256,
                        "bytes": written.bytes,
                        "rows": written.rows,
                        "rowGroups": written.num_row_groups,
                    }
                )

    return {
        "audience": "publishable",
        "rows": sum(p["rows"] for p in parts),
        "bytes": sum(p["bytes"] for p in parts),
        "sortKey": list(actual_keys),
        "partitionKeys": [domain_col, "shard_bucket"],
        "parts": parts,
    }


def _search_writer_supports_ring1(fn: Any) -> bool:
    """Return True if a search_entities writer explicitly declares Track 1 `ring1_only` parameter."""
    return "ring1_only" in inspect.signature(fn).parameters


def _resolve_search_dataset_input_location(
    *,
    search_input_uri: str | None,
    r2_bucket: str | None,
    r2_prefix: str,
    search_rel_path: str,
    search_url: str,
    local_fallback_path: Path,
) -> str:
    if search_input_uri is not None:
        return _validate_spicyengine_input_location(search_input_uri)
    if isinstance(r2_bucket, str) and r2_bucket.strip():
        clean_r2_prefix = validate_r2_prefix(r2_prefix)
        return _validate_spicyengine_input_location(
            f"r2://{r2_bucket.strip()}/{clean_r2_prefix}/{search_rel_path}"
        )
    parsed_search_url = urllib.parse.urlsplit(search_url)
    if (
        parsed_search_url.scheme in {"https", "s3", "r2"}
        and parsed_search_url.hostname
        and parsed_search_url.username is None
        and parsed_search_url.password is None
        and not parsed_search_url.query
        and not parsed_search_url.fragment
    ):
        return search_url
    return str(local_fallback_path.resolve())


def _materialize_search_table_input(
    tname: str,
    *,
    release_dir: Path,
    out_root: Path,
    v2_tables: Mapping[str, Mapping[str, Any]],
    scratch_dir: Path,
    duckdb_con_box: list[Any],
    columns: Sequence[str] | None = None,
) -> Path:
    """Return a single Parquet path for `write_search_entities_sharded()` without writing legacy monoliths to `release_dir`."""
    mono_path = release_dir / PUBLIC_TABLE_MAP[tname].output_filename
    if mono_path.is_file():
        return mono_path
    parts = v2_tables[tname]["parts"]
    part_paths = [out_root / p["path"] for p in parts]
    if len(part_paths) == 1:
        return part_paths[0]
    if not duckdb_con_box:
        duckdb_con_box.append(_open_bounded_export_duckdb(scratch_dir))
    con = duckdb_con_box[0]
    view_name = f"_se_in_{tname}"
    raw_name = f"_se_raw_{tname}"
    reg_raw = _register_duckdb_parquet_view(con, view_name, raw_name, part_paths)
    dest = scratch_dir / f"{tname}.parquet"
    dest_sql = "'" + dest.as_posix().replace("'", "''") + "'"
    try:
        if columns is not None:
            avail = set(pq.ParquetFile(part_paths[0]).schema_arrow.names)
            selected = [c for c in columns if c in avail]
            col_sql = ", ".join(f'"{c}"' for c in selected) if selected else "*"
        else:
            col_sql = "*"
        con.execute(
            f"COPY (SELECT {col_sql} FROM {view_name}) TO {dest_sql} (FORMAT PARQUET, COMPRESSION SNAPPY)"
        )
    finally:
        con.execute(f"DROP VIEW IF EXISTS {view_name}")
        if reg_raw:
            con.unregister(raw_name)
    return dest


def _emit_publication_v2(
    *,
    v1_manifest: Mapping[str, Any],
    out_root: Path,
    release_dir: Path,
    rel_prefix: str,
    clean_base: str,
    shard_max_bytes: int | None,
    emit_graph_artifacts: bool,
    emit_derived_tables: bool = False,
    emit_site_shards: bool = False,
    power_diff_prev_dir: Path | None = None,
    written_hashes: dict[Path, str],
    search_input_uri: str | None = None,
    r2_bucket: str | None = None,
    r2_prefix: str = DEFAULT_R2_PREFIX,
    release_slug: str = "",
    v2_pre_sharded: Mapping[str, dict[str, Any]] | None = None,
    defer_manifest_write: bool = False,
) -> dict[str, Any]:
    """Emit `publication.v2.json` with composite `(key, shard_bucket)` shards, optional CSR graph artifacts + active CSR + familyShards, optional derived tables, optional R2 site-shards, and optional static powerDiff."""
    if not isinstance(emit_site_shards, bool):
        raise ValueError(f"emit_site_shards must be a bool, got {emit_site_shards!r}")
    if emit_site_shards and not emit_graph_artifacts:
        raise ValueError("emit_site_shards=True requires emit_graph_artifacts=True")
    pre_sharded = v2_pre_sharded or {}
    v2_tables: dict[str, dict[str, Any]] = {}
    for tname, v1_entry in v1_manifest["tables"].items():
        if tname in pre_sharded:
            v2_tables[tname] = pre_sharded[tname]
            continue
        dom_col = SHARDED_TABLE_PARTITION_COLUMNS.get(tname)
        should_shard = (
            shard_max_bytes is not None
            and dom_col is not None
            and int(v1_entry["rows"]) > 0
            and int(v1_entry["bytes"]) > shard_max_bytes
        )
        if should_shard:
            assert shard_max_bytes is not None and dom_col is not None
            tbl = pq.read_table(out_root / v1_entry["path"])
            v2_tables[tname] = _write_sharded_public_table(
                tbl,
                table_name=tname,
                domain_col=dom_col,
                sort_keys=PUBLIC_TABLE_MAP[tname].sort_keys,
                release_dir=release_dir,
                rel_prefix=rel_prefix,
                clean_base=clean_base,
                max_shard_bytes=shard_max_bytes,
                written_hashes=written_hashes,
            )
            del tbl
        else:
            v2_tables[tname] = {
                "audience": "publishable",
                "rows": int(v1_entry["rows"]),
                "bytes": int(v1_entry["bytes"]),
                "sortKey": list(v1_entry["sortKey"]),
                "partitionKeys": [],
                "path": v1_entry["path"],
                "url": v1_entry["url"],
                "sha256": v1_entry["sha256"],
                "parts": [
                    {
                        "partId": "single",
                        "partitionValues": {},
                        "path": v1_entry["path"],
                        "url": v1_entry["url"],
                        "sha256": v1_entry["sha256"],
                        "bytes": int(v1_entry["bytes"]),
                        "rows": int(v1_entry["rows"]),
                        "rowGroups": int(v1_entry["rowGroups"]),
                    }
                ],
            }

    v1_se = v1_manifest.get("searchEntities")
    want_sharded_se = shard_max_bytes is not None and (v1_se is None or int(v1_se["rows"]) > 0)
    if want_sharded_se:
        assert shard_max_bytes is not None
        search_dir = release_dir / SEARCH_ENTITIES_DIR
        search_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="spicyentities-search-inputs-") as search_in_tmp:
            scratch_path = Path(search_in_tmp)
            merge_con_box: list[Any] = []
            try:
                orgs_in = _materialize_search_table_input(
                    "organizations",
                    release_dir=release_dir,
                    out_root=out_root,
                    v2_tables=v2_tables,
                    scratch_dir=scratch_path,
                    duckdb_con_box=merge_con_box,
                )
                labels_in = _materialize_search_table_input(
                    "entity_labels",
                    release_dir=release_dir,
                    out_root=out_root,
                    v2_tables=v2_tables,
                    scratch_dir=scratch_path,
                    duckdb_con_box=merge_con_box,
                )
                people_in = _materialize_search_table_input(
                    "people",
                    release_dir=release_dir,
                    out_root=out_root,
                    v2_tables=v2_tables,
                    scratch_dir=scratch_path,
                    duckdb_con_box=merge_con_box,
                )
                idents_in = _materialize_search_table_input(
                    "entity_identifiers",
                    release_dir=release_dir,
                    out_root=out_root,
                    v2_tables=v2_tables,
                    scratch_dir=scratch_path,
                    duckdb_con_box=merge_con_box,
                )
                redirects_in = _materialize_search_table_input(
                    "entity_redirects",
                    release_dir=release_dir,
                    out_root=out_root,
                    v2_tables=v2_tables,
                    scratch_dir=scratch_path,
                    duckdb_con_box=merge_con_box,
                )
                sharded_extra: dict[str, Any] = {}
                if _search_writer_supports_ring1(write_search_entities_sharded):
                    proj_in = _materialize_search_table_input(
                        "projected_relationships",
                        release_dir=release_dir,
                        out_root=out_root,
                        v2_tables=v2_tables,
                        scratch_dir=scratch_path,
                        duckdb_con_box=merge_con_box,
                        columns=("audience", "subject_entity_id", "object_entity_id"),
                    )
                    sharded_extra = {
                        "projected_relationships": proj_in,
                        "sources": sorted(SEARCH_ENTITIES_RING1_SOURCES),
                        "ring1_only": True,
                    }
            finally:
                if merge_con_box:
                    merge_con_box[0].close()
            with tempfile.TemporaryDirectory(prefix=".search-sharded-", dir=release_dir) as tmp_se:
                sharded_res = write_search_entities_sharded(
                    orgs_in,
                    labels_in,
                    people_in,
                    Path(tmp_se),
                    entity_identifiers=idents_in,
                    entity_redirects=redirects_in,
                    max_shard_bytes=shard_max_bytes,
                    **sharded_extra,
                )
                se_parts: list[dict[str, Any]] = []
                for shard in sharded_res["shards"]:
                    src_path = Path(shard["path"])
                    rel_within = src_path.relative_to(Path(tmp_se).resolve()).as_posix()
                    dest_path = search_dir / rel_within
                    dest_path.parent.mkdir(parents=True, exist_ok=True)
                    os.replace(src_path, dest_path)
                    written_hashes[dest_path.resolve()] = shard["sha256"]
                    part_rel = f"{rel_prefix}/{SEARCH_ENTITIES_DIR}/{rel_within}"
                    se_parts.append(
                        {
                            "partId": shard["partId"],
                            "partitionValues": dict(shard["partitionValues"]),
                            "path": part_rel,
                            "url": f"{clean_base}/{part_rel}",
                            "sha256": shard["sha256"],
                            "bytes": int(shard["bytes"]),
                            "rows": int(shard["rows"]),
                            "rowGroups": int(shard["rowGroups"]),
                        }
                    )
        if v1_se is not None:
            dm_entry_v2 = dict(v1_se["datasetManifest"])
            se_collection = v1_se["collection"]
            se_key_enc = dict(sharded_res.get("keyEncoding") or v1_se["keyEncoding"])
            se_sources = sorted(sharded_res.get("sources") or v1_se["sources"])
        else:
            # v2-only export (emit_legacy_v1=False): write search_entities/dataset.json pointing at sharded glob.
            sharded_glob_rel = f"{rel_prefix}/{SEARCH_ENTITIES_DIR}/source_id=*/shard_bucket=*/part-*.parquet"
            dataset_input_location = _resolve_search_dataset_input_location(
                search_input_uri=search_input_uri,
                r2_bucket=r2_bucket,
                r2_prefix=r2_prefix,
                search_rel_path=sharded_glob_rel,
                search_url=f"{clean_base}/{sharded_glob_rel}",
                local_fallback_path=search_dir,
            )
            eff_slug = release_slug or _slugify_release(str(v1_manifest["releaseId"]), str(v1_manifest["lockSha256"]))
            dm_doc = build_search_entities_dataset_manifest(
                dataset_input_location,
                release_id=str(v1_manifest["releaseId"]),
                release_slug=eff_slug,
            )
            dm_path = search_dir / SEARCH_ENTITIES_DATASET_FILENAME
            staged_dm = dm_path.with_name(f".{SEARCH_ENTITIES_DATASET_FILENAME}.tmp")
            dm_bytes = (json.dumps(dm_doc, indent=2, sort_keys=True) + "\n").encode("utf-8")
            staged_dm.write_bytes(dm_bytes)
            os.replace(staged_dm, dm_path)
            dm_rel = f"{rel_prefix}/{SEARCH_ENTITIES_DIR}/{SEARCH_ENTITIES_DATASET_FILENAME}"
            dm_entry_v2 = {
                "path": dm_rel,
                "url": f"{clean_base}/{dm_rel}",
                "sha256": sha256(dm_bytes).hexdigest(),
                "bytes": len(dm_bytes),
            }
            se_collection = SEARCH_ENTITIES_COLLECTION
            se_key_enc = dict(sharded_res.get("keyEncoding") or SEARCH_ENTITIES_KEY_ENCODING)
            se_sources = sorted(sharded_res.get("sources") or SEARCH_ENTITIES_SOURCES)
        v2_search_entities: dict[str, Any] = {
            "collection": se_collection,
            "audience": "publishable",
            "rows": int(sharded_res["rows"]),
            "bytes": int(sharded_res["bytes"]),
            "partitionKeys": list(sharded_res["partitionKeys"]),
            "keyEncoding": se_key_enc,
            "sources": se_sources,
            "parts": se_parts,
            "datasetManifest": dm_entry_v2,
        }
    else:
        assert v1_se is not None
        v2_search_entities = {
            "collection": v1_se["collection"],
            "audience": "publishable",
            "rows": int(v1_se["rows"]),
            "bytes": int(v1_se["bytes"]),
            "partitionKeys": [],
            "keyEncoding": dict(v1_se["keyEncoding"]),
            "sources": list(v1_se["sources"]),
            "parts": [
                {
                    "partId": "single",
                    "partitionValues": {},
                    "path": v1_se["path"],
                    "url": v1_se["url"],
                    "sha256": v1_se["sha256"],
                    "bytes": int(v1_se["bytes"]),
                    "rows": int(v1_se["rows"]),
                    "rowGroups": int(v1_se["rowGroups"]),
                }
            ],
            "datasetManifest": dict(v1_se["datasetManifest"]),
        }

    v2_manifest: dict[str, Any] = {
        "schemaVersion": SCHEMA_VERSION_V2,
        "releaseId": v1_manifest["releaseId"],
        "lockSha256": v1_manifest["lockSha256"],
        "publishedAt": v1_manifest["publishedAt"],
        "baseUrl": clean_base,
        "prefix": rel_prefix,
        "tables": v2_tables,
        "searchEntities": v2_search_entities,
        **({"coverageLedger": dict(v1_manifest["coverageLedger"])} if "coverageLedger" in v1_manifest else {}),
        "privacyAudit": dict(v1_manifest["privacyAudit"]),
        "statutoryNotice": v1_manifest["statutoryNotice"],
    }
    v2_path = out_root / "publication.v2.json"
    staged_v2 = v2_path.with_name("publication.v2.json.tmp")

    def _commit_v2_manifest() -> None:
        staged_v2.write_text(json.dumps(v2_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(staged_v2, v2_path)

    # Emit derived tables BEFORE writing any publication.v2.json on disk (alpha_icon reads Parquet directly).
    if emit_derived_tables:
        from spicyentities.derived.alpha_icon import (
            ALPHA_ICON_METHOD_VERSION,
            CONSTANT_ASSERTION_BASIS,
            PREDICATE_ORIENTATION,
            compute_alpha_icon,
        )

        pr_mono = release_dir / PUBLIC_TABLE_MAP["projected_relationships"].output_filename
        pr_input: Path | pa.Table
        if pr_mono.is_file():
            pr_input = pr_mono
        else:
            pr_parts = v2_tables["projected_relationships"]["parts"]
            if len(pr_parts) == 1:
                pr_input = out_root / pr_parts[0]["path"]
            elif "relationship_type" in v2_tables["projected_relationships"].get("partitionKeys", ()):
                ownership_paths = [
                    out_root / p["path"]
                    for p in pr_parts
                    if p.get("partitionValues", {}).get("relationship_type") in PREDICATE_ORIENTATION
                ]
                if not ownership_paths:
                    pr_input = pq.read_schema(out_root / pr_parts[0]["path"]).empty_table()
                elif len(ownership_paths) == 1:
                    pr_input = ownership_paths[0]
                else:
                    pr_input = pa.concat_tables([pq.read_table(p) for p in ownership_paths])
            else:
                import pyarrow.dataset as ds

                pr_dset = ds.dataset([out_root / p["path"] for p in pr_parts], format="parquet")
                pr_input = pr_dset.to_table(
                    filter=ds.field("relationship_type").isin(sorted(PREDICATE_ORIENTATION))
                )
        duc_filename = DERIVED_TABLE_FILENAMES["ultimate_controllers"]
        duc_path = release_dir / duc_filename
        tmp_duc = duc_path.with_name(f"{duc_filename}.tmp")
        try:
            _, alpha_stats = compute_alpha_icon(
                pr_input,
                output_path=tmp_duc,
                return_table=False,
            )
            os.replace(tmp_duc, duc_path)
        except BaseException:
            tmp_duc.unlink(missing_ok=True)
            staged_v2.unlink(missing_ok=True)
            v2_path.unlink(missing_ok=True)
            raise
        duc_sha = _sha256_file(duc_path)
        duc_bytes = duc_path.stat().st_size
        duc_rows = pq.ParquetFile(duc_path).metadata.num_rows
        duc_rel = f"{rel_prefix}/{duc_filename}"
        written_hashes[duc_path.resolve()] = duc_sha
        v2_manifest["derivedTables"] = {
            "audience": "publishable",
            "ultimate_controllers": {
                "assertionBasis": CONSTANT_ASSERTION_BASIS,
                "methodVersion": ALPHA_ICON_METHOD_VERSION,
                "path": duc_rel,
                "url": f"{clean_base}/{duc_rel}",
                "sha256": duc_sha,
                "bytes": int(duc_bytes),
                "rows": int(duc_rows),
                "stats": alpha_stats,
            },
        }

    needs_on_disk_v2_for_consumers = emit_graph_artifacts or power_diff_prev_dir is not None
    if needs_on_disk_v2_for_consumers:
        # Never write an unaudited publication.v2.json claiming privacyAudit.passed == True.
        # If no prior audit ran (default v2-only mode), run the fail-closed privacy audit BEFORE
        # exposing publication.v2.json to export_csr_parquet() / DossierSource(), and remove it in
        # finally when defer_manifest_write=True so only post-final-audit commit publishes it.
        if v2_manifest["privacyAudit"].get("passed") is not True:
            if audit_export_dir is _AUDIT_EXPORT_DIR_IMPL:
                pre_consumer_audit = _audit_export_dir_impl(
                    release_dir,
                    require_zstd_and_sort=True,
                    require_search_entities=True,
                    known_hashes=written_hashes,
                )
            else:
                pre_consumer_audit = audit_export_dir(
                    release_dir,
                    require_zstd_and_sort=True,
                    require_search_entities=True,
                )
            if v2_manifest.get("searchEntities") is not None and pre_consumer_audit.get("searchEntitiesAudited") is not True:
                raise PrivacyAuditError(
                    "Privacy audit refused: pre-consumer audit did not verify searchEntities (searchEntitiesAudited=False)"
                )
            v2_manifest["privacyAudit"] = {
                **v2_manifest["privacyAudit"],
                "passed": True,
                "publishablePeople": pre_consumer_audit["publishablePeople"],
                "publishableOrganizations": pre_consumer_audit["publishableOrganizations"],
                "publishableRelationships": pre_consumer_audit["publishableRelationships"],
                "publishableSearchEntities": pre_consumer_audit["publishableSearchEntities"],
                "searchEntitiesAudited": pre_consumer_audit["searchEntitiesAudited"],
                "verifiedAt": pre_consumer_audit["verifiedAt"],
            }
        try:
            _commit_v2_manifest()

            if emit_graph_artifacts:
                from spicyentities.entity_graph import export_csr_parquet

                csr_kwargs: dict[str, Any] = {
                    "emit_family_shards": True,
                    "max_family_shard_bytes": GRAPH_FAMILY_SHARD_MAX_BYTES,
                }
                if "emit_active_csr" in inspect.signature(export_csr_parquet).parameters:
                    csr_kwargs["emit_active_csr"] = True
                csr_res = export_csr_parquet(out_root, release_dir, **csr_kwargs)
                topo_rel = f"{rel_prefix}/graph_topology.parquet"
                nodes_rel = f"{rel_prefix}/graph_nodes.parquet"
                written_hashes[(release_dir / "graph_topology.parquet").resolve()] = csr_res["topology"]["sha256"]
                written_hashes[(release_dir / "graph_nodes.parquet").resolve()] = csr_res["nodes"]["sha256"]
                family_shards_manifest: dict[str, dict[str, Any]] = {}
                for fam, fam_info in sorted((csr_res.get("family_shards") or {}).items()):
                    fam_rel = f"{rel_prefix}/{fam_info['rel_path']}"
                    written_hashes[Path(fam_info["path"]).resolve()] = fam_info["sha256"]
                    family_shards_manifest[fam] = {
                        "path": fam_rel,
                        "url": f"{clean_base}/{fam_rel}",
                        "sha256": fam_info["sha256"],
                        "bytes": int(fam_info["bytes"]),
                        "rows": int(fam_info["rows"]),
                    }
                active_manifest: dict[str, dict[str, Any]] | None = None
                if csr_res.get("active"):
                    act_res = csr_res["active"]
                    act_topo_rel = f"{rel_prefix}/{act_res['topology']['rel_path']}"
                    act_nodes_rel = f"{rel_prefix}/{act_res['nodes']['rel_path']}"
                    written_hashes[Path(act_res["topology"]["path"]).resolve()] = act_res["topology"]["sha256"]
                    written_hashes[Path(act_res["nodes"]["path"]).resolve()] = act_res["nodes"]["sha256"]
                    active_manifest = {
                        "topology": {
                            "path": act_topo_rel,
                            "url": f"{clean_base}/{act_topo_rel}",
                            "sha256": act_res["topology"]["sha256"],
                            "bytes": int(act_res["topology"]["bytes"]),
                            "rows": int(act_res["topology"]["rows"]),
                        },
                        "nodes": {
                            "path": act_nodes_rel,
                            "url": f"{clean_base}/{act_nodes_rel}",
                            "sha256": act_res["nodes"]["sha256"],
                            "bytes": int(act_res["nodes"]["bytes"]),
                            "rows": int(act_res["nodes"]["rows"]),
                        },
                    }
                v2_manifest["graphArtifacts"] = {
                    "audience": "publishable",
                    "topology": {
                        "path": topo_rel,
                        "url": f"{clean_base}/{topo_rel}",
                        "sha256": csr_res["topology"]["sha256"],
                        "bytes": int(csr_res["topology"]["bytes"]),
                        "rows": int(csr_res["topology"]["rows"]),
                    },
                    "nodes": {
                        "path": nodes_rel,
                        "url": f"{clean_base}/{nodes_rel}",
                        "sha256": csr_res["nodes"]["sha256"],
                        "bytes": int(csr_res["nodes"]["bytes"]),
                        "rows": int(csr_res["nodes"]["rows"]),
                    },
                    **({"active": active_manifest} if active_manifest is not None else {}),
                    **({"familyShards": family_shards_manifest} if family_shards_manifest else {}),
                }
                if power_diff_prev_dir is not None or not defer_manifest_write:
                    _commit_v2_manifest()

            if emit_site_shards:
                pr_part_paths = [
                    out_root / p["path"] for p in v2_tables["projected_relationships"]["parts"]
                ]
                duc_input_path = (
                    (release_dir / DERIVED_TABLE_FILENAMES["ultimate_controllers"])
                    if emit_derived_tables
                    else None
                )
                ss_release_id = str(v1_manifest["releaseId"])
                ss_out_dir = release_dir / _site_shards.SITE_SHARDS_DIRNAME
                ss_summary = _site_shards.export_site_shards_from_parquets(
                    release_id=ss_release_id,
                    nodes_path=release_dir / "graph_nodes.parquet",
                    projected_relationships_paths=pr_part_paths,
                    output_dir=ss_out_dir,
                    ultimate_controllers_path=duc_input_path,
                    rel_prefix=rel_prefix,
                    base_url=clean_base,
                )
                written_hashes[(ss_out_dir / _site_shards.MANIFEST_FILENAME).resolve()] = ss_summary[
                    "manifestSha256"
                ]
                v2_manifest["siteShards"] = _site_shards.build_site_shards_manifest_entry(
                    ss_release_id,
                    ss_summary,
                    rel_prefix=rel_prefix,
                    base_url=clean_base,
                )
                if not defer_manifest_write:
                    _commit_v2_manifest()

            if power_diff_prev_dir is not None:
                from spicyentities.dossier import DossierSource
                from spicyentities.power_diff import write_power_diff_artifacts

                pd_res = write_power_diff_artifacts(
                    DossierSource(public_dir=Path(power_diff_prev_dir)),
                    DossierSource(public_dir=out_root),
                    release_dir,
                    rel_prefix=rel_prefix,
                    base_url=clean_base,
                )
                for wpath, wsha in pd_res["written_files"].items():
                    written_hashes[wpath] = wsha
                v2_manifest["powerDiff"] = pd_res["powerDiff"]
                if not defer_manifest_write:
                    _commit_v2_manifest()
        except BaseException:
            staged_v2.unlink(missing_ok=True)
            v2_path.unlink(missing_ok=True)
            raise
        finally:
            if defer_manifest_write:
                staged_v2.unlink(missing_ok=True)
                v2_path.unlink(missing_ok=True)
    elif not defer_manifest_write:
        try:
            _commit_v2_manifest()
        except BaseException:
            staged_v2.unlink(missing_ok=True)
            v2_path.unlink(missing_ok=True)
            raise
    return v2_manifest


def export_public_release(
    catalog_dir: Path,
    output_dir: Path,
    *,
    data_dir: Path | None = None,
    base_url: str = DEFAULT_BASE_URL,
    expected_lock_sha256: str | None = None,
    published_at: str | None = None,
    search_input_uri: str | None = None,
    r2_bucket: str | None = None,
    r2_prefix: str = DEFAULT_R2_PREFIX,
    emit_v2: bool = True,
    emit_legacy_v1: bool = False,
    shard_max_bytes: int | None = _SHARD_MAX_BYTES_DEFAULT,
    emit_graph_artifacts: bool = False,
    emit_derived_tables: bool = False,
    emit_site_shards: bool = False,
    power_diff_prev_dir: Path | None = None,
) -> dict[str, Any]:
    """Export a compiled catalog's `publishable`-only tables, run fail-closed audit, and write sharded `publication.v2.json` by default (opt-in `emit_legacy_v1=True` for legacy `publication.v1.json`)."""
    if not isinstance(emit_v2, bool):
        raise ValueError(f"emit_v2 must be a bool, got {emit_v2!r}")
    if not isinstance(emit_legacy_v1, bool):
        raise ValueError(f"emit_legacy_v1 must be a bool, got {emit_legacy_v1!r}")
    if not isinstance(emit_site_shards, bool):
        raise ValueError(f"emit_site_shards must be a bool, got {emit_site_shards!r}")
    if emit_site_shards and (not emit_v2 or not emit_graph_artifacts):
        raise ValueError(
            "emit_site_shards=True requires both emit_v2=True and emit_graph_artifacts=True"
        )
    explicit_shard_max_bytes = None if shard_max_bytes is _SHARD_MAX_BYTES_DEFAULT else shard_max_bytes
    if explicit_shard_max_bytes is not None and (
        isinstance(explicit_shard_max_bytes, bool)
        or not isinstance(explicit_shard_max_bytes, int)
        or explicit_shard_max_bytes < 1
    ):
        raise ValueError(
            f"shard_max_bytes must be a positive integer >= 1 or None, got {explicit_shard_max_bytes!r}"
        )
    will_emit_v2 = bool(
        emit_v2
        or explicit_shard_max_bytes is not None
        or emit_graph_artifacts
        or emit_derived_tables
        or power_diff_prev_dir is not None
    )
    if not emit_legacy_v1 and not will_emit_v2:
        raise ValueError(
            "emit_legacy_v1=False requires emit_v2=True (or shard_max_bytes / emit_graph_artifacts / "
            "emit_derived_tables / power_diff_prev_dir)"
        )
    effective_shard_max_bytes: int | None = (
        (DEFAULT_V2_SHARD_MAX_BYTES if shard_max_bytes is _SHARD_MAX_BYTES_DEFAULT else shard_max_bytes)
        if will_emit_v2
        else None
    )
    direct_v2_shard = (not emit_legacy_v1) and will_emit_v2 and (effective_shard_max_bytes is not None)
    verified = verify_compiled_catalog(
        catalog_dir,
        data_dir=data_dir,
        expected_lock_sha256=expected_lock_sha256,
    )
    release_slug = _slugify_release(verified.release_id, verified.lock_sha256)
    rel_prefix = f"releases/{release_slug}"
    out_root = Path(output_dir).resolve()
    release_dir = out_root / rel_prefix
    release_dir.mkdir(parents=True, exist_ok=True)

    internal_rows_dropped = 0
    clean_base = base_url.rstrip("/")
    raw_tables_manifest: dict[str, dict[str, Any]] = {}
    v2_pre_sharded: dict[str, dict[str, Any]] = {}
    table_part_paths: dict[str, list[Path]] = {}
    written_hashes: dict[Path, str] = {}

    def _write_public_table(name: str, tbl: pa.Table) -> None:
        spec = PUBLIC_TABLE_MAP[name]
        dom_col = SHARDED_TABLE_PARTITION_COLUMNS.get(name)
        if direct_v2_shard and dom_col is not None and tbl.num_rows > 0:
            assert effective_shard_max_bytes is not None
            # Cheap uncompressed bound avoids sorting & writing a doomed multi-GiB monolith only to delete it.
            if tbl.nbytes <= effective_shard_max_bytes:
                dest = release_dir / spec.output_filename
                actual_keys, written = _write_optimized_parquet_with_meta(tbl, dest, spec.sort_keys)
                if written.bytes <= effective_shard_max_bytes:
                    written_hashes[dest.resolve()] = written.sha256
                    table_part_paths[name] = [dest]
                    rel_path = f"{rel_prefix}/{spec.output_filename}"
                    raw_tables_manifest[name] = {
                        "path": rel_path,
                        "url": f"{clean_base}/{rel_path}",
                        "sha256": written.sha256,
                        "bytes": written.bytes,
                        "rows": written.rows,
                        "rowGroups": written.num_row_groups,
                        "sortKey": list(actual_keys),
                        "audience": "publishable",
                    }
                    return
                dest.unlink(missing_ok=True)
            v2_entry = _write_sharded_public_table(
                tbl,
                table_name=name,
                domain_col=dom_col,
                sort_keys=spec.sort_keys,
                release_dir=release_dir,
                rel_prefix=rel_prefix,
                clean_base=clean_base,
                max_shard_bytes=effective_shard_max_bytes,
                written_hashes=written_hashes,
            )
            v2_pre_sharded[name] = v2_entry
            table_part_paths[name] = [out_root / p["path"] for p in v2_entry["parts"]]
            raw_tables_manifest[name] = {
                "rows": v2_entry["rows"],
                "bytes": v2_entry["bytes"],
                "sortKey": list(v2_entry["sortKey"]),
                "audience": "publishable",
            }
            return
        dest = release_dir / spec.output_filename
        actual_keys, written = _write_optimized_parquet_with_meta(tbl, dest, spec.sort_keys)
        written_hashes[dest.resolve()] = written.sha256
        table_part_paths[name] = [dest]
        rel_path = f"{rel_prefix}/{spec.output_filename}"
        raw_tables_manifest[name] = {
            "path": rel_path,
            "url": f"{clean_base}/{rel_path}",
            "sha256": written.sha256,
            "bytes": written.bytes,
            "rows": written.rows,
            "rowGroups": written.num_row_groups,
            "sortKey": list(actual_keys),
            "audience": "publishable",
        }

    # 1. Spine tables: people and organizations (strictly read-only publishable filter); evict *_raw immediately.
    rev = seed_revision(verified.release_id) or 0
    eff_published_at = published_at or _utc_now_iso()
    as_of_str: str | None = None
    # Peek release as_of up front so entity_identifiers.observed_at > as_of scrubs cleanly on step 2.
    for _as_of_src in ("person_crosswalk", "entity_resolution", "projected_relationships", "relationship_episodes"):
        _as_of_path = verified.table_paths.get(_as_of_src)
        if _as_of_path is None:
            continue
        _pf_schema = pq.read_schema(_as_of_path)
        if "as_of" in _pf_schema.names:
            as_of_str = _extract_as_of(pq.read_table(_as_of_path, columns=["as_of"]))
            if as_of_str is not None:
                break

    people_raw = pq.read_table(verified.table_paths["people"])
    people_pub = _filter_publishable_audience(people_raw)
    people_total = people_raw.num_rows
    people_pub_count = people_pub.num_rows
    people_by_role = _grouped_audience_counts(people_raw, people_pub, "primary_role")
    internal_rows_dropped += people_total - people_pub_count
    del people_raw

    orgs_raw = pq.read_table(verified.table_paths["organizations"])
    orgs_pub = _filter_publishable_audience(orgs_raw)
    pub_org_arr = pc.unique(pc.drop_null(_as_string_col(orgs_pub["org_id"])))
    orgs_pub = _filter_in_set(orgs_pub, "parent_org_id", pub_org_arr, allow_null=True)
    # Recompute fixed-point org set in Arrow (zero multi-million-row Python sets)
    while True:
        next_org_arr = pc.unique(pc.drop_null(_as_string_col(orgs_pub["org_id"])))
        if len(next_org_arr) == len(pub_org_arr):
            break
        pub_org_arr = next_org_arr
        orgs_pub = _filter_in_set(orgs_pub, "parent_org_id", pub_org_arr, allow_null=True)
    orgs_total = orgs_raw.num_rows
    orgs_pub_count = orgs_pub.num_rows
    orgs_by_kind = _grouped_audience_counts(orgs_raw, orgs_pub, "org_kind")
    synthetic_org_raw = _count_matching_rows(orgs_raw, "canonical_name", _SYNTHETIC_SEED_ORG_NAME)
    synthetic_org_pub = _count_matching_rows(orgs_pub, "canonical_name", _SYNTHETIC_SEED_ORG_NAME)
    internal_rows_dropped += orgs_total - orgs_pub_count
    del orgs_raw

    pub_people_arr = pc.unique(pc.drop_null(_as_string_col(people_pub["person_id"])))
    pub_entity_arr = pc.unique(pa.chunked_array([pub_people_arr, pub_org_arr]))

    # 2. entity_identifiers (strictly read-only audience filter for rev >= 68; legacy endpoint + hold filter for rev < 68)
    id_raw = pq.read_table(verified.table_paths["entity_identifiers"])
    identifiers_total = id_raw.num_rows
    held_witness_revision_keys = (
        int(pc.sum(_held_witness(id_raw["source_system"], id_raw["source_identifier"])).as_py() or 0)
        if {"source_system", "source_identifier"} <= set(id_raw.column_names) and id_raw.num_rows > 0
        else 0
    )
    ein_total = _count_matching_rows(id_raw, "source_system", "ein")
    synthetic_ein_raw = _count_system_identifier_rows(id_raw, "ein", _SYNTHETIC_SEED_EIN)
    if "audience" in id_raw.column_names:
        id_pub = _filter_publishable_audience(id_raw)
    else:
        if rev >= 68:
            raise ValueError(
                f"entity_identifiers.parquet is missing required 'audience' column for {verified.release_id!r}"
            )
        id_pub = id_raw
        if {"source_system", "source_identifier"} <= set(id_pub.column_names) and id_pub.num_rows > 0:
            id_pub = id_pub.filter(pc.invert(_held_witness(id_pub["source_system"], id_pub["source_identifier"])))
    if "person_id" in id_pub.column_names and "org_id" in id_pub.column_names:
        p_col = id_pub["person_id"]
        o_col = id_pub["org_id"]
        p_ok = pc.or_kleene(pc.is_null(p_col), pc.is_in(p_col, value_set=pub_people_arr))
        o_ok = pc.or_kleene(pc.is_null(o_col), pc.is_in(o_col, value_set=pub_org_arr))
        has_one = pc.or_kleene(pc.is_valid(p_col), pc.is_valid(o_col))
        id_pub = id_pub.filter(pc.and_kleene(pc.and_kleene(p_ok, o_ok), has_one))
    elif "entity_id" in id_pub.column_names:
        id_pub = _filter_in_set(id_pub, "entity_id", pub_entity_arr, allow_null=False)
    identifiers_pub_count = id_pub.num_rows
    id_pub = _scrub_public_temporal_sentinels(
        id_pub,
        table_name="entity_identifiers",
        release_as_of=_parse_optional_iso_date(as_of_str),
    )
    ein_publishable = _count_matching_rows(id_pub, "source_system", "ein")
    synthetic_ein_pub = _count_system_identifier_rows(id_pub, "ein", _SYNTHETIC_SEED_EIN)
    if synthetic_ein_pub > 0 or synthetic_org_pub > 0:
        raise PrivacyAuditError(
            f"Constructed synthetic seed fixture ein={_SYNTHETIC_SEED_EIN} ({_SYNTHETIC_SEED_ORG_NAME}) "
            f"leaked into public export (orgs={synthetic_org_pub}, identifiers={synthetic_ein_pub})"
        )
    synthetic_internal_rows = max(synthetic_ein_raw, synthetic_org_raw)
    internal_rows_dropped += identifiers_total - identifiers_pub_count
    del id_raw

    # Write spine tables + entity_identifiers now and release all three immediately; downstream
    # entity_resolution / entity_judgements / witness_appearance_decisions joins stream directly
    # against these written Parquet files via bounded DuckDB SQL (zero 23M-tuple Python sets).
    _write_public_table("people", people_pub)
    del people_pub
    _write_public_table("organizations", orgs_pub)
    del orgs_pub
    _write_public_table("entity_identifiers", id_pub)
    del id_pub

    # person_crosswalk (strictly read-only filter; identifier_count computed in DocSpec SQL)
    pcw_raw = pq.read_table(verified.table_paths["person_crosswalk"])
    as_of_str = as_of_str or _extract_as_of(pcw_raw)
    pcw_pub = _filter_in_set(_filter_publishable_audience(pcw_raw), "person_id", pub_people_arr, allow_null=False)
    internal_rows_dropped += pcw_raw.num_rows - pcw_pub.num_rows
    del pcw_raw
    _write_public_table("person_crosswalk", pcw_pub)
    del pcw_pub

    # 3. Remaining public tables: project, evict *_raw, write Parquet with hash-on-write, evict *_pub.
    has_gov = bool(GOVERNMENT_NAMES.intersection(verified.table_paths))
    gov_unit_arr: pa.Array | None = None
    if has_gov:
        for name in sorted(GOVERNMENT_NAMES):
            gov_tbl = pq.read_table(verified.table_paths[name])
            _assert_publishable_input(gov_tbl, name, require_column=True)
            if name == "government_units":
                gov_unit_arr = pc.unique(pc.drop_null(_as_string_col(gov_tbl["gov_unit_id"])))
            _write_public_table(name, gov_tbl)
            del gov_tbl

    ident_parquet_paths = table_part_paths["entity_identifiers"]
    res_allowed_parquets: list[tuple[Path, str]] = [
        *((p, "person_id") for p in table_part_paths["people"]),
        *((p, "org_id") for p in table_part_paths["organizations"]),
    ]
    if has_gov and "government_units" in table_part_paths:
        res_allowed_parquets.extend((p, "gov_unit_id") for p in table_part_paths["government_units"])

    with tempfile.TemporaryDirectory(prefix="spicyentities-export-duckdb-") as duckdb_tmp:
        export_con = _open_bounded_export_duckdb(Path(duckdb_tmp))
        try:
            resolution_arr = (
                pc.unique(pa.chunked_array([pub_entity_arr, gov_unit_arr]))
                if gov_unit_arr is not None
                else pub_entity_arr
            )
            er_raw = pq.read_table(verified.table_paths["entity_resolution"])
            as_of_str = as_of_str or _extract_as_of(er_raw)
            er_pub = _filter_publishable_audience(er_raw)
            er_pub = _filter_in_set(er_pub, "entity_id", resolution_arr, allow_null=False)
            er_pub = _filter_in_set(er_pub, "current_entity_id", resolution_arr, allow_null=True)
            er_pub = _filter_space_separated_ids_duckdb(
                export_con, er_pub, "successor_entity_ids", res_allowed_parquets
            )
            er_pub = _filter_space_separated_ids_duckdb(
                export_con, er_pub, "current_successor_entity_ids", res_allowed_parquets
            )
            internal_rows_dropped += er_raw.num_rows - er_pub.num_rows
            del er_raw, gov_unit_arr, resolution_arr
            _write_public_table("entity_resolution", er_pub)
            del er_pub

            ocw_raw = pq.read_table(verified.table_paths["organization_crosswalk"])
            ocw_pub = _filter_in_set(_filter_publishable_audience(ocw_raw), "org_id", pub_org_arr, allow_null=False)
            ocw_pub = _filter_in_set(ocw_pub, "parent_org_id", pub_org_arr, allow_null=True)
            internal_rows_dropped += ocw_raw.num_rows - ocw_pub.num_rows
            del ocw_raw
            _write_public_table("organization_crosswalk", ocw_pub)
            del ocw_pub

            lab_raw = pq.read_table(verified.table_paths["entity_labels"])
            lab_pub = _filter_public_entity_labels(
                _filter_in_set(_filter_publishable_audience(lab_raw), "entity_id", pub_entity_arr, allow_null=False)
            )
            internal_rows_dropped += lab_raw.num_rows - lab_pub.num_rows
            del lab_raw
            _write_public_table("entity_labels", lab_pub)
            del lab_pub

            le_raw = pq.read_table(verified.table_paths["entity_lifecycle_events"])
            le_pub = _filter_in_set(_filter_publishable_audience(le_raw), "entity_id", pub_entity_arr, allow_null=False)
            le_pub = _filter_in_set(le_pub, "related_entity_id", pub_entity_arr, allow_null=True)
            internal_rows_dropped += le_raw.num_rows - le_pub.num_rows
            del le_raw
            _write_public_table("entity_lifecycle_events", le_pub)
            del le_pub

            rd_raw = pq.read_table(verified.table_paths["entity_redirects"])
            rd_pub = _filter_publishable_audience(rd_raw)
            rd_pub = _filter_in_set(rd_pub, "superseded_id", pub_entity_arr, allow_null=False)
            rd_pub = _filter_in_set(rd_pub, "current_id", pub_entity_arr, allow_null=False)
            rd_pub = _filter_in_set(rd_pub, "target_entity_id", pub_entity_arr, allow_null=True)
            rd_pub = _filter_in_set(rd_pub, "entity_id", pub_entity_arr, allow_null=True)
            internal_rows_dropped += rd_raw.num_rows - rd_pub.num_rows
            del rd_raw
            _write_public_table("entity_redirects", rd_pub)
            del rd_pub

            ej_raw = pq.read_table(verified.table_paths["entity_judgements"])
            ej_pub = _filter_publishable_audience(ej_raw)
            if "judgement" in ej_pub.column_names and ej_pub.num_rows > 0:
                ej_pub = ej_pub.filter(
                    pc.and_kleene(pc.is_valid(ej_pub["judgement"]), pc.equal(ej_pub["judgement"], "positive"))
                )
            if "retracted_at" in ej_pub.column_names and ej_pub.num_rows > 0:
                ej_pub = ej_pub.filter(pc.is_null(ej_pub["retracted_at"]))
            ej_pub = _filter_in_set(ej_pub, "left_entity_id", pub_entity_arr, allow_null=True)
            ej_pub = _filter_in_set(ej_pub, "right_entity_id", pub_entity_arr, allow_null=True)
            ej_pub = _filter_judgements_by_identifiers_duckdb(export_con, ej_pub, ident_parquet_paths)
            internal_rows_dropped += ej_raw.num_rows - ej_pub.num_rows
            del ej_raw
            _write_public_table("entity_judgements", ej_pub)
            del ej_pub

            rel_raw = pq.read_table(verified.table_paths["projected_relationships"])
            as_of_str = as_of_str or _extract_as_of(rel_raw)
            rel_pub = _filter_publishable_audience(rel_raw)
            rel_pub = _filter_in_set(rel_pub, "subject_entity_id", pub_entity_arr, allow_null=False)
            rel_pub = _filter_in_set(rel_pub, "object_entity_id", pub_entity_arr, allow_null=False)
            relationships_total = rel_raw.num_rows
            relationships_pub_count = rel_pub.num_rows
            relationships_by_type = _grouped_audience_counts(rel_raw, rel_pub, "relationship_type")
            internal_rows_dropped += relationships_total - relationships_pub_count
            del rel_raw
            _write_public_table("projected_relationships", rel_pub)
            pub_rel_keys_arr = (
                pc.unique(pc.drop_null(_as_string_col(rel_pub["relationship_key"])))
                if "relationship_key" in rel_pub.column_names and rel_pub.num_rows > 0
                else pa.array([], type=pa.string())
            )
            del rel_pub

            episodes_counts: dict[str, int] | None = None
            if "relationship_episodes" in verified.table_paths:
                ep_raw = pq.read_table(verified.table_paths["relationship_episodes"])
                as_of_str = as_of_str or _extract_as_of(ep_raw)
                ep_pub = _filter_publishable_audience(ep_raw)
                ep_pub = _filter_in_set(ep_pub, "subject_entity_id", pub_entity_arr, allow_null=False)
                ep_pub = _filter_in_set(ep_pub, "object_entity_id", pub_entity_arr, allow_null=False)
                ep_pub = _filter_in_set(ep_pub, "relationship_key", pub_rel_keys_arr, allow_null=False)
                ep_pub = _scrub_public_temporal_sentinels(
                    ep_pub,
                    table_name="relationship_episodes",
                    release_as_of=_parse_optional_iso_date(as_of_str),
                )
                ep_total = ep_raw.num_rows
                ep_pub_count = ep_pub.num_rows
                episodes_counts = {
                    "total": ep_total,
                    "publishable": ep_pub_count,
                    "internal": ep_total - ep_pub_count,
                }
                internal_rows_dropped += ep_total - ep_pub_count
                del ep_raw
                _write_public_table("relationship_episodes", ep_pub)
                del ep_pub
            del pub_rel_keys_arr

            wd_raw = pq.read_table(verified.table_paths["witness_appearance_decisions"])
            wd_pub = _filter_publishable_audience(wd_raw)
            if "decision" in wd_pub.column_names and wd_pub.num_rows > 0:
                wd_pub = wd_pub.filter(pc.equal(wd_pub["decision"], "accepted"))
            wd_pub = _filter_in_set(wd_pub, "entity_id", pub_people_arr, allow_null=True)
            wd_pub = _filter_in_set(wd_pub, "person_id", pub_people_arr, allow_null=True)
            wd_pub = _filter_witness_decisions_by_identifiers_duckdb(export_con, wd_pub, ident_parquet_paths)
            internal_rows_dropped += wd_raw.num_rows - wd_pub.num_rows
            del wd_raw, pub_org_arr, pub_people_arr, pub_entity_arr
            _write_public_table("witness_appearance_decisions", wd_pub)
            del wd_pub
        finally:
            export_con.close()

    tables_manifest: dict[str, dict[str, Any]] = {
        spec.name: raw_tables_manifest[spec.name] for spec in publication_tables(verified.release_id)
    }

    # 4b. Emit unified content-addressed search_entities/part-<sha12>.parquet + dataset.json
    # when emitting v1 (or unsharded v2). When emit_legacy_v1=False AND effective_shard_max_bytes is set,
    # skip building the legacy monolithic search_entities parquet (-5.65 GiB) and emit only sharded v2 parts.
    pa.default_memory_pool().release_unused()
    emit_monolithic_search = emit_legacy_v1 or effective_shard_max_bytes is None
    search_written: dict[str, Any] | None = None
    search_entities_manifest: dict[str, Any] | None = None
    if emit_monolithic_search:
        search_dir = release_dir / SEARCH_ENTITIES_DIR
        se_extra: dict[str, Any] = {}
        if _search_writer_supports_ring1(write_search_entities_duckdb):
            se_extra = {
                "projected_relationships": release_dir / PUBLIC_TABLE_MAP["projected_relationships"].output_filename,
                "sources": sorted(SEARCH_ENTITIES_RING1_SOURCES),
                "ring1_only": True,
            }
        search_written = write_search_entities_duckdb(
            release_dir / PUBLIC_TABLE_MAP["organizations"].output_filename,
            release_dir / PUBLIC_TABLE_MAP["entity_labels"].output_filename,
            release_dir / PUBLIC_TABLE_MAP["people"].output_filename,
            search_dir,
            entity_identifiers=release_dir / PUBLIC_TABLE_MAP["entity_identifiers"].output_filename,
            entity_redirects=release_dir / PUBLIC_TABLE_MAP["entity_redirects"].output_filename,
            **se_extra,
        )
        search_stats = search_written["stats"]
        written_hashes[search_written["path"].resolve()] = search_written["sha256"]
        search_rel_path = f"{rel_prefix}/{SEARCH_ENTITIES_DIR}/{search_written['filename']}"
        search_url = f"{clean_base}/{search_rel_path}"

        dataset_input_location = _resolve_search_dataset_input_location(
            search_input_uri=search_input_uri,
            r2_bucket=r2_bucket,
            r2_prefix=r2_prefix,
            search_rel_path=search_rel_path,
            search_url=search_url,
            local_fallback_path=search_written["path"],
        )

        dataset_manifest_doc = build_search_entities_dataset_manifest(
            dataset_input_location,
            release_id=verified.release_id,
            release_slug=release_slug,
        )
        dataset_manifest_path = search_dir / SEARCH_ENTITIES_DATASET_FILENAME
        staged_dataset_manifest = dataset_manifest_path.with_name(f".{SEARCH_ENTITIES_DATASET_FILENAME}.tmp")
        dataset_manifest_bytes = (json.dumps(dataset_manifest_doc, indent=2, sort_keys=True) + "\n").encode("utf-8")
        staged_dataset_manifest.write_bytes(dataset_manifest_bytes)
        os.replace(staged_dataset_manifest, dataset_manifest_path)
        dataset_manifest_rel_path = f"{rel_prefix}/{SEARCH_ENTITIES_DIR}/{SEARCH_ENTITIES_DATASET_FILENAME}"

        search_entities_manifest = {
            "collection": SEARCH_ENTITIES_COLLECTION,
            "audience": "publishable",
            "path": search_rel_path,
            "url": search_url,
            "sha256": search_written["sha256"],
            "bytes": search_written["bytes"],
            "rows": search_written["rows"],
            "rowGroups": search_written["rowGroups"],
            "maxRowGroupRows": search_written["maxRowGroupRows"],
            "maxRowGroupUncompressedBytes": search_written["maxRowGroupUncompressedBytes"],
            "compression": SEARCH_PARQUET_COMPRESSION,
            "compressionLevel": SEARCH_PARQUET_COMPRESSION_LEVEL,
            "writePageIndex": SEARCH_PARQUET_WRITE_PAGE_INDEX,
            "sortKey": search_written["sortKey"],
            "keyEncoding": dict(search_written.get("keyEncoding") or SEARCH_ENTITIES_KEY_ENCODING),
            "sources": sorted(search_written.get("sources") or SEARCH_ENTITIES_SOURCES),
            "rowsBySource": dict(search_stats["rowsBySource"]),
            "buildStats": {
                "droppedOverlongKeys": search_stats["droppedOverlongKeys"],
                "droppedInvalidRows": search_stats["droppedInvalidRows"],
                "dedupedRows": search_stats["dedupedRows"],
            },
            "datasetManifest": {
                "path": dataset_manifest_rel_path,
                "url": f"{clean_base}/{dataset_manifest_rel_path}",
                "sha256": sha256(dataset_manifest_bytes).hexdigest(),
                "bytes": len(dataset_manifest_bytes),
            },
        }

    # 5. FAIL-CLOSED PRIVACY AUDIT before writing publication manifest(s)!
    # When emit_legacy_v1=False (v2-only), skip the redundant pre-v2 audit pass and execute ONE
    # fail-closed audit after v2 shards + search_entities + CSR + derived tables are emitted,
    # unlinking publication.v2.json & root coverage_ledger.json on any failure.
    audit_report: dict[str, Any] | None = None
    if emit_legacy_v1:
        if audit_export_dir is _AUDIT_EXPORT_DIR_IMPL:
            audit_report = _audit_export_dir_impl(
                release_dir,
                require_zstd_and_sort=True,
                require_search_entities=emit_monolithic_search,
                known_hashes=written_hashes,
            )
        else:
            audit_report = audit_export_dir(
                release_dir,
                require_zstd_and_sort=True,
                require_search_entities=emit_monolithic_search,
            )

    pending_review_counts = _aggregate_pending_review_counts(verified.data_dir)
    coverage_ledger_doc = _build_coverage_ledger(
        release_id=verified.release_id,
        lock_sha256=verified.lock_sha256,
        as_of=as_of_str or eff_published_at[:10],
        generated_at=eff_published_at,
        people_total=people_total,
        people_publishable=people_pub_count,
        people_by_role=people_by_role,
        orgs_total=orgs_total,
        orgs_publishable=orgs_pub_count,
        orgs_by_kind=orgs_by_kind,
        identifiers_total=identifiers_total,
        identifiers_publishable=identifiers_pub_count,
        held_witness_revision_keys=held_witness_revision_keys,
        relationships_total=relationships_total,
        relationships_publishable=relationships_pub_count,
        relationships_by_type=relationships_by_type,
        episodes_counts=episodes_counts,
        synthetic_internal_rows=synthetic_internal_rows,
        ein_total=ein_total,
        ein_publishable=ein_publishable,
        pending_review_counts=pending_review_counts,
    )
    coverage_ledger_text = json.dumps(coverage_ledger_doc, indent=2, sort_keys=True) + "\n"
    _validate_coverage_ledger_doc(
        coverage_ledger_doc,
        coverage_ledger_text,
        expected_release_id=verified.release_id,
        expected_lock_sha256=verified.lock_sha256,
    )
    coverage_ledger_bytes = coverage_ledger_text.encode("utf-8")
    coverage_ledger_sha256 = sha256(coverage_ledger_bytes).hexdigest()

    root_ledger_path = out_root / COVERAGE_LEDGER_FILENAME
    staged_root_ledger = root_ledger_path.with_name(f".{COVERAGE_LEDGER_FILENAME}.tmp")
    staged_root_ledger.write_bytes(coverage_ledger_bytes)
    os.replace(staged_root_ledger, root_ledger_path)

    coverage_ledger_manifest: dict[str, Any] | None = None
    rel_ledger_path: Path | None = None
    if rev >= 68:
        rel_ledger_path = release_dir / COVERAGE_LEDGER_FILENAME
        staged_rel_ledger = rel_ledger_path.with_name(f".{COVERAGE_LEDGER_FILENAME}.tmp")
        staged_rel_ledger.write_bytes(coverage_ledger_bytes)
        os.replace(staged_rel_ledger, rel_ledger_path)
        cl_rel_path = f"{rel_prefix}/{COVERAGE_LEDGER_FILENAME}"
        coverage_ledger_manifest = {
            "path": cl_rel_path,
            "url": f"{clean_base}/{cl_rel_path}",
            "sha256": coverage_ledger_sha256,
            "bytes": len(coverage_ledger_bytes),
        }

    if audit_report is not None and search_entities_manifest is not None and audit_report.get("searchEntitiesAudited") is not True:
        raise PrivacyAuditError(
            "Privacy audit refused: searchEntities is present but searchEntitiesAudited is False"
        )
    privacy_audit_block: dict[str, Any] = (
        {
            "passed": True,
            "publishablePeople": audit_report["publishablePeople"],
            "publishableOrganizations": audit_report["publishableOrganizations"],
            "publishableRelationships": audit_report["publishableRelationships"],
            "publishableSearchEntities": audit_report["publishableSearchEntities"],
            "searchEntitiesAudited": audit_report["searchEntitiesAudited"],
            "internalRowsDropped": internal_rows_dropped,
            "verifiedAt": audit_report["verifiedAt"],
        }
        if audit_report is not None
        else {
            "passed": False,
            "publishablePeople": people_pub_count,
            "publishableOrganizations": orgs_pub_count,
            "publishableRelationships": relationships_pub_count,
            "publishableSearchEntities": 0,
            "searchEntitiesAudited": False,
            "internalRowsDropped": internal_rows_dropped,
            "verifiedAt": eff_published_at,
        }
    )

    manifest: dict[str, Any] = {
        "schemaVersion": SCHEMA_VERSION,
        "releaseId": verified.release_id,
        "lockSha256": verified.lock_sha256,
        "publishedAt": eff_published_at,
        "baseUrl": clean_base,
        "prefix": rel_prefix,
        "tables": tables_manifest,
        **({"searchEntities": search_entities_manifest} if search_entities_manifest is not None else {}),
        **({"coverageLedger": coverage_ledger_manifest} if coverage_ledger_manifest is not None else {}),
        "privacyAudit": privacy_audit_block,
        "statutoryNotice": STATUTORY_NOTICE,
        **(
            {
                "duckdbExamples": _build_duckdb_examples(
                    clean_base,
                    rel_prefix,
                    search_entities_filename=search_written["filename"],
                )
            }
            if search_written is not None
            else {}
        ),
    }

    if emit_legacy_v1:
        manifest_path = out_root / "publication.v1.json"
        staged_manifest = manifest_path.with_name("publication.v1.json.tmp")
        staged_manifest.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(staged_manifest, manifest_path)

    if will_emit_v2:
        v2_path = out_root / "publication.v2.json"
        staged_v2 = v2_path.with_name("publication.v2.json.tmp")
        try:
            v2_manifest = _emit_publication_v2(
                v1_manifest=manifest,
                out_root=out_root,
                release_dir=release_dir,
                rel_prefix=rel_prefix,
                clean_base=clean_base,
                shard_max_bytes=effective_shard_max_bytes,
                emit_graph_artifacts=emit_graph_artifacts,
                emit_derived_tables=emit_derived_tables,
                emit_site_shards=emit_site_shards,
                power_diff_prev_dir=power_diff_prev_dir,
                written_hashes=written_hashes,
                search_input_uri=search_input_uri,
                r2_bucket=r2_bucket,
                r2_prefix=r2_prefix,
                release_slug=release_slug,
                v2_pre_sharded=v2_pre_sharded,
                defer_manifest_write=True,
            )
            if not emit_legacy_v1:
                # Defensive cleanup in case any superseded monolith was written.
                for tname, v2_entry in v2_manifest["tables"].items():
                    if v2_entry.get("partitionKeys"):
                        mono_path = (release_dir / PUBLIC_TABLE_MAP[tname].output_filename).resolve()
                        mono_path.unlink(missing_ok=True)
                        written_hashes.pop(mono_path, None)
            # Fail-closed privacy & sort-order audit covering all v2 shards, search_entities,
            # derived tables, and CSR graph artifacts BEFORE committing final publication.v2.json.
            if audit_export_dir is _AUDIT_EXPORT_DIR_IMPL:
                final_audit = _audit_export_dir_impl(
                    release_dir,
                    require_zstd_and_sort=True,
                    require_search_entities=True,
                    known_hashes=written_hashes,
                )
            else:
                final_audit = audit_export_dir(
                    release_dir,
                    require_zstd_and_sort=True,
                    require_search_entities=True,
                )
            if v2_manifest.get("searchEntities") is not None and final_audit.get("searchEntitiesAudited") is not True:
                raise PrivacyAuditError(
                    "Privacy audit refused: publication.v2.json includes searchEntities but searchEntitiesAudited is False"
                )
            if not emit_legacy_v1:
                v2_manifest["privacyAudit"] = {
                    "passed": True,
                    "publishablePeople": final_audit["publishablePeople"],
                    "publishableOrganizations": final_audit["publishableOrganizations"],
                    "publishableRelationships": final_audit["publishableRelationships"],
                    "publishableSearchEntities": final_audit["publishableSearchEntities"],
                    "searchEntitiesAudited": final_audit["searchEntitiesAudited"],
                    "internalRowsDropped": internal_rows_dropped,
                    "verifiedAt": final_audit["verifiedAt"],
                }
            staged_v2.write_text(json.dumps(v2_manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            os.replace(staged_v2, v2_path)
        except BaseException:
            staged_v2.unlink(missing_ok=True)
            v2_path.unlink(missing_ok=True)
            if not emit_legacy_v1:
                root_ledger_path.unlink(missing_ok=True)
                if rel_ledger_path is not None:
                    rel_ledger_path.unlink(missing_ok=True)
            raise
        if not emit_legacy_v1:
            return v2_manifest
    return manifest


def _validate_manifest_rel_path(name: str, raw_path: Any) -> str:
    """Validate that a manifest table path is a clean relative POSIX path without '.' or '..' segments."""
    if not isinstance(raw_path, str) or not raw_path or raw_path.startswith("/") or "\\" in raw_path:
        raise ValueError(
            f"Manifest table {name!r} has unsafe path {raw_path!r}: relative POSIX path required"
        )
    segments = raw_path.split("/")
    if any(seg in ("", ".", "..") for seg in segments):
        raise ValueError(
            f"Manifest table {name!r} has unsafe path {raw_path!r}: empty, '.', or '..' path segments refused"
        )
    return raw_path


def _require_non_bool_int(val: Any, label: str, *, min_val: int = 0) -> int:
    if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
        kind = "positive integer" if min_val == 1 else f"integer >= {min_val}"
        raise ValueError(f"{label} must be a {kind}, got {val!r}")
    return val


def _resolve_no_symlink_under(root: Path, rel_path: str, *, boundary: Path, label: str) -> Path:
    cur = root
    for seg in rel_path.split("/"):
        cur = cur / seg
        if cur.is_symlink():
            raise ValueError(f"{label}.path {rel_path!r} traverses or targets a symlink")
    resolved = cur.resolve()
    try:
        resolved.relative_to(boundary)
    except ValueError as exc:
        raise ValueError(f"{label}.path {rel_path!r} escapes {boundary.name}") from exc
    return resolved


def _validate_v2_top_level_single_part_fields(
    entry: Mapping[str, Any],
    *,
    raw_parts: Sequence[Any],
    v2_base: str,
    label: str,
) -> None:
    """Enforce identical top-level path/url/sha256 invariants on v2 tables and searchEntities."""
    if not any(k in entry for k in ("path", "url", "sha256")):
        return
    if len(raw_parts) != 1:
        raise ValueError(
            f"publication.v2.json {label} must not declare top-level path/url/sha256 "
            f"when parts[] has {len(raw_parts)} items"
        )
    part0 = raw_parts[0]
    if not isinstance(part0, Mapping):
        raise ValueError(f"publication.v2.json {label}.parts[0] must be an object")
    if ("path" in entry) != ("url" in entry):
        raise ValueError(
            f"publication.v2.json {label} top-level path and url must both be present when either is declared"
        )
    if "path" in entry:
        top_rel = _validate_manifest_rel_path(label, entry.get("path"))
        expected_url = f"{v2_base}/{top_rel}"
        if entry.get("url") != expected_url:
            raise ValueError(
                f"publication.v2.json {label}.url {entry.get('url')!r} != {expected_url!r}"
            )
        if top_rel != part0.get("path"):
            raise ValueError(
                f"publication.v2.json {label}.path {top_rel!r} disagrees with parts[0].path"
            )
        if entry.get("url") != part0.get("url"):
            raise ValueError(f"publication.v2.json {label}.url disagrees with parts[0].url")
    if "sha256" in entry:
        top_sha = entry.get("sha256")
        if (
            not isinstance(top_sha, str)
            or not _HEX64_RE.fullmatch(top_sha)
            or top_sha != part0.get("sha256")
        ):
            raise ValueError(f"publication.v2.json {label}.sha256 disagrees with parts[0].sha256")


def _validate_site_shards_manifest_doc(
    doc: Any,
    raw_text: str,
    *,
    expected_release_id: str | None = None,
) -> tuple[Mapping[str, Any], Mapping[str, Any], str, str, str]:
    """Fail-closed validation of `site-shards/manifest.json` schema, audience, inventory hash, and zero private paths."""
    if not isinstance(doc, Mapping):
        raise ValueError("site-shards/manifest.json must be a JSON object")
    bad_match = _FORBIDDEN_LEDGER_PATH_RE.search(raw_text)
    if bad_match is not None:
        raise PrivacyAuditError(
            f"site-shards/manifest.json contains forbidden private path/string {bad_match.group(0)!r}"
        )
    if doc.get("audience") != "publishable":
        raise PrivacyAuditError(
            f"site-shards/manifest.json audience={doc.get('audience')!r} != 'publishable'"
        )
    if doc.get("schemaVersion") != _site_shards.SITE_SHARDS_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported site-shards/manifest.json schemaVersion {doc.get('schemaVersion')!r}; "
            f"expected {_site_shards.SITE_SHARDS_SCHEMA_VERSION!r}"
        )
    rel_id = doc.get("releaseId")
    if not isinstance(rel_id, str) or not rel_id.strip():
        raise ValueError("site-shards/manifest.json missing valid releaseId")
    if expected_release_id is not None and rel_id != expected_release_id:
        raise ValueError(
            f"site-shards/manifest.json releaseId {rel_id!r} != publication {expected_release_id!r}"
        )

    conn_prefix = _validate_manifest_rel_path(
        "site-shards/manifest.json.connectionsPrefix", doc.get("connectionsPrefix")
    )
    if conn_prefix != _site_shards.CONNECTIONS_PREFIX:
        raise ValueError(
            f"site-shards/manifest.json connectionsPrefix {conn_prefix!r} != {_site_shards.CONNECTIONS_PREFIX!r}"
        )
    names_prefix = _validate_manifest_rel_path(
        "site-shards/manifest.json.namesPrefix", doc.get("namesPrefix")
    )
    if names_prefix != _site_shards.NAMES_PREFIX:
        raise ValueError(
            f"site-shards/manifest.json namesPrefix {names_prefix!r} != {_site_shards.NAMES_PREFIX!r}"
        )
    expected_examples = f"{_site_shards.EXAMPLE_NAMES_FILE}.json.gz"
    examples_rel = _validate_manifest_rel_path(
        "site-shards/manifest.json.examplesPath", doc.get("examplesPath")
    )
    if examples_rel != expected_examples:
        raise ValueError(
            f"site-shards/manifest.json examplesPath {examples_rel!r} != {expected_examples!r}"
        )

    conn_buckets = _require_non_bool_int(
        doc.get("connectionBuckets"), "site-shards/manifest.json.connectionBuckets", min_val=1
    )
    if conn_buckets != _site_shards.ENTITY_CONNECTION_FILES:
        raise ValueError(
            f"site-shards/manifest.json connectionBuckets {conn_buckets} != {_site_shards.ENTITY_CONNECTION_FILES}"
        )
    conn_count = _require_non_bool_int(
        doc.get("connectionShardCount"), "site-shards/manifest.json.connectionShardCount", min_val=1
    )
    if conn_count != _site_shards.ENTITY_CONNECTION_FILES:
        raise ValueError(
            f"site-shards/manifest.json connectionShardCount {conn_count} != {_site_shards.ENTITY_CONNECTION_FILES}"
        )
    name_count = _require_non_bool_int(
        doc.get("nameShardCount"), "site-shards/manifest.json.nameShardCount", min_val=1
    )
    total_files = _require_non_bool_int(
        doc.get("totalFiles"), "site-shards/manifest.json.totalFiles", min_val=2
    )
    if total_files != conn_count + name_count:
        raise ValueError(
            f"site-shards/manifest.json totalFiles ({total_files}) != connectionShardCount + nameShardCount ({conn_count + name_count})"
        )
    total_bytes = _require_non_bool_int(
        doc.get("totalBytes"), "site-shards/manifest.json.totalBytes", min_val=1
    )
    inv_sha = doc.get("sha256")
    if not isinstance(inv_sha, str) or not _HEX64_RE.fullmatch(inv_sha):
        raise ValueError("site-shards/manifest.json sha256 missing or invalid")

    shards = doc.get("shards")
    if not isinstance(shards, Mapping) or len(shards) != total_files:
        raise ValueError(
            f"site-shards/manifest.json shards count {len(shards) if isinstance(shards, Mapping) else 'invalid'} != totalFiles {total_files}"
        )

    allowed_prefixes = (f"{conn_prefix}/", f"{names_prefix}/")
    inv_hasher = sha256()
    sum_bytes = 0
    for shard_rel in sorted(shards):
        clean_rel = _validate_manifest_rel_path(f"site-shards.shards[{shard_rel!r}]", shard_rel)
        if not clean_rel.endswith(".json.gz") or not clean_rel.startswith(allowed_prefixes):
            raise ValueError(
                f"site-shards/manifest.json shard path {clean_rel!r} must be a .json.gz file under {allowed_prefixes!r}"
            )
        meta = shards[shard_rel]
        if not isinstance(meta, Mapping):
            raise ValueError(f"site-shards/manifest.json shards[{clean_rel!r}] must be an object")
        s_bytes = _require_non_bool_int(
            meta.get("bytes"), f"site-shards/manifest.json shards[{clean_rel!r}].bytes", min_val=1
        )
        s_sha = meta.get("sha256")
        if not isinstance(s_sha, str) or not _HEX64_RE.fullmatch(s_sha):
            raise ValueError(f"site-shards/manifest.json shards[{clean_rel!r}].sha256 missing or invalid")
        sum_bytes += s_bytes
        inv_hasher.update(f"{clean_rel}\t{s_bytes}\t{s_sha}\n".encode("utf-8"))

    if sum_bytes != total_bytes:
        raise ValueError(
            f"site-shards/manifest.json shard bytes total ({sum_bytes}) != totalBytes ({total_bytes})"
        )
    if inv_hasher.hexdigest() != inv_sha:
        raise ValueError("site-shards/manifest.json inventory sha256 disagrees with shards map")
    return doc, shards, conn_prefix, names_prefix, examples_rel


def _verify_site_shards_sentinels(
    ss_dir: Path,
    shards_map: Mapping[str, Any],
    *,
    conn_prefix: str,
    examples_rel: str,
) -> None:
    """Verify mandatory sentinel gzip shards exist (non-symlink, non-empty, gzip magic, digest match)."""
    sentinels = (examples_rel, f"{conn_prefix}/00/0000.json.gz")
    for rel_p in sentinels:
        if rel_p not in shards_map:
            raise ValueError(f"site-shards/manifest.json missing required sentinel shard {rel_p!r}")
        expected = shards_map[rel_p]
        spath = _resolve_no_symlink_under(ss_dir, rel_p, boundary=ss_dir, label=f"site-shards/{rel_p}")
        if not spath.is_file():
            raise FileNotFoundError(f"Required site-shards sentinel missing on disk: {rel_p}")
        raw = spath.read_bytes()
        if len(raw) == 0:
            raise ValueError(f"Required site-shards sentinel is empty: {rel_p}")
        if raw[:2] != b"\x1f\x8b":
            raise ValueError(f"Required site-shards sentinel is not valid gzip: {rel_p}")
        if len(raw) != expected["bytes"] or sha256(raw).hexdigest() != expected["sha256"]:
            raise ValueError(f"Required site-shards sentinel digest/size mismatch: {rel_p}")


def _verify_v2_site_shards_section(
    v2_ss: Any,
    *,
    root: Path,
    release_dir: Path,
    prefix: str,
    v2_base: str,
    expected_release_id: str,
    hash_verified_path: Any,
) -> None:
    """Fail-closed validation of `publication.v2.json["siteShards"]` against on-disk `site-shards/`."""
    if not isinstance(v2_ss, Mapping):
        raise ValueError("publication.v2.json siteShards must be an object")
    if v2_ss.get("audience") != "publishable":
        raise PrivacyAuditError(
            f"publication.v2.json siteShards audience={v2_ss.get('audience')!r} != 'publishable'"
        )
    if v2_ss.get("schemaVersion") != _site_shards.SITE_SHARDS_SCHEMA_VERSION:
        raise ValueError(
            f"publication.v2.json siteShards schemaVersion {v2_ss.get('schemaVersion')!r} != "
            f"{_site_shards.SITE_SHARDS_SCHEMA_VERSION!r}"
        )
    if v2_ss.get("releaseId") != expected_release_id:
        raise ValueError(
            f"publication.v2.json siteShards.releaseId {v2_ss.get('releaseId')!r} != {expected_release_id!r}"
        )

    ss_prefix = _validate_manifest_rel_path("siteShards.prefix", v2_ss.get("prefix"))
    expected_ss_prefix = (
        f"{prefix}/{_site_shards.SITE_SHARDS_DIRNAME}" if prefix else _site_shards.SITE_SHARDS_DIRNAME
    )
    if ss_prefix != expected_ss_prefix:
        raise ValueError(
            f"publication.v2.json siteShards.prefix {ss_prefix!r} != expected {expected_ss_prefix!r}"
        )
    ss_dir = _resolve_no_symlink_under(
        root, ss_prefix, boundary=release_dir, label="publication.v2.json siteShards.prefix"
    )
    if not ss_dir.is_dir():
        raise FileNotFoundError(f"publication.v2.json siteShards directory missing: {ss_prefix}")

    expected_ss_base_url = f"{v2_base}/{ss_prefix}"
    if "baseUrl" in v2_ss and v2_ss.get("baseUrl") != expected_ss_base_url:
        raise ValueError(
            f"publication.v2.json siteShards.baseUrl {v2_ss.get('baseUrl')!r} != {expected_ss_base_url!r}"
        )

    ss_conn_pref = _validate_manifest_rel_path("siteShards.connectionsPrefix", v2_ss.get("connectionsPrefix"))
    if ss_conn_pref != _site_shards.CONNECTIONS_PREFIX:
        raise ValueError(
            f"publication.v2.json siteShards.connectionsPrefix {ss_conn_pref!r} != {_site_shards.CONNECTIONS_PREFIX!r}"
        )
    ss_names_pref = _validate_manifest_rel_path("siteShards.namesPrefix", v2_ss.get("namesPrefix"))
    if ss_names_pref != _site_shards.NAMES_PREFIX:
        raise ValueError(
            f"publication.v2.json siteShards.namesPrefix {ss_names_pref!r} != {_site_shards.NAMES_PREFIX!r}"
        )
    expected_examples = f"{_site_shards.EXAMPLE_NAMES_FILE}.json.gz"
    ss_examples_rel = _validate_manifest_rel_path(
        "siteShards.examplesPath", v2_ss.get("examplesPath", expected_examples)
    )
    if ss_examples_rel != expected_examples:
        raise ValueError(
            f"publication.v2.json siteShards.examplesPath {ss_examples_rel!r} != {expected_examples!r}"
        )
    if "connectionsUrl" in v2_ss and v2_ss.get("connectionsUrl") != f"{expected_ss_base_url}/{ss_conn_pref}":
        raise ValueError("publication.v2.json siteShards.connectionsUrl mismatch")
    if "namesUrl" in v2_ss and v2_ss.get("namesUrl") != f"{expected_ss_base_url}/{ss_names_pref}":
        raise ValueError("publication.v2.json siteShards.namesUrl mismatch")
    if "examplesUrl" in v2_ss and v2_ss.get("examplesUrl") != f"{expected_ss_base_url}/{ss_examples_rel}":
        raise ValueError("publication.v2.json siteShards.examplesUrl mismatch")

    conn_buckets = _require_non_bool_int(
        v2_ss.get("connectionBuckets"), "publication.v2.json siteShards.connectionBuckets", min_val=1
    )
    if conn_buckets != _site_shards.ENTITY_CONNECTION_FILES:
        raise ValueError(
            f"publication.v2.json siteShards.connectionBuckets {conn_buckets} != {_site_shards.ENTITY_CONNECTION_FILES}"
        )
    conn_count = _require_non_bool_int(
        v2_ss.get("connectionShardCount"), "publication.v2.json siteShards.connectionShardCount", min_val=1
    )
    if conn_count != _site_shards.ENTITY_CONNECTION_FILES:
        raise ValueError(
            f"publication.v2.json siteShards.connectionShardCount {conn_count} != {_site_shards.ENTITY_CONNECTION_FILES}"
        )
    name_count = _require_non_bool_int(
        v2_ss.get("nameShardCount"), "publication.v2.json siteShards.nameShardCount", min_val=1
    )
    total_files = _require_non_bool_int(
        v2_ss.get("totalFiles"), "publication.v2.json siteShards.totalFiles", min_val=2
    )
    if total_files != conn_count + name_count:
        raise ValueError("publication.v2.json siteShards.totalFiles disagrees with shard counts")
    total_bytes = _require_non_bool_int(
        v2_ss.get("totalBytes"), "publication.v2.json siteShards.totalBytes", min_val=1
    )
    ss_sha = v2_ss.get("sha256")
    if not isinstance(ss_sha, str) or not _HEX64_RE.fullmatch(ss_sha):
        raise ValueError("publication.v2.json siteShards.sha256 missing or invalid")

    ss_manifest_pin = v2_ss.get("manifest")
    if not isinstance(ss_manifest_pin, Mapping):
        raise ValueError("publication.v2.json siteShards.manifest must be an object")
    if "audience" in ss_manifest_pin and ss_manifest_pin["audience"] != "publishable":
        raise PrivacyAuditError("publication.v2.json siteShards.manifest.audience != 'publishable'")
    manifest_rel = _validate_manifest_rel_path("siteShards.manifest.path", ss_manifest_pin.get("path"))
    if manifest_rel != _site_shards.MANIFEST_FILENAME:
        raise ValueError(
            f"publication.v2.json siteShards.manifest.path {manifest_rel!r} != {_site_shards.MANIFEST_FILENAME!r}"
        )
    if "manifestPath" in v2_ss and v2_ss.get("manifestPath") != manifest_rel:
        raise ValueError("publication.v2.json siteShards.manifestPath disagrees with siteShards.manifest.path")
    if "url" in ss_manifest_pin and ss_manifest_pin.get("url") != f"{expected_ss_base_url}/{manifest_rel}":
        raise ValueError("publication.v2.json siteShards.manifest.url mismatch")
    exp_m_bytes = _require_non_bool_int(
        ss_manifest_pin.get("bytes"), "publication.v2.json siteShards.manifest.bytes", min_val=1
    )
    exp_m_sha = ss_manifest_pin.get("sha256")
    if not isinstance(exp_m_sha, str) or not _HEX64_RE.fullmatch(exp_m_sha):
        raise ValueError("publication.v2.json siteShards.manifest.sha256 missing or invalid")

    ss_manifest_path = _resolve_no_symlink_under(
        ss_dir, manifest_rel, boundary=ss_dir, label="publication.v2.json siteShards.manifest"
    )
    if not ss_manifest_path.is_file():
        raise FileNotFoundError(
            f"publication.v2.json siteShards manifest missing: {ss_prefix}/{manifest_rel}"
        )
    m_fdig = hash_verified_path(ss_manifest_path)
    if m_fdig.size != exp_m_bytes or m_fdig.sha256 != exp_m_sha:
        raise ValueError("publication.v2.json siteShards.manifest digest/size mismatch")

    ss_raw_text = ss_manifest_path.read_bytes().decode("utf-8")
    ss_doc, shards_map, doc_conn_pref, _doc_names_pref, doc_examples_rel = _validate_site_shards_manifest_doc(
        json.loads(ss_raw_text),
        ss_raw_text,
        expected_release_id=expected_release_id,
    )
    if (
        ss_doc["sha256"] != ss_sha
        or ss_doc["totalFiles"] != total_files
        or ss_doc["totalBytes"] != total_bytes
        or ss_doc["nameShardCount"] != name_count
        or ss_doc["connectionShardCount"] != conn_count
    ):
        raise ValueError("publication.v2.json siteShards summary disagrees with site-shards/manifest.json")

    _verify_site_shards_sentinels(
        ss_dir,
        shards_map,
        conn_prefix=doc_conn_pref,
        examples_rel=doc_examples_rel,
    )


def verify_export_dir(export_dir: Path) -> dict[str, Any]:
    """Verify `publication.v1.json` (and/or standalone `publication.v2.json`), every file's single-pass SHA-256/MD5/ETag/size/rows, and re-run `audit_export_dir`."""
    root = Path(export_dir).resolve(strict=True)
    manifest_path = root / "publication.v1.json"
    v2_path = root / "publication.v2.json"
    if manifest_path.is_symlink():
        raise ValueError("publication.v1.json traverses or targets a symlink")
    if v2_path.is_symlink():
        raise ValueError("publication.v2.json traverses or targets a symlink")
    has_v1 = manifest_path.is_file()
    has_v2 = v2_path.is_file()
    if not has_v1 and not has_v2:
        raise FileNotFoundError(f"Missing publication.v2.json (or legacy publication.v1.json) in {root}")

    # Refuse any forbidden internal/quarantine parquet anywhere under the export root
    for p in sorted(root.rglob("*.parquet")):
        low = p.stem.lower()
        if low in FORBIDDEN_INTERNAL_TABLES or any(low.startswith(pref) for pref in FORBIDDEN_TABLE_PREFIXES):
            raise PrivacyAuditError(
                f"Forbidden internal/quarantine table present in export: {p.relative_to(root).as_posix()}"
            )

    manifest_paths: set[Path] = set()
    verified_hashes: dict[Path, str] = {}
    verified_digests: dict[Path, _FileDigest] = {}

    def _hash_verified_path(p: Path) -> _FileDigest:
        rp = p.resolve()
        cached = verified_digests.get(rp)
        if cached is not None:
            return cached
        fdig = hash_file_single_pass(rp)
        verified_digests[rp] = fdig
        verified_hashes[rp] = fdig.sha256
        return fdig

    manifest: dict[str, Any] | None = None
    manifest_bytes: bytes | None = None
    tables: dict[str, Any] = {}
    search_entry: Mapping[str, Any] | None = None
    prefix: str
    release_dir: Path
    rev: int
    expected_table_names: set[str]

    if has_v1:
        manifest_bytes = manifest_path.read_bytes()
        manifest = json.loads(manifest_bytes)
        if manifest.get("schemaVersion") != SCHEMA_VERSION:
            raise ValueError(
                f"Unsupported schemaVersion {manifest.get('schemaVersion')!r}; expected {SCHEMA_VERSION!r}"
            )
        v1_pa = manifest.get("privacyAudit")
        if not isinstance(v1_pa, Mapping) or v1_pa.get("passed") is not True:
            raise PrivacyAuditError("publication.v1.json privacyAudit.passed is not true")
        if manifest.get("searchEntities") is not None and v1_pa.get("searchEntitiesAudited") is not True:
            raise PrivacyAuditError(
                "publication.v1.json includes searchEntities but privacyAudit.searchEntitiesAudited is not true"
            )

        prefix = str(manifest.get("prefix") or "").strip("/")
        release_dir = (root / prefix).resolve() if prefix else root
        try:
            release_dir.relative_to(root)
        except ValueError as exc:
            raise ValueError(f"Manifest prefix {prefix!r} escapes export directory {root}") from exc
        if not release_dir.is_dir():
            raise FileNotFoundError(f"Manifest release directory missing on disk: {prefix!r}")

        tables = manifest.get("tables") or {}
        rev = seed_revision(manifest["releaseId"]) or 0
        expected_table_names = {spec.name for spec in publication_tables(manifest["releaseId"])}
        missing_required = sorted(expected_table_names - set(tables))
        if set(tables).intersection(GOVERNMENT_NAMES - expected_table_names):
            raise PrivacyAuditError("Unexpected government table on an earlier release")
        if set(tables).intersection(EPISODE_NAMES - expected_table_names):
            raise PrivacyAuditError("Unexpected episode table on an earlier release")
        if missing_required:
            raise ValueError(
                "publication.v1.json is missing required public table(s): " + ", ".join(missing_required)
            )
        for name, entry in tables.items():
            clean_rel_path = _validate_manifest_rel_path(name, entry.get("path"))
            path = (root / clean_rel_path).resolve()
            try:
                path.relative_to(release_dir)
            except ValueError as exc:
                raise ValueError(f"Manifest table {name!r} path {entry['path']!r} escapes release dir") from exc
            if not path.is_file():
                raise FileNotFoundError(f"Manifest table {name!r} missing on disk: {entry['path']}")
            manifest_paths.add(path)
            size = path.stat().st_size
            if size != entry["bytes"]:
                raise ValueError(f"Table {name!r} byte size {size} != manifest {entry['bytes']}")
            fdig = _hash_verified_path(path)
            if fdig.sha256 != entry["sha256"]:
                raise ValueError(f"Table {name!r} SHA-256 {fdig.sha256} != manifest {entry['sha256']}")
            pf = pq.ParquetFile(path)
            if pf.metadata.num_rows != entry["rows"]:
                raise ValueError(f"Table {name!r} row count {pf.metadata.num_rows} != manifest {entry['rows']}")
            if rev >= 68 and name == "entity_identifiers" and "audience" not in pf.schema_arrow.names:
                raise ValueError(
                    f"entity_identifiers.parquet is missing required 'audience' column for {manifest['releaseId']!r}"
                )

        search_entry = manifest.get("searchEntities")
        if search_entry is not None:
            if not isinstance(search_entry, Mapping):
                raise ValueError("publication.v1.json searchEntities entry must be a JSON object")
            if search_entry.get("audience") != "publishable":
                raise PrivacyAuditError(
                    f"searchEntities has audience={search_entry.get('audience')!r}, expected 'publishable'"
                )
            se_rel_path = _validate_manifest_rel_path("searchEntities", search_entry.get("path"))
            se_path = (root / se_rel_path).resolve()
            try:
                se_path.relative_to(release_dir)
            except ValueError as exc:
                raise ValueError(f"Manifest searchEntities path {search_entry['path']!r} escapes release dir") from exc
            if not se_path.is_file():
                raise FileNotFoundError(f"Manifest searchEntities Parquet missing on disk: {search_entry['path']}")
            se_match = _SEARCH_PART_FILENAME_RE.fullmatch(se_path.name)
            if se_match is None or se_path.parent != (release_dir / SEARCH_ENTITIES_DIR):
                raise ValueError(
                    f"Manifest searchEntities path {se_rel_path!r} must point to {SEARCH_ENTITIES_DIR}/part-<sha12>.parquet"
                )
            manifest_paths.add(se_path)
            se_size = se_path.stat().st_size
            if se_size != search_entry["bytes"]:
                raise ValueError(f"searchEntities byte size {se_size} != manifest {search_entry['bytes']}")
            se_fdig = _hash_verified_path(se_path)
            if se_fdig.sha256 != search_entry["sha256"]:
                raise ValueError(f"searchEntities SHA-256 {se_fdig.sha256} != manifest {search_entry['sha256']}")
            if se_match.group(1) != se_fdig.sha256[:12]:
                raise ValueError(
                    f"searchEntities filename hash {se_match.group(1)!r} != SHA-256 prefix {se_fdig.sha256[:12]!r}"
                )
            se_pf = pq.ParquetFile(se_path)
            if se_pf.metadata.num_rows != search_entry["rows"]:
                raise ValueError(f"searchEntities row count {se_pf.metadata.num_rows} != manifest {search_entry['rows']}")

            dm_entry = search_entry.get("datasetManifest")
            if not isinstance(dm_entry, Mapping):
                raise ValueError("publication.v1.json searchEntities is missing datasetManifest object")
            dm_rel_path = _validate_manifest_rel_path("searchEntities.datasetManifest", dm_entry.get("path"))
            dm_path = (root / dm_rel_path).resolve()
            try:
                dm_path.relative_to(release_dir)
            except ValueError as exc:
                raise ValueError(
                    f"Manifest searchEntities.datasetManifest path {dm_entry['path']!r} escapes release dir"
                ) from exc
            expected_dm_path = (release_dir / SEARCH_ENTITIES_DIR / SEARCH_ENTITIES_DATASET_FILENAME).resolve()
            if dm_path != expected_dm_path:
                raise ValueError(
                    f"Manifest searchEntities.datasetManifest path {dm_rel_path!r} must point to "
                    f"{SEARCH_ENTITIES_DIR}/{SEARCH_ENTITIES_DATASET_FILENAME}"
                )
            if not dm_path.is_file():
                raise FileNotFoundError(
                    f"Manifest searchEntities dataset.json missing on disk: {dm_entry['path']}"
                )
            dm_fdig = _hash_verified_path(dm_path)
            dm_bytes = dm_path.read_bytes()
            if dm_fdig.size != dm_entry["bytes"]:
                raise ValueError(
                    f"searchEntities dataset.json byte size {dm_fdig.size} != manifest {dm_entry['bytes']}"
                )
            if dm_fdig.sha256 != dm_entry["sha256"]:
                raise ValueError(
                    f"searchEntities dataset.json SHA-256 {dm_fdig.sha256} != manifest {dm_entry['sha256']}"
                )
            _validate_search_dataset_manifest_doc(json.loads(dm_bytes.decode("utf-8")))

        coverage_entry = manifest.get("coverageLedger")
        if rev >= 68 and coverage_entry is None:
            raise ValueError("publication.v1.json is missing required coverageLedger for seed-v68+ release")
        if coverage_entry is not None:
            if not isinstance(coverage_entry, Mapping):
                raise ValueError("publication.v1.json coverageLedger entry must be a JSON object")
            cl_rel_path = _validate_manifest_rel_path("coverageLedger", coverage_entry.get("path"))
            cl_path = (root / cl_rel_path).resolve()
            try:
                cl_path.relative_to(release_dir)
            except ValueError as exc:
                raise ValueError(f"Manifest coverageLedger path {coverage_entry['path']!r} escapes release dir") from exc
            expected_cl_path = (release_dir / COVERAGE_LEDGER_FILENAME).resolve()
            if cl_path != expected_cl_path:
                raise ValueError(
                    f"Manifest coverageLedger path {cl_rel_path!r} must point to {COVERAGE_LEDGER_FILENAME}"
                )
            if not cl_path.is_file():
                raise FileNotFoundError(f"Manifest coverage_ledger.json missing on disk: {coverage_entry['path']}")
            root_cl_path = (root / COVERAGE_LEDGER_FILENAME).resolve()
            if not root_cl_path.is_file():
                raise FileNotFoundError(f"Root {COVERAGE_LEDGER_FILENAME} missing on disk alongside publication.v1.json")
            cl_fdig = _hash_verified_path(cl_path)
            cl_bytes = cl_path.read_bytes()
            root_cl_bytes = root_cl_path.read_bytes()
            if cl_bytes != root_cl_bytes:
                raise ValueError(
                    f"Root {COVERAGE_LEDGER_FILENAME} disagrees with release {coverage_entry['path']}"
                )
            cl_expected_bytes = coverage_entry.get("bytes")
            if isinstance(cl_expected_bytes, bool) or not isinstance(cl_expected_bytes, int) or cl_fdig.size != cl_expected_bytes:
                raise ValueError(
                    f"coverage_ledger.json byte size {cl_fdig.size} != manifest {cl_expected_bytes!r}"
                )
            if cl_fdig.sha256 != coverage_entry.get("sha256"):
                raise ValueError(f"coverage_ledger.json SHA-256 {cl_fdig.sha256} != manifest {coverage_entry.get('sha256')!r}")
            cl_text = cl_bytes.decode("utf-8")
            _validate_coverage_ledger_doc(
                json.loads(cl_text),
                cl_text,
                expected_release_id=manifest["releaseId"],
                expected_lock_sha256=manifest["lockSha256"],
            )

    v2_manifest: dict[str, Any] | None = None
    v2_manifest_sha: str | None = None
    if has_v2:
        v2_manifest_bytes = v2_path.read_bytes()
        v2_manifest_sha = sha256(v2_manifest_bytes).hexdigest()
        v2_manifest = json.loads(v2_manifest_bytes)
        if not isinstance(v2_manifest, Mapping):
            raise ValueError("publication.v2.json must be a JSON object")
        if v2_manifest.get("schemaVersion") != SCHEMA_VERSION_V2:
            raise ValueError(f"Unsupported v2 schemaVersion {v2_manifest.get('schemaVersion')!r}")
        v2_pa = v2_manifest.get("privacyAudit")
        if not isinstance(v2_pa, Mapping) or v2_pa.get("passed") is not True:
            raise PrivacyAuditError("publication.v2.json privacyAudit.passed is not true")
        if v2_manifest.get("searchEntities") is not None and v2_pa.get("searchEntitiesAudited") is not True:
            raise PrivacyAuditError(
                "publication.v2.json includes searchEntities but privacyAudit.searchEntitiesAudited is not true"
            )
        if manifest is not None:
            if v2_manifest.get("releaseId") != manifest["releaseId"] or v2_manifest.get("lockSha256") != manifest["lockSha256"]:
                raise ValueError("publication.v2.json releaseId/lockSha256 disagrees with publication.v1.json")
            v1_base = str(manifest.get("baseUrl") or "").rstrip("/")
            v2_base = str(v2_manifest.get("baseUrl") or "").rstrip("/")
            if not v2_base or v2_base != v1_base:
                raise ValueError(f"publication.v2.json baseUrl {v2_base!r} disagrees with publication.v1.json {v1_base!r}")
            if "prefix" in v2_manifest and v2_manifest["prefix"] is not None:
                v2_prefix = str(v2_manifest["prefix"]).strip("/")
                if v2_prefix != prefix:
                    raise ValueError(
                        f"publication.v2.json prefix {v2_prefix!r} disagrees with publication.v1.json {prefix!r}"
                    )
        else:
            v2_base = str(v2_manifest.get("baseUrl") or "").rstrip("/")
            if not v2_base:
                raise ValueError("publication.v2.json is missing baseUrl")
            prefix = str(v2_manifest.get("prefix") or "").strip("/")
            release_dir = (root / prefix).resolve() if prefix else root
            try:
                release_dir.relative_to(root)
            except ValueError as exc:
                raise ValueError(f"Manifest prefix {prefix!r} escapes export directory {root}") from exc
            if not release_dir.is_dir():
                raise FileNotFoundError(f"Manifest release directory missing on disk: {prefix!r}")
            rev = seed_revision(str(v2_manifest["releaseId"])) or 0
            expected_table_names = {spec.name for spec in publication_tables(str(v2_manifest["releaseId"]))}

        v2_tables = v2_manifest.get("tables")
        if manifest is not None:
            if not isinstance(v2_tables, Mapping) or set(v2_tables) != set(tables):
                raise ValueError("publication.v2.json tables disagree with publication.v1.json")
        else:
            if not isinstance(v2_tables, Mapping):
                raise ValueError("publication.v2.json tables must be an object")
            if set(v2_tables).intersection(GOVERNMENT_NAMES - expected_table_names):
                raise PrivacyAuditError("Unexpected government table on an earlier release")
            if set(v2_tables).intersection(EPISODE_NAMES - expected_table_names):
                raise PrivacyAuditError("Unexpected episode table on an earlier release")
            missing_v2 = sorted(expected_table_names - set(v2_tables))
            if missing_v2:
                raise ValueError(
                    "publication.v2.json is missing required public table(s): " + ", ".join(missing_v2)
                )
        for tname, tentry in v2_tables.items():
            if not isinstance(tentry, Mapping) or tentry.get("audience") != "publishable":
                raise PrivacyAuditError(f"publication.v2.json table {tname!r} audience != 'publishable'")
            raw_pkeys = tentry.get("partitionKeys", [])
            if not isinstance(raw_pkeys, list) or not all(isinstance(k, str) and k.strip() for k in raw_pkeys) or len(set(raw_pkeys)) != len(raw_pkeys):
                raise ValueError(f"publication.v2.json table {tname!r} has invalid partitionKeys")
            pkeys = set(raw_pkeys)
            raw_parts = tentry.get("parts") or []
            if not isinstance(raw_parts, list) or not raw_parts:
                raise ValueError(f"publication.v2.json table {tname!r} has empty parts[]")
            t_expected_rows = _require_non_bool_int(
                tentry.get("rows"), f"publication.v2.json {tname}.rows", min_val=0
            )
            t_expected_bytes = _require_non_bool_int(
                tentry.get("bytes"), f"publication.v2.json {tname}.bytes", min_val=1
            )
            _validate_v2_top_level_single_part_fields(
                tentry, raw_parts=raw_parts, v2_base=v2_base, label=f"tables.{tname}"
            )
            seen_pv: set[tuple[tuple[str, str], ...]] = set()
            seen_pid: set[str] = set()
            sum_rows = sum_bytes = 0
            for idx, part in enumerate(raw_parts):
                if not isinstance(part, Mapping):
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}] must be an object")
                pid = part.get("partId")
                if not isinstance(pid, str) or not pid.strip() or pid in seen_pid:
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}] missing or duplicate partId")
                seen_pid.add(pid)
                raw_pv = part.get("partitionValues", {})
                if not isinstance(raw_pv, Mapping):
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}].partitionValues must be an object")
                pvals = {str(k): str(v) for k, v in raw_pv.items()}
                if set(pvals) != pkeys:
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}] partitionValues mismatch")
                pv_key = tuple(sorted(pvals.items()))
                if pv_key in seen_pv:
                    raise ValueError(f"publication.v2.json {tname} duplicate partitionValues {pvals!r}")
                seen_pv.add(pv_key)
                p_rel = _validate_manifest_rel_path(f"{tname}.parts[{idx}]", part.get("path"))
                expected_url = f"{v2_base}/{p_rel}"
                if part.get("url") != expected_url:
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}].url {part.get('url')!r} != {expected_url!r}")
                p_path = _resolve_no_symlink_under(
                    root, p_rel, boundary=release_dir, label=f"publication.v2.json {tname}.parts[{idx}]"
                )
                if not p_path.is_file():
                    raise FileNotFoundError(f"publication.v2.json part missing: {p_rel}")
                p_expected_bytes = _require_non_bool_int(
                    part.get("bytes"), f"publication.v2.json {tname}.parts[{idx}].bytes", min_val=1
                )
                p_expected_rows = _require_non_bool_int(
                    part.get("rows"), f"publication.v2.json {tname}.parts[{idx}].rows", min_val=0
                )
                p_expected_sha = part.get("sha256")
                if not isinstance(p_expected_sha, str) or not _HEX64_RE.fullmatch(p_expected_sha):
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}].sha256 missing or invalid")
                manifest_paths.add(p_path)
                p_size = p_path.stat().st_size
                if p_size != p_expected_bytes:
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}] size {p_size} != {p_expected_bytes}")
                p_fdig = _hash_verified_path(p_path)
                if p_fdig.sha256 != p_expected_sha:
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}] sha256 mismatch")
                p_pf = pq.ParquetFile(p_path)
                p_rows = p_pf.metadata.num_rows
                if p_rows != p_expected_rows:
                    raise ValueError(f"publication.v2.json {tname}.parts[{idx}] rows {p_rows} != {p_expected_rows}")
                if rev >= 68 and tname == "entity_identifiers" and "audience" not in p_pf.schema_arrow.names:
                    raise ValueError(
                        f"entity_identifiers part {p_rel!r} is missing required 'audience' column for {v2_manifest['releaseId']!r}"
                    )
                sum_rows += p_rows
                sum_bytes += p_size
            if sum_rows != t_expected_rows or sum_bytes != t_expected_bytes:
                raise ValueError(f"publication.v2.json {tname} part totals disagree with table rows/bytes")
            if manifest is not None and t_expected_rows != tables[tname]["rows"]:
                raise ValueError(
                    f"publication.v2.json {tname} rows {t_expected_rows} != publication.v1.json rows {tables[tname]['rows']}"
                )
        v2_se = v2_manifest.get("searchEntities")
        if v2_se is not None:
            if not isinstance(v2_se, Mapping) or v2_se.get("audience") != "publishable":
                raise PrivacyAuditError("publication.v2.json searchEntities audience != 'publishable'")
            v2_se_sources: list[str] | None = None
            if "sources" in v2_se:
                cand_s = v2_se["sources"]
                if not isinstance(cand_s, list) or not cand_s or not all(isinstance(s, str) for s in cand_s):
                    raise ValueError("publication.v2.json searchEntities.sources must be a non-empty list of strings")
                if len(set(cand_s)) != len(cand_s):
                    raise ValueError(f"publication.v2.json searchEntities.sources contains duplicates: {cand_s!r}")
                for s in cand_s:
                    if s not in SEARCH_ENTITIES_SOURCES:
                        raise PrivacyAuditError(f"publication.v2.json searchEntities disallowed source {s!r}")
                v2_se_sources = cand_s
            v2_se_enc: Mapping[str, Any] | None = None
            if "keyEncoding" in v2_se:
                cand_e = v2_se["keyEncoding"]
                if not isinstance(cand_e, Mapping) or not cand_e:
                    raise ValueError("publication.v2.json searchEntities.keyEncoding must be a non-empty object")
                for s, enc in cand_e.items():
                    if not isinstance(s, str) or s not in SEARCH_ENTITIES_SOURCES:
                        raise PrivacyAuditError(f"publication.v2.json searchEntities.keyEncoding disallowed key {s!r}")
                    if enc != SEARCH_ENTITIES_KEY_ENCODING[s]:
                        raise ValueError(f"publication.v2.json searchEntities.keyEncoding[{s!r}] != {SEARCH_ENTITIES_KEY_ENCODING[s]!r}")
                if v2_se_sources is not None and set(cand_e) != set(v2_se_sources):
                    raise ValueError("publication.v2.json searchEntities.keyEncoding keys disagree with sources")
                v2_se_enc = cand_e
            raw_se_pkeys = v2_se.get("partitionKeys", [])
            if not isinstance(raw_se_pkeys, list) or not all(isinstance(k, str) and k.strip() for k in raw_se_pkeys) or len(set(raw_se_pkeys)) != len(raw_se_pkeys):
                raise ValueError("publication.v2.json searchEntities has invalid partitionKeys")
            se_pkeys = set(raw_se_pkeys)
            raw_se_parts = v2_se.get("parts")
            if not isinstance(raw_se_parts, list) or not raw_se_parts:
                raise ValueError("publication.v2.json searchEntities must declare non-empty parts[]")
            se_expected_rows = _require_non_bool_int(
                v2_se.get("rows"), "publication.v2.json searchEntities.rows", min_val=0
            )
            se_expected_bytes = _require_non_bool_int(
                v2_se.get("bytes"), "publication.v2.json searchEntities.bytes", min_val=1
            )
            _validate_v2_top_level_single_part_fields(
                v2_se, raw_parts=raw_se_parts, v2_base=v2_base, label="searchEntities"
            )
            seen_se_pv: set[tuple[tuple[str, str], ...]] = set()
            seen_se_pid: set[str] = set()
            sum_se_rows = sum_se_bytes = 0
            for idx, part in enumerate(raw_se_parts):
                if not isinstance(part, Mapping):
                    raise ValueError(f"publication.v2.json searchEntities.parts[{idx}] must be an object")
                spid = part.get("partId")
                if not isinstance(spid, str) or not spid.strip() or spid in seen_se_pid:
                    raise ValueError(f"publication.v2.json searchEntities.parts[{idx}] missing or duplicate partId")
                seen_se_pid.add(spid)
                raw_spv = part.get("partitionValues", {})
                if not isinstance(raw_spv, Mapping):
                    raise ValueError(f"publication.v2.json searchEntities.parts[{idx}].partitionValues must be an object")
                spvals = {str(k): str(v) for k, v in raw_spv.items()}
                if set(spvals) != se_pkeys:
                    raise ValueError(f"publication.v2.json searchEntities.parts[{idx}] partitionValues mismatch")
                if "source_id" in spvals:
                    p_src = spvals["source_id"]
                    if not isinstance(raw_spv.get("source_id"), str) or p_src not in SEARCH_ENTITIES_SOURCES:
                        raise PrivacyAuditError(
                            f"publication.v2.json searchEntities.parts[{idx}] disallowed source_id {raw_spv.get('source_id')!r}"
                        )
                    if v2_se_sources is not None and p_src not in set(v2_se_sources):
                        raise ValueError(
                            f"publication.v2.json searchEntities.parts[{idx}] source_id {p_src!r} not in sources"
                        )
                    if v2_se_enc is not None and p_src not in set(v2_se_enc):
                        raise ValueError(
                            f"publication.v2.json searchEntities.parts[{idx}] source_id {p_src!r} not in keyEncoding"
                        )
                spv_key = tuple(sorted(spvals.items()))
                if spv_key in seen_se_pv:
                    raise ValueError(f"publication.v2.json searchEntities duplicate partitionValues {spvals!r}")
                seen_se_pv.add(spv_key)
                p_rel = _validate_manifest_rel_path(f"searchEntities.parts[{idx}]", part.get("path"))
                expected_url = f"{v2_base}/{p_rel}"
                if part.get("url") != expected_url:
                    raise ValueError(
                        f"publication.v2.json searchEntities.parts[{idx}].url {part.get('url')!r} != {expected_url!r}"
                    )
                p_path = _resolve_no_symlink_under(
                    root, p_rel, boundary=release_dir, label=f"publication.v2.json searchEntities.parts[{idx}]"
                )
                if not p_path.is_file():
                    raise FileNotFoundError(f"publication.v2.json search part missing: {p_rel}")
                p_expected_bytes = _require_non_bool_int(
                    part.get("bytes"), f"publication.v2.json searchEntities.parts[{idx}].bytes", min_val=1
                )
                p_expected_rows = _require_non_bool_int(
                    part.get("rows"), f"publication.v2.json searchEntities.parts[{idx}].rows", min_val=0
                )
                p_expected_sha = part.get("sha256")
                if not isinstance(p_expected_sha, str) or not _HEX64_RE.fullmatch(p_expected_sha):
                    raise ValueError(f"publication.v2.json searchEntities.parts[{idx}].sha256 missing or invalid")
                manifest_paths.add(p_path)
                p_size = p_path.stat().st_size
                p_fdig = _hash_verified_path(p_path)
                if p_size != p_expected_bytes or p_fdig.sha256 != p_expected_sha:
                    raise ValueError(f"publication.v2.json searchEntities.parts[{idx}] digest/size mismatch")
                p_rows = pq.ParquetFile(p_path).metadata.num_rows
                if p_rows != p_expected_rows:
                    raise ValueError(f"publication.v2.json searchEntities.parts[{idx}] rows mismatch")
                sum_se_rows += p_rows
                sum_se_bytes += p_size
            if sum_se_rows != se_expected_rows or sum_se_bytes != se_expected_bytes:
                raise ValueError("publication.v2.json searchEntities part totals disagree")
            if search_entry is not None and se_expected_rows != search_entry["rows"]:
                raise ValueError(
                    f"publication.v2.json searchEntities rows {se_expected_rows} != publication.v1.json rows {search_entry['rows']}"
                )
            v2_dm = v2_se.get("datasetManifest")
            if v2_dm is not None:
                if not isinstance(v2_dm, Mapping):
                    raise ValueError("publication.v2.json searchEntities.datasetManifest must be an object")
                v2_dm_rel = _validate_manifest_rel_path("v2.searchEntities.datasetManifest", v2_dm.get("path"))
                expected_dm_url = f"{v2_base}/{v2_dm_rel}"
                if v2_dm.get("url") != expected_dm_url:
                    raise ValueError(
                        f"publication.v2.json searchEntities.datasetManifest.url {v2_dm.get('url')!r} != {expected_dm_url!r}"
                    )
                v2_dm_path = _resolve_no_symlink_under(
                    root,
                    v2_dm_rel,
                    boundary=release_dir,
                    label="publication.v2.json searchEntities.datasetManifest",
                )
                if not v2_dm_path.is_file():
                    raise FileNotFoundError(f"publication.v2.json searchEntities.datasetManifest missing: {v2_dm_rel}")
                v2_dm_fdig = _hash_verified_path(v2_dm_path)
                v2_dm_bytes = v2_dm_path.read_bytes()
                v2_dm_exp_bytes = _require_non_bool_int(
                    v2_dm.get("bytes"), "publication.v2.json searchEntities.datasetManifest.bytes", min_val=1
                )
                if v2_dm_fdig.size != v2_dm_exp_bytes:
                    raise ValueError("publication.v2.json searchEntities.datasetManifest byte size mismatch")
                if v2_dm_fdig.sha256 != v2_dm.get("sha256"):
                    raise ValueError("publication.v2.json searchEntities.datasetManifest sha256 mismatch")
                _validate_search_dataset_manifest_doc(json.loads(v2_dm_bytes.decode("utf-8")))
        v2_cl = v2_manifest.get("coverageLedger")
        if manifest is None and rev >= 68 and v2_cl is None:
            raise ValueError("publication.v2.json is missing required coverageLedger for seed-v68+ release")
        if v2_cl is not None:
            if not isinstance(v2_cl, Mapping):
                raise ValueError("publication.v2.json coverageLedger must be an object")
            v2_cl_rel = _validate_manifest_rel_path("v2.coverageLedger", v2_cl.get("path"))
            expected_cl_url = f"{v2_base}/{v2_cl_rel}"
            if v2_cl.get("url") != expected_cl_url:
                raise ValueError(
                    f"publication.v2.json coverageLedger.url {v2_cl.get('url')!r} != {expected_cl_url!r}"
                )
            v2_cl_path = _resolve_no_symlink_under(
                root,
                v2_cl_rel,
                boundary=release_dir,
                label="publication.v2.json coverageLedger",
            )
            expected_v2_cl_path = (release_dir / COVERAGE_LEDGER_FILENAME).resolve()
            if v2_cl_path != expected_v2_cl_path:
                raise ValueError(
                    f"publication.v2.json coverageLedger path {v2_cl_rel!r} must point to {COVERAGE_LEDGER_FILENAME}"
                )
            if not v2_cl_path.is_file():
                raise FileNotFoundError(f"publication.v2.json coverageLedger missing: {v2_cl_rel}")
            v2_cl_fdig = _hash_verified_path(v2_cl_path)
            v2_cl_bytes = v2_cl_path.read_bytes()
            if manifest is None:
                root_cl_raw = root / COVERAGE_LEDGER_FILENAME
                if root_cl_raw.is_symlink():
                    raise ValueError(f"Root {COVERAGE_LEDGER_FILENAME} traverses or targets a symlink")
                root_cl_path = root_cl_raw.resolve()
                if not root_cl_path.is_file():
                    raise FileNotFoundError(
                        f"Root {COVERAGE_LEDGER_FILENAME} missing on disk alongside publication.v2.json"
                    )
                if v2_cl_bytes != root_cl_path.read_bytes():
                    raise ValueError(
                        f"Root {COVERAGE_LEDGER_FILENAME} disagrees with release {v2_cl_rel!r}"
                    )
            v2_cl_exp_bytes = _require_non_bool_int(
                v2_cl.get("bytes"), "publication.v2.json coverageLedger.bytes", min_val=1
            )
            if v2_cl_fdig.size != v2_cl_exp_bytes:
                raise ValueError("publication.v2.json coverageLedger byte size mismatch")
            if v2_cl_fdig.sha256 != v2_cl.get("sha256"):
                raise ValueError("publication.v2.json coverageLedger sha256 mismatch")
            v2_cl_text = v2_cl_bytes.decode("utf-8")
            ref_manifest = manifest if manifest is not None else v2_manifest
            _validate_coverage_ledger_doc(
                json.loads(v2_cl_text),
                v2_cl_text,
                expected_release_id=ref_manifest["releaseId"],
                expected_lock_sha256=ref_manifest["lockSha256"],
            )
        v2_ga = v2_manifest.get("graphArtifacts")
        if v2_ga is not None:
            if not isinstance(v2_ga, Mapping) or v2_ga.get("audience") != "publishable":
                raise PrivacyAuditError("publication.v2.json graphArtifacts audience != 'publishable'")
            allowed_ga_keys = {"audience", "topology", "nodes", "familyShards", "active"}
            unknown_ga = sorted(set(v2_ga) - allowed_ga_keys)
            if unknown_ga:
                raise PrivacyAuditError(
                    "publication.v2.json graphArtifacts contains disallowed key(s): " + ", ".join(unknown_ga)
                )

            def _verify_graph_parquet_pin(
                gitem: Any,
                *,
                label: str,
                expected_rel: str,
                max_bytes: int | None = None,
            ) -> None:
                if not isinstance(gitem, Mapping):
                    raise ValueError(f"publication.v2.json {label} missing or invalid")
                if "audience" in gitem and gitem["audience"] != "publishable":
                    raise PrivacyAuditError(f"publication.v2.json {label}.audience != 'publishable'")
                g_rel = _validate_manifest_rel_path(label, gitem.get("path"))
                if g_rel != expected_rel:
                    raise ValueError(f"publication.v2.json {label}.path {g_rel!r} != expected {expected_rel!r}")
                expected_gurl = f"{v2_base}/{g_rel}"
                if gitem.get("url") != expected_gurl:
                    raise ValueError(
                        f"publication.v2.json {label}.url {gitem.get('url')!r} != {expected_gurl!r}"
                    )
                cur_gpath = root
                for seg in g_rel.split("/"):
                    cur_gpath = cur_gpath / seg
                    if cur_gpath.is_symlink():
                        raise ValueError(
                            f"publication.v2.json {label}.path {g_rel!r} traverses or targets a symlink"
                        )
                g_path = cur_gpath.resolve()
                g_path.relative_to(release_dir)
                if not g_path.is_file():
                    raise FileNotFoundError(f"publication.v2.json graph artifact missing: {g_rel}")
                g_expected_bytes = gitem.get("bytes")
                if isinstance(g_expected_bytes, bool) or not isinstance(g_expected_bytes, int) or g_expected_bytes <= 0:
                    raise ValueError(
                        f"publication.v2.json {label}.bytes must be a positive integer, got {g_expected_bytes!r}"
                    )
                if max_bytes is not None and g_expected_bytes > max_bytes:
                    raise ValueError(
                        f"publication.v2.json {label}.bytes ({g_expected_bytes}) exceeds cap ({max_bytes})"
                    )
                g_expected_rows = gitem.get("rows")
                if isinstance(g_expected_rows, bool) or not isinstance(g_expected_rows, int) or g_expected_rows < 0:
                    raise ValueError(
                        f"publication.v2.json {label}.rows must be a non-negative integer, got {g_expected_rows!r}"
                    )
                g_expected_sha = gitem.get("sha256")
                if not isinstance(g_expected_sha, str) or not _HEX64_RE.fullmatch(g_expected_sha):
                    raise ValueError(f"publication.v2.json {label}.sha256 missing or invalid")
                manifest_paths.add(g_path)
                g_size = g_path.stat().st_size
                g_fdig = _hash_verified_path(g_path)
                if g_size != g_expected_bytes or g_fdig.sha256 != g_expected_sha:
                    raise ValueError(f"publication.v2.json {label} digest/size mismatch")
                if pq.ParquetFile(g_path).metadata.num_rows != g_expected_rows:
                    raise ValueError(f"publication.v2.json {label} row count mismatch")

            for gkey, gfile in (("topology", "graph_topology.parquet"), ("nodes", "graph_nodes.parquet")):
                exp_grel = f"{prefix}/{gfile}" if prefix else gfile
                _verify_graph_parquet_pin(v2_ga.get(gkey), label=f"graphArtifacts.{gkey}", expected_rel=exp_grel)

            if "active" in v2_ga:
                v2_act = v2_ga["active"]
                if not isinstance(v2_act, Mapping):
                    raise ValueError("publication.v2.json graphArtifacts.active must be an object")
                unknown_act = sorted(set(v2_act) - {"topology", "nodes"})
                if unknown_act:
                    raise PrivacyAuditError(
                        "publication.v2.json graphArtifacts.active contains disallowed key(s): "
                        + ", ".join(unknown_act)
                    )
                for akey, afile in (
                    ("topology", "graph_topology_active.parquet"),
                    ("nodes", "graph_nodes_active.parquet"),
                ):
                    exp_arel = f"{prefix}/{afile}" if prefix else afile
                    _verify_graph_parquet_pin(
                        v2_act.get(akey),
                        label=f"graphArtifacts.active.{akey}",
                        expected_rel=exp_arel,
                    )

            if "familyShards" in v2_ga:
                v2_fs = v2_ga["familyShards"]
                if not isinstance(v2_fs, Mapping) or not v2_fs:
                    raise ValueError("publication.v2.json graphArtifacts.familyShards must be a non-empty object")
                for fam_key, fam_item in v2_fs.items():
                    if not isinstance(fam_key, str) or fam_key not in GRAPH_FAMILY_SHARD_FILENAMES:
                        raise PrivacyAuditError(
                            f"publication.v2.json graphArtifacts.familyShards contains disallowed key {fam_key!r}"
                        )
                    fam_fname = GRAPH_FAMILY_SHARD_FILENAMES[fam_key]
                    exp_frel = (
                        f"{prefix}/{GRAPH_FAMILY_SHARDS_DIR}/{fam_fname}"
                        if prefix
                        else f"{GRAPH_FAMILY_SHARDS_DIR}/{fam_fname}"
                    )
                    _verify_graph_parquet_pin(
                        fam_item,
                        label=f"graphArtifacts.familyShards.{fam_key}",
                        expected_rel=exp_frel,
                        max_bytes=GRAPH_FAMILY_SHARD_MAX_BYTES,
                    )
        v2_dt = v2_manifest.get("derivedTables")
        if v2_dt is not None:
            if not isinstance(v2_dt, Mapping) or v2_dt.get("audience") != "publishable":
                raise PrivacyAuditError("publication.v2.json derivedTables audience != 'publishable'")
            allowed_dt_keys = {"audience", *DERIVED_TABLE_FILENAMES.keys()}
            unknown_dt = sorted(set(v2_dt) - allowed_dt_keys)
            if unknown_dt:
                raise PrivacyAuditError(
                    "publication.v2.json derivedTables contains disallowed key(s): " + ", ".join(unknown_dt)
                )
            present_dkeys = [dkey for dkey in DERIVED_TABLE_FILENAMES if dkey in v2_dt]
            if not present_dkeys:
                raise ValueError("publication.v2.json derivedTables must declare at least one derived table")
            for dkey in present_dkeys:
                dfile = DERIVED_TABLE_FILENAMES[dkey]
                ditem = v2_dt[dkey]
                if not isinstance(ditem, Mapping):
                    raise ValueError(f"publication.v2.json derivedTables.{dkey} must be an object")
                if ditem.get("assertionBasis") != "derived":
                    raise PrivacyAuditError(
                        f"publication.v2.json derivedTables.{dkey}.assertionBasis != 'derived'"
                    )
                if not isinstance(ditem.get("methodVersion"), str) or not ditem["methodVersion"].strip():
                    raise ValueError(f"publication.v2.json derivedTables.{dkey}.methodVersion missing")
                d_rel = _validate_manifest_rel_path(f"derivedTables.{dkey}", ditem.get("path"))
                expected_drel = f"{prefix}/{dfile}" if prefix else dfile
                if d_rel != expected_drel:
                    raise ValueError(
                        f"publication.v2.json derivedTables.{dkey}.path {d_rel!r} != expected {expected_drel!r}"
                    )
                expected_durl = f"{v2_base}/{d_rel}"
                if ditem.get("url") != expected_durl:
                    raise ValueError(
                        f"publication.v2.json derivedTables.{dkey}.url {ditem.get('url')!r} != {expected_durl!r}"
                    )
                cur_dpath = root
                for seg in d_rel.split("/"):
                    cur_dpath = cur_dpath / seg
                    if cur_dpath.is_symlink():
                        raise ValueError(
                            f"publication.v2.json derivedTables.{dkey}.path {d_rel!r} traverses or targets a symlink"
                        )
                d_path = cur_dpath.resolve()
                d_path.relative_to(release_dir)
                if not d_path.is_file():
                    raise FileNotFoundError(f"publication.v2.json derived table missing: {d_rel}")
                d_expected_bytes = ditem.get("bytes")
                if isinstance(d_expected_bytes, bool) or not isinstance(d_expected_bytes, int) or d_expected_bytes <= 0:
                    raise ValueError(
                        f"publication.v2.json derivedTables.{dkey}.bytes must be a positive integer, got {d_expected_bytes!r}"
                    )
                d_expected_rows = ditem.get("rows")
                if isinstance(d_expected_rows, bool) or not isinstance(d_expected_rows, int) or d_expected_rows < 0:
                    raise ValueError(
                        f"publication.v2.json derivedTables.{dkey}.rows must be a non-negative integer, got {d_expected_rows!r}"
                    )
                d_expected_sha = ditem.get("sha256")
                if not isinstance(d_expected_sha, str) or not _HEX64_RE.fullmatch(d_expected_sha):
                    raise ValueError(f"publication.v2.json derivedTables.{dkey}.sha256 missing or invalid")
                manifest_paths.add(d_path)
                d_size = d_path.stat().st_size
                d_fdig = _hash_verified_path(d_path)
                if d_size != d_expected_bytes or d_fdig.sha256 != d_expected_sha:
                    raise ValueError(f"publication.v2.json derivedTables.{dkey} digest/size mismatch")
                if pq.ParquetFile(d_path).metadata.num_rows != d_expected_rows:
                    raise ValueError(f"publication.v2.json derivedTables.{dkey} row count mismatch")
        v2_pd = v2_manifest.get("powerDiff")
        if v2_pd is not None:
            if not isinstance(v2_pd, Mapping) or v2_pd.get("audience") != "publishable":
                raise PrivacyAuditError("publication.v2.json powerDiff audience != 'publishable'")
            allowed_pd_keys = {"audience", "latest", "index", "history"}
            unknown_pd = sorted(set(v2_pd) - allowed_pd_keys)
            if unknown_pd:
                raise PrivacyAuditError(
                    "publication.v2.json powerDiff contains disallowed key(s): " + ", ".join(unknown_pd)
                )

            def _verify_power_diff_json_pin(
                item: Any,
                *,
                label: str,
                kind: str,
            ) -> None:
                if not isinstance(item, Mapping):
                    raise ValueError(f"publication.v2.json {label} must be an object")
                if "audience" in item and item["audience"] != "publishable":
                    raise PrivacyAuditError(f"publication.v2.json {label}.audience != 'publishable'")
                p_rel = _validate_manifest_rel_path(label, item.get("path"))
                allowed_prefixes = (f"{prefix}/", f"{POWER_DIFF_DIR}/") if prefix else (f"{POWER_DIFF_DIR}/",)
                req_suffix = "/index.json" if kind == "index" else ".json"
                if not p_rel.startswith(allowed_prefixes) or not p_rel.endswith(req_suffix):
                    raise ValueError(
                        f"publication.v2.json {label}.path {p_rel!r} must stay under {allowed_prefixes!r} and end with {req_suffix!r}"
                    )
                expected_purl = f"{v2_base}/{p_rel}"
                if item.get("url") != expected_purl:
                    raise ValueError(
                        f"publication.v2.json {label}.url {item.get('url')!r} != {expected_purl!r}"
                    )
                for camel_k, snake_k in (("prevReleaseId", "prev_release_id"), ("currReleaseId", "curr_release_id")):
                    rvals: list[str] = []
                    for rk in (camel_k, snake_k):
                        if rk in item:
                            rv = item[rk]
                            if (
                                not isinstance(rv, str)
                                or not rv.strip()
                                or any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in rv)
                            ):
                                raise ValueError(f"publication.v2.json {label}.{rk} is invalid: {rv!r}")
                            rvals.append(rv.strip())
                    if len(rvals) == 2 and rvals[0] != rvals[1]:
                        raise ValueError(
                            f"publication.v2.json {label} conflicting {camel_k} and {snake_k}"
                        )
                cur_ppath = root
                for seg in p_rel.split("/"):
                    cur_ppath = cur_ppath / seg
                    if cur_ppath.is_symlink():
                        raise ValueError(
                            f"publication.v2.json {label}.path {p_rel!r} traverses or targets a symlink"
                        )
                p_path = cur_ppath.resolve()
                p_path.relative_to(root)
                if prefix and p_rel.startswith(f"{prefix}/"):
                    p_path.relative_to(release_dir)
                if not p_path.is_file():
                    raise FileNotFoundError(f"publication.v2.json {label} missing: {p_rel}")
                p_expected_bytes = item.get("bytes")
                if (
                    isinstance(p_expected_bytes, bool)
                    or not isinstance(p_expected_bytes, int)
                    or p_expected_bytes <= 0
                    or p_expected_bytes > MAX_POWER_DIFF_JSON_BYTES
                ):
                    raise ValueError(
                        f"publication.v2.json {label}.bytes must be a positive integer <= {MAX_POWER_DIFF_JSON_BYTES}, got {p_expected_bytes!r}"
                    )
                p_expected_sha = item.get("sha256")
                if not isinstance(p_expected_sha, str) or not _HEX64_RE.fullmatch(p_expected_sha):
                    raise ValueError(f"publication.v2.json {label}.sha256 missing or invalid")
                p_fdig = _hash_verified_path(p_path)
                raw_bytes = p_path.read_bytes()
                if p_fdig.size != p_expected_bytes or p_fdig.sha256 != p_expected_sha:
                    raise ValueError(f"publication.v2.json {label} digest/size mismatch")
                doc = json.loads(raw_bytes.decode("utf-8"))
                if not isinstance(doc, Mapping):
                    raise ValueError(f"publication.v2.json {label} must contain a JSON object")
                if kind == "diff":
                    if doc.get("schema_version") != "spicyentities.power_diff.v1":
                        raise ValueError(
                            f"publication.v2.json {label} unexpected schema_version {doc.get('schema_version')!r}"
                        )
                    priv = doc.get("privacy")
                    if (
                        not isinstance(priv, Mapping)
                        or priv.get("audience") != "publishable"
                        or priv.get("contains_private_individuals") is not False
                    ):
                        raise PrivacyAuditError(f"publication.v2.json {label} failed publishable privacy check")
                else:
                    if "audience" in doc and doc["audience"] != "publishable":
                        raise PrivacyAuditError(f"publication.v2.json {label} index audience != 'publishable'")
                    raw_entries = doc.get("entries") if "entries" in doc else doc.get("diffs")
                    if not isinstance(raw_entries, list):
                        raise ValueError(f"publication.v2.json {label} index missing entries list")

            has_pd_pin = False
            if "latest" in v2_pd:
                _verify_power_diff_json_pin(v2_pd["latest"], label="powerDiff.latest", kind="diff")
                has_pd_pin = True
            if "index" in v2_pd:
                _verify_power_diff_json_pin(v2_pd["index"], label="powerDiff.index", kind="index")
                has_pd_pin = True
            if "history" in v2_pd:
                raw_hist = v2_pd["history"]
                if isinstance(raw_hist, list):
                    if len(raw_hist) > MAX_POWER_DIFF_HISTORY:
                        raise ValueError(
                            f"publication.v2.json powerDiff.history exceeds max entries ({MAX_POWER_DIFF_HISTORY})"
                        )
                    for idx, hitem in enumerate(raw_hist):
                        _verify_power_diff_json_pin(hitem, label=f"powerDiff.history[{idx}]", kind="diff")
                    if raw_hist:
                        has_pd_pin = True
                elif isinstance(raw_hist, Mapping):
                    if len(raw_hist) > MAX_POWER_DIFF_HISTORY:
                        raise ValueError(
                            f"publication.v2.json powerDiff.history exceeds max entries ({MAX_POWER_DIFF_HISTORY})"
                        )
                    for hkey, hitem in raw_hist.items():
                        _verify_power_diff_json_pin(hitem, label=f"powerDiff.history[{hkey!r}]", kind="diff")
                    if raw_hist:
                        has_pd_pin = True
                else:
                    raise ValueError("publication.v2.json powerDiff.history must be a list or object")
            if not has_pd_pin:
                raise ValueError("publication.v2.json powerDiff must declare at least one of latest, index, or history")

        v2_ss = v2_manifest.get("siteShards")
        if v2_ss is not None:
            _verify_v2_site_shards_section(
                v2_ss,
                root=root,
                release_dir=release_dir,
                prefix=prefix,
                v2_base=v2_base,
                expected_release_id=str(v2_manifest["releaseId"]),
                hash_verified_path=_hash_verified_path,
            )

    extra_files = sorted(p.resolve() for p in release_dir.rglob("*.parquet") if p.resolve() not in manifest_paths)
    if extra_files:
        raise PrivacyAuditError(
            "Unmanifested Parquet files present in release directory: "
            + ", ".join(p.relative_to(root).as_posix() for p in extra_files)
        )

    need_search_audit = search_entry is not None or (v2_manifest is not None and v2_manifest.get("searchEntities") is not None)
    if audit_export_dir is _AUDIT_EXPORT_DIR_IMPL:
        audit_report = _audit_export_dir_impl(
            release_dir,
            require_zstd_and_sort=True,
            require_search_entities=need_search_audit,
            known_hashes=verified_hashes,
        )
    else:
        audit_report = audit_export_dir(
            release_dir,
            require_zstd_and_sort=True,
            require_search_entities=need_search_audit,
        )
    primary_manifest = manifest if manifest is not None else v2_manifest
    assert primary_manifest is not None
    primary_sha = sha256(manifest_bytes).hexdigest() if manifest_bytes is not None else v2_manifest_sha
    assert primary_sha is not None
    return {
        "manifest": primary_manifest,
        **(
            {
                "manifestV2": v2_manifest,
                "publicationV2Sha256": v2_manifest_sha,
            }
            if v2_manifest is not None
            else {}
        ),
        "audit": audit_report,
        "publicationSha256": primary_sha,
        "verifiedDigests": verified_digests,
    }


def make_r2_client(
    endpoint: str,
    *,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    key_id_env: str = "R2_ACCESS_KEY_ID",
    secret_env: str = "R2_SECRET_ACCESS_KEY",
) -> Any:
    """Create a Cloudflare R2 S3 client configured with s3v4 and `when_required` checksums."""
    import boto3
    from botocore.config import Config

    key_id = access_key_id if access_key_id is not None else os.environ[key_id_env]
    secret = secret_access_key if secret_access_key is not None else os.environ[secret_env]
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="auto",
        aws_access_key_id=key_id,
        aws_secret_access_key=secret,
        config=Config(
            signature_version="s3v4",
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            max_pool_connections=64,
        ),
    )


def _is_reconcilable_put_error(exc: Exception) -> bool:
    """True only for conditional-PUT conflicts or transient transport/5xx errors (never 400/403)."""
    from botocore.exceptions import BotoCoreError, ClientError

    if isinstance(exc, (BotoCoreError, OSError)):
        return True
    if isinstance(exc, ClientError):
        err = exc.response.get("Error") or {}
        code = str(err.get("Code") or "")
        status = (exc.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        if code in {
            "409",
            "412",
            "PreconditionFailed",
            "ConditionalRequestConflict",
            "RequestTimeout",
            "InternalError",
            "ServiceUnavailable",
            "SlowDown",
        }:
            return True
        if isinstance(status, int) and (status in {408, 409, 412} or 500 <= status < 600):
            return True
    return False


def _head_object_or_none(client: Any, bucket: str, key: str) -> dict[str, Any] | None:
    from botocore.exceptions import ClientError

    try:
        return client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def _upload_immutable_multipart(
    client: Any,
    bucket: str,
    key: str,
    fh: BinaryIO,
    *,
    size: int,
    digest: str,
    release_id: str,
    content_type: str,
    part_size: int,
    part_md5s: list[bytes],
) -> None:
    """Stream an immutable object > 4 GiB via S3/R2 Multipart Upload with per-part ETag verification."""
    created = client.create_multipart_upload(
        Bucket=bucket,
        Key=key,
        ContentType=content_type,
        CacheControl=CACHE_CONTROL_IMMUTABLE,
        Metadata={"sha256": digest, "release-id": release_id, "audience": "publishable"},
    )
    upload_id = str(created["UploadId"])
    uploaded_parts: list[dict[str, Any]] = []
    stream_sha = sha256()
    try:
        remaining = size
        for part_num, expected_md5 in enumerate(part_md5s, start=1):
            to_read = min(part_size, remaining)
            body = fh.read(to_read)
            if len(body) != to_read:
                raise RuntimeError(
                    f"Short read during multipart upload of {key} part {part_num}: "
                    f"expected {to_read}, got {len(body)}"
                )
            if hashlib.md5(body, usedforsecurity=False).digest() != expected_md5:
                raise RuntimeError(
                    f"Local release file changed during multipart upload of {key} part {part_num}"
                )
            stream_sha.update(body)
            remaining -= len(body)
            resp = client.upload_part(
                Bucket=bucket,
                Key=key,
                UploadId=upload_id,
                PartNumber=part_num,
                Body=body,
            )
            part_etag = str(resp.get("ETag") or "").strip('"')
            if part_etag != expected_md5.hex():
                raise RuntimeError(
                    f"Part {part_num} ETag mismatch for {key}: "
                    f"expected {expected_md5.hex()}, got {part_etag}"
                )
            uploaded_parts.append({"PartNumber": part_num, "ETag": resp["ETag"]})
        if remaining != 0 or fh.read(1) or stream_sha.hexdigest() != digest:
            raise RuntimeError(f"Local release file changed during multipart upload of {key}")
        client.complete_multipart_upload(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": uploaded_parts},
        )
    except Exception:
        try:
            client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        except Exception:
            pass
        raise


def _upload_immutable_objects(
    client: Any,
    bucket: str,
    release_id: str,
    objects: list[tuple[str, str, Path, int, str, str]],
    *,
    verified_digests: Mapping[Path, _FileDigest] | None = None,
) -> tuple[list[str], list[str]]:
    """Verify immutable objects before making the release discoverable, reusing single-pass digests when stat identity matches."""
    uploaded: list[str] = []
    skipped: list[str] = []
    for _name, key, local_path, size, digest, content_type in objects:
        use_multipart = size > _IMMUTABLE_MULTIPART_THRESHOLD
        resolved_local = local_path.resolve()
        pre = verified_digests.get(resolved_local) if verified_digests is not None else None
        with local_path.open("rb") as fh:
            st = os.fstat(fh.fileno())
            if _digest_matches_open_file(
                pre,
                st,
                size=size,
                digest=digest,
                use_multipart=use_multipart,
                part_size=_IMMUTABLE_MULTIPART_PART_SIZE,
            ):
                assert pre is not None
                etag = pre.etag
                part_md5s = list(pre.part_md5s)
            elif use_multipart:
                etag, part_md5s = _verified_multipart_etags(
                    fh, size, digest, _IMMUTABLE_MULTIPART_PART_SIZE
                )
            else:
                etag = _verified_upload_etag(fh, size, digest)
                part_md5s = []
            head = _head_object_or_none(client, bucket, key)
            exists = head is not None
            if not exists:
                if use_multipart:
                    _upload_immutable_multipart(
                        client,
                        bucket,
                        key,
                        fh,
                        size=size,
                        digest=digest,
                        release_id=release_id,
                        content_type=content_type,
                        part_size=_IMMUTABLE_MULTIPART_PART_SIZE,
                        part_md5s=part_md5s,
                    )
                else:
                    content_md5 = base64.b64encode(bytes.fromhex(etag)).decode("ascii")
                    client.put_object(
                        Bucket=bucket,
                        Key=key,
                        Body=fh,
                        IfNoneMatch="*",
                        ContentMD5=content_md5,
                        ContentType=content_type,
                        CacheControl=CACHE_CONTROL_IMMUTABLE,
                        Metadata={"sha256": digest, "release-id": release_id, "audience": "publishable"},
                    )
                head = _head_object_or_none(client, bucket, key)
            if (
                head is None or head.get("ContentLength") != size
                or str(head.get("ETag") or "").strip('"') != etag
                or (head.get("Metadata") or {}).get("sha256") != digest
            ):
                raise RuntimeError(f"Conflicting or unverifiable immutable release object {key}")
            (skipped if exists else uploaded).append(key)
    return uploaded, skipped


_SITE_SHARDS_UPLOAD_WORKERS = 32
_SITE_SHARDS_MAX_TRANSIENT_RETRIES = 2


def _assert_no_content_encoding_headers(headers: Mapping[str, str], label: str) -> tuple[str, str]:
    """Fail-closed check ensuring site-shards upload headers omit ContentEncoding and declare ContentType/CacheControl."""
    for key_name in headers:
        if key_name.lower().replace("-", "").replace("_", "") == "contentencoding":
            raise ValueError(f"{label} MUST NOT include ContentEncoding header: {dict(headers)!r}")
    content_type = headers.get("ContentType")
    cache_control = headers.get("CacheControl")
    if not isinstance(content_type, str) or not content_type.strip():
        raise ValueError(f"{label} missing required ContentType")
    if not isinstance(cache_control, str) or not cache_control.strip():
        raise ValueError(f"{label} missing required CacheControl")
    return content_type, cache_control


def _site_shard_head_matches(
    head: Mapping[str, Any] | None,
    *,
    size: int,
    etag: str,
    digest: str,
    content_type: str,
    cache_control: str,
) -> bool:
    """True only when an immutable site-shard object matches size, ETag, sha256, headers, and has NO ContentEncoding."""
    if head is None:
        return False
    if head.get("ContentEncoding"):
        return False
    if head.get("ContentLength") != size:
        return False
    if str(head.get("ETag") or "").strip('"') != etag:
        return False
    if (head.get("Metadata") or {}).get("sha256") != digest:
        return False
    head_ct = head.get("ContentType")
    if head_ct is not None and head_ct != content_type:
        return False
    head_cc = head.get("CacheControl")
    if head_cc is not None and head_cc != cache_control:
        return False
    return True


def _is_transient_site_shard_put_error(exc: Exception) -> bool:
    """True only for retryable transport/5xx/rate-limit errors (never 400/403/412)."""
    from botocore.exceptions import BotoCoreError, ClientError

    if isinstance(exc, (BotoCoreError, OSError)):
        return True
    if isinstance(exc, ClientError):
        err = exc.response.get("Error") or {}
        code = str(err.get("Code") or "")
        status = (exc.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        if code in {"RequestTimeout", "InternalError", "ServiceUnavailable", "SlowDown"}:
            return True
        if isinstance(status, int) and (status == 408 or 500 <= status < 600):
            return True
    return False


def _list_existing_objects_under_prefix(
    client: Any,
    bucket: str,
    prefix: str,
) -> dict[str, tuple[int, str]] | None:
    """Paginate `list_objects_v2` under `prefix`, returning `{key: (size, etag)}` or None if unsupported."""
    list_fn = getattr(client, "list_objects_v2", None)
    if not callable(list_fn):
        return None
    existing: dict[str, tuple[int, str]] = {}
    token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if token is not None:
            kwargs["ContinuationToken"] = token
        try:
            resp = list_fn(**kwargs)
        except (AttributeError, NotImplementedError):
            return None
        for obj in resp.get("Contents") or ():
            k = obj.get("Key")
            if isinstance(k, str):
                raw_size = obj.get("Size")
                etag = str(obj.get("ETag") or "").strip('"')
                existing[k] = (int(raw_size) if isinstance(raw_size, int) else -1, etag)
        if not resp.get("IsTruncated"):
            break
        next_token = resp.get("NextContinuationToken")
        if not next_token or next_token == token:
            raise RuntimeError(f"list_objects_v2 pagination stalled for prefix {prefix!r}")
        token = str(next_token)
    return existing


def _upload_one_site_shard(
    client: Any,
    bucket: str,
    release_id: str,
    item: tuple[str, Path, int, str, Mapping[str, str]],
    *,
    existing_index: Mapping[str, tuple[int, str]] | None,
    require_post_head: bool,
) -> tuple[str, str]:
    """Verify and upload one immutable site-shard object with exact headers and NO ContentEncoding."""
    key, local_path, size, digest, headers = item
    content_type, cache_control = _assert_no_content_encoding_headers(headers, key)
    if local_path.is_symlink() or not local_path.is_file():
        raise RuntimeError(f"Site-shard file missing or symlinked before upload: {local_path}")
    raw_bytes = local_path.read_bytes()
    if len(raw_bytes) != size or sha256(raw_bytes).hexdigest() != digest:
        raise RuntimeError(f"Local site-shard file changed after verification: {local_path}")
    etag = hashlib.md5(raw_bytes, usedforsecurity=False).hexdigest()
    content_md5 = base64.b64encode(bytes.fromhex(etag)).decode("ascii")

    if existing_index is not None:
        if key in existing_index:
            head = _head_object_or_none(client, bucket, key)
            if not _site_shard_head_matches(
                head,
                size=size,
                etag=etag,
                digest=digest,
                content_type=content_type,
                cache_control=cache_control,
            ):
                raise RuntimeError(f"Conflicting or unverifiable immutable site-shard object {key}")
            return key, "skipped"
    else:
        head = _head_object_or_none(client, bucket, key)
        if head is not None:
            if not _site_shard_head_matches(
                head,
                size=size,
                etag=etag,
                digest=digest,
                content_type=content_type,
                cache_control=cache_control,
            ):
                raise RuntimeError(f"Conflicting or unverifiable immutable site-shard object {key}")
            return key, "skipped"

    put_kwargs: dict[str, Any] = {
        "Bucket": bucket,
        "Key": key,
        "Body": raw_bytes,
        "IfNoneMatch": "*",
        "ContentMD5": content_md5,
        "ContentType": content_type,
        "CacheControl": cache_control,
        "Metadata": {"sha256": digest, "release-id": release_id, "audience": "publishable"},
    }
    if "ContentEncoding" in put_kwargs:
        raise ValueError(f"Refusing ContentEncoding header on site-shard upload {key}")

    attempt = 0
    while True:
        try:
            resp = client.put_object(**put_kwargs)
            break
        except Exception as exc:
            if _is_reconcilable_put_error(exc):
                head = _head_object_or_none(client, bucket, key)
                if _site_shard_head_matches(
                    head,
                    size=size,
                    etag=etag,
                    digest=digest,
                    content_type=content_type,
                    cache_control=cache_control,
                ):
                    return key, "skipped"
                if head is not None:
                    raise RuntimeError(
                        f"Conflicting or unverifiable immutable site-shard object {key}"
                    ) from exc
                if _is_transient_site_shard_put_error(exc) and attempt < _SITE_SHARDS_MAX_TRANSIENT_RETRIES:
                    attempt += 1
                    time.sleep(0.2 * attempt)
                    continue
            raise

    resp_etag = str((resp or {}).get("ETag") or "").strip('"') if isinstance(resp, Mapping) else ""
    if require_post_head or resp_etag != etag:
        head = _head_object_or_none(client, bucket, key)
        if not _site_shard_head_matches(
            head,
            size=size,
            etag=etag,
            digest=digest,
            content_type=content_type,
            cache_control=cache_control,
        ):
            raise RuntimeError(f"Conflicting or unverifiable immutable site-shard object {key}")
    return key, "uploaded"


def _upload_site_shards_objects(
    client: Any,
    bucket: str,
    release_id: str,
    objects: Sequence[tuple[str, Path, int, str, Mapping[str, str]]],
    *,
    prefix_to_list: str | None = None,
    existing_index: Mapping[str, tuple[int, str]] | None = None,
    max_workers: int = _SITE_SHARDS_UPLOAD_WORKERS,
    require_post_head: bool = False,
) -> tuple[list[str], list[str]]:
    """Concurrently upload and verify immutable `site-shards/` objects with bounded worker pool and fail-fast error handling."""
    if not objects:
        return [], []
    eff_existing = (
        existing_index
        if existing_index is not None
        else (
            _list_existing_objects_under_prefix(client, bucket, prefix_to_list)
            if prefix_to_list is not None
            else None
        )
    )
    uploaded: list[str] = []
    skipped: list[str] = []
    if max_workers <= 1 or len(objects) == 1:
        for item in objects:
            key, status = _upload_one_site_shard(
                client,
                bucket,
                release_id,
                item,
                existing_index=eff_existing,
                require_post_head=require_post_head,
            )
            (uploaded if status == "uploaded" else skipped).append(key)
        uploaded.sort()
        skipped.sort()
        return uploaded, skipped

    workers = max(1, min(max_workers, len(objects)))
    max_inflight = workers * 4
    pending: set[Future[tuple[str, str]]] = set()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        try:
            for item in objects:
                pending.add(
                    pool.submit(
                        _upload_one_site_shard,
                        client,
                        bucket,
                        release_id,
                        item,
                        existing_index=eff_existing,
                        require_post_head=require_post_head,
                    )
                )
                if len(pending) >= max_inflight:
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for fut in done:
                        key, status = fut.result()
                        (uploaded if status == "uploaded" else skipped).append(key)
            while pending:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for fut in done:
                    key, status = fut.result()
                    (uploaded if status == "uploaded" else skipped).append(key)
        except BaseException:
            for fut in pending:
                fut.cancel()
            raise
    uploaded.sort()
    skipped.sort()
    return uploaded, skipped


def _precondition_failed_error(key: str, *, expected_etag: str | None, actual_etag: str) -> Any:
    from botocore.exceptions import ClientError

    return ClientError(
        {
            "Error": {
                "Code": "PreconditionFailed",
                "Message": (
                    f"Pre-cutover CAS ETag mismatch for {key}: "
                    f"expected {expected_etag!r}, live origin ETag is {actual_etag!r}"
                ),
            },
            "ResponseMetadata": {"HTTPStatusCode": 412},
        },
        "PutObject",
    )


def _plan_manifest_cas(
    pre_head: Mapping[str, Any] | None,
    *,
    manifest_key: str,
    expected_etag: str | None,
) -> tuple[dict[str, str], bool]:
    pre_etag = str(pre_head.get("ETag") or "").strip('"') if pre_head is not None else ""
    if expected_etag is not None:
        return {"IfMatch": expected_etag}, bool(pre_etag) and pre_etag == expected_etag.strip('"')
    if pre_head is None:
        return {"IfNoneMatch": "*"}, True
    if not pre_etag:
        raise RuntimeError(f"Live manifest {manifest_key} is missing ETag required for CAS")
    return {"IfMatch": str(pre_head["ETag"])}, True


def _head_matches_manifest_object(
    head_obj: Mapping[str, Any] | None,
    *,
    expected_size: int,
    expected_etag: str,
    expected_metadata: Mapping[str, str],
) -> bool:
    if head_obj is None:
        return False
    cache_control = head_obj.get("CacheControl")
    if cache_control is not None and cache_control != CACHE_CONTROL_MANIFEST:
        return False
    return (
        head_obj.get("ContentLength") == expected_size
        and str(head_obj.get("ETag") or "").strip('"') == expected_etag
        and expected_metadata.items() <= (head_obj.get("Metadata") or {}).items()
    )


def _commit_manifest_pointer(
    client: Any,
    bucket: str,
    *,
    manifest_key: str,
    manifest_bytes: bytes,
    metadata: Mapping[str, str],
    pre_head: Mapping[str, Any] | None,
    cas_kwargs: Mapping[str, str],
    pre_matched_expected: bool,
) -> tuple[bool, dict[str, Any] | None]:
    """CAS-PUT a manifest pointer with safe origin-HEAD reconciliation on ambiguous errors."""
    target_etag = hashlib.md5(manifest_bytes, usedforsecurity=False).hexdigest()
    try:
        client.put_object(
            Bucket=bucket,
            Key=manifest_key,
            Body=manifest_bytes,
            **cas_kwargs,
            ContentType="application/json",
            CacheControl=CACHE_CONTROL_MANIFEST,
            Metadata=dict(metadata),
        )
    except Exception as put_exc:
        if not _is_reconcilable_put_error(put_exc):
            raise
        # Reconcile ambiguous / retried conditional-PUT failures via origin HEAD:
        # only treat as committed when pre-cutover state matched our CAS precondition
        # and origin transitioned to our exact manifest bytes, metadata, and Cache-Control.
        try:
            post_head = _head_object_or_none(client, bucket, manifest_key)
        except Exception:
            post_head = None
        if (
            pre_matched_expected
            and not _head_matches_manifest_object(
                pre_head,
                expected_size=len(manifest_bytes),
                expected_etag=target_etag,
                expected_metadata=metadata,
            )
            and _head_matches_manifest_object(
                post_head,
                expected_size=len(manifest_bytes),
                expected_etag=target_etag,
                expected_metadata=metadata,
            )
        ):
            return True, post_head
        raise put_exc
    return False, None


def _upload_mutable_objects(
    client: Any,
    bucket: str,
    release_id: str,
    objects: list[tuple[str, str, Path, int, str, str]],
    *,
    pre_plans: Mapping[str, tuple[Mapping[str, Any] | None, Mapping[str, str], bool]],
    verified_digests: Mapping[Path, _FileDigest] | None = None,
) -> tuple[list[str], list[str]]:
    """Upload mutable release objects (e.g. top-level power_diff/index.json) with no-store & CAS."""
    uploaded: list[str] = []
    skipped: list[str] = []
    for _name, key, local_path, size, digest, content_type in objects:
        pre = verified_digests.get(local_path.resolve()) if verified_digests is not None else None
        with local_path.open("rb") as fh:
            st = os.fstat(fh.fileno())
            if _digest_matches_open_file(
                pre,
                st,
                size=size,
                digest=digest,
                use_multipart=False,
                part_size=_IMMUTABLE_MULTIPART_PART_SIZE,
            ):
                assert pre is not None
                etag = pre.etag
            else:
                etag = _verified_upload_etag(fh, size, digest)
            pre_head, cas_kwargs, pre_matched_expected = pre_plans[key]
            meta = {"sha256": digest, "release-id": release_id, "audience": "publishable"}
            if _head_matches_manifest_object(
                pre_head,
                expected_size=size,
                expected_etag=etag,
                expected_metadata={"sha256": digest},
            ):
                skipped.append(key)
                continue
            reconciled_head: dict[str, Any] | None = None
            content_md5 = base64.b64encode(bytes.fromhex(etag)).decode("ascii")
            try:
                client.put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=fh,
                    **cas_kwargs,
                    ContentMD5=content_md5,
                    ContentType=content_type,
                    CacheControl=CACHE_CONTROL_MANIFEST,
                    Metadata=meta,
                )
            except Exception as put_exc:
                if not _is_reconcilable_put_error(put_exc):
                    raise
                try:
                    post_head = _head_object_or_none(client, bucket, key)
                except Exception:
                    post_head = None
                if pre_matched_expected and _head_matches_manifest_object(
                    post_head,
                    expected_size=size,
                    expected_etag=etag,
                    expected_metadata={"sha256": digest},
                ):
                    reconciled_head = post_head
                else:
                    raise put_exc
            head = reconciled_head if reconciled_head is not None else _head_object_or_none(client, bucket, key)
            if not _head_matches_manifest_object(
                head,
                expected_size=size,
                expected_etag=etag,
                expected_metadata={"sha256": digest},
            ):
                raise RuntimeError(f"Conflicting or unverifiable mutable release object {key}")
            uploaded.append(key)
    return uploaded, skipped


_RESOLVER_CACHE_META_FILENAME = "meta.json"


def _compress_resolver_zstd_fallback(src: Path, dst: Path, *, level: int = 3) -> _FileDigest:
    """Fallback streaming zstd compression for resolver.sqlite3 when resolver_pack.build lacks native emit_zst."""
    staged = dst.with_name(f".{dst.name}.tmp")
    try:
        try:
            import backports.zstd as bzstd  # type: ignore[import-not-found]
        except ImportError:
            bzstd = None
        if bzstd is not None:
            with src.open("rb") as inp, bzstd.open(staged, "wb", level=level) as out:
                while chunk := inp.read(1 << 20):
                    out.write(chunk)
        else:
            with src.open("rb") as inp, pa.CompressedOutputStream(str(staged), "zstd") as out:
                while chunk := inp.read(1 << 20):
                    out.write(chunk)
        os.replace(staged, dst)
    except BaseException:
        staged.unlink(missing_ok=True)
        raise
    return hash_file_single_pass(dst)


def _refuse_symlink_path(path: Path, *, label: str) -> None:
    if path.is_symlink():
        raise ValueError(f"Refusing symlink in {label}: {path}")


def _resolver_format_slug(format_version: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", format_version.lower()).strip("-") or "resolver"


def _resolver_build_supports_emit_zst(build_fn: Any) -> bool:
    return "emit_zst" in inspect.signature(build_fn).parameters


def _try_load_cached_resolver_pack(
    entry_dir: Path,
    *,
    resolver_mod: Any,
    resolver_pack_mod: Any,
    expected_format: str,
    supported_formats: frozenset[str],
    expected_release_id: str,
    expected_publication_sha256: str,
    expected_publication_v2_sha256: str | None = None,
    emit_resolver_zst: bool,
) -> tuple[dict[str, Any], Path, Path | None, dict[Path, _FileDigest]] | None:
    """Verify a persisted resolver pack directory fail-closed; return None on any mismatch to force rebuild.

    Raises ValueError immediately if any symlink is detected under `entry_dir`.
    """
    database_name = resolver_mod.DATABASE
    seal_name = resolver_mod.SEAL
    _refuse_symlink_path(entry_dir, label="resolver_pack_dir entry")
    if not entry_dir.exists():
        return None
    if not entry_dir.is_dir():
        return None

    pack_dir = entry_dir / "pack"
    meta_path = entry_dir / _RESOLVER_CACHE_META_FILENAME
    zst_path = entry_dir / f"{database_name}.zst"
    for p, lbl in (
        (pack_dir, "resolver_pack_dir pack"),
        (meta_path, "resolver_pack_dir meta"),
        (zst_path, "resolver_pack_dir zst"),
    ):
        _refuse_symlink_path(p, label=lbl)

    if not pack_dir.is_dir() or not meta_path.is_file():
        return None
    if set(os.listdir(pack_dir)) != {seal_name, database_name}:
        return None

    seal_path = pack_dir / seal_name
    db_path = pack_dir / database_name
    _refuse_symlink_path(seal_path, label="resolver_pack_dir seal")
    _refuse_symlink_path(db_path, label="resolver_pack_dir database")
    if not seal_path.is_file() or not db_path.is_file():
        return None

    try:
        seal_fdig = hash_file_single_pass(seal_path)
        seal_meta = json.loads(seal_path.read_bytes())
        cache_meta = json.loads(meta_path.read_bytes())
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(seal_meta, Mapping) or not isinstance(cache_meta, Mapping):
        return None

    seal_sha = seal_fdig.sha256
    fmt = seal_meta.get("format")
    if (
        fmt != expected_format
        or fmt not in supported_formats
        or seal_meta.get("runtime") != resolver_mod.RUNTIME
        or seal_meta.get("privacy") != "publishable"
        or seal_meta.get("releaseId") != expected_release_id
        or seal_meta.get("publicationSha256") != expected_publication_sha256
        or (
            expected_publication_v2_sha256 is not None
            and seal_meta.get("publicationV2Sha256") != expected_publication_v2_sha256
        )
        or (
            expected_publication_v2_sha256 is None
            and "publicationV2Sha256" in seal_meta
        )
    ):
        return None

    if (
        cache_meta.get("sealSha256") != seal_sha
        or cache_meta.get("publicationSha256") != expected_publication_sha256
        or cache_meta.get("publicationV2Sha256") != expected_publication_v2_sha256
        or cache_meta.get("format") != expected_format
        or not isinstance(cache_meta.get("challenge"), Mapping)
    ):
        return None

    challenge_path = getattr(resolver_pack_mod, "CHALLENGE_PATH", None)
    if challenge_path is not None and Path(challenge_path).is_file():
        if cache_meta.get("challengeSha256") != resolver_mod.digest(Path(challenge_path)):
            return None

    try:
        db_fdig = hash_file_single_pass(db_path)
    except OSError:
        return None
    if db_fdig.size != seal_meta.get("bytes") or db_fdig.sha256 != seal_meta.get("sha256"):
        return None

    # Open via Resolver(..., seal_sha256=seal_sha) to verify SQLite snapshot table + integrity.
    try:
        with resolver_mod.Resolver(pack_dir, seal_sha256=seal_sha):
            pass
    except Exception:
        return None

    digests: dict[Path, _FileDigest] = {
        db_path.resolve(): db_fdig,
        seal_path.resolve(): seal_fdig,
    }
    build_supports_zst = _resolver_build_supports_emit_zst(resolver_pack_mod.build)
    compressed_meta = seal_meta.get("compressed")
    zst_out_fields: dict[str, Any] = {}
    ret_zst: Path | None = None
    if emit_resolver_zst:
        if not zst_path.is_file():
            return None
        try:
            zst_fdig = hash_file_single_pass(zst_path)
        except OSError:
            return None
        if isinstance(compressed_meta, Mapping):
            if (
                compressed_meta.get("codec") != "zstd"
                or compressed_meta.get("bytes") != zst_fdig.size
                or compressed_meta.get("sha256") != zst_fdig.sha256
            ):
                return None
        elif build_supports_zst:
            # Native Track-1 builder seals compressed metadata into resolver.json; force rebuild.
            return None
        else:
            if cache_meta.get("zstSha256") != zst_fdig.sha256 or cache_meta.get("zstBytes") != zst_fdig.size:
                return None
        digests[zst_path.resolve()] = zst_fdig
        zst_out_fields = {"zstSha256": zst_fdig.sha256, "zstBytes": zst_fdig.size}
        ret_zst = zst_path
    else:
        if isinstance(compressed_meta, Mapping):
            return None

    pack: dict[str, Any] = {
        **dict(seal_meta),
        **zst_out_fields,
        "sealSha256": seal_sha,
        "challenge": cache_meta.get("challenge"),
        "challengeSha256": cache_meta.get("challengeSha256"),
    }
    return pack, pack_dir, ret_zst, digests


def _acquire_or_build_resolver_pack(
    export_root: Path,
    *,
    manifest: Mapping[str, Any],
    manifest_sha: str,
    publication_v2_sha256: str | None = None,
    emit_resolver_zst: bool,
    resolver_pack_dir: Path | None,
    ephemeral_parent: Path | None,
) -> tuple[dict[str, Any], Path, Path | None, dict[Path, _FileDigest]]:
    """Reuse a verified persisted resolver pack keyed by (publicationSha256, formatVersion), or atomically build one."""
    from . import resolver as resolver_mod
    from . import resolver_pack

    supported_formats = frozenset(getattr(resolver_mod, "SUPPORTED_FORMATS", (resolver_mod.FORMAT,)))
    expected_format = str(resolver_mod.FORMAT)
    database_name = resolver_mod.DATABASE
    seal_name = resolver_mod.SEAL

    cache_root: Path | None = None
    entry_dir: Path | None = None
    if resolver_pack_dir is not None:
        cache_root = _validate_local_path_no_symlinks(
            resolver_pack_dir, label="resolver_pack_dir", expect_dir=True
        )
        if cache_root.is_relative_to(export_root.resolve()):
            raise ValueError("resolver_pack_dir must stay outside the source export directory")
        cache_root.mkdir(parents=True, exist_ok=True)
        _refuse_symlink_path(cache_root, label="resolver_pack_dir")
        if publication_v2_sha256 is not None and publication_v2_sha256 != manifest_sha:
            entry_name = (
                f"{_resolver_format_slug(expected_format)}-{manifest_sha[:16]}-v2-{publication_v2_sha256[:8]}"
            )
        else:
            entry_name = f"{_resolver_format_slug(expected_format)}-{manifest_sha[:16]}"
        entry_dir = cache_root / entry_name
        cached = _try_load_cached_resolver_pack(
            entry_dir,
            resolver_mod=resolver_mod,
            resolver_pack_mod=resolver_pack,
            expected_format=expected_format,
            supported_formats=supported_formats,
            expected_release_id=str(manifest["releaseId"]),
            expected_publication_sha256=manifest_sha,
            expected_publication_v2_sha256=publication_v2_sha256,
            emit_resolver_zst=emit_resolver_zst,
        )
        if cached is not None:
            return cached

    # Build fresh into an isolated staging directory (inside cache_root for atomic rename if persisted).
    stage_base = cache_root if cache_root is not None else ephemeral_parent
    assert stage_base is not None
    stage_parent = Path(tempfile.mkdtemp(prefix=".resolver-stage-", dir=stage_base))
    try:
        stage_pack = stage_parent / "pack"
        stage_zst = (stage_parent / f"{database_name}.zst") if emit_resolver_zst else None
        build_params = inspect.signature(resolver_pack.build).parameters
        build_kwargs: dict[str, Any] = {"publication_sha256": manifest_sha}
        if "emit_zst" in build_params:
            build_kwargs["emit_zst"] = emit_resolver_zst
        if "zst_path" in build_params:
            build_kwargs["zst_path"] = stage_zst
        pack = dict(resolver_pack.build(export_root, stage_pack, **build_kwargs))
        if pack.get("format") not in supported_formats:
            raise ValueError(f"Unsupported resolver pack format: {pack.get('format')!r}")
        if pack.get("publicationSha256") != manifest_sha:
            raise ValueError(
                f"Resolver pack publicationSha256 {pack.get('publicationSha256')!r} != expected {manifest_sha!r}"
            )

        db_path = stage_pack / database_name
        seal_path = stage_pack / seal_name
        if not db_path.is_file() or not seal_path.is_file():
            raise RuntimeError("Resolver pack build did not emit required sqlite3 and seal files")
        db_fdig = hash_file_single_pass(db_path)
        seal_fdig = hash_file_single_pass(seal_path)
        if db_fdig.sha256 != pack["sha256"] or seal_fdig.sha256 != pack["sealSha256"]:
            raise RuntimeError("Resolver pack built files disagree with returned digests")

        zst_fdig: _FileDigest | None = None
        if emit_resolver_zst and stage_zst is not None:
            if not stage_zst.is_file():
                raw_emitted = pack.get("zstPath")
                emitted_candidate: Path | None = None
                if isinstance(raw_emitted, (str, os.PathLike)) and str(raw_emitted).strip():
                    emitted_candidate = _validate_local_path_no_symlinks(
                        raw_emitted, label="resolver_pack zstPath", expect_dir=False
                    )
                else:
                    pack_zst_default = stage_pack / f"{database_name}.zst"
                    if pack_zst_default.exists() or pack_zst_default.is_symlink():
                        emitted_candidate = _validate_local_path_no_symlinks(
                            pack_zst_default, label="resolver_pack zstPath", expect_dir=False
                        )
                if emitted_candidate is not None:
                    if not emitted_candidate.is_file():
                        raise RuntimeError(
                            f"Resolver pack zstPath does not exist as a regular file: {emitted_candidate}"
                        )
                    stage_parent_resolved = stage_parent.resolve()
                    if emitted_candidate.is_relative_to(stage_parent_resolved):
                        os.replace(emitted_candidate, stage_zst)
                    else:
                        staged_copy = stage_zst.with_name(f".{stage_zst.name}.copy.tmp")
                        try:
                            shutil.copyfile(emitted_candidate, staged_copy)
                            os.replace(staged_copy, stage_zst)
                        except BaseException:
                            staged_copy.unlink(missing_ok=True)
                            raise
            if stage_zst.is_file():
                _refuse_symlink_path(stage_zst, label="resolver_pack staged zst")
                zst_fdig = hash_file_single_pass(stage_zst)
                expected_zst_sha = pack.get("zstSha256")
                if expected_zst_sha is not None and expected_zst_sha != zst_fdig.sha256:
                    raise RuntimeError("Resolver .zst sidecar SHA-256 disagrees with returned zstSha256")
                comp_meta = pack.get("compressed")
                if isinstance(comp_meta, Mapping):
                    if comp_meta.get("codec") not in (None, "zstd"):
                        raise RuntimeError(
                            f"Resolver .zst compressed.codec unexpected: {comp_meta.get('codec')!r}"
                        )
                    if comp_meta.get("sha256") != zst_fdig.sha256:
                        raise RuntimeError("Resolver .zst sidecar SHA-256 disagrees with compressed.sha256")
                    if comp_meta.get("bytes") is not None and comp_meta.get("bytes") != zst_fdig.size:
                        raise RuntimeError("Resolver .zst sidecar byte size disagrees with compressed.bytes")
                pack["zstSha256"] = zst_fdig.sha256
                pack["zstBytes"] = zst_fdig.size
            else:
                zst_fdig = _compress_resolver_zstd_fallback(db_path, stage_zst)
                pack["zstSha256"] = zst_fdig.sha256
                pack["zstBytes"] = zst_fdig.size

        # In default v2-only mode (emit_legacy_v1=False), primary_sha is publication.v2.json's SHA-256
        # so publicationSha256 == publicationV2Sha256 == sha256(publication.v2.json), unblocking
        # spicy-regs@cabd1961c v2-native HostedResolver/MCP clients immediately. In opt-in dual mode
        # (emit_legacy_v1=True), publicationSha256 remains v1's SHA-256 while publicationV2Sha256 is
        # recorded alongside it (v2-native spicy-regs clients reading dual-mode releases require
        # accepting publicationV2Sha256 or setting SPICYENTITIES_PUBLICATION_URL=.../publication.v1.json).
        if publication_v2_sha256 is not None:
            seal_doc = json.loads(seal_path.read_bytes())
            if not isinstance(seal_doc, dict):
                raise RuntimeError("Resolver seal JSON must be an object")
            if seal_doc.get("publicationV2Sha256") != publication_v2_sha256:
                seal_doc["publicationV2Sha256"] = publication_v2_sha256
                staged_seal = seal_path.with_name(f".{seal_name}.v2.tmp")
                staged_seal.write_text(
                    json.dumps(seal_doc, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
                os.replace(staged_seal, seal_path)
                seal_fdig = hash_file_single_pass(seal_path)
                with resolver_mod.Resolver(stage_pack, seal_sha256=seal_fdig.sha256):
                    pass
                pack["sealSha256"] = seal_fdig.sha256
            pack["publicationV2Sha256"] = publication_v2_sha256

        if entry_dir is not None and cache_root is not None:
            cache_meta_doc = {
                "format": pack["format"],
                "publicationSha256": manifest_sha,
                **(
                    {"publicationV2Sha256": publication_v2_sha256}
                    if publication_v2_sha256 is not None
                    else {}
                ),
                "releaseId": pack["releaseId"],
                "sealSha256": pack["sealSha256"],
                "challenge": pack.get("challenge"),
                "challengeSha256": pack.get("challengeSha256"),
                **(
                    {"zstSha256": pack["zstSha256"], "zstBytes": pack["zstBytes"]}
                    if emit_resolver_zst and zst_fdig is not None
                    else {}
                ),
            }
            meta_file = stage_parent / _RESOLVER_CACHE_META_FILENAME
            meta_file.write_text(json.dumps(cache_meta_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")

            _refuse_symlink_path(entry_dir, label="resolver_pack_dir entry")
            trash_dir: Path | None = None
            if entry_dir.exists():
                trash_dir = cache_root / f".stale-{entry_dir.name}-{os.getpid()}-{id(stage_parent)}"
                os.rename(entry_dir, trash_dir)
            try:
                os.rename(stage_parent, entry_dir)
            except BaseException:
                if trash_dir is not None and trash_dir.exists() and not entry_dir.exists():
                    try:
                        os.rename(trash_dir, entry_dir)
                    except OSError:
                        pass
                raise
            finally:
                if trash_dir is not None and (trash_dir.exists() or trash_dir.is_symlink()):
                    if trash_dir.is_dir() and not trash_dir.is_symlink():
                        shutil.rmtree(trash_dir, ignore_errors=True)
                    else:
                        trash_dir.unlink(missing_ok=True)

            final_pack_dir = entry_dir / "pack"
            final_zst = (entry_dir / f"{database_name}.zst") if emit_resolver_zst else None
            digests: dict[Path, _FileDigest] = {
                (final_pack_dir / database_name).resolve(): db_fdig,
                (final_pack_dir / seal_name).resolve(): seal_fdig,
            }
            if final_zst is not None and zst_fdig is not None:
                digests[final_zst.resolve()] = zst_fdig
            return pack, final_pack_dir, final_zst, digests

        digests = {
            db_path.resolve(): db_fdig,
            seal_path.resolve(): seal_fdig,
        }
        if stage_zst is not None and zst_fdig is not None:
            digests[stage_zst.resolve()] = zst_fdig
        return pack, stage_pack, stage_zst, digests
    except BaseException:
        shutil.rmtree(stage_parent, ignore_errors=True)
        raise


def publish_export_to_r2(
    export_dir: Path,
    *,
    client: Any | None,
    bucket: str,
    prefix: str = DEFAULT_R2_PREFIX,
    dry_run: bool = False,
    expected_manifest_etag: str | None = None,
    expected_manifest_sha256: str | None = None,
    expected_manifest_v2_etag: str | None = None,
    expected_manifest_v2_sha256: str | None = None,
    include_resolver_pack: bool = True,
    emit_resolver_zst: bool = False,
    resolver_pack_dir: Path | None = None,
) -> dict[str, Any]:
    """Check the export and resolver before uploading any objects or selecting the release."""
    from .resolver import DATABASE, SEAL

    if not isinstance(emit_resolver_zst, bool):
        raise ValueError(f"emit_resolver_zst must be a bool, got {emit_resolver_zst!r}")

    clean_prefix = validate_r2_prefix(prefix)
    root = Path(export_dir).resolve(strict=True)
    manifest_path = root / "publication.v1.json"
    v2_manifest_path = root / "publication.v2.json"
    if manifest_path.is_symlink():
        raise ValueError("publication.v1.json traverses or targets a symlink")
    if v2_manifest_path.is_symlink():
        raise ValueError("publication.v2.json traverses or targets a symlink")
    has_v1 = manifest_path.is_file()
    if has_v1 and not include_resolver_pack and not dry_run:
        raise ValueError("include_resolver_pack=False is only supported when dry_run=True")
    if not has_v1 and include_resolver_pack:
        from . import resolver_pack

        if not bool(getattr(resolver_pack, "SUPPORTS_V2_ONLY_EXPORT", False)):
            raise ValueError(
                "Standalone v2 export (without publication.v1.json) requires include_resolver_pack=False "
                "until resolver_pack supports v2-only exports"
            )

    verified = verify_export_dir(export_dir)
    verified_digests: dict[Path, _FileDigest] = dict(verified.get("verifiedDigests") or {})
    has_v1_after = manifest_path.is_file() or manifest_path.is_symlink()
    if has_v1_after != has_v1:
        raise ValueError("Publication changed after verification")

    manifest: dict[str, Any] | None = None
    manifest_bytes: bytes | None = None
    manifest_sha: str | None = None
    if has_v1:
        manifest = verified["manifest"]
        manifest_bytes = manifest_path.read_bytes()
        manifest_sha = sha256(manifest_bytes).hexdigest()
        if verified["publicationSha256"] != manifest_sha or (
            expected_manifest_sha256 is not None and manifest_sha != expected_manifest_sha256
        ):
            raise ValueError("Publication changed after verification")
    elif expected_manifest_etag is not None or expected_manifest_sha256 is not None:
        raise ValueError(
            "expected_manifest_etag/expected_manifest_sha256 supplied, "
            "but export_dir has no publication.v1.json"
        )

    v2_manifest = verified.get("manifestV2")
    has_v2_file = v2_manifest_path.is_file() or v2_manifest_path.is_symlink()
    if has_v2_file != (v2_manifest is not None):
        raise ValueError("Publication v2 changed after verification")
    if not has_v1 and v2_manifest is None:
        raise FileNotFoundError(f"Missing publication.v1.json and publication.v2.json in {root}")
    if v2_manifest is None and (
        expected_manifest_v2_etag is not None or expected_manifest_v2_sha256 is not None
    ):
        raise ValueError(
            "expected_manifest_v2_etag/expected_manifest_v2_sha256 supplied, "
            "but export_dir has no publication.v2.json"
        )
    v2_manifest_bytes: bytes | None = None
    v2_manifest_sha: str | None = None
    if v2_manifest is not None:
        if v2_manifest_path.is_symlink():
            raise ValueError("publication.v2.json traverses or targets a symlink")
        v2_manifest_bytes = v2_manifest_path.read_bytes()
        v2_manifest_sha = sha256(v2_manifest_bytes).hexdigest()
        if verified.get("publicationV2Sha256") != v2_manifest_sha or (
            expected_manifest_v2_sha256 is not None and v2_manifest_sha != expected_manifest_v2_sha256
        ):
            raise ValueError("Publication v2 changed after verification")

    if not dry_run and client is None:
        raise ValueError("An S3/R2 client is required when dry_run=False")

    primary_manifest = manifest if manifest is not None else v2_manifest
    assert primary_manifest is not None
    primary_sha = manifest_sha if manifest_sha is not None else v2_manifest_sha
    assert primary_sha is not None

    release_prefix = _validate_manifest_rel_path("release", primary_manifest["prefix"])
    release_dir = _resolve_no_symlink_under(root, release_prefix, boundary=root, label="release")
    manifest_key: str | None = f"{clean_prefix}/publication.v1.json" if has_v1 else None
    manifest_v2_key = f"{clean_prefix}/publication.v2.json" if v2_manifest is not None else None
    reserved_manifest_keys = {k for k in (manifest_key, manifest_v2_key) if k is not None}

    planned_immutable: list[tuple[str, str, Path, int, str, str]] = []
    planned_by_key: dict[str, tuple[str, str, Path, int, str, str]] = {}
    planned_mutable: list[tuple[str, str, Path, int, str, str]] = []
    planned_mutable_by_key: dict[str, tuple[str, str, Path, int, str, str]] = {}
    url_entries: list[tuple[str, Mapping[str, Any]]] = []

    def _plan_immutable(
        name: str, key: str, local_path: Path, size: int, digest: str, content_type: str
    ) -> bool:
        if key in reserved_manifest_keys:
            raise ValueError(f"Artifact R2 key {key!r} collides with manifest pointer key")
        if key in planned_mutable_by_key:
            raise ValueError(f"Conflicting mutable/immutable plan for R2 key {key!r}")
        existing = planned_by_key.get(key)
        if existing is not None:
            ex_name, _ex_key, ex_path, ex_size, ex_digest, ex_ct = existing
            if (
                ex_path.resolve() != local_path.resolve()
                or ex_size != size
                or ex_digest != digest
                or ex_ct != content_type
            ):
                raise ValueError(
                    f"Conflicting manifest entries for R2 key {key!r}: "
                    f"existing ({ex_name}: {ex_size}B, {ex_digest[:12]}, {ex_ct}) != "
                    f"new ({name}: {size}B, {digest[:12]}, {content_type})"
                )
            return False
        item = (name, key, local_path, size, digest, content_type)
        planned_by_key[key] = item
        planned_immutable.append(item)
        return True

    def _plan_mutable(
        name: str, key: str, local_path: Path, size: int, digest: str, content_type: str
    ) -> bool:
        if key in reserved_manifest_keys:
            raise ValueError(f"Artifact R2 key {key!r} collides with manifest pointer key")
        if key in planned_by_key:
            raise ValueError(f"Conflicting mutable/immutable plan for R2 key {key!r}")
        existing = planned_mutable_by_key.get(key)
        if existing is not None:
            ex_name, _ex_key, ex_path, ex_size, ex_digest, ex_ct = existing
            if (
                ex_path.resolve() != local_path.resolve()
                or ex_size != size
                or ex_digest != digest
                or ex_ct != content_type
            ):
                raise ValueError(
                    f"Conflicting manifest entries for R2 key {key!r}: "
                    f"existing ({ex_name}: {ex_size}B, {ex_digest[:12]}, {ex_ct}) != "
                    f"new ({name}: {size}B, {digest[:12]}, {content_type})"
                )
            return False
        item = (name, key, local_path, size, digest, content_type)
        planned_mutable_by_key[key] = item
        planned_mutable.append(item)
        return True

    planned_parquet_keys: list[str] = []
    planned_dataset_manifest_key: str | None = None
    planned_coverage_ledger_key: str | None = None
    if manifest is not None:
        for name in sorted(manifest["tables"]):
            entry = manifest["tables"][name]
            clean_rel_path = _validate_manifest_rel_path(name, entry.get("path"))
            url_entries.append((clean_rel_path, entry))
            key = f"{clean_prefix}/{clean_rel_path}"
            planned_parquet_keys.append(key)
            _plan_immutable(
                name,
                key,
                root / clean_rel_path,
                int(entry["bytes"]),
                str(entry["sha256"]),
                "application/vnd.apache.parquet",
            )

        search_entry = manifest.get("searchEntities")
        if isinstance(search_entry, Mapping):
            se_rel_path = _validate_manifest_rel_path("searchEntities", search_entry.get("path"))
            url_entries.append((se_rel_path, search_entry))
            se_key = f"{clean_prefix}/{se_rel_path}"
            planned_parquet_keys.append(se_key)
            _plan_immutable(
                "search_entities",
                se_key,
                root / se_rel_path,
                int(search_entry["bytes"]),
                str(search_entry["sha256"]),
                "application/vnd.apache.parquet",
            )
            dm_entry = search_entry.get("datasetManifest")
            if isinstance(dm_entry, Mapping):
                dm_rel_path = _validate_manifest_rel_path("searchEntities.datasetManifest", dm_entry.get("path"))
                url_entries.append((dm_rel_path, dm_entry))
                dm_local_path = root / dm_rel_path
                _validate_search_dataset_manifest_doc(
                    json.loads(dm_local_path.read_text(encoding="utf-8")),
                    require_remote_input=True,
                )
                planned_dataset_manifest_key = f"{clean_prefix}/{dm_rel_path}"
                _plan_immutable(
                    "search_entities_dataset_manifest",
                    planned_dataset_manifest_key,
                    dm_local_path,
                    int(dm_entry["bytes"]),
                    str(dm_entry["sha256"]),
                    "application/json",
                )

        coverage_entry = manifest.get("coverageLedger")
        if isinstance(coverage_entry, Mapping):
            cl_rel_path = _validate_manifest_rel_path("coverageLedger", coverage_entry.get("path"))
            url_entries.append((cl_rel_path, coverage_entry))
            planned_coverage_ledger_key = f"{clean_prefix}/{cl_rel_path}"
            _plan_immutable(
                "coverage_ledger",
                planned_coverage_ledger_key,
                root / cl_rel_path,
                int(coverage_entry["bytes"]),
                str(coverage_entry["sha256"]),
                "application/json",
            )

    planned_v2_keys: list[str] = []
    planned_site_shards: list[tuple[str, Path, int, str, Mapping[str, str]]] = []
    planned_site_shards_manifest: tuple[str, Path, int, str, Mapping[str, str]] | None = None
    planned_site_shards_prefix: str | None = None
    planned_site_shards_url_checks: list[tuple[str, str]] = []
    if v2_manifest is not None:
        def _plan_v2_entry(
            label: str,
            entry: Mapping[str, Any],
            content_type: str,
            *,
            allow_mutable: bool = False,
            allow_root_scope: bool = False,
        ) -> None:
            rel_path = _validate_manifest_rel_path(label, entry.get("path"))
            is_release_scoped = rel_path.startswith(f"{release_prefix}/")
            boundary = release_dir if (is_release_scoped or not allow_root_scope) else root
            local_path = _resolve_no_symlink_under(root, rel_path, boundary=boundary, label=label)
            entry_bytes = _require_non_bool_int(entry.get("bytes"), f"{label}.bytes", min_val=1)
            entry_sha = entry.get("sha256")
            if not isinstance(entry_sha, str) or not _HEX64_RE.fullmatch(entry_sha):
                raise ValueError(f"{label}.sha256 missing or invalid")
            url_entries.append((rel_path, entry))
            key = f"{clean_prefix}/{rel_path}"
            if allow_mutable and not is_release_scoped:
                added = _plan_mutable(
                    label, key, local_path, entry_bytes, entry_sha, content_type
                )
            else:
                added = _plan_immutable(
                    label, key, local_path, entry_bytes, entry_sha, content_type
                )
            if added:
                planned_v2_keys.append(key)

        # 1. Every v2 tables[name]["parts"][*] Parquet shard
        for tname in sorted(v2_manifest["tables"]):
            tentry = v2_manifest["tables"][tname]
            t_parts = tentry["parts"]
            if any(k in tentry for k in ("path", "url", "sha256")):
                if len(t_parts) != 1:
                    raise ValueError(
                        f"v2.tables.{tname} must not declare top-level path/url/sha256 when parts[] has {len(t_parts)} items"
                    )
                if ("path" in tentry) != ("url" in tentry):
                    raise ValueError(
                        f"v2.tables.{tname} top-level path and url must both be present when either is declared"
                    )
                if "path" in tentry:
                    t_rel = _validate_manifest_rel_path(f"v2.tables.{tname}", tentry.get("path"))
                    url_entries.append((t_rel, tentry))
            for idx, part in enumerate(t_parts):
                _plan_v2_entry(
                    f"v2_table_{tname}_part_{idx}",
                    part,
                    "application/vnd.apache.parquet",
                )

        # 2. v2 searchEntities (+ datasetManifest) + coverageLedger (deduplicated against v1)
        v2_se = v2_manifest.get("searchEntities")
        if isinstance(v2_se, Mapping):
            se_parts = v2_se["parts"]
            if any(k in v2_se for k in ("path", "url", "sha256")):
                if len(se_parts) != 1:
                    raise ValueError(
                        f"v2.searchEntities must not declare top-level path/url/sha256 when parts[] has {len(se_parts)} items"
                    )
                if ("path" in v2_se) != ("url" in v2_se):
                    raise ValueError(
                        "v2.searchEntities top-level path and url must both be present when either is declared"
                    )
                if "path" in v2_se:
                    se_top_rel = _validate_manifest_rel_path("v2.searchEntities", v2_se.get("path"))
                    url_entries.append((se_top_rel, v2_se))
            for idx, part in enumerate(se_parts):
                _plan_v2_entry(
                    f"v2_search_entities_part_{idx}",
                    part,
                    "application/vnd.apache.parquet",
                )
            v2_dm = v2_se.get("datasetManifest")
            if isinstance(v2_dm, Mapping):
                v2_dm_rel = _validate_manifest_rel_path("v2.searchEntities.datasetManifest", v2_dm.get("path"))
                v2_dm_local = _resolve_no_symlink_under(
                    root,
                    v2_dm_rel,
                    boundary=release_dir,
                    label="v2.searchEntities.datasetManifest",
                )
                _validate_search_dataset_manifest_doc(
                    json.loads(v2_dm_local.read_text(encoding="utf-8")),
                    require_remote_input=True,
                )
                if planned_dataset_manifest_key is None:
                    planned_dataset_manifest_key = f"{clean_prefix}/{v2_dm_rel}"
                _plan_v2_entry("v2_search_entities_dataset_manifest", v2_dm, "application/json")

        v2_cl = v2_manifest.get("coverageLedger")
        if isinstance(v2_cl, Mapping):
            v2_cl_rel = _validate_manifest_rel_path("v2.coverageLedger", v2_cl.get("path"))
            if planned_coverage_ledger_key is None:
                planned_coverage_ledger_key = f"{clean_prefix}/{v2_cl_rel}"
            _plan_v2_entry("v2_coverage_ledger", v2_cl, "application/json")

        # 3. graphArtifacts.{topology, nodes, active.{topology, nodes}, familyShards[*]}
        v2_ga = v2_manifest.get("graphArtifacts")
        if isinstance(v2_ga, Mapping):
            for gkey in ("topology", "nodes"):
                gitem = v2_ga.get(gkey)
                if isinstance(gitem, Mapping):
                    _plan_v2_entry(
                        f"v2_graph_{gkey}",
                        gitem,
                        "application/vnd.apache.parquet",
                    )
            v2_act = v2_ga.get("active")
            if isinstance(v2_act, Mapping):
                for akey in ("topology", "nodes"):
                    aitem = v2_act.get(akey)
                    if isinstance(aitem, Mapping):
                        _plan_v2_entry(
                            f"v2_graph_active_{akey}",
                            aitem,
                            "application/vnd.apache.parquet",
                        )
            v2_fs = v2_ga.get("familyShards")
            if isinstance(v2_fs, Mapping):
                for fam_key in sorted(v2_fs):
                    _plan_v2_entry(
                        f"v2_graph_family_{fam_key}",
                        v2_fs[fam_key],
                        "application/vnd.apache.parquet",
                    )

        # 4. derivedTables[*] (e.g. derived_ultimate_controllers.parquet)
        v2_dt = v2_manifest.get("derivedTables")
        if isinstance(v2_dt, Mapping):
            for dkey in sorted(k for k in v2_dt if k != "audience"):
                ditem = v2_dt[dkey]
                if isinstance(ditem, Mapping):
                    _plan_v2_entry(
                        f"v2_derived_{dkey}",
                        ditem,
                        "application/vnd.apache.parquet",
                    )

        # 5. powerDiff.{latest, history[*], index}
        # Release-scoped releases/<slug>/power_diff/index.json is immutable;
        # top-level power_diff/index.json is mutable (no-store + CAS update).
        v2_pd = v2_manifest.get("powerDiff")
        if isinstance(v2_pd, Mapping):
            if "latest" in v2_pd:
                _plan_v2_entry(
                    "v2_power_diff_latest",
                    v2_pd["latest"],
                    "application/json",
                    allow_root_scope=True,
                )
            if "history" in v2_pd:
                raw_hist = v2_pd["history"]
                if isinstance(raw_hist, list):
                    for idx, hitem in enumerate(raw_hist):
                        _plan_v2_entry(
                            f"v2_power_diff_history_{idx}",
                            hitem,
                            "application/json",
                            allow_root_scope=True,
                        )
                elif isinstance(raw_hist, Mapping):
                    for hkey in sorted(raw_hist):
                        _plan_v2_entry(
                            f"v2_power_diff_history_{hkey}",
                            raw_hist[hkey],
                            "application/json",
                            allow_root_scope=True,
                        )
            if "index" in v2_pd:
                _plan_v2_entry(
                    "v2_power_diff_index",
                    v2_pd["index"],
                    "application/json",
                    allow_mutable=True,
                    allow_root_scope=True,
                )

        # 6. siteShards (releases/<slug>/site-shards/**/*.{json.gz} + manifest.json)
        # Uploaded in the immutable release phase strictly BEFORE publication.v2.json!
        v2_ss = v2_manifest.get("siteShards")
        if isinstance(v2_ss, Mapping):
            ss_prefix = _validate_manifest_rel_path("v2.siteShards.prefix", v2_ss.get("prefix"))
            if not ss_prefix.startswith(f"{release_prefix}/"):
                raise ValueError(
                    f"v2.siteShards.prefix {ss_prefix!r} must stay under release prefix {release_prefix!r}"
                )
            ss_dir = _resolve_no_symlink_under(
                root, ss_prefix, boundary=release_dir, label="v2.siteShards.prefix"
            )
            ss_conn_pref = _validate_manifest_rel_path(
                "v2.siteShards.connectionsPrefix", v2_ss.get("connectionsPrefix")
            )
            ss_names_pref = _validate_manifest_rel_path(
                "v2.siteShards.namesPrefix", v2_ss.get("namesPrefix")
            )
            ss_examples_rel = _validate_manifest_rel_path(
                "v2.siteShards.examplesPath",
                v2_ss.get("examplesPath", f"{_site_shards.EXAMPLE_NAMES_FILE}.json.gz"),
            )
            if "baseUrl" in v2_ss:
                planned_site_shards_url_checks.append((ss_prefix, str(v2_ss["baseUrl"])))
            if "connectionsUrl" in v2_ss:
                planned_site_shards_url_checks.append(
                    (f"{ss_prefix}/{ss_conn_pref}", str(v2_ss["connectionsUrl"]))
                )
            if "namesUrl" in v2_ss:
                planned_site_shards_url_checks.append(
                    (f"{ss_prefix}/{ss_names_pref}", str(v2_ss["namesUrl"]))
                )
            if "examplesUrl" in v2_ss:
                planned_site_shards_url_checks.append(
                    (f"{ss_prefix}/{ss_examples_rel}", str(v2_ss["examplesUrl"]))
                )

            ss_manifest_pin = v2_ss["manifest"]
            ss_manifest_rel = _validate_manifest_rel_path(
                "v2.siteShards.manifest.path", ss_manifest_pin.get("path")
            )
            if "url" in ss_manifest_pin:
                planned_site_shards_url_checks.append(
                    (f"{ss_prefix}/{ss_manifest_rel}", str(ss_manifest_pin["url"]))
                )
            ss_manifest_path = _resolve_no_symlink_under(
                ss_dir, ss_manifest_rel, boundary=ss_dir, label="v2.siteShards.manifest"
            )
            ss_manifest_doc = json.loads(ss_manifest_path.read_bytes().decode("utf-8"))
            ss_shards_map = ss_manifest_doc["shards"]

            disk_ss_files: dict[str, Path] = {}
            for dirpath, dirnames, filenames in os.walk(ss_dir, followlinks=False):
                cur_dir = Path(dirpath)
                for dname in dirnames:
                    if (cur_dir / dname).is_symlink():
                        raise ValueError(f"Refusing symlink directory under site-shards: {cur_dir / dname}")
                for fname in filenames:
                    fp = cur_dir / fname
                    if fp.is_symlink() or not fp.is_file():
                        raise ValueError(f"Refusing symlink or non-file under site-shards: {fp}")
                    disk_ss_files[fp.relative_to(ss_dir).as_posix()] = fp

            expected_ss_files = set(ss_shards_map) | {ss_manifest_rel}
            if set(disk_ss_files) != expected_ss_files:
                missing_ss = sorted(expected_ss_files - set(disk_ss_files))[:5]
                extra_ss = sorted(set(disk_ss_files) - expected_ss_files)[:5]
                raise ValueError(
                    f"site-shards directory inventory disagrees with manifest.json "
                    f"(missing={missing_ss}, extra={extra_ss})"
                )

            planned_site_shards_prefix = f"{clean_prefix}/{ss_prefix}/"
            seen_ss_keys: set[str] = set()
            for shard_rel in sorted(ss_shards_map):
                shard_meta = ss_shards_map[shard_rel]
                shard_key = f"{clean_prefix}/{ss_prefix}/{shard_rel}"
                if (
                    shard_key in reserved_manifest_keys
                    or shard_key in planned_by_key
                    or shard_key in planned_mutable_by_key
                    or shard_key in seen_ss_keys
                ):
                    raise ValueError(f"Site-shard R2 key collision: {shard_key!r}")
                seen_ss_keys.add(shard_key)
                planned_site_shards.append(
                    (
                        shard_key,
                        disk_ss_files[shard_rel],
                        int(shard_meta["bytes"]),
                        str(shard_meta["sha256"]),
                        _site_shards.SITE_SHARDS_R2_UPLOAD_HEADERS,
                    )
                )
                planned_v2_keys.append(shard_key)

            ss_manifest_key = f"{clean_prefix}/{ss_prefix}/{ss_manifest_rel}"
            if (
                ss_manifest_key in reserved_manifest_keys
                or ss_manifest_key in planned_by_key
                or ss_manifest_key in planned_mutable_by_key
                or ss_manifest_key in seen_ss_keys
            ):
                raise ValueError(f"Site-shard manifest R2 key collision: {ss_manifest_key!r}")
            planned_site_shards_manifest = (
                ss_manifest_key,
                ss_manifest_path,
                int(ss_manifest_pin["bytes"]),
                str(ss_manifest_pin["sha256"]),
                _site_shards.SITE_SHARDS_MANIFEST_R2_UPLOAD_HEADERS,
            )
            planned_v2_keys.append(ss_manifest_key)

    # DDK resolves public URLs directly to keys under spicyentities/releases/.
    # A nested upload can pass every HEAD check and still point at an older release.
    base = primary_manifest["baseUrl"]
    origin = urllib.parse.urlsplit(base)
    if (clean_prefix != DEFAULT_R2_PREFIX or origin.path != f"/{clean_prefix}"
            or origin.scheme != "https" or not origin.hostname or origin.username is not None
            or origin.query or origin.fragment):
        raise ValueError("The public URL and R2 target must use the same HTTPS /spicyentities root")
    if v2_manifest is not None and v2_manifest.get("baseUrl") != base:
        raise ValueError("The public URL and R2 target must use the same HTTPS /spicyentities root")
    for rel_path, entry in url_entries:
        if entry.get("url") != f"{base}/{rel_path}":
            raise ValueError(f"The public URL for {rel_path} does not match its R2 key")
    for rel_path, actual_url in planned_site_shards_url_checks:
        if actual_url != f"{base}/{rel_path}":
            raise ValueError(f"The public URL for {rel_path} does not match its R2 key")

    planned_site_shards_summary: dict[str, Any] | None = (
        {
            "prefix": planned_site_shards_prefix.rstrip("/"),
            "manifestKey": planned_site_shards_manifest[0],
            "plannedFiles": len(planned_site_shards) + 1,
        }
        if planned_site_shards_manifest is not None and planned_site_shards_prefix is not None
        else None
    )
    v2_dry_fields: dict[str, Any] = (
        {
            "plannedV2Keys": planned_v2_keys,
            "plannedManifestV2Key": manifest_v2_key,
            **(
                {"plannedSiteShards": planned_site_shards_summary}
                if planned_site_shards_summary is not None
                else {}
            ),
        }
        if v2_manifest is not None
        else {}
    )

    if dry_run and not include_resolver_pack:
        return {
            "dryRun": True,
            "bucket": bucket,
            "prefix": clean_prefix,
            "releaseId": primary_manifest["releaseId"],
            "lockSha256": primary_manifest["lockSha256"],
            "plannedParquetKeys": planned_parquet_keys,
            "plannedDatasetManifestKey": planned_dataset_manifest_key,
            "plannedCoverageLedgerKey": planned_coverage_ledger_key,
            "plannedManifestKey": manifest_key,
            **v2_dry_fields,
            "resolver": None,
            "uploaded": [],
            "skipped": [],
        }

    # A seal binds the exact publication bytes. Keep its key in the receipt
    # and object metadata so the publication never has to include its own hash.
    # When `resolver_pack_dir` is supplied, persist/reuse the verified sealed pack outside
    # TemporaryDirectory keyed by (publicationSha256, formatVersion) so dry-runs and retries
    # perform 0 SQLite rebuilds.
    def _run_publish(
        ephemeral_parent: Path | None,
    ) -> tuple[
        dict[str, Any] | None,
        dict[str, Any] | None,
        list[str],
        list[str],
        dict[str, Any] | None,
        Any,
        Any,
        Any,
        Any,
        Any,
        Any,
    ]:
        pack: dict[str, Any] | None = None
        if include_resolver_pack:
            pack, lookup, zst_sidecar, resolver_digests = _acquire_or_build_resolver_pack(
                root,
                manifest=primary_manifest,
                manifest_sha=primary_sha,
                publication_v2_sha256=v2_manifest_sha,
                emit_resolver_zst=emit_resolver_zst,
                resolver_pack_dir=resolver_pack_dir,
                ephemeral_parent=ephemeral_parent,
            )
            verified_digests.update(resolver_digests)
            pack["prefix"] = f"{clean_prefix}/{release_prefix}/resolver/{pack['sealSha256']}"
            pack.pop("zstPath", None)
            for filename, content_type, checksum in (
                (DATABASE, "application/vnd.sqlite3", pack["sha256"]),
                (SEAL, "application/json", pack["sealSha256"]),
            ):
                path = lookup / filename
                _plan_immutable(
                    filename, f"{pack['prefix']}/{filename}", path, path.stat().st_size, checksum, content_type
                )
            if emit_resolver_zst and zst_sidecar is not None:
                zst_name = f"{DATABASE}.zst"
                zst_key = f"{pack['prefix']}/{zst_name}"
                pack["zstKey"] = zst_key
                _plan_immutable(
                    zst_name,
                    zst_key,
                    zst_sidecar,
                    zst_sidecar.stat().st_size,
                    pack["zstSha256"],
                    "application/zstd",
                )

        if dry_run:
            return (
                {
                    "dryRun": True,
                    "bucket": bucket,
                    "prefix": clean_prefix,
                    "releaseId": primary_manifest["releaseId"],
                    "lockSha256": primary_manifest["lockSha256"],
                    "plannedParquetKeys": planned_parquet_keys,
                    "plannedDatasetManifestKey": planned_dataset_manifest_key,
                    "plannedCoverageLedgerKey": planned_coverage_ledger_key,
                    "plannedManifestKey": manifest_key,
                    **v2_dry_fields,
                    "resolver": pack,
                    "uploaded": [],
                    "skipped": [],
                },
                pack,
                [],
                [],
                None,
                None,
                {},
                True,
                None,
                {},
                True,
            )

        # 1. Read pre-cutover origin HEAD ETags for publication.v1.json (when present) and
        # publication.v2.json (when present), plus any mutable objects, BEFORE uploading any
        # objects so concurrent publishes during upload or cutover cannot be silently overwritten.
        pre_head_l: dict[str, Any] | None = None
        cas_kwargs_l: dict[str, str] = {}
        pre_matched_l = True
        if has_v1:
            assert manifest_key is not None
            pre_head_l = _head_object_or_none(client, bucket, manifest_key)
            cas_kwargs_l, pre_matched_l = _plan_manifest_cas(
                pre_head_l,
                manifest_key=manifest_key,
                expected_etag=expected_manifest_etag,
            )

        pre_head_v2_l: dict[str, Any] | None = None
        cas_kwargs_v2_l: dict[str, str] = {}
        pre_matched_v2_l = True
        if v2_manifest is not None:
            assert manifest_v2_key is not None
            pre_head_v2_l = _head_object_or_none(client, bucket, manifest_v2_key)
            cas_kwargs_v2_l, pre_matched_v2_l = _plan_manifest_cas(
                pre_head_v2_l,
                manifest_key=manifest_v2_key,
                expected_etag=expected_manifest_v2_etag,
            )

        pre_mutable_plans: dict[str, tuple[Mapping[str, Any] | None, Mapping[str, str], bool]] = {}
        for _mname, mkey, _mpath, _msize, _mdig, _mct in planned_mutable:
            m_pre_head = _head_object_or_none(client, bucket, mkey)
            m_cas, m_matched = _plan_manifest_cas(m_pre_head, manifest_key=mkey, expected_etag=None)
            pre_mutable_plans[mkey] = (m_pre_head, m_cas, m_matched)

        # Fail closed BEFORE uploading any immutable/mutable objects or flipping any pointer
        # whenever an explicit pre-cutover CAS expectation already disagrees with live origin.
        if has_v1 and not pre_matched_l:
            assert manifest_key is not None
            pre_etag_v1 = str(pre_head_l.get("ETag") or "").strip('"') if pre_head_l is not None else ""
            raise _precondition_failed_error(
                manifest_key,
                expected_etag=expected_manifest_etag,
                actual_etag=pre_etag_v1,
            )
        if v2_manifest is not None and not pre_matched_v2_l:
            assert manifest_v2_key is not None
            pre_etag_v2 = str(pre_head_v2_l.get("ETag") or "").strip('"') if pre_head_v2_l is not None else ""
            raise _precondition_failed_error(
                manifest_v2_key,
                expected_etag=expected_manifest_v2_etag,
                actual_etag=pre_etag_v2,
            )

        # 2. Upload and verify ALL immutable v1 + v2 + resolver + site-shards objects first
        # (then any mutable v2 objects), strictly BEFORE flipping publication.v1.json / publication.v2.json.
        uploaded_l, skipped_l = _upload_immutable_objects(
            client,
            bucket,
            str(primary_manifest["releaseId"]),
            planned_immutable,
            verified_digests=verified_digests,
        )
        site_shards_res_l: dict[str, Any] | None = None
        if planned_site_shards_manifest is not None:
            assert planned_site_shards_prefix is not None
            ss_existing_index = _list_existing_objects_under_prefix(
                client, bucket, planned_site_shards_prefix
            )
            ss_up, ss_skip = _upload_site_shards_objects(
                client,
                bucket,
                str(primary_manifest["releaseId"]),
                planned_site_shards,
                existing_index=ss_existing_index,
                require_post_head=False,
            )
            ss_m_up, ss_m_skip = _upload_site_shards_objects(
                client,
                bucket,
                str(primary_manifest["releaseId"]),
                [planned_site_shards_manifest],
                existing_index=ss_existing_index,
                max_workers=1,
                require_post_head=True,
            )
            uploaded_l.extend(ss_up)
            uploaded_l.extend(ss_m_up)
            skipped_l.extend(ss_skip)
            skipped_l.extend(ss_m_skip)
            site_shards_res_l = {
                "prefix": planned_site_shards_prefix.rstrip("/"),
                "manifestKey": planned_site_shards_manifest[0],
                "totalFiles": len(planned_site_shards) + 1,
                "uploadedCount": len(ss_up) + len(ss_m_up),
                "skippedCount": len(ss_skip) + len(ss_m_skip),
            }
        if planned_mutable:
            m_uploaded, m_skipped = _upload_mutable_objects(
                client,
                bucket,
                str(primary_manifest["releaseId"]),
                planned_mutable,
                pre_plans=pre_mutable_plans,
                verified_digests=verified_digests,
            )
            uploaded_l.extend(m_uploaded)
            skipped_l.extend(m_skipped)

        return (
            None,
            pack,
            uploaded_l,
            skipped_l,
            site_shards_res_l,
            pre_head_l,
            cas_kwargs_l,
            pre_matched_l,
            pre_head_v2_l,
            cas_kwargs_v2_l,
            pre_matched_v2_l,
        )

    if not include_resolver_pack or resolver_pack_dir is not None:
        (
            dry_res,
            pack,
            uploaded,
            skipped,
            site_shards_res,
            pre_head,
            cas_kwargs,
            pre_matched_expected,
            pre_head_v2,
            cas_kwargs_v2,
            pre_matched_expected_v2,
        ) = _run_publish(None)
    else:
        with tempfile.TemporaryDirectory(prefix="spicyentities-lookup-") as tmp:
            (
                dry_res,
                pack,
                uploaded,
                skipped,
                site_shards_res,
                pre_head,
                cas_kwargs,
                pre_matched_expected,
                pre_head_v2,
                cas_kwargs_v2,
                pre_matched_expected_v2,
            ) = _run_publish(Path(tmp))

    if dry_res is not None:
        return dry_res

    receipt: dict[str, Any] = {
        "dryRun": False,
        "selectionVerified": False,
        "bucket": bucket,
        "prefix": clean_prefix,
        "releaseId": primary_manifest["releaseId"],
        "lockSha256": primary_manifest["lockSha256"],
        "manifestKey": manifest_key,
        **(
            {
                "manifestV2Key": manifest_v2_key,
                "selectionV2Verified": False,
            }
            if v2_manifest is not None
            else {}
        ),
        **({"siteShards": site_shards_res} if site_shards_res is not None else {}),
        "resolver": pack,
        "uploaded": uploaded,
        "skipped": skipped,
    }

    # 3. Flip publication.v1.json with CAS + readback verification when present.
    if has_v1:
        assert manifest is not None and manifest_key is not None and manifest_bytes is not None and manifest_sha is not None
        metadata = {
            "sha256": manifest_sha,
            "release-id": str(manifest["releaseId"]),
            "lock-sha256": str(manifest["lockSha256"]),
            **({"resolver-seal-sha256": pack["sealSha256"]} if pack is not None else {}),
        }
        target_etag = hashlib.md5(manifest_bytes, usedforsecurity=False).hexdigest()
        reconciled_v1, reconciled_head = _commit_manifest_pointer(
            client,
            bucket,
            manifest_key=manifest_key,
            manifest_bytes=manifest_bytes,
            metadata=metadata,
            pre_head=pre_head,
            cas_kwargs=cas_kwargs,
            pre_matched_expected=pre_matched_expected,
        )

        uploaded.append(manifest_key)
        if reconciled_v1:
            head: dict[str, Any] | None = reconciled_head
            receipt["reconciledAfterPutError"] = True
        else:
            try:
                head = _head_object_or_none(client, bucket, manifest_key)
            except Exception as exc:
                raise PublicationReadbackError(receipt) from exc
        if not _head_matches_manifest_object(
            head,
            expected_size=len(manifest_bytes),
            expected_etag=target_etag,
            expected_metadata=metadata,
        ):
            raise PublicationReadbackError(receipt)
        receipt["selectionVerified"] = True

    # 4. Flip publication.v2.json with CAS + readback verification when present.
    if v2_manifest is not None:
        assert manifest_v2_key is not None and v2_manifest_bytes is not None and v2_manifest_sha is not None
        metadata_v2 = {
            "sha256": v2_manifest_sha,
            "release-id": str(v2_manifest["releaseId"]),
            "lock-sha256": str(v2_manifest["lockSha256"]),
            **({"resolver-seal-sha256": pack["sealSha256"]} if pack is not None else {}),
            **({"publication-v1-sha256": manifest_sha} if manifest_sha is not None else {}),
        }
        target_etag_v2 = hashlib.md5(v2_manifest_bytes, usedforsecurity=False).hexdigest()
        if has_v1:
            try:
                reconciled_v2, reconciled_head_v2 = _commit_manifest_pointer(
                    client,
                    bucket,
                    manifest_key=manifest_v2_key,
                    manifest_bytes=v2_manifest_bytes,
                    metadata=metadata_v2,
                    pre_head=pre_head_v2,
                    cas_kwargs=cas_kwargs_v2,
                    pre_matched_expected=pre_matched_expected_v2,
                )
            except Exception as exc:
                raise PublicationReadbackError(receipt, manifest_key=manifest_v2_key) from exc
        else:
            reconciled_v2, reconciled_head_v2 = _commit_manifest_pointer(
                client,
                bucket,
                manifest_key=manifest_v2_key,
                manifest_bytes=v2_manifest_bytes,
                metadata=metadata_v2,
                pre_head=pre_head_v2,
                cas_kwargs=cas_kwargs_v2,
                pre_matched_expected=pre_matched_expected_v2,
            )
        uploaded.append(manifest_v2_key)
        if reconciled_v2:
            head_v2: dict[str, Any] | None = reconciled_head_v2
            receipt["reconciledV2AfterPutError"] = True
        else:
            try:
                head_v2 = _head_object_or_none(client, bucket, manifest_v2_key)
            except Exception as exc:
                raise PublicationReadbackError(receipt, manifest_key=manifest_v2_key) from exc
        if not _head_matches_manifest_object(
            head_v2,
            expected_size=len(v2_manifest_bytes),
            expected_etag=target_etag_v2,
            expected_metadata=metadata_v2,
        ):
            raise PublicationReadbackError(receipt, manifest_key=manifest_v2_key)
        receipt["selectionV2Verified"] = True
        if not has_v1:
            receipt["selectionVerified"] = True

    return receipt


def publish_catalog(
    catalog_dir: Path,
    *,
    data_dir: Path | None = None,
    staging_dir: Path | None = None,
    client: Any | None = None,
    bucket: str,
    prefix: str = DEFAULT_R2_PREFIX,
    base_url: str = DEFAULT_BASE_URL,
    expected_lock_sha256: str | None = None,
    search_input_uri: str | None = None,
    dry_run: bool = False,
    include_resolver_pack: bool = True,
    emit_resolver_zst: bool = False,
    resolver_pack_dir: Path | None = None,
    emit_v2: bool = True,
    emit_legacy_v1: bool = False,
    shard_max_bytes: int | None = _SHARD_MAX_BYTES_DEFAULT,
    emit_graph_artifacts: bool = False,
    emit_derived_tables: bool = False,
    emit_site_shards: bool = False,
    power_diff_prev_dir: Path | None = None,
    expected_manifest_etag: str | None = None,
    expected_manifest_v2_etag: str | None = None,
) -> dict[str, Any]:
    """End-to-end export + fail-closed audit + atomic R2 publish under `spicyentities/`.

    When `search_input_uri` is omitted and `bucket` is non-empty, `search_entities/dataset.json`
    defaults to `r2://<bucket>/<prefix>/releases/<slug>/search_entities/part-<sha12>.parquet`
    (direct R2 reads via Wave 2A persistent secrets, avoiding public HTTPS WAF).
    """
    if not isinstance(emit_resolver_zst, bool):
        raise ValueError(f"emit_resolver_zst must be a bool, got {emit_resolver_zst!r}")
    if not isinstance(emit_v2, bool):
        raise ValueError(f"emit_v2 must be a bool, got {emit_v2!r}")
    if not isinstance(emit_legacy_v1, bool):
        raise ValueError(f"emit_legacy_v1 must be a bool, got {emit_legacy_v1!r}")
    if not isinstance(emit_site_shards, bool):
        raise ValueError(f"emit_site_shards must be a bool, got {emit_site_shards!r}")
    if emit_site_shards and (not emit_v2 or not emit_graph_artifacts):
        raise ValueError(
            "emit_site_shards=True requires both emit_v2=True and emit_graph_artifacts=True"
        )
    if shard_max_bytes is not _SHARD_MAX_BYTES_DEFAULT and shard_max_bytes is not None and (
        isinstance(shard_max_bytes, bool)
        or not isinstance(shard_max_bytes, int)
        or shard_max_bytes < 1
    ):
        raise ValueError(
            f"shard_max_bytes must be a positive integer >= 1 or None, got {shard_max_bytes!r}"
        )
    if emit_legacy_v1 and not include_resolver_pack and not dry_run:
        raise ValueError("include_resolver_pack=False is only supported when dry_run=True")
    if not emit_legacy_v1 and include_resolver_pack:
        from . import resolver_pack

        if not bool(getattr(resolver_pack, "SUPPORTS_V2_ONLY_EXPORT", False)):
            raise ValueError(
                "emit_legacy_v1=False (standalone v2 export) requires include_resolver_pack=False "
                "until resolver_pack supports v2-only exports"
            )
    clean_prefix = validate_r2_prefix(prefix)
    eff_r2_bucket = bucket.strip() if isinstance(bucket, str) and bucket.strip() else None

    def _run_stage(stage: Path) -> dict[str, Any]:
        export_public_release(
            catalog_dir,
            stage,
            data_dir=data_dir,
            base_url=base_url,
            expected_lock_sha256=expected_lock_sha256,
            search_input_uri=search_input_uri,
            r2_bucket=eff_r2_bucket,
            r2_prefix=clean_prefix,
            emit_v2=emit_v2,
            emit_legacy_v1=emit_legacy_v1,
            shard_max_bytes=shard_max_bytes,
            emit_graph_artifacts=emit_graph_artifacts,
            emit_derived_tables=emit_derived_tables,
            emit_site_shards=emit_site_shards,
            power_diff_prev_dir=power_diff_prev_dir,
        )
        return publish_export_to_r2(
            stage,
            client=client,
            bucket=bucket,
            prefix=clean_prefix,
            dry_run=dry_run,
            expected_manifest_etag=expected_manifest_etag,
            expected_manifest_v2_etag=expected_manifest_v2_etag,
            include_resolver_pack=include_resolver_pack,
            emit_resolver_zst=emit_resolver_zst,
            resolver_pack_dir=resolver_pack_dir,
        )

    if staging_dir is not None:
        return _run_stage(staging_dir)

    with tempfile.TemporaryDirectory(prefix="spicyentities-public-") as tmp:
        return _run_stage(Path(tmp))


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint: `python -m spicyentities.publish_public export|audit|verify|publish|publish-export`."""
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.publish_public",
        description="Export, audit, verify, and publish publishable-only SpicyEntities Parquet releases.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    exp = sub.add_parser("export", help="Export publishable-only sharded Parquet tables and publication.v2.json (opt-in --emit-legacy-v1)")
    exp.add_argument("--catalog-dir", type=Path, required=True, help="Compiled catalog directory (holding catalog.lock.json)")
    exp.add_argument("--data-dir", type=Path, help="Optional companion data directory (holding tables/)")
    exp.add_argument("--output-dir", type=Path, required=True, help="Destination export directory")
    exp.add_argument("--base-url", default=os.environ.get("SPICYENTITIES_PUBLIC_URL") or DEFAULT_BASE_URL)
    exp.add_argument("--expected-lock-sha256", help="Optional expected catalog.lock.json SHA-256 pin")
    exp.add_argument("--search-input-uri", help="Optional explicit input.parquet URI for search_entities/dataset.json")
    exp.add_argument(
        "--emit-v2",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Emit multi-part publication.v2.json (default True; pass --no-emit-v2 with --emit-legacy-v1 for v1-only)",
    )
    exp.add_argument(
        "--emit-legacy-v1",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Opt in to legacy publication.v1.json and unsharded monolith Parquets (default False for v2-only)",
    )
    exp.add_argument(
        "--shard-max-bytes",
        type=int,
        default=None,
        help=f"Max compressed shard size in bytes for v2 composite sharding (defaults to {DEFAULT_V2_SHARD_MAX_BYTES})",
    )
    exp.add_argument("--emit-graph-artifacts", action="store_true", help="Also emit CSR graph_topology.parquet, graph_nodes.parquet, and familyShards in publication.v2.json")
    exp.add_argument("--emit-derived-tables", action="store_true", help="Also emit isolated derived_ultimate_controllers.parquet (alpha-ICON) in publication.v2.json")
    exp.add_argument("--emit-site-shards", action="store_true", default=False, help="Also emit R2 entity site-shards (entity-connections/, entity-names/, manifest.json) in publication.v2.json (requires --emit-v2 and --emit-graph-artifacts)")
    exp.add_argument("--power-diff-prev-dir", type=Path, default=None, help="Optional previous public export directory to compute static powerDiff artifacts in publication.v2.json")

    aud = sub.add_parser("audit", help="Run fail-closed privacy & statutory audit on an export directory")
    aud.add_argument("--export-dir", type=Path, required=True, help="Export directory or release subdirectory")

    ver = sub.add_parser("verify", help="Verify publication.v2.json (and optional legacy publication.v1.json) digests, row counts, and privacy audit")
    ver.add_argument("--export-dir", type=Path, required=True, help="Export directory containing publication.v2.json (or publication.v1.json)")

    pub = sub.add_parser("publish", help="Export, audit, and publish atomically to Cloudflare R2 under spicyentities/")
    pub.add_argument("--catalog-dir", type=Path, required=True, help="Compiled catalog directory")
    pub.add_argument("--data-dir", type=Path, help="Optional companion data directory")
    pub.add_argument("--staging-dir", type=Path, help="Optional persistent staging directory")
    pub.add_argument("--endpoint", default=os.environ.get("R2_ENDPOINT"), help="R2 S3 endpoint URL (or R2_ENDPOINT env)")
    pub.add_argument("--bucket", default=os.environ.get("R2_BUCKET_NAME"), help="R2 bucket name (or R2_BUCKET_NAME env)")
    pub.add_argument("--prefix", default=DEFAULT_R2_PREFIX, help="Public R2 key prefix (must be 'spicyentities')")
    pub.add_argument("--base-url", default=os.environ.get("SPICYENTITIES_PUBLIC_URL") or DEFAULT_BASE_URL)
    pub.add_argument("--expected-lock-sha256", help="Optional expected catalog.lock.json SHA-256 pin")
    pub.add_argument("--search-input-uri", help="Optional explicit input.parquet URI for search_entities/dataset.json")
    pub.add_argument(
        "--emit-v2",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Emit and publish multi-part publication.v2.json (default True; pass --no-emit-v2 with --emit-legacy-v1 for v1-only)",
    )
    pub.add_argument(
        "--emit-legacy-v1",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Opt in to legacy publication.v1.json and unsharded monolith Parquets (default False for v2-only)",
    )
    pub.add_argument(
        "--shard-max-bytes",
        type=int,
        default=None,
        help=f"Max compressed shard size in bytes for v2 composite sharding (defaults to {DEFAULT_V2_SHARD_MAX_BYTES})",
    )
    pub.add_argument("--emit-graph-artifacts", action="store_true", help="Also emit and publish CSR graph_topology.parquet, graph_nodes.parquet, and familyShards in publication.v2.json")
    pub.add_argument("--emit-derived-tables", action="store_true", help="Also emit and publish isolated derived_ultimate_controllers.parquet (alpha-ICON) in publication.v2.json")
    pub.add_argument("--emit-site-shards", action="store_true", default=False, help="Also emit and publish R2 entity site-shards (entity-connections/, entity-names/, manifest.json) in publication.v2.json (requires --emit-v2 and --emit-graph-artifacts)")
    pub.add_argument("--power-diff-prev-dir", type=Path, default=None, help="Optional previous public export directory to compute static powerDiff artifacts in publication.v2.json")
    pub.add_argument("--expected-manifest-etag", default=None, help="Optional expected live ETag for publication.v1.json CAS")
    pub.add_argument("--expected-manifest-v2-etag", default=None, help="Optional expected live ETag for publication.v2.json CAS")
    pub.add_argument("--resolver-pack-dir", type=Path, default=None, help="Optional persistent directory to cache verified sealed resolver packs across retries")
    pub.add_argument("--emit-resolver-zst", action="store_true", help="Also emit and upload compressed resolver.sqlite3.zst sidecar")
    pub.add_argument("--dry-run", action="store_true", help="Export and audit locally without uploading to R2")
    pub.add_argument(
        "--skip-resolver-pack",
        action="store_true",
        help="Skip building resolver pack (supported with --dry-run or --no-emit-legacy-v1)",
    )

    pub_exp = sub.add_parser(
        "publish-export",
        help="Verify and atomically publish an already-exported public release directory to Cloudflare R2",
    )
    pub_exp.add_argument(
        "--export-dir",
        type=Path,
        required=True,
        help="Existing verified public export directory containing publication.v1.json (and optional publication.v2.json)",
    )
    pub_exp.add_argument("--endpoint", default=os.environ.get("R2_ENDPOINT"), help="R2 S3 endpoint URL (or R2_ENDPOINT env)")
    pub_exp.add_argument("--bucket", default=os.environ.get("R2_BUCKET_NAME"), help="R2 bucket name (or R2_BUCKET_NAME env)")
    pub_exp.add_argument("--prefix", default=DEFAULT_R2_PREFIX, help="Public R2 key prefix (must be 'spicyentities')")
    pub_exp.add_argument("--expected-manifest-etag", default=None, help="Optional expected live ETag for publication.v1.json CAS")
    pub_exp.add_argument("--expected-manifest-sha256", default=None, help="Optional expected SHA-256 pin for local publication.v1.json")
    pub_exp.add_argument("--expected-manifest-v2-etag", default=None, help="Optional expected live ETag for publication.v2.json CAS")
    pub_exp.add_argument("--expected-manifest-v2-sha256", default=None, help="Optional expected SHA-256 pin for local publication.v2.json")
    pub_exp.add_argument("--resolver-pack-dir", type=Path, default=None, help="Optional persistent directory to cache verified sealed resolver packs across retries")
    pub_exp.add_argument("--emit-resolver-zst", action="store_true", help="Also emit and upload compressed resolver.sqlite3.zst sidecar")
    pub_exp.add_argument("--dry-run", action="store_true", help="Verify and plan R2 upload keys locally without uploading to R2")
    pub_exp.add_argument("--skip-resolver-pack", action="store_true", help="Skip building resolver pack (only supported with --dry-run)")

    args = parser.parse_args(argv)
    if args.command == "export":
        cli_shard_max = (
            _SHARD_MAX_BYTES_DEFAULT if args.shard_max_bytes is None else args.shard_max_bytes
        )
        manifest = export_public_release(
            args.catalog_dir,
            args.output_dir,
            data_dir=args.data_dir,
            base_url=args.base_url,
            expected_lock_sha256=args.expected_lock_sha256,
            search_input_uri=args.search_input_uri,
            emit_v2=args.emit_v2,
            emit_legacy_v1=args.emit_legacy_v1,
            shard_max_bytes=cli_shard_max,
            emit_graph_artifacts=args.emit_graph_artifacts,
            emit_derived_tables=args.emit_derived_tables,
            emit_site_shards=args.emit_site_shards,
            power_diff_prev_dir=args.power_diff_prev_dir,
        )
        print(json.dumps(manifest, indent=2, sort_keys=True))
        return 0

    if args.command == "audit":
        report = audit_export_dir(args.export_dir)
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0

    if args.command == "verify":
        result = verify_export_dir(args.export_dir)
        payload: dict[str, Any] = {
            "verified": True,
            "releaseId": result["manifest"]["releaseId"],
            "publicationSha256": result["publicationSha256"],
            "audit": result["audit"],
        }
        if "publicationV2Sha256" in result:
            payload["publicationV2Sha256"] = result["publicationV2Sha256"]
        print(json.dumps(payload, indent=2))
        return 0

    if args.command == "publish-export" and args.skip_resolver_pack and not args.dry_run:
        exp_v1 = args.export_dir / "publication.v1.json"
        exp_v2 = args.export_dir / "publication.v2.json"
        is_standalone_v2 = (
            not exp_v1.is_file()
            and not exp_v1.is_symlink()
            and exp_v2.is_file()
            and not exp_v2.is_symlink()
        )
        if not is_standalone_v2:
            parser.error("--skip-resolver-pack requires --dry-run")
    if args.command == "publish" and args.skip_resolver_pack and not args.dry_run and args.emit_legacy_v1:
        parser.error("--skip-resolver-pack requires --dry-run (or --no-emit-legacy-v1)")
    validate_r2_prefix(args.prefix)
    bucket = args.bucket or ("dry-run-bucket" if args.dry_run else None)
    if not bucket:
        parser.error(f"{args.command} requires --bucket or R2_BUCKET_NAME")
    client = None
    if not args.dry_run:
        if not args.endpoint:
            parser.error(f"{args.command} requires --endpoint or R2_ENDPOINT (unless --dry-run)")
        client = make_r2_client(args.endpoint)

    if args.command == "publish-export":
        result = publish_export_to_r2(
            args.export_dir,
            client=client,
            bucket=bucket,
            prefix=args.prefix,
            dry_run=args.dry_run,
            expected_manifest_etag=args.expected_manifest_etag,
            expected_manifest_sha256=args.expected_manifest_sha256,
            expected_manifest_v2_etag=args.expected_manifest_v2_etag,
            expected_manifest_v2_sha256=args.expected_manifest_v2_sha256,
            include_resolver_pack=not args.skip_resolver_pack,
            emit_resolver_zst=args.emit_resolver_zst,
            resolver_pack_dir=args.resolver_pack_dir,
        )
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0

    cli_pub_shard_max = (
        _SHARD_MAX_BYTES_DEFAULT if args.shard_max_bytes is None else args.shard_max_bytes
    )
    result = publish_catalog(
        args.catalog_dir,
        data_dir=args.data_dir,
        staging_dir=args.staging_dir,
        client=client,
        bucket=bucket,
        prefix=args.prefix,
        base_url=args.base_url,
        expected_lock_sha256=args.expected_lock_sha256,
        search_input_uri=args.search_input_uri,
        dry_run=args.dry_run,
        include_resolver_pack=not args.skip_resolver_pack,
        emit_resolver_zst=args.emit_resolver_zst,
        resolver_pack_dir=args.resolver_pack_dir,
        emit_v2=args.emit_v2,
        emit_legacy_v1=args.emit_legacy_v1,
        shard_max_bytes=cli_pub_shard_max,
        emit_graph_artifacts=args.emit_graph_artifacts,
        emit_derived_tables=args.emit_derived_tables,
        emit_site_shards=args.emit_site_shards,
        power_diff_prev_dir=args.power_diff_prev_dir,
        expected_manifest_etag=args.expected_manifest_etag,
        expected_manifest_v2_etag=args.expected_manifest_v2_etag,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
