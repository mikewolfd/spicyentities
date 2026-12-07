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
    python -m spicyentities.publish_public export  --catalog-dir <dir> --output-dir <dir>
    python -m spicyentities.publish_public audit   --export-dir <dir>
    python -m spicyentities.publish_public verify  --export-dir <dir>
    python -m spicyentities.publish_public publish --catalog-dir <dir> [--dry-run]
"""

from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import os
import re
import tempfile
import urllib.parse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicyentities.guards import (
    CONTRIBUTION_TABLE_PATTERNS,
    DISCLOSURE_TABLE_PATTERNS,
    RELATIONSHIP_AUDIENCE_RULES,
)

SCHEMA_VERSION = "spicyentities.publication.v1"
DEFAULT_BASE_URL = "https://data.spicygov.ai/spicyentities"
DEFAULT_R2_PREFIX = "spicyentities"

# Parquet optimization parameters (ss-y27e): ZSTD level 6, dictionary encoding,
# row-group statistics, and 32,768-row groups for fast HTTP Range point lookups.
PARQUET_COMPRESSION = "zstd"
PARQUET_COMPRESSION_LEVEL = 6
PARQUET_ROW_GROUP_SIZE = 32_768
PARQUET_USE_DICTIONARY = True
PARQUET_WRITE_STATISTICS = True

CACHE_CONTROL_IMMUTABLE = "public, max-age=31536000, immutable"
CACHE_CONTROL_MANIFEST = "public, max-age=300"

STATUTORY_NOTICE = (
    "Public SpicyEntities export containing strictly audience='publishable' entities, "
    "identifiers, positive crosswalk judgements, ratified witness decisions, and eligible "
    "standing relationships. Private individuals, quarantined/internal review records, "
    "campaign contribution edges (52 U.S.C. 30111(a)(4)), and financial-disclosure edges "
    "(5 U.S.C. 13107) are excluded and enforced fail-closed."
)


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
PUBLIC_TABLE_MAP: Mapping[str, PublicTableSpec] = {spec.name: spec for spec in PUBLIC_TABLES}
ALLOWED_PUBLIC_TABLE_NAMES = frozenset(PUBLIC_TABLE_MAP)

# Internal/quarantine table stems that MUST NEVER appear in any public export.
FORBIDDEN_INTERNAL_TABLES = frozenset({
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
})
FORBIDDEN_TABLE_PREFIXES = ("quarantine",)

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


def _sha256_file(path: Path) -> str:
    h = sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _md5_file(path: Path) -> str:
    h = hashlib.md5()  # noqa: S324
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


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
        actual_sha = _sha256_file(target)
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
                actual_sha = _sha256_file(local)
                if actual_sha != expected_sha:
                    raise ValueError(f"Pinned file {local} SHA-256 {actual_sha} != {expected_sha}")
                lock_file_digests[str(local.resolve())] = expected_sha
        elif raw_path.endswith(".parquet"):
            for base in (cat, data):
                cand = base / raw_path
                if cand.is_file():
                    actual_sha = _sha256_file(cand)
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
    for spec in PUBLIC_TABLES:
        src_path = _locate_source_parquet(data, spec)
        expected_sha = dataset_digests.get(spec.dataset_key) or lock_file_digests.get(str(src_path.resolve()))
        if expected_sha is None:
            raise ValueError(
                f"Source table {spec.name} ({spec.dataset_key}, {src_path}) has no pinned SHA-256 digest in "
                "catalog.ddk.json or catalog.lock.json"
            )
        actual_sha = _sha256_file(src_path)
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


def _write_optimized_parquet(table: pa.Table, dest: Path, sort_keys: Sequence[str]) -> tuple[tuple[str, ...], int]:
    """Sort `table` on `sort_keys` and write ZSTD-6 dictionary+stats Parquet with 32K row groups."""
    actual_keys = _active_sort_keys(table, sort_keys)
    if table.num_rows > 1 and actual_keys:
        table = table.sort_by([(col, "ascending", "at_end") for col in actual_keys])
    dest.parent.mkdir(parents=True, exist_ok=True)
    staged = dest.with_name(dest.name + ".tmp")
    pq.write_table(
        table,
        staged,
        compression=PARQUET_COMPRESSION,
        compression_level=PARQUET_COMPRESSION_LEVEL,
        use_dictionary=PARQUET_USE_DICTIONARY,
        write_statistics=PARQUET_WRITE_STATISTICS,
        row_group_size=PARQUET_ROW_GROUP_SIZE,
    )
    os.replace(staged, dest)
    num_row_groups = pq.ParquetFile(dest).metadata.num_row_groups
    return actual_keys, num_row_groups


def _filter_publishable_audience(table: pa.Table) -> pa.Table:
    if "audience" not in table.column_names:
        return table
    mask = pc.and_kleene(pc.is_valid(table["audience"]), pc.equal(table["audience"], "publishable"))
    return table.filter(mask)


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

    if "evidence_locator" in cols:
        for loc in pc.unique(table["evidence_locator"]).to_pylist():
            if loc is None:
                continue
            tbl_name = _locator_table_name(str(loc))
            if _matches_any_glob(tbl_name, CONTRIBUTION_TABLE_PATTERNS):
                violations.append(f"{label}: contribution evidence_locator {loc!r} (52 U.S.C. 30111(a)(4))")
                break
            if _matches_any_glob(tbl_name, DISCLOSURE_TABLE_PATTERNS):
                violations.append(f"{label}: financial disclosure evidence_locator {loc!r} (5 U.S.C. 13107)")
                break

    return violations


def _build_duckdb_examples(base_url: str, prefix: str) -> list[dict[str, str]]:
    root_url = f"{base_url.rstrip('/')}/{prefix.strip('/')}"
    return [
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


def _check_sorted_and_stats(path: Path, table: pa.Table, sort_keys: Sequence[str], label: str) -> list[str]:
    """Verify Parquet ZSTD compression, row-group statistics on sort key, and sorted row order."""
    violations: list[str] = []
    pf = pq.ParquetFile(path)
    meta = pf.metadata
    if table.num_rows == 0:
        return violations

    active_keys = _active_sort_keys(table, sort_keys)
    schema_names = pf.schema_arrow.names
    # Check compression and statistics across row groups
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


def audit_export_dir(
    export_dir: Path,
    *,
    require_zstd_and_sort: bool = True,
) -> dict[str, Any]:
    """Fail-closed privacy, referential-integrity, statutory-wall, and Parquet audit of an export dir.

    Re-reads EVERY Parquet file under `export_dir` with PyArrow and raises `PrivacyAuditError`
    on ANY violation. Returns a structured audit summary dict when every check passes.
    """
    root = Path(export_dir).resolve(strict=True)
    parquet_files = sorted(root.rglob("*.parquet"))
    if not parquet_files:
        raise PrivacyAuditError(f"No Parquet files found under export directory {root}")

    violations: list[str] = []
    by_name: dict[str, Path] = {}
    for path in parquet_files:
        stem = path.stem
        low_stem = stem.lower()
        if low_stem in FORBIDDEN_INTERNAL_TABLES or any(low_stem.startswith(pref) for pref in FORBIDDEN_TABLE_PREFIXES):
            violations.append(f"Forbidden internal/quarantine table present in export: {path.relative_to(root).as_posix()}")
            continue
        if stem in by_name:
            violations.append(f"Duplicate Parquet table {stem!r} found at {path.relative_to(root).as_posix()}")
            continue
        by_name[stem] = path

    if "people" not in by_name:
        violations.append("Missing required publishable spine table: people.parquet")
    if "organizations" not in by_name:
        violations.append("Missing required publishable spine table: organizations.parquet")
    if violations:
        raise PrivacyAuditError("Privacy audit failed:\n- " + "\n- ".join(violations))

    # Load all tables with PyArrow
    tables: dict[str, pa.Table] = {name: pq.read_table(path) for name, path in by_name.items()}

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

    # 4. Per-table referential integrity and statutory checks
    if "entity_resolution" in tables:
        er = tables["entity_resolution"]
        check_id_col("entity_resolution", er, "entity_id", pub_entities_arr, allow_null=False)
        check_id_col("entity_resolution", er, "current_entity_id", pub_entities_arr, allow_null=True)
        for col in ("successor_entity_ids", "current_successor_entity_ids"):
            if col in er.column_names and er.num_rows > 0 and er[col].null_count < er.num_rows:
                non_null = pc.drop_null(_as_string_col(er[col]))
                tokens = pc.list_flatten(pc.utf8_split_whitespace(non_null))
                tokens = tokens.filter(pc.not_equal(tokens, ""))
                if len(tokens) > 0:
                    bad_tok_mask = pc.and_kleene(
                        pc.is_valid(tokens), pc.invert(pc.is_in(tokens, value_set=pub_entities_arr))
                    )
                    if pc.any(bad_tok_mask).as_py():
                        bad_toks = pc.unique(tokens.filter(bad_tok_mask)).to_pylist()
                        violations.append(
                            f"entity_resolution.parquet.{col} references non-publishable ID(s): {sorted(bad_toks)[:5]}"
                        )

    if "person_crosswalk" in tables:
        check_id_col("person_crosswalk", tables["person_crosswalk"], "person_id", pub_people_arr, allow_null=False)

    if "organization_crosswalk" in tables:
        oc = tables["organization_crosswalk"]
        check_id_col("organization_crosswalk", oc, "org_id", pub_orgs_arr, allow_null=False)
        check_id_col("organization_crosswalk", oc, "parent_org_id", pub_orgs_arr, allow_null=True)

    if "entity_labels" in tables:
        check_id_col("entity_labels", tables["entity_labels"], "entity_id", pub_entities_arr, allow_null=False)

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

    # Check BOTH projected_relationships AND entity_relationships (if planted)
    rel_count = 0
    for rel_name in ("projected_relationships", "entity_relationships"):
        if rel_name not in tables:
            continue
        rt = tables[rel_name]
        if rel_name == "projected_relationships":
            rel_count = rt.num_rows
        check_id_col(rel_name, rt, "subject_entity_id", pub_entities_arr, allow_null=False)
        check_id_col(rel_name, rt, "object_entity_id", pub_entities_arr, allow_null=False)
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
                    f"{rel_name}.parquet references non-publishable/unresolved endpoint(s): {sk} -> {ok}"
                )
        violations.extend(_relationship_statutory_violations(rt, f"{rel_name}.parquet"))

    if "witness_appearance_decisions" in tables:
        wd = tables["witness_appearance_decisions"]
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
        if name not in ALLOWED_PUBLIC_TABLE_NAMES:
            violations.append(f"Table {name}.parquet is not in the public export allowlist")

    # 6. Parquet optimization & sort-order verification
    if require_zstd_and_sort:
        for name, path in sorted(by_name.items()):
            spec = PUBLIC_TABLE_MAP.get(name)
            if spec is not None:
                violations.extend(_check_sorted_and_stats(path, tables[name], spec.sort_keys, f"{name}.parquet"))

    if violations:
        raise PrivacyAuditError("Privacy audit failed:\n- " + "\n- ".join(violations))

    return {
        "passed": True,
        "publishablePeople": len(pub_people_arr),
        "publishableOrganizations": len(pub_orgs_arr),
        "publishableRelationships": rel_count,
        "tablesAudited": sorted(by_name),
        "verifiedAt": _utc_now_iso(),
    }


def export_public_release(
    catalog_dir: Path,
    output_dir: Path,
    *,
    data_dir: Path | None = None,
    base_url: str = DEFAULT_BASE_URL,
    expected_lock_sha256: str | None = None,
    published_at: str | None = None,
) -> dict[str, Any]:
    """Export a compiled catalog's `publishable`-only tables, run fail-closed audit, and write `publication.v1.json`."""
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

    # 1. Spine tables: people and organizations (publishable only)
    people_raw = pq.read_table(verified.table_paths["people"])
    people_pub = _filter_publishable_audience(people_raw)
    internal_rows_dropped += people_raw.num_rows - people_pub.num_rows

    orgs_raw = pq.read_table(verified.table_paths["organizations"])
    orgs_pub = _filter_publishable_audience(orgs_raw)
    pub_org_ids = {v for v in orgs_pub["org_id"].to_pylist() if v is not None}
    pub_org_arr = pa.array(sorted(pub_org_ids), type=pa.string())
    orgs_pub = _filter_in_set(orgs_pub, "parent_org_id", pub_org_arr, allow_null=True)
    # Recompute fixed-point org set in case any parent_org_id filter dropped a row
    while True:
        next_org_ids = {v for v in orgs_pub["org_id"].to_pylist() if v is not None}
        if next_org_ids == pub_org_ids:
            break
        pub_org_ids = next_org_ids
        pub_org_arr = pa.array(sorted(pub_org_ids), type=pa.string())
        orgs_pub = _filter_in_set(orgs_pub, "parent_org_id", pub_org_arr, allow_null=True)
    internal_rows_dropped += orgs_raw.num_rows - orgs_pub.num_rows

    pub_people_ids = {v for v in people_pub["person_id"].to_pylist() if v is not None}
    pub_people_arr = pa.array(sorted(pub_people_ids), type=pa.string())
    pub_entity_ids = pub_people_ids | pub_org_ids
    pub_entity_arr = pa.array(sorted(pub_entity_ids), type=pa.string())

    # 2. entity_identifiers (publishable entities only)
    id_raw = pq.read_table(verified.table_paths["entity_identifiers"])
    id_pub = _filter_publishable_audience(id_raw)
    if "person_id" in id_pub.column_names and "org_id" in id_pub.column_names:
        p_col = id_pub["person_id"]
        o_col = id_pub["org_id"]
        p_ok = pc.or_kleene(pc.is_null(p_col), pc.is_in(p_col, value_set=pub_people_arr))
        o_ok = pc.or_kleene(pc.is_null(o_col), pc.is_in(o_col, value_set=pub_org_arr))
        has_one = pc.or_kleene(pc.is_valid(p_col), pc.is_valid(o_col))
        id_pub = id_pub.filter(pc.and_kleene(pc.and_kleene(p_ok, o_ok), has_one))
    elif "entity_id" in id_pub.column_names:
        id_pub = _filter_in_set(id_pub, "entity_id", pub_entity_arr, allow_null=False)
    internal_rows_dropped += id_raw.num_rows - id_pub.num_rows

    # Build lookup sets of publishable identifier keys for judgements and witness decisions
    pub_ident_keys: set[tuple[str, str, str]] = set()
    pub_witness_keys: set[str] = set()
    pub_lobbyist_ids: set[str] = set()
    if {"entity_kind", "source_system", "source_identifier"} <= set(id_pub.column_names):
        ek_list = id_pub["entity_kind"].to_pylist()
        ss_list = id_pub["source_system"].to_pylist()
        si_list = id_pub["source_identifier"].to_pylist()
        for ek, ss, si in zip(ek_list, ss_list, si_list, strict=True):
            pub_ident_keys.add((ek, ss, si))
            if ss == "ct_witness_appearance":
                pub_witness_keys.add(si)
            elif ss == "lda_lobbyist":
                pub_lobbyist_ids.add(si)

    # 3. Remaining public tables
    er_raw = pq.read_table(verified.table_paths["entity_resolution"])
    er_pub = _filter_publishable_audience(er_raw)
    er_pub = _filter_in_set(er_pub, "entity_id", pub_entity_arr, allow_null=False)
    er_pub = _filter_in_set(er_pub, "current_entity_id", pub_entity_arr, allow_null=True)
    er_pub = _filter_space_separated_ids(er_pub, "successor_entity_ids", pub_entity_ids)
    er_pub = _filter_space_separated_ids(er_pub, "current_successor_entity_ids", pub_entity_ids)
    internal_rows_dropped += er_raw.num_rows - er_pub.num_rows

    pcw_raw = pq.read_table(verified.table_paths["person_crosswalk"])
    pcw_pub = _filter_in_set(_filter_publishable_audience(pcw_raw), "person_id", pub_people_arr, allow_null=False)
    internal_rows_dropped += pcw_raw.num_rows - pcw_pub.num_rows

    ocw_raw = pq.read_table(verified.table_paths["organization_crosswalk"])
    ocw_pub = _filter_in_set(_filter_publishable_audience(ocw_raw), "org_id", pub_org_arr, allow_null=False)
    ocw_pub = _filter_in_set(ocw_pub, "parent_org_id", pub_org_arr, allow_null=True)
    internal_rows_dropped += ocw_raw.num_rows - ocw_pub.num_rows

    lab_raw = pq.read_table(verified.table_paths["entity_labels"])
    lab_pub = _filter_in_set(_filter_publishable_audience(lab_raw), "entity_id", pub_entity_arr, allow_null=False)
    internal_rows_dropped += lab_raw.num_rows - lab_pub.num_rows

    le_raw = pq.read_table(verified.table_paths["entity_lifecycle_events"])
    le_pub = _filter_in_set(_filter_publishable_audience(le_raw), "entity_id", pub_entity_arr, allow_null=False)
    le_pub = _filter_in_set(le_pub, "related_entity_id", pub_entity_arr, allow_null=True)
    internal_rows_dropped += le_raw.num_rows - le_pub.num_rows

    rd_raw = pq.read_table(verified.table_paths["entity_redirects"])
    rd_pub = _filter_publishable_audience(rd_raw)
    rd_pub = _filter_in_set(rd_pub, "superseded_id", pub_entity_arr, allow_null=False)
    rd_pub = _filter_in_set(rd_pub, "current_id", pub_entity_arr, allow_null=False)
    rd_pub = _filter_in_set(rd_pub, "target_entity_id", pub_entity_arr, allow_null=True)
    rd_pub = _filter_in_set(rd_pub, "entity_id", pub_entity_arr, allow_null=True)
    internal_rows_dropped += rd_raw.num_rows - rd_pub.num_rows

    ej_raw = pq.read_table(verified.table_paths["entity_judgements"])
    ej_pub = _filter_publishable_audience(ej_raw)
    if "judgement" in ej_pub.column_names and ej_pub.num_rows > 0:
        ej_pub = ej_pub.filter(pc.and_kleene(pc.is_valid(ej_pub["judgement"]), pc.equal(ej_pub["judgement"], "positive")))
    if "retracted_at" in ej_pub.column_names and ej_pub.num_rows > 0:
        ej_pub = ej_pub.filter(pc.is_null(ej_pub["retracted_at"]))
    ej_pub = _filter_in_set(ej_pub, "left_entity_id", pub_entity_arr, allow_null=True)
    ej_pub = _filter_in_set(ej_pub, "right_entity_id", pub_entity_arr, allow_null=True)
    if (
        ej_pub.num_rows > 0
        and {"entity_kind", "left_source_system", "left_source_identifier", "right_source_system", "right_source_identifier"} <= set(ej_pub.column_names)
    ):
        ek_l = ej_pub["entity_kind"].to_pylist()
        ls_l = ej_pub["left_source_system"].to_pylist()
        li_l = ej_pub["left_source_identifier"].to_pylist()
        rs_l = ej_pub["right_source_system"].to_pylist()
        ri_l = ej_pub["right_source_identifier"].to_pylist()
        keep_j = [
            ((ek, ls, li) in pub_ident_keys and (ek, rs, ri) in pub_ident_keys)
            for ek, ls, li, rs, ri in zip(ek_l, ls_l, li_l, rs_l, ri_l, strict=True)
        ]
        if not all(keep_j):
            ej_pub = ej_pub.filter(pa.array(keep_j, type=pa.bool_()))
    internal_rows_dropped += ej_raw.num_rows - ej_pub.num_rows

    rel_raw = pq.read_table(verified.table_paths["projected_relationships"])
    rel_pub = _filter_publishable_audience(rel_raw)
    rel_pub = _filter_in_set(rel_pub, "subject_entity_id", pub_entity_arr, allow_null=False)
    rel_pub = _filter_in_set(rel_pub, "object_entity_id", pub_entity_arr, allow_null=False)
    internal_rows_dropped += rel_raw.num_rows - rel_pub.num_rows

    wd_raw = pq.read_table(verified.table_paths["witness_appearance_decisions"])
    wd_pub = _filter_publishable_audience(wd_raw)
    if "decision" in wd_pub.column_names and wd_pub.num_rows > 0:
        wd_pub = wd_pub.filter(pc.equal(wd_pub["decision"], "accepted"))
    wd_pub = _filter_in_set(wd_pub, "entity_id", pub_people_arr, allow_null=True)
    wd_pub = _filter_in_set(wd_pub, "person_id", pub_people_arr, allow_null=True)
    if wd_pub.num_rows > 0 and "witness_key" in wd_pub.column_names:
        wk_list = wd_pub["witness_key"].to_pylist()
        lob_list = wd_pub["lda_lobbyist_id"].to_pylist() if "lda_lobbyist_id" in wd_pub.column_names else [None] * len(wk_list)
        keep_w = [
            (wk in pub_witness_keys and (lob is None or lob in pub_lobbyist_ids))
            for wk, lob in zip(wk_list, lob_list, strict=True)
        ]
        if not all(keep_w):
            wd_pub = wd_pub.filter(pa.array(keep_w, type=pa.bool_()))
    internal_rows_dropped += wd_raw.num_rows - wd_pub.num_rows

    exported_tables: dict[str, pa.Table] = {
        "people": people_pub,
        "organizations": orgs_pub,
        "entity_resolution": er_pub,
        "person_crosswalk": pcw_pub,
        "organization_crosswalk": ocw_pub,
        "entity_identifiers": id_pub,
        "entity_labels": lab_pub,
        "entity_lifecycle_events": le_pub,
        "entity_redirects": rd_pub,
        "entity_judgements": ej_pub,
        "projected_relationships": rel_pub,
        "witness_appearance_decisions": wd_pub,
    }

    # 4. Sort and write every public Parquet table with ZSTD-6 + dict + stats + 32K row groups
    clean_base = base_url.rstrip("/")
    tables_manifest: dict[str, dict[str, Any]] = {}
    for spec in PUBLIC_TABLES:
        tbl = exported_tables[spec.name]
        dest = release_dir / spec.output_filename
        actual_keys, num_rgs = _write_optimized_parquet(tbl, dest, spec.sort_keys)
        rel_path = f"{rel_prefix}/{spec.output_filename}"
        tables_manifest[spec.name] = {
            "path": rel_path,
            "url": f"{clean_base}/{rel_path}",
            "sha256": _sha256_file(dest),
            "bytes": dest.stat().st_size,
            "rows": tbl.num_rows,
            "rowGroups": num_rgs,
            "sortKey": list(actual_keys),
            "audience": "publishable",
        }

    # 5. FAIL-CLOSED PRIVACY AUDIT before writing publication.v1.json!
    audit_report = audit_export_dir(release_dir, require_zstd_and_sort=True)

    manifest = {
        "schemaVersion": SCHEMA_VERSION,
        "releaseId": verified.release_id,
        "lockSha256": verified.lock_sha256,
        "publishedAt": published_at or _utc_now_iso(),
        "baseUrl": clean_base,
        "prefix": rel_prefix,
        "tables": tables_manifest,
        "privacyAudit": {
            "passed": True,
            "publishablePeople": audit_report["publishablePeople"],
            "publishableOrganizations": audit_report["publishableOrganizations"],
            "publishableRelationships": audit_report["publishableRelationships"],
            "internalRowsDropped": internal_rows_dropped,
            "verifiedAt": audit_report["verifiedAt"],
        },
        "statutoryNotice": STATUTORY_NOTICE,
        "duckdbExamples": _build_duckdb_examples(clean_base, rel_prefix),
    }

    manifest_path = out_root / "publication.v1.json"
    staged_manifest = manifest_path.with_name("publication.v1.json.tmp")
    staged_manifest.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(staged_manifest, manifest_path)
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


def verify_export_dir(export_dir: Path) -> dict[str, Any]:
    """Verify `publication.v1.json`, every file's SHA-256/size/rows, and re-run `audit_export_dir`."""
    root = Path(export_dir).resolve(strict=True)
    manifest_path = root / "publication.v1.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Missing publication.v1.json in {root}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("schemaVersion") != SCHEMA_VERSION:
        raise ValueError(f"Unsupported schemaVersion {manifest.get('schemaVersion')!r}; expected {SCHEMA_VERSION!r}")

    prefix = str(manifest.get("prefix") or "").strip("/")
    release_dir = (root / prefix).resolve() if prefix else root
    try:
        release_dir.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"Manifest prefix {prefix!r} escapes export directory {root}") from exc
    if not release_dir.is_dir():
        raise FileNotFoundError(f"Manifest release directory missing on disk: {prefix!r}")

    # Refuse any forbidden internal/quarantine parquet anywhere under the export root
    for p in sorted(root.rglob("*.parquet")):
        low = p.stem.lower()
        if low in FORBIDDEN_INTERNAL_TABLES or any(low.startswith(pref) for pref in FORBIDDEN_TABLE_PREFIXES):
            raise PrivacyAuditError(
                f"Forbidden internal/quarantine table present in export: {p.relative_to(root).as_posix()}"
            )

    tables = manifest.get("tables") or {}
    missing_required = [spec.name for spec in PUBLIC_TABLES if spec.required and spec.name not in tables]
    if missing_required:
        raise ValueError(
            "publication.v1.json is missing required public table(s): " + ", ".join(missing_required)
        )
    manifest_paths: set[Path] = set()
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
        digest = _sha256_file(path)
        if digest != entry["sha256"]:
            raise ValueError(f"Table {name!r} SHA-256 {digest} != manifest {entry['sha256']}")
        pf = pq.ParquetFile(path)
        if pf.metadata.num_rows != entry["rows"]:
            raise ValueError(f"Table {name!r} row count {pf.metadata.num_rows} != manifest {entry['rows']}")

    extra_files = sorted(p.resolve() for p in release_dir.rglob("*.parquet") if p.resolve() not in manifest_paths)
    if extra_files:
        raise PrivacyAuditError(
            "Unmanifested Parquet files present in release directory: "
            + ", ".join(p.relative_to(root).as_posix() for p in extra_files)
        )

    audit_report = audit_export_dir(release_dir, require_zstd_and_sort=True)
    return {"manifest": manifest, "audit": audit_report}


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
        ),
    )


def _head_object_or_none(client: Any, bucket: str, key: str) -> dict[str, Any] | None:
    from botocore.exceptions import ClientError

    try:
        return client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def publish_export_to_r2(
    export_dir: Path,
    *,
    client: Any | None,
    bucket: str,
    prefix: str = DEFAULT_R2_PREFIX,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Re-verify & audit `export_dir`, upload immutable Parquet files first, then cut over `publication.v1.json`."""
    clean_prefix = validate_r2_prefix(prefix)
    verified = verify_export_dir(export_dir)
    manifest = verified["manifest"]
    root = Path(export_dir).resolve(strict=True)
    manifest_path = root / "publication.v1.json"
    manifest_bytes = manifest_path.read_bytes()
    manifest_sha = sha256(manifest_bytes).hexdigest()

    planned_tables: list[tuple[str, str, Path, dict[str, Any]]] = []
    for name in sorted(manifest["tables"]):
        entry = manifest["tables"][name]
        clean_rel_path = _validate_manifest_rel_path(name, entry.get("path"))
        key = f"{clean_prefix}/{clean_rel_path}"
        planned_tables.append((name, key, root / clean_rel_path, entry))
    manifest_key = f"{clean_prefix}/publication.v1.json"

    if dry_run:
        return {
            "dryRun": True,
            "bucket": bucket,
            "prefix": clean_prefix,
            "releaseId": manifest["releaseId"],
            "lockSha256": manifest["lockSha256"],
            "plannedParquetKeys": [key for _, key, _, _ in planned_tables],
            "plannedManifestKey": manifest_key,
            "uploaded": [],
            "skipped": [],
        }

    if client is None:
        raise ValueError("An S3/R2 client is required when dry_run=False")

    uploaded: list[str] = []
    skipped: list[str] = []

    # 1. Upload immutable versioned Parquet files first, verifying each via HEAD
    for _name, key, local_path, entry in planned_tables:
        expected_bytes = int(entry["bytes"])
        expected_sha = str(entry["sha256"])
        expected_md5 = _md5_file(local_path)

        existing = _head_object_or_none(client, bucket, key)
        if existing is not None:
            meta_sha = (existing.get("Metadata") or {}).get("sha256")
            existing_etag = str(existing.get("ETag") or "").strip('"')
            if existing.get("ContentLength") == expected_bytes and (
                meta_sha == expected_sha or existing_etag == expected_md5
            ):
                skipped.append(key)
                continue

        with local_path.open("rb") as fh:
            client.put_object(
                Bucket=bucket,
                Key=key,
                Body=fh,
                ContentType="application/vnd.apache.parquet",
                CacheControl=CACHE_CONTROL_IMMUTABLE,
                Metadata={
                    "sha256": expected_sha,
                    "release-id": str(manifest["releaseId"]),
                    "audience": "publishable",
                },
            )
        head = _head_object_or_none(client, bucket, key)
        if head is None or head.get("ContentLength") != expected_bytes:
            raise RuntimeError(f"Uploaded Parquet object {key} failed HEAD size verification")
        etag = str(head.get("ETag") or "").strip('"')
        if not etag or ("-" not in etag and etag != expected_md5):
            raise RuntimeError(f"Uploaded Parquet object {key} failed HEAD ETag verification ({etag!r})")
        uploaded.append(key)

    # 2. ONLY AFTER every immutable Parquet file is verified in R2, update publication.v1.json
    client.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=manifest_bytes,
        ContentType="application/json",
        CacheControl=CACHE_CONTROL_MANIFEST,
        Metadata={
            "sha256": manifest_sha,
            "release-id": str(manifest["releaseId"]),
            "lock-sha256": str(manifest["lockSha256"]),
        },
    )
    manifest_head = _head_object_or_none(client, bucket, manifest_key)
    if manifest_head is None or manifest_head.get("ContentLength") != len(manifest_bytes):
        raise RuntimeError(f"Uploaded manifest {manifest_key} failed HEAD verification")
    uploaded.append(manifest_key)

    return {
        "dryRun": False,
        "bucket": bucket,
        "prefix": clean_prefix,
        "releaseId": manifest["releaseId"],
        "lockSha256": manifest["lockSha256"],
        "manifestKey": manifest_key,
        "uploaded": uploaded,
        "skipped": skipped,
    }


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
    dry_run: bool = False,
) -> dict[str, Any]:
    """End-to-end export + fail-closed audit + atomic R2 publish under `spicyentities/`."""
    validate_r2_prefix(prefix)
    if staging_dir is not None:
        export_public_release(
            catalog_dir,
            staging_dir,
            data_dir=data_dir,
            base_url=base_url,
            expected_lock_sha256=expected_lock_sha256,
        )
        return publish_export_to_r2(staging_dir, client=client, bucket=bucket, prefix=prefix, dry_run=dry_run)

    with tempfile.TemporaryDirectory(prefix="spicyentities-public-") as tmp:
        stage = Path(tmp)
        export_public_release(
            catalog_dir,
            stage,
            data_dir=data_dir,
            base_url=base_url,
            expected_lock_sha256=expected_lock_sha256,
        )
        return publish_export_to_r2(stage, client=client, bucket=bucket, prefix=prefix, dry_run=dry_run)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint: `python -m spicyentities.publish_public export|audit|verify|publish`."""
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.publish_public",
        description="Export, audit, verify, and publish publishable-only SpicyEntities Parquet releases.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    exp = sub.add_parser("export", help="Export publishable-only sorted Parquet tables and publication.v1.json")
    exp.add_argument("--catalog-dir", type=Path, required=True, help="Compiled catalog directory (holding catalog.lock.json)")
    exp.add_argument("--data-dir", type=Path, help="Optional companion data directory (holding tables/)")
    exp.add_argument("--output-dir", type=Path, required=True, help="Destination export directory")
    exp.add_argument("--base-url", default=os.environ.get("SPICYENTITIES_PUBLIC_URL") or DEFAULT_BASE_URL)
    exp.add_argument("--expected-lock-sha256", help="Optional expected catalog.lock.json SHA-256 pin")

    aud = sub.add_parser("audit", help="Run fail-closed privacy & statutory audit on an export directory")
    aud.add_argument("--export-dir", type=Path, required=True, help="Export directory or release subdirectory")

    ver = sub.add_parser("verify", help="Verify publication.v1.json digests, row counts, and privacy audit")
    ver.add_argument("--export-dir", type=Path, required=True, help="Export directory containing publication.v1.json")

    pub = sub.add_parser("publish", help="Export, audit, and publish atomically to Cloudflare R2 under spicyentities/")
    pub.add_argument("--catalog-dir", type=Path, required=True, help="Compiled catalog directory")
    pub.add_argument("--data-dir", type=Path, help="Optional companion data directory")
    pub.add_argument("--staging-dir", type=Path, help="Optional persistent staging directory")
    pub.add_argument("--endpoint", default=os.environ.get("R2_ENDPOINT"), help="R2 S3 endpoint URL (or R2_ENDPOINT env)")
    pub.add_argument("--bucket", default=os.environ.get("R2_BUCKET_NAME"), help="R2 bucket name (or R2_BUCKET_NAME env)")
    pub.add_argument("--prefix", default=DEFAULT_R2_PREFIX, help="R2 key prefix (must be 'spicyentities' or 'spicyentities/...')")
    pub.add_argument("--base-url", default=os.environ.get("SPICYENTITIES_PUBLIC_URL") or DEFAULT_BASE_URL)
    pub.add_argument("--expected-lock-sha256", help="Optional expected catalog.lock.json SHA-256 pin")
    pub.add_argument("--dry-run", action="store_true", help="Export and audit locally without uploading to R2")

    args = parser.parse_args(argv)
    if args.command == "export":
        manifest = export_public_release(
            args.catalog_dir,
            args.output_dir,
            data_dir=args.data_dir,
            base_url=args.base_url,
            expected_lock_sha256=args.expected_lock_sha256,
        )
        print(json.dumps(manifest, indent=2, sort_keys=True))
        return 0

    if args.command == "audit":
        report = audit_export_dir(args.export_dir)
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0

    if args.command == "verify":
        result = verify_export_dir(args.export_dir)
        print(json.dumps({"verified": True, "releaseId": result["manifest"]["releaseId"], "audit": result["audit"]}, indent=2))
        return 0

    validate_r2_prefix(args.prefix)
    bucket = args.bucket or ("dry-run-bucket" if args.dry_run else None)
    if not bucket:
        parser.error("publish requires --bucket or R2_BUCKET_NAME")
    client = None
    if not args.dry_run:
        if not args.endpoint:
            parser.error("publish requires --endpoint or R2_ENDPOINT (unless --dry-run)")
        client = make_r2_client(args.endpoint)
    result = publish_catalog(
        args.catalog_dir,
        data_dir=args.data_dir,
        staging_dir=args.staging_dir,
        client=client,
        bucket=bucket,
        prefix=args.prefix,
        base_url=args.base_url,
        expected_lock_sha256=args.expected_lock_sha256,
        dry_run=args.dry_run,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
