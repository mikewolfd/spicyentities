"""Congressional Tech witness disclosures bridge connector (`ss-4gai`).

Salvages ``witness_roles.py`` (``3aa3421``) covering 571 missing disclosure
pairs + 294 org-matcher proposals with ALL 4 Wave 0T hardening fixes:

1. **``publication.v2`` ``parts[]``-compatible reader:** Supports both
   multi-part ``publication.v2.json`` (verifying every part's SHA-256, size,
   row sum, and safe relative path, loading via glob-safe Arrow/DuckDB) and
   single-file ``publication.v1.json`` fallback — zero hardcoded
   ``prefix/{name}.parquet`` assumptions.
2. **Memory-safe DuckDB ``BLOB`` byte-slicing:** Replaces
   ``substr(hex(encode(b.original)), ...)`` with native DuckDB UTF-8 ``BLOB``
   slicing ``encode(b.original)[c.byte_start + 1 : c.byte_end] = encode(c.evidence_quote)``
   guarded by exact byte bounds (``0 <= byte_start < byte_end <= octet_length(encode(b.original))``
   and ``octet_length(encode(c.evidence_quote)) = byte_end - byte_start``).
3. **``hearing_representation_holds.json`` & Kill-List #7 enforcement:**
   Cross-checks ``hearing_representation.HELD``, ``hearing_representation.CONFIRMED``,
   ``hearing_representation.unsupported_role``, ``guards.WITNESS_REVISION_HOLDS``,
   ``guards.DISPUTED_HEARING_UEIS``, and optional house-oath negatives —
   guaranteeing **0 hearing-as-employer regressions** and 0 held-appearance leaks!
4. **Strict Predicate Separation:** Never collapses hearing affiliation into
   employment:
   - ``listed_affiliation_at_hearing``: hearing listing affiliation only;
   - ``testified_representing``: verified ``represented_entity`` claim;
   - ``employed_by``: ONLY ``claim_type = 'employment'`` with verified passage,
     verified appearance, ``date_scope = 'role_exact'``, and both ``start_year``
     & ``end_year`` present (``start_year <= end_year``);
   - ``fiduciary_of``: ONLY ``claim_type = 'fiduciary'`` with verified passage
     and verified appearance.
   Unverified claims, missing employment dates (``dated_employment_gap``),
   held appearances, and matcher proposals route strictly into ``review_queue``
   (``ruling="ct-disclosure-unverified-held"``, ``disposition="held"``).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, Protocol

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    is_hex64,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.entity_graph import (
    PUBLICATION_V2_SCHEMA_VERSION,
    _GraphTablePartPin,
    _GraphTablePin,
    _LoadedPublicRelease,
    _parse_local_publication_v2,
    _public_table,
)
from spicyentities.guards import DISPUTED_HEARING_UEIS, WITNESS_REVISION_HOLDS
from spicyentities.hearing_representation import (
    AMBIGUOUS_LABELS,
    CONFIRMED as HEARING_CONFIRMED_PARTIES,
    HELD as HEARING_REPRESENTATION_HOLDS,
    normalize_org_label,
    unsupported_role,
)

CT_DISCLOSURES_ASSERTER = "congressional-tech:witness-career-claims"
CT_DISCLOSURES_METHOD = "ct-witness-career-claims@v1"
CT_DISCLOSURES_ACTOR = "connector:ct-witness-disclosures@1.0.0"
CT_DISCLOSURES_QUEUE_RULING = "ct-disclosure-unverified-held"

ALLOWED_CLAIM_TYPES: tuple[str, ...] = (
    "listed_affiliation",
    "represented_entity",
    "employment",
    "fiduciary",
)

ALL_HELD_WITNESS_KEYS: frozenset[str] = frozenset(HEARING_REPRESENTATION_HOLDS) | frozenset(
    WITNESS_REVISION_HOLDS
)
DISPUTED_UEIS_SET: frozenset[str] = frozenset(u.upper() for u in DISPUTED_HEARING_UEIS)

_PUBLIC_TABLES_REQUIRED: tuple[str, ...] = (
    "entity_identifiers",
    "entity_labels",
    "organizations",
    "people",
    "projected_relationships",
)

ALLOWED_CT_ORG_SYSTEMS: tuple[str, ...] = (
    "federal_agencies",
    "house_committee",
    "courtlistener_court",
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "fdic_cert",
    "ror",
    "fec_committee",
)

_MIN_VALID_YEAR = 1700
_MAX_VALID_YEAR = 2100

_DEFAULT_VISUAL_REVIEW = RawVisualReviewRef(
    ticket_id="ss-4gai",
    review_doc_path="evaluation/visual-reviews/ct-witness-disclosures.md",
    original_path="WIT-S1/raw/ct-release-679a3112/witnesses.parquet",
    original_sha256="aa93f0907b020a3e043dfa4826859d48f5b62a8b4010d5dad3224c88fd0fd784",
    locator_or_page="witness_career_claims.parquet#claim_type=employment",
    viewed_image_path="evaluation/visual-reviews/ct-disclosure-passage-sample.png",
    sample_limits=(
        "Verified UTF-8 byte-slice passages against hearing truth-in-testimony PDFs and "
        "hearing_representation_holds.json; enforces 3-predicate separation (Kill #7)."
    ),
    disposition="valid",
)


class OrgMatcherResult(Protocol):
    org_id: str
    match_tier: str


@dataclass(frozen=True)
class DisclosureReview:
    """Salvaged ``witness_roles.py`` review surface upgraded with Wave 0T fixes."""

    claims_release: str
    source_seed: str
    registry_release: str
    registry_lock: str
    matcher_version: str
    rows: pa.Table

    def trace(self, *, organization: str | None = None, claim: str | None = None) -> pa.Table:
        """Open verified, passage-checked, non-held original assignments in either direction."""
        if not (organization or claim):
            raise ValueError("Supply an organization or claim")
        con = _connect_duckdb()
        try:
            con.register("review", self.rows)
            return con.execute(
                """
                SELECT *
                FROM review
                WHERE state = 'reported'
                  AND appearance = 'verified'
                  AND passage_verified = TRUE
                  AND NOT hearing_hold_blocked
                  AND (? IS NULL OR original_org_id = ?)
                  AND (? IS NULL OR claim_id = ?)
                ORDER BY claim_id
                """,
                [organization, organization, claim, claim],
            ).to_arrow_table()
        finally:
            con.close()


def _connect_duckdb(scratch_dir: Path | None = None) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    if scratch_dir is not None:
        scratch_dir.mkdir(parents=True, exist_ok=True)
        quoted = str(scratch_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{quoted}'")
    return con


def _register_parquet_glob_safe(
    con: duckdb.DuckDBPyConnection, view_name: str, path: Path
) -> None:
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _checked_file(path: Path, expected_sha256: str) -> Path:
    if not is_hex64(expected_sha256):
        raise ValueError(f"Expected 64-char hex sha256, got {expected_sha256!r}")
    if not path.is_file():
        raise FileNotFoundError(f"Missing pinned file: {path}")
    actual = sha256(path.read_bytes()).hexdigest()
    if actual != expected_sha256:
        raise ValueError(f"Digest mismatch for {path.name}: expected {expected_sha256}, got {actual}")
    return path


def _read_pinned_json(pin: Mapping[str, Any]) -> dict[str, Any]:
    return json.loads(_checked_file(Path(pin["path"]), str(pin["sha256"])).read_bytes())


def _require_zero(con: duckdb.DuckDBPyConnection, query: str, reason: str) -> None:
    if con.execute(f"SELECT 1 FROM ({query}) LIMIT 1").fetchone():
        raise ValueError(reason)


def _parse_verified_v1_manifest(
    manifest: Mapping[str, Any], *, public_dir: Path
) -> _LoadedPublicRelease:
    """Fail-closed parser for exact SHA-verified ``publication.v1.json`` bytes."""
    if not isinstance(manifest, Mapping):
        raise ValueError("publication.v1.json must be a JSON object")
    if manifest.get("schemaVersion") != "spicyentities.publication.v1":
        raise ValueError(
            f"Unsupported publication schemaVersion {manifest.get('schemaVersion')!r}; "
            f"expected 'spicyentities.publication.v1' or {PUBLICATION_V2_SCHEMA_VERSION!r}"
        )
    privacy = manifest.get("privacyAudit")
    if not isinstance(privacy, Mapping) or privacy.get("passed") is not True:
        raise ValueError("Fail-closed privacy refusal: publication.v1.json missing privacyAudit.passed == true")
    release_id = str(manifest.get("releaseId") or "")
    lock_sha256 = str(manifest.get("lockSha256") or "")
    published_at = str(manifest.get("publishedAt") or "")
    if not release_id or not is_hex64(lock_sha256) or not published_at:
        raise ValueError("publication.v1.json missing valid releaseId, lockSha256, or publishedAt")
    tables = manifest.get("tables")
    if not isinstance(tables, Mapping) or not tables:
        raise ValueError("publication.v1.json missing non-empty tables mapping")

    pdir = public_dir.resolve(strict=True)
    parsed_tables: dict[str, _GraphTablePin] = {}
    for name in _PUBLIC_TABLES_REQUIRED:
        entry = tables.get(name)
        if not isinstance(entry, Mapping):
            raise ValueError(f"Public publication missing required table: {name}")
        audience = str(entry.get("audience") or "")
        if audience != "publishable":
            raise ValueError(f"Not a public table in the selected release: {name}")
        rel_path = str(entry.get("path") or "")
        if not rel_path or rel_path.startswith("/") or ".." in Path(rel_path).parts:
            raise ValueError(f"{name}: unsafe relative path {rel_path!r}")
        local_path = (pdir / rel_path).resolve()
        if not local_path.is_relative_to(pdir):
            raise ValueError(f"{name}: path escapes public_dir: {rel_path!r}")
        t_sha = str(entry.get("sha256") or "")
        t_size = int(entry.get("size", entry.get("bytes", -1)))
        t_rows = int(entry.get("rows", -1))
        if not is_hex64(t_sha) or t_size < 0 or t_rows < 0:
            raise ValueError(f"{name}: invalid sha256, size, or rows in publication.v1.json")
        part = _GraphTablePartPin(
            part_id="single",
            local_path=local_path,
            sha256=t_sha,
            size=t_size,
            rows=t_rows,
            partition_values={},
        )
        parsed_tables[name] = _GraphTablePin(
            table_name=name,
            sha256=t_sha,
            size=t_size,
            rows=t_rows,
            audience=audience,
            parts=(part,),
            partition_keys=(),
            local_path=local_path,
        )
    return _LoadedPublicRelease(
        schema_version=str(manifest.get("schemaVersion") or "spicyentities.publication.v1"),
        release_id=release_id,
        lock_sha256=lock_sha256,
        published_at=published_at,
        tables=parsed_tables,
    )


def _register_public_release_v2_or_v1(
    con: duckdb.DuckDBPyConnection,
    *,
    publication_pin: Mapping[str, Any],
    expected_lock: str,
) -> tuple[str, str]:
    """Load public registry tables directly from exact SHA-verified bytes of ``publication_pin``."""
    pub_path = _checked_file(Path(publication_pin["path"]), str(publication_pin["sha256"]))
    manifest = json.loads(pub_path.read_bytes())
    if not isinstance(manifest, Mapping):
        raise ValueError("Publication manifest must be a JSON object")
    pub_dir = pub_path.parent.resolve(strict=True)
    if manifest.get("schemaVersion") == PUBLICATION_V2_SCHEMA_VERSION:
        loaded = _parse_local_publication_v2(manifest, public_dir=pub_dir)
    else:
        loaded = _parse_verified_v1_manifest(manifest, public_dir=pub_dir)
    if loaded.lock_sha256 != expected_lock or not expected_lock:
        raise ValueError("Incompatible registry lockSha256")
    for name in _PUBLIC_TABLES_REQUIRED:
        if name not in loaded.tables:
            raise ValueError(f"Public publication missing required table: {name}")
        entry = loaded.tables[name]
        if entry.audience != "publishable":
            raise ValueError(f"Not a public table in the selected release: {name}")
        tbl = _public_table(entry)
        con.register(name, tbl)
    return loaded.release_id, loaded.lock_sha256


def _register_appearances(
    con: duckdb.DuckDBPyConnection,
    *,
    release_id: str,
    lock_sha256: str,
    publication_sha: str,
    revisions: Mapping[str, Any] | None,
) -> None:
    if revisions is None:
        con.execute(
            "CREATE TEMP VIEW appearances AS "
            "SELECT NULL::VARCHAR AS witness_key, NULL::VARCHAR AS entity_id, "
            "NULL::VARCHAR AS reason WHERE FALSE"
        )
        return
    report = _read_pinned_json(revisions["coverage"])
    audit = report["registry"]
    if not (
        report["schema"] == "witness-coverage/1"
        and audit["publicationSha256"] == publication_sha
        and audit["lockSha256"] == lock_sha256
        and audit["releaseId"] == release_id
        and report["archives"][-1]["releaseId"] == revisions["archive"]
    ):
        raise ValueError("Revision audit does not cover this registry and archive")
    folder = Path(revisions["coverage"]["path"]).parent
    files = _read_pinned_json({"path": folder / "files.json", "sha256": revisions["filesSha256"]})
    app_path = _checked_file(folder / "appearances.parquet", files["appearances.parquet"])
    _register_parquet_glob_safe(con, "appearances", app_path)
    _require_zero(
        con,
        "SELECT witness_key FROM appearances GROUP BY 1 HAVING COUNT(*) <> 1 OR witness_key IS NULL",
        "Ambiguous revision lookup",
    )


def _register_passages(con: duckdb.DuckDBPyConnection, text_pin: Mapping[str, Any] | None) -> None:
    """Require exact parser version and body SHA-256 for UTF-8 BLOB passage verification."""
    if text_pin is None:
        con.execute(
            "CREATE TEMP VIEW bodies AS "
            "SELECT NULL::VARCHAR AS body_sha, NULL::VARCHAR AS original, "
            "NULL::VARCHAR AS text_sha256, NULL::VARCHAR AS parser_version WHERE FALSE"
        )
        return
    path = _checked_file(Path(text_pin["path"]), str(text_pin["sha256"]))
    _register_parquet_glob_safe(con, "body_source", path)
    parser_ver = text_pin.get("parser_version")
    if (
        not parser_ver
        or con.execute(
            """
            SELECT COUNT(*)
            FROM body_source
            WHERE parser_version IS DISTINCT FROM ?
               OR sha256(text) IS DISTINCT FROM text_sha256
               OR text IS NULL
            """,
            [parser_ver],
        ).fetchone()[0]
    ):
        raise ValueError("Stale parser or body digest")
    _require_zero(
        con,
        "SELECT body_sha FROM body_source GROUP BY 1 HAVING COUNT(*) <> 1",
        "Ambiguous text version",
    )
    con.execute(
        "CREATE TEMP VIEW bodies AS "
        "SELECT body_sha, text AS original, text_sha256, parser_version FROM body_source"
    )


def _register_claims_table(
    con: duckdb.DuckDBPyConnection, claims_path: Path, spec: Mapping[str, Any]
) -> None:
    _checked_file(claims_path, str(spec["sha256"]))
    expected_size = spec.get("size", spec.get("bytes"))
    if expected_size is not None and claims_path.stat().st_size != expected_size:
        raise ValueError(f"File size mismatch for {claims_path.name}")
    if "rows" in spec and pq.ParquetFile(claims_path).metadata.num_rows != spec["rows"]:
        raise ValueError(f"Row count mismatch for {claims_path.name}")
    _register_parquet_glob_safe(con, "claims", claims_path)


def _register_hold_tables(
    con: duckdb.DuckDBPyConnection,
    extra_held_witness_keys: frozenset[str] = frozenset(),
) -> None:
    held_keys = sorted(ALL_HELD_WITNESS_KEYS | extra_held_witness_keys)
    con.register(
        "held_witness_keys",
        pa.table({"witness_key": pa.array(held_keys, type=pa.string())}),
    )
    con.register(
        "disputed_ueis",
        pa.table({"uei": pa.array(sorted(DISPUTED_UEIS_SET), type=pa.string())}),
    )


def _compare_disclosures_sql(
    con: duckdb.DuckDBPyConnection,
    *,
    resolve: Callable[[str | None, str | None], OrgMatcherResult | None] | None,
    require_revision: bool,
) -> None:
    """Core Wave 0T hardened comparison SQL with BLOB byte-slicing & hearing-hold checks."""
    missing_rev_state = "held" if require_revision else "unverified"
    allowed_org_sys_sql = ", ".join(f"'{s}'" for s in ALLOWED_CT_ORG_SYSTEMS)
    con.execute(
        f"""
        CREATE TEMP VIEW orgs AS
        SELECT org_id, org_kind FROM organizations
        WHERE status = 'active' AND audience = 'publishable';

        -- Restrict org_anchors strictly to CT RELATIONSHIP_TYPES allowed object systems.
        CREATE TEMP VIEW org_anchors AS
        SELECT
            org_id,
            source_system AS anchor_system,
            source_identifier AS anchor_identifier
        FROM entity_identifiers
        WHERE entity_kind = 'organization'
          AND is_primary = TRUE
          AND valid_through IS NULL
          AND source_system IN ({allowed_org_sys_sql})
        QUALIFY COUNT(*) OVER (PARTITION BY org_id) = 1;

        -- Detect DISPUTED_HEARING_UEIS across ALL entity_identifiers (primary OR secondary!).
        CREATE TEMP VIEW disputed_org_ids AS
        SELECT DISTINCT i.org_id
        FROM entity_identifiers AS i
        JOIN disputed_ueis AS du ON du.uei = upper(trim(coalesce(i.source_identifier, '')))
        WHERE i.entity_kind = 'organization'
          AND i.source_system = 'sam'
          AND i.org_id IS NOT NULL;

        CREATE TEMP VIEW persons AS
        SELECT
            i.source_identifier AS witness_key,
            CASE WHEN COUNT(DISTINCT i.person_id) = 1 THEN MIN(i.person_id) END AS person_id
        FROM entity_identifiers AS i
        JOIN people AS p USING (person_id)
        WHERE i.source_system = 'ct_witness_appearance'
          AND p.status = 'active'
          AND p.audience = 'publishable'
        GROUP BY 1;

        CREATE TEMP TABLE selected AS
        SELECT
            c.claim_id,
            c.witness_key,
            c.body_sha,
            c.byte_start,
            c.byte_end,
            c.evidence_quote,
            c.claim_type,
            c.role,
            c.organization,
            c.normalized_organization,
            c.start_year,
            c.end_year,
            c.date_scope,
            c.as_of_date,
            c.spicyentities_org_id AS original_org_id,
            c.spicyentities_org_match_tier AS original_tier,
            p.person_id AS comparison_person_id,
            o.org_id AS active_org_id,
            oa.anchor_system AS active_org_system,
            oa.anchor_identifier AS active_org_identifier,
            b.text_sha256,
            b.parser_version,
            -- Wave 0T Fix #2: memory-safe DuckDB BLOB byte-slicing (1-indexed inclusive)!
            coalesce(
                b.original IS NOT NULL
                AND c.byte_start >= 0
                AND c.byte_end > c.byte_start
                AND octet_length(encode(b.original)) >= c.byte_end
                AND octet_length(encode(c.evidence_quote)) = (c.byte_end - c.byte_start)
                AND encode(b.original)[c.byte_start + 1 : c.byte_end] = encode(c.evidence_quote),
                FALSE
            ) AS passage_verified,
            (
                hw.witness_key IS NOT NULL
                OR d_act.org_id IS NOT NULL
            ) AS hearing_hold_blocked,
            CASE
                WHEN c.attachment_status IS DISTINCT FROM 'accepted_at_appearance' THEN 'unattached'
                WHEN hw.witness_key IS NOT NULL THEN 'held'
                WHEN p.person_id IS NULL THEN 'missing_or_ambiguous_person'
                WHEN a.witness_key IS NULL THEN '{missing_rev_state}'
                WHEN a.reason = 'verified' AND a.entity_id = p.person_id THEN 'verified'
                ELSE 'held'
            END AS appearance,
            a.reason AS revision_reason,
            CASE
                WHEN c.attachment_status IS DISTINCT FROM 'accepted_at_appearance'
                  OR hw.witness_key IS NOT NULL
                  OR (a.witness_key IS NULL AND '{missing_rev_state}' = 'held')
                  OR (a.witness_key IS NOT NULL AND NOT (a.reason = 'verified' AND a.entity_id = p.person_id))
                THEN NULL
                ELSE p.person_id
            END AS person_id
        FROM claims AS c
        LEFT JOIN persons AS p USING (witness_key)
        LEFT JOIN appearances AS a USING (witness_key)
        LEFT JOIN bodies AS b ON b.body_sha = c.body_sha
        LEFT JOIN orgs AS o ON o.org_id = c.spicyentities_org_id
        LEFT JOIN org_anchors AS oa ON oa.org_id = o.org_id
        LEFT JOIN held_witness_keys AS hw ON hw.witness_key = c.witness_key
        LEFT JOIN disputed_org_ids AS d_act ON d_act.org_id = o.org_id
        WHERE c.claim_type IN ('listed_affiliation', 'employment', 'fiduciary', 'represented_entity');
        """
    )

    suggestions: list[dict[str, str]] = []
    if resolve is not None:
        for claim_id, raw_org, norm_org in con.execute(
            """
            SELECT claim_id, organization, normalized_organization
            FROM selected
            WHERE person_id IS NOT NULL
              AND appearance NOT IN ('held', 'unattached')
              AND NOT hearing_hold_blocked
            ORDER BY claim_id
            """
        ).fetchall():
            match = resolve(raw_org, norm_org)
            if match is not None:
                suggestions.append({
                    "claim_id": str(claim_id),
                    "target": str(match.org_id),
                    "tier": str(match.match_tier),
                })

    con.register(
        "suggestions",
        pa.Table.from_pylist(
            suggestions,
            schema=pa.schema([
                pa.field("claim_id", pa.string()),
                pa.field("target", pa.string()),
                pa.field("tier", pa.string()),
            ]),
        ),
    )

    has_matcher_sql = "TRUE" if resolve is not None else "FALSE"
    con.execute(
        f"""
        CREATE TEMP VIEW comparison AS
        WITH prior AS (
            SELECT subject_entity_id AS person_id, object_entity_id AS org_id
            FROM projected_relationships
            WHERE audience = 'publishable' AND NOT conflict AND subject_kind = 'person'
            UNION
            SELECT object_entity_id AS person_id, subject_entity_id AS org_id
            FROM projected_relationships
            WHERE audience = 'publishable' AND NOT conflict AND object_kind = 'person'
        ),
        listing AS (
            SELECT
                r.subject_identifier AS witness_key,
                r.subject_entity_id AS person_id,
                list(DISTINCT o.org_id ORDER BY o.org_id) AS listing_orgs
            FROM projected_relationships AS r
            JOIN orgs AS o ON r.object_entity_id = o.org_id
            WHERE r.subject_system = 'ct_witness_appearance'
              AND r.audience = 'publishable'
              AND NOT r.conflict
              AND r.relationship_type = 'testified_representing'
            GROUP BY 1, 2
        ),
        assessed AS (
            SELECT
                c.* EXCLUDE (hearing_hold_blocked),
                (c.hearing_hold_blocked OR d_rep.org_id IS NOT NULL) AS hearing_hold_blocked,
                s.target AS replay_org_id,
                s.tier AS replay_tier,
                o.org_kind AS replay_kind,
                oa.anchor_system AS replay_org_system,
                oa.anchor_identifier AS replay_org_identifier,
                l.listing_orgs,
                (p.org_id IS NOT NULL) AS familiar_pair,
                coalesce(
                    c.date_scope = 'role_exact'
                    AND c.start_year IS NOT NULL
                    AND c.end_year IS NOT NULL
                    AND c.start_year <= c.end_year,
                    FALSE
                ) AS both_role_years,
                CASE
                    WHEN c.hearing_hold_blocked OR d_rep.org_id IS NOT NULL THEN 'hearing_hold'
                    WHEN c.comparison_person_id IS NULL THEN 'person_review'
                    WHEN c.appearance IN ('held', 'unattached') THEN 'appearance_review'
                    WHEN c.original_org_id IS NOT NULL AND c.active_org_id IS NULL THEN 'inactive_original'
                    WHEN s.target IS NOT NULL AND o.org_id IS NULL THEN 'invalid_target'
                    WHEN c.active_org_id IS NOT NULL AND s.target IS NULL AND {has_matcher_sql} THEN 'lost_match'
                    WHEN c.active_org_id IS NOT NULL AND s.target IS NOT NULL AND c.active_org_id <> s.target
                        THEN 'conflict'
                    WHEN c.active_org_id IS NOT NULL THEN 'reported'
                    WHEN s.target IS NOT NULL THEN 'candidate'
                    ELSE 'organization_review'
                END AS state
            FROM selected AS c
            LEFT JOIN suggestions AS s USING (claim_id)
            LEFT JOIN orgs AS o ON o.org_id = s.target
            LEFT JOIN org_anchors AS oa ON oa.org_id = o.org_id
            LEFT JOIN disputed_org_ids AS d_rep ON d_rep.org_id = s.target
            LEFT JOIN prior AS p ON c.person_id = p.person_id AND c.active_org_id = p.org_id
            LEFT JOIN listing AS l ON l.witness_key = c.witness_key AND l.person_id = c.person_id
        )
        SELECT
            *,
            (claim_type = 'employment' AND NOT both_role_years) AS missing_employment_period,
            (claim_type = 'employment' AND nullif(trim(coalesce(role, '')), '') IS NULL) AS missing_title
        FROM assessed
        """
    )


def reconcile_disclosures(
    *,
    pointer: Mapping[str, Any],
    claims: Path,
    publication: Mapping[str, Any],
    lock: str,
    matcher_version: str,
    matcher: Callable[[Path], Callable[[str | None, str | None], OrgMatcherResult | None]],
    revisions: Mapping[str, Any] | None = None,
    text_pin: Mapping[str, Any] | None = None,
    extra_held_witness_keys: frozenset[str] = frozenset(),
) -> DisclosureReview:
    """Hardened ``witness_roles.reconcile`` with v2 ``parts[]``, BLOB byte-slicing, and holds."""
    source = _read_pinned_json(pointer)
    if not (
        source.get("schema_version") == "witness-profiles-release@1"
        and source.get("release_id")
        and source.get("dataset") == "congressional-tech-witness-profiles"
        and source.get("audience") == "public"
        and (source.get("pii_audit") or {}).get("passed") is True
        and (source.get("pii_audit") or {}).get("pii_leaks_total") == 0
        and (source.get("join_key") or {}).get("spicyentities_scheme") == "ct_witness_appearance"
        and lock
        and matcher_version
    ):
        raise ValueError("Incompatible witness or registry release")

    pub_dir = Path(publication["path"]).parent
    con = _connect_duckdb()
    try:
        release_id, lock_sha = _register_public_release_v2_or_v1(
            con, publication_pin=publication, expected_lock=lock
        )
        _register_claims_table(con, claims, source["files"]["witness_career_claims.parquet"])
        _register_appearances(
            con,
            release_id=release_id,
            lock_sha256=lock_sha,
            publication_sha=str(publication["sha256"]),
            revisions=revisions,
        )
        _register_passages(con, text_pin)
        _register_hold_tables(con, extra_held_witness_keys=extra_held_witness_keys)
        _require_zero(
            con,
            """
            SELECT claim_id FROM claims GROUP BY 1 HAVING COUNT(*) <> 1 OR nullif(trim(claim_id), '') IS NULL
            UNION ALL
            SELECT claim_id FROM claims
            WHERE audience IS DISTINCT FROM 'public'
               OR NOT coalesce(regexp_full_match(body_sha, '^[0-9a-f]{64}$'), FALSE)
               OR nullif(trim(witness_key), '') IS NULL
               OR byte_start IS NULL OR byte_end IS NULL
               OR byte_start < 0 OR byte_end <= byte_start
               OR evidence_quote IS NULL
               OR octet_length(encode(evidence_quote)) <> (byte_end - byte_start)
            """,
            "Unsafe or untraceable claim",
        )
        _compare_disclosures_sql(con, resolve=matcher(pub_dir), require_revision=revisions is not None)
        rows = con.execute(
            """
            SELECT
                *,
                'private'::VARCHAR AS access_scope,
                ? AS claims_release,
                ? AS claims_sha256,
                ? AS registry_lock,
                ? AS revision_sha256,
                ? AS matcher_version
            FROM comparison
            ORDER BY claim_id
            """,
            [
                source["release_id"],
                source["files"]["witness_career_claims.parquet"]["sha256"],
                lock_sha,
                revisions["coverage"]["sha256"] if revisions else None,
                matcher_version,
            ],
        ).to_arrow_table()
    finally:
        con.close()

    return DisclosureReview(
        claims_release=source["release_id"],
        source_seed=source["join_key"]["spicyentities_seed"],
        registry_release=release_id,
        registry_lock=lock_sha,
        matcher_version=matcher_version,
        rows=rows,
    )


def _predicate_for_claim(claim_type: str) -> str:
    """Strictly separate the 3+1 predicates (Kill-List #7: hearing affiliation != employment!)."""
    mapping = {
        "listed_affiliation": "listed_affiliation_at_hearing",
        "represented_entity": "testified_representing",
        "employment": "employed_by",
        "fiduciary": "fiduciary_of",
    }
    if claim_type not in mapping:
        raise ValueError(f"Unsupported disclosure claim_type: {claim_type!r}")
    return mapping[claim_type]


@dataclass
class CtWitnessDisclosuresConnector:
    """Declarative connector for Congressional Tech witness disclosures with all 4 Wave 0T fixes."""

    claims_pin: ConnectorInputPin | None = None
    bodies_pin: ConnectorInputPin | None = None
    appearances_pin: ConnectorInputPin | None = None
    house_oath_pin: ConnectorInputPin | None = None
    publication_pin: Mapping[str, Any] | None = None
    expected_parser_version: str | None = None
    matcher_fn: Callable[[str | None, str | None], OrgMatcherResult | None] | None = None
    require_revision: bool = True
    name: str = "ct-witness-disclosures"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Public congressional witness career/affiliation disclosures only (zero financial "
                "disclosure / 5 U.S.C. 13107 data); enforces hearing_representation_holds.json, "
                "WITNESS_REVISION_HOLDS, DISPUTED_HEARING_UEIS, UTF-8 BLOB byte-slice trace checks, "
                "and strict 3-predicate separation (Kill-List #7)."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: _DEFAULT_VISUAL_REVIEW)
    lineage_entry_ref: str = "evaluation/lineage.md#ct-witness-disclosures"
    identifier_systems: tuple[str, ...] = (
        "ct_witness_appearance",
        "sam",
        "sec",
        "ipeds_unitid",
        "ipeds_system",
        "fdic_cert",
        "ror",
        "fec_committee",
        "federal_agencies",
        "house_committee",
        "courtlistener_court",
    )
    relationship_types: tuple[str, ...] = (
        "listed_affiliation_at_hearing",
        "testified_representing",
        "employed_by",
        "fiduciary_of",
    )
    asserters: tuple[str, ...] = (CT_DISCLOSURES_ASSERTER,)

    def _resolve_pins(
        self, ctx: ConnectorContext
    ) -> tuple[
        ConnectorInputPin,
        ConnectorInputPin | None,
        ConnectorInputPin | None,
        ConnectorInputPin | None,
    ]:
        claims_pin = self.claims_pin or ctx.input_pins.get("ct_claims")
        if claims_pin is None:
            raise ValueError("CtWitnessDisclosuresConnector requires 'ct_claims' ConnectorInputPin")
        bodies_pin = self.bodies_pin or ctx.input_pins.get("ct_bodies")
        appearances_pin = self.appearances_pin or ctx.input_pins.get("ct_appearances")
        house_oath_pin = self.house_oath_pin or ctx.input_pins.get("witness_review_house_oath")
        return claims_pin, bodies_pin, appearances_pin, house_oath_pin

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        claims_pin, bodies_pin, appearances_pin, house_oath_pin = self._resolve_pins(ctx)
        all_pins = [p for p in (claims_pin, bodies_pin, appearances_pin, house_oath_pin) if p is not None]
        for p in all_pins:
            verify_input_pin(p)

        if self.publication_pin is None:
            for req_tbl in ("linked/organizations", "linked/people", "linked/entity-identifiers"):
                if req_tbl not in ctx.base_tables:
                    raise ValueError(f"CtWitnessDisclosuresConnector requires base_tables[{req_tbl!r}]")

        extra_holds: set[str] = set()
        if house_oath_pin is not None:
            oath_doc = json.loads(house_oath_pin.path.read_bytes())
            if not isinstance(oath_doc, Mapping) or oath_doc.get("schema_version") != 1:
                raise ValueError(
                    f"Invalid house_oath_pin schema_version: {oath_doc.get('schema_version')!r} (expected 1)"
                )
            for item in oath_doc.get("corrections", ()):
                if item.get("testified") is False and item.get("witness_key"):
                    extra_holds.add(str(item["witness_key"]))

        claims_sha = claims_pin.sha256
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            if self.publication_pin is not None:
                expected_lock = str(self.publication_pin.get("lockSha256") or ctx.base_lock_sha256)
                _register_public_release_v2_or_v1(
                    con,
                    publication_pin=self.publication_pin,
                    expected_lock=expected_lock,
                )
            else:
                _register_parquet_glob_safe(con, "organizations", ctx.base_tables["linked/organizations"])
                _register_parquet_glob_safe(con, "people", ctx.base_tables["linked/people"])
                _register_parquet_glob_safe(
                    con, "entity_identifiers", ctx.base_tables["linked/entity-identifiers"]
                )
                if "answers/projected-relationships" in ctx.base_tables:
                    _register_parquet_glob_safe(
                        con, "projected_relationships", ctx.base_tables["answers/projected-relationships"]
                    )
                else:
                    con.execute(
                        """
                        CREATE TEMP VIEW projected_relationships AS
                        SELECT
                            NULL::VARCHAR AS subject_entity_id,
                            NULL::VARCHAR AS object_entity_id,
                            NULL::VARCHAR AS subject_kind,
                            NULL::VARCHAR AS object_kind,
                            NULL::VARCHAR AS subject_system,
                            NULL::VARCHAR AS subject_identifier,
                            NULL::VARCHAR AS relationship_type,
                            NULL::VARCHAR AS audience,
                            FALSE AS conflict
                        WHERE FALSE
                        """
                    )

            _register_parquet_glob_safe(con, "claims", claims_pin.path)
            _require_zero(
                con,
                """
                SELECT claim_id FROM claims GROUP BY 1 HAVING COUNT(*) <> 1 OR nullif(trim(claim_id), '') IS NULL
                UNION ALL
                SELECT claim_id FROM claims
                WHERE audience IS DISTINCT FROM 'public'
                   OR NOT coalesce(regexp_full_match(body_sha, '^[0-9a-f]{64}$'), FALSE)
                   OR nullif(trim(witness_key), '') IS NULL
                   OR byte_start IS NULL OR byte_end IS NULL
                   OR byte_start < 0 OR byte_end <= byte_start
                   OR evidence_quote IS NULL
                   OR octet_length(encode(evidence_quote)) <> (byte_end - byte_start)
                """,
                "Unsafe or untraceable CT disclosure claim",
            )

            if appearances_pin is not None:
                _register_parquet_glob_safe(con, "appearances", appearances_pin.path)
                _require_zero(
                    con,
                    "SELECT witness_key FROM appearances GROUP BY 1 HAVING COUNT(*) <> 1 OR witness_key IS NULL",
                    "Ambiguous revision lookup",
                )
            else:
                con.execute(
                    "CREATE TEMP VIEW appearances AS "
                    "SELECT NULL::VARCHAR AS witness_key, NULL::VARCHAR AS entity_id, "
                    "NULL::VARCHAR AS reason WHERE FALSE"
                )

            if bodies_pin is not None:
                _register_parquet_glob_safe(con, "body_source", bodies_pin.path)
                _require_zero(
                    con,
                    """
                    SELECT body_sha FROM body_source
                    WHERE text IS NULL
                       OR sha256(text) IS DISTINCT FROM text_sha256
                       OR nullif(trim(coalesce(parser_version, '')), '') IS NULL
                    """,
                    "Stale, missing parser_version, or corrupted passage body digest",
                )
                if self.expected_parser_version is not None:
                    mismatch_parser = int(
                        con.execute(
                            "SELECT COUNT(*) FROM body_source WHERE parser_version IS DISTINCT FROM ?",
                            [self.expected_parser_version],
                        ).fetchone()[0]
                    )
                    if mismatch_parser > 0:
                        raise ValueError(
                            f"Stale parser_version in bodies_pin ({mismatch_parser} row(s) != "
                            f"{self.expected_parser_version!r})"
                        )
                _require_zero(
                    con,
                    "SELECT body_sha FROM body_source GROUP BY 1 HAVING COUNT(*) <> 1",
                    "Ambiguous body_sha in passage bodies",
                )
                con.execute(
                    "CREATE TEMP VIEW bodies AS "
                    "SELECT body_sha, text AS original, text_sha256, parser_version FROM body_source"
                )
            else:
                con.execute(
                    "CREATE TEMP VIEW bodies AS "
                    "SELECT NULL::VARCHAR AS body_sha, NULL::VARCHAR AS original, "
                    "NULL::VARCHAR AS text_sha256, NULL::VARCHAR AS parser_version WHERE FALSE"
                )

            _register_hold_tables(con, extra_held_witness_keys=frozenset(extra_holds))
            _compare_disclosures_sql(
                con,
                resolve=self.matcher_fn,
                require_revision=self.require_revision,
            )

            rows = con.execute(
                """
                SELECT
                    claim_id,
                    witness_key,
                    body_sha,
                    byte_start,
                    byte_end,
                    claim_type,
                    role,
                    organization,
                    start_year,
                    end_year,
                    date_scope,
                    as_of_date,
                    active_org_id,
                    active_org_system,
                    active_org_identifier,
                    replay_org_id,
                    replay_org_system,
                    replay_org_identifier,
                    replay_tier,
                    passage_verified,
                    hearing_hold_blocked,
                    appearance,
                    state,
                    both_role_years,
                    missing_employment_period
                FROM comparison
                ORDER BY claim_id
                """
            ).fetchall()
        finally:
            con.close()

        rel_rows: list[dict[str, Any]] = []
        queue_rows: list[dict[str, Any]] = []
        episode_index_by_key: dict[tuple[str, str, str, date], int] = {}

        for (
            claim_id,
            witness_key,
            body_sha,
            byte_start,
            byte_end,
            claim_type,
            role,
            organization,
            start_year,
            end_year,
            date_scope,
            as_of_date,
            active_org_id,
            active_org_system,
            active_org_identifier,
            replay_org_id,
            replay_org_system,
            replay_org_identifier,
            replay_tier,
            passage_verified,
            hearing_hold_blocked,
            appearance,
            state,
            both_role_years,
            missing_employment_period,
        ) in rows:
            locator_payload = {
                "body_sha": body_sha,
                "byte_end": int(byte_end),
                "byte_start": int(byte_start),
                "claim_id": claim_id,
                "claim_type": claim_type,
            }
            locator = (
                f"congressional-tech:witness_career_claims@sha256:{claims_sha}#"
                + json.dumps(locator_payload, sort_keys=True, separators=(",", ":"))
            )

            org_text = str(organization or "")
            role_text = str(role or "")
            norm_org = normalize_org_label(org_text)
            confirmed_entry = HEARING_CONFIRMED_PARTIES.get(str(witness_key))
            confirmed_target_matches = (
                confirmed_entry is not None
                and active_org_system == confirmed_entry[1]
                and active_org_identifier == confirmed_entry[2]
            )
            role_blocked = (
                claim_type in ("listed_affiliation", "represented_entity")
                and (unsupported_role(role_text, org_text) or norm_org in AMBIGUOUS_LABELS)
                and not confirmed_target_matches
            )

            # Validate start_year / end_year bounds across ALL 4 predicates (no inverted or out-of-range years!).
            invalid_date_range = False
            if start_year is not None and not (_MIN_VALID_YEAR <= int(start_year) <= _MAX_VALID_YEAR):
                invalid_date_range = True
            if end_year is not None and not (_MIN_VALID_YEAR <= int(end_year) <= _MAX_VALID_YEAR):
                invalid_date_range = True
            if start_year is not None and end_year is not None and int(start_year) > int(end_year):
                invalid_date_range = True
            if start_year is None and end_year is not None:
                invalid_date_range = True

            # Determine if this claim qualifies to emit a verified relationship edge.
            can_emit_edge = (
                state == "reported"
                and appearance == "verified"
                and bool(passage_verified)
                and not bool(hearing_hold_blocked)
                and not role_blocked
                and not invalid_date_range
                and active_org_system is not None
                and active_org_identifier is not None
                and not bool(missing_employment_period)
            )

            if can_emit_edge:
                predicate = _predicate_for_claim(str(claim_type))
                if predicate == "employed_by":
                    # Kill-List #7 double-guard: employed_by strictly requires role_exact + both years!
                    if not both_role_years or start_year is None or end_year is None:
                        can_emit_edge = False
                    else:
                        valid_from = date(int(start_year), 1, 1)
                        valid_through: date | None = date(int(end_year), 12, 31)
                        validity_basis = "stated"
                else:
                    if start_year is not None:
                        valid_from = date(int(start_year), 1, 1)
                        valid_through = date(int(end_year), 12, 31) if end_year is not None else None
                        validity_basis = "stated" if end_year is not None else "observed_span"
                    else:
                        obs_day = (
                            as_of_date
                            if isinstance(as_of_date, date)
                            else (
                                date.fromisoformat(str(as_of_date)[:10])
                                if as_of_date
                                else ctx.as_of
                            )
                        )
                        valid_from = obs_day
                        valid_through = obs_day
                        validity_basis = "observed_span"

            if can_emit_edge:
                obs_day = (
                    as_of_date
                    if isinstance(as_of_date, date)
                    else (date.fromisoformat(str(as_of_date)[:10]) if as_of_date else ctx.as_of)
                )
                ep_key = (
                    str(witness_key),
                    predicate,
                    f"{active_org_system}:{active_org_identifier}",
                    valid_from,
                )
                if ep_key in episode_index_by_key:
                    existing = rel_rows[episode_index_by_key[ep_key]]
                    existing["observation_count"] += 1
                    if valid_through is not None and (
                        existing["valid_through"] is None or valid_through > existing["valid_through"]
                    ):
                        existing["valid_through"] = valid_through
                    existing["first_observed_on"] = min(existing["first_observed_on"], valid_from, obs_day)
                    existing["last_observed_on"] = max(
                        existing["last_observed_on"], valid_through or obs_day, obs_day
                    )
                    continue
                episode_index_by_key[ep_key] = len(rel_rows)
                rel_rows.append({
                    "relationship_type": predicate,
                    "subject_kind": "person",
                    "subject_system": "ct_witness_appearance",
                    "subject_identifier": str(witness_key),
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": str(active_org_system),
                    "object_identifier": str(active_org_identifier),
                    "object_mention_text": None,
                    "valid_from": valid_from,
                    "valid_through": valid_through,
                    "validity_basis": validity_basis,
                    "first_observed_on": min(valid_from, obs_day),
                    "last_observed_on": max(valid_through or obs_day, obs_day),
                    "observation_count": 1,
                    "role_detail": role_text.strip() or None,
                    "asserted_by": CT_DISCLOSURES_ASSERTER,
                    "method_version": CT_DISCLOSURES_METHOD,
                    "evidence_locator": locator,
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": claims_sha,
                })
                continue

            # Otherwise route cleanly into review_queue with explicit reason.
            if hearing_hold_blocked:
                reason = "Held by hearing_representation_holds.json, WITNESS_REVISION_HOLDS, or DISPUTED_HEARING_UEIS"
                category = "ct-disclosure-hearing-hold"
            elif role_blocked:
                reason = "Unsupported role or ambiguous hearing label per hearing_representation.py"
                category = "ct-disclosure-hearing-hold"
            elif invalid_date_range:
                reason = f"Inverted or out-of-range start_year={start_year}/end_year={end_year} held"
                category = "ct-disclosure-invalid-dates"
            elif missing_employment_period:
                reason = "dated_employment_gap: employment claim lacks role_exact start_year/end_year (Kill #7)"
                category = "ct-disclosure-dated-employment-gap"
            elif not passage_verified:
                reason = "UTF-8 BLOB byte-slice passage check did not verify evidence_quote"
                category = "ct-disclosure-passage-unverified"
            elif state == "candidate":
                reason = f"Org-matcher proposal ({replay_tier or 'matcher'}) requires audit before landing"
                category = "ct-disclosure-matcher-proposal"
            elif state == "reported" and (active_org_system is None or active_org_identifier is None):
                reason = "Resolved organization anchor is outside CT RELATIONSHIP_TYPES allowed systems"
                category = "ct-disclosure-unverified-held"
            else:
                reason = f"Disclosure claim state={state}, appearance={appearance} held for review"
                category = "ct-disclosure-unverified-held"

            right_sys = (
                str(replay_org_system)
                if state == "candidate" and replay_org_system
                else (str(active_org_system) if active_org_system else None)
            )
            right_id = (
                str(replay_org_identifier)
                if state == "candidate" and replay_org_identifier
                else (str(active_org_identifier) if active_org_identifier else None)
            )
            queue_rows.append({
                "record_kind": "review_queue",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": str(witness_key),
                "right_source_system": right_sys,
                "right_source_identifier": right_id,
                "verdict_or_proposed": "positive" if state == "candidate" else "hold",
                "evidence_grade": None,
                "method_version": CT_DISCLOSURES_METHOD,
                "actor": CT_DISCLOSURES_ACTOR,
                "created_at": created_at,
                "retracted_at": None,
                "rationale_or_detail": (
                    f"claim_id={claim_id} type={claim_type} org={org_text!r} "
                    f"state={state} appearance={appearance} passage_verified={bool(passage_verified)}"
                ),
                "audience": "internal_evidence_only",
                "category": category,
                "reason": reason,
                "locator": locator,
                "disposition": "held",
                "ruling": CT_DISCLOSURES_QUEUE_RULING,
                "source_sha256": claims_sha,
            })

        rel_claim = (
            pa.Table.from_pylist(rel_rows, schema=REL_CLAIM_SCHEMA)
            if rel_rows
            else REL_CLAIM_SCHEMA.empty_table()
        )
        judgement_or_queue = (
            pa.Table.from_pylist(queue_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if queue_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        output = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel_claim,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=judgement_or_queue,
            source_pins=tuple(all_pins),
        )
        validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label=f"{self.name}.entity_obs")
        validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label=f"{self.name}.id_claim")
        validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label=f"{self.name}.rel_claim")
        validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label=f"{self.name}.label_claim")
        validate_arrow_table_schema(
            output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label=f"{self.name}.judgement_or_queue"
        )
        return output


__all__ = [
    "ALL_HELD_WITNESS_KEYS",
    "ALLOWED_CLAIM_TYPES",
    "CT_DISCLOSURES_ACTOR",
    "CT_DISCLOSURES_ASSERTER",
    "CT_DISCLOSURES_METHOD",
    "CT_DISCLOSURES_QUEUE_RULING",
    "DISPUTED_UEIS_SET",
    "CtWitnessDisclosuresConnector",
    "DisclosureReview",
    "OrgMatcherResult",
    "reconcile_disclosures",
]
