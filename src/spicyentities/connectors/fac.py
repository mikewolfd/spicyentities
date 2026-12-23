"""Federal Audit Clearinghouse (FAC) 2025 single-audit bridge connector (`ss-4gai`).

Reconciles retained FAC ``general.csv`` submissions against active publishable
organizations in the frozen base snapshot:

- Attaches corroborated auditee EINs strictly as non-primary ``id_claim``
  attributes (``is_primary=False``) onto existing ``sam`` entities (up to
  31,324 missing EINs). **EIN is NEVER a merge key.**
- Proposes split-profile reconciliations (up to 1,331 IPEDS vs SAM splits) via
  ``judgement_or_queue`` ONLY when backed by 1:1 corroborated UEI + normalized
  name + US state + EIN alignment across ``sam`` and ``ipeds_unitid`` anchors.
- Enforces all FAC guards from ``acquisitions/fac.py`` and ``plans/fac-nic.md``:
  1. Excludes nonpublic (``is_public != 't'``) and superseded
     (``resubmission_status != 'most_recent'``) reports;
  2. Drops self-audits (``auditor_ein == auditee_ein``) and never attaches
     auditors or secondary auditors;
  3. Never Cartesian-joins multi-UEI or multi-EIN companion rows
     (``is_multiple_eins`` / ``is_additional_ueis`` != explicit false -> held
     in ``review_queue``);
  4. Never merges on bare EIN (shared EIN without corroborated name+state 1:1
     alignment routes strictly to ``review_queue``).
"""

from __future__ import annotations

import csv
import io
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
from refspec.spicyentities.keys import EinKey, KeyErrorDiagnostic, UeiKey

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
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.nonprofit_review import _BRIDGE_MACROS

REQUIRED_FAC_COLUMNS: tuple[str, ...] = (
    "report_id",
    "audit_year",
    "fac_accepted_date",
    "fy_start_date",
    "fy_end_date",
    "auditee_uei",
    "auditee_ein",
    "auditor_ein",
    "is_public",
    "resubmission_status",
    "resubmission_version",
    "is_multiple_eins",
    "is_additional_ueis",
    "is_secondary_auditors",
)

OPTIONAL_FAC_COLUMNS: tuple[str, ...] = (
    "auditee_name",
    "auditee_state",
    "auditor_name",
)

_EXPLICIT_FALSE_VALUES: frozenset[str] = frozenset({"no", "f", "false", "n", "0"})
_PLACEHOLDER_EINS: frozenset[str] = frozenset({
    "000000000",
    "111111111",
    "222222222",
    "333333333",
    "444444444",
    "555555555",
    "666666666",
    "777777777",
    "888888888",
    "999999999",
    "123456789",
    "987654321",
    "012345678",
    "999999901",
    "999999902",
})

FAC_METHOD_EIN = "fac-auditee-ein@v1"
FAC_METHOD_SPLIT = "fac-split-reconcile@v1"
FAC_QUEUE_RULING = "fac-multi-id-held"
FAC_ACTOR = "connector:fac-single-audits@1.0.0"

_DEFAULT_VISUAL_REVIEW = RawVisualReviewRef(
    ticket_id="ss-4gai",
    review_doc_path="evaluation/visual-reviews/fac-2025-single-audits.md",
    original_path="raw/fac/2025/general.csv",
    original_sha256="0" * 64,
    locator_or_page="general.csv#row=2",
    viewed_image_path="evaluation/visual-reviews/fac-2025-general-sample.png",
    sample_limits=(
        "Pending 2-INT attachment of pinned FAC 2025 general.csv SHA-256 and rendered visual review "
        "covering public/most_recent filtering, self-audit EIN collisions, multi-UEI/multi-EIN "
        "companion flags, and IPEDS/SAM split profiles (see plans/fac-nic.md)."
    ),
    disposition="unresolved_gap",
)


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


def _is_valid_non_placeholder_ein(raw: str) -> bool:
    cleaned = raw.strip()
    if cleaned in _PLACEHOLDER_EINS:
        return False
    if len(cleaned) == 9 and len(set(cleaned)) == 1:
        return False
    if len(cleaned) == 9 and cleaned.endswith("00000000"):
        return False
    try:
        return EinKey.parse(cleaned).canonical_id == cleaned
    except KeyErrorDiagnostic:
        return False


def _is_valid_uei(raw: str) -> bool:
    cleaned = raw.strip()
    try:
        return UeiKey.parse(cleaned).canonical_id == cleaned
    except KeyErrorDiagnostic:
        return False


def _is_explicit_false(value: str | None) -> bool:
    return (value or "").strip().lower() in _EXPLICIT_FALSE_VALUES


def _parse_fac_general_csv(path: Path) -> tuple[pa.Table, dict[str, int]]:
    """Parse verified FAC general.csv enforcing public/most_recent and exact column contract."""
    payload = path.read_bytes()
    reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
    header = reader.fieldnames or []
    if len(set(header)) != len(header) or set(REQUIRED_FAC_COLUMNS) - set(header):
        missing = sorted(set(REQUIRED_FAC_COLUMNS) - set(header))
        raise ValueError(f"Missing or duplicate FAC general.csv columns: missing={missing}")

    counts: dict[str, int] = {
        "nonpublic_or_unknown": 0,
        "superseded_or_unknown": 0,
        "current_public": 0,
    }
    rows: list[dict[str, Any]] = []
    seen_reports: set[str] = set()

    for record_num, row in enumerate(reader, start=2):
        if None in row or None in row.values():
            raise ValueError(f"Wrong FAC field count at record {record_num}")
        if row["is_public"].strip().lower() != "t":
            counts["nonpublic_or_unknown"] += 1
            continue
        if row["resubmission_status"].strip() != "most_recent":
            counts["superseded_or_unknown"] += 1
            continue
        report_id = row["report_id"].strip()
        if not report_id or report_id in seen_reports:
            raise ValueError(f"Missing or duplicate current public report_id at record {record_num}")
        seen_reports.add(report_id)

        auditee_uei = row["auditee_uei"].strip().upper()
        auditee_ein = row["auditee_ein"].strip()
        auditor_ein = row["auditor_ein"].strip()
        is_multi = not (
            _is_explicit_false(row["is_multiple_eins"])
            and _is_explicit_false(row["is_additional_ueis"])
        )
        is_self_audit = bool(auditee_ein) and auditee_ein == auditor_ein

        rows.append({
            "report_id": report_id,
            "audit_year": row["audit_year"].strip(),
            "fac_accepted_date": row["fac_accepted_date"].strip(),
            "fy_start_date": row["fy_start_date"].strip(),
            "fy_end_date": row["fy_end_date"].strip(),
            "auditee_uei": auditee_uei,
            "auditee_ein": auditee_ein,
            "auditor_ein": auditor_ein,
            "auditee_name": (row.get("auditee_name") or "").strip(),
            "auditee_state": (row.get("auditee_state") or "").strip().upper(),
            "resubmission_version": row["resubmission_version"].strip(),
            "is_secondary_auditors": row["is_secondary_auditors"].strip(),
            "is_multi_id": is_multi,
            "is_self_audit": is_self_audit,
            "valid_uei": _is_valid_uei(auditee_uei),
            "valid_ein": _is_valid_non_placeholder_ein(auditee_ein),
            "source_record": record_num,
        })

    counts["current_public"] = len(rows)
    schema = pa.schema([
        pa.field("report_id", pa.string()),
        pa.field("audit_year", pa.string()),
        pa.field("fac_accepted_date", pa.string()),
        pa.field("fy_start_date", pa.string()),
        pa.field("fy_end_date", pa.string()),
        pa.field("auditee_uei", pa.string()),
        pa.field("auditee_ein", pa.string()),
        pa.field("auditor_ein", pa.string()),
        pa.field("auditee_name", pa.string()),
        pa.field("auditee_state", pa.string()),
        pa.field("resubmission_version", pa.string()),
        pa.field("is_secondary_auditors", pa.string()),
        pa.field("is_multi_id", pa.bool_()),
        pa.field("is_self_audit", pa.bool_()),
        pa.field("valid_uei", pa.bool_()),
        pa.field("valid_ein", pa.bool_()),
        pa.field("source_record", pa.int64()),
    ])
    return pa.Table.from_pylist(rows, schema=schema), counts


@dataclass
class FacSingleAuditConnector:
    """Declarative connector for FAC 2025 single-audit EIN attachment and IPEDS/SAM split closure."""

    general_pin: ConnectorInputPin | None = None
    name: str = "fac-single-audits"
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
                "Public most_recent FAC Single Audit reports only; excludes nonpublic/superseded "
                "filings, drops self-audits and auditors, holds multi-UEI/multi-EIN companion rows, "
                "and never merges on bare EIN."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: _DEFAULT_VISUAL_REVIEW)
    lineage_entry_ref: str = "evaluation/lineage.md#fac-2025-single-audits"
    identifier_systems: tuple[str, ...] = ("sam", "ipeds_unitid", "ein")
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def _resolve_pin(self, ctx: ConnectorContext) -> ConnectorInputPin:
        pin = self.general_pin or ctx.input_pins.get("fac_general")
        if pin is None:
            raise ValueError("FacSingleAuditConnector requires 'fac_general' ConnectorInputPin")
        return pin

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        pin = self._resolve_pin(ctx)
        actual_sha, _ = verify_input_pin(pin)

        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if orgs_path is None or ids_path is None:
            raise ValueError(
                "FacSingleAuditConnector requires base_tables['linked/organizations'] "
                "and base_tables['linked/entity-identifiers']"
            )
        labels_path = ctx.base_tables.get("linked/entity-labels")

        reports_tbl, _counts = _parse_fac_general_csv(pin.path)
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            con.execute(_BRIDGE_MACROS)
            _register_parquet_glob_safe(con, "base_orgs", orgs_path)
            _register_parquet_glob_safe(con, "base_ids", ids_path)
            if labels_path is not None and labels_path.exists():
                _register_parquet_glob_safe(con, "base_labels", labels_path)
            else:
                con.execute(
                    "CREATE TEMP VIEW base_labels AS "
                    "SELECT NULL::VARCHAR AS entity_kind, NULL::VARCHAR AS entity_id, "
                    "NULL::VARCHAR AS label_kind, NULL::VARCHAR AS label WHERE FALSE"
                )
            con.register("fac_reports", reports_tbl)

            con.execute(
                """
                CREATE TEMP TABLE valid_base_ids AS
                SELECT source_system, source_identifier, org_id, is_primary
                FROM base_ids
                WHERE entity_kind = 'organization'
                  AND source_system IN ('sam', 'ipeds_unitid', 'ein')
                  AND (valid_from IS NULL OR valid_from <= $as_of)
                  AND (valid_through IS NULL OR valid_through >= $as_of)
                """,
                {"as_of": ctx.as_of},
            )
            con.execute(
                """
                CREATE TEMP TABLE sam_owners AS
                SELECT source_identifier AS uei,
                       COUNT(DISTINCT org_id) AS org_count,
                       MIN(org_id) AS org_id
                FROM valid_base_ids
                WHERE source_system = 'sam'
                GROUP BY source_identifier;

                CREATE TEMP TABLE existing_org_eins AS
                SELECT org_id,
                       COUNT(DISTINCT source_identifier) AS ein_count,
                       MIN(source_identifier) AS ein
                FROM valid_base_ids
                WHERE source_system = 'ein'
                GROUP BY org_id;

                CREATE TEMP TABLE ein_owners AS
                SELECT source_identifier AS ein, list(DISTINCT org_id) AS owner_orgs
                FROM valid_base_ids
                WHERE source_system = 'ein'
                GROUP BY source_identifier;

                -- Count reported_ein_count across ALL current public reports for each UEI
                -- (including multi-ID and self-audit reports) so conflicting EINs cannot hide!
                CREATE TEMP TABLE fac_uei_ein_counts AS
                SELECT auditee_uei,
                       COUNT(DISTINCT auditee_ein) AS reported_ein_count
                FROM fac_reports
                WHERE valid_uei AND valid_ein
                GROUP BY auditee_uei;

                -- Detect batch shared-EIN collisions across distinct SAM UEIs.
                CREATE TEMP TABLE batch_ein_counts AS
                SELECT auditee_ein AS ein,
                       COUNT(DISTINCT auditee_uei) AS distinct_target_ueis
                FROM fac_reports
                WHERE valid_uei AND valid_ein
                GROUP BY auditee_ein;
                """
            )
            con.execute(
                """
                CREATE TEMP TABLE screened AS
                SELECT
                    r.report_id,
                    r.source_record,
                    r.auditee_uei,
                    r.auditee_ein,
                    r.auditor_ein,
                    r.auditee_name,
                    r.auditee_state,
                    try_cast(r.fy_start_date AS DATE) AS fy_start,
                    try_cast(r.fy_end_date AS DATE) AS fy_end,
                    try_cast(r.fac_accepted_date AS DATE) AS accepted_on,
                    r.is_multi_id,
                    r.is_self_audit,
                    u.org_id AS sam_org_id,
                    o.canonical_name AS sam_canonical_name,
                    upper(trim(coalesce(o.state, ''))) AS sam_state,
                    t.ein AS existing_ein,
                    (eo.ein IS NOT NULL AND (u.org_id IS NULL OR NOT list_contains(eo.owner_orgs, u.org_id)))
                        AS ein_held_by_other_org,
                    coalesce(bec.distinct_target_ueis, 0) AS batch_uei_count,
                    CASE
                        WHEN r.is_multi_id THEN 'multi_id_held'
                        WHEN r.is_self_audit THEN 'self_audit_held'
                        WHEN NOT r.valid_uei OR NOT r.valid_ein THEN 'invalid_identifier'
                        WHEN (try_cast(r.fy_start_date AS DATE) <= try_cast(r.fy_end_date AS DATE)
                              AND try_cast(r.fy_end_date AS DATE) <= try_cast(r.fac_accepted_date AS DATE)
                              AND try_cast(r.fac_accepted_date AS DATE) <= $as_of) IS NOT TRUE THEN 'date_review'
                        WHEN c.reported_ein_count IS DISTINCT FROM 1 THEN 'inconsistent_reported_ein'
                        WHEN u.org_count IS NULL THEN 'uei_unmatched'
                        WHEN u.org_count <> 1 THEN 'uei_ambiguous'
                        WHEN (o.status = 'active' AND o.audience = 'publishable') IS NOT TRUE THEN 'catalog_restricted'
                        WHEN t.ein_count > 1 OR (t.ein IS NOT NULL AND t.ein <> r.auditee_ein) THEN 'catalog_ein_conflict'
                        WHEN t.ein = r.auditee_ein THEN 'already_attached'
                        ELSE 'attach_ein'
                    END AS outcome
                FROM fac_reports AS r
                LEFT JOIN fac_uei_ein_counts AS c ON c.auditee_uei = r.auditee_uei
                LEFT JOIN batch_ein_counts AS bec ON bec.ein = r.auditee_ein
                LEFT JOIN sam_owners AS u ON u.uei = r.auditee_uei
                LEFT JOIN base_orgs AS o ON o.org_id = u.org_id
                LEFT JOIN existing_org_eins AS t ON t.org_id = u.org_id
                LEFT JOIN ein_owners AS eo ON eo.ein = r.auditee_ein
                """,
                {"as_of": ctx.as_of},
            )

            # 1) Corroborated non-merge EIN attachments onto existing active publishable SAM entities
            #    (blocking EINs already owned by a distinct org or claimed by > 1 SAM UEI in the batch!).
            id_claim_tbl = con.execute(
                """
                WITH grouped AS (
                    SELECT
                        auditee_uei,
                        auditee_ein,
                        MIN(fy_start) AS valid_from,
                        MAX(fy_end) AS valid_through,
                        arg_min(report_id, source_record) AS first_report_id,
                        MIN(source_record) AS first_record
                    FROM screened
                    WHERE outcome = 'attach_ein'
                      AND NOT ein_held_by_other_org
                      AND batch_uei_count = 1
                    GROUP BY auditee_uei, auditee_ein
                )
                SELECT
                    'organization'::VARCHAR AS entity_kind,
                    'sam'::VARCHAR AS anchor_system,
                    auditee_uei::VARCHAR AS anchor_identifier,
                    'ein'::VARCHAR AS source_system,
                    auditee_ein::VARCHAR AS source_identifier,
                    FALSE::BOOLEAN AS is_primary,
                    CAST(valid_from AS DATE) AS valid_from,
                    CAST(valid_through AS DATE) AS valid_through,
                    'publishable'::VARCHAR AS audience,
                    'E3'::VARCHAR AS evidence_grade,
                    $method_ein::VARCHAR AS method_version,
                    $sha::VARCHAR AS source_sha256,
                    ('fac:general@sha256:' || $sha || '#' || to_json(struct_pack(
                        record := first_record,
                        report_id := first_report_id
                    ))::VARCHAR)::VARCHAR AS evidence_locator
                FROM grouped
                ORDER BY auditee_uei, auditee_ein
                """,
                {"method_ein": FAC_METHOD_EIN, "sha": actual_sha},
            ).to_arrow_table()

            # 2) IPEDS vs SAM split-profile reconciliation (corroborated UEI + name + state + EIN;
            #    NEVER bare EIN merge!).
            con.execute(
                """
                CREATE TEMP TABLE clean_fac_sam AS
                SELECT
                    sam_org_id,
                    auditee_uei,
                    auditee_ein,
                    sam_canonical_name,
                    sam_state,
                    arg_max(auditee_name, fy_end) AS fac_auditee_name,
                    arg_max(auditee_state, fy_end) AS fac_auditee_state,
                    arg_min(report_id, source_record) AS rep_report_id,
                    MIN(source_record) AS rep_record
                FROM screened
                WHERE outcome IN ('attach_ein', 'already_attached')
                GROUP BY sam_org_id, auditee_uei, auditee_ein, sam_canonical_name, sam_state;

                CREATE TEMP TABLE org_name_keys AS
                SELECT o.org_id, bridge_key(o.canonical_name) AS name_key
                FROM base_orgs AS o
                WHERE o.status = 'active' AND o.audience = 'publishable'
                  AND bridge_key(o.canonical_name) <> ''
                UNION
                SELECT l.entity_id AS org_id, bridge_key(l.label) AS name_key
                FROM base_labels AS l
                JOIN base_orgs AS o ON o.org_id = l.entity_id
                WHERE l.entity_kind = 'organization'
                  AND o.status = 'active' AND o.audience = 'publishable'
                  AND bridge_key(l.label) <> '';

                CREATE TEMP TABLE ipeds_candidates AS
                SELECT DISTINCT
                    f.sam_org_id,
                    f.auditee_uei,
                    f.auditee_ein,
                    f.sam_canonical_name,
                    f.sam_state,
                    f.fac_auditee_name,
                    f.fac_auditee_state,
                    f.rep_report_id,
                    f.rep_record,
                    ip_id.org_id AS ipeds_org_id,
                    ip_id.source_identifier AS ipeds_unitid,
                    ip_org.canonical_name AS ipeds_canonical_name,
                    upper(trim(coalesce(ip_org.state, ''))) AS ipeds_state,
                    EXISTS (
                        SELECT 1
                        FROM org_name_keys AS ks
                        JOIN org_name_keys AS ki ON ki.name_key = ks.name_key
                        WHERE ks.org_id = f.sam_org_id AND ki.org_id = ip_id.org_id
                    ) AS name_aligned,
                    (
                        f.fac_auditee_name = ''
                        OR EXISTS (
                            SELECT 1 FROM org_name_keys AS ki
                            WHERE ki.org_id = ip_id.org_id
                              AND ki.name_key = bridge_key(f.fac_auditee_name)
                        )
                    ) AS fac_name_aligned,
                    (
                        f.sam_state <> ''
                        AND upper(trim(coalesce(ip_org.state, ''))) = f.sam_state
                        AND (f.fac_auditee_state = '' OR f.fac_auditee_state = f.sam_state)
                    ) AS state_aligned,
                    EXISTS (
                        SELECT 1 FROM valid_base_ids AS x
                        WHERE x.org_id = f.sam_org_id
                          AND x.source_system = 'ipeds_unitid'
                          AND x.source_identifier <> ip_id.source_identifier
                    ) AS sam_has_conflicting_ipeds,
                    EXISTS (
                        SELECT 1 FROM valid_base_ids AS x
                        WHERE x.org_id = ip_id.org_id
                          AND x.source_system = 'sam'
                          AND x.source_identifier <> f.auditee_uei
                    ) AS ipeds_has_conflicting_sam
                FROM clean_fac_sam AS f
                JOIN valid_base_ids AS ein_id
                  ON ein_id.source_system = 'ein'
                 AND ein_id.source_identifier = f.auditee_ein
                 AND ein_id.org_id <> f.sam_org_id
                JOIN valid_base_ids AS ip_id
                  ON ip_id.org_id = ein_id.org_id
                 AND ip_id.source_system = 'ipeds_unitid'
                JOIN base_orgs AS ip_org
                  ON ip_org.org_id = ip_id.org_id
                 AND ip_org.status = 'active'
                 AND ip_org.audience = 'publishable';

                CREATE TEMP TABLE scored_splits AS
                SELECT
                    *,
                    COUNT(DISTINCT ipeds_org_id) OVER (PARTITION BY sam_org_id) AS ipeds_per_sam,
                    COUNT(DISTINCT sam_org_id) OVER (PARTITION BY ipeds_org_id) AS sam_per_ipeds
                FROM ipeds_candidates;
                """
            )

            # Corroborated 1:1 split proposals -> positive judgements (left=sam, right=ipeds_unitid;
            # EIN NEVER appears as a judgement endpoint; conflicting existing once_per_entity IDs blocked!).
            split_judgements_tbl = con.execute(
                """
                SELECT
                    'judgement'::VARCHAR AS record_kind,
                    'organization'::VARCHAR AS entity_kind,
                    'sam'::VARCHAR AS left_source_system,
                    auditee_uei::VARCHAR AS left_source_identifier,
                    'ipeds_unitid'::VARCHAR AS right_source_system,
                    ipeds_unitid::VARCHAR AS right_source_identifier,
                    'positive'::VARCHAR AS verdict_or_proposed,
                    'E3'::VARCHAR AS evidence_grade,
                    $method_split::VARCHAR AS method_version,
                    $actor::VARCHAR AS actor,
                    CAST($created_at AS TIMESTAMPTZ) AS created_at,
                    CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                    ('FAC 2025 split-profile reconciliation corroborated by 1:1 UEI + normalized name + state ('
                     || sam_state || ') + auditee EIN ' || auditee_ein || ' on report ' || rep_report_id)::VARCHAR
                        AS rationale_or_detail,
                    'publishable'::VARCHAR AS audience,
                    CAST(NULL AS VARCHAR) AS category,
                    CAST(NULL AS VARCHAR) AS reason,
                    ('fac:general@sha256:' || $sha || '#' || to_json(struct_pack(
                        auditee_ein := auditee_ein,
                        record := rep_record,
                        report_id := rep_report_id
                    ))::VARCHAR)::VARCHAR AS locator,
                    CAST(NULL AS VARCHAR) AS disposition,
                    CAST(NULL AS VARCHAR) AS ruling,
                    $sha::VARCHAR AS source_sha256
                FROM scored_splits
                WHERE name_aligned AND fac_name_aligned AND state_aligned
                  AND ipeds_per_sam = 1 AND sam_per_ipeds = 1
                  AND NOT sam_has_conflicting_ipeds
                  AND NOT ipeds_has_conflicting_sam
                ORDER BY auditee_uei, ipeds_unitid
                """,
                {
                    "method_split": FAC_METHOD_SPLIT,
                    "actor": FAC_ACTOR,
                    "created_at": created_at,
                    "sha": actual_sha,
                },
            ).to_arrow_table()

            # Held review_queue rows: multi-ID companion holds, self-audits, EIN conflicts,
            # shared-EIN / batch-shared-EIN blocks, inconsistent reported EINs, and uncorroborated
            # or conflicting IPEDS/SAM overlaps.
            queue_holds_tbl = con.execute(
                """
                WITH report_holds AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        CASE WHEN auditee_uei <> '' THEN 'sam' ELSE 'ein' END::VARCHAR AS left_source_system,
                        CASE WHEN auditee_uei <> '' THEN auditee_uei ELSE coalesce(nullif(auditee_ein, ''), report_id) END::VARCHAR
                            AS left_source_identifier,
                        CAST(NULL AS VARCHAR) AS right_source_system,
                        CAST(NULL AS VARCHAR) AS right_source_identifier,
                        'hold'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method_ein::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('FAC report ' || report_id || ' outcome=' || outcome
                         || '; auditee_ein=' || auditee_ein || '; auditor_ein=' || auditor_ein)::VARCHAR
                            AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        CASE
                            WHEN outcome = 'multi_id_held' THEN 'fac-multi-id-held'
                            WHEN outcome = 'self_audit_held' THEN 'fac-self-audit-held'
                            WHEN outcome IN ('catalog_ein_conflict', 'inconsistent_reported_ein') THEN 'fac-ein-conflict-held'
                            ELSE 'fac-review-held'
                        END::VARCHAR AS category,
                        CASE
                            WHEN outcome = 'multi_id_held'
                                THEN 'FAC multi-UEI or multi-EIN companion file flag set; Cartesian join forbidden'
                            WHEN outcome = 'self_audit_held'
                                THEN 'FAC auditor_ein equals auditee_ein; self-audit dropped per plans/fac-nic.md'
                            WHEN outcome = 'catalog_ein_conflict'
                                THEN 'FAC auditee_ein conflicts with existing catalog EIN on this SAM UEI'
                            WHEN outcome = 'inconsistent_reported_ein'
                                THEN 'FAC auditee_uei reported multiple distinct auditee_eins across current public reports'
                            ELSE 'FAC date or identifier ambiguity held for review'
                        END::VARCHAR AS reason,
                        ('fac:general@sha256:' || $sha || '#' || to_json(struct_pack(
                            outcome := outcome,
                            record := source_record,
                            report_id := report_id
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        $sha::VARCHAR AS source_sha256
                    FROM screened
                    WHERE outcome IN (
                        'multi_id_held',
                        'self_audit_held',
                        'catalog_ein_conflict',
                        'inconsistent_reported_ein',
                        'date_review',
                        'uei_ambiguous'
                    )
                ),
                shared_ein_attach_holds AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'sam'::VARCHAR AS left_source_system,
                        s.auditee_uei::VARCHAR AS left_source_identifier,
                        'ein'::VARCHAR AS right_source_system,
                        s.auditee_ein::VARCHAR AS right_source_identifier,
                        'hold'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method_ein::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('FAC EIN attachment held: ein_held_by_other_org=' || s.ein_held_by_other_org::VARCHAR
                         || ', batch_uei_count=' || s.batch_uei_count::VARCHAR
                         || ' on report ' || s.report_id)::VARCHAR AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        'fac-ein-conflict-held'::VARCHAR AS category,
                        'Shared EIN held by distinct org or multiple FAC SAM UEIs; blocked from bare EIN attachment'::VARCHAR
                            AS reason,
                        ('fac:general@sha256:' || $sha || '#' || to_json(struct_pack(
                            auditee_ein := s.auditee_ein,
                            outcome := 'shared_ein_held',
                            record := s.source_record,
                            report_id := s.report_id
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        $sha::VARCHAR AS source_sha256
                    FROM screened AS s
                    WHERE s.outcome = 'attach_ein'
                      AND (s.ein_held_by_other_org OR s.batch_uei_count > 1)
                      AND NOT EXISTS (
                          SELECT 1 FROM scored_splits AS sp
                          WHERE sp.sam_org_id = s.sam_org_id
                            AND sp.auditee_ein = s.auditee_ein
                            AND sp.name_aligned AND sp.fac_name_aligned AND sp.state_aligned
                            AND sp.ipeds_per_sam = 1 AND sp.sam_per_ipeds = 1
                            AND NOT sp.sam_has_conflicting_ipeds AND NOT sp.ipeds_has_conflicting_sam
                      )
                ),
                bare_ein_split_holds AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'sam'::VARCHAR AS left_source_system,
                        auditee_uei::VARCHAR AS left_source_identifier,
                        'ipeds_unitid'::VARCHAR AS right_source_system,
                        ipeds_unitid::VARCHAR AS right_source_identifier,
                        'unsure'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method_split::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('Shared EIN ' || auditee_ein || ' held '
                         || '(name_aligned=' || name_aligned::VARCHAR
                         || ', fac_name_aligned=' || fac_name_aligned::VARCHAR
                         || ', state_aligned=' || state_aligned::VARCHAR
                         || ', ipeds_per_sam=' || ipeds_per_sam::VARCHAR
                         || ', sam_per_ipeds=' || sam_per_ipeds::VARCHAR
                         || ', sam_has_conflicting_ipeds=' || sam_has_conflicting_ipeds::VARCHAR
                         || ', ipeds_has_conflicting_sam=' || ipeds_has_conflicting_sam::VARCHAR || ')')::VARCHAR
                            AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        'fac-split-bare-ein-held'::VARCHAR AS category,
                        'EIN is never a standalone merge key; split lacks 1:1 conflict-free name+state corroboration'::VARCHAR
                            AS reason,
                        ('fac:general@sha256:' || $sha || '#' || to_json(struct_pack(
                            auditee_ein := auditee_ein,
                            record := rep_record,
                            report_id := rep_report_id
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        $sha::VARCHAR AS source_sha256
                    FROM scored_splits
                    WHERE NOT (
                        name_aligned AND fac_name_aligned AND state_aligned
                        AND ipeds_per_sam = 1 AND sam_per_ipeds = 1
                        AND NOT sam_has_conflicting_ipeds AND NOT ipeds_has_conflicting_sam
                    )
                )
                SELECT * FROM report_holds
                UNION ALL
                SELECT * FROM shared_ein_attach_holds
                UNION ALL
                SELECT * FROM bare_ein_split_holds
                ORDER BY record_kind, category, left_source_identifier, locator
                """,
                {
                    "method_ein": FAC_METHOD_EIN,
                    "method_split": FAC_METHOD_SPLIT,
                    "actor": FAC_ACTOR,
                    "created_at": created_at,
                    "ruling": FAC_QUEUE_RULING,
                    "sha": actual_sha,
                },
            ).to_arrow_table()
        finally:
            con.close()

        jq_parts = [
            tbl.cast(JUDGEMENT_OR_QUEUE_SCHEMA)
            for tbl in (split_judgements_tbl, queue_holds_tbl)
            if tbl.num_rows > 0
        ]
        judgement_or_queue = (
            pa.concat_tables(jq_parts, promote_options="none")
            if jq_parts
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        id_claim = (
            id_claim_tbl.cast(ID_CLAIM_SCHEMA)
            if id_claim_tbl.num_rows > 0
            else ID_CLAIM_SCHEMA.empty_table()
        )

        output = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=id_claim,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=judgement_or_queue,
            source_pins=(pin,),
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
    "FAC_ACTOR",
    "FAC_METHOD_EIN",
    "FAC_METHOD_SPLIT",
    "FAC_QUEUE_RULING",
    "REQUIRED_FAC_COLUMNS",
    "FacSingleAuditConnector",
]
