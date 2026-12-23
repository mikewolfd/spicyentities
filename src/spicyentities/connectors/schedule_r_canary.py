"""IRS Form 990 Schedule R 1-archive local canary connector (`ss-ff6a`, `ss-4gai`).

Strictly processes the single locally retained 2023 IRS canary archive
(``2023_TEOS_XML_01A.zip``, SHA-256
``7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452``, 21,435
Parts II–IV org rows — **ZERO 70-archive download!**):

- **Strict 1-Archive Canary Guard:** Refuses any remote URL or multi-archive
  batch (``COUNT(DISTINCT archive_sha256) <= 1``; expected canary archive
  digest verified when present in ``source_locator_json``).
- **Scope Isolation:** Reads strictly Parts II, III, and IV
  (``IdRelatedTaxExemptOrgGrp``, ``IdRelatedOrgTxblPartnershipGrp``,
  ``IdRelatedOrgTxblCorpTrGrp``). Excludes Parts I, V (``TransactionsRelatedOrgGrp``
  and filing-level flags — zero dollar flows!), VI (unrelated partnerships),
  and VII.
- **EIN Hygiene (``reconciliation.json`` verified):** Strips and refuses
  unusable EINs from EIN-based target resolution:
  ``absent`` (5,080), ``same_as_filer`` (34), ``all_zero`` / ``000000000`` (7),
  ``all_nines`` / ``999999999`` (2), ``empty``, ``invalid_format``,
  ``not_applicable``, or repeated-digit placeholders. Preserves literal
  ``related_ein_raw`` and ``related_ein_status`` in ``evidence_locator``,
  records audit holds in ``review_queue`` for explicit EIN anomalies
  (``same_as_filer``, ``all_zero``, ``all_nines``), and routes named related
  organizations lacking a corroborated catalog match to ``org_mention``
  (``irs990-sched-r-org:<sha16>``, ``audience="internal_evidence_only"``).
  **NEVER merges organizations on EIN.**
- **Corroborated EIN + Name + Domicile Target Resolution:** Resolves related
  entities to active publishable catalog orgs ONLY when EIN maps to a unique
  active publishable ``org_id != filer_org_id`` AND normalized name matches AND
  domicile state (extracted from ``native_entry_json`` ``LegalDomicileStateCd`` /
  ``StateAbbreviationCd`` or explicit ``domicile_state``) agrees whenever both
  are present.
- **Directed Predicates & True Tax Year:** Joins ``irs990_filings`` for true
  ``tax_year`` (2020–2022; never assumes ``submission_year == tax_year``!) and
  emits:
  - ``controlled_by_exempt_org``: strictly when ``controlled_organization IS TRUE``
    (directed ``controlled_related_org -> controlling_exempt_filer_org``; NULL
    and FALSE are NEVER inferred as controlled!);
  - ``affiliated_exempt_org``: Part II when ``controlled_organization IS NOT TRUE``
    (directed ``filer_org -> related_org``);
  - ``related_taxable_org``: Parts III/IV when ``controlled_organization IS NOT TRUE``
    (directed ``filer_org -> related_org``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.dataset as ds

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
from spicyentities.names import normalized_sql
from spicyentities.nonprofit_review import _BRIDGE_MACROS

CANARY_ARCHIVE_SHA256 = "7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452"
CANARY_INDEX_SHA256 = "3906ff84e87285f3a3cf2ba328505b1ba348d9814f5dc95864fa7d1f9575a58e"
CANARY_MAX_ARCHIVES = 1
MAX_CANARY_ARCHIVES = CANARY_MAX_ARCHIVES
CANARY_MAX_ORG_ROWS = 21_435

ALLOWED_SCHEDULE_R_ANCHOR_SYSTEMS: tuple[str, ...] = (
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "ror",
    "fec_committee",
)

SCHEDULE_R_ASSERTER = "irs990:schedule-r"
SCHEDULE_R_METHOD_VERSION = "irs990-schedule-r-canary@v1"
SCHEDULE_R_ACTOR = "connector:irs990-schedule-r-canary@1.0.0"
SCHEDULE_R_QUEUE_RULING = "schedule-r-ein-hygiene-held"

ALLOWED_SCHEDULE_R_PARTS: tuple[str, ...] = ("II", "III", "IV")
ALLOWED_SOURCE_ELEMENTS: tuple[str, ...] = (
    "IdRelatedTaxExemptOrgGrp",
    "IdRelatedOrgTxblPartnershipGrp",
    "IdRelatedOrgTxblCorpTrGrp",
)
STRIPPED_EIN_STATUSES: tuple[str, ...] = (
    "absent",
    "empty",
    "invalid_format",
    "all_zero",
    "all_nines",
    "same_as_filer",
    "not_applicable",
)
ANOMALOUS_EIN_STATUSES: tuple[str, ...] = ("same_as_filer", "all_zero", "all_nines")

_REMOTE_SCHEME_RE = re.compile(r"(?i)^(?:https?|s3|r2|gs|ftp)://")

SCHEDULE_R_VISUAL_REVIEW_REF = RawVisualReviewRef(
    ticket_id="ss-ff6a",
    review_doc_path="evaluation/visual-reviews/irs990-schedule-r-2023-canary.md",
    original_path="raw/irs-form990/2023/2023_TEOS_XML_01A.zip",
    original_sha256=CANARY_ARCHIVE_SHA256,
    locator_or_page="2023_TEOS_XML_01A/202300109349300065_public.xml#index_record=249673",
    viewed_image_path="artifacts/spicyentities-schedule-r-20261220/IdRelatedTaxExemptOrgGrp.png",
    sample_limits=(
        "1-archive 2023 local canary (2023_TEOS_XML_01A.zip; VISUAL-REVIEW.md 2026-12-20): "
        "11,055 Form 990s, 2,134 with Part II-V items, 21,435 Part II-IV org rows "
        "(10,004 Part II, 4,302 Part III, 7,129 Part IV); 17 rendered XML excerpts visually verified."
    ),
    disposition="valid",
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


def _assert_local_canary_pin(pin: ConnectorInputPin) -> None:
    """Enforce zero remote downloads / strictly local 1-archive canary input."""
    if _REMOTE_SCHEME_RE.match(str(pin.path)):
        raise ValueError(f"Schedule R canary forbids remote paths (ZERO bulk download): {pin.path}")
    if pin.source_url and _REMOTE_SCHEME_RE.match(pin.source_url):
        # source_url may document provenance metadata, but pin.path must be a verified local file.
        pass
    if not pin.path.is_file():
        raise FileNotFoundError(f"Schedule R local canary file missing: {pin.path}")


@dataclass
class ScheduleRCanaryConnector:
    """Strictly 1-archive local canary connector for IRS Form 990 Schedule R Parts II–IV."""

    schedule_r_pin: ConnectorInputPin | None = None
    filings_pin: ConnectorInputPin | None = None
    enforce_canary_archive_sha: bool = True
    name: str = "irs990-schedule-r-canary"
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
                "1-archive local Schedule R canary (2023_TEOS_XML_01A.zip) Parts II-IV org links only; "
                "excludes Part V dollar transactions, strips absent/self-filer/all-zero/all-nines EINs, "
                "never merges on bare EIN, and attaches ss-ff6a VISUAL-REVIEW.md provenance."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: SCHEDULE_R_VISUAL_REVIEW_REF)
    lineage_entry_ref: str = "evaluation/lineage.md#irs-form990-schedule-r-canary"
    identifier_systems: tuple[str, ...] = (
        "ein",
        "sam",
        "sec",
        "ipeds_unitid",
        "ipeds_system",
        "ror",
        "fec_committee",
    )
    relationship_types: tuple[str, ...] = (
        "affiliated_exempt_org",
        "controlled_by_exempt_org",
        "related_taxable_org",
    )
    asserters: tuple[str, ...] = (SCHEDULE_R_ASSERTER,)

    def _resolve_pins(self, ctx: ConnectorContext) -> tuple[ConnectorInputPin, ConnectorInputPin]:
        sr = self.schedule_r_pin or ctx.input_pins.get("schedule_r")
        fl = self.filings_pin or ctx.input_pins.get("irs990_filings")
        if sr is None or fl is None:
            raise ValueError(
                "ScheduleRCanaryConnector requires local 'schedule_r' and 'irs990_filings' pins"
            )
        return sr, fl

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        sr_pin, fl_pin = self._resolve_pins(ctx)
        _assert_local_canary_pin(sr_pin)
        _assert_local_canary_pin(fl_pin)
        sr_sha, _ = verify_input_pin(sr_pin)
        verify_input_pin(fl_pin)

        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if orgs_path is None or ids_path is None:
            raise ValueError(
                "ScheduleRCanaryConnector requires base_tables['linked/organizations'] "
                "and base_tables['linked/entity-identifiers']"
            )
        labels_path = ctx.base_tables.get("linked/entity-labels")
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
            _register_parquet_glob_safe(con, "raw_schedule_r", sr_pin.path)
            _register_parquet_glob_safe(con, "raw_filings", fl_pin.path)

            sr_cols = {row[0] for row in con.execute("DESCRIBE raw_schedule_r").fetchall()}
            req_sr = {
                "filing_id",
                "ein",
                "part",
                "source_element",
                "organization_name",
                "related_ein_raw",
                "related_ein_status",
                "controlled_organization",
                "entry_ordinal",
            }
            if missing := sorted(req_sr - sr_cols):
                raise ValueError(f"schedule_r input missing required columns: {missing}")

            # 1) Strict 1-archive canary check: require source_locator_json, non-null archive_sha256
            #    on EVERY row, exactly 1 archive matching CANARY_ARCHIVE_SHA256, and row cap!
            if "source_locator_json" not in sr_cols:
                raise ValueError(
                    "Schedule R canary requires 'source_locator_json' with archive_sha256 provenance"
                )
            parts_sql = ", ".join(f"'{p}'" for p in ALLOWED_SCHEDULE_R_PARTS)
            elems_sql = ", ".join(f"'{e}'" for e in ALLOWED_SOURCE_ELEMENTS)

            org_row_count = int(
                con.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM raw_schedule_r
                    WHERE part IN ({parts_sql}) AND source_element IN ({elems_sql})
                    """
                ).fetchone()[0]
            )
            if org_row_count > CANARY_MAX_ORG_ROWS:
                raise ValueError(
                    f"Schedule R canary exceeded single-archive cap ({org_row_count} > {CANARY_MAX_ORG_ROWS})"
                )

            missing_archive_rows = int(
                con.execute(
                    """
                    SELECT COUNT(*)
                    FROM raw_schedule_r
                    WHERE nullif(trim(coalesce(json_extract_string(source_locator_json, '$.archive_sha256'), '')), '') IS NULL
                    """
                ).fetchone()[0]
            )
            if missing_archive_rows > 0:
                raise ValueError(
                    f"Schedule R canary refused {missing_archive_rows} row(s) missing source_locator_json.archive_sha256"
                )

            archive_digests = [
                str(row[0]).removeprefix("sha256:")
                for row in con.execute(
                    """
                    SELECT DISTINCT trim(json_extract_string(source_locator_json, '$.archive_sha256'))
                    FROM raw_schedule_r
                    """
                ).fetchall()
                if row[0]
            ]
            if len(archive_digests) > CANARY_MAX_ARCHIVES:
                raise ValueError(
                    f"Schedule R canary allows at most {CANARY_MAX_ARCHIVES} local archive; "
                    f"found {len(archive_digests)} distinct archives: {archive_digests[:5]}"
                )
            if not archive_digests:
                raise ValueError("Schedule R canary requires at least one verified local archive row")
            if self.enforce_canary_archive_sha and archive_digests != [CANARY_ARCHIVE_SHA256]:
                raise ValueError(
                    f"Schedule R canary archive SHA mismatch: expected {CANARY_ARCHIVE_SHA256}, "
                    f"got {archive_digests}"
                )

            domicile_expr = (
                "upper(trim(coalesce(r.domicile_state::VARCHAR, '')))"
                if "domicile_state" in sr_cols
                else (
                    "upper(trim(coalesce("
                    "nullif(regexp_extract(coalesce(r.native_entry_json, ''), "
                    "'\\}LegalDomicileStateCd\",\"tail\":\"[^\"]*\",\"text\":\"([A-Za-z]{2})\"', 1), ''), "
                    "nullif(regexp_extract(coalesce(r.native_entry_json, ''), "
                    "'\\}(?:StateAbbreviationCd|State)\",\"tail\":\"[^\"]*\",\"text\":\"([A-Za-z]{2})\"', 1), ''), "
                    "'')))"
                    if "native_entry_json" in sr_cols
                    else "''"
                )
            )
            exempt_sec_expr = (
                "nullif(trim(coalesce(r.exempt_code_section_raw::VARCHAR, '')), '')"
                if "exempt_code_section_raw" in sr_cols
                else "NULL::VARCHAR"
            )
            xpath_expr = (
                "coalesce(trim(r.source_xpath::VARCHAR), '')"
                if "source_xpath" in sr_cols
                else "''"
            )

            stripped_sql = ", ".join(f"'{s}'" for s in STRIPPED_EIN_STATUSES)
            allowed_anchor_sql = ", ".join(f"'{s}'" for s in ALLOWED_SCHEDULE_R_ANCHOR_SYSTEMS)
            norm_rel_name = normalized_sql("trim(r.organization_name)")

            base_ids_cols = {row[0] for row in con.execute("DESCRIBE base_ids").fetchall()}
            valid_from_clause = (
                "AND (valid_from IS NULL OR valid_from <= $as_of)"
                if "valid_from" in base_ids_cols
                else ""
            )
            valid_through_clause = (
                "AND (valid_through IS NULL OR valid_through >= $as_of)"
                if "valid_through" in base_ids_cols
                else ""
            )
            i_valid_from_clause = (
                "AND (i.valid_from IS NULL OR i.valid_from <= $as_of)"
                if "valid_from" in base_ids_cols
                else ""
            )
            i_valid_through_clause = (
                "AND (i.valid_through IS NULL OR i.valid_through >= $as_of)"
                if "valid_through" in base_ids_cols
                else ""
            )

            con.execute(
                f"""
                CREATE TEMP TABLE primary_anchors AS
                SELECT
                    org_id,
                    source_system AS anchor_system,
                    source_identifier AS anchor_identifier
                FROM base_ids
                WHERE entity_kind = 'organization'
                  AND is_primary = TRUE
                  AND source_system IN ({allowed_anchor_sql})
                  {valid_from_clause}
                  {valid_through_clause}
                QUALIFY COUNT(*) OVER (PARTITION BY org_id) = 1
                """,
                {"as_of": ctx.as_of},
            )
            con.execute(
                f"""
                CREATE TEMP TABLE all_primary_anchors AS
                SELECT
                    org_id,
                    source_system AS anchor_system,
                    source_identifier AS anchor_identifier
                FROM base_ids
                WHERE entity_kind = 'organization'
                  AND is_primary = TRUE
                  AND source_system <> 'ein'
                  {valid_from_clause}
                  {valid_through_clause}
                QUALIFY COUNT(*) OVER (PARTITION BY org_id) = 1
                """,
                {"as_of": ctx.as_of},
            )
            con.execute(
                f"""
                CREATE TEMP TABLE pub_ein_unique AS
                SELECT
                    i.source_identifier AS ein,
                    i.org_id,
                    pa.anchor_system,
                    pa.anchor_identifier,
                    apa.anchor_system AS raw_anchor_system,
                    apa.anchor_identifier AS raw_anchor_identifier,
                    upper(trim(coalesce(o.state, ''))) AS org_state,
                    o.canonical_name
                FROM base_ids AS i
                JOIN base_orgs AS o ON o.org_id = i.org_id
                LEFT JOIN primary_anchors AS pa ON pa.org_id = i.org_id
                LEFT JOIN all_primary_anchors AS apa ON apa.org_id = i.org_id
                WHERE i.entity_kind = 'organization'
                  AND i.source_system = 'ein'
                  AND o.status = 'active'
                  AND o.audience = 'publishable'
                  {i_valid_from_clause}
                  {i_valid_through_clause}
                QUALIFY COUNT(DISTINCT i.org_id) OVER (PARTITION BY i.source_identifier) = 1
                """,
                {"as_of": ctx.as_of},
            )
            con.execute(
                f"""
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

                CREATE TEMP TABLE scoped_rows AS
                SELECT
                    r.filing_id,
                    trim(coalesce(r.ein::VARCHAR, '')) AS filer_ein,
                    r.part,
                    r.source_element,
                    trim(coalesce(r.organization_name::VARCHAR, '')) AS related_name,
                    {norm_rel_name} AS related_norm_name,
                    trim(coalesce(r.related_ein_raw::VARCHAR, '')) AS related_ein_raw,
                    CASE
                        WHEN lower(trim(coalesce(r.related_ein_status::VARCHAR, ''))) IN ({stripped_sql})
                            THEN lower(trim(r.related_ein_status::VARCHAR))
                        WHEN trim(coalesce(r.related_ein_raw::VARCHAR, '')) = '' THEN 'absent'
                        WHEN trim(r.related_ein_raw::VARCHAR) = '000000000' THEN 'all_zero'
                        WHEN trim(r.related_ein_raw::VARCHAR) = '999999999' THEN 'all_nines'
                        WHEN trim(r.related_ein_raw::VARCHAR) = trim(coalesce(r.ein::VARCHAR, '')) THEN 'same_as_filer'
                        WHEN NOT regexp_full_match(trim(r.related_ein_raw::VARCHAR), '^[0-9]{{9}}$')
                            OR trim(r.related_ein_raw::VARCHAR) IN (
                                '111111111', '222222222', '333333333', '444444444',
                                '555555555', '666666666', '777777777', '888888888',
                                '123456789', '987654321', '012345678', '999999901', '999999902'
                            )
                            OR regexp_matches(trim(r.related_ein_raw::VARCHAR), '^[0-9]00000000$')
                            THEN 'invalid_format'
                        ELSE 'reported'
                    END AS effective_ein_status,
                    (r.controlled_organization IS TRUE) AS is_controlled,
                    r.entry_ordinal,
                    {domicile_expr} AS domicile_state,
                    {exempt_sec_expr} AS exempt_code_section,
                    {xpath_expr} AS source_xpath,
                    trim(coalesce(f.organization_name::VARCHAR, '')) AS filer_name,
                    try_cast(f.tax_year AS INTEGER) AS tax_year,
                    COALESCE(
                        try_cast(f.tax_period_begin AS DATE),
                        CASE WHEN try_cast(f.tax_year AS INTEGER) IS NOT NULL
                             THEN make_date(try_cast(f.tax_year AS INTEGER), 1, 1) END
                    ) AS period_start,
                    COALESCE(
                        try_cast(f.tax_period_end AS DATE),
                        CASE WHEN try_cast(f.tax_year AS INTEGER) IS NOT NULL
                             THEN make_date(try_cast(f.tax_year AS INTEGER), 12, 31) END
                    ) AS period_end
                FROM raw_schedule_r AS r
                JOIN raw_filings AS f
                  ON f.filing_id = r.filing_id AND trim(coalesce(f.ein::VARCHAR, '')) = trim(coalesce(r.ein::VARCHAR, ''))
                WHERE r.part IN ({parts_sql})
                  AND r.source_element IN ({elems_sql});

                -- Resolve filer and related endpoints strictly by corroborated EIN + normalized name + domicile
                -- AND only onto Schedule R signature-allowed anchor systems (other-anchor targets fall back to org_mention!).
                CREATE TEMP TABLE resolved_rows AS
                SELECT
                    s.*,
                    fo.org_id AS filer_org_id,
                    fo.anchor_system AS filer_system,
                    fo.anchor_identifier AS filer_identifier,
                    CASE
                        WHEN s.effective_ein_status = 'reported'
                         AND ro.org_id IS NOT NULL
                         AND ro.anchor_system IS NOT NULL
                         AND ro.org_id <> fo.org_id
                         AND EXISTS (
                             SELECT 1 FROM org_name_keys AS rk
                             WHERE rk.org_id = ro.org_id
                               AND rk.name_key = bridge_key(s.related_name)
                         )
                         AND (
                             s.domicile_state = ''
                             OR ro.org_state = ''
                             OR s.domicile_state = ro.org_state
                         )
                        THEN ro.org_id
                    END AS related_org_id,
                    CASE
                        WHEN s.effective_ein_status = 'reported'
                         AND ro.org_id IS NOT NULL
                         AND ro.anchor_system IS NOT NULL
                         AND ro.org_id <> fo.org_id
                         AND EXISTS (
                             SELECT 1 FROM org_name_keys AS rk
                             WHERE rk.org_id = ro.org_id
                               AND rk.name_key = bridge_key(s.related_name)
                         )
                         AND (
                             s.domicile_state = ''
                             OR ro.org_state = ''
                             OR s.domicile_state = ro.org_state
                         )
                        THEN ro.anchor_system
                        ELSE 'org_mention'
                    END AS related_system,
                    CASE
                        WHEN s.effective_ein_status = 'reported'
                         AND ro.org_id IS NOT NULL
                         AND ro.anchor_system IS NOT NULL
                         AND ro.org_id <> fo.org_id
                         AND EXISTS (
                             SELECT 1 FROM org_name_keys AS rk
                             WHERE rk.org_id = ro.org_id
                               AND rk.name_key = bridge_key(s.related_name)
                         )
                         AND (
                             s.domicile_state = ''
                             OR ro.org_state = ''
                             OR s.domicile_state = ro.org_state
                         )
                        THEN ro.anchor_identifier
                        ELSE 'irs990-sched-r-org:' || substr(sha256(s.related_norm_name), 1, 16)
                    END AS related_identifier
                FROM scoped_rows AS s
                JOIN pub_ein_unique AS fo
                  ON fo.ein = s.filer_ein
                 AND fo.anchor_system IS NOT NULL
                 AND EXISTS (
                     SELECT 1 FROM org_name_keys AS fk
                     WHERE fk.org_id = fo.org_id
                       AND fk.name_key = bridge_key(s.filer_name)
                 )
                LEFT JOIN pub_ein_unique AS ro
                  ON s.effective_ein_status = 'reported'
                 AND ro.ein = s.related_ein_raw
                WHERE s.related_norm_name <> ''
                  AND s.period_start IS NOT NULL
                  AND s.period_end IS NOT NULL
                  AND s.period_start <= s.period_end;

                -- Filers whose corroborated catalog entity uses an anchor system outside Schedule R's
                -- RELATIONSHIP_TYPES signature (e.g., lei/fdic_cert/lda_client) are held in review_queue.
                CREATE TEMP TABLE unsupported_anchor_filers AS
                SELECT
                    s.filing_id,
                    s.entry_ordinal,
                    s.part,
                    s.filer_ein,
                    s.related_name,
                    s.related_ein_raw,
                    s.effective_ein_status,
                    fo.raw_anchor_system,
                    fo.raw_anchor_identifier
                FROM scoped_rows AS s
                JOIN pub_ein_unique AS fo
                  ON fo.ein = s.filer_ein
                 AND fo.anchor_system IS NULL
                 AND fo.raw_anchor_system IS NOT NULL
                 AND EXISTS (
                     SELECT 1 FROM org_name_keys AS fk
                     WHERE fk.org_id = fo.org_id
                       AND fk.name_key = bridge_key(s.filer_name)
                 );
                """
            )

            rel_claim_tbl = con.execute(
                """
                WITH directed AS (
                    SELECT
                        CASE
                            WHEN is_controlled THEN 'controlled_by_exempt_org'
                            WHEN part = 'II' THEN 'affiliated_exempt_org'
                            ELSE 'related_taxable_org'
                        END AS relationship_type,
                        CASE WHEN is_controlled THEN related_system ELSE filer_system END AS subject_system,
                        CASE WHEN is_controlled THEN related_identifier ELSE filer_identifier END AS subject_identifier,
                        CASE
                            WHEN is_controlled AND related_system = 'org_mention' THEN related_name
                            ELSE NULL
                        END AS subject_mention_text,
                        CASE WHEN is_controlled THEN filer_system ELSE related_system END AS object_system,
                        CASE WHEN is_controlled THEN filer_identifier ELSE related_identifier END AS object_identifier,
                        CASE
                            WHEN NOT is_controlled AND related_system = 'org_mention' THEN related_name
                            ELSE NULL
                        END AS object_mention_text,
                        period_start AS valid_from,
                        period_end AS valid_through,
                        part,
                        exempt_code_section,
                        is_controlled,
                        filing_id,
                        entry_ordinal,
                        filer_ein,
                        related_ein_raw,
                        effective_ein_status,
                        tax_year,
                        (related_system <> 'org_mention') AS both_endpoints_corroborated
                    FROM resolved_rows
                ),
                grouped AS (
                    SELECT
                        relationship_type,
                        subject_system,
                        subject_identifier,
                        MAX(subject_mention_text) AS subject_mention_text,
                        object_system,
                        object_identifier,
                        MAX(object_mention_text) AS object_mention_text,
                        valid_from,
                        MAX(valid_through) AS valid_through,
                        MIN(valid_from) AS first_observed_on,
                        MAX(valid_through) AS last_observed_on,
                        COUNT(*) AS observation_count,
                        arg_min(part, entry_ordinal) AS rep_part,
                        arg_min(exempt_code_section, entry_ordinal) AS rep_exempt_sec,
                        BOOL_OR(is_controlled) AS any_controlled,
                        arg_min(filing_id, entry_ordinal) AS rep_filing_id,
                        MIN(entry_ordinal) AS rep_ordinal,
                        arg_min(filer_ein, entry_ordinal) AS rep_filer_ein,
                        arg_min(related_ein_raw, entry_ordinal) AS rep_related_ein_raw,
                        arg_min(effective_ein_status, entry_ordinal) AS rep_ein_status,
                        MIN(tax_year) AS rep_tax_year,
                        BOOL_AND(both_endpoints_corroborated) AS all_corroborated
                    FROM directed
                    WHERE NOT (subject_system = object_system AND subject_identifier = object_identifier)
                    GROUP BY
                        relationship_type,
                        subject_system,
                        subject_identifier,
                        object_system,
                        object_identifier,
                        valid_from
                )
                SELECT
                    relationship_type::VARCHAR AS relationship_type,
                    'organization'::VARCHAR AS subject_kind,
                    subject_system::VARCHAR AS subject_system,
                    subject_identifier::VARCHAR AS subject_identifier,
                    subject_mention_text::VARCHAR AS subject_mention_text,
                    'organization'::VARCHAR AS object_kind,
                    object_system::VARCHAR AS object_system,
                    object_identifier::VARCHAR AS object_identifier,
                    object_mention_text::VARCHAR AS object_mention_text,
                    CAST(valid_from AS DATE) AS valid_from,
                    CAST(valid_through AS DATE) AS valid_through,
                    'tax_year'::VARCHAR AS validity_basis,
                    CAST(first_observed_on AS DATE) AS first_observed_on,
                    CAST(last_observed_on AS DATE) AS last_observed_on,
                    CAST(observation_count AS BIGINT) AS observation_count,
                    ('part=' || rep_part
                     || ';kind=' || CASE WHEN any_controlled THEN 'controlled_organization' ELSE 'related_organization' END
                     || CASE WHEN rep_exempt_sec IS NOT NULL THEN ';section=' || rep_exempt_sec ELSE '' END)::VARCHAR
                        AS role_detail,
                    $asserter::VARCHAR AS asserted_by,
                    $method::VARCHAR AS method_version,
                    ('spicy-regs:irs990_schedule_r@sha256:' || $sha || '#' || to_json(struct_pack(
                        entry_ordinal := rep_ordinal,
                        filer_ein := rep_filer_ein,
                        filing_id := rep_filing_id,
                        part := rep_part,
                        related_ein_raw := rep_related_ein_raw,
                        related_ein_status := rep_ein_status,
                        tax_year := rep_tax_year
                    ))::VARCHAR)::VARCHAR AS evidence_locator,
                    CASE
                        WHEN all_corroborated THEN 'publisher_stated'
                        ELSE 'publisher_stated_name_endpoint'
                    END::VARCHAR AS assertion_basis,
                    CASE
                        WHEN all_corroborated THEN 'publishable'
                        ELSE 'internal_evidence_only'
                    END::VARCHAR AS audience,
                    $sha::VARCHAR AS source_sha256
                FROM grouped
                ORDER BY relationship_type, subject_identifier, object_identifier, valid_from
                """,
                {
                    "asserter": SCHEDULE_R_ASSERTER,
                    "method": SCHEDULE_R_METHOD_VERSION,
                    "sha": sr_sha,
                },
            ).to_arrow_table()

            # Emit auditable review_queue holds for explicit EIN anomalies AND unsupported filer anchors.
            anom_sql = ", ".join(f"'{s}'" for s in ANOMALOUS_EIN_STATUSES)
            queue_tbl = con.execute(
                f"""
                WITH ein_anomalies AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'ein'::VARCHAR AS left_source_system,
                        filer_ein::VARCHAR AS left_source_identifier,
                        CAST(NULL AS VARCHAR) AS right_source_system,
                        CAST(NULL AS VARCHAR) AS right_source_identifier,
                        'hold'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('Schedule R Part ' || part || ' stripped anomalous related_ein_raw='
                         || related_ein_raw || ' (status=' || effective_ein_status
                         || ') for related_name=' || related_name)::VARCHAR AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        'schedule-r-ein-hygiene'::VARCHAR AS category,
                        ('Stripped unusable Schedule R EIN (' || effective_ein_status
                         || '); retained raw text and never merged on EIN')::VARCHAR AS reason,
                        ('spicy-regs:irs990_schedule_r@sha256:' || $sha || '#' || to_json(struct_pack(
                            entry_ordinal := entry_ordinal,
                            filing_id := filing_id,
                            part := part,
                            related_ein_raw := related_ein_raw,
                            related_ein_status := effective_ein_status
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        $sha::VARCHAR AS source_sha256
                    FROM scoped_rows
                    WHERE effective_ein_status IN ({anom_sql})
                ),
                unsupported_anchors AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        raw_anchor_system::VARCHAR AS left_source_system,
                        raw_anchor_identifier::VARCHAR AS left_source_identifier,
                        CAST(NULL AS VARCHAR) AS right_source_system,
                        CAST(NULL AS VARCHAR) AS right_source_identifier,
                        'hold'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('Schedule R filer EIN ' || filer_ein || ' is anchored on ' || raw_anchor_system
                         || ':' || raw_anchor_identifier || ' outside Schedule R signature systems')::VARCHAR
                            AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        'schedule-r-unsupported-anchor'::VARCHAR AS category,
                        ('Filer primary anchor system ' || raw_anchor_system
                         || ' is outside Schedule R RELATIONSHIP_TYPES signature')::VARCHAR AS reason,
                        ('spicy-regs:irs990_schedule_r@sha256:' || $sha || '#' || to_json(struct_pack(
                            anchor_system := raw_anchor_system,
                            entry_ordinal := entry_ordinal,
                            filing_id := filing_id,
                            part := part
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        $sha::VARCHAR AS source_sha256
                    FROM unsupported_anchor_filers
                )
                SELECT * FROM ein_anomalies
                UNION ALL
                SELECT * FROM unsupported_anchors
                ORDER BY category, left_source_identifier, locator
                """,
                {
                    "method": SCHEDULE_R_METHOD_VERSION,
                    "actor": SCHEDULE_R_ACTOR,
                    "created_at": created_at,
                    "ruling": SCHEDULE_R_QUEUE_RULING,
                    "sha": sr_sha,
                },
            ).to_arrow_table()
        finally:
            con.close()

        rel_claim = (
            rel_claim_tbl.cast(REL_CLAIM_SCHEMA)
            if rel_claim_tbl.num_rows > 0
            else REL_CLAIM_SCHEMA.empty_table()
        )
        judgement_or_queue = (
            queue_tbl.cast(JUDGEMENT_OR_QUEUE_SCHEMA)
            if queue_tbl.num_rows > 0
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        output = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel_claim,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=judgement_or_queue,
            source_pins=(sr_pin, fl_pin),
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
    "ALLOWED_SCHEDULE_R_ANCHOR_SYSTEMS",
    "ALLOWED_SCHEDULE_R_PARTS",
    "ALLOWED_SOURCE_ELEMENTS",
    "ANOMALOUS_EIN_STATUSES",
    "CANARY_ARCHIVE_SHA256",
    "CANARY_INDEX_SHA256",
    "CANARY_MAX_ARCHIVES",
    "CANARY_MAX_ORG_ROWS",
    "MAX_CANARY_ARCHIVES",
    "SCHEDULE_R_ACTOR",
    "SCHEDULE_R_ASSERTER",
    "SCHEDULE_R_METHOD_VERSION",
    "SCHEDULE_R_QUEUE_RULING",
    "SCHEDULE_R_VISUAL_REVIEW_REF",
    "STRIPPED_EIN_STATUSES",
    "ScheduleRCanaryConnector",
]
