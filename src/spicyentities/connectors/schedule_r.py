"""All-year production IRS Form 990 Schedule R connector (`ss-ff6a`, `ss-8lov`).

Production upgrade of Wave 2D's 1-archive local canary (`schedule_r_canary.py`):
- Processes complete multi-year ``irs990_schedule_r`` + ``irs990_filings`` generations
  using single or multi-partition concrete file pins (``schedule_r``, ``schedule_r:*``,
  ``schedule_r/*``; ``irs990_filings``, ``irs990_filings:*``, ``irs990_filings/*``),
  digest-verified via ``verify_input_pin()`` while refusing unverified directory pins
  and remote URLs fail-closed.
- **Scope Isolation:** Reads strictly Parts II, III, and IV
  (``IdRelatedTaxExemptOrgGrp``, ``IdRelatedOrgTxblPartnershipGrp``,
  ``IdRelatedOrgTxblCorpTrGrp``). Strictly excludes Part V dollar transactions
  (``TransactionsRelatedOrgGrp`` — zero dollar flows!), Part I, Part VI, and Part VII.
- **Gaps-and-Islands Tax-Year Episode Collapse:** Joins ``irs990_filings`` for true
  ``tax_year`` (never assumes ``submission_year == tax_year``) and collapses
  contiguous tax-year filings (``tax_year - LAG(tax_year) <= 1``) per
  ``(relationship_type, subject, object)`` into one dated episode with deterministic
  ``struct_pack`` tie-breaking on ``arg_min``, keeping non-contiguous tenures separate.
- **Strict EIN Hygiene & ZERO EIN Merges:** Strips
  ``absent``, ``empty``, ``invalid_format``, ``all_zero``, ``all_nines``,
  ``same_as_filer``, ``not_applicable``, and synthetic placeholder EINs from EIN
  resolution; retains literal ``related_ein_raw`` and ``related_ein_status`` in
  ``evidence_locator``; resolves endpoints ONLY via unique active publishable EIN +
  normalized name (``bridge_key``) + domicile state agreement; NEVER emits positive
  judgements or merges organizations on EIN.
- **Four Directed Predicates:**
  - ``controlled_by_exempt_org``: strictly when ``controlled_organization IS TRUE``
    (directed ``controlled_related_org -> controlling_exempt_filer_org``; NULL and
    FALSE are NEVER inferred as controlled);
  - ``fiscally_sponsored_by``: Part II when ``controlled_organization IS NOT TRUE``
    and ``PrimaryActivitiesTxt`` (not org names or full XML) contains explicit
    passive/project sponsorship phrasing excluding negations
    (``fiscally sponsored``, ``fiscal sponsorship project``, ``sponsored project``),
    directed ``sponsored_related_org -> sponsor_filer_org``; ambiguous
    ``fiscal sponsor`` mentions route safely to ``affiliated_exempt_org``;
  - ``affiliated_exempt_org``: Part II when non-controlled and non-sponsored
    (directed ``filer_org -> related_org``);
  - ``related_taxable_org``: Parts III/IV when non-controlled
    (directed ``filer_org -> related_org``).
- **Zero ``open_held_keys`` Collisions:** All audit holds in ``review_queue`` use
  ``org_mention`` handles (``schedule-r-audit:<sha16>``, ``right=None``) so held audit
  entries never poison real organization anchors in ``connector_engine``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.dataset as ds

from spicyentities import guards
from spicyentities.connector_engine import StatutoryWallViolationError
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
from spicyentities.connectors._federal_agencies import corp_match_key_sql
from spicyentities.names import normalized_sql
from spicyentities.nonprofit_review import _BRIDGE_MACROS

CANARY_ARCHIVE_SHA256 = (
    "7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452"
)

ALLOWED_SCHEDULE_R_ANCHOR_SYSTEMS: tuple[str, ...] = (
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "ror",
    "fec_committee",
)
BMF_ANCHOR_SYSTEM = "irs_eo_bmf"
_SYNTHETIC_EIN_LIST: tuple[str, ...] = (
    "000000000",
    "999999999",
    "111111111",
    "222222222",
    "333333333",
    "444444444",
    "555555555",
    "666666666",
    "777777777",
    "888888888",
    "123456789",
    "987654321",
    "012345678",
    "999999901",
    "999999902",
)
_SCHEDULE_R_BASE_ID_SYSTEMS: tuple[str, ...] = (
    "ein",
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "ror",
    "fec_committee",
)

SCHEDULE_R_ASSERTER = "irs990:schedule-r"
SCHEDULE_R_METHOD_VERSION = "irs990-schedule-r@v2"
SCHEDULE_R_ACTOR = "connector:irs990-schedule-r@2.0.0"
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
# P1-3: Explicit passive/project fiscal sponsorship phrasing ONLY (DuckDB RE2-compatible);
# negations ("not fiscally sponsored", "no sponsored project", "non-fiscally sponsored") are excluded,
# and ambiguous "fiscal sponsor" / "fiscal sponsorship program" phrases stay affiliated_exempt_org.
_FISCAL_SPONSORED_POS_RE = r"(?i)\b(?:fiscally\s+sponsored|fiscal\s+sponsorship\s+project|sponsored\s+project)\b"
_FISCAL_SPONSORED_NEG_RE = r"(?i)\b(?:not|no|non-)\s*(?:a\s+)?(?:fiscally\s+sponsored|fiscal\s+sponsorship\s+project|sponsored\s+project)\b"

SCHEDULE_R_VISUAL_REVIEW_REF = RawVisualReviewRef(
    ticket_id="ss-ff6a",
    review_doc_path="evaluation/visual-reviews/irs990-schedule-r-2023-canary.md",
    original_path="raw/irs-form990/2023/2023_TEOS_XML_01A.zip",
    original_sha256=CANARY_ARCHIVE_SHA256,
    locator_or_page="2023_TEOS_XML_01A/202300109349300065_public.xml#index_record=249673",
    viewed_image_path="artifacts/spicyentities-schedule-r-20261220/IdRelatedTaxExemptOrgGrp.png",
    sample_limits=(
        "All-year Schedule R production connector backed by ss-ff6a 2023_TEOS_XML_01A.zip visual review "
        "(17 rendered XML excerpts) + ss-ff6a 2-year canary gate before 71-archive bulk run."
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
    resolved = Path(path)
    if not resolved.is_file():
        raise ValueError(
            f"Schedule R refuses non-file / unverified directory Parquet path: {resolved}"
        )
    raw = str(resolved)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(resolved, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _assert_local_file_pin(pin: ConnectorInputPin) -> None:
    if _REMOTE_SCHEME_RE.match(str(pin.path)):
        raise ValueError(f"Schedule R connector forbids remote paths: {pin.path}")
    if pin.path.is_dir():
        raise ValueError(
            f"Schedule R connector refuses unverified directory pin (pass concrete file pins): {pin.path}"
        )
    if not pin.path.is_file():
        raise FileNotFoundError(f"Schedule R local input file missing: {pin.path}")


def _collect_verified_pins(
    input_pins: Mapping[str, ConnectorInputPin],
    *,
    prefix: str,
    explicit_pin: ConnectorInputPin | None,
) -> list[tuple[ConnectorInputPin, str]]:
    """Collect and digest-verify concrete Parquet file pins matching ``prefix``, ``prefix:*``, or ``prefix/*``."""
    pins_to_verify: list[ConnectorInputPin] = []
    if explicit_pin is not None:
        pins_to_verify.append(explicit_pin)
    else:
        matched_keys = sorted(
            k
            for k in input_pins
            if k == prefix or k.startswith((f"{prefix}:", f"{prefix}/"))
        )
        pins_to_verify.extend(input_pins[k] for k in matched_keys)
    if not pins_to_verify:
        raise ValueError(
            f"ScheduleRConnector requires concrete local file pin(s) matching {prefix!r} (or {prefix + ':*'!r})"
        )
    verified: list[tuple[ConnectorInputPin, str]] = []
    for pin in pins_to_verify:
        _assert_local_file_pin(pin)
        actual_sha, _ = verify_input_pin(pin)
        verified.append((pin, actual_sha))
    return verified


def _register_verified_parquet_union(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    verified_pins: Sequence[tuple[ConnectorInputPin, str]],
    *,
    tag_sha_col: str | None = None,
) -> None:
    """Register one or more digest-verified concrete Parquet file pins as a single DuckDB view."""
    selects: list[str] = []
    for idx, (pin, sha) in enumerate(verified_pins):
        sub_view = f"__{view_name}_part_{idx}"
        _register_parquet_glob_safe(con, sub_view, pin.path)
        if tag_sha_col is not None:
            selects.append(f"SELECT *, '{sha}' AS {tag_sha_col} FROM {sub_view}")
        else:
            selects.append(f"SELECT * FROM {sub_view}")
    con.execute(
        f"CREATE TEMP VIEW {view_name} AS " + " UNION ALL BY NAME ".join(selects)
    )


@dataclass
class ScheduleRConnector:
    """All-year production connector for IRS Form 990 Schedule R Parts II-IV (`ss-8lov`)."""

    schedule_r_pin: ConnectorInputPin | None = None
    filings_pin: ConnectorInputPin | None = None
    name: str = "irs990-schedule-r"
    version: str = "2.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "All-year IRS Form 990 Schedule R Parts II-IV org relationships only; excludes Part V "
                "dollar transactions, collapses contiguous tax years via gaps-and-islands with "
                "deterministic arg_min tie-breakers, supports multi-partition concrete file pins, "
                "mints corroborated IRS EO BMF Tier-2 irs_exempt_organization anchors using Form 990 "
                "filing provenance (never BMF digest), strips unusable/placeholder EINs, never merges "
                "organizations on EIN, and uses org_mention audit handles for zero open_held_keys collisions."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: SCHEDULE_R_VISUAL_REVIEW_REF
    )
    lineage_entry_ref: str = "evaluation/lineage.md#irs-form990-schedule-r-all-year"
    relationship_types: tuple[str, ...] = (
        "affiliated_exempt_org",
        "controlled_by_exempt_org",
        "fiscally_sponsored_by",
        "related_taxable_org",
    )
    asserters: tuple[str, ...] = (SCHEDULE_R_ASSERTER,)

    @property
    def identifier_systems(self) -> tuple[str, ...]:
        if BMF_ANCHOR_SYSTEM in guards.SYSTEM_DEFINITIONS:
            return (*_SCHEDULE_R_BASE_ID_SYSTEMS, BMF_ANCHOR_SYSTEM)
        return _SCHEDULE_R_BASE_ID_SYSTEMS

    def _bmf_tier2_enabled(self, ctx: ConnectorContext) -> bool:
        bmf_path = ctx.base_tables.get("source/irs-exempt-organizations-ref")
        if not ctx.allow_tier2_mint or bmf_path is None or not Path(bmf_path).is_file():
            return False
        if BMF_ANCHOR_SYSTEM not in guards.SYSTEM_DEFINITIONS:
            return False
        return all(
            rt in guards.RELATIONSHIP_TYPES
            and BMF_ANCHOR_SYSTEM in guards.RELATIONSHIP_TYPES[rt][0]
            and BMF_ANCHOR_SYSTEM in guards.RELATIONSHIP_TYPES[rt][1]
            for rt in self.relationship_types
        )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        sr_verified = _collect_verified_pins(
            ctx.input_pins, prefix="schedule_r", explicit_pin=self.schedule_r_pin
        )
        fl_verified = _collect_verified_pins(
            ctx.input_pins, prefix="irs990_filings", explicit_pin=self.filings_pin
        )

        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if orgs_path is None or ids_path is None:
            raise ValueError(
                "ScheduleRConnector requires base_tables['linked/organizations'] "
                "and base_tables['linked/entity-identifiers']"
            )
        labels_path = ctx.base_tables.get("linked/entity-labels")
        bmf_enabled = self._bmf_tier2_enabled(ctx)
        bmf_path = ctx.base_tables.get("source/irs-exempt-organizations-ref") if bmf_enabled else None
        created_at = datetime(
            ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC
        )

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
            _register_verified_parquet_union(
                con, "raw_schedule_r", sr_verified, tag_sha_col="_pin_sha256"
            )
            _register_verified_parquet_union(con, "raw_filings", fl_verified)

            sr_cols = {
                row[0] for row in con.execute("DESCRIBE raw_schedule_r").fetchall()
            }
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
                raise ValueError(
                    f"schedule_r input missing required columns: {missing}"
                )

            forbidden_cols = {"donor_name", "contributor_name", "contribution_amount"}
            if leaked := sorted(sr_cols & forbidden_cols):
                raise StatutoryWallViolationError(
                    f"Schedule R input carries forbidden column(s): {leaked}"
                )

            parts_sql = ", ".join(f"'{p}'" for p in ALLOWED_SCHEDULE_R_PARTS)
            elems_sql = ", ".join(f"'{e}'" for e in ALLOWED_SOURCE_ELEMENTS)
            stripped_sql = ", ".join(f"'{s}'" for s in STRIPPED_EIN_STATUSES)
            active_anchor_systems = (
                (*ALLOWED_SCHEDULE_R_ANCHOR_SYSTEMS, BMF_ANCHOR_SYSTEM)
                if bmf_enabled
                else ALLOWED_SCHEDULE_R_ANCHOR_SYSTEMS
            )
            allowed_anchor_sql = ", ".join(f"'{s}'" for s in active_anchor_systems)
            synthetic_ein_sql = ", ".join(f"'{e}'" for e in _SYNTHETIC_EIN_LIST)
            norm_rel_name = normalized_sql("trim(r.organization_name)")

            domicile_expr = (
                "upper(trim(coalesce(r.domicile_state::VARCHAR, '')))"
                if "domicile_state" in sr_cols
                else (
                    "upper(trim(coalesce("
                    "nullif(regexp_extract(coalesce(r.native_entry_json, ''), "
                    '\'\\}LegalDomicileStateCd","tail":"[^"]*","text":"([A-Za-z]{2})"\', 1), \'\'), '
                    "nullif(regexp_extract(coalesce(r.native_entry_json, ''), "
                    '\'\\}(?:StateAbbreviationCd|State)","tail":"[^"]*","text":"([A-Za-z]{2})"\', 1), \'\'), '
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
            # P1-3: Inspect ONLY PrimaryActivitiesTxt (explicit column or extracted XML node),
            # NEVER org names or full raw XML!
            if "primary_activity" in sr_cols:
                primary_activity_expr = "coalesce(r.primary_activity::VARCHAR, '')"
            elif "native_entry_json" in sr_cols:
                primary_activity_expr = (
                    "coalesce(nullif(regexp_extract(coalesce(r.native_entry_json, ''), "
                    '\'\\}PrimaryActivitiesTxt","tail":"[^"]*","text":"([^"]+)"\', 1), \'\'), '
                    "nullif(regexp_extract(coalesce(r.native_entry_json, ''), "
                    "'\\}PrimaryActivitiesTxt\",\"text\":\"([^\"]+)\"', 1), ''), '')"
                )
            else:
                primary_activity_expr = "''"

            sponsorship_expr = (
                f"(regexp_matches({primary_activity_expr}, '{_FISCAL_SPONSORED_POS_RE}') "
                f"AND NOT regexp_matches({primary_activity_expr}, '{_FISCAL_SPONSORED_NEG_RE}'))"
            )

            base_ids_cols = {
                row[0] for row in con.execute("DESCRIBE base_ids").fetchall()
            }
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
            if bmf_enabled and bmf_path is not None:
                _register_parquet_glob_safe(con, "raw_bmf", Path(bmf_path))
                bmf_cols = {
                    str(r[0]).lower()
                    for r in con.execute("DESCRIBE raw_bmf").fetchall()
                }
                bmf_state_expr = (
                    "upper(trim(coalesce(state::VARCHAR, '')))"
                    if "state" in bmf_cols
                    else "''"
                )
                con.execute(
                    f"""
                    CREATE TEMP TABLE base_any_eins AS
                    SELECT DISTINCT regexp_replace(coalesce(source_identifier::VARCHAR, ''), '[^0-9]', '', 'g') AS ein
                    FROM base_ids
                    WHERE entity_kind = 'organization'
                      AND source_system IN ('ein', '{BMF_ANCHOR_SYSTEM}');

                    CREATE TEMP TABLE bmf_ein_pool AS
                    SELECT
                        regexp_replace(coalesce(ein::VARCHAR, ''), '[^0-9]', '', 'g') AS ein,
                        trim(coalesce(organization_name::VARCHAR, '')) AS canonical_name,
                        length(trim(coalesce(organization_name::VARCHAR, ''))) AS raw_name_len,
                        bridge_key(coalesce(organization_name::VARCHAR, '')) AS name_key,
                        {corp_match_key_sql('organization_name::VARCHAR')} AS corp_key,
                        {bmf_state_expr} AS org_state
                    FROM raw_bmf
                    WHERE regexp_full_match(
                            regexp_replace(coalesce(ein::VARCHAR, ''), '[^0-9]', '', 'g'),
                            '^[0-9]{{9}}$'
                          )
                      AND regexp_replace(coalesce(ein::VARCHAR, ''), '[^0-9]', '', 'g') NOT IN ({synthetic_ein_sql})
                      AND NOT regexp_matches(
                            regexp_replace(coalesce(ein::VARCHAR, ''), '[^0-9]', '', 'g'),
                            '^[0-9]00000000$'
                          )
                      AND {normalized_sql('organization_name')} <> ''
                      AND bridge_key(coalesce(organization_name::VARCHAR, '')) <> ''
                      AND regexp_replace(coalesce(ein::VARCHAR, ''), '[^0-9]', '', 'g')
                          NOT IN (SELECT ein FROM base_any_eins)
                    QUALIFY COUNT(*) OVER (
                        PARTITION BY regexp_replace(coalesce(ein::VARCHAR, ''), '[^0-9]', '', 'g')
                    ) = 1;
                    """
                )
            else:
                con.execute(
                    "CREATE TEMP TABLE bmf_ein_pool ("
                    "ein VARCHAR, canonical_name VARCHAR, raw_name_len BIGINT, name_key VARCHAR, corp_key VARCHAR, org_state VARCHAR)"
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
                    r._pin_sha256 AS pin_sha256,
                    regexp_replace(trim(coalesce(r.ein::VARCHAR, '')), '[^0-9]', '', 'g') AS filer_ein,
                    r.part,
                    r.source_element,
                    trim(coalesce(r.organization_name::VARCHAR, '')) AS related_name,
                    {norm_rel_name} AS related_norm_name,
                    trim(coalesce(r.related_ein_raw::VARCHAR, '')) AS related_ein_raw,
                    regexp_replace(trim(coalesce(r.related_ein_raw::VARCHAR, '')), '[^0-9]', '', 'g') AS related_ein_clean,
                    CASE
                        WHEN lower(trim(coalesce(r.related_ein_status::VARCHAR, ''))) IN ({stripped_sql})
                            THEN lower(trim(r.related_ein_status::VARCHAR))
                        WHEN trim(coalesce(r.related_ein_raw::VARCHAR, '')) = '' THEN 'absent'
                        WHEN trim(r.related_ein_raw::VARCHAR) = '000000000' THEN 'all_zero'
                        WHEN trim(r.related_ein_raw::VARCHAR) = '999999999' THEN 'all_nines'
                        WHEN regexp_replace(trim(r.related_ein_raw::VARCHAR), '[^0-9]', '', 'g')
                             = regexp_replace(trim(coalesce(r.ein::VARCHAR, '')), '[^0-9]', '', 'g') THEN 'same_as_filer'
                        WHEN NOT regexp_full_match(trim(r.related_ein_raw::VARCHAR), '^[0-9]{{9}}$')
                            OR trim(r.related_ein_raw::VARCHAR) IN ({synthetic_ein_sql})
                            OR regexp_matches(trim(r.related_ein_raw::VARCHAR), '^[0-9]00000000$')
                            THEN 'invalid_format'
                        ELSE 'reported'
                    END AS effective_ein_status,
                    (r.controlled_organization IS TRUE) AS is_controlled,
                    (r.part = 'II' AND (r.controlled_organization IS NOT TRUE) AND ({sponsorship_expr}))
                        AS is_fiscally_sponsored,
                    r.entry_ordinal,
                    {domicile_expr} AS domicile_state,
                    {exempt_sec_expr} AS exempt_code_section,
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
                  ON f.filing_id = r.filing_id
                 AND regexp_replace(trim(coalesce(f.ein::VARCHAR, '')), '[^0-9]', '', 'g')
                     = regexp_replace(trim(coalesce(r.ein::VARCHAR, '')), '[^0-9]', '', 'g')
                WHERE r.part IN ({parts_sql})
                  AND r.source_element IN ({elems_sql});

                -- Resolve both endpoints: Priority 1 = corroborated active publishable base org;
                -- Priority 2 = corroborated IRS EO BMF Tier-2 anchor (NEVER bare EIN alone!).
                CREATE TEMP TABLE resolved_rows AS
                WITH filer_matched AS (
                    SELECT
                        s.*,
                        CASE
                            WHEN fo.org_id IS NOT NULL AND fo.anchor_system IS NOT NULL
                                AND EXISTS (
                                    SELECT 1 FROM org_name_keys AS fk
                                    WHERE fk.org_id = fo.org_id
                                      AND fk.name_key = bridge_key(s.filer_name)
                                )
                            THEN fo.org_id
                            WHEN fo.org_id IS NULL AND fb.ein IS NOT NULL
                                AND bridge_key(s.filer_name) <> ''
                                AND (
                                    fb.name_key = bridge_key(s.filer_name)
                                    OR fb.corp_key = {corp_match_key_sql('s.filer_name')}
                                    OR (fb.raw_name_len >= 30 AND length(fb.name_key) >= 20 AND starts_with(bridge_key(s.filer_name), fb.name_key))
                                    OR (length(trim(s.filer_name)) >= 30 AND length(bridge_key(s.filer_name)) >= 20 AND starts_with(fb.name_key, bridge_key(s.filer_name)))
                                )
                            THEN 'bmf:' || fb.ein
                            ELSE NULL
                        END AS filer_org_id,
                        CASE
                            WHEN fo.org_id IS NOT NULL AND fo.anchor_system IS NOT NULL
                                AND EXISTS (
                                    SELECT 1 FROM org_name_keys AS fk
                                    WHERE fk.org_id = fo.org_id
                                      AND fk.name_key = bridge_key(s.filer_name)
                                )
                            THEN fo.anchor_system
                            WHEN fo.org_id IS NULL AND fb.ein IS NOT NULL
                                AND bridge_key(s.filer_name) <> ''
                                AND (
                                    fb.name_key = bridge_key(s.filer_name)
                                    OR fb.corp_key = {corp_match_key_sql('s.filer_name')}
                                    OR (fb.raw_name_len >= 30 AND length(fb.name_key) >= 20 AND starts_with(bridge_key(s.filer_name), fb.name_key))
                                    OR (length(trim(s.filer_name)) >= 30 AND length(bridge_key(s.filer_name)) >= 20 AND starts_with(fb.name_key, bridge_key(s.filer_name)))
                                )
                            THEN '{BMF_ANCHOR_SYSTEM}'
                            ELSE NULL
                        END AS filer_system,
                        CASE
                            WHEN fo.org_id IS NOT NULL AND fo.anchor_system IS NOT NULL
                                AND EXISTS (
                                    SELECT 1 FROM org_name_keys AS fk
                                    WHERE fk.org_id = fo.org_id
                                      AND fk.name_key = bridge_key(s.filer_name)
                                )
                            THEN fo.anchor_identifier
                            WHEN fo.org_id IS NULL AND fb.ein IS NOT NULL
                                AND bridge_key(s.filer_name) <> ''
                                AND (
                                    fb.name_key = bridge_key(s.filer_name)
                                    OR fb.corp_key = {corp_match_key_sql('s.filer_name')}
                                    OR (fb.raw_name_len >= 30 AND length(fb.name_key) >= 20 AND starts_with(bridge_key(s.filer_name), fb.name_key))
                                    OR (length(trim(s.filer_name)) >= 30 AND length(bridge_key(s.filer_name)) >= 20 AND starts_with(fb.name_key, bridge_key(s.filer_name)))
                                )
                            THEN fb.ein
                            ELSE NULL
                        END AS filer_identifier
                    FROM scoped_rows AS s
                    LEFT JOIN pub_ein_unique AS fo ON fo.ein = s.filer_ein
                    LEFT JOIN bmf_ein_pool AS fb ON fb.ein = s.filer_ein
                )
                SELECT
                    s.*,
                    CASE
                        WHEN s.effective_ein_status = 'reported'
                         AND ro.org_id IS NOT NULL
                         AND ro.anchor_system IS NOT NULL
                         AND ro.org_id <> s.filer_org_id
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
                        WHEN s.effective_ein_status = 'reported'
                         AND ro.org_id IS NULL
                         AND rb.ein IS NOT NULL
                         AND ('bmf:' || rb.ein) <> s.filer_org_id
                         AND bridge_key(s.related_name) <> ''
                         AND (
                             rb.name_key = bridge_key(s.related_name)
                             OR rb.corp_key = {corp_match_key_sql('s.related_name')}
                             OR (rb.raw_name_len >= 30 AND length(rb.name_key) >= 20 AND starts_with(bridge_key(s.related_name), rb.name_key))
                             OR (length(trim(s.related_name)) >= 30 AND length(bridge_key(s.related_name)) >= 20 AND starts_with(rb.name_key, bridge_key(s.related_name)))
                         )
                         AND (
                             s.domicile_state = ''
                             OR rb.org_state = ''
                             OR s.domicile_state = rb.org_state
                         )
                        THEN '{BMF_ANCHOR_SYSTEM}'
                        ELSE 'org_mention'
                    END AS related_system,
                    CASE
                        WHEN s.effective_ein_status = 'reported'
                         AND ro.org_id IS NOT NULL
                         AND ro.anchor_system IS NOT NULL
                         AND ro.org_id <> s.filer_org_id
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
                        WHEN s.effective_ein_status = 'reported'
                         AND ro.org_id IS NULL
                         AND rb.ein IS NOT NULL
                         AND ('bmf:' || rb.ein) <> s.filer_org_id
                         AND bridge_key(s.related_name) <> ''
                         AND (
                             rb.name_key = bridge_key(s.related_name)
                             OR rb.corp_key = {corp_match_key_sql('s.related_name')}
                             OR (rb.raw_name_len >= 30 AND length(rb.name_key) >= 20 AND starts_with(bridge_key(s.related_name), rb.name_key))
                             OR (length(trim(s.related_name)) >= 30 AND length(bridge_key(s.related_name)) >= 20 AND starts_with(rb.name_key, bridge_key(s.related_name)))
                         )
                         AND (
                             s.domicile_state = ''
                             OR rb.org_state = ''
                             OR s.domicile_state = rb.org_state
                         )
                        THEN rb.ein
                        ELSE 'irs990-sched-r-org:' || substr(sha256(s.related_norm_name), 1, 16)
                    END AS related_identifier
                FROM filer_matched AS s
                LEFT JOIN pub_ein_unique AS ro
                  ON s.effective_ein_status = 'reported'
                 AND ro.ein = s.related_ein_clean
                LEFT JOIN bmf_ein_pool AS rb
                  ON s.effective_ein_status = 'reported'
                 AND rb.ein = s.related_ein_clean
                WHERE s.filer_system IS NOT NULL
                  AND s.related_norm_name <> ''
                  AND s.tax_year IS NOT NULL
                  AND s.period_start IS NOT NULL
                  AND s.period_end IS NOT NULL
                  AND s.period_start <= s.period_end;

                CREATE TEMP TABLE unsupported_anchor_filers AS
                SELECT
                    s.filing_id,
                    s.pin_sha256,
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

            # P1-5: Deterministic struct_pack tie-breaking on arg_min in per_year & collapsed!
            rel_claim_tbl = con.execute(
                """
                WITH directed AS (
                    SELECT
                        CASE
                            WHEN is_controlled THEN 'controlled_by_exempt_org'
                            WHEN is_fiscally_sponsored THEN 'fiscally_sponsored_by'
                            WHEN part = 'II' THEN 'affiliated_exempt_org'
                            ELSE 'related_taxable_org'
                        END AS relationship_type,
                        CASE
                            WHEN is_controlled OR is_fiscally_sponsored THEN related_system
                            ELSE filer_system
                        END AS subject_system,
                        CASE
                            WHEN is_controlled OR is_fiscally_sponsored THEN related_identifier
                            ELSE filer_identifier
                        END AS subject_identifier,
                        CASE
                            WHEN (is_controlled OR is_fiscally_sponsored) AND related_system = 'org_mention'
                            THEN related_name
                            ELSE NULL
                        END AS subject_mention_text,
                        CASE
                            WHEN is_controlled OR is_fiscally_sponsored THEN filer_system
                            ELSE related_system
                        END AS object_system,
                        CASE
                            WHEN is_controlled OR is_fiscally_sponsored THEN filer_identifier
                            ELSE related_identifier
                        END AS object_identifier,
                        CASE
                            WHEN NOT (is_controlled OR is_fiscally_sponsored) AND related_system = 'org_mention'
                            THEN related_name
                            ELSE NULL
                        END AS object_mention_text,
                        tax_year,
                        period_start,
                        period_end,
                        part,
                        exempt_code_section,
                        is_controlled,
                        is_fiscally_sponsored,
                        filing_id,
                        pin_sha256,
                        entry_ordinal,
                        filer_ein,
                        related_ein_raw,
                        effective_ein_status,
                        (related_system <> 'org_mention') AS both_endpoints_corroborated
                    FROM resolved_rows
                ),
                per_year AS (
                    SELECT
                        relationship_type,
                        subject_system,
                        subject_identifier,
                        MAX(subject_mention_text) AS subject_mention_text,
                        object_system,
                        object_identifier,
                        MAX(object_mention_text) AS object_mention_text,
                        tax_year,
                        MIN(period_start) AS year_start,
                        MAX(period_end) AS year_end,
                        COUNT(*) AS year_obs,
                        arg_min(part, struct_pack(ord := entry_ordinal, fid := filing_id)) AS rep_part,
                        arg_min(exempt_code_section, struct_pack(ord := entry_ordinal, fid := filing_id)) AS rep_exempt_sec,
                        BOOL_OR(is_controlled) AS any_controlled,
                        BOOL_OR(is_fiscally_sponsored) AS any_sponsored,
                        arg_min(filing_id, struct_pack(ord := entry_ordinal, fid := filing_id)) AS rep_filing_id,
                        arg_min(pin_sha256, struct_pack(ord := entry_ordinal, fid := filing_id)) AS rep_sha256,
                        MIN(entry_ordinal) AS rep_ordinal,
                        arg_min(filer_ein, struct_pack(ord := entry_ordinal, fid := filing_id)) AS rep_filer_ein,
                        arg_min(related_ein_raw, struct_pack(ord := entry_ordinal, fid := filing_id)) AS rep_related_ein_raw,
                        arg_min(effective_ein_status, struct_pack(ord := entry_ordinal, fid := filing_id)) AS rep_ein_status,
                        BOOL_AND(both_endpoints_corroborated) AS all_corroborated
                    FROM directed
                    WHERE NOT (subject_system = object_system AND subject_identifier = object_identifier)
                    GROUP BY
                        relationship_type,
                        subject_system,
                        subject_identifier,
                        object_system,
                        object_identifier,
                        tax_year
                ),
                flagged AS (
                    SELECT
                        *,
                        CASE
                            WHEN LAG(tax_year) OVER (
                                PARTITION BY relationship_type, subject_system, subject_identifier,
                                             object_system, object_identifier
                                ORDER BY tax_year
                            ) IS NULL
                              OR tax_year - LAG(tax_year) OVER (
                                PARTITION BY relationship_type, subject_system, subject_identifier,
                                             object_system, object_identifier
                                ORDER BY tax_year
                            ) > 1
                            THEN 1 ELSE 0
                        END AS new_island
                    FROM per_year
                ),
                islands AS (
                    SELECT
                        *,
                        SUM(new_island) OVER (
                            PARTITION BY relationship_type, subject_system, subject_identifier,
                                         object_system, object_identifier
                            ORDER BY tax_year
                        ) AS island_id
                    FROM flagged
                ),
                collapsed AS (
                    SELECT
                        relationship_type,
                        subject_system,
                        subject_identifier,
                        MAX(subject_mention_text) AS subject_mention_text,
                        object_system,
                        object_identifier,
                        MAX(object_mention_text) AS object_mention_text,
                        MIN(year_start) AS valid_from,
                        MAX(year_end) AS valid_through,
                        MIN(year_start) AS first_observed_on,
                        MAX(year_end) AS last_observed_on,
                        SUM(year_obs) AS observation_count,
                        arg_min(rep_part, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_part,
                        arg_min(rep_exempt_sec, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_exempt_sec,
                        BOOL_OR(any_controlled) AS any_controlled,
                        BOOL_OR(any_sponsored) AS any_sponsored,
                        arg_min(rep_filing_id, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_filing_id,
                        arg_min(rep_sha256, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_sha256,
                        arg_min(rep_ordinal, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_ordinal,
                        arg_min(rep_filer_ein, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_filer_ein,
                        arg_min(rep_related_ein_raw, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_related_ein_raw,
                        arg_min(rep_ein_status, struct_pack(yr := tax_year, fid := rep_filing_id)) AS rep_ein_status,
                        MIN(tax_year) AS first_tax_year,
                        MAX(tax_year) AS last_tax_year,
                        BOOL_AND(all_corroborated) AS all_corroborated
                    FROM islands
                    GROUP BY
                        relationship_type,
                        subject_system,
                        subject_identifier,
                        object_system,
                        object_identifier,
                        island_id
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
                     || ';kind=' || CASE
                         WHEN any_controlled THEN 'controlled_organization'
                         WHEN any_sponsored THEN 'fiscally_sponsored_project'
                         ELSE 'related_organization'
                     END
                     || CASE WHEN rep_exempt_sec IS NOT NULL THEN ';section=' || rep_exempt_sec ELSE '' END)::VARCHAR
                        AS role_detail,
                    $asserter::VARCHAR AS asserted_by,
                    $method::VARCHAR AS method_version,
                    ('spicy-regs:irs990_schedule_r@sha256:' || rep_sha256 || '#' || to_json(struct_pack(
                        entry_ordinal := rep_ordinal,
                        filer_ein := rep_filer_ein,
                        filing_id := rep_filing_id,
                        first_tax_year := first_tax_year,
                        last_tax_year := last_tax_year,
                        part := rep_part,
                        related_ein_raw := rep_related_ein_raw,
                        related_ein_status := rep_ein_status
                    ))::VARCHAR)::VARCHAR AS evidence_locator,
                    CASE
                        WHEN all_corroborated THEN 'publisher_stated'
                        ELSE 'publisher_stated_name_endpoint'
                    END::VARCHAR AS assertion_basis,
                    CASE
                        WHEN all_corroborated THEN 'publishable'
                        ELSE 'internal_evidence_only'
                    END::VARCHAR AS audience,
                    rep_sha256::VARCHAR AS source_sha256
                FROM collapsed
                ORDER BY relationship_type, subject_identifier, object_identifier, valid_from
                """,
                {
                    "asserter": SCHEDULE_R_ASSERTER,
                    "method": SCHEDULE_R_METHOD_VERSION,
                },
            ).to_arrow_table()

            anom_sql = ", ".join(f"'{s}'" for s in ANOMALOUS_EIN_STATUSES)
            queue_tbl = con.execute(
                f"""
                WITH ein_anomalies AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'org_mention'::VARCHAR AS left_source_system,
                        ('schedule-r-audit:' || substr(sha256(
                            'ein|' || filing_id || '|' || entry_ordinal::VARCHAR || '|' || filer_ein || '|' || effective_ein_status
                        ), 1, 16))::VARCHAR AS left_source_identifier,
                        CAST(NULL AS VARCHAR) AS right_source_system,
                        CAST(NULL AS VARCHAR) AS right_source_identifier,
                        'hold'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('Schedule R Part ' || part || ' filer_ein=' || filer_ein
                         || ' stripped anomalous related_ein_raw=' || related_ein_raw
                         || ' (status=' || effective_ein_status || ') for related_name=' || related_name)::VARCHAR
                            AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        'schedule-r-ein-hygiene'::VARCHAR AS category,
                        ('Stripped unusable Schedule R EIN (' || effective_ein_status
                         || '); retained raw text and never merged on EIN')::VARCHAR AS reason,
                        ('spicy-regs:irs990_schedule_r@sha256:' || pin_sha256 || '#' || to_json(struct_pack(
                            entry_ordinal := entry_ordinal,
                            filer_ein := filer_ein,
                            filing_id := filing_id,
                            part := part,
                            related_ein_raw := related_ein_raw,
                            related_ein_status := effective_ein_status
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        pin_sha256::VARCHAR AS source_sha256
                    FROM scoped_rows
                    WHERE effective_ein_status IN ({anom_sql})
                ),
                unsupported_anchors AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'org_mention'::VARCHAR AS left_source_system,
                        ('schedule-r-audit:' || substr(sha256(
                            'anchor|' || filing_id || '|' || entry_ordinal::VARCHAR || '|' || raw_anchor_system || '|' || raw_anchor_identifier
                        ), 1, 16))::VARCHAR AS left_source_identifier,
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
                        ('spicy-regs:irs990_schedule_r@sha256:' || pin_sha256 || '#' || to_json(struct_pack(
                            anchor_system := raw_anchor_system,
                            entry_ordinal := entry_ordinal,
                            filing_id := filing_id,
                            part := part
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $ruling::VARCHAR AS ruling,
                        pin_sha256::VARCHAR AS source_sha256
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
                },
            ).to_arrow_table()
            # Selective Tier-2 minting: mint ONLY corroborated IRS EO BMF nonprofits that actually
            # participate in >= 1 emitted Schedule R edge, stamping Form 990 filing SHA-256 (NEVER BMF SHA!).
            if bmf_enabled and rel_claim_tbl.num_rows > 0:
                con.register("emitted_rel_claims", rel_claim_tbl)
                bmf_norm_sql = normalized_sql("b.canonical_name")
                entity_obs_tbl = con.execute(
                    f"""
                    WITH participating AS (
                        SELECT
                            subject_identifier AS ein,
                            MIN(source_sha256) AS rep_sha256,
                            MIN(evidence_locator) AS rep_locator
                        FROM emitted_rel_claims
                        WHERE subject_system = '{BMF_ANCHOR_SYSTEM}'
                        GROUP BY 1
                        UNION ALL
                        SELECT
                            object_identifier AS ein,
                            MIN(source_sha256) AS rep_sha256,
                            MIN(evidence_locator) AS rep_locator
                        FROM emitted_rel_claims
                        WHERE object_system = '{BMF_ANCHOR_SYSTEM}'
                        GROUP BY 1
                    ),
                    dedup_p AS (
                        SELECT
                            ein,
                            MIN(rep_sha256) AS rep_sha256,
                            MIN(rep_locator) AS rep_locator
                        FROM participating
                        GROUP BY ein
                    )
                    SELECT
                        ('irs-eo-bmf:' || p.ein)::VARCHAR AS obs_key,
                        'organization'::VARCHAR AS entity_kind,
                        '{BMF_ANCHOR_SYSTEM}'::VARCHAR AS anchor_system,
                        p.ein::VARCHAR AS anchor_identifier,
                        b.canonical_name::VARCHAR AS canonical_name,
                        {bmf_norm_sql}::VARCHAR AS normalized_name,
                        'irs_exempt_organization'::VARCHAR AS role_or_kind,
                        CAST(NULL AS VARCHAR) AS parent_anchor_system,
                        CAST(NULL AS VARCHAR) AS parent_anchor_identifier,
                        CASE
                            WHEN regexp_full_match(b.org_state, '^[A-Z]{{2}}$') THEN b.org_state
                            ELSE NULL
                        END::VARCHAR AS state,
                        'US'::VARCHAR AS country,
                        CAST(NULL AS BIGINT) AS birth_year,
                        'active'::VARCHAR AS status,
                        'publishable'::VARCHAR AS audience,
                        'tier2_ref'::VARCHAR AS mint_tier,
                        p.rep_sha256::VARCHAR AS source_sha256,
                        ('spicy-regs:irs990_schedule_r@sha256:' || p.rep_sha256 || '#' || to_json(struct_pack(
                            bmf_corroborated := true,
                            ein := p.ein
                        ))::VARCHAR)::VARCHAR AS evidence_locator
                    FROM dedup_p AS p
                    JOIN bmf_ein_pool AS b ON b.ein = p.ein
                    ORDER BY p.ein
                    """
                ).to_arrow_table()
                id_claim_tbl = con.execute(
                    f"""
                    WITH participating AS (
                        SELECT subject_identifier AS ein, MIN(source_sha256) AS rep_sha256
                        FROM emitted_rel_claims
                        WHERE subject_system = '{BMF_ANCHOR_SYSTEM}'
                        GROUP BY 1
                        UNION ALL
                        SELECT object_identifier AS ein, MIN(source_sha256) AS rep_sha256
                        FROM emitted_rel_claims
                        WHERE object_system = '{BMF_ANCHOR_SYSTEM}'
                        GROUP BY 1
                    ),
                    dedup_p AS (
                        SELECT ein, MIN(rep_sha256) AS rep_sha256
                        FROM participating
                        GROUP BY ein
                    )
                    SELECT
                        'organization'::VARCHAR AS entity_kind,
                        '{BMF_ANCHOR_SYSTEM}'::VARCHAR AS anchor_system,
                        p.ein::VARCHAR AS anchor_identifier,
                        'ein'::VARCHAR AS source_system,
                        p.ein::VARCHAR AS source_identifier,
                        FALSE::BOOLEAN AS is_primary,
                        CAST(NULL AS DATE) AS valid_from,
                        CAST(NULL AS DATE) AS valid_through,
                        'publishable'::VARCHAR AS audience,
                        'E2'::VARCHAR AS evidence_grade,
                        $method::VARCHAR AS method_version,
                        p.rep_sha256::VARCHAR AS source_sha256,
                        ('spicy-regs:irs990_schedule_r@sha256:' || p.rep_sha256 || '#' || to_json(struct_pack(
                            bmf_corroborated := true,
                            ein := p.ein
                        ))::VARCHAR)::VARCHAR AS evidence_locator
                    FROM dedup_p AS p
                    JOIN bmf_ein_pool AS b ON b.ein = p.ein
                    ORDER BY p.ein
                    """,
                    {"method": SCHEDULE_R_METHOD_VERSION},
                ).to_arrow_table()
            else:
                entity_obs_tbl = ENTITY_OBS_SCHEMA.empty_table()
                id_claim_tbl = ID_CLAIM_SCHEMA.empty_table()
        finally:
            con.close()

        entity_obs = (
            entity_obs_tbl.cast(ENTITY_OBS_SCHEMA)
            if entity_obs_tbl.num_rows > 0
            else ENTITY_OBS_SCHEMA.empty_table()
        )
        id_claim = (
            id_claim_tbl.cast(ID_CLAIM_SCHEMA)
            if id_claim_tbl.num_rows > 0
            else ID_CLAIM_SCHEMA.empty_table()
        )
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
        all_pins = tuple([p for p, _ in sr_verified] + [p for p, _ in fl_verified])
        output = ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=judgement_or_queue,
            source_pins=all_pins,
        )
        validate_arrow_table_schema(
            output.entity_obs, ENTITY_OBS_SCHEMA, label=f"{self.name}.entity_obs"
        )
        validate_arrow_table_schema(
            output.id_claim, ID_CLAIM_SCHEMA, label=f"{self.name}.id_claim"
        )
        validate_arrow_table_schema(
            output.rel_claim, REL_CLAIM_SCHEMA, label=f"{self.name}.rel_claim"
        )
        validate_arrow_table_schema(
            output.label_claim, LABEL_CLAIM_SCHEMA, label=f"{self.name}.label_claim"
        )
        validate_arrow_table_schema(
            output.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label=f"{self.name}.judgement_or_queue",
        )
        return output


__all__ = [
    "ALLOWED_SCHEDULE_R_ANCHOR_SYSTEMS",
    "ALLOWED_SCHEDULE_R_PARTS",
    "ALLOWED_SOURCE_ELEMENTS",
    "ANOMALOUS_EIN_STATUSES",
    "CANARY_ARCHIVE_SHA256",
    "SCHEDULE_R_ACTOR",
    "SCHEDULE_R_ASSERTER",
    "SCHEDULE_R_METHOD_VERSION",
    "SCHEDULE_R_QUEUE_RULING",
    "SCHEDULE_R_VISUAL_REVIEW_REF",
    "STRIPPED_EIN_STATUSES",
    "ScheduleRConnector",
]
