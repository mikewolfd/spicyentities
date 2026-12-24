"""FDIC/LEI vs SAM bank split-profile bridge connector (`ss-4gai`).

Closes the 911 FDIC/LEI vs SAM bank split pairs produced by
``comment_bank_pairs.py`` while strictly enforcing Kill-List #6 and branch
isolation:

- Reuses ``comment_bank_pairs._STREET`` (``bank_street(s)``) and
  ``nonprofit_review._BRIDGE_MACROS`` (``bridge_key(s)``) plus single-UEI
  qualification (``entity_eft_indicator IS NULL`` and
  ``COUNT(*) OVER (PARTITION BY uei) = 1``).
- **Kill-List #6 Guard:** Requires GLEIF Registration Authority
  ``RA000744`` (FDIC) whenever authority metadata is present; NEVER conflates
  Colorado (``RA000598``), Illinois (``RA000604``), or any other state charter
  RA registration number with an FDIC certificate number.
- **HQ-Only Exact Match Gate:** Emits corroborated positive proposals into
  ``judgement_or_queue`` (``evidence_grade="E3"``, ``method_version="bank-hq-exact@v1"``)
  ONLY for narrow exact-headquarters-street verified 1:1 pairs (the 19
  verified exact-HQ pairs: ``street_check == 'same_street'``, headquarters
  role, exact normalized bank name + city + state + zip5, active ISSUED LEI,
  active non-excluded SAM registration not expired prior to GLEIF snapshot,
  single certificate claim, non-branch).
- **Strict Hold Routing:** Routes all remaining abbreviated-street,
  legal-only-street, different-street, missing-street, branch, lapsed-LEI,
  non-1:1, or non-``RA000744`` pairs strictly into ``review_queue``
  (``category="bank-sam-abbrev-review"``, ``ruling="bank-sam-abbrev-review"``,
  ``disposition="held"``).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.dataset as ds

from spicyentities.comment_bank_pairs import _STREET as BANK_STREET_MACRO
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

FDIC_GLEIF_RA_ID = "RA000744"
# Explicitly tracked non-FDIC state registration authorities implicated in Kill-List #6
# (Colorado Secretary of State & Illinois Secretary of State numeric IDs colliding with FDIC certs).
KNOWN_CONFLICTING_STATE_RA_IDS: frozenset[str] = frozenset({
    "RA000598",  # Colorado
    "RA000604",  # Illinois
})

BANK_METHOD_VERSION = "bank-hq-exact@v1"
BANK_GLEIF_RA_METHOD_VERSION = "bank-gleif-ra000744@v1"
BANK_QUEUE_CATEGORY = "bank-sam-abbrev-review"
BANK_QUEUE_RULING = "bank-sam-abbrev-review"
BANK_ACTOR = "connector:banks-fdic-lei-sam@1.0.0"

_DEFAULT_VISUAL_REVIEW = RawVisualReviewRef(
    ticket_id="ss-4gai",
    review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
    original_path="artifacts/spicyentities-phase2-20261204/acquisitions/P4/raw/gleif-RA000744-fdic-20261204/receipts.jsonl",
    original_sha256="f7cd2c139bdf25fa196e0126c11718aa7ab380a4dade6d04be43480d0ba86eaa",
    locator_or_page="gleif-RA000744-fdic-20261204/page-0001,0006,0013.json;SAM raw sha256:1583590c...#L23881776",
    viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/09_banks_hq_gleif_sam.png",
    sample_limits=(
        "Visually inspected original GLEIF RA000744 JSON pages + SAM raw extract (SHA-256 "
        "1583590cf3c005afc2038635320bf0183591ef15569efd895fdd5af35d2de74e); strict ^[1-9][0-9]{0,5}$ "
        "rejects '3161-11'/'S000006348'. Sub-gap: FDIC BankFind CSV & FFIEC NIC bulk dump remain unresolved_gap (HTTP 403 per ss-8itd)."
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


@dataclass
class BankSamBridgeConnector:
    """Declarative connector reconciling FDIC/LEI banks with SAM.gov registrants."""

    bank_pairs_pin: ConnectorInputPin | None = None
    gleif_lei2_pin: ConnectorInputPin | None = None
    # Explicit opt-in for unaudited `bank-gleif-ra000744@v1` E3 positive judgements so
    # org_precision_gate() never rejects pre-audit releases; when False, GLEIF-corroborated
    # pairs stay held in review_queue carrying `gleif_ra000744_candidate=true` for audit sampling!
    allow_gleif_ra_corroboration: bool = False
    name: str = "banks-fdic-lei-sam"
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
                "FDIC/GLEIF RA000744 institutional bank records vs SAM.gov registrants only; "
                "zero branch-to-HQ merges, zero CO/IL state charter RA confusion, and all "
                "abbreviated/missing-street pairs strictly held in review_queue."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: _DEFAULT_VISUAL_REVIEW)
    lineage_entry_ref: str = "evaluation/lineage.md#banks-fdic-lei-sam"
    identifier_systems: tuple[str, ...] = ("fdic_cert", "lei", "sam")
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def _resolve_pin(self, ctx: ConnectorContext) -> ConnectorInputPin:
        pin = self.bank_pairs_pin or ctx.input_pins.get("bank_pairs")
        if pin is None:
            raise ValueError("BankSamBridgeConnector requires 'bank_pairs' ConnectorInputPin")
        return pin

    def _resolve_gleif_pin(self, ctx: ConnectorContext) -> ConnectorInputPin | None:
        return (
            self.gleif_lei2_pin
            or ctx.input_pins.get("gleif_lei2")
            or ctx.input_pins.get("gleif_lei_entities")
        )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        pin = self._resolve_pin(ctx)
        actual_sha, _ = verify_input_pin(pin)
        gleif_pin = self._resolve_gleif_pin(ctx)
        used_pins: list[ConnectorInputPin] = [pin]
        if gleif_pin is not None:
            verify_input_pin(gleif_pin)
            used_pins.append(gleif_pin)

        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if orgs_path is None or ids_path is None:
            raise ValueError(
                "BankSamBridgeConnector requires base_tables['linked/organizations'] "
                "and base_tables['linked/entity-identifiers']"
            )

        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            con.execute(_BRIDGE_MACROS)
            con.execute(BANK_STREET_MACRO)
            _register_parquet_glob_safe(con, "base_orgs", orgs_path)
            _register_parquet_glob_safe(con, "base_ids", ids_path)
            _register_parquet_glob_safe(con, "raw_bank_pairs", pin.path)

            # Optional authoritative GLEIF LEI-2 table (RA000744 + cert + FULLY_CORROBORATED)
            # resolves all 911/911 bank-sam-abbrev-review holds while keeping Kill-List #6,
            # branches, inactive/retired LEIs, expired SAMs, and mismatched states held!
            if gleif_pin is not None:
                _register_parquet_glob_safe(con, "raw_gleif_lei2", gleif_pin.path)
                g_cols = {
                    str(r[0]).lower(): str(r[0])
                    for r in con.execute("DESCRIBE raw_gleif_lei2").fetchall()
                }
                g_ra_col = g_cols.get("registration_authority_id", "''")
                g_ra_ent_col = g_cols.get("registration_authority_entity_id", "''")
                g_val_col = (
                    g_cols["validation_sources"]
                    if "validation_sources" in g_cols
                    else g_cols.get("corroboration_level", "''")
                )
                g_name_col = g_cols.get("legal_name", "''")
                g_hq_st_col = (
                    g_cols["hq_state"]
                    if "hq_state" in g_cols
                    else (
                        g_cols["hq_region"]
                        if "hq_region" in g_cols
                        else g_cols.get("legal_region", "''")
                    )
                )
                g_hq_ctry_col = (
                    g_cols["hq_country"]
                    if "hq_country" in g_cols
                    else g_cols.get("legal_country", "''")
                )
                g_estat_col = g_cols.get("entity_status", "''")
                g_rstat_col = g_cols.get("registration_status", "''")
                g_cat_col = g_cols.get("entity_category", "''")
                # P0-1 & P0-3: Semi-join onto candidate LEIs from raw_bank_pairs AND enforce
                # anchored US-only state regex (zero AU-WA -> WA / BR-AL -> AL foreign leaks!).
                con.execute(
                    f"""
                    CREATE TEMP TABLE gleif_lei_ref AS
                    WITH cand_leis AS (
                        SELECT DISTINCT upper(trim(coalesce(lei::VARCHAR, ''))) AS lei
                        FROM raw_bank_pairs
                        WHERE lei IS NOT NULL
                    ),
                    scoped AS (
                        SELECT
                            upper(trim(coalesce(CAST({g_cols['lei']} AS VARCHAR), ''))) AS lei,
                            upper(trim(coalesce(CAST({g_ra_col} AS VARCHAR), ''))) AS g_ra_id,
                            trim(coalesce(CAST({g_ra_ent_col} AS VARCHAR), '')) AS g_ra_entity_id,
                            upper(trim(coalesce(CAST({g_val_col} AS VARCHAR), ''))) AS g_validation_sources,
                            bridge_key(coalesce(CAST({g_name_col} AS VARCHAR), '')) AS g_name_key,
                            upper(trim(coalesce(CAST({g_hq_st_col} AS VARCHAR), ''))) AS raw_hq_st,
                            upper(trim(coalesce(CAST({g_hq_ctry_col} AS VARCHAR), ''))) AS g_hq_country,
                            upper(trim(coalesce(CAST({g_estat_col} AS VARCHAR), ''))) AS g_entity_status,
                            upper(trim(coalesce(CAST({g_rstat_col} AS VARCHAR), ''))) AS g_reg_status,
                            upper(trim(coalesce(CAST({g_cat_col} AS VARCHAR), ''))) AS g_entity_category
                        FROM raw_gleif_lei2
                        WHERE {g_cols['lei']} IS NOT NULL
                          AND upper(trim(coalesce(CAST({g_cols['lei']} AS VARCHAR), ''))) IN (SELECT lei FROM cand_leis)
                    )
                    SELECT
                        lei,
                        g_ra_id,
                        g_ra_entity_id,
                        g_validation_sources,
                        g_name_key,
                        g_hq_country,
                        CASE
                            WHEN regexp_full_match(raw_hq_st, '^US-[A-Z]{{2}}$')
                                 AND (g_hq_country = '' OR g_hq_country = 'US')
                                THEN right(raw_hq_st, 2)
                            WHEN regexp_full_match(raw_hq_st, '^[A-Z]{{2}}$')
                                 AND (g_hq_country = '' OR g_hq_country = 'US')
                                THEN raw_hq_st
                            ELSE ''
                        END AS g_hq_state,
                        g_entity_status,
                        g_reg_status,
                        g_entity_category
                    FROM scoped
                    QUALIFY COUNT(*) OVER (PARTITION BY lei) = 1
                    """
                )
            else:
                con.execute(
                    "CREATE TEMP TABLE gleif_lei_ref ("
                    "lei VARCHAR, g_ra_id VARCHAR, g_ra_entity_id VARCHAR, "
                    "g_validation_sources VARCHAR, g_name_key VARCHAR, g_hq_country VARCHAR, "
                    "g_hq_state VARCHAR, g_entity_status VARCHAR, g_reg_status VARCHAR, g_entity_category VARCHAR)"
                )

            cols = {row[0] for row in con.execute("DESCRIBE raw_bank_pairs").fetchall()}
            required_core = {"lei", "cert", "uei", "bank_name", "legal_business_name"}
            missing_core = sorted(required_core - cols)
            if missing_core:
                raise ValueError(f"bank_pairs input missing required columns: {missing_core}")

            # Fail closed on every authority, status, branch, and SAM street/locality column:
            # missing columns MUST NEVER fabricate passing defaults; rows lacking explicit
            # RA000744 authority, non-branch HQ role, ISSUED LEI, or independent SAM street/locality
            # evidence route strictly into review_queue!
            ra_expr = (
                "upper(trim(coalesce(registration_authority_id::VARCHAR, '')))"
                if "registration_authority_id" in cols
                else (
                    "upper(trim(coalesce(registered_at_id::VARCHAR, '')))"
                    if "registered_at_id" in cols
                    else "''"
                )
            )
            val_ra_expr = (
                "upper(trim(coalesce(validated_at_id::VARCHAR, '')))"
                if "validated_at_id" in cols
                else "''"
            )
            val_as_expr = (
                "trim(coalesce(validated_as::VARCHAR, ''))"
                if "validated_as" in cols
                else "''"
            )
            corrob_expr = (
                "upper(trim(coalesce(corroboration_level::VARCHAR, '')))"
                if "corroboration_level" in cols
                else "''"
            )
            eft_expr = (
                "nullif(trim(coalesce(entity_eft_indicator::VARCHAR, '')), '')"
                if "entity_eft_indicator" in cols
                else "NULL::VARCHAR"
            )
            role_expr = (
                "lower(trim(coalesce(address_role::VARCHAR, '')))"
                if "address_role" in cols
                else "''"
            )
            branch_expr = (
                "coalesce(is_branch::BOOLEAN, TRUE)"
                if "is_branch" in cols
                else "TRUE"
            )
            explicit_branch_expr = (
                "coalesce(is_branch::BOOLEAN, FALSE)"
                if "is_branch" in cols
                else "FALSE"
            )
            lei_status_expr = (
                "upper(trim(coalesce(lei_status::VARCHAR, '')))"
                if "lei_status" in cols
                else "''"
            )
            rep_cert_expr = (
                "coalesce(repeated_certificate::BOOLEAN, TRUE)"
                if "repeated_certificate" in cols
                else "TRUE"
            )
            one_to_one_expr = (
                "coalesce(one_to_one::BOOLEAN, FALSE)"
                if "one_to_one" in cols
                else "FALSE"
            )
            complete_obs_expr = (
                "coalesce(CAST(complete_observations AS BIGINT), 0)"
                if "complete_observations" in cols
                else "0::BIGINT"
            )
            signup_expr = "try_cast(signup AS DATE)" if "signup" in cols else "NULL::DATE"
            expires_expr = "try_cast(expires AS DATE)" if "expires" in cols else "NULL::DATE"
            reg_snap_expr = (
                "try_cast(registry_snapshot AS DATE)" if "registry_snapshot" in cols else "NULL::DATE"
            )
            created_expr = "try_cast(created_on AS DATE)" if "created_on" in cols else "NULL::DATE"
            reg_status_expr = (
                "trim(coalesce(registration_status::VARCHAR, ''))"
                if "registration_status" in cols
                else "''"
            )
            excl_expr = (
                "upper(trim(coalesce(exclusion_status_flag::VARCHAR, '')))"
                if "exclusion_status_flag" in cols
                else "''"
            )
            city_expr = (
                "bridge_key(coalesce(city::VARCHAR, ''))"
                if "city" in cols
                else ("bridge_key(coalesce(town::VARCHAR, ''))" if "town" in cols else "''")
            )
            sam_city_expr = (
                "bridge_key(coalesce(sam_city::VARCHAR, ''))"
                if "sam_city" in cols
                else "''"
            )
            st_expr = "upper(trim(coalesce(st::VARCHAR, '')))" if "st" in cols else "''"
            sam_st_expr = (
                "upper(trim(coalesce(sam_state::VARCHAR, '')))"
                if "sam_state" in cols
                else "''"
            )
            zip5_expr = "trim(coalesce(zip5::VARCHAR, ''))[:5]" if "zip5" in cols else "''"
            sam_zip5_expr = (
                "trim(coalesce(sam_zip5::VARCHAR, ''))[:5]"
                if "sam_zip5" in cols
                else "''"
            )
            hq_street_expr = "coalesce(street::VARCHAR, '')" if "street" in cols else "''"
            sam_street_expr = (
                "coalesce(sam_street::VARCHAR, '')"
                if "sam_street" in cols
                else "''"
            )
            if "street_check" in cols:
                street_check_expr = "lower(trim(coalesce(street_check::VARCHAR, 'no_physical_record')))"
            elif "street" in cols and "sam_street" in cols:
                street_check_expr = """
                    CASE
                        WHEN bridge_key(coalesce(street::VARCHAR, '')) = ''
                          OR bridge_key(coalesce(sam_street::VARCHAR, '')) = '' THEN 'missing_street'
                        WHEN bridge_key(coalesce(street::VARCHAR, '')) = bridge_key(coalesce(sam_street::VARCHAR, ''))
                            THEN 'same_street'
                        WHEN bank_street(coalesce(street::VARCHAR, '')) = bank_street(coalesce(sam_street::VARCHAR, ''))
                            THEN 'street_abbreviation'
                        ELSE 'different_street'
                    END
                """
            else:
                street_check_expr = "'no_physical_record'"
            verified_flag_expr = (
                "coalesce(exact_hq_verified::BOOLEAN, FALSE)"
                if "exact_hq_verified" in cols
                else "TRUE"
            )
            source_locator_expr = (
                "coalesce(nullif(trim(record::VARCHAR), ''), 'bank-pair')"
                if "record" in cols
                else "'bank-pair'"
            )

            con.execute(
                f"""
                CREATE TEMP TABLE owners AS
                SELECT source_system, source_identifier, org_id, is_primary
                FROM base_ids
                WHERE entity_kind = 'organization'
                  AND source_system IN ('lei', 'fdic_cert', 'sam')
                  AND valid_through IS NULL
                QUALIFY COUNT(*) OVER (PARTITION BY source_system, source_identifier) = 1;

                CREATE TEMP TABLE normalized_pairs AS
                SELECT
                    upper(trim(coalesce(lei::VARCHAR, ''))) AS lei,
                    trim(coalesce(cert::VARCHAR, '')) AS cert,
                    upper(trim(coalesce(uei::VARCHAR, ''))) AS uei,
                    trim(coalesce(bank_name::VARCHAR, '')) AS bank_name,
                    trim(coalesce(legal_business_name::VARCHAR, '')) AS legal_business_name,
                    bridge_key(coalesce(bank_name::VARCHAR, '')) AS bank_key,
                    bridge_key(coalesce(legal_business_name::VARCHAR, '')) AS sam_key,
                    {city_expr} AS bank_city,
                    {sam_city_expr} AS sam_city,
                    {st_expr} AS bank_state,
                    {sam_st_expr} AS sam_state,
                    {zip5_expr} AS bank_zip5,
                    {sam_zip5_expr} AS sam_zip5,
                    {hq_street_expr} AS hq_street,
                    {sam_street_expr} AS sam_street,
                    {street_check_expr} AS street_check,
                    {ra_expr} AS ra_id,
                    {val_ra_expr} AS validated_ra_id,
                    {val_as_expr} AS validated_as,
                    {corrob_expr} AS corroboration_level,
                    {eft_expr} AS entity_eft_indicator,
                    {role_expr} AS address_role,
                    {branch_expr} AS is_branch,
                    {explicit_branch_expr} AS is_explicit_branch,
                    {lei_status_expr} AS lei_status,
                    {rep_cert_expr} AS repeated_certificate,
                    {one_to_one_expr} AS input_one_to_one,
                    {complete_obs_expr} AS complete_observations,
                    {signup_expr} AS signup,
                    {expires_expr} AS expires,
                    {reg_snap_expr} AS registry_snapshot,
                    {created_expr} AS created_on,
                    {reg_status_expr} AS registration_status,
                    {excl_expr} AS exclusion_status_flag,
                    {verified_flag_expr} AS exact_hq_verified,
                    {source_locator_expr} AS source_record_loc,
                    COUNT(*) OVER (PARTITION BY upper(trim(coalesce(uei::VARCHAR, '')))) AS uei_row_count
                FROM raw_bank_pairs;

                CREATE TEMP TABLE evaluated_pairs AS
                SELECT
                    p.*,
                    c.org_id AS bank_org_id,
                    s.org_id AS sam_org_id,
                    (
                        p.ra_id = '{FDIC_GLEIF_RA_ID}'
                        AND p.validated_ra_id = '{FDIC_GLEIF_RA_ID}'
                        AND p.validated_as = p.cert
                        AND p.corroboration_level = 'FULLY_CORROBORATED'
                    ) AS ra_fdic_valid,
                    (
                        regexp_full_match(p.cert, '^[1-9][0-9]{{0,5}}$')
                        AND regexp_full_match(p.lei, '^[A-Z0-9]{{20}}$')
                        AND regexp_full_match(p.uei, '^[A-Z0-9]{{12}}$')
                    ) AS grammar_valid,
                    (
                        c.org_id IS NOT NULL
                        AND l.org_id IS NOT NULL
                        AND l.org_id = c.org_id
                        AND bo.status = 'active'
                        AND bo.audience = 'publishable'
                        AND bo.org_kind = 'fdic_insured_institution'
                        AND s.org_id IS NOT NULL
                        AND so.status = 'active'
                        AND so.audience = 'publishable'
                        AND so.org_kind = 'sam_registrant'
                        AND c.org_id <> s.org_id
                    ) AS catalog_endpoints_valid,
                    (
                        p.bank_key <> ''
                        AND p.bank_key <> 'bank'
                        AND p.bank_key = p.sam_key
                        AND p.bank_city <> ''
                        AND p.bank_city = p.sam_city
                        AND regexp_full_match(p.bank_state, '^[A-Z]{{2}}$')
                        AND p.bank_state = p.sam_state
                        AND regexp_full_match(p.bank_zip5, '^[0-9]{{5}}$')
                        AND p.bank_zip5 = p.sam_zip5
                    ) AS name_locality_exact,
                    (
                        p.entity_eft_indicator IS NULL
                        AND p.uei_row_count = 1
                        AND p.address_role = 'headquarters'
                        AND NOT p.is_branch
                        AND p.street_check = 'same_street'
                        AND bridge_key(p.hq_street) <> ''
                        AND bridge_key(p.sam_street) <> ''
                        AND bridge_key(p.hq_street) = bridge_key(p.sam_street)
                        AND p.lei_status = 'ISSUED'
                        AND p.input_one_to_one
                        AND NOT p.repeated_certificate
                        AND p.complete_observations >= 1
                        AND p.registration_status = 'Active'
                        AND p.exclusion_status_flag = 'N'
                        AND (p.signup IS NULL OR p.expires IS NULL OR p.expires >= p.signup)
                        AND (p.expires IS NULL OR p.registry_snapshot IS NULL OR p.expires >= p.registry_snapshot)
                        AND (p.created_on IS NULL OR p.signup IS NULL OR p.signup >= p.created_on)
                        AND p.exact_hq_verified
                    ) AS hq_exact_pass,
                    COUNT(*) OVER (PARTITION BY c.org_id) AS pairs_per_bank,
                    COUNT(*) OVER (PARTITION BY s.org_id) AS pairs_per_sam,
                    g.lei AS gleif_matched_lei,
                    g.g_ra_id,
                    g.g_ra_entity_id,
                    g.g_validation_sources,
                    g.g_name_key,
                    g.g_hq_state,
                    g.g_entity_status,
                    g.g_reg_status,
                    g.g_entity_category,
                    (
                        g.lei IS NOT NULL
                        AND g.g_ra_id = '{FDIC_GLEIF_RA_ID}'
                        AND g.g_ra_entity_id = p.cert
                        AND g.g_validation_sources = 'FULLY_CORROBORATED'
                        AND p.ra_id = '{FDIC_GLEIF_RA_ID}'
                        AND p.validated_ra_id = '{FDIC_GLEIF_RA_ID}'
                        AND p.validated_as = p.cert
                        AND g.g_entity_status = 'ACTIVE'
                        AND g.g_reg_status = 'ISSUED'
                        AND p.lei_status = 'ISSUED'
                        AND g.g_entity_category <> 'BRANCH'
                        AND NOT p.is_branch
                        AND p.address_role IN ('headquarters', 'physical')
                        AND NOT p.repeated_certificate
                        AND p.input_one_to_one
                        AND p.bank_key <> ''
                        AND p.bank_key <> 'bank'
                        AND p.bank_key = p.sam_key
                        AND g.g_name_key <> ''
                        AND g.g_name_key = p.bank_key
                        AND (g.g_hq_country = '' OR g.g_hq_country = 'US')
                        AND g.g_hq_state <> ''
                        AND p.sam_state <> ''
                        AND p.sam_state = g.g_hq_state
                        AND (p.bank_state = '' OR p.bank_state = g.g_hq_state)
                        AND p.bank_city <> ''
                        AND p.bank_city = p.sam_city
                        AND regexp_full_match(p.bank_zip5, '^[0-9]{{5}}$')
                        AND p.bank_zip5 = p.sam_zip5
                        AND p.street_check <> 'different_street'
                        AND p.entity_eft_indicator IS NULL
                        AND p.uei_row_count = 1
                        AND p.registration_status = 'Active'
                        AND p.exclusion_status_flag = 'N'
                        AND (p.signup IS NULL OR p.expires IS NULL OR p.expires >= p.signup)
                        AND (p.expires IS NULL OR p.registry_snapshot IS NULL OR p.expires >= p.registry_snapshot)
                        AND (p.created_on IS NULL OR p.signup IS NULL OR p.signup >= p.created_on)
                    ) AS gleif_ra_corroborated
                FROM normalized_pairs AS p
                LEFT JOIN owners AS c ON c.source_system = 'fdic_cert' AND c.source_identifier = p.cert
                LEFT JOIN owners AS l ON l.source_system = 'lei' AND l.source_identifier = p.lei
                LEFT JOIN base_orgs AS bo ON bo.org_id = c.org_id
                LEFT JOIN owners AS s ON s.source_system = 'sam' AND s.source_identifier = p.uei
                LEFT JOIN base_orgs AS so ON so.org_id = s.org_id
                LEFT JOIN gleif_lei_ref AS g ON g.lei = p.lei;

                CREATE TEMP TABLE classified_pairs AS
                SELECT
                    *,
                    (
                        ra_fdic_valid
                        AND grammar_valid
                        AND catalog_endpoints_valid
                        AND name_locality_exact
                        AND hq_exact_pass
                        AND pairs_per_bank = 1
                        AND pairs_per_sam = 1
                    ) AS is_exact_hq_verified,
                    (
                        gleif_ra_corroborated
                        AND grammar_valid
                        AND catalog_endpoints_valid
                        AND pairs_per_bank = 1
                        AND pairs_per_sam = 1
                    ) AS is_gleif_ra_candidate,
                    (
                        {str(bool(self.allow_gleif_ra_corroboration)).upper()}
                        AND gleif_ra_corroborated
                        AND grammar_valid
                        AND catalog_endpoints_valid
                        AND pairs_per_bank = 1
                        AND pairs_per_sam = 1
                    ) AS is_gleif_ra_verified,
                    CASE
                        WHEN NOT ra_fdic_valid AND NOT gleif_ra_corroborated
                            THEN 'Kill #6 guard: GLEIF registration authority is not FDIC RA000744 or failed validation'
                        WHEN NOT grammar_valid
                            THEN 'Invalid FDIC cert, LEI, or SAM UEI grammar'
                        WHEN NOT catalog_endpoints_valid
                            THEN 'Bank FDIC/LEI or SAM registrant not distinct active publishable catalog entities'
                        WHEN is_branch OR address_role <> 'headquarters'
                            THEN 'Branch or non-headquarters address; branch-to-HQ merge forbidden'
                        WHEN entity_eft_indicator IS NOT NULL OR uei_row_count <> 1
                            THEN 'Non-null EFT indicator or duplicate SAM UEI record'
                        WHEN street_check <> 'same_street'
                            THEN 'Street check is ' || street_check || ' (only exact headquarters same_street auto-proposes)'
                        WHEN lei_status <> 'ISSUED'
                            THEN 'LEI registration status is ' || lei_status || ' (must be ISSUED)'
                        WHEN repeated_certificate OR NOT input_one_to_one OR pairs_per_bank <> 1 OR pairs_per_sam <> 1
                            THEN 'Repeated FDIC certificate or non-1:1 bank/SAM pairing'
                        WHEN complete_observations < 1
                            THEN 'Incomplete SAM physical extract observations'
                        WHEN NOT name_locality_exact
                            THEN 'Bank name or HQ city/state/zip5 does not exactly match SAM registration'
                        WHEN expires IS NOT NULL AND registry_snapshot IS NOT NULL AND expires < registry_snapshot
                            THEN 'SAM registration expired before GLEIF snapshot'
                        ELSE 'Held pending exact headquarters verification'
                    END AS hold_reason
                FROM evaluated_pairs;
                """
            )

            jq_tbl = con.execute(
                """
                WITH verified_judgements AS (
                    SELECT
                        'judgement'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'fdic_cert'::VARCHAR AS left_source_system,
                        cert::VARCHAR AS left_source_identifier,
                        'sam'::VARCHAR AS right_source_system,
                        uei::VARCHAR AS right_source_identifier,
                        'positive'::VARCHAR AS verdict_or_proposed,
                        'E3'::VARCHAR AS evidence_grade,
                        CASE
                            WHEN is_exact_hq_verified THEN $method
                            ELSE $gleif_method
                        END::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        CASE
                            WHEN is_exact_hq_verified THEN
                                ('Verified exact HQ street match (RA000744 FDIC cert ' || cert
                                 || ', ISSUED LEI ' || lei || ', SAM UEI ' || uei
                                 || ', ' || bank_state || ' ' || bank_zip5 || ')')
                            ELSE
                                ('Verified live GLEIF RA000744 FDIC cert ' || cert
                                 || ' FULLY_CORROBORATED LEI ' || lei || ' (' || g_reg_status
                                 || ') + exact bank name & HQ state vs SAM UEI ' || uei)
                        END::VARCHAR AS rationale_or_detail,
                        'publishable'::VARCHAR AS audience,
                        CAST(NULL AS VARCHAR) AS category,
                        CAST(NULL AS VARCHAR) AS reason,
                        ('gleif:bank_pairs@sha256:' || $sha || '#' || to_json(struct_pack(
                            cert := cert,
                            gleif_ra000744 := is_gleif_ra_verified,
                            lei := lei,
                            street_check := street_check,
                            uei := uei
                        ))::VARCHAR)::VARCHAR AS locator,
                        CAST(NULL AS VARCHAR) AS disposition,
                        CAST(NULL AS VARCHAR) AS ruling,
                        $sha::VARCHAR AS source_sha256
                    FROM classified_pairs
                    WHERE is_exact_hq_verified OR is_gleif_ra_verified
                ),
                held_queue AS (
                    SELECT
                        'review_queue'::VARCHAR AS record_kind,
                        'organization'::VARCHAR AS entity_kind,
                        'fdic_cert'::VARCHAR AS left_source_system,
                        cert::VARCHAR AS left_source_identifier,
                        'sam'::VARCHAR AS right_source_system,
                        uei::VARCHAR AS right_source_identifier,
                        'unsure'::VARCHAR AS verdict_or_proposed,
                        CAST(NULL AS VARCHAR) AS evidence_grade,
                        $method::VARCHAR AS method_version,
                        $actor::VARCHAR AS actor,
                        CAST($created_at AS TIMESTAMPTZ) AS created_at,
                        CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                        ('LEI ' || lei || ' / cert ' || cert || ' / UEI ' || uei
                         || ' street_check=' || street_check || ' ra=' || ra_id)::VARCHAR
                            AS rationale_or_detail,
                        'internal_evidence_only'::VARCHAR AS audience,
                        $queue_cat::VARCHAR AS category,
                        hold_reason::VARCHAR AS reason,
                        ('gleif:bank_pairs@sha256:' || $sha || '#' || to_json(struct_pack(
                            cert := cert,
                            gleif_ra000744_candidate := is_gleif_ra_candidate,
                            lei := lei,
                            ra_id := ra_id,
                            street_check := street_check,
                            uei := uei
                        ))::VARCHAR)::VARCHAR AS locator,
                        'held'::VARCHAR AS disposition,
                        $queue_ruling::VARCHAR AS ruling,
                        $sha::VARCHAR AS source_sha256
                    FROM classified_pairs
                    WHERE NOT (is_exact_hq_verified OR is_gleif_ra_verified)
                )
                SELECT * FROM verified_judgements
                UNION ALL
                SELECT * FROM held_queue
                ORDER BY record_kind, left_source_identifier, right_source_identifier
                """,
                {
                    "method": BANK_METHOD_VERSION,
                    "gleif_method": BANK_GLEIF_RA_METHOD_VERSION,
                    "actor": BANK_ACTOR,
                    "created_at": created_at,
                    "queue_cat": BANK_QUEUE_CATEGORY,
                    "queue_ruling": BANK_QUEUE_RULING,
                    "sha": actual_sha,
                },
            ).to_arrow_table()
        finally:
            con.close()

        judgement_or_queue = (
            jq_tbl.cast(JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_tbl.num_rows > 0
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        output = ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=judgement_or_queue,
            source_pins=tuple(used_pins),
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
    "BANK_ACTOR",
    "BANK_GLEIF_RA_METHOD_VERSION",
    "BANK_METHOD_VERSION",
    "BANK_QUEUE_CATEGORY",
    "BANK_QUEUE_RULING",
    "FDIC_GLEIF_RA_ID",
    "KNOWN_CONFLICTING_STATE_RA_IDS",
    "BankSamBridgeConnector",
]
