"""Historical EIN attachment connector for crosswalk-empty public organizations (`ss-4gai`).

Attaches up to 1,358 corroborated historical EINs onto active publishable
organizations that currently carry ZERO EINs in ``linked/entity-identifiers``:

- **EIN NEVER merges (``NON_MERGE_KEY_SYSTEMS``):** Emits ZERO positive
  judgements and ZERO primary EIN anchors. Every attached EIN is strictly a
  non-primary ``id_claim`` (``source_system="ein"``, ``is_primary=False``)
  anchored onto the organization's existing primary non-EIN identifier.
- **Mandatory Effective Tax-Period Bounds:** Every attached historical EIN MUST
  carry explicit non-null ``valid_from`` and ``valid_through`` bounds
  (``valid_from <= valid_through <= ctx.as_of``) derived from the observed
  primary-source filing span (never open-ended ``NULL`` ``valid_through``).
- **Primary-Source Locator Enforcement:** Requires a verified primary-source
  ``evidence_locator`` (e.g. ``irs990:*``, ``sec:*``, ``sam:*``, ``spicy-regs:*``
  with ``@sha256:<64hex>#...``), strictly refusing bulk IRS EO BMF roster
  locators and contribution/financial-disclosure tables.
- **Zero Shared-EIN Hijacks:** Rejects any EIN already held by a distinct
  ``org_id`` in ``linked/entity-identifiers`` or claimed by multiple candidate
  organizations in the batch, routing conflicts strictly to ``review_queue``
  (``ruling="historical-ein-conflict-held"``, ``disposition="held"``).
"""

from __future__ import annotations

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
from spicyentities.nonprofit_review import _BRIDGE_MACROS

HISTORICAL_EIN_METHOD_VERSION = "historical-ein-bounded@v1"
HISTORICAL_EIN_ACTOR = "connector:historical-eins@1.0.0"
HISTORICAL_EIN_QUEUE_RULING = "historical-ein-conflict-held"

_PRIMARY_LOCATOR_REGEX = r"^(?:irs|irs990|sec|sam|spicy-regs|fac):[a-z0-9_]+@sha256:[0-9a-f]{64}#.+$"
_FORBIDDEN_ROSTER_LOCATOR_RE = r"(?i)(?:irs_exempt_organizations|irs-exempt-organizations|eo_bmf|eo[1-4]\.csv)"

_DEFAULT_VISUAL_REVIEW = RawVisualReviewRef(
    ticket_id="ss-4gai",
    review_doc_path="evaluation/visual-reviews/historical-eins.md",
    original_path="raw/historical-eins/historical_ein_reconciliation.parquet",
    original_sha256="0" * 64,
    locator_or_page="historical_ein_reconciliation.parquet#row=1",
    viewed_image_path="evaluation/visual-reviews/historical-eins-sample.png",
    sample_limits=(
        "Pending 2-INT attachment of pinned historical EIN cohort SHA-256 and rendered visual review "
        "(1,358 historical EIN reconciliation rows on crosswalk-empty public orgs against IRS 990/SEC/SAM)."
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


@dataclass
class HistoricalEinsConnector:
    """Declarative connector attaching date-bounded historical EINs onto crosswalk-empty public orgs."""

    cohort_pin: ConnectorInputPin | None = None
    name: str = "historical-eins"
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
                "Historical EIN attributes only (is_primary=False, zero positive judgements, "
                "zero EIN merges); requires crosswalk-empty active publishable org, explicit "
                "tax-period valid_from/valid_through bounds, and primary-source locators."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=lambda: _DEFAULT_VISUAL_REVIEW)
    lineage_entry_ref: str = "evaluation/lineage.md#historical-eins"
    identifier_systems: tuple[str, ...] = (
        "ein",
        "sam",
        "sec",
        "ipeds_unitid",
        "ipeds_system",
        "ror",
        "fdic_cert",
        "lei",
        "fec_committee",
    )
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def _resolve_pin(self, ctx: ConnectorContext) -> ConnectorInputPin:
        pin = self.cohort_pin or ctx.input_pins.get("historical_eins")
        if pin is None:
            raise ValueError("HistoricalEinsConnector requires 'historical_eins' ConnectorInputPin")
        return pin

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        pin = self._resolve_pin(ctx)
        actual_sha, _ = verify_input_pin(pin)

        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if orgs_path is None or ids_path is None:
            raise ValueError(
                "HistoricalEinsConnector requires base_tables['linked/organizations'] "
                "and base_tables['linked/entity-identifiers']"
            )
        labels_path = ctx.base_tables.get("linked/entity-labels")
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        con = _connect_duckdb(ctx.scratch_dir / "duckdb-tmp")
        try:
            con.execute(_BRIDGE_MACROS)
            con.execute(
                """
                CREATE OR REPLACE TEMP MACRO tax_key(s) AS
                    regexp_replace(regexp_replace(bridge_key(s), '^the ', ''), ' (inc|incorporated)$', '');
                CREATE OR REPLACE TEMP MACRO is_valid_hist_ein(e) AS
                    regexp_full_match(coalesce(e, ''), '^[0-9]{9}$')
                    AND coalesce(e, '') NOT IN (
                        '000000000', '111111111', '222222222', '333333333', '444444444',
                        '555555555', '666666666', '777777777', '888888888', '999999999',
                        '123456789', '987654321', '012345678'
                    )
                    AND NOT regexp_matches(coalesce(e, ''), '^[0-9]00000000$|^99999990[12]$');
                """
            )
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
            _register_parquet_glob_safe(con, "raw_hist", pin.path)

            cols = {row[0] for row in con.execute("DESCRIBE raw_hist").fetchall()}
            required_cols = {"ein", "valid_from", "valid_through", "evidence_locator", "reported_name"}
            missing_cols = sorted(required_cols - cols)
            if missing_cols:
                raise ValueError(f"historical_eins input missing required columns: {missing_cols}")
            has_org_id = "org_id" in cols
            has_anchor_pair = "anchor_system" in cols and "anchor_identifier" in cols
            if not (has_org_id or has_anchor_pair):
                raise ValueError(
                    "historical_eins input must provide either 'org_id' or ('anchor_system', 'anchor_identifier')"
                )

            org_id_expr = "trim(r.org_id::VARCHAR)" if has_org_id else "NULL::VARCHAR"
            anc_sys_expr = "trim(r.anchor_system::VARCHAR)" if has_anchor_pair else "NULL::VARCHAR"
            anc_id_expr = "trim(r.anchor_identifier::VARCHAR)" if has_anchor_pair else "NULL::VARCHAR"
            state_expr = "upper(trim(coalesce(r.reported_state::VARCHAR, '')))" if "reported_state" in cols else "''"
            grade_expr = (
                "CASE WHEN trim(coalesce(r.evidence_grade::VARCHAR, '')) IN ('E1','E2','E3','E4','E5') "
                "THEN trim(r.evidence_grade::VARCHAR) ELSE 'E3' END"
                if "evidence_grade" in cols
                else "'E3'"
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
                  AND valid_through IS NULL
                  AND source_system <> 'ein'
                QUALIFY COUNT(*) OVER (PARTITION BY org_id) = 1;

                CREATE TEMP TABLE orgs_with_existing_ein AS
                SELECT DISTINCT org_id
                FROM base_ids
                WHERE entity_kind = 'organization' AND source_system = 'ein';

                CREATE TEMP TABLE ein_owners AS
                SELECT source_identifier AS ein, list(DISTINCT org_id) AS owner_orgs
                FROM base_ids
                WHERE entity_kind = 'organization' AND source_system = 'ein'
                GROUP BY source_identifier;

                CREATE TEMP TABLE org_name_keys AS
                SELECT o.org_id, tax_key(o.canonical_name) AS name_key
                FROM base_orgs AS o
                WHERE o.status = 'active' AND o.audience = 'publishable'
                  AND tax_key(o.canonical_name) <> ''
                UNION
                SELECT l.entity_id AS org_id, tax_key(l.label) AS name_key
                FROM base_labels AS l
                JOIN base_orgs AS o ON o.org_id = l.entity_id
                WHERE l.entity_kind = 'organization'
                  AND o.status = 'active' AND o.audience = 'publishable'
                  AND tax_key(l.label) <> '';

                CREATE TEMP TABLE resolved_candidates AS
                SELECT
                    coalesce(nullif({org_id_expr}, ''), by_anchor.org_id) AS target_org_id,
                    coalesce(pa.anchor_system, {anc_sys_expr}) AS resolved_anchor_system,
                    coalesce(pa.anchor_identifier, {anc_id_expr}) AS resolved_anchor_identifier,
                    trim(coalesce(r.ein::VARCHAR, '')) AS ein,
                    try_cast(r.valid_from AS DATE) AS valid_from,
                    try_cast(r.valid_through AS DATE) AS valid_through,
                    trim(coalesce(r.reported_name::VARCHAR, '')) AS reported_name,
                    {state_expr} AS reported_state,
                    trim(coalesce(r.evidence_locator::VARCHAR, '')) AS evidence_locator,
                    {grade_expr} AS evidence_grade
                FROM raw_hist AS r
                LEFT JOIN base_ids AS by_anchor
                  ON by_anchor.entity_kind = 'organization'
                 AND by_anchor.source_system = {anc_sys_expr}
                 AND by_anchor.source_identifier = {anc_id_expr}
                 AND by_anchor.source_system <> 'ein'
                 AND by_anchor.valid_through IS NULL
                LEFT JOIN primary_anchors AS pa
                  ON pa.org_id = coalesce(nullif({org_id_expr}, ''), by_anchor.org_id);

                CREATE TEMP TABLE batch_ein_counts AS
                SELECT ein, COUNT(DISTINCT target_org_id) AS distinct_target_orgs
                FROM resolved_candidates
                WHERE target_org_id IS NOT NULL AND is_valid_hist_ein(ein)
                GROUP BY ein;

                CREATE TEMP TABLE screened AS
                SELECT
                    c.*,
                    o.status AS org_status,
                    o.audience AS org_audience,
                    upper(trim(coalesce(o.state, ''))) AS org_state,
                    (existing_e.org_id IS NOT NULL) AS org_already_has_ein,
                    (eo.ein IS NOT NULL) AS ein_held_by_other_org,
                    coalesce(bec.distinct_target_orgs, 0) AS batch_target_org_count,
                    EXISTS (
                        SELECT 1 FROM org_name_keys AS nk
                        WHERE nk.org_id = c.target_org_id
                          AND nk.name_key = tax_key(c.reported_name)
                    ) AS name_corroborated,
                    (
                        c.reported_state = ''
                        OR upper(trim(coalesce(o.state, ''))) = ''
                        OR c.reported_state = upper(trim(coalesce(o.state, '')))
                    ) AS state_compatible,
                    (
                        regexp_full_match(c.evidence_locator, '{_PRIMARY_LOCATOR_REGEX}')
                        AND NOT regexp_matches(c.evidence_locator, '{_FORBIDDEN_ROSTER_LOCATOR_RE}')
                    ) AS locator_valid
                FROM resolved_candidates AS c
                LEFT JOIN base_orgs AS o ON o.org_id = c.target_org_id
                LEFT JOIN orgs_with_existing_ein AS existing_e ON existing_e.org_id = c.target_org_id
                LEFT JOIN ein_owners AS eo
                  ON eo.ein = c.ein AND NOT list_contains(eo.owner_orgs, c.target_org_id)
                LEFT JOIN batch_ein_counts AS bec ON bec.ein = c.ein;
                """
            )
            con.execute(
                """
                CREATE TEMP TABLE classified AS
                SELECT
                    *,
                    CASE
                        WHEN NOT is_valid_hist_ein(ein) THEN 'invalid_or_placeholder_ein'
                        WHEN valid_from IS NULL OR valid_through IS NULL
                             OR valid_from > valid_through OR valid_through > $as_of
                            THEN 'missing_or_invalid_tax_period'
                        WHEN NOT locator_valid THEN 'invalid_or_non_primary_locator'
                        WHEN target_org_id IS NULL OR resolved_anchor_system IS NULL
                             OR resolved_anchor_identifier IS NULL OR resolved_anchor_system = 'ein'
                            THEN 'unresolved_non_ein_anchor'
                        WHEN org_status IS DISTINCT FROM 'active' OR org_audience IS DISTINCT FROM 'publishable'
                            THEN 'inactive_or_non_publishable_org'
                        WHEN org_already_has_ein THEN 'org_not_crosswalk_empty'
                        WHEN ein_held_by_other_org THEN 'shared_ein_hijack_blocked'
                        WHEN batch_target_org_count > 1 THEN 'batch_shared_ein_conflict'
                        WHEN NOT name_corroborated THEN 'uncorroborated_name_mismatch'
                        WHEN NOT state_compatible THEN 'state_mismatch'
                        ELSE 'attach_historical_ein'
                    END AS outcome
                FROM screened
                """,
                {"as_of": ctx.as_of},
            )

            id_claim_tbl = con.execute(
                """
                WITH dedup AS (
                    SELECT
                        resolved_anchor_system AS anchor_system,
                        resolved_anchor_identifier AS anchor_identifier,
                        ein,
                        MIN(valid_from) AS valid_from,
                        MAX(valid_through) AS valid_through,
                        MIN(evidence_grade) AS evidence_grade,
                        arg_min(evidence_locator, valid_from) AS evidence_locator
                    FROM classified
                    WHERE outcome = 'attach_historical_ein'
                    GROUP BY resolved_anchor_system, resolved_anchor_identifier, ein
                )
                SELECT
                    'organization'::VARCHAR AS entity_kind,
                    anchor_system::VARCHAR AS anchor_system,
                    anchor_identifier::VARCHAR AS anchor_identifier,
                    'ein'::VARCHAR AS source_system,
                    ein::VARCHAR AS source_identifier,
                    FALSE::BOOLEAN AS is_primary,
                    CAST(valid_from AS DATE) AS valid_from,
                    CAST(valid_through AS DATE) AS valid_through,
                    'publishable'::VARCHAR AS audience,
                    evidence_grade::VARCHAR AS evidence_grade,
                    $method::VARCHAR AS method_version,
                    $sha::VARCHAR AS source_sha256,
                    evidence_locator::VARCHAR AS evidence_locator
                FROM dedup
                ORDER BY anchor_system, anchor_identifier, ein
                """,
                {"method": HISTORICAL_EIN_METHOD_VERSION, "sha": actual_sha},
            ).to_arrow_table()

            # Zero positive judgements EVER emitted! All rejected/conflicting rows go strictly to review_queue.
            queue_tbl = con.execute(
                """
                SELECT
                    'review_queue'::VARCHAR AS record_kind,
                    'organization'::VARCHAR AS entity_kind,
                    coalesce(nullif(resolved_anchor_system, ''), 'ein')::VARCHAR AS left_source_system,
                    coalesce(nullif(resolved_anchor_identifier, ''), nullif(ein, ''), 'unknown')::VARCHAR
                        AS left_source_identifier,
                    CASE WHEN resolved_anchor_system IS NOT NULL AND resolved_anchor_system <> 'ein' AND ein <> ''
                         THEN 'ein' ELSE NULL END::VARCHAR AS right_source_system,
                    CASE WHEN resolved_anchor_system IS NOT NULL AND resolved_anchor_system <> 'ein' AND ein <> ''
                         THEN ein ELSE NULL END::VARCHAR AS right_source_identifier,
                    'hold'::VARCHAR AS verdict_or_proposed,
                    CAST(NULL AS VARCHAR) AS evidence_grade,
                    $method::VARCHAR AS method_version,
                    $actor::VARCHAR AS actor,
                    CAST($created_at AS TIMESTAMPTZ) AS created_at,
                    CAST(NULL AS TIMESTAMPTZ) AS retracted_at,
                    ('Historical EIN candidate ein=' || ein || ' outcome=' || outcome
                     || ' reported_name=' || reported_name)::VARCHAR AS rationale_or_detail,
                    'internal_evidence_only'::VARCHAR AS audience,
                    'historical-ein-conflict'::VARCHAR AS category,
                    ('Rejected historical EIN attachment: ' || outcome || '; EIN never merges')::VARCHAR AS reason,
                    CASE
                        WHEN trim(evidence_locator) <> '' THEN evidence_locator
                        ELSE ('spicy-regs:historical_eins@sha256:' || $sha || '#ein=' || ein)
                    END::VARCHAR AS locator,
                    'held'::VARCHAR AS disposition,
                    $ruling::VARCHAR AS ruling,
                    $sha::VARCHAR AS source_sha256
                FROM classified
                WHERE outcome <> 'attach_historical_ein'
                ORDER BY left_source_identifier, ein, locator
                """,
                {
                    "method": HISTORICAL_EIN_METHOD_VERSION,
                    "actor": HISTORICAL_EIN_ACTOR,
                    "created_at": created_at,
                    "ruling": HISTORICAL_EIN_QUEUE_RULING,
                    "sha": actual_sha,
                },
            ).to_arrow_table()
        finally:
            con.close()

        id_claim = (
            id_claim_tbl.cast(ID_CLAIM_SCHEMA)
            if id_claim_tbl.num_rows > 0
            else ID_CLAIM_SCHEMA.empty_table()
        )
        judgement_or_queue = (
            queue_tbl.cast(JUDGEMENT_OR_QUEUE_SCHEMA)
            if queue_tbl.num_rows > 0
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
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
    "HISTORICAL_EIN_ACTOR",
    "HISTORICAL_EIN_METHOD_VERSION",
    "HISTORICAL_EIN_QUEUE_RULING",
    "HistoricalEinsConnector",
]
