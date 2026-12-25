"""Wave C connector for IRS Form 990 Schedule I & Form 990-PF Org-to-Org Grants.

Consumes live DDK ``spicygov:irs990-grants`` (5.38M rows) plus optional
``irs990_filings`` (for authoritative ``tax_year`` & grantor names) and staged
``irs990_pf_grants`` (Form 990-PF domestic organization grant rows).

Hard statutory, privacy, scale, and identity invariants:
1. **STRICT ORG-TO-ORG ONLY:** Requires a valid non-placeholder 9-digit grantor
   ``ein`` AND valid non-placeholder 9-digit ``recipient_ein``. Drops 100% of
   individual/personal grants and quarantines self-grants into ``review_queue``.
2. **ZERO PERSONAL RECIPIENT COLUMNS:** Refuses any input containing personal
   recipient columns or ``52 U.S.C. 30111(a)(4)`` / ``5 U.S.C. 13107`` tables
   with ``StatutoryWallViolationError``.
3. **NEVER MERGE OR ANCHOR ON BARE EIN ALONE (P0-2/P0-3):**
   - Corroborates against base spine orgs strictly within ``ALLOWED_GRANT_SPINE_SYSTEMS``
     on unique ``(ein, exact_name)``.
   - Keys Tier-2 fallback ``irs990_grant_org`` deterministically on
     ``irs990-org:<sha16(ein|norm_name)>`` (NEVER bare ``ein``!), and emits a
     non-primary ``ein`` ``id_claim`` ONLY when no base org or other grant org in
     the batch claims that EIN.
4. **VECTORIZED DUCKDB AGGREGATION (P0-6 / P1-8):** Pushes multi-million-row
   filing joins, EIN validation, and ``GROUP BY (grantor_ein, recipient_ein, tax_year)``
   with deterministic ``arg_min(..., struct_pack(ord, fid))`` straight into DuckDB!
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    verify_input_pin,
)
from spicyentities.connectors._wavec_common import (
    assert_local_file_pin,
    assert_no_forbidden_columns,
    assert_org_only_output,
    assert_statutory_walls_on_pin,
    build_validated_output,
    clamp_date_range,
    clean_text,
    compact_json,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    open_duckdb,
    parse_date,
    probe_base_orgs,
    register_parquet_literal,
    stable_sha16,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

IRS990_GRANTS_METHOD_VERSION = "irs990-grants-connector@1.0"
IRS990_GRANTS_ACTOR = "connector:irs990-grants"
IRS990_GRANTS_ASSERTER_SCH_I = "irs990:schedule-i-grants"
IRS990_GRANTS_ASSERTER_PF = "irs990:pf-grants"
IRS990_GRANTS_RULING_SELF_GRANT = "irs990-self-grant-held"

ALLOWED_GRANT_SPINE_SYSTEMS: frozenset[str] = frozenset({
    "sam",
    "sec",
    "ipeds_unitid",
    "ror",
})
ALLOWED_IRS990_GRANTS_PINS: frozenset[str] = frozenset({
    "irs990_grants",
    "irs990_pf_grants",
    "irs990_filings",
})
ALLOWED_IRS990_GRANTS_PREFIXES: tuple[str, ...] = (
    "irs990_grants:",
    "irs990_pf_grants:",
    "irs990_filings:",
)
_FORBIDDEN_PERSONAL_GRANT_COLS: frozenset[str] = frozenset({
    "recipient_person_name",
    "person_name",
    "individual_recipient",
    "recipient_first_name",
    "recipient_last_name",
    "recipient_address",
    "recipient_street_address",
})
_PLACEHOLDER_EINS_SQL = (
    "('000000000','111111111','222222222','333333333','444444444',"
    "'555555555','666666666','777777777','888888888','999999999','123456789','987654321')"
)
_PERSON_XML_FIELDS_SQL = "('recipientpersonnm','personnm','individualnm','personfullname')"


def _collect_family_pins(
    input_pins: dict[str, ConnectorInputPin], exact_key: str, prefix: str
) -> list[ConnectorInputPin]:
    out: list[ConnectorInputPin] = []
    if exact_key in input_pins:
        out.append(input_pins[exact_key])
    for key in sorted(input_pins):
        if key.startswith(prefix):
            out.append(input_pins[key])
    return out


@dataclass(frozen=True, slots=True)
class Irs990GrantsConnector:
    """Declarative Wave C connector for IRS Form 990 Schedule I & 990-PF org-to-org grants."""

    name: str = "irs990_grants"
    version: str = "wavec.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Strictly org-to-org IRS Form 990 Schedule I & 990-PF grants requiring valid 9-digit "
                "grantor and recipient EINs; drops 100% of individual recipients; never anchors or merges "
                "orgs on bare EIN alone (Tier-2 keyed on sha16(ein|norm_name), ein strictly non-primary)."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-irs990-grants",
            review_doc_path="evaluation/visual-reviews/wavec-irs990-grants.md",
            original_path="raw/irs-form990/2023_TEOS_XML_01A.zip",
            original_sha256="7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452",
            locator_or_page="2023_TEOS_XML_01A/202300109349300315_public.xml#IRS990ScheduleI;202300109349100005_public.xml#IRS990PF",
            viewed_image_path="artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-irs990-grants-sample.png",
            sample_limits="Bounded visual sample of 5 XML filings (2 Form 990 Schedule I + 3 Form 990-PF) inside retained 2023_TEOS_XML_01A.zip (21,513 filings, 123.1 MB); added Form 990-PF 'SEE STATEMENT'/'SEE SCHEDULE ATTACHED' placeholders to exclusion set.",
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-irs990-grants"
    identifier_systems: tuple[str, ...] = (
        "irs990_grant_org",
        "ein",
        "sam",
        "sec",
        "ipeds_unitid",
        "ror",
    )
    relationship_types: tuple[str, ...] = ("granted_to",)
    asserters: tuple[str, ...] = (
        IRS990_GRANTS_ASSERTER_SCH_I,
        IRS990_GRANTS_ASSERTER_PF,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "Irs990GrantsConnector requires at least one pinned input "
                "('irs990_grants' or 'irs990_pf_grants')"
            )

        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_IRS990_GRANTS_PINS,
                allowed_pin_prefixes=ALLOWED_IRS990_GRANTS_PREFIXES,
                extra_forbidden_patterns=("*officer*", "*compensation*", "*person*"),
            )

        pins_map = dict(ctx.input_pins)
        sch_i_pins = _collect_family_pins(pins_map, "irs990_grants", "irs990_grants:")
        pf_pins = _collect_family_pins(pins_map, "irs990_pf_grants", "irs990_pf_grants:")
        filing_pins = _collect_family_pins(pins_map, "irs990_filings", "irs990_filings:")
        if not sch_i_pins and not pf_pins:
            raise ValueError(
                "Irs990GrantsConnector requires 'irs990_grants' and/or 'irs990_pf_grants' pin"
            )

        used_pins: list[ConnectorInputPin] = []
        for pin in (*sch_i_pins, *pf_pins, *filing_pins):
            assert_local_file_pin(pin, connector_name=self.name)
            verify_input_pin(pin)
            used_pins.append(pin)

        by_ein, by_name_state, _ = probe_base_orgs(
            ctx.base_tables,
            allowed_systems=ALLOWED_GRANT_SPINE_SYSTEMS,
            include_ein=True,
            scratch_dir=ctx.scratch_dir,
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_anchor: dict[str, dict[str, Any]] = {}
        tier2_anchors_by_ein: dict[str, set[str]] = {}
        pending_ein_claims: dict[str, tuple[str, str, str]] = {}  # anchor_id -> (ein, sha, loc)
        rel_agg: dict[tuple[str, str, str, str, str, date], dict[str, Any]] = {}
        jq_rows: list[dict[str, Any]] = []
        seen_self_grants: set[tuple[str, int]] = set()

        def _anchor_org(
            *,
            ein: str,
            raw_name: str,
            source_sha256: str,
            evidence_locator: str,
            role_or_kind: str,
        ) -> tuple[str, str]:
            matched = match_corroborated_org(
                raw_name,
                allowed_systems=ALLOWED_GRANT_SPINE_SYSTEMS,
                ein=ein,
                by_ein=by_ein,
                by_name_state=by_name_state,
            )
            if matched is not None and matched[2] == "ein+exact_name":
                return matched[0], matched[1]

            display_name = clean_text(raw_name) or f"Tax-Exempt Organization (EIN {ein})"
            norm_name = normalize_name(display_name) or f"ein {ein}"
            # P0-2: Anchor strictly on sha16(ein|norm_name), NEVER bare EIN!
            anchor_id = f"irs990-org:{stable_sha16(ein, norm_name)}"
            if anchor_id not in entity_obs_by_anchor:
                entity_obs_by_anchor[anchor_id] = {
                    "obs_key": anchor_id,
                    "entity_kind": "organization",
                    "anchor_system": "irs990_grant_org",
                    "anchor_identifier": anchor_id,
                    "canonical_name": display_name,
                    "normalized_name": norm_name,
                    "role_or_kind": role_or_kind,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": source_sha256,
                    "evidence_locator": evidence_locator,
                }
            tier2_anchors_by_ein.setdefault(ein, set()).add(anchor_id)
            if anchor_id not in pending_ein_claims:
                pending_ein_claims[anchor_id] = (ein, source_sha256, evidence_locator)
            return "irs990_grant_org", anchor_id

        con = open_duckdb(ctx.scratch_dir)
        try:
            # Build unified DuckDB filings lookup table (ZERO Python dict of 2.38M filings!)
            if filing_pins:
                filing_unions: list[str] = []
                for idx, fpin in enumerate(filing_pins):
                    vname = f"irs990_filings_{idx}"
                    fcols = register_parquet_literal(con, vname, Path(fpin.path))
                    assert_no_forbidden_columns(
                        fcols,
                        connector_name=self.name,
                        view_name=vname,
                        extra_forbidden_cols=_FORBIDDEN_PERSONAL_GRANT_COLS,
                    )
                    nm_e = "TRIM(CAST(organization_name AS VARCHAR))" if "organization_name" in fcols else "''"
                    ty_e = "TRIM(CAST(tax_year AS VARCHAR))" if "tax_year" in fcols else "''"
                    beg_e = "TRIM(CAST(tax_period_begin AS VARCHAR))" if "tax_period_begin" in fcols else "''"
                    end_e = "TRIM(CAST(tax_period_end AS VARCHAR))" if "tax_period_end" in fcols else "''"
                    filing_unions.append(
                        f"SELECT TRIM(CAST(filing_id AS VARCHAR)) AS filing_id, "
                        f"{nm_e} AS organization_name, {ty_e} AS tax_year, "
                        f"{beg_e} AS tax_period_begin, {end_e} AS tax_period_end "
                        f"FROM {vname} WHERE NULLIF(TRIM(CAST(filing_id AS VARCHAR)), '') IS NOT NULL"
                    )
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP VIEW all_irs990_filings AS
                    SELECT filing_id,
                           MAX(organization_name) AS organization_name,
                           MAX(tax_year) AS tax_year,
                           MIN(NULLIF(tax_period_begin, '')) AS tax_period_begin,
                           MAX(NULLIF(tax_period_end, '')) AS tax_period_end
                    FROM ({' UNION ALL '.join(filing_unions)})
                    GROUP BY filing_id
                    """
                )
            else:
                con.execute(
                    "CREATE OR REPLACE TEMP VIEW all_irs990_filings AS "
                    "SELECT CAST(NULL AS VARCHAR) AS filing_id, CAST(NULL AS VARCHAR) AS organization_name, "
                    "CAST(NULL AS VARCHAR) AS tax_year, CAST(NULL AS VARCHAR) AS tax_period_begin, "
                    "CAST(NULL AS VARCHAR) AS tax_period_end WHERE FALSE"
                )

            # Aggregate each pin cleanly in DuckDB SQL (P0-6 + P1-8 deterministic ARG_MIN!)
            for asserter, table_name, pin_list, is_pf in (
                (IRS990_GRANTS_ASSERTER_SCH_I, "irs990_grants", sch_i_pins, False),
                (IRS990_GRANTS_ASSERTER_PF, "irs990_pf_grants", pf_pins, True),
            ):
                for p_idx, pin in enumerate(pin_list):
                    vname = f"{table_name}_{p_idx}"
                    cols = register_parquet_literal(con, vname, Path(pin.path))
                    assert_no_forbidden_columns(
                        cols,
                        connector_name=self.name,
                        view_name=vname,
                        extra_forbidden_cols=_FORBIDDEN_PERSONAL_GRANT_COLS,
                    )
                    if "recipient_ein" not in cols:
                        continue

                    rec_name_e = "TRIM(COALESCE(CAST(g.recipient_name AS VARCHAR), ''))" if "recipient_name" in cols else "''"
                    rec_field_e = "LOWER(TRIM(COALESCE(CAST(g.recipient_name_field AS VARCHAR), '')))" if "recipient_name_field" in cols else "''"
                    gname_e = "TRIM(COALESCE(CAST(g.grantor_name AS VARCHAR), ''))" if "grantor_name" in cols else "''"
                    rty_e = "TRIM(COALESCE(CAST(g.tax_year AS VARCHAR), ''))" if "tax_year" in cols else "''"
                    sy_e = "TRY_CAST(g.submission_year AS INTEGER)" if "submission_year" in cols else "NULL"
                    ord_e = "COALESCE(TRY_CAST(g.entry_ordinal AS BIGINT), 0)" if "entry_ordinal" in cols else "0"
                    if is_pf and "paid_usd" in cols:
                        cash_e = "COALESCE(TRY_CAST(g.paid_usd AS BIGINT), 0)"
                        cstat_e = "LOWER(TRIM(COALESCE(CAST(g.paid_status AS VARCHAR), '')))" if "paid_status" in cols else "'exact'"
                    else:
                        cash_e = "COALESCE(TRY_CAST(g.cash_usd AS BIGINT), 0)" if "cash_usd" in cols else "0"
                        cstat_e = "LOWER(TRIM(COALESCE(CAST(g.cash_status AS VARCHAR), '')))" if "cash_status" in cols else "'exact'"
                    ncash_e = "COALESCE(TRY_CAST(g.noncash_usd AS BIGINT), 0)" if "noncash_usd" in cols else "0"
                    ncstat_e = "LOWER(TRIM(COALESCE(CAST(g.noncash_status AS VARCHAR), '')))" if "noncash_status" in cols else "'absent'"

                    con.execute(
                        f"""
                        CREATE OR REPLACE TEMP VIEW cleaned_grants AS
                        SELECT
                            TRIM(CAST(g.filing_id AS VARCHAR)) AS filing_id,
                            regexp_replace(TRIM(CAST(g.ein AS VARCHAR)), '[-\\s]', '', 'g') AS grantor_ein,
                            regexp_replace(TRIM(CAST(g.recipient_ein AS VARCHAR)), '[-\\s]', '', 'g') AS recipient_ein,
                            COALESCE(NULLIF({gname_e}, ''), NULLIF(f.organization_name, ''), '') AS grantor_name,
                            {rec_name_e} AS recipient_name,
                            COALESCE(
                                CASE WHEN regexp_full_match({rty_e}, '^[0-9]{{4}}$') AND TRY_CAST({rty_e} AS INTEGER) BETWEEN 1980 AND 2100 THEN TRY_CAST({rty_e} AS INTEGER) END,
                                CASE WHEN regexp_full_match(COALESCE(f.tax_year, ''), '^[0-9]{{4}}$') AND TRY_CAST(f.tax_year AS INTEGER) BETWEEN 1980 AND 2100 THEN TRY_CAST(f.tax_year AS INTEGER) END,
                                CASE WHEN {sy_e} BETWEEN 1980 AND 2100 THEN {sy_e} END,
                                {ctx.as_of.year}
                            ) AS tax_year,
                            f.tax_period_begin,
                            f.tax_period_end,
                            {ord_e} AS entry_ordinal,
                            CASE WHEN {cstat_e} IN ('exact', '') AND {cash_e} > 0 THEN {cash_e} ELSE 0 END AS cash_usd,
                            CASE WHEN {ncstat_e} = 'exact' AND {ncash_e} > 0 THEN {ncash_e} ELSE 0 END AS noncash_usd
                        FROM {vname} AS g
                        LEFT JOIN all_irs990_filings AS f
                          ON f.filing_id = TRIM(CAST(g.filing_id AS VARCHAR))
                        WHERE NULLIF(TRIM(CAST(g.filing_id AS VARCHAR)), '') IS NOT NULL
                          AND regexp_full_match(regexp_replace(TRIM(COALESCE(CAST(g.ein AS VARCHAR), '')), '[-\\s]', '', 'g'), '^[0-9]{{9}}$')
                          AND regexp_full_match(regexp_replace(TRIM(COALESCE(CAST(g.recipient_ein AS VARCHAR), '')), '[-\\s]', '', 'g'), '^[0-9]{{9}}$')
                          AND regexp_replace(TRIM(CAST(g.ein AS VARCHAR)), '[-\\s]', '', 'g') NOT IN {_PLACEHOLDER_EINS_SQL}
                          AND regexp_replace(TRIM(CAST(g.recipient_ein AS VARCHAR)), '[-\\s]', '', 'g') NOT IN {_PLACEHOLDER_EINS_SQL}
                          AND {rec_field_e} NOT IN {_PERSON_XML_FIELDS_SQL}
                        """
                    )

                    # Self-grants -> review_queue (small aggregated distinct query)
                    for gein, ty, fid in con.execute(
                        """
                        SELECT grantor_ein, tax_year, MIN(filing_id) AS primary_fid
                        FROM cleaned_grants
                        WHERE grantor_ein = recipient_ein
                        GROUP BY grantor_ein, tax_year
                        ORDER BY grantor_ein ASC, tax_year ASC
                        """
                    ).fetchall():
                        skey = (str(gein), int(ty))
                        if skey not in seen_self_grants:
                            seen_self_grants.add(skey)
                            handle = mention_identifier("irs990-self-grant", f"{gein}:{ty}")
                            loc = (
                                f"spicy-regs:{table_name}@sha256:{pin.sha256}"
                                f"#{compact_json({'ein': str(gein), 'filing_id': str(fid), 'tax_year': int(ty)})}"
                            )
                            jq_rows.append({
                                "record_kind": "review_queue",
                                "entity_kind": "organization",
                                "left_source_system": "org_mention",
                                "left_source_identifier": handle,
                                "right_source_system": None,
                                "right_source_identifier": None,
                                "verdict_or_proposed": "negative",
                                "evidence_grade": None,
                                "method_version": IRS990_GRANTS_METHOD_VERSION,
                                "actor": IRS990_GRANTS_ACTOR,
                                "created_at": now_utc,
                                "retracted_at": None,
                                "rationale_or_detail": f"Self-grant ein={gein} tax_year={ty} filing_id={fid}",
                                "audience": "internal_evidence_only",
                                "category": "irs990-self-grant",
                                "reason": "IRS 990 grant recipient_ein equals filer ein; held out of granted_to",
                                "locator": loc,
                                "disposition": "held",
                                "ruling": IRS990_GRANTS_RULING_SELF_GRANT,
                                "source_sha256": pin.sha256,
                            })

                    # Aggregated org-to-org grants with deterministic ARG_MIN(struct_pack) (P0-6 + P1-8)
                    # Group by (grantor_ein, grantor_name_key, recipient_ein, recipient_name_key, tax_year)
                    # so two distinct orgs sharing an EIN stay separate and NEVER merge on bare EIN!
                    agg_rows = con.execute(
                        """
                        SELECT
                            grantor_ein,
                            recipient_ein,
                            tax_year,
                            arg_min(grantor_name, struct_pack(empty := CASE WHEN grantor_name = '' THEN 1 ELSE 0 END, ord := entry_ordinal, fid := filing_id)) AS rep_grantor_name,
                            arg_min(recipient_name, struct_pack(empty := CASE WHEN recipient_name = '' THEN 1 ELSE 0 END, ord := entry_ordinal, fid := filing_id)) AS rep_recipient_name,
                            SUM(cash_usd) AS total_cash_usd,
                            SUM(noncash_usd) AS total_noncash_usd,
                            COUNT(*) AS grant_count,
                            arg_min(filing_id, struct_pack(ord := entry_ordinal, fid := filing_id)) AS primary_filing_id,
                            MIN(tax_period_begin) AS min_beg,
                            MAX(tax_period_end) AS max_end
                        FROM cleaned_grants
                        WHERE grantor_ein <> recipient_ein
                        GROUP BY grantor_ein, LOWER(grantor_name), recipient_ein, LOWER(recipient_name), tax_year
                        ORDER BY grantor_ein ASC, recipient_ein ASC, tax_year ASC
                        """
                    ).fetchall()

                    for (
                        grantor_ein,
                        recipient_ein,
                        tax_year,
                        grantor_name_raw,
                        rec_name_raw,
                        total_cash_usd,
                        total_noncash_usd,
                        grant_count,
                        primary_fid,
                        min_beg_raw,
                        max_end_raw,
                    ) in agg_rows:
                        rec_name = clean_text(rec_name_raw)
                        if rec_name and is_natural_person_or_placeholder_org(rec_name):
                            continue
                        grantor_name = clean_text(grantor_name_raw)
                        if grantor_name and is_natural_person_or_placeholder_org(grantor_name):
                            continue
                        ty = int(tax_year)
                        v_from = parse_date(min_beg_raw) or date(ty, 1, 1)
                        v_through = parse_date(max_end_raw) or date(ty, 12, 31)
                        v_from, v_through = clamp_date_range(v_from, v_through)

                        ev_tmp = (
                            f"spicy-regs:{table_name}@sha256:{pin.sha256}"
                            f"#{compact_json({'filing_id': str(primary_fid), 'grantor_ein': str(grantor_ein), 'recipient_ein': str(recipient_ein), 'tax_year': ty})}"
                        )
                        subj_sys, subj_id = _anchor_org(
                            ein=str(grantor_ein),
                            raw_name=grantor_name,
                            source_sha256=pin.sha256,
                            evidence_locator=ev_tmp,
                            role_or_kind="irs990_grantor",
                        )
                        obj_sys, obj_id = _anchor_org(
                            ein=str(recipient_ein),
                            raw_name=rec_name,
                            source_sha256=pin.sha256,
                            evidence_locator=ev_tmp,
                            role_or_kind="irs990_grant_recipient",
                        )
                        # P1-7: explicit self-loop guard
                        if (subj_sys, subj_id) == (obj_sys, obj_id):
                            continue

                        # P1-3: exact entity_relationships PK deduplication across pins!
                        pk = (subj_sys, subj_id, obj_sys, obj_id, asserter, v_from)
                        cur = rel_agg.get(pk)
                        if cur is None:
                            rel_agg[pk] = {
                                "table_name": table_name,
                                "grantor_ein": str(grantor_ein),
                                "recipient_ein": str(recipient_ein),
                                "tax_year": ty,
                                "total_cash_usd": int(total_cash_usd),
                                "total_noncash_usd": int(total_noncash_usd),
                                "grant_count": int(grant_count),
                                "primary_filing_id": str(primary_fid),
                                "valid_through": v_through,
                                "sha256": pin.sha256,
                            }
                        else:
                            cur["total_cash_usd"] += int(total_cash_usd)
                            cur["total_noncash_usd"] += int(total_noncash_usd)
                            cur["grant_count"] += int(grant_count)
                            if str(primary_fid) < cur["primary_filing_id"]:
                                cur["primary_filing_id"] = str(primary_fid)
                                cur["sha256"] = pin.sha256
                            if v_through > cur["valid_through"]:
                                cur["valid_through"] = v_through
        finally:
            con.close()

        # P0-2: Emit non-primary EIN id_claim ONLY when neither base nor another Tier-2 org claims that EIN!
        id_claim_rows: list[dict[str, Any]] = []
        for anchor_id, (ein, sha, ev_loc) in sorted(pending_ein_claims.items()):
            if ein in by_ein:
                continue  # Base already claims this EIN; never create cross-entity EIN claim conflict!
            if len(tier2_anchors_by_ein.get(ein, ())) > 1:
                continue  # Multiple distinct orgs share this EIN; never link them via EIN!
            id_claim_rows.append({
                "entity_kind": "organization",
                "anchor_system": "irs990_grant_org",
                "anchor_identifier": anchor_id,
                "source_system": "ein",
                "source_identifier": ein,
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E1",
                "method_version": IRS990_GRANTS_METHOD_VERSION,
                "source_sha256": sha,
                "evidence_locator": ev_loc,
            })

        rel_rows: list[dict[str, Any]] = []
        for (subj_sys, subj_id, obj_sys, obj_id, asserter, v_from), rec in sorted(rel_agg.items()):
            ev_locator = (
                f"spicy-regs:{rec['table_name']}@sha256:{rec['sha256']}"
                f"#{compact_json({'filing_id': rec['primary_filing_id'], 'grant_count': rec['grant_count'], 'grantor_ein': rec['grantor_ein'], 'recipient_ein': rec['recipient_ein'], 'tax_year': rec['tax_year'], 'total_cash_usd': rec['total_cash_usd']})}"
            )
            role_parts = [
                f"tax_year={rec['tax_year']}",
                f"total_cash_usd={rec['total_cash_usd']}",
                f"grant_count={rec['grant_count']}",
                f"filing_id={rec['primary_filing_id']}",
            ]
            if rec["total_noncash_usd"] > 0:
                role_parts.append(f"total_noncash_usd={rec['total_noncash_usd']}")
            rel_rows.append({
                "relationship_type": "granted_to",
                "subject_kind": "organization",
                "subject_system": subj_sys,
                "subject_identifier": subj_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": obj_sys,
                "object_identifier": obj_id,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["valid_through"],
                "validity_basis": "tax_year",
                "first_observed_on": v_from,
                "last_observed_on": rec["valid_through"],
                "observation_count": rec["grant_count"],
                "role_detail": ";".join(role_parts),
                "asserted_by": asserter,
                "method_version": IRS990_GRANTS_METHOD_VERSION,
                "evidence_locator": ev_locator,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        entity_obs_rows = [entity_obs_by_anchor[k] for k in sorted(entity_obs_by_anchor)]
        out = build_validated_output(
            connector_name=self.name,
            entity_obs_rows=entity_obs_rows,
            id_claim_rows=id_claim_rows,
            rel_claim_rows=rel_rows,
            judgement_or_queue_rows=jq_rows,
            source_pins=used_pins,
        )
        assert_org_only_output(out, connector_name=self.name)
        return out


__all__ = [
    "ALLOWED_GRANT_SPINE_SYSTEMS",
    "ALLOWED_IRS990_GRANTS_PINS",
    "IRS990_GRANTS_ACTOR",
    "IRS990_GRANTS_ASSERTER_PF",
    "IRS990_GRANTS_ASSERTER_SCH_I",
    "IRS990_GRANTS_METHOD_VERSION",
    "Irs990GrantsConnector",
]
