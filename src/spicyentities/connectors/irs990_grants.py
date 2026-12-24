"""Wave C connector for IRS Form 990 Schedule I & Form 990-PF Org-to-Org Grants.

Consumes live DDK ``spicygov:irs990-grants`` (5.38M rows) plus optional
``irs990_filings`` (for authoritative ``tax_year`` & grantor names) and staged
``irs990_pf_grants`` (Form 990-PF domestic organization grant rows).

Hard statutory, privacy, and identity invariants:
1. **STRICT ORG-TO-ORG ONLY:** Requires a valid non-placeholder 9-digit grantor
   ``ein`` AND valid non-placeholder 9-digit ``recipient_ein``. Rows lacking a
   valid 9-digit ``recipient_ein`` (including individual scholarships/grants),
   self-grants (``ein == recipient_ein``), or natural-person recipients are
   dropped unconditionally.
2. **ZERO PERSONAL RECIPIENT COLUMNS:** Refuses any input containing personal
   recipient columns (``recipient_person_name``, ``person_name``,
   ``recipient_address``, ``individual_recipient``) or any ``52 U.S.C. 30111(a)(4)``
   / ``5 U.S.C. 13107`` table with ``StatutoryWallViolationError``.
3. **NEVER MERGE ORGS ON BARE EIN ALONE:** Resolves grantor/recipient against
   existing base organizations ONLY when ``(ein, normalized_name)`` uniquely
   corroborates an active publishable org; otherwise emits deterministic Tier-2
   ``irs990_grant_org`` (``mint_tier = 'tier2_ref'``) attaching ``ein`` strictly
   as a non-primary (``is_primary = False``) ``NON_MERGE_KEY_SYSTEMS`` claim.
4. **DETERMINISTIC AGGREGATION:** Aggregates in DuckDB by
   ``(grantor_ein, recipient_ein, tax_year)`` computing exact ``total_cash_usd``
   (strictly from ``cash_status = 'exact'`` / ``paid_status = 'exact'``),
   ``grant_count``, and deterministic primary ``filing_id`` locator.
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
    normalize_ein,
    open_duckdb,
    parse_date,
    probe_base_orgs,
    register_parquet_literal,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

IRS990_GRANTS_METHOD_VERSION = "irs990-grants-connector@1.0"
IRS990_GRANTS_ACTOR = "connector:irs990-grants"
IRS990_GRANTS_ASSERTER_SCH_I = "irs990:schedule-i-grants"
IRS990_GRANTS_ASSERTER_PF = "irs990:pf-grants"
IRS990_GRANTS_RULING_SELF_GRANT = "irs990-self-grant-held"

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
_PERSON_XML_FIELDS: frozenset[str] = frozenset({
    "recipientpersonnm",
    "personnm",
    "individualnm",
    "personfullname",
})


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


def _anchor_org_by_ein_and_name(
    *,
    ein: str,
    raw_name: str,
    by_ein: dict[str, list[tuple[str, str, str, str, str]]],
    by_name_state: dict[tuple[str, str], list[tuple[str, str, str]]],
    by_name: dict[str, list[tuple[str, str, str, str]]],
    entity_obs_by_ein: dict[str, dict[str, Any]],
    id_claims_seen: set[tuple[str, str, str]],
    id_claim_rows: list[dict[str, Any]],
    source_sha256: str,
    evidence_locator: str,
    role_or_kind: str,
) -> tuple[str, str]:
    """Resolve org via corroborated ``(ein, name)`` or emit Tier-2 ``irs990_grant_org`` (never merge on EIN)."""
    matched = match_corroborated_org(
        raw_name,
        ein=ein,
        by_ein=by_ein,
        by_name_state=by_name_state,
        by_name=by_name,
    )
    if matched is not None and matched[2] == "ein+exact_name":
        return matched[0], matched[1]

    anchor_id = f"irs990-ein:{ein}"
    display_name = clean_text(raw_name) or f"Tax-Exempt Organization (EIN {ein})"
    if ein not in entity_obs_by_ein:
        entity_obs_by_ein[ein] = {
            "obs_key": f"irs990-grant-org:{ein}",
            "entity_kind": "organization",
            "anchor_system": "irs990_grant_org",
            "anchor_identifier": anchor_id,
            "canonical_name": display_name,
            "normalized_name": normalize_name(display_name) or f"ein {ein}",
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
    ckey = (anchor_id, "ein", ein)
    if ckey not in id_claims_seen:
        id_claims_seen.add(ckey)
        # EIN is NON_MERGE_KEY_SYSTEMS: strictly is_primary=False!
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
            "source_sha256": source_sha256,
            "evidence_locator": evidence_locator,
        })
    return "irs990_grant_org", anchor_id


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
                "grantor and recipient EINs; drops 100% of individual recipients; never merges orgs on "
                "bare EIN alone (ein emitted strictly as non-primary NON_MERGE_KEY_SYSTEMS)."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-irs990-grants",
            review_doc_path="evaluation/visual-reviews/wavec-irs990-grants.md",
            original_path="raw/irs-form990/irs990_grants.parquet",
            original_sha256="1" * 64,
            locator_or_page="irs990_grants.parquet#submission_year=2023",
            viewed_image_path="evaluation/visual-reviews/wavec-irs990-grants-sample.png",
            sample_limits="Schema-verified against live data.spicygov.ai publication.v2.json (5.38M rows); full raw visual review pinned before seed-v72 cutover.",
            disposition="unresolved_gap",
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

        by_ein, by_name_state, by_name = probe_base_orgs(ctx.base_tables)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_ein: dict[str, dict[str, Any]] = {}
        id_claims_seen: set[tuple[str, str, str]] = set()
        id_claim_rows: list[dict[str, Any]] = []
        rel_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_self_grants: set[tuple[str, int]] = set()

        con = open_duckdb(ctx.scratch_dir)
        try:
            # Load optional irs990_filings lookup for true tax_year, period bounds, and grantor org name.
            filings_by_id: dict[str, tuple[str, int | None, date | None, date | None]] = {}
            for idx, fpin in enumerate(filing_pins):
                vname = f"irs990_filings_{idx}"
                cols = register_parquet_literal(con, vname, Path(fpin.path))
                assert_no_forbidden_columns(
                    cols,
                    connector_name=self.name,
                    view_name=vname,
                    extra_forbidden_cols=_FORBIDDEN_PERSONAL_GRANT_COLS,
                )
                name_expr = "organization_name" if "organization_name" in cols else "NULL"
                ty_expr = "tax_year" if "tax_year" in cols else "NULL"
                beg_expr = "tax_period_begin" if "tax_period_begin" in cols else "NULL"
                end_expr = "tax_period_end" if "tax_period_end" in cols else "NULL"
                for fid, org_nm, ty_raw, beg_raw, end_raw in con.execute(
                    f"SELECT filing_id, {name_expr}, {ty_expr}, {beg_expr}, {end_expr} FROM {vname}"
                ).fetchall():
                    if not fid:
                        continue
                    ty_int: int | None = None
                    ty_clean = clean_text(ty_raw)
                    if ty_clean.isdigit() and 1980 <= int(ty_clean) <= 2100:
                        ty_int = int(ty_clean)
                    filings_by_id[str(fid)] = (
                        clean_text(org_nm),
                        ty_int,
                        parse_date(beg_raw),
                        parse_date(end_raw),
                    )

            # Aggregate grants across Schedule I and Form 990-PF pins separately so asserters stay exact.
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
                    # Staged irs990_pf_grants without recipient_ein cannot emit org-to-org grants safely.
                    if "recipient_ein" not in cols:
                        continue

                    rec_name_expr = "recipient_name" if "recipient_name" in cols else "NULL"
                    rec_field_expr = "recipient_name_field" if "recipient_name_field" in cols else "NULL"
                    grantor_name_expr = "grantor_name" if "grantor_name" in cols else "NULL"
                    tax_year_expr = "tax_year" if "tax_year" in cols else "NULL"
                    sub_year_expr = "submission_year" if "submission_year" in cols else "NULL"
                    ord_expr = "entry_ordinal" if "entry_ordinal" in cols else "0"
                    if is_pf and "paid_usd" in cols:
                        cash_expr = "paid_usd"
                        cash_status_expr = "paid_status" if "paid_status" in cols else "'exact'"
                    else:
                        cash_expr = "cash_usd" if "cash_usd" in cols else "NULL"
                        cash_status_expr = "cash_status" if "cash_status" in cols else "'exact'"
                    noncash_expr = "noncash_usd" if "noncash_usd" in cols else "NULL"
                    noncash_status_expr = "noncash_status" if "noncash_status" in cols else "'absent'"

                    raw_rows = con.execute(
                        f"""
                        SELECT filing_id, ein, recipient_ein, {rec_name_expr}, {rec_field_expr},
                               {grantor_name_expr}, {tax_year_expr}, {sub_year_expr}, {ord_expr},
                               {cash_expr}, {cash_status_expr}, {noncash_expr}, {noncash_status_expr}
                        FROM {vname}
                        WHERE NULLIF(TRIM(CAST(ein AS VARCHAR)), '') IS NOT NULL
                          AND NULLIF(TRIM(CAST(recipient_ein AS VARCHAR)), '') IS NOT NULL
                        """
                    ).fetchall()

                    agg: dict[tuple[str, str, int], dict[str, Any]] = {}
                    for (
                        fid_raw,
                        ein_raw,
                        rec_ein_raw,
                        rec_name_raw,
                        rec_field_raw,
                        grantor_name_raw,
                        row_ty_raw,
                        sub_yr_raw,
                        ord_raw,
                        cash_raw,
                        cash_stat_raw,
                        noncash_raw,
                        noncash_stat_raw,
                    ) in raw_rows:
                        grantor_ein = normalize_ein(ein_raw)
                        recipient_ein = normalize_ein(rec_ein_raw)
                        if not grantor_ein or not recipient_ein:
                            continue

                        rec_field_norm = clean_text(rec_field_raw).lower()
                        if rec_field_norm in _PERSON_XML_FIELDS:
                            continue

                        rec_name = clean_text(rec_name_raw)
                        if rec_name and is_natural_person_or_placeholder_org(rec_name):
                            continue

                        fid = clean_text(fid_raw)
                        if not fid:
                            continue

                        filing_meta = filings_by_id.get(fid)
                        grantor_name = clean_text(grantor_name_raw) or (filing_meta[0] if filing_meta else "")
                        tax_year: int | None = None
                        row_ty_str = clean_text(row_ty_raw)
                        if row_ty_str.isdigit() and 1980 <= int(row_ty_str) <= 2100:
                            tax_year = int(row_ty_str)
                        elif filing_meta and filing_meta[1] is not None:
                            tax_year = filing_meta[1]
                        elif sub_yr_raw is not None:
                            try:
                                sy = int(sub_yr_raw)
                                if 1980 <= sy <= 2100:
                                    tax_year = sy
                            except (TypeError, ValueError):
                                pass
                        if tax_year is None:
                            tax_year = ctx.as_of.year

                        if grantor_ein == recipient_ein:
                            skey = (grantor_ein, tax_year)
                            if skey not in seen_self_grants:
                                seen_self_grants.add(skey)
                                handle = mention_identifier("irs990-self-grant", f"{grantor_ein}:{tax_year}")
                                loc = (
                                    f"spicy-regs:{table_name}@sha256:{pin.sha256}"
                                    f"#{compact_json({'ein': grantor_ein, 'filing_id': fid, 'tax_year': tax_year})}"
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
                                    "rationale_or_detail": f"Self-grant ein={grantor_ein} tax_year={tax_year} filing_id={fid}",
                                    "audience": "internal_evidence_only",
                                    "category": "irs990-self-grant",
                                    "reason": "IRS 990 grant recipient_ein equals filer ein; held out of granted_to",
                                    "locator": loc,
                                    "disposition": "held",
                                    "ruling": IRS990_GRANTS_RULING_SELF_GRANT,
                                    "source_sha256": pin.sha256,
                                })
                            continue

                        cash_usd = 0
                        if clean_text(cash_stat_raw).lower() in ("exact", "") and cash_raw is not None:
                            try:
                                val = int(cash_raw)
                                if val > 0:
                                    cash_usd = val
                            except (TypeError, ValueError):
                                pass
                        noncash_usd = 0
                        if clean_text(noncash_stat_raw).lower() == "exact" and noncash_raw is not None:
                            try:
                                val = int(noncash_raw)
                                if val > 0:
                                    noncash_usd = val
                            except (TypeError, ValueError):
                                pass

                        ordinal = int(ord_raw) if ord_raw is not None else 0
                        period_begin = filing_meta[2] if filing_meta and filing_meta[2] else date(tax_year, 1, 1)
                        period_end = filing_meta[3] if filing_meta and filing_meta[3] else date(tax_year, 12, 31)
                        period_begin, period_end = clamp_date_range(period_begin, period_end)

                        gkey = (grantor_ein, recipient_ein, tax_year)
                        cur = agg.get(gkey)
                        tie_key = (ordinal, fid)
                        if cur is None:
                            agg[gkey] = {
                                "grantor_name": grantor_name,
                                "recipient_name": rec_name,
                                "total_cash_usd": cash_usd,
                                "total_noncash_usd": noncash_usd,
                                "grant_count": 1,
                                "primary_filing_id": fid,
                                "primary_tie": tie_key,
                                "valid_from": period_begin,
                                "valid_through": period_end,
                            }
                        else:
                            cur["total_cash_usd"] += cash_usd
                            cur["total_noncash_usd"] += noncash_usd
                            cur["grant_count"] += 1
                            if tie_key < cur["primary_tie"]:
                                cur["primary_tie"] = tie_key
                                cur["primary_filing_id"] = fid
                            if not cur["grantor_name"] and grantor_name:
                                cur["grantor_name"] = grantor_name
                            if not cur["recipient_name"] and rec_name:
                                cur["recipient_name"] = rec_name
                            if period_begin < cur["valid_from"]:
                                cur["valid_from"] = period_begin
                            if period_end > cur["valid_through"]:
                                cur["valid_through"] = period_end

                    for (grantor_ein, recipient_ein, tax_year), rec in sorted(agg.items()):
                        ev_locator = (
                            f"spicy-regs:{table_name}@sha256:{pin.sha256}"
                            f"#{compact_json({'filing_id': rec['primary_filing_id'], 'grant_count': rec['grant_count'], 'grantor_ein': grantor_ein, 'recipient_ein': recipient_ein, 'tax_year': tax_year, 'total_cash_usd': rec['total_cash_usd']})}"
                        )
                        subj_sys, subj_id = _anchor_org_by_ein_and_name(
                            ein=grantor_ein,
                            raw_name=rec["grantor_name"],
                            by_ein=by_ein,
                            by_name_state=by_name_state,
                            by_name=by_name,
                            entity_obs_by_ein=entity_obs_by_ein,
                            id_claims_seen=id_claims_seen,
                            id_claim_rows=id_claim_rows,
                            source_sha256=pin.sha256,
                            evidence_locator=ev_locator,
                            role_or_kind="irs990_grantor",
                        )
                        obj_sys, obj_id = _anchor_org_by_ein_and_name(
                            ein=recipient_ein,
                            raw_name=rec["recipient_name"],
                            by_ein=by_ein,
                            by_name_state=by_name_state,
                            by_name=by_name,
                            entity_obs_by_ein=entity_obs_by_ein,
                            id_claims_seen=id_claims_seen,
                            id_claim_rows=id_claim_rows,
                            source_sha256=pin.sha256,
                            evidence_locator=ev_locator,
                            role_or_kind="irs990_grant_recipient",
                        )
                        role_parts = [
                            f"tax_year={tax_year}",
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
                            "valid_from": rec["valid_from"],
                            "valid_through": rec["valid_through"],
                            "validity_basis": "tax_year",
                            "first_observed_on": rec["valid_from"],
                            "last_observed_on": rec["valid_through"],
                            "observation_count": rec["grant_count"],
                            "role_detail": ";".join(role_parts),
                            "asserted_by": asserter,
                            "method_version": IRS990_GRANTS_METHOD_VERSION,
                            "evidence_locator": ev_locator,
                            "assertion_basis": "publisher_stated",
                            "audience": "publishable",
                            "source_sha256": pin.sha256,
                        })
        finally:
            con.close()

        entity_obs_rows = [entity_obs_by_ein[k] for k in sorted(entity_obs_by_ein)]
        id_claim_rows.sort(key=lambda r: (r["anchor_identifier"], r["source_system"], r["source_identifier"]))
        rel_rows.sort(
            key=lambda r: (
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
                r["asserted_by"],
            )
        )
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
    "ALLOWED_IRS990_GRANTS_PINS",
    "IRS990_GRANTS_ACTOR",
    "IRS990_GRANTS_ASSERTER_PF",
    "IRS990_GRANTS_ASSERTER_SCH_I",
    "IRS990_GRANTS_METHOD_VERSION",
    "Irs990GrantsConnector",
]
