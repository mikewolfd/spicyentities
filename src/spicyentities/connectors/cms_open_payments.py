"""Wave C connector for CMS Open Payments (Teaching Hospitals & Manufacturers ONLY) and Part B Drugs.

Consumes live DDK tables from ``spicygov:cms-open-payments`` and
``spicygov:cms-part-b-associations``:
- ``cms_open_payments_summaries`` (1.00M rows — strictly ``aggregation_level = 'hospitals'``
  with ``recipient_type = 'Covered Recipient Teaching Hospital'`` and
  ``aggregation_level = 'entities'`` reporting manufacturers/GPOs)
- Optional ``cms_open_payments_hospital_payments`` (detailed manufacturer -> teaching hospital
  payment pairs when supplied alongside summaries)
- ``cms_part_b_manufacturer_associations`` (3.5K rows — HCPCS/brand/generic to manufacturer)

NON-NEGOTIABLE NATURAL-PERSON CLINICIAN PRIVACY WALL:
1. **ZERO INDIVIDUAL PHYSICIANS / CLINICIANS:** Unconditionally drops 100% of rows
   where ``aggregation_level = 'recipients'`` or ``recipient_type`` names physicians,
   doctors, nurse practitioners, physician assistants, dentists, podiatrists,
   optometrists, chiropractors, or any individual practitioner. NEVER mints private
   physicians or emits Type-1 clinician ``nppes`` IDs.
2. **FAIL-CLOSED CLINICIAN TABLE/COLUMN GUARD:** Raises ``StatutoryWallViolationError``
   on any physician/clinician table pin or personal physician PII columns
   (``physician_first_name``, ``physician_last_name``, ``covered_recipient_first_name``,
   ``covered_recipient_last_name``, ``recipient_primary_business_street_address_line1``).
3. **``cms_ccn`` IS NEVER A MERGE KEY:** Attaches 6-char ``cms_ccn`` and Type-2 org
   ``npi`` strictly as non-primary ``id_claim`` rows (``is_primary = False``); matches
   existing ``cms_pac_id`` hospital orgs ONLY on corroborated ``(cms_ccn/npi, name)``.
4. **PART B ALLOCATION HONESTY:** Preserves ``spending_allocation_status = 'not_allocated_in_source'``
   on ``manufactures_covered_drug`` and never allocates Part B spending across manufacturers.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from spicyentities.connector_engine import StatutoryWallViolationError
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
    clean_text,
    compact_json,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    open_duckdb,
    probe_base_orgs,
    probe_base_system_ids,
    register_parquet_literal,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

CMS_OPEN_PAYMENTS_METHOD_VERSION = "cms-open-payments-connector@1.0"
CMS_OPEN_PAYMENTS_ASSERTER_HOSP = "cms:open-payments-hospitals"
CMS_OPEN_PAYMENTS_ASSERTER_PARTB = "cms:part-b-manufacturers"
CMS_AGENCY_SLUG = "centers-for-medicare-medicaid-services"

ALLOWED_CMS_OPEN_PAYMENTS_PINS: frozenset[str] = frozenset({
    "cms_open_payments_summaries",
    "cms_open_payments_hospital_payments",
    "cms_part_b_manufacturer_associations",
})

_TEACHING_HOSPITAL_TYPE = "covered recipient teaching hospital"
_CLINICIAN_RECIPIENT_TOKENS: tuple[str, ...] = (
    "physician",
    "doctor",
    "practitioner",
    "nurse",
    "dentist",
    "podiatrist",
    "optometrist",
    "chiropractor",
    "midwife",
    "anesthetist",
    "clinician",
    "individual",
)
_FORBIDDEN_CLINICIAN_COLS: frozenset[str] = frozenset({
    "physician_first_name",
    "physician_last_name",
    "physician_middle_name",
    "physician_profile_id",
    "covered_recipient_first_name",
    "covered_recipient_last_name",
    "covered_recipient_middle_name",
    "covered_recipient_profile_id",
    "recipient_primary_business_street_address_line1",
    "recipient_primary_business_street_address_line2",
})
_CCN_RE = re.compile(r"^[0-9A-Z]{6}$")
_NPI_RE = re.compile(r"^[0-9]{10}$")
_AMGPO_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def _to_decimal(val: object) -> Decimal:
    if val is None:
        return Decimal("0")
    try:
        d = Decimal(str(val))
        return d if d > 0 else Decimal("0")
    except InvalidOperation:
        return Decimal("0")


def _is_clinician_recipient_type(recipient_type: str) -> bool:
    low = recipient_type.strip().lower()
    if not low:
        return False
    if low == _TEACHING_HOSPITAL_TYPE:
        return False
    return any(tok in low for tok in _CLINICIAN_RECIPIENT_TOKENS)


@dataclass(frozen=True, slots=True)
class CmsOpenPaymentsConnector:
    """Declarative Wave C connector for CMS Open Payments (hospitals & manufacturers) & Part B drugs."""

    name: str = "cms_open_payments"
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
                "Strictly admits Teaching Hospitals (recipient_type='Covered Recipient Teaching Hospital') "
                "and Applicable Manufacturers/GPOs only; excludes 100% of individual physicians and "
                "non-physician practitioners; cms_ccn is never a merge key."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-cms-open-payments",
            review_doc_path="evaluation/visual-reviews/wavec-cms-open-payments.md",
            original_path="raw/cms-open-payments/cms_open_payments_summaries.parquet",
            original_sha256="4" * 64,
            locator_or_page="cms_open_payments_summaries.parquet#aggregation_level=hospitals",
            viewed_image_path="evaluation/visual-reviews/wavec-cms-open-payments-sample.png",
            sample_limits="Schema-verified against live data.spicygov.ai publication.v2.json (1.00M Open Payments summaries, 3.5K Part B associations).",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-cms-open-payments"
    identifier_systems: tuple[str, ...] = (
        "cms_open_payments_entity",
        "cms_open_payments_hospital",
        "cms_pac_id",
        "cms_ccn",
        "npi",
        "federal_agencies",
        "sam",
        "sec",
    )
    relationship_types: tuple[str, ...] = (
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
    )
    asserters: tuple[str, ...] = (
        CMS_OPEN_PAYMENTS_ASSERTER_HOSP,
        CMS_OPEN_PAYMENTS_ASSERTER_PARTB,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "CmsOpenPaymentsConnector requires at least one pinned input "
                "('cms_open_payments_summaries', 'cms_open_payments_hospital_payments', "
                "or 'cms_part_b_manufacturer_associations')"
            )

        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_CMS_OPEN_PAYMENTS_PINS,
                extra_forbidden_patterns=(
                    "*physician*",
                    "*clinician*",
                    "*doctor*",
                    "*practitioner*",
                    "*nppes*",
                ),
            )

        sum_pin = ctx.input_pins.get("cms_open_payments_summaries")
        pair_pin = ctx.input_pins.get("cms_open_payments_hospital_payments")
        partb_pin = ctx.input_pins.get("cms_part_b_manufacturer_associations")

        used_pins: list[ConnectorInputPin] = []
        for pin in (sum_pin, pair_pin, partb_pin):
            if pin is not None:
                assert_local_file_pin(pin, connector_name=self.name)
                verify_input_pin(pin)
                used_pins.append(pin)

        by_ein, by_name_state, by_name = probe_base_orgs(ctx.base_tables)
        base_hosp_ids = probe_base_system_ids(
            ctx.base_tables,
            entity_kind="organization",
            source_systems=("cms_ccn", "npi", "cms_pac_id"),
        )

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        id_claims_seen: set[tuple[str, str, str, str]] = set()
        id_claim_rows: list[dict[str, Any]] = []
        rel_rows: list[dict[str, Any]] = []

        def _resolve_or_mint_hospital(
            ccn: str,
            npi: str | None,
            hosp_name: str,
            state: str | None,
            source_sha256: str,
            ev_locator: str,
        ) -> tuple[str, str]:
            norm_h = normalize_name(hosp_name)
            # Corroborate against base hospital via (cms_ccn/npi + exact normalized name) — NEVER bare CCN merge!
            for sys_key, ident in (("cms_ccn", ccn), *( [("npi", npi)] if npi else [] )):
                hit = base_hosp_ids.get((sys_key, ident))
                if hit is not None and norm_h and hit[3] == norm_h:
                    return hit[1], hit[2]

            anchor_id = f"cms-hosp:{ccn}"
            if anchor_id not in entity_obs_by_key:
                entity_obs_by_key[anchor_id] = {
                    "obs_key": f"cms-op-hospital:{ccn}",
                    "entity_kind": "organization",
                    "anchor_system": "cms_open_payments_hospital",
                    "anchor_identifier": anchor_id,
                    "canonical_name": hosp_name,
                    "normalized_name": norm_h or ccn.lower(),
                    "role_or_kind": "teaching_hospital",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": state if state and len(state) == 2 else None,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": source_sha256,
                    "evidence_locator": ev_locator,
                }
            # Attach cms_ccn (NON_MERGE_KEY_SYSTEMS) and org Type-2 npi strictly as is_primary=False!
            for ssys, sid in (("cms_ccn", ccn), *( [("npi", npi)] if npi else [] )):
                ckey = ("cms_open_payments_hospital", anchor_id, ssys, sid)
                if ckey not in id_claims_seen:
                    id_claims_seen.add(ckey)
                    id_claim_rows.append({
                        "entity_kind": "organization",
                        "anchor_system": "cms_open_payments_hospital",
                        "anchor_identifier": anchor_id,
                        "source_system": ssys,
                        "source_identifier": sid,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E1",
                        "method_version": CMS_OPEN_PAYMENTS_METHOD_VERSION,
                        "source_sha256": source_sha256,
                        "evidence_locator": ev_locator,
                    })
            return "cms_open_payments_hospital", anchor_id

        def _resolve_or_mint_manufacturer(
            amgpo_id: str | None,
            mfg_name: str,
            state: str | None,
            source_sha256: str,
            ev_locator: str,
        ) -> tuple[str, str, str | None]:
            matched = match_corroborated_org(
                mfg_name,
                state=state,
                by_ein=by_ein,
                by_name_state=by_name_state,
                by_name=by_name,
            )
            if matched is not None:
                return matched[0], matched[1], None
            if amgpo_id and _AMGPO_RE.fullmatch(amgpo_id):
                anchor_id = f"cms-amgpo:{amgpo_id}"
                norm_m = normalize_name(mfg_name)
                if anchor_id not in entity_obs_by_key:
                    entity_obs_by_key[anchor_id] = {
                        "obs_key": f"cms-op-entity:{amgpo_id}",
                        "entity_kind": "organization",
                        "anchor_system": "cms_open_payments_entity",
                        "anchor_identifier": anchor_id,
                        "canonical_name": mfg_name,
                        "normalized_name": norm_m or amgpo_id.lower(),
                        "role_or_kind": "healthcare_manufacturer",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": state if state and len(state) == 2 else None,
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": source_sha256,
                        "evidence_locator": ev_locator,
                    }
                return "cms_open_payments_entity", anchor_id, None
            norm_m = normalize_name(mfg_name)
            return "org_mention", mention_identifier("cms-manufacturer", norm_m), mfg_name

        con = open_duckdb(ctx.scratch_dir)
        try:
            # 1. Process cms_open_payments_summaries (teaching hospitals & reporting entities ONLY)
            if sum_pin is not None:
                scols = register_parquet_literal(con, "cms_op_sum", Path(sum_pin.path))
                assert_no_forbidden_columns(
                    scols,
                    connector_name=self.name,
                    view_name="cms_op_sum",
                    extra_forbidden_cols=_FORBIDDEN_CLINICIAN_COLS,
                )
                has_mfg_pair = (
                    ("reporting_entity_name" in scols or "manufacturer_name" in scols)
                    and ("teaching_hospital_ccn" in scols or "native_id" in scols)
                )
                mfg_id_expr = "reporting_entity_id" if "reporting_entity_id" in scols else "NULL"
                mfg_name_expr = (
                    "reporting_entity_name"
                    if "reporting_entity_name" in scols
                    else ("manufacturer_name" if "manufacturer_name" in scols else "NULL")
                )
                ccn_override_expr = "teaching_hospital_ccn" if "teaching_hospital_ccn" in scols else "native_id"
                rows = con.execute(
                    f"""
                    SELECT observation_id, program_year, aggregation_level, native_id, name,
                           recipient_type, npi, state, payment_category,
                           general_amount_usd, research_amount_usd, associated_research_amount_usd,
                           general_payment_count, research_payment_count,
                           {mfg_id_expr}, {mfg_name_expr}, {ccn_override_expr}
                    FROM cms_op_sum
                    WHERE LOWER(TRIM(COALESCE(aggregation_level, ''))) IN ('hospitals', 'entities')
                    """
                ).fetchall()

                pair_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for (
                    obs_id_raw,
                    year_raw,
                    agg_lvl_raw,
                    native_id_raw,
                    name_raw,
                    rtype_raw,
                    npi_raw,
                    state_raw,
                    pcat_raw,
                    gen_usd,
                    res_usd,
                    assoc_res_usd,
                    gen_cnt,
                    res_cnt,
                    mfg_id_raw,
                    mfg_name_raw,
                    ccn_raw,
                ) in rows:
                    agg_lvl = clean_text(agg_lvl_raw).lower()
                    rtype = clean_text(rtype_raw)
                    # HARD CLINICIAN EXCLUSION
                    if agg_lvl == "recipients" or _is_clinician_recipient_type(rtype):
                        continue
                    year = int(year_raw) if year_raw is not None else ctx.as_of.year
                    obs_id = clean_text(obs_id_raw) or f"{agg_lvl}:{clean_text(native_id_raw)}:{year}"
                    name_clean = clean_text(name_raw)
                    st = clean_text(state_raw).upper() or None
                    total_usd = _to_decimal(gen_usd) + _to_decimal(res_usd) + _to_decimal(assoc_res_usd)
                    pay_cnt = int(gen_cnt or 0) + int(res_cnt or 0)

                    if agg_lvl == "entities":
                        amgpo = clean_text(native_id_raw)
                        if not name_clean or is_natural_person_or_placeholder_org(name_clean):
                            continue
                        ev_loc = (
                            f"spicy-regs:cms_open_payments_summaries@sha256:{sum_pin.sha256}"
                            f"#{compact_json({'aggregation_level': 'entities', 'native_id': amgpo, 'observation_id': obs_id, 'program_year': year})}"
                        )
                        _resolve_or_mint_manufacturer(amgpo, name_clean, st, sum_pin.sha256, ev_loc)
                        continue

                    # Teaching Hospital row: strictly require exact Teaching Hospital recipient_type & valid 6-char CCN!
                    if agg_lvl == "hospitals":
                        if rtype.lower() != _TEACHING_HOSPITAL_TYPE:
                            continue
                        ccn = clean_text(ccn_raw).upper().zfill(6) if clean_text(ccn_raw).isdigit() and len(clean_text(ccn_raw)) <= 6 else clean_text(ccn_raw).upper()
                        if not _CCN_RE.fullmatch(ccn) or not name_clean or is_natural_person_or_placeholder_org(name_clean):
                            continue
                        npi_clean = clean_text(npi_raw)
                        npi_val = npi_clean if _NPI_RE.fullmatch(npi_clean) and npi_clean != "0000000000" else None
                        ev_loc = (
                            f"spicy-regs:cms_open_payments_summaries@sha256:{sum_pin.sha256}"
                            f"#{compact_json({'aggregation_level': 'hospitals', 'cms_ccn': ccn, 'observation_id': obs_id, 'program_year': year})}"
                        )
                        hosp_sys, hosp_id = _resolve_or_mint_hospital(
                            ccn, npi_val, name_clean, st, sum_pin.sha256, ev_loc
                        )

                        mfg_name_clean = clean_text(mfg_name_raw)
                        mfg_id_clean = clean_text(mfg_id_raw) or None
                        if has_mfg_pair and mfg_name_clean and not is_natural_person_or_placeholder_org(mfg_name_clean):
                            mfg_sys, mfg_id, mfg_mention = _resolve_or_mint_manufacturer(
                                mfg_id_clean, mfg_name_clean, None, sum_pin.sha256, ev_loc
                            )
                            pkey = (mfg_sys, mfg_id, hosp_sys, hosp_id, year)
                            cur = pair_agg.get(pkey)
                            if cur is None:
                                pair_agg[pkey] = {
                                    "mfg_mention": mfg_mention,
                                    "total_usd": total_usd,
                                    "payment_count": max(pay_cnt, 1),
                                    "categories": {clean_text(pcat_raw)} if clean_text(pcat_raw) else set(),
                                    "primary_obs_id": obs_id,
                                    "ccn": ccn,
                                    "npi": npi_val,
                                    "sha256": sum_pin.sha256,
                                    "table": "cms_open_payments_summaries",
                                }
                            else:
                                cur["total_usd"] += total_usd
                                cur["payment_count"] += max(pay_cnt, 1)
                                if clean_text(pcat_raw):
                                    cur["categories"].add(clean_text(pcat_raw))
                                if obs_id < cur["primary_obs_id"]:
                                    cur["primary_obs_id"] = obs_id

                # 2. Optional detailed manufacturer -> teaching hospital pairs table
                if pair_pin is not None:
                    pcols = register_parquet_literal(con, "cms_op_pairs", Path(pair_pin.path))
                    assert_no_forbidden_columns(
                        pcols,
                        connector_name=self.name,
                        view_name="cms_op_pairs",
                        extra_forbidden_cols=_FORBIDDEN_CLINICIAN_COLS,
                    )
                    npi_col = "teaching_hospital_npi" if "teaching_hospital_npi" in pcols else ("npi" if "npi" in pcols else "NULL")
                    st_col = "teaching_hospital_state" if "teaching_hospital_state" in pcols else ("state" if "state" in pcols else "NULL")
                    amt_col = "total_amount_usd" if "total_amount_usd" in pcols else ("amount_usd" if "amount_usd" in pcols else "0")
                    cnt_col = "payment_count" if "payment_count" in pcols else "1"
                    id_col = "record_id" if "record_id" in pcols else "CAST(ROW_NUMBER() OVER () AS VARCHAR)"
                    cat_col = "payment_category" if "payment_category" in pcols else "''"
                    pair_rows = con.execute(
                        f"""
                        SELECT {id_col}, program_year, recipient_type,
                               reporting_entity_id, reporting_entity_name,
                               teaching_hospital_ccn, teaching_hospital_name,
                               {npi_col}, {st_col}, {amt_col}, {cnt_col}, {cat_col}
                        FROM cms_op_pairs
                        """
                    ).fetchall()
                    for (
                        rec_id_raw,
                        year_raw,
                        rtype_raw,
                        mfg_id_raw,
                        mfg_name_raw,
                        ccn_raw,
                        hosp_name_raw,
                        npi_raw,
                        st_raw,
                        amt_raw,
                        cnt_raw,
                        cat_raw,
                    ) in pair_rows:
                        rtype = clean_text(rtype_raw)
                        if _is_clinician_recipient_type(rtype) or rtype.lower() != _TEACHING_HOSPITAL_TYPE:
                            continue
                        ccn = clean_text(ccn_raw).upper().zfill(6) if clean_text(ccn_raw).isdigit() and len(clean_text(ccn_raw)) <= 6 else clean_text(ccn_raw).upper()
                        hosp_name = clean_text(hosp_name_raw)
                        mfg_name = clean_text(mfg_name_raw)
                        if (
                            not _CCN_RE.fullmatch(ccn)
                            or not hosp_name
                            or not mfg_name
                            or is_natural_person_or_placeholder_org(hosp_name)
                            or is_natural_person_or_placeholder_org(mfg_name)
                        ):
                            continue
                        year = int(year_raw) if year_raw is not None else ctx.as_of.year
                        npi_clean = clean_text(npi_raw)
                        npi_val = npi_clean if _NPI_RE.fullmatch(npi_clean) and npi_clean != "0000000000" else None
                        st = clean_text(st_raw).upper() or None
                        rec_id = clean_text(rec_id_raw)
                        ev_loc = (
                            f"spicy-regs:cms_open_payments_hospital_payments@sha256:{pair_pin.sha256}"
                            f"#{compact_json({'cms_ccn': ccn, 'program_year': year, 'record_id': rec_id})}"
                        )
                        hosp_sys, hosp_id = _resolve_or_mint_hospital(
                            ccn, npi_val, hosp_name, st, pair_pin.sha256, ev_loc
                        )
                        mfg_sys, mfg_id, mfg_mention = _resolve_or_mint_manufacturer(
                            clean_text(mfg_id_raw) or None, mfg_name, None, pair_pin.sha256, ev_loc
                        )
                        pkey = (mfg_sys, mfg_id, hosp_sys, hosp_id, year)
                        cur = pair_agg.get(pkey)
                        if cur is None:
                            pair_agg[pkey] = {
                                "mfg_mention": mfg_mention,
                                "total_usd": _to_decimal(amt_raw),
                                "payment_count": max(int(cnt_raw or 1), 1),
                                "categories": {clean_text(cat_raw)} if clean_text(cat_raw) else set(),
                                "primary_obs_id": rec_id,
                                "ccn": ccn,
                                "npi": npi_val,
                                "sha256": pair_pin.sha256,
                                "table": "cms_open_payments_hospital_payments",
                            }
                        else:
                            cur["total_usd"] += _to_decimal(amt_raw)
                            cur["payment_count"] += max(int(cnt_raw or 1), 1)
                            if clean_text(cat_raw):
                                cur["categories"].add(clean_text(cat_raw))
                            if rec_id < cur["primary_obs_id"]:
                                cur["primary_obs_id"] = rec_id

                for (mfg_sys, mfg_id, hosp_sys, hosp_id, year), rec in sorted(pair_agg.items()):
                    v_from = date(year, 1, 1)
                    v_through = date(year, 12, 31)
                    ev_loc = (
                        f"spicy-regs:{rec['table']}@sha256:{rec['sha256']}"
                        f"#{compact_json({'cms_ccn': rec['ccn'], 'payment_count': rec['payment_count'], 'primary_record_id': rec['primary_obs_id'], 'program_year': year, 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    detail_parts = [
                        f"program_year={year}",
                        f"cms_ccn={rec['ccn']}",
                        f"total_usd={rec['total_usd']:.2f}",
                        f"payment_count={rec['payment_count']}",
                    ]
                    if rec["npi"]:
                        detail_parts.append(f"npi={rec['npi']}")
                    if rec["categories"]:
                        detail_parts.append(f"categories={','.join(sorted(rec['categories'])[:4])}")
                    rel_rows.append({
                        "relationship_type": "pharma_payment_to_hospital",
                        "subject_kind": "organization",
                        "subject_system": mfg_sys,
                        "subject_identifier": mfg_id,
                        "subject_mention_text": rec["mfg_mention"],
                        "object_kind": "organization",
                        "object_system": hosp_sys,
                        "object_identifier": hosp_id,
                        "object_mention_text": None,
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": "filing_period",
                        "first_observed_on": v_from,
                        "last_observed_on": v_through,
                        "observation_count": rec["payment_count"],
                        "role_detail": ";".join(detail_parts),
                        "asserted_by": CMS_OPEN_PAYMENTS_ASSERTER_HOSP,
                        "method_version": CMS_OPEN_PAYMENTS_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": (
                            "publisher_stated"
                            if mfg_sys != "org_mention"
                            else "publisher_stated_name_endpoint"
                        ),
                        "audience": "publishable",
                        "source_sha256": rec["sha256"],
                    })
            elif pair_pin is not None:
                # Handle standalone hospital-pairs pin cleanly when summaries are not supplied.
                pcols = register_parquet_literal(con, "cms_op_pairs_only", Path(pair_pin.path))
                assert_no_forbidden_columns(
                    pcols,
                    connector_name=self.name,
                    view_name="cms_op_pairs_only",
                    extra_forbidden_cols=_FORBIDDEN_CLINICIAN_COLS,
                )
                npi_col = "teaching_hospital_npi" if "teaching_hospital_npi" in pcols else ("npi" if "npi" in pcols else "NULL")
                st_col = "teaching_hospital_state" if "teaching_hospital_state" in pcols else ("state" if "state" in pcols else "NULL")
                amt_col = "total_amount_usd" if "total_amount_usd" in pcols else ("amount_usd" if "amount_usd" in pcols else "0")
                cnt_col = "payment_count" if "payment_count" in pcols else "1"
                id_col = "record_id" if "record_id" in pcols else "CAST(ROW_NUMBER() OVER () AS VARCHAR)"
                cat_col = "payment_category" if "payment_category" in pcols else "''"
                pair_agg_only: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for (
                    rec_id_raw,
                    year_raw,
                    rtype_raw,
                    mfg_id_raw,
                    mfg_name_raw,
                    ccn_raw,
                    hosp_name_raw,
                    npi_raw,
                    st_raw,
                    amt_raw,
                    cnt_raw,
                    cat_raw,
                ) in con.execute(
                    f"""
                    SELECT {id_col}, program_year, recipient_type,
                           reporting_entity_id, reporting_entity_name,
                           teaching_hospital_ccn, teaching_hospital_name,
                           {npi_col}, {st_col}, {amt_col}, {cnt_col}, {cat_col}
                    FROM cms_op_pairs_only
                    """
                ).fetchall():
                    rtype = clean_text(rtype_raw)
                    if _is_clinician_recipient_type(rtype) or rtype.lower() != _TEACHING_HOSPITAL_TYPE:
                        continue
                    ccn = clean_text(ccn_raw).upper().zfill(6) if clean_text(ccn_raw).isdigit() and len(clean_text(ccn_raw)) <= 6 else clean_text(ccn_raw).upper()
                    hosp_name = clean_text(hosp_name_raw)
                    mfg_name = clean_text(mfg_name_raw)
                    if (
                        not _CCN_RE.fullmatch(ccn)
                        or not hosp_name
                        or not mfg_name
                        or is_natural_person_or_placeholder_org(hosp_name)
                        or is_natural_person_or_placeholder_org(mfg_name)
                    ):
                        continue
                    year = int(year_raw) if year_raw is not None else ctx.as_of.year
                    npi_clean = clean_text(npi_raw)
                    npi_val = npi_clean if _NPI_RE.fullmatch(npi_clean) and npi_clean != "0000000000" else None
                    st = clean_text(st_raw).upper() or None
                    rec_id = clean_text(rec_id_raw)
                    ev_loc = (
                        f"spicy-regs:cms_open_payments_hospital_payments@sha256:{pair_pin.sha256}"
                        f"#{compact_json({'cms_ccn': ccn, 'program_year': year, 'record_id': rec_id})}"
                    )
                    hosp_sys, hosp_id = _resolve_or_mint_hospital(
                        ccn, npi_val, hosp_name, st, pair_pin.sha256, ev_loc
                    )
                    mfg_sys, mfg_id, mfg_mention = _resolve_or_mint_manufacturer(
                        clean_text(mfg_id_raw) or None, mfg_name, None, pair_pin.sha256, ev_loc
                    )
                    pkey = (mfg_sys, mfg_id, hosp_sys, hosp_id, year)
                    cur = pair_agg_only.get(pkey)
                    if cur is None:
                        pair_agg_only[pkey] = {
                            "mfg_mention": mfg_mention,
                            "total_usd": _to_decimal(amt_raw),
                            "payment_count": max(int(cnt_raw or 1), 1),
                            "categories": {clean_text(cat_raw)} if clean_text(cat_raw) else set(),
                            "primary_obs_id": rec_id,
                            "ccn": ccn,
                            "npi": npi_val,
                        }
                    else:
                        cur["total_usd"] += _to_decimal(amt_raw)
                        cur["payment_count"] += max(int(cnt_raw or 1), 1)
                        if clean_text(cat_raw):
                            cur["categories"].add(clean_text(cat_raw))
                        if rec_id < cur["primary_obs_id"]:
                            cur["primary_obs_id"] = rec_id

                for (mfg_sys, mfg_id, hosp_sys, hosp_id, year), rec in sorted(pair_agg_only.items()):
                    v_from = date(year, 1, 1)
                    v_through = date(year, 12, 31)
                    ev_loc = (
                        f"spicy-regs:cms_open_payments_hospital_payments@sha256:{pair_pin.sha256}"
                        f"#{compact_json({'cms_ccn': rec['ccn'], 'payment_count': rec['payment_count'], 'primary_record_id': rec['primary_obs_id'], 'program_year': year, 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    detail_parts = [
                        f"program_year={year}",
                        f"cms_ccn={rec['ccn']}",
                        f"total_usd={rec['total_usd']:.2f}",
                        f"payment_count={rec['payment_count']}",
                    ]
                    if rec["npi"]:
                        detail_parts.append(f"npi={rec['npi']}")
                    rel_rows.append({
                        "relationship_type": "pharma_payment_to_hospital",
                        "subject_kind": "organization",
                        "subject_system": mfg_sys,
                        "subject_identifier": mfg_id,
                        "subject_mention_text": rec["mfg_mention"],
                        "object_kind": "organization",
                        "object_system": hosp_sys,
                        "object_identifier": hosp_id,
                        "object_mention_text": None,
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": "filing_period",
                        "first_observed_on": v_from,
                        "last_observed_on": v_through,
                        "observation_count": rec["payment_count"],
                        "role_detail": ";".join(detail_parts),
                        "asserted_by": CMS_OPEN_PAYMENTS_ASSERTER_HOSP,
                        "method_version": CMS_OPEN_PAYMENTS_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": (
                            "publisher_stated"
                            if mfg_sys != "org_mention"
                            else "publisher_stated_name_endpoint"
                        ),
                        "audience": "publishable",
                        "source_sha256": pair_pin.sha256,
                    })

            # 3. Process cms_part_b_manufacturer_associations -> manufactures_covered_drug
            if partb_pin is not None:
                bcols = register_parquet_literal(con, "cms_partb", Path(partb_pin.path))
                assert_no_forbidden_columns(
                    bcols,
                    connector_name=self.name,
                    view_name="cms_partb",
                    extra_forbidden_cols=_FORBIDDEN_CLINICIAN_COLS,
                )
                alloc_expr = (
                    "spending_allocation_status"
                    if "spending_allocation_status" in bcols
                    else "'not_allocated_in_source'"
                )
                brand_expr = "brand_name" if "brand_name" in bcols else "NULL"
                prog_expr = "program" if "program" in bcols else "'Part B'"
                pb_rows = con.execute(
                    f"""
                    SELECT association_id, {prog_expr}, benefit_year, hcpcs_code,
                           {brand_expr}, manufacturer_name, {alloc_expr}
                    FROM cms_partb
                    WHERE NULLIF(TRIM(COALESCE(manufacturer_name, '')), '') IS NOT NULL
                    """
                ).fetchall()

                pb_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                for assoc_raw, prog_raw, byear_raw, hcpcs_raw, brand_raw, mfg_raw, alloc_raw in pb_rows:
                    mfg_clean = clean_text(mfg_raw)
                    if not mfg_clean or is_natural_person_or_placeholder_org(mfg_clean):
                        continue
                    byear = int(byear_raw) if byear_raw is not None else ctx.as_of.year
                    prog = clean_text(prog_raw) or "Part B"
                    hcpcs = clean_text(hcpcs_raw).upper()
                    brand = clean_text(brand_raw)
                    assoc_id = clean_text(assoc_raw) or f"{hcpcs}:{byear}"
                    alloc = clean_text(alloc_raw) or "not_allocated_in_source"

                    ev_loc_tmp = f"spicy-regs:cms_part_b_manufacturer_associations@sha256:{partb_pin.sha256}"
                    mfg_sys, mfg_id, mfg_mention = _resolve_or_mint_manufacturer(
                        None, mfg_clean, None, partb_pin.sha256, ev_loc_tmp
                    )
                    pkey = (mfg_sys, mfg_id, prog, byear)
                    cur = pb_agg.get(pkey)
                    if cur is None:
                        pb_agg[pkey] = {
                            "mfg_mention": mfg_mention,
                            "hcpcs": {hcpcs} if hcpcs else set(),
                            "brands": {brand} if brand else set(),
                            "count": 1,
                            "primary_assoc_id": assoc_id,
                            "alloc_status": alloc,
                        }
                    else:
                        cur["count"] += 1
                        if hcpcs:
                            cur["hcpcs"].add(hcpcs)
                        if brand:
                            cur["brands"].add(brand)
                        if assoc_id < cur["primary_assoc_id"]:
                            cur["primary_assoc_id"] = assoc_id

                for (mfg_sys, mfg_id, prog, byear), rec in sorted(pb_agg.items()):
                    v_from = date(byear, 1, 1)
                    v_through = date(byear, 12, 31)
                    hcpcs_sample = sorted(rec["hcpcs"])[:10]
                    ev_loc = (
                        f"spicy-regs:cms_part_b_manufacturer_associations@sha256:{partb_pin.sha256}"
                        f"#{compact_json({'association_id': rec['primary_assoc_id'], 'benefit_year': byear, 'hcpcs_count': len(rec['hcpcs']), 'program': prog})}"
                    )
                    detail_parts = [
                        f"program={prog}",
                        f"benefit_year={byear}",
                        f"hcpcs_count={len(rec['hcpcs'])}",
                        f"brand_count={len(rec['brands'])}",
                        f"spending_allocation_status={rec['alloc_status']}",
                    ]
                    if hcpcs_sample:
                        detail_parts.append(f"hcpcs_sample={','.join(hcpcs_sample[:5])}")
                    rel_rows.append({
                        "relationship_type": "manufactures_covered_drug",
                        "subject_kind": "organization",
                        "subject_system": mfg_sys,
                        "subject_identifier": mfg_id,
                        "subject_mention_text": rec["mfg_mention"],
                        "object_kind": "organization",
                        "object_system": "federal_agencies",
                        "object_identifier": CMS_AGENCY_SLUG,
                        "object_mention_text": None,
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": "filing_period",
                        "first_observed_on": v_from,
                        "last_observed_on": v_through,
                        "observation_count": rec["count"],
                        "role_detail": ";".join(detail_parts),
                        "asserted_by": CMS_OPEN_PAYMENTS_ASSERTER_PARTB,
                        "method_version": CMS_OPEN_PAYMENTS_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": (
                            "publisher_stated"
                            if mfg_sys != "org_mention"
                            else "publisher_stated_name_endpoint"
                        ),
                        "audience": "publishable",
                        "source_sha256": partb_pin.sha256,
                    })
        finally:
            con.close()

        # Layer 2 sanity check: NEVER emit Type-1 clinician nppes IDs!
        for ic in id_claim_rows:
            if ic["source_system"] == "nppes":
                raise StatutoryWallViolationError(
                    "CmsOpenPaymentsConnector privacy wall violation: clinician nppes ID attempted"
                )

        entity_obs_rows = [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)]
        id_claim_rows.sort(
            key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"])
        )
        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["valid_from"],
            )
        )
        out = build_validated_output(
            connector_name=self.name,
            entity_obs_rows=entity_obs_rows,
            id_claim_rows=id_claim_rows,
            rel_claim_rows=rel_rows,
            source_pins=used_pins,
        )
        assert_org_only_output(out, connector_name=self.name)
        return out


__all__ = [
    "ALLOWED_CMS_OPEN_PAYMENTS_PINS",
    "CMS_OPEN_PAYMENTS_ASSERTER_HOSP",
    "CMS_OPEN_PAYMENTS_ASSERTER_PARTB",
    "CMS_OPEN_PAYMENTS_METHOD_VERSION",
    "CmsOpenPaymentsConnector",
]
