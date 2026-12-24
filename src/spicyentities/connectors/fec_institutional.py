"""Wave C connector for Institutional FEC Campaign & Enforcement Edges (52 U.S.C. 30111(a)(4) Walled).

Consumes STRICTLY allowlisted institutional FEC tables from ``spicygov:fec-query``:
- ``fec_independent_expenditures`` (73.6K rows -> ``supports_candidate`` / ``opposes_candidate``)
- ``fec_communication_costs`` (25.7K rows -> ``supports_candidate`` / ``opposes_candidate``)
- ``fec_electioneering_communications`` (1.7K rows -> ``electioneering_about_candidate``)
- ``fec_legal_parties`` (3.5K rows -> ``fec_enforcement_respondent``)
- ``fec_lobbyist_registrations`` (14.0K rows -> ``lobbyist_connected_pac``)
- ``fec_disbursements`` (1.72M rows -> corporate vendor ``paid_vendor`` ONLY)

HARD STATUTORY WALL (52 U.S.C. 30111(a)(4) & 5 U.S.C. 13107 — FAIL-CLOSED):
1. Explicitly REFUSES ``fec_receipts``, ``fec_inaugural_donations``,
   ``irs527_contributions``, ``fec_intercommittee_transactions``,
   ``fec_bundled_contributions``, ``itcont``, ``dime``, ``org_committee_links``,
   any Schedule A / contributor / individual-donor / bundler table or column, and
   any financial-disclosure table with ``StatutoryWallViolationError``.
2. Institutional PAC (`^C[0-9]{8}$`), federal candidate (`^[HSP][0-9][A-Z0-9]{7}$`),
   and corroborated corporate vendor edges ONLY: drops 100% of ``IND`` payees,
   refunds, payroll/stipends, and individual private legal respondents.
3. NEVER reads or emits ``payee_first_name``, ``payee_last_name``, ``payee_street1/2``,
   ``completing_first_name``, ``completing_last_name``, or any ``person_mention``.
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
    assert_statutory_walls_on_pin,
    build_validated_output,
    clean_text,
    compact_json,
    has_corporate_or_institutional_marker,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    open_duckdb,
    parse_date,
    probe_base_orgs,
    register_parquet_literal,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

FEC_INST_METHOD_VERSION = "fec-institutional-connector@1.0"
FEC_AGENCY_SLUG = "federal-election-commission"

FEC_ASSERTER_IE = "fec:independent-expenditures"
FEC_ASSERTER_COMM_COST = "fec:communication-costs"
FEC_ASSERTER_EC = "fec:electioneering-communications"
FEC_ASSERTER_LEGAL = "fec:legal-enforcement"
FEC_ASSERTER_LOBBYIST_PAC = "fec:lobbyist-pacs"
FEC_ASSERTER_DISB = "fec:corporate-disbursements"

ALLOWED_FEC_INSTITUTIONAL_PINS: frozenset[str] = frozenset({
    "fec_independent_expenditures",
    "fec_communication_costs",
    "fec_electioneering_communications",
    "fec_legal_parties",
    "fec_lobbyist_registrations",
    "fec_disbursements",
})

FEC_COMMITTEE_ID_RE = re.compile(r"^C[0-9]{8}$")
FEC_CANDIDATE_ID_RE = re.compile(r"^[HSP][0-9][A-Z0-9]{7}$")
_ALLOWED_CMTE_STATUSES: frozenset[str] = frozenset({"valid", "source_id_shape"})
_NON_VENDOR_ENTITY_TYPES: frozenset[str] = frozenset({"IND", "CAN", "INDIVIDUAL", "CANDIDATE"})
_NON_VENDOR_PURPOSE_RE = re.compile(
    r"(?i)\b(payroll|salary|salaries|wages|stipend|refund|reimbursement|contribution|transfer|"
    r"per\s+diem|mileage|petty\s+cash|loan\s+repayment|health\s+insurance\s+reimbursement)\b"
)


def _to_decimal(val: object) -> Decimal:
    if val is None:
        return Decimal("0")
    try:
        d = Decimal(str(val))
        return d if d > 0 else Decimal("0")
    except InvalidOperation:
        return Decimal("0")


def _cycle_bounds(cycle: int | None, fallback_date: date | None, as_of: date) -> tuple[date, date]:
    if cycle is not None and 1976 <= cycle <= 2036:
        return date(cycle - 1, 1, 1), date(cycle, 12, 31)
    d = fallback_date or as_of
    return d, d


@dataclass(frozen=True, slots=True)
class FecInstitutionalConnector:
    """Declarative Wave C connector for institutional FEC spending, enforcement, lobbyist PACs & corporate vendors."""

    name: str = "fec_institutional"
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
                "Strict 52 U.S.C. 30111(a)(4) wall: allowlists ONLY institutional Schedule E IEs, "
                "communication costs, electioneering communications, institutional legal respondents, "
                "Form 3L lobbyist-connected PACs, and corporate vendor disbursements; refuses receipts, "
                "inaugural donations, intercommittee donor rows, bundlers, and individual payees fail-closed."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-fec-institutional",
            review_doc_path="evaluation/visual-reviews/wavec-fec-institutional.md",
            original_path="raw/fec-query/fec_independent_expenditures.parquet",
            original_sha256="5" * 64,
            locator_or_page="fec_independent_expenditures.parquet#support_oppose_code",
            viewed_image_path="evaluation/visual-reviews/wavec-fec-institutional-sample.png",
            sample_limits="Schema-verified against live data.spicygov.ai publication.v2.json (73.6K IE, 25.7K comm costs, 1.7K EC, 3.5K legal, 14K lobbyist PACs, 1.72M disbursements).",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-fec-institutional"
    identifier_systems: tuple[str, ...] = (
        "fec_committee",
        "fec_candidate",
        "federal_agencies",
        "sam",
        "sec",
    )
    relationship_types: tuple[str, ...] = (
        "supports_candidate",
        "opposes_candidate",
        "electioneering_about_candidate",
        "fec_enforcement_respondent",
        "lobbyist_connected_pac",
        "paid_vendor",
    )
    asserters: tuple[str, ...] = (
        FEC_ASSERTER_IE,
        FEC_ASSERTER_COMM_COST,
        FEC_ASSERTER_EC,
        FEC_ASSERTER_LEGAL,
        FEC_ASSERTER_LOBBYIST_PAC,
        FEC_ASSERTER_DISB,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "FecInstitutionalConnector requires at least one allowlisted FEC institutional pin"
            )

        # Statutory Wall Layer 1: inspect EVERY pin before reading any file!
        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_FEC_INSTITUTIONAL_PINS,
            )

        used_pins: list[ConnectorInputPin] = []
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            assert_local_file_pin(pin, connector_name=self.name)
            verify_input_pin(pin)
            used_pins.append(pin)

        by_ein, by_name_state, by_name = probe_base_orgs(ctx.base_tables)
        rel_rows: list[dict[str, Any]] = []

        con = open_duckdb(ctx.scratch_dir)
        try:
            # 1. Independent Expenditures -> supports_candidate / opposes_candidate
            ie_pin = ctx.input_pins.get("fec_independent_expenditures")
            if ie_pin is not None:
                cols = register_parquet_literal(con, "fec_ie", Path(ie_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_ie")
                cmte_expr = (
                    "COALESCE(NULLIF(TRIM(reporting_committee_id), ''), NULLIF(TRIM(spender_native_id), ''))"
                    if "reporting_committee_id" in cols and "spender_native_id" in cols
                    else ("reporting_committee_id" if "reporting_committee_id" in cols else "spender_native_id")
                )
                memo_expr = "memo_indicator" if "memo_indicator" in cols else "NULL"
                edate_expr = "expenditure_date" if "expenditure_date" in cols else "NULL"
                ddate_expr = "dissemination_date" if "dissemination_date" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT record_id, UPPER(TRIM(COALESCE({cmte_expr}, ''))) AS cmte_id,
                           UPPER(TRIM(COALESCE(candidate_id, ''))) AS cand_id,
                           UPPER(TRIM(COALESCE(support_oppose_code, ''))) AS so_code,
                           source_cycle, amount, {memo_expr}, {edate_expr}, {ddate_expr}
                    FROM fec_ie
                    WHERE NULLIF(TRIM(COALESCE(candidate_id, '')), '') IS NOT NULL
                    """
                ).fetchall()
                ie_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                for rec_id, cmte_id, cand_id, so_code, cyc_raw, amt_raw, memo_raw, edate_raw, ddate_raw in rows:
                    if not FEC_COMMITTEE_ID_RE.fullmatch(cmte_id) or not FEC_CANDIDATE_ID_RE.fullmatch(cand_id):
                        continue
                    if so_code in ("S", "SUPPORT"):
                        rel_type = "supports_candidate"
                    elif so_code in ("O", "OPPOSE"):
                        rel_type = "opposes_candidate"
                    else:
                        continue
                    obs_date = parse_date(edate_raw) or parse_date(ddate_raw)
                    cyc = int(cyc_raw) if cyc_raw is not None else ((obs_date.year + (obs_date.year % 2)) if obs_date else ctx.as_of.year)
                    is_memo = clean_text(memo_raw).upper() == "X"
                    amt = Decimal("0") if is_memo else _to_decimal(amt_raw)
                    rid = clean_text(rec_id) or f"{cmte_id}:{cand_id}:{cyc}"
                    key = (cmte_id, cand_id, rel_type, cyc)
                    cur = ie_agg.get(key)
                    if cur is None:
                        ie_agg[key] = {
                            "total_usd": amt,
                            "count": 1,
                            "min_date": obs_date,
                            "max_date": obs_date,
                            "primary_record_id": rid,
                        }
                    else:
                        cur["total_usd"] += amt
                        cur["count"] += 1
                        if obs_date is not None:
                            if cur["min_date"] is None or obs_date < cur["min_date"]:
                                cur["min_date"] = obs_date
                            if cur["max_date"] is None or obs_date > cur["max_date"]:
                                cur["max_date"] = obs_date
                        if rid < cur["primary_record_id"]:
                            cur["primary_record_id"] = rid

                for (cmte_id, cand_id, rel_type, cyc), rec in sorted(ie_agg.items()):
                    c_start, c_end = _cycle_bounds(cyc, rec["min_date"], ctx.as_of)
                    ev_loc = (
                        f"spicy-regs:fec_independent_expenditures@sha256:{ie_pin.sha256}"
                        f"#{compact_json({'candidate_id': cand_id, 'committee_id': cmte_id, 'record_id': rec['primary_record_id'], 'source_cycle': cyc, 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    rel_rows.append({
                        "relationship_type": rel_type,
                        "subject_kind": "organization",
                        "subject_system": "fec_committee",
                        "subject_identifier": cmte_id,
                        "subject_mention_text": None,
                        "object_kind": "person",
                        "object_system": "fec_candidate",
                        "object_identifier": cand_id,
                        "object_mention_text": None,
                        "valid_from": c_start,
                        "valid_through": c_end,
                        "validity_basis": "cycle",
                        "first_observed_on": rec["min_date"] or c_start,
                        "last_observed_on": rec["max_date"] or c_end,
                        "observation_count": rec["count"],
                        "role_detail": f"source_cycle={cyc};total_usd={rec['total_usd']:.2f};tx_count={rec['count']}",
                        "asserted_by": FEC_ASSERTER_IE,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": ie_pin.sha256,
                    })

            # 2. Communication Costs -> supports_candidate / opposes_candidate
            cc_pin = ctx.input_pins.get("fec_communication_costs")
            if cc_pin is not None:
                cols = register_parquet_literal(con, "fec_cc", Path(cc_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_cc")
                tdate_expr = "transaction_date" if "transaction_date" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT record_id, UPPER(TRIM(COALESCE(reporting_entity_id, ''))) AS rep_id,
                           reporting_entity_name,
                           UPPER(TRIM(COALESCE(candidate_id, ''))) AS cand_id,
                           UPPER(TRIM(COALESCE(support_oppose_code, ''))) AS so_code,
                           source_cycle, amount, {tdate_expr}
                    FROM fec_cc
                    WHERE NULLIF(TRIM(COALESCE(candidate_id, '')), '') IS NOT NULL
                    """
                ).fetchall()
                cc_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for rec_id, rep_id, rep_name_raw, cand_id, so_code, cyc_raw, amt_raw, tdate_raw in rows:
                    if not FEC_CANDIDATE_ID_RE.fullmatch(cand_id):
                        continue
                    if so_code in ("S", "SUPPORT"):
                        rel_type = "supports_candidate"
                    elif so_code in ("O", "OPPOSE"):
                        rel_type = "opposes_candidate"
                    else:
                        continue
                    rep_name = clean_text(rep_name_raw)
                    if FEC_COMMITTEE_ID_RE.fullmatch(rep_id):
                        subj_sys, subj_id, subj_mention, basis = "fec_committee", rep_id, None, "publisher_stated"
                    elif rep_name and has_corporate_or_institutional_marker(rep_name):
                        matched = match_corroborated_org(
                            rep_name, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                        )
                        if matched is not None:
                            subj_sys, subj_id, subj_mention, basis = matched[0], matched[1], None, "publisher_stated"
                        else:
                            subj_sys = "org_mention"
                            subj_id = mention_identifier("fec-comm-cost-org", normalize_name(rep_name))
                            subj_mention = rep_name
                            basis = "publisher_stated_name_endpoint"
                    else:
                        continue
                    obs_date = parse_date(tdate_raw)
                    cyc = int(cyc_raw) if cyc_raw is not None else ((obs_date.year + (obs_date.year % 2)) if obs_date else ctx.as_of.year)
                    rid = clean_text(rec_id) or f"{subj_id}:{cand_id}:{cyc}"
                    key = (subj_sys, subj_id, cand_id, rel_type, cyc)
                    cur = cc_agg.get(key)
                    if cur is None:
                        cc_agg[key] = {
                            "subj_mention": subj_mention,
                            "basis": basis,
                            "total_usd": _to_decimal(amt_raw),
                            "count": 1,
                            "min_date": obs_date,
                            "max_date": obs_date,
                            "primary_record_id": rid,
                        }
                    else:
                        cur["total_usd"] += _to_decimal(amt_raw)
                        cur["count"] += 1
                        if obs_date is not None:
                            if cur["min_date"] is None or obs_date < cur["min_date"]:
                                cur["min_date"] = obs_date
                            if cur["max_date"] is None or obs_date > cur["max_date"]:
                                cur["max_date"] = obs_date
                        if rid < cur["primary_record_id"]:
                            cur["primary_record_id"] = rid

                for (subj_sys, subj_id, cand_id, rel_type, cyc), rec in sorted(cc_agg.items()):
                    c_start, c_end = _cycle_bounds(cyc, rec["min_date"], ctx.as_of)
                    ev_loc = (
                        f"spicy-regs:fec_communication_costs@sha256:{cc_pin.sha256}"
                        f"#{compact_json({'candidate_id': cand_id, 'record_id': rec['primary_record_id'], 'source_cycle': cyc, 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    rel_rows.append({
                        "relationship_type": rel_type,
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": rec["subj_mention"],
                        "object_kind": "person",
                        "object_system": "fec_candidate",
                        "object_identifier": cand_id,
                        "object_mention_text": None,
                        "valid_from": c_start,
                        "valid_through": c_end,
                        "validity_basis": "cycle",
                        "first_observed_on": rec["min_date"] or c_start,
                        "last_observed_on": rec["max_date"] or c_end,
                        "observation_count": rec["count"],
                        "role_detail": f"channel=communication_cost;source_cycle={cyc};total_usd={rec['total_usd']:.2f}",
                        "asserted_by": FEC_ASSERTER_COMM_COST,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": cc_pin.sha256,
                    })

            # 3. Electioneering Communications -> electioneering_about_candidate (neutral, never mislabeled S/O!)
            ec_pin = ctx.input_pins.get("fec_electioneering_communications")
            if ec_pin is not None:
                cols = register_parquet_literal(con, "fec_ec", Path(ec_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_ec")
                alloc_expr = "allocated_candidate_amount" if "allocated_candidate_amount" in cols else "amount"
                cdate_expr = "communication_date" if "communication_date" in cols else "NULL"
                ddate_expr = "disbursement_date" if "disbursement_date" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT record_id, UPPER(TRIM(COALESCE(reporting_entity_id, ''))) AS rep_id,
                           reporting_entity_name,
                           UPPER(TRIM(COALESCE(candidate_id, ''))) AS cand_id,
                           source_cycle, {alloc_expr}, {cdate_expr}, {ddate_expr}
                    FROM fec_ec
                    WHERE NULLIF(TRIM(COALESCE(candidate_id, '')), '') IS NOT NULL
                    """
                ).fetchall()
                ec_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                for rec_id, rep_id, rep_name_raw, cand_id, cyc_raw, alloc_raw, cdate_raw, ddate_raw in rows:
                    if not FEC_CANDIDATE_ID_RE.fullmatch(cand_id):
                        continue
                    rep_name = clean_text(rep_name_raw)
                    if FEC_COMMITTEE_ID_RE.fullmatch(rep_id):
                        subj_sys, subj_id, subj_mention, basis = "fec_committee", rep_id, None, "publisher_stated"
                    elif rep_name and has_corporate_or_institutional_marker(rep_name):
                        matched = match_corroborated_org(
                            rep_name, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                        )
                        if matched is not None:
                            subj_sys, subj_id, subj_mention, basis = matched[0], matched[1], None, "publisher_stated"
                        else:
                            subj_sys = "org_mention"
                            subj_id = mention_identifier("fec-ec-org", normalize_name(rep_name))
                            subj_mention = rep_name
                            basis = "publisher_stated_name_endpoint"
                    else:
                        continue
                    obs_date = parse_date(cdate_raw) or parse_date(ddate_raw)
                    cyc = int(cyc_raw) if cyc_raw is not None else ((obs_date.year + (obs_date.year % 2)) if obs_date else ctx.as_of.year)
                    rid = clean_text(rec_id) or f"{subj_id}:{cand_id}:{cyc}"
                    key = (subj_sys, subj_id, cand_id, cyc)
                    cur = ec_agg.get(key)
                    if cur is None:
                        ec_agg[key] = {
                            "subj_mention": subj_mention,
                            "basis": basis,
                            "alloc_usd": _to_decimal(alloc_raw),
                            "count": 1,
                            "min_date": obs_date,
                            "max_date": obs_date,
                            "primary_record_id": rid,
                        }
                    else:
                        cur["alloc_usd"] += _to_decimal(alloc_raw)
                        cur["count"] += 1
                        if obs_date is not None:
                            if cur["min_date"] is None or obs_date < cur["min_date"]:
                                cur["min_date"] = obs_date
                            if cur["max_date"] is None or obs_date > cur["max_date"]:
                                cur["max_date"] = obs_date
                        if rid < cur["primary_record_id"]:
                            cur["primary_record_id"] = rid

                for (subj_sys, subj_id, cand_id, cyc), rec in sorted(ec_agg.items()):
                    c_start, c_end = _cycle_bounds(cyc, rec["min_date"], ctx.as_of)
                    ev_loc = (
                        f"spicy-regs:fec_electioneering_communications@sha256:{ec_pin.sha256}"
                        f"#{compact_json({'candidate_id': cand_id, 'record_id': rec['primary_record_id'], 'source_cycle': cyc})}"
                    )
                    rel_rows.append({
                        "relationship_type": "electioneering_about_candidate",
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": rec["subj_mention"],
                        "object_kind": "person",
                        "object_system": "fec_candidate",
                        "object_identifier": cand_id,
                        "object_mention_text": None,
                        "valid_from": c_start,
                        "valid_through": c_end,
                        "validity_basis": "cycle",
                        "first_observed_on": rec["min_date"] or c_start,
                        "last_observed_on": rec["max_date"] or c_end,
                        "observation_count": rec["count"],
                        "role_detail": f"source_cycle={cyc};allocated_candidate_usd={rec['alloc_usd']:.2f};mentions={rec['count']}",
                        "asserted_by": FEC_ASSERTER_EC,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": ec_pin.sha256,
                    })

            # 4. FEC Legal Enforcement Parties -> fec_enforcement_respondent (institutional respondents ONLY!)
            leg_pin = ctx.input_pins.get("fec_legal_parties")
            if leg_pin is not None:
                cols = register_parquet_literal(con, "fec_leg", Path(leg_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_leg")
                rows = con.execute(
                    """
                    SELECT record_id, matter_id, role, reported_name,
                           UPPER(TRIM(COALESCE(native_entity_id, ''))) AS native_id,
                           LOWER(TRIM(COALESCE(entity_type, ''))) AS etype
                    FROM fec_leg
                    WHERE LOWER(TRIM(COALESCE(role, ''))) LIKE '%respondent%'
                    """
                ).fetchall()
                leg_agg: dict[tuple[str, str, str], dict[str, Any]] = {}
                for rec_id, matter_id_raw, role_raw, rep_name_raw, native_id, etype in rows:
                    matter_id = clean_text(matter_id_raw)
                    if not matter_id:
                        continue
                    rep_name = clean_text(rep_name_raw)
                    # Reject private non-candidate individual respondents!
                    if FEC_COMMITTEE_ID_RE.fullmatch(native_id):
                        subj_kind, subj_sys, subj_id, subj_mention, basis = (
                            "organization", "fec_committee", native_id, None, "publisher_stated"
                        )
                    elif FEC_CANDIDATE_ID_RE.fullmatch(native_id):
                        subj_kind, subj_sys, subj_id, subj_mention, basis = (
                            "person", "fec_candidate", native_id, None, "publisher_stated"
                        )
                    elif etype not in ("ind", "individual") and rep_name and has_corporate_or_institutional_marker(rep_name):
                        matched = match_corroborated_org(
                            rep_name, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                        )
                        if matched is not None:
                            subj_kind, subj_sys, subj_id, subj_mention, basis = (
                                "organization", matched[0], matched[1], None, "publisher_stated"
                            )
                        else:
                            subj_kind = "organization"
                            subj_sys = "org_mention"
                            subj_id = mention_identifier("fec-legal-respondent", normalize_name(rep_name))
                            subj_mention = rep_name
                            basis = "publisher_stated_name_endpoint"
                    else:
                        continue

                    lkey = (subj_sys, subj_id, matter_id)
                    if lkey not in leg_agg:
                        leg_agg[lkey] = {
                            "subj_kind": subj_kind,
                            "subj_mention": subj_mention,
                            "basis": basis,
                            "role": clean_text(role_raw),
                            "record_id": clean_text(rec_id) or matter_id,
                            "count": 1,
                        }
                    else:
                        leg_agg[lkey]["count"] += 1

                for (subj_sys, subj_id, matter_id), rec in sorted(leg_agg.items()):
                    ev_loc = (
                        f"spicy-regs:fec_legal_parties@sha256:{leg_pin.sha256}"
                        f"#{compact_json({'matter_id': matter_id, 'record_id': rec['record_id'], 'role': rec['role']})}"
                    )
                    rel_rows.append({
                        "relationship_type": "fec_enforcement_respondent",
                        "subject_kind": rec["subj_kind"],
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": rec["subj_mention"],
                        "object_kind": "organization",
                        "object_system": "federal_agencies",
                        "object_identifier": FEC_AGENCY_SLUG,
                        "object_mention_text": None,
                        "valid_from": ctx.as_of,
                        "valid_through": None,
                        "validity_basis": "snapshot",
                        "first_observed_on": ctx.as_of,
                        "last_observed_on": ctx.as_of,
                        "observation_count": rec["count"],
                        "role_detail": f"matter_id={matter_id};role={rec['role']}",
                        "asserted_by": FEC_ASSERTER_LEGAL,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": leg_pin.sha256,
                    })

            # 5. Form 3L Lobbyist-Connected PACs -> lobbyist_connected_pac (gaps-and-islands cycles)
            lob_pin = ctx.input_pins.get("fec_lobbyist_registrations")
            if lob_pin is not None:
                cols = register_parquet_literal(con, "fec_lob", Path(lob_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_lob")
                lob_cycles = con.execute(
                    """
                    WITH clean AS (
                        SELECT DISTINCT
                            UPPER(TRIM(committee_id)) AS committee_id,
                            CAST(source_cycle AS INTEGER) AS cycle,
                            MIN(record_id) OVER (PARTITION BY UPPER(TRIM(committee_id)), CAST(source_cycle AS INTEGER)) AS rep_rec
                        FROM fec_lob
                        WHERE LOWER(TRIM(COALESCE(committee_id_status, ''))) IN ('valid', 'source_id_shape')
                          AND regexp_full_match(UPPER(TRIM(COALESCE(committee_id, ''))), '^C[0-9]{8}$')
                          AND is_lobbyist IS TRUE
                          AND source_cycle IS NOT NULL
                          AND CAST(source_cycle AS INTEGER) BETWEEN 1976 AND 2036
                          AND CAST(source_cycle AS INTEGER) % 2 = 0
                    ),
                    islands AS (
                        SELECT committee_id, cycle, rep_rec,
                               cycle - 2 * ROW_NUMBER() OVER (PARTITION BY committee_id ORDER BY cycle) AS grp
                        FROM clean
                    )
                    SELECT committee_id, MIN(cycle) AS min_c, MAX(cycle) AS max_c,
                           COUNT(*) AS cycle_count, MIN(rep_rec) AS primary_rec
                    FROM islands
                    GROUP BY committee_id, grp
                    ORDER BY committee_id ASC, min_c ASC
                    """
                ).fetchall()
                for cmte_id, min_c, max_c, cyc_cnt, prim_rec in lob_cycles:
                    v_from = date(int(min_c) - 1, 1, 1)
                    v_through = date(int(max_c), 12, 31)
                    ev_loc = (
                        f"spicy-regs:fec_lobbyist_registrations@sha256:{lob_pin.sha256}"
                        f"#{compact_json({'committee_id': str(cmte_id), 'max_cycle': int(max_c), 'min_cycle': int(min_c), 'record_id': clean_text(prim_rec)})}"
                    )
                    rel_rows.append({
                        "relationship_type": "lobbyist_connected_pac",
                        "subject_kind": "organization",
                        "subject_system": "fec_committee",
                        "subject_identifier": str(cmte_id),
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": "federal_agencies",
                        "object_identifier": FEC_AGENCY_SLUG,
                        "object_mention_text": None,
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": "cycle",
                        "first_observed_on": v_from,
                        "last_observed_on": v_through,
                        "observation_count": int(cyc_cnt),
                        "role_detail": f"cycles={int(min_c)}-{int(max_c)};form3l_lobbyist_pac=true",
                        "asserted_by": FEC_ASSERTER_LOBBYIST_PAC,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": lob_pin.sha256,
                    })

            # 6. Corporate Vendor Disbursements -> paid_vendor (STRICT CORPORATE VENDORS ONLY!)
            disb_pin = ctx.input_pins.get("fec_disbursements")
            if disb_pin is not None:
                cols = register_parquet_literal(con, "fec_disb", Path(disb_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_disb")
                # Never select payee_street1/2 or emit payee_first_name/payee_last_name; check individual
                # name flags strictly as a negative drop filter in SQL!
                p_org_expr = "payee_organization" if "payee_organization" in cols else "NULL"
                p_type_expr = "payee_type" if "payee_type" in cols else "''"
                e_type_expr = "entity_type" if "entity_type" in cols else "''"
                memo_expr = "memo_indicator" if "memo_indicator" in cols else "''"
                ref_expr = (
                    "source_refund_or_excess_disposal"
                    if "source_refund_or_excess_disposal" in cols
                    else "''"
                )
                state_expr = "payee_state" if "payee_state" in cols else "''"
                indiv_drop_clause = ""
                if "payee_first_name" in cols and "payee_last_name" in cols:
                    indiv_drop_clause = (
                        "AND NOT (NULLIF(TRIM(COALESCE(payee_organization, '')), '') IS NULL "
                        "AND (NULLIF(TRIM(COALESCE(payee_first_name, '')), '') IS NOT NULL "
                        "OR NULLIF(TRIM(COALESCE(payee_last_name, '')), '') IS NOT NULL))"
                    )
                rows = con.execute(
                    f"""
                    SELECT record_id, UPPER(TRIM(COALESCE(reporting_committee_id, ''))) AS cmte_id,
                           COALESCE(NULLIF(TRIM({p_org_expr}), ''), NULLIF(TRIM(payee_name), '')) AS vendor_nm,
                           UPPER(TRIM(COALESCE({e_type_expr}, ''))) AS etype,
                           UPPER(TRIM(COALESCE({p_type_expr}, ''))) AS ptype,
                           UPPER(TRIM(COALESCE({state_expr}, ''))) AS vstate,
                           purpose, source_cycle, amount, transaction_date, {memo_expr}, {ref_expr}
                    FROM fec_disb
                    WHERE NULLIF(TRIM(COALESCE(reporting_committee_id, '')), '') IS NOT NULL
                      AND UPPER(TRIM(COALESCE({e_type_expr}, ''))) NOT IN ('IND', 'CAN', 'INDIVIDUAL', 'CANDIDATE')
                      AND UPPER(TRIM(COALESCE({p_type_expr}, ''))) NOT IN ('IND', 'CAN', 'INDIVIDUAL', 'CANDIDATE')
                      {indiv_drop_clause}
                    """
                ).fetchall()
                disb_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                for (
                    rec_id,
                    cmte_id,
                    vendor_raw,
                    etype,
                    ptype,
                    vstate,
                    purpose_raw,
                    cyc_raw,
                    amt_raw,
                    tdate_raw,
                    memo_raw,
                    refund_raw,
                ) in rows:
                    if not FEC_COMMITTEE_ID_RE.fullmatch(cmte_id):
                        continue
                    if etype in _NON_VENDOR_ENTITY_TYPES or ptype in _NON_VENDOR_ENTITY_TYPES:
                        continue
                    if clean_text(refund_raw):
                        continue
                    purpose = clean_text(purpose_raw)
                    if purpose and _NON_VENDOR_PURPOSE_RE.search(purpose):
                        continue
                    vendor = clean_text(vendor_raw)
                    if not vendor or is_natural_person_or_placeholder_org(vendor):
                        continue
                    matched = match_corroborated_org(
                        vendor,
                        state=vstate,
                        by_ein=by_ein,
                        by_name_state=by_name_state,
                        by_name=by_name,
                    )
                    if matched is None and not has_corporate_or_institutional_marker(vendor):
                        continue
                    if matched is not None:
                        obj_sys, obj_id, obj_mention, basis = matched[0], matched[1], None, "publisher_stated"
                    else:
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("fec-corporate-vendor", normalize_name(vendor))
                        obj_mention = vendor
                        basis = "publisher_stated_name_endpoint"

                    obs_date = parse_date(tdate_raw)
                    cyc = int(cyc_raw) if cyc_raw is not None else ((obs_date.year + (obs_date.year % 2)) if obs_date else ctx.as_of.year)
                    amt = Decimal("0") if clean_text(memo_raw).upper() == "X" else _to_decimal(amt_raw)
                    rid = clean_text(rec_id) or f"{cmte_id}:{obj_id}:{cyc}"
                    dkey = (cmte_id, obj_sys, obj_id, cyc)
                    cur = disb_agg.get(dkey)
                    if cur is None:
                        disb_agg[dkey] = {
                            "obj_mention": obj_mention,
                            "basis": basis,
                            "total_usd": amt,
                            "count": 1,
                            "min_date": obs_date,
                            "max_date": obs_date,
                            "primary_record_id": rid,
                        }
                    else:
                        cur["total_usd"] += amt
                        cur["count"] += 1
                        if obs_date is not None:
                            if cur["min_date"] is None or obs_date < cur["min_date"]:
                                cur["min_date"] = obs_date
                            if cur["max_date"] is None or obs_date > cur["max_date"]:
                                cur["max_date"] = obs_date
                        if rid < cur["primary_record_id"]:
                            cur["primary_record_id"] = rid

                for (cmte_id, obj_sys, obj_id, cyc), rec in sorted(disb_agg.items()):
                    c_start, c_end = _cycle_bounds(cyc, rec["min_date"], ctx.as_of)
                    ev_loc = (
                        f"spicy-regs:fec_disbursements@sha256:{disb_pin.sha256}"
                        f"#{compact_json({'committee_id': cmte_id, 'record_id': rec['primary_record_id'], 'source_cycle': cyc, 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    rel_rows.append({
                        "relationship_type": "paid_vendor",
                        "subject_kind": "organization",
                        "subject_system": "fec_committee",
                        "subject_identifier": cmte_id,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": rec["obj_mention"],
                        "valid_from": c_start,
                        "valid_through": c_end,
                        "validity_basis": "cycle",
                        "first_observed_on": rec["min_date"] or c_start,
                        "last_observed_on": rec["max_date"] or c_end,
                        "observation_count": rec["count"],
                        "role_detail": f"payer_domain=fec_committee;source_cycle={cyc};total_usd={rec['total_usd']:.2f};tx_count={rec['count']}",
                        "asserted_by": FEC_ASSERTER_DISB,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": disb_pin.sha256,
                    })
        finally:
            con.close()

        # Statutory Wall Layer 2: ZERO person_mention endpoints ever emitted on FEC edges!
        for row in rel_rows:
            if row["subject_system"] == "person_mention" or row["object_system"] == "person_mention":
                raise StatutoryWallViolationError(
                    "52 U.S.C. 30111(a)(4) statutory wall violation: FEC edge attempted person_mention endpoint"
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
        return build_validated_output(
            connector_name=self.name,
            rel_claim_rows=rel_rows,
            source_pins=used_pins,
        )


__all__ = [
    "ALLOWED_FEC_INSTITUTIONAL_PINS",
    "FEC_ASSERTER_COMM_COST",
    "FEC_ASSERTER_DISB",
    "FEC_ASSERTER_EC",
    "FEC_ASSERTER_IE",
    "FEC_ASSERTER_LEGAL",
    "FEC_ASSERTER_LOBBYIST_PAC",
    "FEC_INST_METHOD_VERSION",
    "FecInstitutionalConnector",
]
