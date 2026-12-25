"""Wave C connector for Institutional FEC Campaign & Enforcement Edges (52 U.S.C. 30111(a)(4) Walled).

Consumes STRICTLY allowlisted institutional FEC tables from ``spicygov:fec-query``:
- ``fec_independent_expenditures`` (73.6K rows -> ``supports_candidate`` / ``opposes_candidate``)
- ``fec_communication_costs`` (25.7K rows -> ``supports_candidate`` / ``opposes_candidate``)
- ``fec_electioneering_communications`` (1.7K rows -> ``electioneering_about_candidate``)
- ``fec_legal_parties`` (3.5K rows -> ``fec_enforcement_respondent``)
- ``fec_lobbyist_registrations`` (14.0K rows -> ``lobbyist_connected_pac``)
- ``fec_disbursements`` (1.72M rows -> corporate vendor ``paid_vendor`` ONLY)

HARD STATUTORY, SCALE & DEDUP INVARIANTS:
1. **52 U.S.C. 30111(a)(4) & 5 U.S.C. 13107:** Refuses receipts, inaugural donations,
   intercommittee donor rows, bundled contributions, Schedule A, and all disclosure tables.
2. **VECTORIZED DUCKDB AGGREGATION (P0-6):** Pushes 1.72M ``fec_disbursements`` and
   ``fec_independent_expenditures`` filters & ``GROUP BY`` directly into DuckDB SQL.
3. **CLEAN ROW FILTERS (P0-5):** Parses boolean/string refund flags safely (never treating
   ``False`` as truthy!) and skips ``memo_indicator == 'X'`` and ``amount <= 0`` BEFORE
   aggregation so zero-dollar memo/void/refund edges are never emitted.
4. **EXACT PK & SIGNATURE SAFETY (P0-3 / P1-3 / P1-4 / P1-7):** Uses RefSpec
   ``^[HSP][0-9][A-Z0-9]{2}[0-9]{5}$``, restricts spine matching to ``allowed_systems``,
   aggregates repeat ``fec_legal_parties`` matters into one row per ``(subject, valid_from)``,
   and guards against self-loops.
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
    is_truthy_flag,
    match_corroborated_org,
    open_duckdb,
    parse_date,
    probe_base_orgs,
    register_parquet_literal,
)
from spicyentities.names import normalize_name, normalized_sql
from spicyentities.relationships import mention_identifier

FEC_INST_METHOD_VERSION = "fec-institutional-connector@1.0"
FEC_AGENCY_SLUG = "federal-election-commission"

FEC_ASSERTER_IE = "fec:independent-expenditures"
FEC_ASSERTER_COMM_COST = "fec:communication-costs"
FEC_ASSERTER_EC = "fec:electioneering-communications"
FEC_ASSERTER_LEGAL = "fec:legal-enforcement"
FEC_ASSERTER_LOBBYIST_PAC = "fec:lobbyist-pacs"
FEC_ASSERTER_DISB = "fec:corporate-disbursements"

ALLOWED_FEC_SPINE_SYSTEMS: frozenset[str] = frozenset({"sam", "sec"})
ALLOWED_FEC_VENDOR_SPINE_SYSTEMS: frozenset[str] = frozenset({"sam", "sec", "ipeds_unitid", "ror"})
ALLOWED_FEC_INSTITUTIONAL_PINS: frozenset[str] = frozenset({
    "fec_independent_expenditures",
    "fec_communication_costs",
    "fec_electioneering_communications",
    "fec_legal_parties",
    "fec_lobbyist_registrations",
    "fec_disbursements",
})

FEC_COMMITTEE_ID_RE = re.compile(r"^C[0-9]{8}$")
# P1-4: Exact RefSpec fec-candidate-id grammar!
FEC_CANDIDATE_ID_RE = re.compile(r"^[HSP][0-9][A-Z0-9]{2}[0-9]{5}$")
_NON_VENDOR_ENTITY_TYPES: frozenset[str] = frozenset({"IND", "CAN", "INDIVIDUAL", "CANDIDATE"})
_NON_VENDOR_PURPOSE_RE = re.compile(
    r"(?i)\b(payroll|salary|salaries|wages|stipend|refund|reimbursement|contribution|transfer|"
    r"per\s+diem|mileage|petty\s+cash|loan\s+repayment|health\s+insurance\s+reimbursement)\b"
)
_NON_VENDOR_PURPOSE_SQL_RE = (
    r"(?i)\b(payroll|salary|salaries|wages|stipend|refund|reimbursement|contribution|transfer|"
    r"per\s+diem|mileage|petty\s+cash|loan\s+repayment)\b"
)
_FALSE_FLAG_SQL = "('', 'false', '0', 'n', 'no', 'none', 'null', 'f')"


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
            original_path="raw/fec-bulk/2024/independent_expenditure_2024.csv",
            original_sha256="23ac08e7bbab001eece387ca1d3b7ac7783cede449974c93db82d39065cc6846",
            locator_or_page="independent_expenditure_2024.csv#L1-L5;oppexp26.zip#L1-L10000;lobbyist.csv#L1-L3",
            viewed_image_path="artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-fec-institutional-sample.png",
            sample_limits="Bounded visual sample of retained FEC bulk independent_expenditure_2024.csv (19.5 MB), oppexp26.zip (first 10,000 rows of 45.0 MB), Form 3L lobbyist.csv (2.0 MB), and MUR 4307 PDF; raw CommunicationCosts/ElectioneeringComm bulk CSVs absent locally (documented gap); zero 52 U.S.C. 30111(a)(4) donor tables touched.",
            disposition="valid",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-fec-institutional"
    identifier_systems: tuple[str, ...] = (
        "fec_committee",
        "fec_candidate",
        "federal_agencies",
        "sam",
        "sec",
        "ipeds_unitid",
        "ror",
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

        by_ein, by_name_state, _ = probe_base_orgs(
            ctx.base_tables,
            allowed_systems=ALLOWED_FEC_SPINE_SYSTEMS | ALLOWED_FEC_VENDOR_SPINE_SYSTEMS,
            include_ein=False,
            scratch_dir=ctx.scratch_dir,
        )
        rel_rows: list[dict[str, Any]] = []

        con = open_duckdb(ctx.scratch_dir)
        try:
            # 1. Independent Expenditures (DuckDB GROUP BY + pre-aggregation memo/amount>0 filter, P0-5/P0-6)
            ie_pin = ctx.input_pins.get("fec_independent_expenditures")
            if ie_pin is not None:
                cols = register_parquet_literal(con, "fec_ie", Path(ie_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_ie")
                cmte_e = (
                    "COALESCE(NULLIF(UPPER(TRIM(CAST(reporting_committee_id AS VARCHAR))), ''), "
                    "NULLIF(UPPER(TRIM(CAST(spender_native_id AS VARCHAR))), ''))"
                    if "reporting_committee_id" in cols and "spender_native_id" in cols
                    else ("UPPER(TRIM(CAST(reporting_committee_id AS VARCHAR)))" if "reporting_committee_id" in cols else "UPPER(TRIM(CAST(spender_native_id AS VARCHAR)))")
                )
                memo_e = "UPPER(TRIM(COALESCE(CAST(memo_indicator AS VARCHAR), '')))" if "memo_indicator" in cols else "''"
                edate_e = "TRY_CAST(expenditure_date AS DATE)" if "expenditure_date" in cols else "NULL"
                ddate_e = "TRY_CAST(dissemination_date AS DATE)" if "dissemination_date" in cols else "NULL"
                ie_rows = con.execute(
                    f"""
                    WITH clean AS (
                        SELECT
                            TRIM(CAST(record_id AS VARCHAR)) AS record_id,
                            {cmte_e} AS cmte_id,
                            UPPER(TRIM(CAST(candidate_id AS VARCHAR))) AS cand_id,
                            CASE
                                WHEN UPPER(TRIM(COALESCE(CAST(support_oppose_code AS VARCHAR), ''))) IN ('S', 'SUPPORT') THEN 'supports_candidate'
                                WHEN UPPER(TRIM(COALESCE(CAST(support_oppose_code AS VARCHAR), ''))) IN ('O', 'OPPOSE') THEN 'opposes_candidate'
                                ELSE NULL
                            END AS rel_type,
                            COALESCE(TRY_CAST(source_cycle AS INTEGER),
                                     EXTRACT(YEAR FROM COALESCE({edate_e}, {ddate_e}, DATE '{ctx.as_of.isoformat()}'))::INTEGER
                                     + (EXTRACT(YEAR FROM COALESCE({edate_e}, {ddate_e}, DATE '{ctx.as_of.isoformat()}'))::INTEGER % 2)) AS cyc,
                            TRY_CAST(amount AS DECIMAL(18,2)) AS amt,
                            COALESCE({edate_e}, {ddate_e}) AS obs_date
                        FROM fec_ie
                        WHERE {memo_e} <> 'X'
                          AND COALESCE(TRY_CAST(amount AS DECIMAL(18,2)), 0) > 0
                          AND regexp_full_match(COALESCE({cmte_e}, ''), '^C[0-9]{{8}}$')
                          AND regexp_full_match(UPPER(TRIM(COALESCE(CAST(candidate_id AS VARCHAR), ''))), '^[HSP][0-9][A-Z0-9]{{2}}[0-9]{{5}}$')
                    )
                    SELECT cmte_id, cand_id, rel_type, cyc,
                           SUM(amt) AS total_usd,
                           COUNT(*) AS tx_count,
                           MIN(obs_date) AS min_date,
                           MAX(obs_date) AS max_date,
                           MIN(record_id) AS primary_rec_id
                    FROM clean
                    WHERE rel_type IS NOT NULL
                    GROUP BY cmte_id, cand_id, rel_type, cyc
                    ORDER BY cmte_id ASC, cand_id ASC, rel_type ASC, cyc ASC
                    """
                ).fetchall()
                for cmte_id, cand_id, rel_type, cyc, total_usd, tx_cnt, min_d, max_d, prim_rid in ie_rows:
                    c_start, c_end = _cycle_bounds(int(cyc), min_d, ctx.as_of)
                    tot_dec = _to_decimal(total_usd)
                    ev_loc = (
                        f"spicy-regs:fec_independent_expenditures@sha256:{ie_pin.sha256}"
                        f"#{compact_json({'candidate_id': str(cand_id), 'committee_id': str(cmte_id), 'record_id': str(prim_rid), 'source_cycle': int(cyc), 'total_usd': str(tot_dec.quantize(Decimal('0.01')))})}"
                    )
                    rel_rows.append({
                        "relationship_type": str(rel_type),
                        "subject_kind": "organization",
                        "subject_system": "fec_committee",
                        "subject_identifier": str(cmte_id),
                        "subject_mention_text": None,
                        "object_kind": "person",
                        "object_system": "fec_candidate",
                        "object_identifier": str(cand_id),
                        "object_mention_text": None,
                        "valid_from": c_start,
                        "valid_through": c_end,
                        "validity_basis": "cycle",
                        "first_observed_on": min_d or c_start,
                        "last_observed_on": max_d or c_end,
                        "observation_count": int(tx_cnt),
                        "role_detail": f"source_cycle={int(cyc)};total_usd={tot_dec:.2f};tx_count={int(tx_cnt)}",
                        "asserted_by": FEC_ASSERTER_IE,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": ie_pin.sha256,
                    })

            # 2. Communication Costs -> supports_candidate / opposes_candidate (skip amount <= 0 before agg!)
            cc_pin = ctx.input_pins.get("fec_communication_costs")
            if cc_pin is not None:
                cols = register_parquet_literal(con, "fec_cc", Path(cc_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_cc")
                tdate_e = "transaction_date" if "transaction_date" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT record_id, UPPER(TRIM(COALESCE(CAST(reporting_entity_id AS VARCHAR), ''))) AS rep_id,
                           reporting_entity_name,
                           UPPER(TRIM(COALESCE(CAST(candidate_id AS VARCHAR), ''))) AS cand_id,
                           UPPER(TRIM(COALESCE(CAST(support_oppose_code AS VARCHAR), ''))) AS so_code,
                           source_cycle, amount, {tdate_e}
                    FROM fec_cc
                    WHERE COALESCE(TRY_CAST(amount AS DECIMAL(18,2)), 0) > 0
                      AND regexp_full_match(UPPER(TRIM(COALESCE(CAST(candidate_id AS VARCHAR), ''))), '^[HSP][0-9][A-Z0-9]{{2}}[0-9]{{5}}$')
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
                    amt = _to_decimal(amt_raw)
                    if amt <= 0:
                        continue
                    rep_name = clean_text(rep_name_raw)
                    if FEC_COMMITTEE_ID_RE.fullmatch(rep_id):
                        subj_sys, subj_id, subj_mention, basis = "fec_committee", rep_id, None, "publisher_stated"
                    elif rep_name and has_corporate_or_institutional_marker(rep_name):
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

            # 3. Electioneering Communications -> electioneering_about_candidate (amount > 0 before agg!)
            ec_pin = ctx.input_pins.get("fec_electioneering_communications")
            if ec_pin is not None:
                cols = register_parquet_literal(con, "fec_ec", Path(ec_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_ec")
                alloc_e = "allocated_candidate_amount" if "allocated_candidate_amount" in cols else "amount"
                cdate_e = "communication_date" if "communication_date" in cols else "NULL"
                ddate_e = "disbursement_date" if "disbursement_date" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT record_id, UPPER(TRIM(COALESCE(CAST(reporting_entity_id AS VARCHAR), ''))) AS rep_id,
                           reporting_entity_name,
                           UPPER(TRIM(COALESCE(CAST(candidate_id AS VARCHAR), ''))) AS cand_id,
                           source_cycle, {alloc_e}, {cdate_e}, {ddate_e}
                    FROM fec_ec
                    WHERE COALESCE(TRY_CAST({alloc_e} AS DECIMAL(18,2)), 0) > 0
                      AND regexp_full_match(UPPER(TRIM(COALESCE(CAST(candidate_id AS VARCHAR), ''))), '^[HSP][0-9][A-Z0-9]{{2}}[0-9]{{5}}$')
                    """
                ).fetchall()
                ec_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                for rec_id, rep_id, rep_name_raw, cand_id, cyc_raw, alloc_raw, cdate_raw, ddate_raw in rows:
                    if not FEC_CANDIDATE_ID_RE.fullmatch(cand_id):
                        continue
                    alloc_amt = _to_decimal(alloc_raw)
                    if alloc_amt <= 0:
                        continue
                    rep_name = clean_text(rep_name_raw)
                    if FEC_COMMITTEE_ID_RE.fullmatch(rep_id):
                        subj_sys, subj_id, subj_mention, basis = "fec_committee", rep_id, None, "publisher_stated"
                    elif rep_name and has_corporate_or_institutional_marker(rep_name):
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
                            "alloc_usd": alloc_amt,
                            "count": 1,
                            "min_date": obs_date,
                            "max_date": obs_date,
                            "primary_record_id": rid,
                        }
                    else:
                        cur["alloc_usd"] += alloc_amt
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

            # 4. FEC Legal Enforcement Parties -> fec_enforcement_respondent (P1-3 exact PK per (subj, valid_from)!)
            leg_pin = ctx.input_pins.get("fec_legal_parties")
            if leg_pin is not None:
                cols = register_parquet_literal(con, "fec_leg", Path(leg_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_leg")
                rows = con.execute(
                    """
                    SELECT record_id, matter_id, role, reported_name,
                           UPPER(TRIM(COALESCE(CAST(native_entity_id AS VARCHAR), ''))) AS native_id,
                           LOWER(TRIM(COALESCE(CAST(entity_type AS VARCHAR), ''))) AS etype
                    FROM fec_leg
                    WHERE LOWER(TRIM(COALESCE(CAST(role AS VARCHAR), ''))) LIKE '%respondent%'
                    """
                ).fetchall()
                # P1-3: Aggregate repeat matters on the same respondent into ONE PK row (valid_from = ctx.as_of)!
                leg_agg: dict[tuple[str, str], dict[str, Any]] = {}
                for rec_id, matter_id_raw, role_raw, rep_name_raw, native_id, etype in rows:
                    matter_id = clean_text(matter_id_raw)
                    if not matter_id:
                        continue
                    rep_name = clean_text(rep_name_raw)
                    if FEC_COMMITTEE_ID_RE.fullmatch(native_id):
                        subj_kind, subj_sys, subj_id, subj_mention, basis = (
                            "organization", "fec_committee", native_id, None, "publisher_stated"
                        )
                    elif FEC_CANDIDATE_ID_RE.fullmatch(native_id):
                        subj_kind, subj_sys, subj_id, subj_mention, basis = (
                            "person", "fec_candidate", native_id, None, "publisher_stated"
                        )
                    elif etype not in ("ind", "individual") and rep_name and has_corporate_or_institutional_marker(rep_name):
                        subj_kind = "organization"
                        subj_sys = "org_mention"
                        subj_id = mention_identifier("fec-legal-respondent", normalize_name(rep_name))
                        subj_mention = rep_name
                        basis = "publisher_stated_name_endpoint"
                    else:
                        continue

                    lkey = (subj_sys, subj_id)
                    rid = clean_text(rec_id) or matter_id
                    role_str = clean_text(role_raw)
                    cur = leg_agg.get(lkey)
                    if cur is None:
                        leg_agg[lkey] = {
                            "subj_kind": subj_kind,
                            "subj_mention": subj_mention,
                            "basis": basis,
                            "roles": {role_str} if role_str else set(),
                            "matters": {matter_id},
                            "primary_matter": matter_id,
                            "primary_record_id": rid,
                            "count": 1,
                        }
                    else:
                        cur["count"] += 1
                        cur["matters"].add(matter_id)
                        if role_str:
                            cur["roles"].add(role_str)
                        if matter_id < cur["primary_matter"]:
                            cur["primary_matter"] = matter_id
                            cur["primary_record_id"] = rid

                for (subj_sys, subj_id), rec in sorted(leg_agg.items()):
                    matters_sorted = sorted(rec["matters"])
                    ev_loc = (
                        f"spicy-regs:fec_legal_parties@sha256:{leg_pin.sha256}"
                        f"#{compact_json({'matter_count': len(matters_sorted), 'matter_id': rec['primary_matter'], 'record_id': rec['primary_record_id']})}"
                    )
                    detail = (
                        f"matter_count={len(matters_sorted)};"
                        f"matter_ids={','.join(matters_sorted[:6])};"
                        f"roles={','.join(sorted(rec['roles'])[:3])}"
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
                        "role_detail": detail,
                        "asserted_by": FEC_ASSERTER_LEGAL,
                        "method_version": FEC_INST_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": leg_pin.sha256,
                    })

            # 5. Form 3L Lobbyist-Connected PACs -> lobbyist_connected_pac
            lob_pin = ctx.input_pins.get("fec_lobbyist_registrations")
            if lob_pin is not None:
                cols = register_parquet_literal(con, "fec_lob", Path(lob_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_lob")
                lob_cycles = con.execute(
                    """
                    WITH clean AS (
                        SELECT DISTINCT
                            UPPER(TRIM(CAST(committee_id AS VARCHAR))) AS committee_id,
                            CAST(source_cycle AS INTEGER) AS cycle,
                            MIN(TRIM(CAST(record_id AS VARCHAR))) OVER (PARTITION BY UPPER(TRIM(CAST(committee_id AS VARCHAR))), CAST(source_cycle AS INTEGER)) AS rep_rec
                        FROM fec_lob
                        WHERE LOWER(TRIM(COALESCE(CAST(committee_id_status AS VARCHAR), ''))) IN ('valid', 'source_id_shape')
                          AND regexp_full_match(UPPER(TRIM(COALESCE(CAST(committee_id AS VARCHAR), ''))), '^C[0-9]{8}$')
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

            # 6. Corporate Vendor Disbursements (DuckDB SQL pushdown + P0-5 boolean refund & memo/amount>0!)
            disb_pin = ctx.input_pins.get("fec_disbursements")
            if disb_pin is not None:
                cols = register_parquet_literal(con, "fec_disb", Path(disb_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fec_disb")
                p_org_e = "NULLIF(TRIM(CAST(payee_organization AS VARCHAR)), '')" if "payee_organization" in cols else "NULL"
                p_nm_e = "NULLIF(TRIM(CAST(payee_name AS VARCHAR)), '')" if "payee_name" in cols else "NULL"
                vendor_e = f"COALESCE({p_org_e}, {p_nm_e})"
                vnorm_e = normalized_sql(vendor_e)
                p_type_e = "UPPER(TRIM(COALESCE(CAST(payee_type AS VARCHAR), '')))" if "payee_type" in cols else "''"
                e_type_e = "UPPER(TRIM(COALESCE(CAST(entity_type AS VARCHAR), '')))" if "entity_type" in cols else "''"
                memo_e = "UPPER(TRIM(COALESCE(CAST(memo_indicator AS VARCHAR), '')))" if "memo_indicator" in cols else "''"
                # P0-5: Boolean False / 'false' / '0' / '' are NOT refunds!
                ref_clause = (
                    f"AND LOWER(TRIM(COALESCE(CAST(source_refund_or_excess_disposal AS VARCHAR), ''))) IN {_FALSE_FLAG_SQL}"
                    if "source_refund_or_excess_disposal" in cols
                    else ""
                )
                state_e = "UPPER(TRIM(COALESCE(CAST(payee_state AS VARCHAR), '')))" if "payee_state" in cols else "''"
                purp_clause = (
                    f"AND NOT regexp_matches(COALESCE(CAST(purpose AS VARCHAR), ''), '{_NON_VENDOR_PURPOSE_SQL_RE}')"
                    if "purpose" in cols
                    else ""
                )
                indiv_drop_clause = ""
                if "payee_first_name" in cols and "payee_last_name" in cols:
                    indiv_drop_clause = (
                        f"AND NOT ({p_org_e} IS NULL "
                        "AND (NULLIF(TRIM(COALESCE(CAST(payee_first_name AS VARCHAR), '')), '') IS NOT NULL "
                        "OR NULLIF(TRIM(COALESCE(CAST(payee_last_name AS VARCHAR), '')), '') IS NOT NULL))"
                    )
                tdate_e = "TRY_CAST(transaction_date AS DATE)" if "transaction_date" in cols else "NULL"

                disb_groups = con.execute(
                    f"""
                    WITH clean AS (
                        SELECT
                            TRIM(CAST(record_id AS VARCHAR)) AS record_id,
                            UPPER(TRIM(CAST(reporting_committee_id AS VARCHAR))) AS cmte_id,
                            {vendor_e} AS vendor_nm,
                            {vnorm_e} AS vendor_norm,
                            CASE WHEN LENGTH({state_e}) = 2 THEN {state_e} ELSE '' END AS vstate,
                            COALESCE(TRY_CAST(source_cycle AS INTEGER),
                                     EXTRACT(YEAR FROM COALESCE({tdate_e}, DATE '{ctx.as_of.isoformat()}'))::INTEGER
                                     + (EXTRACT(YEAR FROM COALESCE({tdate_e}, DATE '{ctx.as_of.isoformat()}'))::INTEGER % 2)) AS cyc,
                            TRY_CAST(amount AS DECIMAL(18,2)) AS amt,
                            {tdate_e} AS tdate
                        FROM fec_disb
                        WHERE regexp_full_match(UPPER(TRIM(COALESCE(CAST(reporting_committee_id AS VARCHAR), ''))), '^C[0-9]{{8}}$')
                          AND {e_type_e} NOT IN ('IND', 'CAN', 'INDIVIDUAL', 'CANDIDATE')
                          AND {p_type_e} NOT IN ('IND', 'CAN', 'INDIVIDUAL', 'CANDIDATE')
                          AND {memo_e} <> 'X'
                          AND COALESCE(TRY_CAST(amount AS DECIMAL(18,2)), 0) > 0
                          AND {vendor_e} IS NOT NULL
                          {ref_clause}
                          {purp_clause}
                          {indiv_drop_clause}
                    )
                    SELECT cmte_id, vendor_norm, vstate, cyc,
                           arg_min(vendor_nm, record_id) AS rep_vendor,
                           SUM(amt) AS total_usd,
                           COUNT(*) AS tx_count,
                           MIN(tdate) AS min_date,
                           MAX(tdate) AS max_date,
                           MIN(record_id) AS primary_rec_id
                    FROM clean
                    WHERE LENGTH(vendor_norm) >= 2
                    GROUP BY cmte_id, vendor_norm, vstate, cyc
                    """
                ).fetchall()

                disb_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                for cmte_id, vnorm, vstate, cyc, rep_vendor, total_usd, tx_cnt, min_d, max_d, prim_rid in disb_groups:
                    vendor = clean_text(rep_vendor)
                    if not vendor or is_natural_person_or_placeholder_org(vendor):
                        continue
                    matched = match_corroborated_org(
                        vendor,
                        allowed_systems=ALLOWED_FEC_VENDOR_SPINE_SYSTEMS,
                        state=str(vstate),
                        by_ein=by_ein,
                        by_name_state=by_name_state,
                    )
                    if matched is None and not has_corporate_or_institutional_marker(vendor):
                        continue
                    if matched is not None:
                        obj_sys, obj_id, obj_mention, basis = matched[0], matched[1], None, "publisher_stated"
                    else:
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("fec-corporate-vendor", str(vnorm))
                        obj_mention = vendor
                        basis = "publisher_stated_name_endpoint"

                    if ("fec_committee", str(cmte_id)) == (obj_sys, obj_id):
                        continue  # P1-7 self-loop guard

                    tot_dec = _to_decimal(total_usd)
                    if tot_dec <= 0:
                        continue
                    dkey = (str(cmte_id), obj_sys, obj_id, int(cyc))
                    cur = disb_agg.get(dkey)
                    if cur is None:
                        disb_agg[dkey] = {
                            "obj_mention": obj_mention,
                            "basis": basis,
                            "total_usd": tot_dec,
                            "count": int(tx_cnt),
                            "min_date": min_d,
                            "max_date": max_d,
                            "primary_record_id": str(prim_rid),
                        }
                    else:
                        cur["total_usd"] += tot_dec
                        cur["count"] += int(tx_cnt)
                        if min_d is not None and (cur["min_date"] is None or min_d < cur["min_date"]):
                            cur["min_date"] = min_d
                        if max_d is not None and (cur["max_date"] is None or max_d > cur["max_date"]):
                            cur["max_date"] = max_d
                        if str(prim_rid) < cur["primary_record_id"]:
                            cur["primary_record_id"] = str(prim_rid)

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

        for row in rel_rows:
            if row["subject_system"] == "person_mention" or row["object_system"] == "person_mention":
                raise StatutoryWallViolationError(
                    "52 U.S.C. 30111(a)(4) statutory wall violation: FEC edge attempted person_mention endpoint"
                )

        # Keep is_truthy_flag available cleanly for downstream unit callers
        assert is_truthy_flag(False) is False

        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["asserted_by"],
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
    "ALLOWED_FEC_SPINE_SYSTEMS",
    "ALLOWED_FEC_VENDOR_SPINE_SYSTEMS",
    "FEC_ASSERTER_COMM_COST",
    "FEC_ASSERTER_DISB",
    "FEC_ASSERTER_EC",
    "FEC_ASSERTER_IE",
    "FEC_ASSERTER_LEGAL",
    "FEC_ASSERTER_LOBBYIST_PAC",
    "FEC_CANDIDATE_ID_RE",
    "FEC_COMMITTEE_ID_RE",
    "FEC_INST_METHOD_VERSION",
    "FecInstitutionalConnector",
]
