"""Wave C connector for FCC ECFS, GAO Bid Protests, Scorecard Publishers, Corporate Disbursements & Election Vendors.

Consumes ALREADY-LIVE DDK tables across ``data.spicygov.ai`` and ``dad.spicygov.ai``:
- ``fcc_filings`` (15.1K rows -> ``filed_at_fcc``, ``represented_before_fcc``)
- ``gao_decisions`` (6.6K rows -> ``protested_procurement_at``)
- ``scorecard_publishers`` (91 rows -> Tier-2 advocacy ``scorecard_publisher`` org anchoring + aliases)
- ``house_disbursements`` (4.91M rows -> strict non-payroll corporate ``paid_vendor``)
- ``senate_disbursements`` (1.52M rows -> strict non-payroll corporate ``paid_vendor``)
- ``irs527_expenditures`` (8.47M rows -> strict non-payroll corporate ``paid_vendor``)
- ``election_vendor_checkbooks`` (live DDK ``eavs-clc:election-vendor-checkbooks`` -> ``election_vendor_paid_by``)

NON-NEGOTIABLE STATUTORY & PRIVACY WALLS (FAIL-CLOSED):
1. **52 U.S.C. 30111(a)(4) & 5 U.S.C. 13107:** Refuses ``irs527_contributions``,
   ``fec_receipts``, ``fec_inaugural_donations``, ``house_disclosures``,
   ``senate_disclosures``, ``executive_disclosures``, ``court_financial_disclosure*``,
   and any contributor/disclosure columns with ``StatutoryWallViolationError``.
2. **STRICT NON-PAYROLL CORPORATE VENDORS ONLY:**
   - ``house_disbursements``: strictly ``row_kind = 'transaction'``; excludes ALL
     personnel compensation / staff payroll budget object classes (``PERSONNEL COMPENSATION``,
     ``PERSONNEL BENEFITS``, ``budget_object_code`` starting with ``11`` or ``12``,
     payroll/salary/stipend descriptions) AND strips 100% of individual natural-person payees.
   - ``senate_disbursements``: strictly ``row_kind = 'transaction'`` (explicitly drops
     ``row_kind = 'payroll'``, ``'subtotal'``, ``'unassigned_amount'``) AND strips 100%
     of individual natural-person payees.
   - ``irs527_expenditures``: excludes payroll/salary/stipend/contribution/transfer rows
     and rows bearing individual occupation/employer markers; NEVER reads or emits
     recipient street addresses; strips 100% of natural-person payees.
3. **100% ORG-ONLY OUTPUT:** Enforces ``assert_org_only_output()`` across all 5 tables!
"""

from __future__ import annotations

import html
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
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
    has_corporate_or_institutional_marker,
    is_likely_law_firm,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    normalize_ein,
    open_duckdb,
    parse_date,
    probe_agency_crosswalk,
    probe_base_orgs,
    register_parquet_literal,
    resolve_agency_target,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

CIVIC_OVERSIGHT_METHOD_VERSION = "civic-oversight-vendors-connector@1.0"
FCC_AGENCY_SLUG = "federal-communications-commission"
GAO_AGENCY_SLUG = "government-accountability-office"

ASSERTER_FCC_ECFS = "fcc:ecfs-filings"
ASSERTER_GAO_PROTESTS = "gao:bid-protests"
ASSERTER_SCORECARD_PUBS = "scorecards:publishers"
ASSERTER_HOUSE_VENDORS = "house:vendor-disbursements"
ASSERTER_SENATE_VENDORS = "senate:vendor-disbursements"
ASSERTER_IRS527_VENDORS = "irs527:vendor-expenditures"
ASSERTER_ELECTION_VENDORS = "eavs-clc:election-vendor-checkbooks"

ALLOWED_CIVIC_OVERSIGHT_PINS: frozenset[str] = frozenset({
    "fcc_filings",
    "gao_decisions",
    "scorecard_publishers",
    "house_disbursements",
    "senate_disbursements",
    "irs527_expenditures",
    "election_vendor_checkbooks",
})

# Payroll & personnel compensation exclusion patterns (OMB 11xx / 12xx + House/Senate payroll labels)
_PAYROLL_CLASS_RE = re.compile(
    r"(?i)\b(personnel\s+compensation|personnel\s+benefits|payroll|salary|salaries|wages|"
    r"staff\s+compensation|employee\s+compensation|stipend|fringe\s+benefits|severance|bonus|"
    r"benefits\s+for\s+former\s+personnel|intern\s+stipend)\b"
)
_PAYROLL_DESC_RE = re.compile(
    r"(?i)\b(payroll|salary|salaries|wages|bi-?weekly\s+pay|staff\s+pay|chief\s+of\s+staff|"
    r"legislative\s+assistant|legislative\s+director|press\s+secretary|communications\s+director|"
    r"field\s+representative|caseworker|scheduler|intern\s+stipend|employee\s+reimbursement|"
    r"personal\s+reimbursement|per\s+diem|travel\s+reimbursement|contribution|transfer\s+to\s+committee)\b"
)
_GAO_TITLE_SPLIT_RE = re.compile(r"\s*(?:--|—|–|;\s*reconsideration|,\s*reconsideration|\breconsideration\b|\bcosts\b)\s*", re.I)

# Canonical display names for verified eavs-clc election vendors.
ELECTION_VENDOR_CANONICAL_NAMES: Mapping[str, str] = {
    "DOMINION": "Dominion Voting Systems",
    "ES&S": "Election Systems & Software",
    "RUNBECK": "Runbeck Election Services",
    "KNOWINK": "KNOWiNK",
    "CLEAR_BALLOT": "Clear Ballot Group",
    "TENEX": "Tenex Software Solutions",
    "LHS_ASSOCIATES": "LHS Associates",
    "HART_INTERCIVIC": "Hart InterCivic",
    "UNISYN": "Unisyn Voting Solutions",
    "SMARTMATIC": "Smartmatic USA Corp.",
}


def _to_decimal(val: object) -> Decimal:
    if val is None:
        return Decimal("0")
    try:
        d = Decimal(str(val))
        return d if d > 0 else Decimal("0")
    except InvalidOperation:
        return Decimal("0")


def _slugify(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", value.strip().lower()).strip("-")
    return slug[:63] or "unknown"


def _is_house_payroll(budget_class: str, budget_code: str, cost_cat: str, desc: str) -> bool:
    code = clean_text(budget_code)
    if code.startswith(("11", "12")):
        return True
    for text in (budget_class, cost_cat):
        if text and _PAYROLL_CLASS_RE.search(text):
            return True
    return bool(desc and _PAYROLL_DESC_RE.search(desc))


def _extract_gao_protester(raw_title: str) -> str:
    unescaped = html.unescape(html.unescape(clean_text(raw_title)))
    if not unescaped:
        return ""
    head = _GAO_TITLE_SPLIT_RE.split(unescaped, maxsplit=1)[0].strip(" ,;-:")
    return clean_text(head)


@dataclass(frozen=True, slots=True)
class CivicOversightAndVendorsConnector:
    """Declarative Wave C connector for FCC ECFS, GAO protests, scorecards, corporate vendors & election checkbooks."""

    name: str = "civic_oversight_and_vendors"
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
                "100% org-only oversight & corporate vendor connector: strips all staff payroll "
                "(OMB 11xx/12xx, Senate payroll rows) and all individual natural-person payees/filers; "
                "refuses irs527_contributions, fec_receipts, and all 5 U.S.C. 13107 disclosure tables fail-closed."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-civic-oversight-vendors",
            review_doc_path="evaluation/visual-reviews/wavec-civic-oversight-vendors.md",
            original_path="raw/eavs-clc/election_vendor_checkbooks.parquet",
            original_sha256="f9bc461b02facbaaef2f21d042d9b7f89305edac20b8612a1d3092d588d85ed1",
            locator_or_page="election_vendor_checkbooks.parquet#record=1;fcc_filings;gao_decisions",
            viewed_image_path="evaluation/visual-reviews/wavec-civic-oversight-vendors-sample.png",
            sample_limits="Live schema-verified against data.spicygov.ai publication.v2.json and dad.spicygov.ai eavs-clc release 04721ecba2ee0c3a.",
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-civic-oversight-vendors"
    identifier_systems: tuple[str, ...] = (
        "federal_agencies",
        "congressional_institution",
        "scorecard_publisher",
        "election_vendor_org",
        "election_jurisdiction",
        "irs990_grant_org",
        "ein",
        "sam",
        "sec",
    )
    relationship_types: tuple[str, ...] = (
        "filed_at_fcc",
        "represented_before_fcc",
        "protested_procurement_at",
        "paid_vendor",
        "election_vendor_paid_by",
    )
    asserters: tuple[str, ...] = (
        ASSERTER_FCC_ECFS,
        ASSERTER_GAO_PROTESTS,
        ASSERTER_SCORECARD_PUBS,
        ASSERTER_HOUSE_VENDORS,
        ASSERTER_SENATE_VENDORS,
        ASSERTER_IRS527_VENDORS,
        ASSERTER_ELECTION_VENDORS,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "CivicOversightAndVendorsConnector requires at least one allowlisted input pin"
            )

        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_CIVIC_OVERSIGHT_PINS,
            )

        used_pins: list[ConnectorInputPin] = []
        for pin_key in sorted(ctx.input_pins):
            pin = ctx.input_pins[pin_key]
            assert_local_file_pin(pin, connector_name=self.name)
            verify_input_pin(pin)
            used_pins.append(pin)

        by_ein, by_name_state, by_name = probe_base_orgs(ctx.base_tables)
        by_code, by_agency_name = probe_agency_crosswalk(ctx.base_tables)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        id_claims_seen: set[tuple[str, str, str, str]] = set()
        id_claim_rows: list[dict[str, Any]] = []
        label_claims_seen: set[tuple[str, str, str, str]] = set()
        label_claim_rows: list[dict[str, Any]] = []
        rel_rows: list[dict[str, Any]] = []

        con = open_duckdb(ctx.scratch_dir)
        try:
            # 1. FCC ECFS Filings -> filed_at_fcc & represented_before_fcc (corporate/law-firm ONLY)
            fcc_pin = ctx.input_pins.get("fcc_filings")
            if fcc_pin is not None:
                cols = register_parquet_literal(con, "fcc_raw", Path(fcc_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="fcc_raw")
                # NEVER read 'authors'! Drop express comments and confidential filings.
                exp_expr = "express_comment" if "express_comment" in cols else "FALSE"
                view_expr = "viewing_status" if "viewing_status" in cols else "'Unrestricted'"
                drec_expr = "date_received" if "date_received" in cols else "NULL"
                dsub_expr = "date_submission" if "date_submission" in cols else "NULL"
                lf_expr = "lawfirms" if "lawfirms" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT id_submission, {drec_expr}, {dsub_expr}, filers, {lf_expr}
                    FROM fcc_raw
                    WHERE COALESCE({exp_expr}, FALSE) IS FALSE
                      AND LOWER(TRIM(COALESCE({view_expr}, ''))) <> 'confidential'
                    """
                ).fetchall()

                fcc_agg: dict[tuple[str, str, int], dict[str, Any]] = {}
                fcc_rep_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for sub_id_raw, drec_raw, dsub_raw, filers_list, lawfirms_list in rows:
                    sub_id = clean_text(sub_id_raw)
                    if not sub_id:
                        continue
                    obs_date = parse_date(drec_raw) or parse_date(dsub_raw) or ctx.as_of
                    yr = obs_date.year

                    admitted_filers: list[tuple[str, str, str | None, str]] = []
                    for f_obj in (filers_list or ()):
                        fname = clean_text(f_obj.get("name") if isinstance(f_obj, dict) else f_obj)
                        if not fname or is_natural_person_or_placeholder_org(fname):
                            continue
                        matched = match_corroborated_org(
                            fname, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                        )
                        if matched is None and not has_corporate_or_institutional_marker(fname):
                            continue
                        if matched is not None:
                            fsys, fid, fmention, fbasis = matched[0], matched[1], None, "publisher_stated"
                        else:
                            fsys = "org_mention"
                            fid = mention_identifier("fcc-filer-org", normalize_name(fname))
                            fmention = fname
                            fbasis = "publisher_stated_name_endpoint"
                        admitted_filers.append((fsys, fid, fmention, fbasis))

                        fkey = (fsys, fid, yr)
                        cur = fcc_agg.get(fkey)
                        if cur is None:
                            fcc_agg[fkey] = {
                                "mention": fmention,
                                "basis": fbasis,
                                "min_date": obs_date,
                                "max_date": obs_date,
                                "count": 1,
                                "primary_sub_id": sub_id,
                            }
                        else:
                            cur["count"] += 1
                            if obs_date < cur["min_date"]:
                                cur["min_date"] = obs_date
                            if obs_date > cur["max_date"]:
                                cur["max_date"] = obs_date
                            if sub_id < cur["primary_sub_id"]:
                                cur["primary_sub_id"] = sub_id

                    for lf_obj in (lawfirms_list or ()):
                        lfname = clean_text(lf_obj.get("name") if isinstance(lf_obj, dict) else lf_obj)
                        if not lfname or is_natural_person_or_placeholder_org(lfname):
                            continue
                        matched_lf = match_corroborated_org(
                            lfname, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                        )
                        if matched_lf is None and not is_likely_law_firm(lfname):
                            continue
                        if matched_lf is not None:
                            lfsys, lfid, lfmention = matched_lf[0], matched_lf[1], None
                        else:
                            lfsys = "org_mention"
                            lfid = mention_identifier("fcc-lawfirm", normalize_name(lfname))
                            lfmention = lfname

                        for fsys, fid, fmention, _ in admitted_filers:
                            if (lfsys, lfid) == (fsys, fid):
                                continue
                            rkey = (lfsys, lfid, fsys, fid, yr)
                            rcur = fcc_rep_agg.get(rkey)
                            if rcur is None:
                                fcc_rep_agg[rkey] = {
                                    "lfmention": lfmention,
                                    "fmention": fmention,
                                    "basis": (
                                        "publisher_stated"
                                        if lfsys != "org_mention" and fsys != "org_mention"
                                        else "publisher_stated_name_endpoint"
                                    ),
                                    "min_date": obs_date,
                                    "max_date": obs_date,
                                    "count": 1,
                                    "primary_sub_id": sub_id,
                                }
                            else:
                                rcur["count"] += 1
                                if obs_date < rcur["min_date"]:
                                    rcur["min_date"] = obs_date
                                if obs_date > rcur["max_date"]:
                                    rcur["max_date"] = obs_date
                                if sub_id < rcur["primary_sub_id"]:
                                    rcur["primary_sub_id"] = sub_id

                for (fsys, fid, yr), rec in sorted(fcc_agg.items()):
                    ev_loc = (
                        f"spicy-regs:fcc_filings@sha256:{fcc_pin.sha256}"
                        f"#{compact_json({'filings': rec['count'], 'id_submission': rec['primary_sub_id'], 'year': yr})}"
                    )
                    rel_rows.append({
                        "relationship_type": "filed_at_fcc",
                        "subject_kind": "organization",
                        "subject_system": fsys,
                        "subject_identifier": fid,
                        "subject_mention_text": rec["mention"],
                        "object_kind": "organization",
                        "object_system": "federal_agencies",
                        "object_identifier": FCC_AGENCY_SLUG,
                        "object_mention_text": None,
                        "valid_from": rec["min_date"],
                        "valid_through": rec["max_date"],
                        "validity_basis": "observed_span",
                        "first_observed_on": rec["min_date"],
                        "last_observed_on": rec["max_date"],
                        "observation_count": rec["count"],
                        "role_detail": f"year={yr};fcc_submissions={rec['count']}",
                        "asserted_by": ASSERTER_FCC_ECFS,
                        "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": fcc_pin.sha256,
                    })

                for (lfsys, lfid, fsys, fid, yr), rec in sorted(fcc_rep_agg.items()):
                    ev_loc = (
                        f"spicy-regs:fcc_filings@sha256:{fcc_pin.sha256}"
                        f"#{compact_json({'filings': rec['count'], 'id_submission': rec['primary_sub_id'], 'year': yr})}"
                    )
                    rel_rows.append({
                        "relationship_type": "represented_before_fcc",
                        "subject_kind": "organization",
                        "subject_system": lfsys,
                        "subject_identifier": lfid,
                        "subject_mention_text": rec["lfmention"],
                        "object_kind": "organization",
                        "object_system": fsys,
                        "object_identifier": fid,
                        "object_mention_text": rec["fmention"],
                        "valid_from": rec["min_date"],
                        "valid_through": rec["max_date"],
                        "validity_basis": "observed_span",
                        "first_observed_on": rec["min_date"],
                        "last_observed_on": rec["max_date"],
                        "observation_count": rec["count"],
                        "role_detail": f"year={yr};fcc_submissions={rec['count']}",
                        "asserted_by": ASSERTER_FCC_ECFS,
                        "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": fcc_pin.sha256,
                    })

            # 2. GAO Bid Protest Decisions -> protested_procurement_at
            gao_pin = ctx.input_pins.get("gao_decisions")
            if gao_pin is not None:
                cols = register_parquet_literal(con, "gao_raw", Path(gao_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="gao_raw")
                topics_expr = "topics" if "topics" in cols else "NULL"
                outcome_expr = "outcome" if "outcome" in cols else "''"
                dec_expr = "decided_date" if "decided_date" in cols else "NULL"
                rel_expr = "released_date" if "released_date" in cols else "NULL"
                ag_expr = "agency" if "agency" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT decision_number, decision_type, title, {topics_expr},
                           {outcome_expr}, {dec_expr}, {rel_expr}, {ag_expr}
                    FROM gao_raw
                    WHERE LOWER(TRIM(COALESCE(decision_type, ''))) LIKE '%bid protest%'
                    """
                ).fetchall()
                gao_agg: dict[tuple[str, str, str, int], dict[str, Any]] = {}
                for dec_num_raw, _dtype, title_raw, topics_list, outcome_raw, ddate_raw, rdate_raw, ag_raw in rows:
                    dec_num = clean_text(dec_num_raw)
                    protester = _extract_gao_protester(str(title_raw or ""))
                    if not dec_num or not protester or is_natural_person_or_placeholder_org(protester):
                        continue
                    matched = match_corroborated_org(
                        protester, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                    )
                    if matched is None and not has_corporate_or_institutional_marker(protester):
                        continue
                    if matched is not None:
                        subj_sys, subj_id, subj_mention, basis = matched[0], matched[1], None, "publisher_stated"
                    else:
                        subj_sys = "org_mention"
                        subj_id = mention_identifier("gao-protester-org", normalize_name(protester))
                        subj_mention = protester
                        basis = "publisher_stated_name_endpoint"

                    # Match procuring agency from explicit agency col or topics, else GAO docket authority.
                    agency_target: tuple[str, str] | None = None
                    for cand in (ag_raw, *(topics_list or ())):
                        resolved = resolve_agency_target(cand, by_code=by_code, by_name=by_agency_name)
                        if resolved is not None and resolved[0] == "federal_agencies":
                            agency_target = resolved
                            break
                    obj_sys, obj_id = agency_target or ("federal_agencies", GAO_AGENCY_SLUG)

                    obs_date = parse_date(ddate_raw) or parse_date(rdate_raw) or ctx.as_of
                    yr = obs_date.year
                    gkey = (subj_sys, subj_id, obj_id, yr)
                    outcome = clean_text(outcome_raw)
                    cur = gao_agg.get(gkey)
                    if cur is None:
                        gao_agg[gkey] = {
                            "subj_mention": subj_mention,
                            "basis": basis,
                            "obj_sys": obj_sys,
                            "min_date": obs_date,
                            "max_date": obs_date,
                            "count": 1,
                            "primary_dec_num": dec_num,
                            "outcomes": {outcome} if outcome else set(),
                        }
                    else:
                        cur["count"] += 1
                        if outcome:
                            cur["outcomes"].add(outcome)
                        if obs_date < cur["min_date"]:
                            cur["min_date"] = obs_date
                        if obs_date > cur["max_date"]:
                            cur["max_date"] = obs_date
                        if dec_num < cur["primary_dec_num"]:
                            cur["primary_dec_num"] = dec_num

                for (subj_sys, subj_id, obj_id, yr), rec in sorted(gao_agg.items()):
                    ev_loc = (
                        f"spicy-regs:gao_decisions@sha256:{gao_pin.sha256}"
                        f"#{compact_json({'decision_number': rec['primary_dec_num'], 'protest_count': rec['count'], 'year': yr})}"
                    )
                    out_str = ",".join(sorted(rec["outcomes"])[:4])
                    detail = f"year={yr};protest_count={rec['count']}" + (
                        f";outcomes={out_str}" if out_str else ""
                    )
                    rel_rows.append({
                        "relationship_type": "protested_procurement_at",
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": rec["subj_mention"],
                        "object_kind": "organization",
                        "object_system": rec["obj_sys"],
                        "object_identifier": obj_id,
                        "object_mention_text": None,
                        "valid_from": rec["min_date"],
                        "valid_through": rec["max_date"],
                        "validity_basis": "observed_span",
                        "first_observed_on": rec["min_date"],
                        "last_observed_on": rec["max_date"],
                        "observation_count": rec["count"],
                        "role_detail": detail,
                        "asserted_by": ASSERTER_GAO_PROTESTS,
                        "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": gao_pin.sha256,
                    })

            # 3. Advocacy Scorecard Publishers -> Tier-2 org anchoring + aliases
            sc_pin = ctx.input_pins.get("scorecard_publishers")
            if sc_pin is not None:
                cols = register_parquet_literal(con, "sc_pubs", Path(sc_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="sc_pubs")
                abbr_expr = "abbreviation" if "abbreviation" in cols else "NULL"
                alias_expr = "aliases" if "aliases" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT publisher_id, name, {abbr_expr}, {alias_expr}
                    FROM sc_pubs
                    WHERE NULLIF(TRIM(COALESCE(publisher_id, '')), '') IS NOT NULL
                    ORDER BY publisher_id ASC
                    """
                ).fetchall()
                for pid_raw, nm_raw, abbr_raw, aliases_list in rows:
                    pid = _slugify(clean_text(pid_raw))
                    pname = clean_text(nm_raw)
                    if not pid or not pname or is_natural_person_or_placeholder_org(pname):
                        continue
                    anchor_id = f"scorecard-pub:{pid}"
                    ev_loc = (
                        f"spicy-regs:scorecard_publishers@sha256:{sc_pin.sha256}"
                        f"#{compact_json({'publisher_id': clean_text(pid_raw)})}"
                    )
                    matched = match_corroborated_org(
                        pname, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                    )
                    if matched is not None:
                        target_sys, target_id = matched[0], matched[1]
                        ckey = (target_sys, target_id, "scorecard_publisher", anchor_id)
                        if ckey not in id_claims_seen:
                            id_claims_seen.add(ckey)
                            id_claim_rows.append({
                                "entity_kind": "organization",
                                "anchor_system": target_sys,
                                "anchor_identifier": target_id,
                                "source_system": "scorecard_publisher",
                                "source_identifier": anchor_id,
                                "is_primary": False,
                                "valid_from": None,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E2",
                                "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                                "source_sha256": sc_pin.sha256,
                                "evidence_locator": ev_loc,
                            })
                    else:
                        target_sys, target_id = "scorecard_publisher", anchor_id
                        if anchor_id not in entity_obs_by_key:
                            entity_obs_by_key[anchor_id] = {
                                "obs_key": f"scorecard-publisher:{pid}",
                                "entity_kind": "organization",
                                "anchor_system": "scorecard_publisher",
                                "anchor_identifier": anchor_id,
                                "canonical_name": pname,
                                "normalized_name": normalize_name(pname) or pid,
                                "role_or_kind": "advocacy_scorecard_publisher",
                                "parent_anchor_system": None,
                                "parent_anchor_identifier": None,
                                "state": None,
                                "country": "US",
                                "birth_year": None,
                                "status": "active",
                                "audience": "publishable",
                                "mint_tier": "tier2_ref",
                                "source_sha256": sc_pin.sha256,
                                "evidence_locator": ev_loc,
                            }

                    abbr = clean_text(abbr_raw)
                    if abbr and normalize_name(abbr) != normalize_name(pname):
                        lkey = (target_sys, target_id, "short", abbr)
                        if lkey not in label_claims_seen:
                            label_claims_seen.add(lkey)
                            label_claim_rows.append({
                                "entity_kind": "organization",
                                "anchor_system": target_sys,
                                "anchor_identifier": target_id,
                                "label_kind": "short",
                                "label": abbr,
                                "tenure": 0,
                                "valid_from": None,
                                "valid_through": None,
                                "source_sha256": sc_pin.sha256,
                            })
                    for alias_raw in (aliases_list or ()):
                        alias = clean_text(alias_raw)
                        if alias and normalize_name(alias) != normalize_name(pname):
                            lkey = (target_sys, target_id, "alias", alias)
                            if lkey not in label_claims_seen:
                                label_claims_seen.add(lkey)
                                label_claim_rows.append({
                                    "entity_kind": "organization",
                                    "anchor_system": target_sys,
                                    "anchor_identifier": target_id,
                                    "label_kind": "alias",
                                    "label": alias,
                                    "tenure": 0,
                                    "valid_from": None,
                                    "valid_through": None,
                                    "source_sha256": sc_pin.sha256,
                                })

            # 4. House Non-Payroll Corporate Vendor Disbursements -> paid_vendor
            h_pin = ctx.input_pins.get("house_disbursements")
            if h_pin is not None:
                cols = register_parquet_literal(con, "house_disb", Path(h_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="house_disb")
                rk_expr = "row_kind" if "row_kind" in cols else "'transaction'"
                boc_expr = "budget_object_class" if "budget_object_class" in cols else "''"
                bcode_expr = "budget_object_code" if "budget_object_code" in cols else "''"
                ccat_expr = "cost_category" if "cost_category" in cols else "''"
                desc_expr = "description" if "description" in cols else "''"
                tdate_expr = "transaction_date" if "transaction_date" in cols else "NULL"
                ryear_expr = "report_year" if "report_year" in cols else "NULL"
                rec_expr = "source_record_number" if "source_record_number" in cols else "0"
                rows = con.execute(
                    f"""
                    SELECT {rec_expr}, {ryear_expr}, {boc_expr}, {bcode_expr},
                           {ccat_expr}, vendor_name, {desc_expr}, {tdate_expr}, amount
                    FROM house_disb
                    WHERE LOWER(TRIM(COALESCE({rk_expr}, ''))) = 'transaction'
                      AND NULLIF(TRIM(COALESCE(vendor_name, '')), '') IS NOT NULL
                    """
                ).fetchall()
                h_agg: dict[tuple[str, str, int], dict[str, Any]] = {}
                for rec_no, ryear_raw, boc, bcode, ccat, vendor_raw, desc_raw, tdate_raw, amt_raw in rows:
                    if _is_house_payroll(clean_text(boc), clean_text(bcode), clean_text(ccat), clean_text(desc_raw)):
                        continue
                    vendor = clean_text(vendor_raw)
                    if not vendor or is_natural_person_or_placeholder_org(vendor):
                        continue
                    matched = match_corroborated_org(
                        vendor, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                    )
                    if matched is None and not has_corporate_or_institutional_marker(vendor):
                        continue
                    if matched is not None:
                        obj_sys, obj_id, obj_mention, basis = matched[0], matched[1], None, "publisher_stated"
                    else:
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("house-corporate-vendor", normalize_name(vendor))
                        obj_mention = vendor
                        basis = "publisher_stated_name_endpoint"
                    obs_date = parse_date(tdate_raw)
                    yr = int(ryear_raw) if ryear_raw is not None else (obs_date.year if obs_date else ctx.as_of.year)
                    amt = _to_decimal(amt_raw)
                    hkey = (obj_sys, obj_id, yr)
                    cur = h_agg.get(hkey)
                    if cur is None:
                        h_agg[hkey] = {
                            "obj_mention": obj_mention,
                            "basis": basis,
                            "total_usd": amt,
                            "count": 1,
                            "min_date": obs_date or date(yr, 1, 1),
                            "max_date": obs_date or date(yr, 12, 31),
                            "primary_rec": int(rec_no or 0),
                        }
                    else:
                        cur["total_usd"] += amt
                        cur["count"] += 1
                        if obs_date is not None:
                            if obs_date < cur["min_date"]:
                                cur["min_date"] = obs_date
                            if obs_date > cur["max_date"]:
                                cur["max_date"] = obs_date
                        if int(rec_no or 0) < cur["primary_rec"]:
                            cur["primary_rec"] = int(rec_no or 0)

                for (obj_sys, obj_id, yr), rec in sorted(h_agg.items()):
                    v_from, v_through = clamp_date_range(rec["min_date"], rec["max_date"])
                    ev_loc = (
                        f"spicy-regs:house_disbursements@sha256:{h_pin.sha256}"
                        f"#{compact_json({'report_year': yr, 'source_record_number': rec['primary_rec'], 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    rel_rows.append({
                        "relationship_type": "paid_vendor",
                        "subject_kind": "organization",
                        "subject_system": "congressional_institution",
                        "subject_identifier": "us-house-of-representatives",
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": rec["obj_mention"],
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": "filing_period",
                        "first_observed_on": v_from,
                        "last_observed_on": v_through,
                        "observation_count": rec["count"],
                        "role_detail": f"payer_domain=us_house;report_year={yr};total_usd={rec['total_usd']:.2f};tx_count={rec['count']}",
                        "asserted_by": ASSERTER_HOUSE_VENDORS,
                        "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": h_pin.sha256,
                    })

            # 5. Senate Non-Payroll Corporate Vendor Disbursements -> paid_vendor
            s_pin = ctx.input_pins.get("senate_disbursements")
            if s_pin is not None:
                cols = register_parquet_literal(con, "senate_disb", Path(s_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="senate_disb")
                rk_expr = "row_kind" if "row_kind" in cols else "'transaction'"
                desc_expr = "description" if "description" in cols else "''"
                dpost_expr = "date_posted" if "date_posted" in cols else "NULL"
                ryear_expr = "report_year" if "report_year" in cols else "NULL"
                doc_expr = "document" if "document" in cols else "''"
                # EXPLICITLY exclude row_kind = 'payroll', 'subtotal', 'unassigned_amount'!
                rows = con.execute(
                    f"""
                    SELECT {doc_expr}, {ryear_expr}, payee, {desc_expr}, {dpost_expr}, amount
                    FROM senate_disb
                    WHERE LOWER(TRIM(COALESCE({rk_expr}, ''))) = 'transaction'
                      AND NULLIF(TRIM(COALESCE(payee, '')), '') IS NOT NULL
                    """
                ).fetchall()
                s_agg: dict[tuple[str, str, int], dict[str, Any]] = {}
                for doc_raw, ryear_raw, payee_raw, desc_raw, dpost_raw, amt_raw in rows:
                    desc = clean_text(desc_raw)
                    if desc and _PAYROLL_DESC_RE.search(desc):
                        continue
                    payee = clean_text(payee_raw)
                    if not payee or is_natural_person_or_placeholder_org(payee):
                        continue
                    matched = match_corroborated_org(
                        payee, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                    )
                    if matched is None and not has_corporate_or_institutional_marker(payee):
                        continue
                    if matched is not None:
                        obj_sys, obj_id, obj_mention, basis = matched[0], matched[1], None, "publisher_stated"
                    else:
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("senate-corporate-vendor", normalize_name(payee))
                        obj_mention = payee
                        basis = "publisher_stated_name_endpoint"
                    obs_date = parse_date(dpost_raw)
                    yr = int(ryear_raw) if ryear_raw is not None else (obs_date.year if obs_date else ctx.as_of.year)
                    doc_id = clean_text(doc_raw) or f"{yr}"
                    skey = (obj_sys, obj_id, yr)
                    cur = s_agg.get(skey)
                    if cur is None:
                        s_agg[skey] = {
                            "obj_mention": obj_mention,
                            "basis": basis,
                            "total_usd": _to_decimal(amt_raw),
                            "count": 1,
                            "min_date": obs_date or date(yr, 1, 1),
                            "max_date": obs_date or date(yr, 12, 31),
                            "primary_doc": doc_id,
                        }
                    else:
                        cur["total_usd"] += _to_decimal(amt_raw)
                        cur["count"] += 1
                        if obs_date is not None:
                            if obs_date < cur["min_date"]:
                                cur["min_date"] = obs_date
                            if obs_date > cur["max_date"]:
                                cur["max_date"] = obs_date
                        if doc_id < cur["primary_doc"]:
                            cur["primary_doc"] = doc_id

                for (obj_sys, obj_id, yr), rec in sorted(s_agg.items()):
                    v_from, v_through = clamp_date_range(rec["min_date"], rec["max_date"])
                    ev_loc = (
                        f"spicy-regs:senate_disbursements@sha256:{s_pin.sha256}"
                        f"#{compact_json({'document': rec['primary_doc'], 'report_year': yr, 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    rel_rows.append({
                        "relationship_type": "paid_vendor",
                        "subject_kind": "organization",
                        "subject_system": "congressional_institution",
                        "subject_identifier": "us-senate",
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": rec["obj_mention"],
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": "filing_period",
                        "first_observed_on": v_from,
                        "last_observed_on": v_through,
                        "observation_count": rec["count"],
                        "role_detail": f"payer_domain=us_senate;report_year={yr};total_usd={rec['total_usd']:.2f};tx_count={rec['count']}",
                        "asserted_by": ASSERTER_SENATE_VENDORS,
                        "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": s_pin.sha256,
                    })

            # 6. IRS 527 Corporate Vendor Expenditures -> paid_vendor (NEVER contributors, NEVER payroll/individuals!)
            e527_pin = ctx.input_pins.get("irs527_expenditures")
            if e527_pin is not None:
                cols = register_parquet_literal(con, "irs527_exp", Path(e527_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="irs527_exp")
                # Never select street addresses or emit recipient_occupation/employer; use occupation strictly
                # as a negative drop filter so individual recipients are stripped cleanly.
                occ_filter = (
                    "AND NULLIF(TRIM(COALESCE(recipient_occupation, '')), '') IS NULL"
                    if "recipient_occupation" in cols
                    else ""
                )
                st_expr = "recipient_address_state" if "recipient_address_state" in cols else "''"
                purp_expr = "expenditure_purpose" if "expenditure_purpose" in cols else "''"
                edate_expr = "expenditure_date" if "expenditure_date" in cols else "NULL"
                sched_expr = "sched_b_id" if "sched_b_id" in cols else "form_id_number"
                rows = con.execute(
                    f"""
                    SELECT {sched_expr}, ein, org_name, recipient_name, {st_expr},
                           {purp_expr}, {edate_expr}, expenditure_amount
                    FROM irs527_exp
                    WHERE NULLIF(TRIM(COALESCE(ein, '')), '') IS NOT NULL
                      AND NULLIF(TRIM(COALESCE(recipient_name, '')), '') IS NOT NULL
                      {occ_filter}
                    """
                ).fetchall()
                exp_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for sched_id_raw, ein_raw, org_raw, rec_raw, rst_raw, purp_raw, edate_raw, amt_raw in rows:
                    payer_ein = normalize_ein(ein_raw)
                    payer_name = clean_text(org_raw)
                    rec_name = clean_text(rec_raw)
                    purp = clean_text(purp_raw)
                    if not payer_ein or not payer_name or not rec_name:
                        continue
                    if purp and _PAYROLL_DESC_RE.search(purp):
                        continue
                    if is_natural_person_or_placeholder_org(rec_name):
                        continue
                    matched_vendor = match_corroborated_org(
                        rec_name,
                        state=clean_text(rst_raw).upper(),
                        by_ein=by_ein,
                        by_name_state=by_name_state,
                        by_name=by_name,
                    )
                    if matched_vendor is None and not has_corporate_or_institutional_marker(rec_name):
                        continue

                    # Payer 527 org: corroborate (ein, name) against base or emit Tier-2 irs990_grant_org (no bare EIN merge!)
                    matched_payer = match_corroborated_org(
                        payer_name, ein=payer_ein, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                    )
                    if matched_payer is not None and matched_payer[2] == "ein+exact_name":
                        subj_sys, subj_id = matched_payer[0], matched_payer[1]
                    else:
                        subj_sys = "irs990_grant_org"
                        subj_id = f"irs990-ein:{payer_ein}"
                        ev_p = f"spicy-regs:irs527_expenditures@sha256:{e527_pin.sha256}#{compact_json({'ein': payer_ein})}"
                        if subj_id not in entity_obs_by_key:
                            entity_obs_by_key[subj_id] = {
                                "obs_key": f"irs527-payer:{payer_ein}",
                                "entity_kind": "organization",
                                "anchor_system": "irs990_grant_org",
                                "anchor_identifier": subj_id,
                                "canonical_name": payer_name,
                                "normalized_name": normalize_name(payer_name) or f"ein {payer_ein}",
                                "role_or_kind": "political_org_527",
                                "parent_anchor_system": None,
                                "parent_anchor_identifier": None,
                                "state": None,
                                "country": "US",
                                "birth_year": None,
                                "status": "active",
                                "audience": "publishable",
                                "mint_tier": "tier2_ref",
                                "source_sha256": e527_pin.sha256,
                                "evidence_locator": ev_p,
                            }
                        ckey = ("irs990_grant_org", subj_id, "ein", payer_ein)
                        if ckey not in id_claims_seen:
                            id_claims_seen.add(ckey)
                            id_claim_rows.append({
                                "entity_kind": "organization",
                                "anchor_system": "irs990_grant_org",
                                "anchor_identifier": subj_id,
                                "source_system": "ein",
                                "source_identifier": payer_ein,
                                "is_primary": False,
                                "valid_from": None,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E1",
                                "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                                "source_sha256": e527_pin.sha256,
                                "evidence_locator": ev_p,
                            })

                    if matched_vendor is not None:
                        obj_sys, obj_id, obj_mention, basis = (
                            matched_vendor[0], matched_vendor[1], None, "publisher_stated"
                        )
                    else:
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("irs527-corporate-vendor", normalize_name(rec_name))
                        obj_mention = rec_name
                        basis = "publisher_stated_name_endpoint"

                    obs_date = parse_date(edate_raw) or ctx.as_of
                    yr = obs_date.year
                    sched_id = clean_text(sched_id_raw) or f"{payer_ein}:{yr}"
                    ekey = (subj_sys, subj_id, obj_sys, obj_id, yr)
                    cur = exp_agg.get(ekey)
                    if cur is None:
                        exp_agg[ekey] = {
                            "obj_mention": obj_mention,
                            "basis": basis,
                            "total_usd": _to_decimal(amt_raw),
                            "count": 1,
                            "min_date": obs_date,
                            "max_date": obs_date,
                            "primary_sched_b_id": sched_id,
                        }
                    else:
                        cur["total_usd"] += _to_decimal(amt_raw)
                        cur["count"] += 1
                        if obs_date < cur["min_date"]:
                            cur["min_date"] = obs_date
                        if obs_date > cur["max_date"]:
                            cur["max_date"] = obs_date
                        if sched_id < cur["primary_sched_b_id"]:
                            cur["primary_sched_b_id"] = sched_id

                for (subj_sys, subj_id, obj_sys, obj_id, yr), rec in sorted(exp_agg.items()):
                    v_from, v_through = clamp_date_range(rec["min_date"], rec["max_date"])
                    ev_loc = (
                        f"spicy-regs:irs527_expenditures@sha256:{e527_pin.sha256}"
                        f"#{compact_json({'sched_b_id': rec['primary_sched_b_id'], 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01'))), 'year': yr})}"
                    )
                    rel_rows.append({
                        "relationship_type": "paid_vendor",
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": rec["obj_mention"],
                        "valid_from": v_from,
                        "valid_through": v_through,
                        "validity_basis": "filing_period",
                        "first_observed_on": v_from,
                        "last_observed_on": v_through,
                        "observation_count": rec["count"],
                        "role_detail": f"payer_domain=irs527;year={yr};total_usd={rec['total_usd']:.2f};tx_count={rec['count']}",
                        "asserted_by": ASSERTER_IRS527_VENDORS,
                        "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": rec["basis"],
                        "audience": "publishable",
                        "source_sha256": e527_pin.sha256,
                    })

            # 7. Live DDK eavs-clc:election-vendor-checkbooks -> election_vendor_paid_by
            evc_pin = ctx.input_pins.get("election_vendor_checkbooks")
            if evc_pin is not None:
                cols = register_parquet_literal(con, "evc_raw", Path(evc_pin.path))
                assert_no_forbidden_columns(cols, connector_name=self.name, view_name="evc_raw")
                yr_col = "year" if "year" in cols else "fiscal_year"
                st_col = "state_abbr" if "state_abbr" in cols else "state"
                jfips_expr = "jurisdiction_fips" if "jurisdiction_fips" in cols else "county_fips_2022"
                cfips_expr = "county_fips_2022" if "county_fips_2022" in cols else "NULL"
                pcat_expr = "product_category" if "product_category" in cols else "''"
                sdate_expr = "start_date" if "start_date" in cols else "NULL"
                edate_expr = "end_date" if "end_date" in cols else "NULL"
                rows = con.execute(
                    f"""
                    SELECT record_uid, {yr_col}, fiscal_year, {st_col}, {jfips_expr}, {cfips_expr},
                           jurisdiction_name, vendor_canonical, {pcat_expr},
                           award_or_paid_usd, {sdate_expr}, {edate_expr}
                    FROM evc_raw
                    WHERE NULLIF(TRIM(COALESCE(vendor_canonical, '')), '') IS NOT NULL
                      AND NULLIF(TRIM(COALESCE(jurisdiction_name, '')), '') IS NOT NULL
                    """
                ).fetchall()
                evc_agg: dict[tuple[str, str, str, str, int], dict[str, Any]] = {}
                for (
                    uid_raw,
                    yr_raw,
                    fy_raw,
                    st_raw,
                    jfips_raw,
                    cfips_raw,
                    jname_raw,
                    vcanon_raw,
                    pcat_raw,
                    usd_raw,
                    sdate_raw,
                    edate_raw,
                ) in rows:
                    vcanon_code = clean_text(vcanon_raw).upper()
                    vname = ELECTION_VENDOR_CANONICAL_NAMES.get(vcanon_code) or clean_text(vcanon_raw)
                    jname = clean_text(jname_raw)
                    st = clean_text(st_raw).upper()
                    if not vname or not jname or not re.fullmatch(r"[A-Z]{2}", st):
                        continue
                    fips = re.sub(r"[^0-9]", "", clean_text(jfips_raw) or clean_text(cfips_raw))
                    if not fips:
                        continue
                    uid = clean_text(uid_raw) or f"{vcanon_code}:{fips}"
                    yr = int(fy_raw) if fy_raw is not None else (int(yr_raw) if yr_raw is not None else ctx.as_of.year)

                    ev_v = f"eavs-clc:election_vendor_checkbooks@sha256:{evc_pin.sha256}#{compact_json({'record_uid': uid})}"
                    matched_v = match_corroborated_org(
                        vname, by_ein=by_ein, by_name_state=by_name_state, by_name=by_name
                    )
                    if matched_v is not None:
                        vsys, vid = matched_v[0], matched_v[1]
                    else:
                        vsys = "election_vendor_org"
                        vid = f"elec-vendor:{_slugify(vcanon_code)}"
                        if vid not in entity_obs_by_key:
                            entity_obs_by_key[vid] = {
                                "obs_key": vid,
                                "entity_kind": "organization",
                                "anchor_system": "election_vendor_org",
                                "anchor_identifier": vid,
                                "canonical_name": vname,
                                "normalized_name": normalize_name(vname),
                                "role_or_kind": "election_technology_vendor",
                                "parent_anchor_system": None,
                                "parent_anchor_identifier": None,
                                "state": None,
                                "country": "US",
                                "birth_year": None,
                                "status": "active",
                                "audience": "publishable",
                                "mint_tier": "tier2_ref",
                                "source_sha256": evc_pin.sha256,
                                "evidence_locator": ev_v,
                            }

                    gsys = "election_jurisdiction"
                    gid = f"elec-gov:{st}:{fips}"
                    if gid not in entity_obs_by_key:
                        entity_obs_by_key[gid] = {
                            "obs_key": gid,
                            "entity_kind": "organization",
                            "anchor_system": "election_jurisdiction",
                            "anchor_identifier": gid,
                            "canonical_name": jname,
                            "normalized_name": normalize_name(jname),
                            "role_or_kind": "election_government_unit",
                            "parent_anchor_system": None,
                            "parent_anchor_identifier": None,
                            "state": st,
                            "country": "US",
                            "birth_year": None,
                            "status": "active",
                            "audience": "publishable",
                            "mint_tier": "tier2_ref",
                            "source_sha256": evc_pin.sha256,
                            "evidence_locator": ev_v,
                        }

                    sd = parse_date(sdate_raw) or date(yr, 1, 1)
                    ed = parse_date(edate_raw) or date(yr, 12, 31)
                    sd, ed = clamp_date_range(sd, ed)
                    pcat = clean_text(pcat_raw)
                    ekey = (vsys, vid, gsys, gid, yr)
                    cur = evc_agg.get(ekey)
                    if cur is None:
                        evc_agg[ekey] = {
                            "total_usd": _to_decimal(usd_raw),
                            "count": 1,
                            "min_date": sd,
                            "max_date": ed,
                            "primary_uid": uid,
                            "cats": {pcat} if pcat else set(),
                        }
                    else:
                        cur["total_usd"] += _to_decimal(usd_raw)
                        cur["count"] += 1
                        if pcat:
                            cur["cats"].add(pcat)
                        if sd < cur["min_date"]:
                            cur["min_date"] = sd
                        if ed > cur["max_date"]:
                            cur["max_date"] = ed
                        if uid < cur["primary_uid"]:
                            cur["primary_uid"] = uid

                for (vsys, vid, gsys, gid, yr), rec in sorted(evc_agg.items()):
                    ev_loc = (
                        f"eavs-clc:election_vendor_checkbooks@sha256:{evc_pin.sha256}"
                        f"#{compact_json({'fiscal_year': yr, 'jurisdiction': gid, 'record_uid': rec['primary_uid'], 'total_usd': str(rec['total_usd'].quantize(Decimal('0.01')))})}"
                    )
                    cat_str = ",".join(sorted(rec["cats"])[:4])
                    detail = f"fiscal_year={yr};total_usd={rec['total_usd']:.2f};line_count={rec['count']}" + (
                        f";product_categories={cat_str}" if cat_str else ""
                    )
                    rel_rows.append({
                        "relationship_type": "election_vendor_paid_by",
                        "subject_kind": "organization",
                        "subject_system": vsys,
                        "subject_identifier": vid,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": gsys,
                        "object_identifier": gid,
                        "object_mention_text": None,
                        "valid_from": rec["min_date"],
                        "valid_through": rec["max_date"],
                        "validity_basis": "filing_period",
                        "first_observed_on": rec["min_date"],
                        "last_observed_on": rec["max_date"],
                        "observation_count": rec["count"],
                        "role_detail": detail,
                        "asserted_by": ASSERTER_ELECTION_VENDORS,
                        "method_version": CIVIC_OVERSIGHT_METHOD_VERSION,
                        "evidence_locator": ev_loc,
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": evc_pin.sha256,
                    })
        finally:
            con.close()

        entity_obs_rows = [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)]
        id_claim_rows.sort(
            key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"])
        )
        label_claim_rows.sort(key=lambda r: (r["anchor_system"], r["anchor_identifier"], r["label_kind"], r["label"]))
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
            label_claim_rows=label_claim_rows,
            source_pins=used_pins,
        )
        assert_org_only_output(out, connector_name=self.name)
        return out


__all__ = [
    "ALLOWED_CIVIC_OVERSIGHT_PINS",
    "ASSERTER_ELECTION_VENDORS",
    "ASSERTER_FCC_ECFS",
    "ASSERTER_GAO_PROTESTS",
    "ASSERTER_HOUSE_VENDORS",
    "ASSERTER_IRS527_VENDORS",
    "ASSERTER_SCORECARD_PUBS",
    "ASSERTER_SENATE_VENDORS",
    "CIVIC_OVERSIGHT_METHOD_VERSION",
    "CivicOversightAndVendorsConnector",
    "ELECTION_VENDOR_CANONICAL_NAMES",
]
