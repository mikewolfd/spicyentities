"""Unit and negative-control tests for Wave C Connectors 5-8 (FEC Institutional, CourtListener, Oversight/Vendors, State Lobbying & Travel)."""

from __future__ import annotations

import hashlib
import io
import zipfile
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin
from spicyentities.connectors.civic_oversight_and_vendors import CivicOversightAndVendorsConnector
from spicyentities.connectors.courtlistener_institutional import CourtListenerInstitutionalConnector
from spicyentities.connectors.fec_institutional import FecInstitutionalConnector
from spicyentities.connectors.state_lobbying_and_travel import StateLobbyingAndTravelConnector


def _pin(path: Path, table: pa.Table, *, system: str = "spicy-regs", scope: str = "unit") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope=scope,
    )


def _raw_pin(path: Path, content: bytes, *, system: str = "senate-travel", scope: str = "unit") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=hashlib.sha256(content).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope=scope,
    )


def _build_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs = pa.table({
        "org_id": ["org:harvard", "org:verizon", "org:acme_ca", "org:aspen"],
        "canonical_name": [
            "Harvard University",
            "Verizon Communications Inc.",
            "Acme Energy Corp.",
            "Aspen Institute",
        ],
        "state": ["MA", "NY", "CA", "DC"],
        "status": ["active", "active", "active", "active"],
        "audience": ["publishable", "publishable", "publishable", "publishable"],
    })
    people = pa.table({
        "person_id": ["per:sen1", "per:stleg1", "per:dup1", "per:dup2", "per:judge1"],
        "canonical_name": [
            "John Smith",
            "Elena Vance",
            "Alex Taylor",
            "Alex Taylor",
            "Hon. Robert Bench",
        ],
        "state": ["OH", "CA", "TX", "TX", "CA"],
        "primary_role": ["legislator", "state_legislator", "state_legislator", "state_legislator", "judge"],
        "status": ["active", "active", "active", "active", "active"],
        "audience": ["publishable", "publishable", "publishable", "publishable", "publishable"],
    })
    ids = pa.table({
        "entity_kind": [
            "organization", "organization", "organization", "organization", "organization",
            "person", "person", "person", "person", "person",
        ],
        "org_id": [
            "org:harvard", "org:harvard", "org:verizon", "org:acme_ca", "org:aspen",
            None, None, None, None, None,
        ],
        "person_id": [
            None, None, None, None, None,
            "per:sen1", "per:stleg1", "per:dup1", "per:dup2", "per:judge1",
        ],
        "source_system": [
            "ipeds_unitid", "ein", "sec", "state_charter", "sam",
            "bioguide", "ocd_person", "ocd_person", "ocd_person", "courtlistener_person",
        ],
        "source_identifier": [
            "166027", "042103580", "0000732712", "US-CA:C999111", "UEIASPEN0001",
            "S000148",
            "ocd-person/11111111-1111-1111-1111-111111111111",
            "ocd-person/22222222-2222-2222-2222-222222222222",
            "ocd-person/33333333-3333-3333-3333-333333333333",
            "999001",
        ],
        "is_primary": [True, False, True, True, True, True, True, True, True, True],
        "audience": ["publishable"] * 10,
    })
    orgs_p = base_dir / "organizations.parquet"
    people_p = base_dir / "people.parquet"
    ids_p = base_dir / "entity_identifiers.parquet"
    pq.write_table(orgs, orgs_p)
    pq.write_table(people, people_p)
    pq.write_table(ids, ids_p)
    return {
        "linked/organizations": orgs_p,
        "linked/people": people_p,
        "linked/entity-identifiers": ids_p,
    }


# ---------------------------------------------------------------------------
# 5. FecInstitutionalConnector Tests (52 U.S.C. 30111(a)(4) Walled)
# ---------------------------------------------------------------------------


def test_fec_institutional_extracts_all_six_tables_and_strips_individuals(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    ie_pin = _pin(
        tmp_path / "fec_independent_expenditures.parquet",
        pa.table({
            "record_id": ["IE-1", "IE-2", "IE-MEMO", "IE-OPP"],
            "reporting_committee_id": ["C00100001", "C00100001", "C00100001", "C00100002"],
            "spender_native_id": ["C00100001", "C00100001", "C00100001", "C00100002"],
            "candidate_id": ["H8OH01001", "H8OH01001", "H8OH01001", "H8OH01001"],
            "support_oppose_code": ["S", "S", "S", "O"],
            "source_cycle": [2024, 2024, 2024, 2024],
            "amount": [Decimal("50000.00"), Decimal("25000.00"), Decimal("99999.00"), Decimal("10000.00")],
            "memo_indicator": ["", "", "X", ""],  # Memo X must NOT inflate total_usd!
            "expenditure_date": [date(2024, 9, 1), date(2024, 10, 1), date(2024, 10, 2), date(2024, 10, 5)],
            "dissemination_date": [date(2024, 9, 5), date(2024, 10, 5), date(2024, 10, 6), date(2024, 10, 6)],
        }),
    )
    cc_pin = _pin(
        tmp_path / "fec_communication_costs.parquet",
        pa.table({
            "record_id": ["CC-1"],
            "reporting_entity_id": ["C00100001"],
            "reporting_entity_name": ["Civic Action PAC"],
            "candidate_id": ["S0NY00001"],
            "support_oppose_code": ["S"],
            "source_cycle": [2024],
            "amount": [Decimal("12000.00")],
            "transaction_date": [date(2024, 8, 15)],
        }),
    )
    ec_pin = _pin(
        tmp_path / "fec_electioneering_communications.parquet",
        pa.table({
            "record_id": ["EC-1"],
            "reporting_entity_id": ["C00100002"],
            "reporting_entity_name": ["Liberty Media Fund"],
            "candidate_id": ["S0NY00001"],
            "source_cycle": [2024],
            "amount": [Decimal("80000.00")],
            "allocated_candidate_amount": [Decimal("40000.00")],
            "communication_date": [date(2024, 10, 15)],
            "disbursement_date": [date(2024, 10, 10)],
        }),
    )
    leg_pin = _pin(
        tmp_path / "fec_legal_parties.parquet",
        pa.table({
            "record_id": ["LP-1", "LP-IND"],
            "matter_id": ["MUR-8100", "MUR-8100"],
            "role": ["Respondent", "Respondent"],
            "reported_name": ["Civic Action PAC", "John Private Citizen"],
            "native_entity_id": ["C00100001", ""],
            "entity_type": ["COM", "IND"],  # IND private respondent MUST DROP!
        }),
    )
    lob_pin = _pin(
        tmp_path / "fec_lobbyist_registrations.parquet",
        pa.table({
            "record_id": ["LR-1", "LR-2"],
            "committee_id": ["C00100001", "C00100001"],
            "committee_id_status": ["valid", "valid"],
            "is_lobbyist": [True, True],
            "source_cycle": [2022, 2024],
        }),
    )
    disb_pin = _pin(
        tmp_path / "fec_disbursements.parquet",
        pa.table({
            "record_id": ["D-CORP", "D-IND", "D-PAYROLL", "D-REFUND", "D-PERSON-NAME"],
            "reporting_committee_id": ["C00100001"] * 5,
            "payee_organization": ["Verizon Communications Inc.", "", "Acme Payroll Services LLC", "Verizon Communications Inc.", ""],
            "payee_name": ["Verizon Communications Inc.", "Jane Staffer", "Acme Payroll Services LLC", "Verizon Communications Inc.", "SMITH, JOHN"],
            "payee_first_name": ["", "Jane", "", "", "John"],
            "payee_last_name": ["", "Staffer", "", "", "Smith"],
            "entity_type": ["ORG", "IND", "ORG", "ORG", ""],
            "payee_type": ["ORG", "IND", "ORG", "ORG", ""],
            "payee_state": ["NY", "VA", "DC", "NY", "OH"],
            "purpose": ["TELECOM SERVICES", "CONSULTING", "STAFF PAYROLL", "CONTRIBUTION REFUND", "TRAVEL"],
            "source_cycle": [2024] * 5,
            "amount": [Decimal("15000.00"), Decimal("2000.00"), Decimal("8000.00"), Decimal("500.00"), Decimal("400.00")],
            "transaction_date": [date(2024, 6, 1)] * 5,
            "memo_indicator": ["", "", "", "", ""],
            "source_refund_or_excess_disposal": ["", "", "", "REFUND", ""],
        }),
    )

    conn = FecInstitutionalConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "fec_independent_expenditures": ie_pin,
                "fec_communication_costs": cc_pin,
                "fec_electioneering_communications": ec_pin,
                "fec_legal_parties": leg_pin,
                "fec_lobbyist_registrations": lob_pin,
                "fec_disbursements": disb_pin,
            },
        )
    )
    rels = out.rel_claim.to_pylist()
    by_type = {}
    for r in rels:
        by_type.setdefault(r["relationship_type"], []).append(r)

    assert len(by_type["supports_candidate"]) == 2
    ie_sup = next(r for r in by_type["supports_candidate"] if r["asserted_by"] == "fec:independent-expenditures")
    assert "total_usd=75000.00" in ie_sup["role_detail"]  # Memo X excluded from total!
    assert len(by_type["opposes_candidate"]) == 1
    assert len(by_type["electioneering_about_candidate"]) == 1
    assert "allocated_candidate_usd=40000.00" in by_type["electioneering_about_candidate"][0]["role_detail"]

    # Legal respondent: ONLY C00100001 survives (IND dropped)
    assert len(by_type["fec_enforcement_respondent"]) == 1
    assert by_type["fec_enforcement_respondent"][0]["subject_identifier"] == "C00100001"

    # Lobbyist PAC: contiguous 2022+2024 cycles collapsed into single 2021-01-01..2024-12-31 span
    assert len(by_type["lobbyist_connected_pac"]) == 1
    assert by_type["lobbyist_connected_pac"][0]["valid_from"] == date(2021, 1, 1)
    assert by_type["lobbyist_connected_pac"][0]["valid_through"] == date(2024, 12, 31)

    # Corporate disbursements: ONLY Verizon survives (IND, payroll, refund, person name dropped!)
    assert len(by_type["paid_vendor"]) == 1
    assert by_type["paid_vendor"][0]["object_system"] == "sec"
    assert by_type["paid_vendor"][0]["object_identifier"] == "0000732712"


def test_fec_institutional_refuses_planted_contributor_column(tmp_path: Path) -> None:
    bad_pin = _pin(
        tmp_path / "fec_disbursements.parquet",
        pa.table({
            "record_id": ["1"],
            "reporting_committee_id": ["C00100001"],
            "contributor_name": ["Individual Donor"],
            "contribution_receipt_amount": [Decimal("250.00")],
        }),
    )
    with pytest.raises(StatutoryWallViolationError):
        FecInstitutionalConnector().extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"fec_disbursements": bad_pin},
            )
        )


# ---------------------------------------------------------------------------
# 6. CourtListenerInstitutionalConnector Tests (5 U.S.C. 13107 & Daniel Anderl)
# ---------------------------------------------------------------------------


def test_courtlistener_institutional_educations_panels_dockets_and_bankruptcy_exclusion(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    schools_pin = _pin(
        tmp_path / "court_people_schools.parquet",
        pa.table({
            "school_id": ["10", "11", "20"],
            "name": ["Harvard University", "Harvard Univ. Alias", "Independent Law School"],
            "ein": ["042103580", "042103580", "042103580"],  # School 20 shares EIN w/ different name -> MUST NOT merge to IPEDS 166027!
            "is_alias_of_id": [None, "10", None],
        }),
    )
    edus_pin = _pin(
        tmp_path / "court_people_educations.parquet",
        pa.table({
            "education_id": ["E1", "E2"],
            "person_id": ["999001", "999002"],
            "school_id": ["11", "20"],  # 11 resolves via alias -> 10 (Harvard ipeds_unitid:166027)
            "degree_level": ["jd", "jd"],
            "degree_detail": ["Juris Doctor", "J.D."],
            "degree_year": [1995, 2001],
            "dump_date": ["2026-12-01", "2026-12-01"],
        }),
    )
    panels_pin = _pin(
        tmp_path / "court_opinion_cluster_panels.parquet",
        pa.table({
            "panel_id": ["P1", "P2", "P3", "P4", "P5"],
            "cluster_id": ["CL-100", "CL-100", "CL-100", "CL-200", "CL-200"],
            "person_id": ["999001", "999002", "999003", "999001", "999002"],
            "dump_date": ["2026-12-01"] * 5,
        }),
    )
    dockets_pin = _pin(
        tmp_path / "court_dockets.parquet",
        pa.table({
            "cl_docket_id": ["D-APA-1", "D-BK-CH7", "D-BLOCKED"],
            "court_id": ["dcd", "nyeb", "dcd"],
            "docket_number": ["1:25-cv-00100", "1:25-bk-09999", "1:25-cv-00200"],
            "nature_of_suit": ["899 Administrative Procedure Act", "422 Bankruptcy Appeal", "899 APA"],
            "case_type": ["cv", "bk", "cv"],
            "blocked": [False, False, True],
            "date_filed": ["2025-02-01", "2025-03-01", "2025-04-01"],
            "date_terminated": [None, None, None],
            "parties": [
                ["Verizon Communications Inc.", "John Private Litigant", "Individual"],
                ["Jane Consumer Debtor"],  # Bankruptcy chapter 7 -> MUST DROP!
                ["Blocked Corp Inc."],
            ],
            "attorneys": [["Solo Attorney Name"], ["Bankruptcy Atty"], ["Blocked Atty"]],
            "firms": [
                ["Covington & Burling LLP", "Jane Doe, Esq."],
                ["Debt Relief Law LLC"],
                ["Blocked Law LLP"],
            ],
        }),
    )

    conn = CourtListenerInstitutionalConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "court_people_schools": schools_pin,
                "court_people_educations": edus_pin,
                "court_opinion_cluster_panels": panels_pin,
                "court_dockets": dockets_pin,
            },
        )
    )
    rels = out.rel_claim.to_pylist()
    edu_rels = [r for r in rels if r["relationship_type"] == "educated_at"]
    assert len(edu_rels) == 2

    j1_edu = next(r for r in edu_rels if r["subject_identifier"] == "999001")
    assert j1_edu["object_system"] == "ipeds_unitid"
    assert j1_edu["object_identifier"] == "166027"

    # School 20 shared EIN with Harvard but had different name -> Tier-2 courtlistener_school, NOT ipeds_unitid:166027!
    j2_edu = next(r for r in edu_rels if r["subject_identifier"] == "999002")
    assert j2_edu["object_system"] == "courtlistener_school"
    assert j2_edu["object_identifier"] == "cl-school:20"
    assert all(ic["is_primary"] is False for ic in out.id_claim.to_pylist())

    # Panel colleagues: (999001, 999002) shared 2 clusters; (999001, 999003) & (999002, 999003) shared 1 each
    pan_rels = [r for r in rels if r["relationship_type"] == "panel_colleague_of"]
    assert len(pan_rels) == 3
    pair_12 = next(r for r in pan_rels if r["subject_identifier"] == "999001" and r["object_identifier"] == "999002")
    assert pair_12["observation_count"] == 2

    # Litigation: ONLY Verizon + Covington & Burling survive (bankruptcy, blocked, individuals, attorneys DROPPED!)
    lit_rels = [r for r in rels if r["relationship_type"] == "litigated_in_court"]
    firm_rels = [r for r in rels if r["relationship_type"] == "law_firm_appeared_in_court"]
    assert len(lit_rels) == 1
    assert lit_rels[0]["subject_system"] == "sec"
    assert lit_rels[0]["subject_identifier"] == "0000732712"
    assert len(firm_rels) == 1
    assert firm_rels[0]["subject_mention_text"] == "Covington & Burling LLP"
    assert "Debtor" not in str(rels) and "Solo Attorney" not in str(rels)


def test_courtlistener_refuses_planted_bankruptcy_pin_and_judicial_pii_columns(tmp_path: Path) -> None:
    conn = CourtListenerInstitutionalConnector()
    bk_pin = _pin(tmp_path / "courtlistener_bankruptcy_dockets.parquet", pa.table({"id": ["1"]}))
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"courtlistener_bankruptcy_dockets": bk_pin},
            )
        )

    pii_pin = _pin(
        tmp_path / "court_people_educations.parquet",
        pa.table({
            "education_id": ["E1"],
            "person_id": ["999001"],
            "school_id": ["10"],
            "home_address": ["123 Judge Home Rd"],
        }),
    )
    sch_pin = _pin(
        tmp_path / "court_people_schools.parquet",
        pa.table({"school_id": ["10"], "name": ["Harvard University"]}),
    )
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"court_people_educations": pii_pin, "court_people_schools": sch_pin},
            )
        )


# ---------------------------------------------------------------------------
# 7. CivicOversightAndVendorsConnector Tests
# ---------------------------------------------------------------------------


def test_civic_oversight_and_vendors_strips_all_payroll_and_extracts_all_seven_feeds(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    fcc_pin = _pin(
        tmp_path / "fcc_filings.parquet",
        pa.table({
            "id_submission": ["FCC-1", "FCC-EXPRESS"],
            "express_comment": [False, True],
            "viewing_status": ["Unrestricted", "Unrestricted"],
            "date_received": ["2025-06-01", "2025-06-02"],
            "filers": [[{"name": "Verizon Communications Inc."}, {"name": "John Citizen"}], [{"name": "AT&T"}]],
            "authors": [[{"name": "Individual Author"}], [{"name": "Citizen Author"}]],
            "lawfirms": [[{"name": "Wiley Rein LLP"}, {"name": "Jane Doe, Esq."}], []],
        }),
    )
    gao_pin = _pin(
        tmp_path / "gao_decisions.parquet",
        pa.table({
            "decision_number": ["B-422001", "B-422002", "B-999999"],
            "decision_type": ["Bid Protest Decision", "Bid Protest Decision", "Appropriations Decision"],
            "title": [
                "Lockheed Martin Corp. &mdash; Reconsideration",
                "John Doe Pro Se",  # Natural person pro se -> MUST DROP!
                "Agency Budget Opinion",  # Not a bid protest -> MUST DROP!
            ],
            "topics": [["Department of Defense"], ["Department of Defense"], ["Appropriations"]],
            "outcome": ["denied", "dismissed", ""],
            "decided_date": [date(2025, 4, 10), date(2025, 4, 11), date(2025, 4, 12)],
        }),
    )
    sc_pin = _pin(
        tmp_path / "scorecard_publishers.parquet",
        pa.table({
            "publisher_id": ["lcv"],
            "name": ["League of Conservation Voters"],
            "abbreviation": ["LCV"],
            "aliases": [["LCV Action"]],
        }),
    )
    house_pin = _pin(
        tmp_path / "house_disbursements.parquet",
        pa.table({
            "source_record_number": [1, 2, 3, 4, 5],
            "report_year": [2025] * 5,
            "row_kind": ["transaction", "transaction", "transaction", "subtotal", "transaction"],
            "budget_object_class": [
                "OTHER SERVICES",
                "PERSONNEL COMPENSATION",  # MUST DROP!
                "RENT, COMMUNICATION, UTILITIES",
                "OTHER SERVICES",  # subtotal -> MUST DROP!
                "OTHER SERVICES",
            ],
            "budget_object_code": ["2500", "1101", "1200", "2500", "2500"],  # 1101 & 1200 payroll -> MUST DROP!
            "cost_category": ["OPERATING", "PERSONNEL", "BENEFITS", "OPERATING", "OPERATING"],
            "vendor_name": [
                "Verizon Communications Inc.",
                "DOE, JANE STAFF",
                "Acme Benefits Corp.",
                "Verizon Communications Inc.",
                "SMITH, JOHN",  # Individual payee -> MUST DROP!
            ],
            "description": ["TELECOM", "LEGISLATIVE ASSISTANT", "FRINGE", "SUBTOTAL", "REIMBURSEMENT"],
            "transaction_date": [date(2025, 3, 15)] * 5,
            "amount": [Decimal("4500.00"), Decimal("5200.00"), Decimal("1000.00"), Decimal("99999.00"), Decimal("300.00")],
        }),
    )
    senate_pin = _pin(
        tmp_path / "senate_disbursements.parquet",
        pa.table({
            "document": ["S-1", "S-2", "S-3"],
            "report_year": [2025, 2025, 2025],
            "row_kind": ["transaction", "payroll", "transaction"],  # payroll MUST DROP!
            "payee": ["Cloudflare Inc.", "STAFF, JANE", "John Individual"],
            "description": ["CLOUD SERVICES", "CHIEF OF STAFF", "CONSULTING"],
            "date_posted": [date(2025, 5, 1)] * 3,
            "amount": [Decimal("12000.00"), Decimal("8500.00"), Decimal("1500.00")],
        }),
    )
    e527_pin = _pin(
        tmp_path / "irs527_expenditures.parquet",
        pa.table({
            "sched_b_id": ["SB-1", "SB-IND", "SB-PAY"],
            "ein": ["521234567", "521234567", "521234567"],
            "org_name": ["Civic Victory 527 Committee"] * 3,
            "recipient_name": ["Apex Media Strategies LLC", "Jane Field Organizer", "Payroll Partner LLC"],
            "recipient_address_state": ["DC", "VA", "DC"],
            "recipient_occupation": ["", "ORGANIZER", ""],  # Populated occupation -> individual -> MUST DROP!
            "expenditure_purpose": ["DIGITAL ADVERTISING", "CANVASSING", "STAFF PAYROLL"],
            "expenditure_date": [date(2024, 10, 1)] * 3,
            "expenditure_amount": [Decimal("85000.00"), Decimal("1200.00"), Decimal("5000.00")],
        }),
    )
    evc_pin = _pin(
        tmp_path / "election_vendor_checkbooks.parquet",
        pa.table({
            "record_uid": ["evc-001", "evc-002"],
            "Year": [2024, 2024],
            "fiscal_year": [2024, 2024],
            "State_Abbr": ["IL", "IL"],
            "jurisdiction_fips": ["1714000000", "1714000000"],
            "county_fips_2022": ["17031", "17031"],
            "jurisdiction_name": ["City of Chicago", "City of Chicago"],
            "vendor_canonical": ["ES&S", "ES&S"],
            "product_category": ["tabulators", "ballot_printing"],
            "award_or_paid_usd": [100000.0, 25000.0],
            "start_date": ["2024-02-01", "2024-06-01"],
            "end_date": ["2024-12-31", "2024-12-31"],
        }),
    )

    conn = CivicOversightAndVendorsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "fcc_filings": fcc_pin,
                "gao_decisions": gao_pin,
                "scorecard_publishers": sc_pin,
                "house_disbursements": house_pin,
                "senate_disbursements": senate_pin,
                "irs527_expenditures": e527_pin,
                "election_vendor_checkbooks": evc_pin,
            },
        )
    )

    rels = out.rel_claim.to_pylist()
    by_type = {}
    for r in rels:
        by_type.setdefault(r["relationship_type"], []).append(r)

    assert len(by_type["filed_at_fcc"]) == 1
    assert by_type["filed_at_fcc"][0]["subject_identifier"] == "0000732712"
    assert len(by_type["represented_before_fcc"]) == 1
    assert by_type["represented_before_fcc"][0]["subject_mention_text"] == "Wiley Rein LLP"

    assert len(by_type["protested_procurement_at"]) == 1
    assert by_type["protested_procurement_at"][0]["subject_mention_text"] == "Lockheed Martin Corp."
    assert by_type["protested_procurement_at"][0]["object_identifier"] == "defense-department"

    # Scorecards: Tier-2 publisher + short & alias labels
    pub_obs = [o for o in out.entity_obs.to_pylist() if o["anchor_system"] == "scorecard_publisher"]
    assert len(pub_obs) == 1
    assert pub_obs[0]["anchor_identifier"] == "scorecard-pub:lcv"
    labels = {(lb["label_kind"], lb["label"]) for lb in out.label_claim.to_pylist()}
    assert ("short", "LCV") in labels
    assert ("alias", "LCV Action") in labels

    # Disbursements: strictly 1 House + 1 Senate + 1 IRS 527 corporate vendor (ZERO payroll, ZERO individuals!)
    paid = by_type["paid_vendor"]
    assert len(paid) == 3
    house_paid = next(r for r in paid if r["asserted_by"] == "house:vendor-disbursements")
    assert house_paid["object_identifier"] == "0000732712"
    assert "total_usd=4500.00" in house_paid["role_detail"]
    senate_paid = next(r for r in paid if r["asserted_by"] == "senate:vendor-disbursements")
    assert senate_paid["object_mention_text"] == "Cloudflare Inc."
    irs527_paid = next(r for r in paid if r["asserted_by"] == "irs527:vendor-expenditures")
    assert irs527_paid["object_mention_text"] == "Apex Media Strategies LLC"

    # Election vendor checkbooks (eavs-clc)
    evc_rels = by_type["election_vendor_paid_by"]
    assert len(evc_rels) == 1
    assert evc_rels[0]["subject_identifier"] == "elec-vendor:es-s"
    assert evc_rels[0]["object_identifier"] == "elec-gov:IL:1714000000"
    assert "total_usd=125000.00" in evc_rels[0]["role_detail"]
    assert evc_rels[0]["evidence_locator"].startswith("eavs-clc:election_vendor_checkbooks@sha256:")


# ---------------------------------------------------------------------------
# 8. StateLobbyingAndTravelConnector Tests
# ---------------------------------------------------------------------------


def test_state_lobbying_and_senate_travel_bridge_openstates_charters_and_xml(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    ca_pin = _pin(
        tmp_path / "state_lobbying_ca.parquet",
        pa.table({
            "record_id": ["CA-1", "CA-2"],
            "state_code": ["CA", "CA"],
            "filing_year": [2025, 2025],
            "lobbyist_id": ["L100", "L200"],
            "lobbyist_name": ["Elena Vance", "Hon. Robert Bench"],  # Bench is a judge -> MUST NOT link dual employment!
            "firm_id": ["F10", "F10"],
            "firm_name": ["Capitol Advocacy LLC", "Capitol Advocacy LLC"],
            "client_id": ["C99", "C99"],
            "client_name": ["Acme Energy Corp.", "Acme Energy Corp."],
            "client_state_charter_id": ["US-CA:C999111", "US-CA:C999111"],
            "bill_id": ["AB-1234", None],
            "position": ["support", None],
            "compensation_usd": [Decimal("60000.00"), Decimal("0.00")],
            "official_dual_role": ["State Assemblymember", "Superior Court Judge"],
            "openstates_person_id": [None, None],
        }),
    )
    tx_pin = _pin(
        tmp_path / "state_lobbying_tx.parquet",
        pa.table({
            "record_id": ["TX-1"],
            "state_code": ["TX"],
            "filing_year": [2025],
            "lobbyist_id": ["L300"],
            "lobbyist_name": ["Alex Taylor"],  # Matches 2 TX OpenStates legislators -> ambiguous -> review_queue!
            "firm_id": ["F20"],
            "firm_name": ["Lone Star Strategies LLC"],
            "client_id": ["C50"],
            "client_name": ["Texas Grid Association"],
            "official_dual_role": ["State Representative"],
        }),
    )

    # Raw Senate GiftRule ZIP (matching spicy_docs.sources.senate_travel schema!)
    xml_payload = (
        b'<?xml version="1.0" encoding="utf-8"?>'
        b"<GiftRule>"
        b'  <dbo.filer LastName="STAFFER" FirstName="JUNIOR">'
        b'    <dbo.Office OfficeName="SMITH, JOHN">'
        b'      <dbo.Document ReportingYear="2025" BeginTravelDate="04/10/2025" EndTravelDate="04/12/2025" '
        b'        DateReceived="04/25/2025" SponsorName="Aspen Institute" Destination="Aspen, CO">'
        b'        <dbo.Reports ReportTitle="Employee Reimbursed Travel" '
        b'          DocURL="https://giftrule-disclosure.senate.gov/media/2025/trip1.pdf" />'
        b"      </dbo.Document>"
        b'      <dbo.Document ReportingYear="2025" BeginTravelDate="05/01/2025" EndTravelDate="05/03/2025" '
        b'        DateReceived="05/15/2025" SponsorName="Individual">'
        b'        <dbo.Reports ReportTitle="Member Reimbursed Travel" '
        b'          DocURL="https://giftrule-disclosure.senate.gov/media/2025/trip2.pdf" />'
        b"      </dbo.Document>"
        b"    </dbo.Office>"
        b"  </dbo.filer>"
        b"</GiftRule>"
    )
    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("giftrule.xml", xml_payload)
    travel_zip_pin = _raw_pin(tmp_path / "giftruledata.zip", zip_buf.getvalue())

    conn = StateLobbyingAndTravelConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "state_lobbying:ca": ca_pin,
                "state_lobbying:tx": tx_pin,
                "senate_travel_xml": travel_zip_pin,
            },
        )
    )

    rels = out.rel_claim.to_pylist()
    by_type = {}
    for r in rels:
        by_type.setdefault(r["relationship_type"], []).append(r)

    # state_lobbies_for bridges straight into Wave 4A state_charter:US-CA:C999111!
    ca_lob = next(r for r in by_type["state_lobbies_for"] if r["object_system"] == "state_charter")
    assert ca_lob["object_identifier"] == "US-CA:C999111"
    assert "compensation_usd=60000.00" in ca_lob["role_detail"]

    assert len(by_type["state_lobbyist_at"]) == 3
    assert len(by_type["state_lobbied_bill"]) == 1
    assert by_type["state_lobbied_bill"][0]["object_identifier"] == "sbill:ca:2025:ab-1234"

    # Dual employment: Elena Vance uniquely resolves to OpenStates ocd_person; Judge excluded; Alex Taylor held!
    dual = by_type["state_official_dual_employment"]
    assert len(dual) == 1
    assert dual[0]["subject_identifier"] == "ocd-person/11111111-1111-1111-1111-111111111111"

    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["category"] == "state-dual-employment-ambiguous"

    # Senate travel: Aspen Institute (sam:UEIASPEN0001) -> Senator bioguide:S000148; junior staffer NEVER minted;
    # Individual sponsor dropped!
    travel = by_type["sponsored_official_travel"]
    assert len(travel) == 1
    assert travel[0]["subject_system"] == "sam"
    assert travel[0]["subject_identifier"] == "UEIASPEN0001"
    assert travel[0]["object_system"] == "bioguide"
    assert travel[0]["object_identifier"] == "S000148"
    assert "STAFFER" not in str(out.entity_obs.to_pylist()) + str(rels)


def test_state_lobbying_refuses_pii_columns_and_travel_refuses_xxe_doctype(tmp_path: Path) -> None:
    conn = StateLobbyingAndTravelConnector()
    pii_pin = _pin(
        tmp_path / "state_lobbying_ca.parquet",
        pa.table({
            "record_id": ["1"],
            "state_code": ["CA"],
            "filing_year": [2025],
            "home_address": ["123 Private Home"],
        }),
    )
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"state_lobbying:ca": pii_pin},
            )
        )

    xxe_pin = _raw_pin(tmp_path / "bad_travel.xml", b'<?xml version="1.0"?><!DOCTYPE foo><GiftRule/>')
    with pytest.raises(ValueError, match="DOCTYPE"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"senate_travel_xml": xxe_pin},
            )
        )
