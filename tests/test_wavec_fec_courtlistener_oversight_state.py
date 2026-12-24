"""Unit and negative-control tests for Wave C Connectors 5-8 (FEC Institutional, CourtListener, Oversight/Vendors, State Lobbying & Travel)."""

from __future__ import annotations

import hashlib
import io
import re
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
        "org_id": ["org:harvard", "org:verizon", "org:acme_ca", "org:aspen", "org:ca_leg"],
        "canonical_name": [
            "Harvard University",
            "Verizon Communications Inc.",
            "Acme Energy Corp.",
            "Aspen Institute",
            "California State Legislature",
        ],
        "state": ["MA", "NY", "CA", "DC", "CA"],
        "status": ["active", "active", "active", "active", "active"],
        "audience": ["publishable", "publishable", "publishable", "publishable", "publishable"],
    })
    people = pa.table({
        "person_id": ["per:sen1", "per:rep1", "per:stleg1", "per:dup1", "per:dup2", "per:judge1", "per:judbio"],
        "canonical_name": [
            "John Smith",
            "Pat HouseRep",
            "Elena Vance",
            "Alex Taylor",
            "Alex Taylor",
            "Hon. Robert Bench",
            "Hon. Judge ExSenator",
        ],
        "state": ["OH", "OH", "CA", "TX", "TX", "CA", "VA"],
        "primary_role": [
            "legislator", "legislator", "state_legislator", "state_legislator", "state_legislator",
            "judge", "legislator",
        ],
        "status": ["active"] * 7,
        "audience": ["publishable"] * 7,
    })
    ids = pa.table({
        "entity_kind": [
            "organization", "organization", "organization", "organization", "organization", "organization",
            "person", "person", "person", "person", "person", "person", "person", "person", "person",
        ],
        "org_id": [
            "org:harvard", "org:harvard", "org:verizon", "org:acme_ca", "org:aspen", "org:ca_leg",
            None, None, None, None, None, None, None, None, None,
        ],
        "person_id": [
            None, None, None, None, None, None,
            "per:sen1", "per:sen1",  # bioguide + lis -> verified Senator!
            "per:rep1",              # bioguide ONLY (House Rep, no lis!) -> MUST fall back to us-senate (P1-6)!
            "per:stleg1", "per:dup1", "per:dup2", "per:judge1",
            "per:judbio", "per:judbio",  # holds BOTH bioguide AND fjc -> excluded as judicial (P1-6)!
        ],
        "source_system": [
            "ipeds_unitid", "ein", "sec", "state_charter", "sam", "ocd_organization",
            "bioguide", "lis",
            "bioguide",
            "ocd_person", "ocd_person", "ocd_person", "courtlistener_person",
            "bioguide", "fjc",
        ],
        "source_identifier": [
            "166027", "042103580", "0000732712", "US-CA|C999111", "UEIASPEN0001",
            "ocd-organization/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "S000148", "S300",
            "H000001",
            "ocd-person/11111111-1111-1111-1111-111111111111",
            "ocd-person/22222222-2222-2222-2222-222222222222",
            "ocd-person/33333333-3333-3333-3333-333333333333",
            "999001",
            "J000001", "1390001",
        ],
        "is_primary": [
            True, False, True, True, True, True,
            True, False, True, True, True, True, True, True, False,
        ],
        "audience": ["publishable"] * 15,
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
# 5. FecInstitutionalConnector Tests (52 U.S.C. 30111(a)(4) Walled + P0-5/P1-3/P1-4)
# ---------------------------------------------------------------------------


def test_fec_institutional_extracts_all_six_tables_handles_bool_refund_and_dedups_legal(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    ie_pin = _pin(
        tmp_path / "fec_independent_expenditures.parquet",
        pa.table({
            "record_id": ["IE-1", "IE-2", "IE-MEMO", "IE-ZERO", "IE-OPP", "IE-BAD-CAND"],
            "reporting_committee_id": ["C00100001", "C00100001", "C00100001", "C00100001", "C00100002", "C00100002"],
            "spender_native_id": ["C00100001", "C00100001", "C00100001", "C00100001", "C00100002", "C00100002"],
            "candidate_id": ["H8OH01001", "H8OH01001", "H8OH01001", "H8OH01001", "H8OH01001", "H8OH0100A"],  # Last fails P1-4 regex!
            "support_oppose_code": ["S", "S", "S", "S", "O", "O"],
            "source_cycle": [2024, 2024, 2024, 2024, 2024, 2024],
            "amount": [Decimal("50000.00"), Decimal("25000.00"), Decimal("99999.00"), Decimal("0.00"), Decimal("10000.00"), Decimal("5000.00")],
            "memo_indicator": ["", "", "X", "", "", ""],  # P0-5: Memo X & amount<=0 dropped BEFORE aggregation!
            "expenditure_date": [date(2024, 9, 1), date(2024, 10, 1), date(2024, 10, 2), date(2024, 10, 3), date(2024, 10, 5), date(2024, 10, 6)],
            "dissemination_date": [date(2024, 9, 5), date(2024, 10, 5), date(2024, 10, 6), date(2024, 10, 6), date(2024, 10, 6), date(2024, 10, 6)],
        }),
    )
    cc_pin = _pin(
        tmp_path / "fec_communication_costs.parquet",
        pa.table({
            "record_id": ["CC-1", "CC-MEMO-ONLY"],
            "reporting_entity_id": ["C00100001", "C00100002"],
            "reporting_entity_name": ["Civic Action PAC", "Zero PAC"],
            "candidate_id": ["S0NY00001", "S0NY00001"],
            "support_oppose_code": ["S", "S"],
            "source_cycle": [2024, 2024],
            "amount": [Decimal("12000.00"), Decimal("0.00")],  # P0-5: $0.00 row MUST emit ZERO edges!
            "transaction_date": [date(2024, 8, 15), date(2024, 8, 16)],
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
    # P1-3: Repeat FEC legal respondent across TWO MURs collapses into 1 PK row with observation_count == 2!
    leg_pin = _pin(
        tmp_path / "fec_legal_parties.parquet",
        pa.table({
            "record_id": ["LP-1", "LP-2", "LP-IND"],
            "matter_id": ["MUR-8100", "MUR-8250", "MUR-8100"],
            "role": ["Respondent", "Respondent", "Respondent"],
            "reported_name": ["Civic Action PAC", "Civic Action PAC", "John Private Citizen"],
            "native_entity_id": ["C00100001", "C00100001", ""],
            "entity_type": ["COM", "COM", "IND"],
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
    # P0-5: REAL boolean column `source_refund_or_excess_disposal` = False MUST NOT drop Verizon!
    # Also test memo-only vendor emits ZERO $0.00 edges!
    disb_pin = _pin(
        tmp_path / "fec_disbursements.parquet",
        pa.table({
            "record_id": ["D-CORP", "D-MEMO-ONLY", "D-IND", "D-PAYROLL", "D-REFUND", "D-PERSON-NAME"],
            "reporting_committee_id": ["C00100001"] * 6,
            "payee_organization": [
                "Verizon Communications Inc.",
                "Memo Only Vendor LLC",
                "",
                "Acme Payroll Services LLC",
                "Verizon Communications Inc.",
                "",
            ],
            "payee_name": [
                "Verizon Communications Inc.",
                "Memo Only Vendor LLC",
                "Jane Staffer",
                "Acme Payroll Services LLC",
                "Verizon Communications Inc.",
                "SMITH, JOHN",
            ],
            "payee_first_name": ["", "", "Jane", "", "", "John"],
            "payee_last_name": ["", "", "Staffer", "", "", "Smith"],
            "entity_type": ["ORG", "ORG", "IND", "ORG", "ORG", ""],
            "payee_type": ["ORG", "ORG", "IND", "ORG", "ORG", ""],
            "payee_state": ["NY", "DC", "VA", "DC", "NY", "OH"],
            "purpose": ["TELECOM SERVICES", "TELECOM SERVICES", "CONSULTING", "STAFF PAYROLL", "CONTRIBUTION REFUND", "TRAVEL"],
            "source_cycle": [2024] * 6,
            "amount": [Decimal("15000.00"), Decimal("4000.00"), Decimal("2000.00"), Decimal("8000.00"), Decimal("500.00"), Decimal("400.00")],
            "transaction_date": [date(2024, 6, 1)] * 6,
            "memo_indicator": ["", "X", "", "", "", ""],
            "source_refund_or_excess_disposal": pa.array([False, False, False, False, True, False], type=pa.bool_()),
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
    by_type: dict[str, list[dict[str, object]]] = {}
    for r in rels:
        by_type.setdefault(str(r["relationship_type"]), []).append(r)

    assert len(by_type["supports_candidate"]) == 2
    ie_sup = next(r for r in by_type["supports_candidate"] if r["asserted_by"] == "fec:independent-expenditures")
    assert "total_usd=75000.00" in str(ie_sup["role_detail"])
    assert ie_sup["observation_count"] == 2
    assert len(by_type["opposes_candidate"]) == 1  # Bad candidate ID H8OH0100A rejected!
    assert len(by_type["electioneering_about_candidate"]) == 1
    assert "allocated_candidate_usd=40000.00" in str(by_type["electioneering_about_candidate"][0]["role_detail"])

    # P1-3: Repeat MURs collapsed into 1 PK row!
    assert len(by_type["fec_enforcement_respondent"]) == 1
    resp = by_type["fec_enforcement_respondent"][0]
    assert resp["subject_identifier"] == "C00100001"
    assert resp["observation_count"] == 2
    assert "matter_count=2" in str(resp["role_detail"])

    assert len(by_type["lobbyist_connected_pac"]) == 1
    assert by_type["lobbyist_connected_pac"][0]["valid_from"] == date(2021, 1, 1)
    assert by_type["lobbyist_connected_pac"][0]["valid_through"] == date(2024, 12, 31)

    # P0-5: Boolean False refund flag ALLOWED Verizon (sec:0000732712); memo-only, IND, payroll, True refund, person dropped!
    assert len(by_type["paid_vendor"]) == 1
    assert by_type["paid_vendor"][0]["object_system"] == "sec"
    assert by_type["paid_vendor"][0]["object_identifier"] == "0000732712"
    assert "total_usd=15000.00" in str(by_type["paid_vendor"][0]["role_detail"])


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
# 6. CourtListenerInstitutionalConnector Tests (5 U.S.C. 13107 + P1-2/P1-3/P1-4)
# ---------------------------------------------------------------------------


def test_courtlistener_institutional_educations_panels_dockets_and_bankruptcy_exclusion(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    schools_pin = _pin(
        tmp_path / "court_people_schools.parquet",
        pa.table({
            "school_id": ["10", "11", "20"],
            "name": ["Harvard University", "Harvard Univ. Alias", "Independent Law School"],
            "ein": ["042103580", "042103580", "042103580"],
            "is_alias_of_id": [None, "10", None],
        }),
    )
    # P1-3: Same judge earned JD + LLM at Harvard in 1995 -> collapses cleanly to 1 PK row!
    edus_pin = _pin(
        tmp_path / "court_people_educations.parquet",
        pa.table({
            "education_id": ["E1", "E1B", "E2"],
            "person_id": ["999001", "999001", "999002"],
            "school_id": ["11", "10", "20"],
            "degree_level": ["jd", "llm", "jd"],
            "degree_detail": ["Juris Doctor", "Master of Laws", "J.D."],
            "degree_year": [1995, 1995, 2001],
            "dump_date": ["2026-12-01", "2026-12-01", "2026-12-01"],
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
    # P1-2 + P1-4: Exclude bankruptcy court IDs (`deb`, `bap9`) and `-cr-` docket even with BLANK case_type!
    # Exclude underscore court_id (`bad_court`), while Nebraska Supreme Court (`neb`) is NOT federal bankruptcy!
    dockets_pin = _pin(
        tmp_path / "court_dockets.parquet",
        pa.table({
            "cl_docket_id": ["D-APA-1", "D-NEB-OK", "D-BK-DEB", "D-BK-BAP9", "D-CRIM-BLANK", "D-BAD-CID", "D-BLOCKED"],
            "court_id": ["dcd", "neb", "deb", "bap9", "dcd", "bad_court", "dcd"],
            "docket_number": [
                "1:25-cv-00100", "S-25-0010", "25-10001", "25-6001",
                "1:25-cr-00555", "1:25-cv-00300", "1:25-cv-00200",
            ],
            "nature_of_suit": ["899 Administrative Procedure Act", "Civil", "", "", "", "899 APA", "899 APA"],
            "case_type": ["cv", "cv", "", "", "", "cv", "cv"],
            "blocked": [False, False, False, False, False, False, True],
            "date_filed": ["2025-02-01"] * 7,
            "date_terminated": [None] * 7,
            "parties": [
                ["Verizon Communications Inc.", "John Private Litigant", "Dr. John Law"],
                ["Omaha Energy Corp."],
                ["Delaware Consumer Debtor Inc."],
                ["BAP Debtor Corp."],
                ["Criminal Defendant Corp."],
                ["Underscore Court Corp."],
                ["Blocked Corp Inc."],
            ],
            "attorneys": [["Solo Attorney Name"]] * 7,
            "firms": [
                ["Covington & Burling LLP", "Jane Doe, Esq.", "John & Mary Smith"],
                [],
                ["Bankruptcy Firm LLP"],
                [],
                [],
                [],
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

    # P1-3: Judge 999001's JD + LLM at Harvard in 1995 collapsed into 1 PK row with observation_count == 2!
    j1_edu = next(r for r in edu_rels if r["subject_identifier"] == "999001")
    assert j1_edu["object_system"] == "ipeds_unitid"
    assert j1_edu["object_identifier"] == "166027"
    assert j1_edu["observation_count"] == 2
    assert "degree_levels=jd,llm" in j1_edu["role_detail"]

    # P0-2: School 20 shares base EIN 042103580 with Harvard -> Tier-2 courtlistener_school with ZERO conflicting EIN id_claim!
    j2_edu = next(r for r in edu_rels if r["subject_identifier"] == "999002")
    assert j2_edu["object_system"] == "courtlistener_school"
    assert j2_edu["object_identifier"] == "cl-school:20"
    assert out.id_claim.num_rows == 0  # 042103580 already in base_orgs -> no conflicting id_claim!

    pan_rels = [r for r in rels if r["relationship_type"] == "panel_colleague_of"]
    assert len(pan_rels) == 3
    pair_12 = next(r for r in pan_rels if r["subject_identifier"] == "999001" and r["object_identifier"] == "999002")
    assert pair_12["observation_count"] == 2

    # P0-3 + P1-2 + P1-4: ONLY Verizon (org_mention — no bare-name SEC merge!) on dcd + Omaha Energy on neb survive!
    lit_rels = [r for r in rels if r["relationship_type"] == "litigated_in_court"]
    firm_rels = [r for r in rels if r["relationship_type"] == "law_firm_appeared_in_court"]
    assert len(lit_rels) == 2
    assert {r["object_identifier"] for r in lit_rels} == {"dcd", "neb"}
    assert all(r["subject_system"] == "org_mention" for r in lit_rels)
    assert len(firm_rels) == 1
    assert firm_rels[0]["subject_mention_text"] == "Covington & Burling LLP"
    for forbidden in ("Debtor", "Criminal", "Underscore", "Blocked", "John Law", "Mary Smith"):
        assert forbidden not in str(rels)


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
# 7. CivicOversightAndVendorsConnector Tests (P0-2/P0-3/P0-5/P0-6/P1-4/P2-2/P2-4)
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
                "John Doe Pro Se",
                "Agency Budget Opinion",
            ],
            # P2-2: Verify scalar string topic does NOT split into individual characters!
            "topics": ["Department of Defense", "Department of Defense", "Appropriations"],
            "outcome": ["denied", "dismissed", ""],
            "decided_date": [date(2025, 4, 10), date(2025, 4, 11), date(2025, 4, 12)],
        }),
    )
    # P2-4: Underscore preserved in scorecard publisher_id; P0-3: ZERO bare-name E2 id_claims!
    sc_pin = _pin(
        tmp_path / "scorecard_publishers.parquet",
        pa.table({
            "publisher_id": ["lcv_action"],
            "name": ["League of Conservation Voters"],
            "abbreviation": ["LCV"],
            "aliases": [["LCV Action"]],
        }),
    )
    house_pin = _pin(
        tmp_path / "house_disbursements.parquet",
        pa.table({
            "source_record_number": [1, 2, 3, 4, 5, 6],
            "report_year": [2025] * 6,
            "row_kind": ["transaction", "transaction", "transaction", "subtotal", "transaction", "transaction"],
            "budget_object_class": [
                "OTHER SERVICES",
                "PERSONNEL COMPENSATION",
                "RENT, COMMUNICATION, UTILITIES",
                "OTHER SERVICES",
                "OTHER SERVICES",
                "OTHER SERVICES",
            ],
            "budget_object_code": ["2500", "1101", "1200", "2500", "2500", "2500"],
            "cost_category": ["OPERATING", "PERSONNEL", "BENEFITS", "OPERATING", "OPERATING", "OPERATING"],
            "vendor_name": [
                "Verizon Communications Inc.",
                "DOE, JANE STAFF",
                "Acme Benefits Corp.",
                "Verizon Communications Inc.",
                "SMITH, JOHN",
                "Cloudflare Inc.",
            ],
            "description": ["TELECOM", "LEGISLATIVE ASSISTANT", "FRINGE", "SUBTOTAL", "TRAVEL", "EXPENSE REIMBURSEMENT"],
            "transaction_date": [date(2025, 3, 15)] * 6,
            "amount": [Decimal("4500.00"), Decimal("5200.00"), Decimal("1000.00"), Decimal("99999.00"), Decimal("300.00"), Decimal("120.00")],
        }),
    )
    # P0-5: Senate OMB 1101 / payroll class & refund description dropped even when row_kind='transaction'!
    senate_pin = _pin(
        tmp_path / "senate_disbursements.parquet",
        pa.table({
            "document": ["S-1", "S-2", "S-3", "S-4", "S-5"],
            "report_year": [2025] * 5,
            "row_kind": ["transaction", "payroll", "transaction", "transaction", "transaction"],
            "budget_object_code": ["2500", "1101", "2500", "1101", "2500"],
            "payee": ["Cloudflare Inc.", "STAFF, JANE", "John Individual", "Staffing Benefits LLC", "Refund Vendor Corp."],
            "description": ["CLOUD SERVICES", "CHIEF OF STAFF", "CONSULTING", "PAYROLL", "VENDOR REFUND"],
            "date_posted": [date(2025, 5, 1)] * 5,
            "amount": [Decimal("12000.00"), Decimal("8500.00"), Decimal("1500.00"), Decimal("4000.00"), Decimal("500.00")],
        }),
    )
    # P0-2 + P0-5: IRS 527 uses dedicated `irs527_org` AND drops populated `recipient_employer`!
    e527_pin = _pin(
        tmp_path / "irs527_expenditures.parquet",
        pa.table({
            "sched_b_id": ["SB-1", "SB-IND", "SB-EMP", "SB-PAY"],
            "ein": ["521234567", "521234567", "521234567", "521234567"],
            "org_name": ["Civic Victory 527 Committee"] * 4,
            "recipient_name": ["Apex Media Strategies LLC", "Jane Field Organizer", "Employed Individual LLC", "Payroll Partner LLC"],
            "recipient_address_state": ["DC", "VA", "DC", "DC"],
            "recipient_occupation": ["", "ORGANIZER", "", ""],
            "recipient_employer": ["", "", "Some Campaign Employer", ""],  # P0-5 populated recipient_employer -> MUST DROP!
            "expenditure_purpose": ["DIGITAL ADVERTISING", "CANVASSING", "CONSULTING", "STAFF PAYROLL"],
            "expenditure_date": [date(2024, 10, 1)] * 4,
            "expenditure_amount": [Decimal("85000.00"), Decimal("1200.00"), Decimal("3000.00"), Decimal("5000.00")],
        }),
    )
    # P1-4: Omit `fiscal_year` column completely AND plant invalid 1-digit FIPS ("5") to test schema & grammar guards!
    evc_pin = _pin(
        tmp_path / "election_vendor_checkbooks.parquet",
        pa.table({
            "record_uid": ["evc-001", "evc-002", "evc-bad-fips"],
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["IL", "IL", "IL"],
            "jurisdiction_fips": ["1714000000", "1714000000", "5"],  # "5" violates 2..10 digit FIPS!
            "county_fips_2022": ["17031", "17031", "5"],
            "jurisdiction_name": ["City of Chicago", "City of Chicago", "Bad County"],
            "vendor_canonical": ["ES&S", "ES&S", "ES&S"],
            "product_category": ["tabulators", "ballot_printing", "tabulators"],
            "award_or_paid_usd": [100000.0, 25000.0, 9000.0],
            "start_date": ["2024-02-01", "2024-06-01", "2024-03-01"],
            "end_date": ["2024-12-31", "2024-12-31", "2024-12-31"],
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
    by_type: dict[str, list[dict[str, object]]] = {}
    for r in rels:
        by_type.setdefault(str(r["relationship_type"]), []).append(r)

    # P0-3: FCC has no state -> org_mention (no unsafe bare-name SEC merge!)
    assert len(by_type["filed_at_fcc"]) == 1
    assert by_type["filed_at_fcc"][0]["subject_system"] == "org_mention"
    assert by_type["filed_at_fcc"][0]["subject_mention_text"] == "Verizon Communications Inc."
    assert len(by_type["represented_before_fcc"]) == 1
    assert by_type["represented_before_fcc"][0]["subject_mention_text"] == "Wiley Rein LLP"

    assert len(by_type["protested_procurement_at"]) == 1
    assert by_type["protested_procurement_at"][0]["subject_mention_text"] == "Lockheed Martin Corp."
    assert by_type["protested_procurement_at"][0]["object_identifier"] == "defense-department"

    # P2-4: Underscore preserved in scorecard publisher ID!
    pub_obs = [o for o in out.entity_obs.to_pylist() if o["anchor_system"] == "scorecard_publisher"]
    assert len(pub_obs) == 1
    assert pub_obs[0]["anchor_identifier"] == "scorecard-pub:lcv_action"
    labels = {(lb["label_kind"], lb["label"]) for lb in out.label_claim.to_pylist()}
    assert ("short", "LCV") in labels
    assert ("alias", "LCV Action") in labels

    # Disbursements: strictly 1 House + 1 Senate + 1 IRS 527 corporate vendor!
    paid = by_type["paid_vendor"]
    assert len(paid) == 3
    house_paid = next(r for r in paid if r["asserted_by"] == "house:vendor-disbursements")
    assert house_paid["object_system"] == "org_mention"
    assert house_paid["object_mention_text"] == "Verizon Communications Inc."
    assert "total_usd=4500.00" in str(house_paid["role_detail"])
    senate_paid = next(r for r in paid if r["asserted_by"] == "senate:vendor-disbursements")
    assert senate_paid["object_mention_text"] == "Cloudflare Inc."
    irs527_paid = next(r for r in paid if r["asserted_by"] == "irs527:vendor-expenditures")
    assert irs527_paid["subject_system"] == "irs527_org"
    assert re.fullmatch(r"^irs527-org:[0-9a-f]{16}$", str(irs527_paid["subject_identifier"]))
    assert irs527_paid["object_mention_text"] == "Apex Media Strategies LLC"

    evc_rels = by_type["election_vendor_paid_by"]
    assert len(evc_rels) == 1
    assert evc_rels[0]["subject_identifier"] == "elec-vendor:es-s"
    assert evc_rels[0]["object_identifier"] == "elec-gov:IL:1714000000"
    assert "total_usd=125000.00" in str(evc_rels[0]["role_detail"])
    assert str(evc_rels[0]["evidence_locator"]).startswith("eavs-clc:election_vendor_checkbooks@sha256:")


# ---------------------------------------------------------------------------
# 8. StateLobbyingAndTravelConnector Tests (P1-6 / P2-1 / P2-3)
# ---------------------------------------------------------------------------


def test_state_lobbying_and_senate_travel_bridge_openstates_charters_and_senate_only(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    ca_pin = _pin(
        tmp_path / "state_lobbying_ca.parquet",
        pa.table({
            "record_id": ["CA-1", "CA-2", "CA-BAD-LOB", "CA-BAD-OCD"],
            "state_code": ["CA", "CA", "CA", "CA"],
            "filing_year": [2025, 2025, 2025, 2025],
            "lobbyist_id": ["L100", "L200", "L300", "L400"],
            # P1-6: L300 has corporate name -> MUST NOT mint state_lobbyist person!
            "lobbyist_name": ["Elena Vance", "Hon. Robert Bench", "Acme Consulting LLC", "Unverified Official"],
            "firm_id": ["F10", "F10", "F10", "F10"],
            "firm_name": ["Capitol Advocacy LLC", "Capitol Advocacy LLC", "Capitol Advocacy LLC", "Capitol Advocacy LLC"],
            "client_id": ["C99", "C99", "C99", "C99"],
            "client_name": ["Acme Energy Corp.", "Acme Energy Corp.", "Acme Energy Corp.", "Acme Energy Corp."],
            "client_state_charter_id": ["US-CA|C999111", "US-CA|C999111", "US-CA|C999111", "US-CA|C999111"],
            "bill_id": ["AB-1234", "SB-5678", None, None],
            "position": ["support", "oppose", None, None],
            "compensation_usd": [Decimal("60000.00"), Decimal("0.00"), Decimal("0.00"), Decimal("0.00")],
            "official_dual_role": ["State Assemblymember", "Superior Court Judge", None, "State Senator"],
            # P1-6: Unverified explicit OCD ID (not in base_tables!) MUST drop fail-closed!
            "openstates_person_id": [None, None, None, "ocd-person/99999999-9999-9999-9999-999999999999"],
        }),
    )
    tx_pin = _pin(
        tmp_path / "state_lobbying_tx.parquet",
        pa.table({
            "record_id": ["TX-1"],
            "state_code": ["TX"],
            "filing_year": [2025],
            "lobbyist_id": ["L300"],
            "lobbyist_name": ["Alex Taylor"],  # Ambiguous 2 TX OpenStates legislators -> review_queue!
            "firm_id": ["F20"],
            "firm_name": ["Lone Star Strategies LLC"],
            "client_id": ["C50"],
            "client_name": ["Texas Grid Association"],
            "official_dual_role": ["State Representative"],
        }),
    )

    # Raw Senate GiftRule ZIP testing:
    # 1. Verified Senator (S000148 w/ lis) -> bioguide:S000148
    # 2. House Representative (H000001 w/o lis) -> MUST fall back to us-senate (P1-6!)
    # 3. Judicial bioguide (J000001 w/ fjc) -> MUST fall back to us-senate (P1-6!)
    # 4. Individual sponsor -> DROPPED!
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
        b'    <dbo.Office OfficeName="HOUSEREP, PAT">'
        b'      <dbo.Document ReportingYear="2025" BeginTravelDate="06/01/2025" EndTravelDate="06/02/2025" '
        b'        DateReceived="06/15/2025" SponsorName="Aspen Institute" Destination="Denver, CO">'
        b'        <dbo.Reports ReportTitle="Member Reimbursed Travel" '
        b'          DocURL="https://giftrule-disclosure.senate.gov/media/2025/trip3.pdf" />'
        b"      </dbo.Document>"
        b"    </dbo.Office>"
        b'    <dbo.Office OfficeName="EXSENATOR, JUDGE">'
        b'      <dbo.Document ReportingYear="2025" BeginTravelDate="07/01/2025" EndTravelDate="07/02/2025" '
        b'        DateReceived="07/15/2025" SponsorName="Aspen Institute" Destination="Boston, MA">'
        b'        <dbo.Reports ReportTitle="Member Reimbursed Travel" '
        b'          DocURL="https://giftrule-disclosure.senate.gov/media/2025/trip4.pdf" />'
        b"      </dbo.Document>"
        b"    </dbo.Office>"
        b"  </dbo.filer>"
        b"</GiftRule>"
    )
    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("giftrule.xml", xml_payload)
    travel_zip_pin = _raw_pin(tmp_path / "giftruledata.zip", zip_buf.getvalue())

    # Normalized senate_travel Parquet with sponsor_state="DC" -> resolves Aspen Institute to sam:UEIASPEN0001!
    travel_pq_pin = _pin(
        tmp_path / "senate_travel.parquet",
        pa.table({
            "document_id": ["PQ-1"],
            "reporting_year": [2025],
            "begin_travel_date": ["2025-08-01"],
            "end_travel_date": ["2025-08-03"],
            "date_received": ["2025-08-15"],
            "report_title": ["Member Reimbursed Travel"],
            "office_name": ["SMITH, JOHN"],
            "sponsor_name": ["Aspen Institute"],
            "sponsor_state": ["DC"],
            "destination": ["Chicago, IL"],
            "bioguide_id": ["S000148"],
        }),
    )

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
                "senate_travel": travel_pq_pin,
            },
        )
    )

    obs = out.entity_obs.to_pylist()
    # P2-1: ZERO state_bill entities ever minted into entity_obs!
    assert all(o["anchor_system"] != "state_bill" for o in obs)
    # P1-6: Corporate string "Acme Consulting LLC" NEVER minted as a state_lobbyist person!
    person_obs_names = {o["canonical_name"] for o in obs if o["entity_kind"] == "person"}
    assert "Acme Consulting LLC" not in person_obs_names
    assert "Elena Vance" in person_obs_names

    rels = out.rel_claim.to_pylist()
    by_type: dict[str, list[dict[str, object]]] = {}
    for r in rels:
        by_type.setdefault(str(r["relationship_type"]), []).append(r)

    ca_lob = next(r for r in by_type["state_lobbies_for"] if r["object_system"] == "state_charter")
    assert ca_lob["object_identifier"] == "US-CA|C999111"
    assert "compensation_usd=60000.00" in str(ca_lob["role_detail"])

    # P2-1: state_lobbied_bill targets CA state legislature ocd_organization with both bills rolled into role_detail!
    assert len(by_type["state_lobbied_bill"]) == 1
    bill_rel = by_type["state_lobbied_bill"][0]
    assert bill_rel["object_system"] == "ocd_organization"
    assert bill_rel["object_identifier"] == "ocd-organization/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    assert "bills=AB-1234,SB-5678" in str(bill_rel["role_detail"])

    # P1-6: Only Elena Vance resolves; Judge excluded; unverified explicit_ocd dropped fail-closed; Alex Taylor held!
    dual = by_type["state_official_dual_employment"]
    assert len(dual) == 1
    assert dual[0]["subject_identifier"] == "ocd-person/11111111-1111-1111-1111-111111111111"

    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["category"] == "state-dual-employment-ambiguous"

    # P1-6 + P0-3:
    # - XML trip1 (no sponsor_state) -> org_mention Aspen Institute -> bioguide:S000148 (verified Senator w/ lis)
    # - XML trip3 (House Rep H000001) & trip4 (Judicial J000001) -> BOTH fall back to congressional_institution:us-senate!
    # - PQ-1 (sponsor_state='DC') -> sam:UEIASPEN0001 -> bioguide:S000148
    travel = by_type["sponsored_official_travel"]
    assert len(travel) == 4
    bio_targets = {r["object_identifier"] for r in travel if r["object_system"] == "bioguide"}
    assert bio_targets == {"S000148"}  # NEVER H000001 or J000001!
    senate_fallbacks = [r for r in travel if r["object_system"] == "congressional_institution"]
    assert len(senate_fallbacks) == 2
    assert all(r["object_identifier"] == "us-senate" for r in senate_fallbacks)
    sam_trip = next(r for r in travel if r["subject_system"] == "sam")
    assert sam_trip["subject_identifier"] == "UEIASPEN0001"
    assert "STAFFER" not in str(obs) + str(rels)


def test_state_lobbying_refuses_pii_columns_and_travel_refuses_late_lowercase_xxe(tmp_path: Path) -> None:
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

    # P2-3: Lowercase <!doctype placed past 8KB padding MUST still be rejected fail-closed!
    padded_xxe = b'<?xml version="1.0"?>' + (b"<!-- " + b"x" * 9000 + b" -->") + b"<!doctype foo><GiftRule/>"
    xxe_pin = _raw_pin(tmp_path / "bad_travel.xml", padded_xxe)
    with pytest.raises(ValueError, match="DOCTYPE"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"senate_travel_xml": xxe_pin},
            )
        )


def test_visual_review_regressions_evc_zero_dollar_and_senate_middle_name_office(tmp_path: Path) -> None:
    # 1. Election vendor checkbooks: $0.00 rows dropped; amount_bases recorded in role_detail!
    evc_pin = _pin(
        tmp_path / "election_vendor_checkbooks.parquet",
        pa.table({
            "record_uid": ["SF-ZERO", "SF-PAID", "COOK-CEIL"],
            "Year": [2013, 2024, 2024],
            "fiscal_year": [2013, 2024, 2024],
            "State_Abbr": ["CA", "CA", "IL"],
            "jurisdiction_fips": ["06075", "06075", "17031"],
            "county_fips_2022": ["06075", "06075", "17031"],
            "jurisdiction_name": ["San Francisco", "San Francisco", "Cook County"],
            "vendor_canonical": ["DOMINION", "DOMINION", "DOMINION"],
            "award_or_paid_basis": ["cash_disbursement", "cash_disbursement", "contract_ceiling_award"],
            "award_or_paid_usd": [0.0, 50000.0, 1000000.0],
        }),
    )
    evc_out = CivicOversightAndVendorsConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables={},
            scratch_dir=tmp_path / "scratch_evc",
            input_pins={"election_vendor_checkbooks": evc_pin},
        )
    )
    evc_rels = evc_out.rel_claim.to_pylist()
    assert len(evc_rels) == 2
    by_jur = {r["object_identifier"]: r for r in evc_rels}
    assert "amount_bases=cash_disbursement" in str(by_jur["elec-gov:CA:06075"]["role_detail"])
    assert by_jur["elec-gov:CA:06075"]["observation_count"] == 1
    assert "amount_bases=contract_ceiling_award" in str(by_jur["elec-gov:IL:17031"]["role_detail"])

    # 2. Senate travel OfficeName with middle names/initials ("CAPITO, SHELLEY MOORE", "RISCH, JAMES E")!
    base_dir = tmp_path / "sen_base"
    base_dir.mkdir(parents=True, exist_ok=True)
    people_p = base_dir / "people.parquet"
    ids_p = base_dir / "entity_identifiers.parquet"
    pq.write_table(
        pa.table({
            "person_id": ["p:capito", "p:risch"],
            "canonical_name": ["Shelley Moore Capito", "James Edward Risch"],
            "primary_role": ["legislator", "legislator"],
            "state": ["WV", "ID"],
            "status": ["active", "active"],
            "audience": ["publishable", "publishable"],
        }),
        people_p,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["person", "person", "person", "person"],
            "person_id": ["p:capito", "p:capito", "p:risch", "p:risch"],
            "org_id": [None, None, None, None],
            "source_system": ["bioguide", "lis", "bioguide", "lis"],
            "source_identifier": ["C001047", "S372", "R000584", "S323"],
            "is_primary": [True, False, True, False],
            "audience": ["publishable", "publishable", "publishable", "publishable"],
        }),
        ids_p,
    )
    travel_pin = _pin(
        tmp_path / "senate_travel_mid.parquet",
        pa.table({
            "document_id": ["T1", "T2"],
            "reporting_year": [2025, 2025],
            "begin_travel_date": ["04/10/2025", "05/01/2025"],
            "end_travel_date": ["04/12/2025", "05/03/2025"],
            "date_received": ["04/25/2025", "05/15/2025"],
            "report_title": ["Member Reimbursed Travel", "Member Reimbursed Travel"],
            "office_name": ["CAPITO, SHELLEY MOORE", "RISCH, JAMES E"],
            "sponsor_name": ["Aspen Institute", "Aspen Institute"],
        }),
    )
    t_out = StateLobbyingAndTravelConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables={"linked/people": people_p, "linked/entity-identifiers": ids_p},
            scratch_dir=tmp_path / "scratch_sen",
            input_pins={"senate_travel": travel_pin},
        )
    )
    targets = {
        (r["object_system"], r["object_identifier"])
        for r in t_out.rel_claim.to_pylist()
    }
    assert targets == {("bioguide", "C001047"), ("bioguide", "R000584")}
