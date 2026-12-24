"""P1-9 End-to-End Connector Engine DuckDB Validation Integration Test across ALL 8 Wave C Connectors.

Runs the real ``spicyentities.connector_engine._validate_connector_output_duckdb()``
against outputs from all 8 Wave C connectors simultaneously (with Wave C registries
patched cleanly into engine vocabularies, mimicking the 10-line ``seed-v72`` merge hook),
verifying:
- Zero schema, vocabulary, grammar, RefSpec, mention_text, or evidence_locator errors,
- Zero statutory wall violations across all 8 connectors (including non-SAM/SEC base orgs!),
- Zero duplicate ``entity_relationships`` PKs within or across connectors,
- Zero cross-connector ``obs_key`` collisions (specifically shared EIN between Form 990 & IRS 527),
- All 26 Wave C canonical predicates emitted and validated cleanly,
- Repeat FEC legal respondents, boolean ``False`` refund flags, married-couple & surname-collision
  negative controls all handled cleanly end-to-end.
"""

from __future__ import annotations

import hashlib
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin
from spicyentities.connectors.wavec_registry import (
    WAVEC_LOCAL_GRAMMARS,
    WAVEC_LOCATOR_NAMESPACES,
    WAVEC_NEW_REFSPEC_SCHEMES,
    WAVEC_PERSON_SYSTEMS,
    WAVEC_RELATIONSHIP_ASSERTERS,
    WAVEC_RELATIONSHIP_TYPES,
    WAVEC_RULINGS,
    WAVEC_SYSTEM_DEFINITIONS,
    get_wavec_connectors,
)


def _pin(path: Path, table: pa.Table, *, system: str = "spicy-regs", scope: str = "integration") -> ConnectorInputPin:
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


def _patch_wavec_engine_vocabularies(monkeypatch: pytest.MonkeyPatch) -> None:
    """Apply the exact Wave C registry hook to ``connector_engine`` globals in-memory."""
    merged_sys_defs = {**connector_engine.SYSTEM_DEFINITIONS, **WAVEC_SYSTEM_DEFINITIONS}
    merged_sys_kinds = {
        **connector_engine.SYSTEM_KINDS,
        **{
            sys_name: ("person" if sys_name in WAVEC_PERSON_SYSTEMS else "organization")
            for sys_name in WAVEC_SYSTEM_DEFINITIONS
        },
    }
    merged_rel_types = {**connector_engine.RELATIONSHIP_TYPES, **WAVEC_RELATIONSHIP_TYPES}
    merged_asserters = {**connector_engine.RELATIONSHIP_ASSERTERS, **WAVEC_RELATIONSHIP_ASSERTERS}
    merged_ns = {**connector_engine.LOCATOR_NAMESPACES, **WAVEC_LOCATOR_NAMESPACES}
    merged_rulings = {
        **connector_engine.RULINGS,
        **{
            r_id: SimpleNamespace(disposition=str(meta["disposition"]), text=str(meta["text"]))
            for r_id, meta in WAVEC_RULINGS.items()
        },
    }

    wavec_patterns: dict[str, str] = {
        **{str(meta["system"]): str(meta["pattern"]) for meta in WAVEC_NEW_REFSPEC_SCHEMES.values()},
        **WAVEC_LOCAL_GRAMMARS,
    }
    orig_system_pattern = connector_engine.system_pattern

    def _merged_system_pattern(sys_name: str) -> str | None:
        if sys_name in wavec_patterns:
            return wavec_patterns[sys_name]
        return orig_system_pattern(sys_name)

    # Scoped institutional tables allowed by Wave C while preserving ALL permanently forbidden 52 U.S.C. patterns!
    scoped_drop = {"fec_independent_expenditure%", "comments%", "irs527_expenditure%"}
    scoped_contrib_patterns = tuple(
        p for p in connector_engine.CONTRIBUTION_TABLE_PATTERNS if p not in scoped_drop
    )

    monkeypatch.setattr(connector_engine, "SYSTEM_DEFINITIONS", merged_sys_defs)
    monkeypatch.setattr(connector_engine, "SYSTEM_KINDS", merged_sys_kinds)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_TYPES", merged_rel_types)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_ASSERTERS", merged_asserters)
    monkeypatch.setattr(connector_engine, "LOCATOR_NAMESPACES", merged_ns)
    monkeypatch.setattr(connector_engine, "RULINGS", merged_rulings)
    monkeypatch.setattr(connector_engine, "system_pattern", _merged_system_pattern)
    monkeypatch.setattr(connector_engine, "CONTRIBUTION_TABLE_PATTERNS", scoped_contrib_patterns)


def _build_rich_base_tables(base_dir: Path) -> dict[str, Path]:
    """Build base tables including non-SAM/SEC orgs (fdic_cert, lda_registrant, cms_pac_id, ipeds_unitid, state_charter, ocd_organization)."""
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs = pa.table({
        "org_id": [
            "org:ford", "org:pfizer", "org:jhh", "org:wilmer", "org:harvard",
            "org:verizon", "org:acme_ca", "org:aspen", "org:ca_leg",
            "org:fdic_bank", "org:lda_reg_base",
        ],
        "canonical_name": [
            "Ford Foundation",
            "Pfizer Inc.",
            "Johns Hopkins Hospital",
            "WilmerHale LLP",
            "Harvard University",
            "Verizon Communications Inc.",
            "Acme Energy Corp.",
            "Aspen Institute",
            "California State Legislature",
            "First Disallowed FDIC Bank Corp.",
            "Disallowed LDA Registrant LLC",
        ],
        "state": ["NY", "NY", "MD", "DC", "MA", "NY", "CA", "DC", "CA", "NY", "DC"],
        "status": ["active"] * 11,
        "audience": ["publishable"] * 11,
    })
    people = pa.table({
        "person_id": ["per:sen1", "per:rep1", "per:stleg1", "per:dup1", "per:dup2", "per:judge1"],
        "canonical_name": [
            "John Smith", "Pat HouseRep", "Elena Vance", "Alex Taylor", "Alex Taylor", "Hon. Robert Bench",
        ],
        "state": ["OH", "OH", "CA", "TX", "TX", "CA"],
        "primary_role": [
            "legislator", "legislator", "state_legislator", "state_legislator", "state_legislator", "judge",
        ],
        "status": ["active"] * 6,
        "audience": ["publishable"] * 6,
    })
    ids = pa.table({
        "entity_kind": ["organization"] * 15 + ["person"] * 7,
        "org_id": [
            "org:ford", "org:ford",
            "org:pfizer",
            "org:jhh", "org:jhh", "org:jhh",
            "org:wilmer",
            "org:harvard", "org:harvard",
            "org:verizon",
            "org:acme_ca",
            "org:aspen",
            "org:ca_leg",
            "org:fdic_bank",
            "org:lda_reg_base",
            None, None, None, None, None, None, None,
        ],
        "person_id": [
            None, None, None, None, None, None, None, None, None, None, None, None, None, None, None,
            "per:sen1", "per:sen1",
            "per:rep1",
            "per:stleg1",
            "per:dup1",
            "per:dup2",
            "per:judge1",
        ],
        "source_system": [
            "sam", "ein",
            "sec",
            "cms_pac_id", "cms_ccn", "npi",
            "sam",
            "ipeds_unitid", "ein",
            "sec",
            "state_charter",
            "sam",
            "ocd_organization",
            "fdic_cert",
            "lda_registrant",
            "bioguide", "lis",
            "bioguide",
            "ocd_person",
            "ocd_person",
            "ocd_person",
            "courtlistener_person",
        ],
        "source_identifier": [
            "UEIFORD00001", "131684331",
            "0000078003",
            "0012345678", "210009", "1992999999",
            "UEIWILMER001",
            "166027", "042103580",
            "0000732712",
            "US-CA|C999111",
            "UEIASPEN0001",
            "ocd-organization/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "54321",
            "999888",
            "S000148", "S300",
            "H000001",
            "ocd-person/11111111-1111-1111-1111-111111111111",
            "ocd-person/22222222-2222-2222-2222-222222222222",
            "ocd-person/33333333-3333-3333-3333-333333333333",
            "999001",
        ],
        "is_primary": [
            True, False, True, True, False, False, True, True, False, True, True, True, True, True, True,
            True, False, True, True, True, True, True,
        ],
        "audience": ["publishable"] * 22,
    })
    agencies = pa.table({
        "agency_id": [
            "environmental-protection-agency",
            "centers-for-medicare-medicaid-services",
            "food-and-drug-administration",
            "federal-communications-commission",
            "defense-department",
            "federal-election-commission",
        ],
        "short_name": ["EPA", "CMS", "FDA", "FCC", "DOD", "FEC"],
        "agency_code": ["EPA", "CMS", "FDA", "FCC", "DOD", "FEC"],
        "name": [
            "Environmental Protection Agency",
            "Centers for Medicare & Medicaid Services",
            "Food and Drug Administration",
            "Federal Communications Commission",
            "Department of Defense",
            "Federal Election Commission",
        ],
    })
    orgs_p = base_dir / "organizations.parquet"
    people_p = base_dir / "people.parquet"
    ids_p = base_dir / "entity_identifiers.parquet"
    ag_p = base_dir / "federal_agencies.parquet"
    pq.write_table(orgs, orgs_p)
    pq.write_table(people, people_p)
    pq.write_table(ids, ids_p)
    pq.write_table(agencies, ag_p)
    return {
        "linked/organizations": orgs_p,
        "linked/people": people_p,
        "linked/entity-identifiers": ids_p,
        "source/federal-agencies": ag_p,
    }


def test_all_eight_wavec_connectors_pass_real_duckdb_engine_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_wavec_engine_vocabularies(monkeypatch)
    base = _build_rich_base_tables(tmp_path / "base")
    as_of = date(2026, 12, 24)

    # Deliberately share EIN 521234567 between Form 990 and IRS 527 to prove ZERO cross-connector obs_key collisions!
    shared_ein = "521234567"

    pins_by_connector: dict[str, dict[str, ConnectorInputPin]] = {
        "irs990_grants": {
            "irs990_filings": _pin(
                tmp_path / "irs990_filings.parquet",
                pa.table({
                    "filing_id": ["F-1", "F-SHARED"],
                    "ein": ["131684331", shared_ein],
                    "organization_name": ["Ford Foundation", "Civic Victory 527 Committee"],
                    "tax_year": ["2024", "2024"],
                    "tax_period_begin": ["2024-01-01", "2024-01-01"],
                    "tax_period_end": ["2024-12-31", "2024-12-31"],
                }),
            ),
            "irs990_grants": _pin(
                tmp_path / "irs990_grants.parquet",
                pa.table({
                    "filing_id": ["F-1", "F-1", "F-SHARED"],
                    "ein": ["131684331", "131684331", shared_ein],
                    "recipient_ein": ["530196605", "131684331", "237394620"],
                    "recipient_name": ["Brookings Institution", "Ford Foundation", "Urban Institute"],
                    "cash_usd": [100000, 1000, 50000],
                    "cash_status": ["exact", "exact", "exact"],
                    "noncash_usd": [0, 0, 0],
                    "noncash_status": ["absent", "absent", "absent"],
                    "submission_year": [2025, 2025, 2025],
                    "entry_ordinal": [1, 2, 1],
                }),
            ),
            "irs990_pf_grants": _pin(
                tmp_path / "irs990_pf_grants.parquet",
                pa.table({
                    "filing_id": ["PF-1"],
                    "ein": ["131684331"],
                    "recipient_ein": ["530196605"],
                    "recipient_name": ["Brookings Institution"],
                    "paid_usd": [25000],
                    "paid_status": ["exact"],
                    "submission_year": [2025],
                    "entry_ordinal": [1],
                }),
            ),
        },
        "lobbying_targets": {
            "lobbying_quarterly_profiles": _pin(
                tmp_path / "lda_profiles.parquet",
                pa.table({
                    "profile_id": ["P-1"],
                    "registrant_id": ["401001"],
                    "client_id": ["90001"],
                    "filing_year": [2025],
                    "filing_period": ["first_quarter"],
                    "period_start": [date(2025, 1, 1)],
                    "period_end": [date(2025, 3, 31)],
                    "selected_filing_uuid": ["UUID-1"],
                    "selection_status": ["selected"],
                    "income": ["100000.00"],
                    "income_status": ["reported_estimate"],
                    "expenses": [""],
                    "expenses_status": ["source_null"],
                    "amendment_count": [0],
                }),
            ),
            "lobbying_activities": _pin(
                tmp_path / "lda_activities.parquet",
                pa.table({
                    "filing_uuid": ["UUID-1"],
                    "activity_index": [0],
                    "general_issue_code": ["ENV"],
                    "government_entities": [[{"id": "1", "name": "Environmental Protection Agency (EPA)"}, {"id": "99", "name": "Unmapped Commission"}]],
                }),
            ),
            "lobbying_conviction_disclosures": _pin(
                tmp_path / "lda_convictions.parquet",
                pa.table({
                    "filing_uuid": ["UUID-C1", "UUID-C2"],
                    "conviction_disclosure_index": [0, 1],
                    "lobbyist_id": ["123456", "123456"],
                    "date": [date(2022, 1, 10), date(2022, 1, 10)],
                    "description": ["LD-203 disclosure", "Duplicate same-date disclosure"],
                }),
            ),
        },
        "rulemaking_comments": {
            "dockets": _pin(
                tmp_path / "dockets.parquet",
                pa.table({
                    "docket_id": ["EPA-2025-1", "MYST-2025-1"],
                    "agency_code": ["EPA", "NOAGENCY"],
                    "rin": ["2060-AA01", None],
                }),
            ),
            "comments": _pin(
                tmp_path / "comments.parquet",
                pa.table({
                    "comment_id": ["CM-1", "CM-2", "CM-3", "CM-BAD-1", "CM-BAD-2", "CM-UNMAP"],
                    "docket_id": ["EPA-2025-1", "EPA-2025-1", "EPA-2025-1", "EPA-2025-1", "EPA-2025-1", "MYST-2025-1"],
                    "agency_code": ["EPA", "EPA", "EPA", "EPA", "EPA", "NOAGENCY"],
                    "organization": [
                        "Pfizer Inc.",
                        "First Disallowed FDIC Bank Corp.",
                        "Disallowed LDA Registrant LLC",
                        "Dr. John Law",
                        "John & Mary Smith",
                        "Pfizer Inc.",
                    ],
                    "posted_date": ["2025-05-01"] * 6,
                    "receive_date": ["2025-05-01"] * 6,
                }),
            ),
            "comment_attributes": _pin(
                tmp_path / "comment_attrs.parquet",
                pa.table({
                    "comment_id": ["CM-1", "CM-2", "CM-3"],
                    "state_province_region": ["NY", "NY", "DC"],
                    "submitter_rep": ["WilmerHale LLP", "Mr. & Mrs. Doe", "BANK, JOHN"],
                    "withdrawn": [False, False, False],
                }),
            ),
        },
        "cms_open_payments": {
            "cms_open_payments_summaries": _pin(
                tmp_path / "cms_sum.parquet",
                pa.table({
                    "observation_id": ["S1", "S2", "S3"],
                    "program_year": [2024, 2024, 2024],
                    "aggregation_level": ["hospitals", "entities", "recipients"],
                    "native_id": ["220071", "100000000286", "888777"],
                    "name": ["Massachusetts General Hospital", "Pfizer Inc.", "Dr. Jane MD"],
                    "recipient_type": ["Covered Recipient Teaching Hospital", "", "Covered Recipient Physician"],
                    "npi": ["1881888888", "", "1234567890"],
                    "state": ["MA", "NY", "CA"],
                    "payment_category": ["General", "General", "General"],
                    "general_amount_usd": [Decimal("10000.00"), Decimal("500000.00"), Decimal("200.00")],
                    "research_amount_usd": [Decimal("0.00")] * 3,
                    "associated_research_amount_usd": [Decimal("0.00")] * 3,
                    "general_payment_count": [2, 10, 1],
                    "research_payment_count": [0, 0, 0],
                }),
            ),
            "cms_open_payments_hospital_payments": _pin(
                tmp_path / "cms_pairs.parquet",
                pa.table({
                    "record_id": ["HP-1", "HP-2"],
                    "program_year": [2024, 2024],
                    "recipient_type": ["Covered Recipient Teaching Hospital", "Covered Recipient Teaching Hospital"],
                    "reporting_entity_id": ["100000000286", "100000000286"],
                    "reporting_entity_name": ["Pfizer Inc.", "Pfizer Inc."],
                    "reporting_entity_state": ["NY", "NY"],
                    "teaching_hospital_ccn": ["210009", "220071"],
                    "teaching_hospital_name": ["Johns Hopkins Hospital", "Massachusetts General Hospital"],
                    "teaching_hospital_npi": ["1992999999", "1881888888"],
                    "teaching_hospital_state": ["MD", "MA"],
                    "total_amount_usd": [Decimal("50000.00"), Decimal("25000.00")],
                    "payment_count": [3, 2],
                    "payment_category": ["Research", "General"],
                }),
            ),
            "cms_part_b_manufacturer_associations": _pin(
                tmp_path / "cms_partb.parquet",
                pa.table({
                    "association_id": ["PB-1", "PB-2"],
                    "program": ["Part B", "Part D"],
                    "benefit_year": [2024, 2024],
                    "hcpcs_code": ["J9035", "J9271"],
                    "brand_name": ["DrugA", "DrugB"],
                    "manufacturer_name": ["Pfizer Inc.", "Pfizer Inc."],
                    "spending_allocation_status": ["not_allocated_in_source", "not_allocated_in_source"],
                }),
            ),
        },
        "fec_institutional": {
            "fec_independent_expenditures": _pin(
                tmp_path / "fec_ie.parquet",
                pa.table({
                    "record_id": ["IE-1", "IE-2"],
                    "reporting_committee_id": ["C00100001", "C00100002"],
                    "spender_native_id": ["C00100001", "C00100002"],
                    "candidate_id": ["H8OH01001", "H8OH01001"],
                    "support_oppose_code": ["S", "O"],
                    "source_cycle": [2024, 2024],
                    "amount": [Decimal("10000.00"), Decimal("5000.00")],
                    "memo_indicator": ["", ""],
                    "expenditure_date": [date(2024, 10, 1), date(2024, 10, 2)],
                    "dissemination_date": [date(2024, 10, 2), date(2024, 10, 3)],
                }),
            ),
            "fec_communication_costs": _pin(
                tmp_path / "fec_cc.parquet",
                pa.table({
                    "record_id": ["CC-1"],
                    "reporting_entity_id": ["C00100001"],
                    "reporting_entity_name": ["Civic Action PAC"],
                    "candidate_id": ["S0NY00001"],
                    "support_oppose_code": ["S"],
                    "source_cycle": [2024],
                    "amount": [Decimal("6000.00")],
                    "transaction_date": [date(2024, 8, 15)],
                }),
            ),
            "fec_electioneering_communications": _pin(
                tmp_path / "fec_ec.parquet",
                pa.table({
                    "record_id": ["EC-1"],
                    "reporting_entity_id": ["C00100002"],
                    "reporting_entity_name": ["Liberty Media Fund"],
                    "candidate_id": ["S0NY00001"],
                    "source_cycle": [2024],
                    "amount": [Decimal("20000.00")],
                    "allocated_candidate_amount": [Decimal("20000.00")],
                    "communication_date": [date(2024, 10, 10)],
                    "disbursement_date": [date(2024, 10, 9)],
                }),
            ),
            "fec_legal_parties": _pin(
                tmp_path / "fec_legal.parquet",
                pa.table({
                    "record_id": ["LP-1", "LP-2"],
                    "matter_id": ["MUR-8100", "MUR-8200"],
                    "role": ["Respondent", "Respondent"],
                    "reported_name": ["Civic Action PAC", "Civic Action PAC"],
                    "native_entity_id": ["C00100001", "C00100001"],
                    "entity_type": ["COM", "COM"],
                }),
            ),
            "fec_lobbyist_registrations": _pin(
                tmp_path / "fec_lob.parquet",
                pa.table({
                    "record_id": ["LR-1"],
                    "committee_id": ["C00100001"],
                    "committee_id_status": ["valid"],
                    "is_lobbyist": [True],
                    "source_cycle": [2024],
                }),
            ),
            "fec_disbursements": _pin(
                tmp_path / "fec_disb.parquet",
                pa.table({
                    "record_id": ["D-1", "D-2"],
                    "reporting_committee_id": ["C00100001", "C00100001"],
                    "payee_organization": ["Verizon Communications Inc.", "First Disallowed FDIC Bank Corp."],
                    "payee_name": ["Verizon Communications Inc.", "First Disallowed FDIC Bank Corp."],
                    "payee_first_name": ["", ""],
                    "payee_last_name": ["", ""],
                    "entity_type": ["ORG", "ORG"],
                    "payee_type": ["ORG", "ORG"],
                    "payee_state": ["NY", "NY"],
                    "purpose": ["TELECOM", "BANK FEES"],
                    "source_cycle": [2024, 2024],
                    "amount": [Decimal("12000.00"), Decimal("500.00")],
                    "transaction_date": [date(2024, 6, 1), date(2024, 6, 2)],
                    "memo_indicator": ["", ""],
                    "source_refund_or_excess_disposal": pa.array([False, False], type=pa.bool_()),
                }),
            ),
        },
        "courtlistener_institutional": {
            "court_people_schools": _pin(
                tmp_path / "cl_schools.parquet",
                pa.table({
                    "school_id": ["10", "20"],
                    "name": ["Harvard University", "Independent Law School"],
                    "ein": ["042103580", "042103580"],
                    "is_alias_of_id": [None, None],
                }),
            ),
            "court_people_educations": _pin(
                tmp_path / "cl_edus.parquet",
                pa.table({
                    "education_id": ["E1", "E2", "E3"],
                    "person_id": ["999001", "999001", "999002"],
                    "school_id": ["10", "10", "20"],
                    "degree_level": ["jd", "llm", "jd"],
                    "degree_detail": ["J.D.", "LL.M.", "J.D."],
                    "degree_year": [1995, 1995, 2001],
                    "dump_date": ["2026-12-01"] * 3,
                }),
            ),
            "court_opinion_cluster_panels": _pin(
                tmp_path / "cl_panels.parquet",
                pa.table({
                    "panel_id": ["P1", "P2"],
                    "cluster_id": ["CL-1", "CL-1"],
                    "person_id": ["999001", "999002"],
                    "dump_date": ["2026-12-01", "2026-12-01"],
                }),
            ),
            "court_dockets": _pin(
                tmp_path / "cl_dockets.parquet",
                pa.table({
                    "cl_docket_id": ["D-1", "D-BK"],
                    "court_id": ["dcd", "deb"],
                    "docket_number": ["1:25-cv-00100", "25-10001"],
                    "nature_of_suit": ["899 APA", ""],
                    "case_type": ["cv", ""],
                    "blocked": [False, False],
                    "date_filed": ["2025-02-01", "2025-02-01"],
                    "date_terminated": [None, None],
                    "parties": [["Verizon Communications Inc.", "Dr. John Law"], ["Consumer Debtor Corp."]],
                    "attorneys": [["Solo Attorney"], ["BK Attorney"]],
                    "firms": [["Covington & Burling LLP", "John & Mary Smith"], ["BK Firm LLP"]],
                }),
            ),
        },
        "civic_oversight_and_vendors": {
            "fcc_filings": _pin(
                tmp_path / "fcc.parquet",
                pa.table({
                    "id_submission": ["FCC-1"],
                    "express_comment": [False],
                    "viewing_status": ["Unrestricted"],
                    "date_received": ["2025-06-01"],
                    "filers": [[{"name": "Verizon Communications Inc."}]],
                    "lawfirms": [[{"name": "Wiley Rein LLP"}]],
                }),
            ),
            "gao_decisions": _pin(
                tmp_path / "gao.parquet",
                pa.table({
                    "decision_number": ["B-422001"],
                    "decision_type": ["Bid Protest Decision"],
                    "title": ["Lockheed Martin Corp. — Reconsideration"],
                    "topics": [["Department of Defense"]],
                    "outcome": ["denied"],
                    "decided_date": [date(2025, 4, 10)],
                }),
            ),
            "scorecard_publishers": _pin(
                tmp_path / "sc.parquet",
                pa.table({
                    "publisher_id": ["lcv_action"],
                    "name": ["League of Conservation Voters"],
                    "abbreviation": ["LCV"],
                    "aliases": [["LCV Action"]],
                }),
            ),
            "house_disbursements": _pin(
                tmp_path / "house.parquet",
                pa.table({
                    "source_record_number": [1],
                    "report_year": [2025],
                    "row_kind": ["transaction"],
                    "budget_object_class": ["OTHER SERVICES"],
                    "budget_object_code": ["2500"],
                    "cost_category": ["OPERATING"],
                    "vendor_name": ["Verizon Communications Inc."],
                    "description": ["TELECOM"],
                    "transaction_date": [date(2025, 3, 15)],
                    "amount": [Decimal("3000.00")],
                }),
            ),
            "senate_disbursements": _pin(
                tmp_path / "senate.parquet",
                pa.table({
                    "document": ["S-1"],
                    "report_year": [2025],
                    "row_kind": ["transaction"],
                    "payee": ["Cloudflare Inc."],
                    "description": ["CLOUD SERVICES"],
                    "date_posted": [date(2025, 5, 1)],
                    "amount": [Decimal("8000.00")],
                }),
            ),
            "irs527_expenditures": _pin(
                tmp_path / "irs527.parquet",
                pa.table({
                    "sched_b_id": ["SB-1"],
                    "ein": [shared_ein],  # Same EIN as Form 990 F-SHARED!
                    "org_name": ["Civic Victory 527 Committee"],
                    "recipient_name": ["Apex Media Strategies LLC"],
                    "recipient_address_state": ["DC"],
                    "recipient_occupation": [""],
                    "recipient_employer": [""],
                    "expenditure_purpose": ["DIGITAL ADVERTISING"],
                    "expenditure_date": [date(2024, 10, 1)],
                    "expenditure_amount": [Decimal("45000.00")],
                }),
            ),
            "election_vendor_checkbooks": _pin(
                tmp_path / "evc.parquet",
                pa.table({
                    "record_uid": ["evc-001"],
                    "Year": [2024],
                    "State_Abbr": ["IL"],
                    "jurisdiction_fips": ["1714000000"],
                    "county_fips_2022": ["17031"],
                    "jurisdiction_name": ["City of Chicago"],
                    "vendor_canonical": ["ES&S"],
                    "product_category": ["tabulators"],
                    "award_or_paid_usd": [95000.0],
                    "start_date": ["2024-02-01"],
                    "end_date": ["2024-12-31"],
                }),
                system="eavs-clc",
            ),
        },
        "state_lobbying_and_travel": {
            "state_lobbying:ca": _pin(
                tmp_path / "slob_ca.parquet",
                pa.table({
                    "record_id": ["CA-1"],
                    "state_code": ["CA"],
                    "filing_year": [2025],
                    "lobbyist_id": ["L100"],
                    "lobbyist_name": ["Elena Vance"],
                    "firm_id": ["F10"],
                    "firm_name": ["Capitol Advocacy LLC"],
                    "client_id": ["C99"],
                    "client_name": ["Acme Energy Corp."],
                    "client_state_charter_id": ["US-CA|C999111"],
                    "bill_id": ["AB-1234"],
                    "position": ["support"],
                    "compensation_usd": [Decimal("60000.00")],
                    "official_dual_role": ["State Assemblymember"],
                }),
            ),
            "state_lobbying:tx": _pin(
                tmp_path / "slob_tx.parquet",
                pa.table({
                    "record_id": ["TX-1"],
                    "state_code": ["TX"],
                    "filing_year": [2025],
                    "lobbyist_id": ["L300"],
                    "lobbyist_name": ["Alex Taylor"],
                    "firm_id": ["F20"],
                    "firm_name": ["Lone Star Strategies LLC"],
                    "client_id": ["C50"],
                    "client_name": ["Texas Grid Association"],
                    "official_dual_role": ["State Representative"],
                }),
            ),
            "senate_travel": _pin(
                tmp_path / "senate_travel.parquet",
                pa.table({
                    "document_id": ["TR-1", "TR-HOUSE"],
                    "reporting_year": [2025, 2025],
                    "begin_travel_date": ["2025-08-01", "2025-09-01"],
                    "end_travel_date": ["2025-08-03", "2025-09-02"],
                    "date_received": ["2025-08-15", "2025-09-15"],
                    "report_title": ["Member Reimbursed Travel", "Member Reimbursed Travel"],
                    "office_name": ["SMITH, JOHN", "HOUSEREP, PAT"],
                    "sponsor_name": ["Aspen Institute", "Aspen Institute"],
                    "sponsor_state": ["DC", "DC"],
                    "destination": ["Chicago, IL", "Denver, CO"],
                    "bioguide_id": ["S000148", "H000001"],
                }),
            ),
        },
    }

    global_obs_keys: dict[str, str] = {}
    global_rel_pks: dict[tuple[object, ...], str] = {}
    emitted_predicates: set[str] = set()

    for connector in get_wavec_connectors():
        pins = pins_by_connector[connector.name]
        ctx = ConnectorContext(
            as_of=as_of,
            base_tables=base,
            scratch_dir=tmp_path / "scratch" / connector.name,
            input_pins=pins,
        )
        output = connector.extract(ctx)
        allowed_shas = frozenset(p.sha256 for p in pins.values())

        # Run the REAL DuckDB connector_engine validator (Layer 1/2 statutory walls, schemas, grammars, signatures, locators, rulings)!
        connector_engine._validate_connector_output_duckdb(
            connector,
            output,
            allowed_source_shas=allowed_shas,
            allow_tier2_mint=True,
        )

        # Verify ZERO cross-connector obs_key collisions (P0-2: Form 990 vs IRS 527 sharing EIN 521234567!).
        for o in output.entity_obs.to_pylist():
            okey = str(o["obs_key"])
            assert okey not in global_obs_keys, (
                f"Cross-connector obs_key collision {okey!r} between {global_obs_keys[okey]} and {connector.name}"
            )
            global_obs_keys[okey] = connector.name

        # Verify ZERO duplicate entity_relationships PKs within or across connectors (P1-3!).
        for r in output.rel_claim.to_pylist():
            emitted_predicates.add(str(r["relationship_type"]))
            pk = (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["asserted_by"],
                r["valid_from"],
            )
            assert pk not in global_rel_pks, (
                f"Duplicate entity_relationships PK {pk!r} between {global_rel_pks[pk]} and {connector.name}"
            )
            global_rel_pks[pk] = connector.name

    # Confirm EVERY SINGLE ONE of the 26 Wave C canonical predicates was exercised and validated!
    assert emitted_predicates == set(WAVEC_RELATIONSHIP_TYPES.keys())
