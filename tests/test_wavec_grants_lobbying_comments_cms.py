"""Unit and negative-control tests for Wave C Connectors 1-4 (IRS 990 Grants, LDA Targets, Comments, CMS Open Payments)."""

from __future__ import annotations

import hashlib
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin
from spicyentities.connectors.cms_open_payments import CmsOpenPaymentsConnector
from spicyentities.connectors.irs990_grants import Irs990GrantsConnector
from spicyentities.connectors.lobbying_targets import LobbyingTargetsConnector
from spicyentities.connectors.rulemaking_comments import RulemakingCommentsConnector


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


def _build_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs = pa.table({
        "org_id": ["org:ford", "org:pfizer", "org:jhh", "org:wilmer"],
        "canonical_name": [
            "Ford Foundation",
            "Pfizer Inc.",
            "Johns Hopkins Hospital",
            "WilmerHale LLP",
        ],
        "state": ["NY", "NY", "MD", "DC"],
        "status": ["active", "active", "active", "active"],
        "audience": ["publishable", "publishable", "publishable", "publishable"],
    })
    ids = pa.table({
        "entity_kind": [
            "organization", "organization", "organization",
            "organization", "organization", "organization", "organization",
        ],
        "org_id": [
            "org:ford", "org:ford",
            "org:pfizer",
            "org:jhh", "org:jhh", "org:jhh",
            "org:wilmer",
        ],
        "source_system": [
            "sam", "ein",
            "sec",
            "cms_pac_id", "cms_ccn", "npi",
            "sam",
        ],
        "source_identifier": [
            "UEIFORD00001", "131684331",
            "0000078003",
            "0012345678", "210009", "1992999999",
            "UEIWILMER001",
        ],
        "is_primary": [True, False, True, True, False, False, True],
        "audience": ["publishable"] * 7,
    })
    agencies = pa.table({
        "agency_id": [
            "environmental-protection-agency",
            "centers-for-medicare-medicaid-services",
            "food-and-drug-administration",
        ],
        "short_name": ["EPA", "CMS", "FDA"],
        "agency_code": ["EPA", "CMS", "FDA"],
        "name": [
            "Environmental Protection Agency",
            "Centers for Medicare & Medicaid Services",
            "Food and Drug Administration",
        ],
    })
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity_identifiers.parquet"
    ag_p = base_dir / "federal_agencies.parquet"
    pq.write_table(orgs, orgs_p)
    pq.write_table(ids, ids_p)
    pq.write_table(agencies, ag_p)
    return {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "source/federal-agencies": ag_p,
    }


# ---------------------------------------------------------------------------
# 1. Irs990GrantsConnector Tests
# ---------------------------------------------------------------------------


def test_irs990_grants_aggregates_org_to_org_and_never_merges_bare_ein(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    filings_pin = _pin(
        tmp_path / "irs990_filings.parquet",
        pa.table({
            "filing_id": ["F-2023-A", "F-2023-B", "F-2023-SHARED"],
            "ein": ["131684331", "131684331", "131684331"],
            "organization_name": [
                "Ford Foundation",
                "Ford Foundation",
                "Unrelated Affiliate Sharing EIN Inc.",
            ],
            "tax_year": ["2023", "2023", "2023"],
            "tax_period_begin": ["2023-01-01", "2023-01-01", "2023-01-01"],
            "tax_period_end": ["2023-12-31", "2023-12-31", "2023-12-31"],
        }),
    )
    grants_pin = _pin(
        tmp_path / "irs990_grants.parquet",
        pa.table({
            "filing_id": [
                "F-2023-A",
                "F-2023-B",
                "F-2023-A",  # Planted individual grant (NULL recipient_ein -> MUST DROP)
                "F-2023-A",  # Planted placeholder EIN 000000000 -> MUST DROP
                "F-2023-A",  # Planted self-grant -> review_queue held
                "F-2023-SHARED",  # Same EIN as Ford Foundation, different org name -> MUST NOT merge to sam:UEIFORD00001
            ],
            "ein": ["131684331", "131684331", "131684331", "131684331", "131684331", "131684331"],
            "recipient_ein": ["530196605", "530196605", None, "000000000", "131684331", "237394620"],
            "recipient_name": [
                "Brookings Institution",
                "Brookings Institution",
                "John Doe Scholarship",
                "Invalid Org Inc.",
                "Ford Foundation",
                "Urban Institute",
            ],
            "cash_usd": [100000, 250000, 5000, 9000, 1000, 75000],
            "cash_status": ["exact", "exact", "exact", "exact", "exact", "exact"],
            "noncash_usd": [0, 5000, 0, 0, 0, 0],
            "noncash_status": ["absent", "exact", "absent", "absent", "absent", "absent"],
            "submission_year": [2024, 2024, 2024, 2024, 2024, 2024],
            "entry_ordinal": [2, 1, 3, 4, 5, 1],
        }),
    )

    conn = Irs990GrantsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={"irs990_grants": grants_pin, "irs990_filings": filings_pin},
        )
    )
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 2

    # Corroborated Ford Foundation (EIN + exact name) -> Brookings Institution (Tier-2 irs990_grant_org)
    ford_rel = next(r for r in rels if r["object_identifier"] == "irs990-ein:530196605")
    assert ford_rel["relationship_type"] == "granted_to"
    assert ford_rel["subject_system"] == "sam"
    assert ford_rel["subject_identifier"] == "UEIFORD00001"
    assert ford_rel["observation_count"] == 2
    assert "total_cash_usd=350000" in ford_rel["role_detail"]
    assert "grant_count=2" in ford_rel["role_detail"]
    assert "filing_id=F-2023-B" in ford_rel["role_detail"]  # entry_ordinal=1 wins deterministically
    assert ford_rel["valid_from"] == date(2023, 1, 1)
    assert ford_rel["valid_through"] == date(2023, 12, 31)

    # Shared EIN with DIFFERENT org name must NOT merge onto sam:UEIFORD00001!
    shared_rel = next(r for r in rels if r["object_identifier"] == "irs990-ein:237394620")
    assert shared_rel["subject_system"] == "irs990_grant_org"
    assert shared_rel["subject_identifier"] == "irs990-ein:131684331"

    # Every EIN id_claim must have is_primary=False (NON_MERGE_KEY_SYSTEMS)
    for ic in out.id_claim.to_pylist():
        assert ic["source_system"] == "ein"
        assert ic["is_primary"] is False

    # Self-grant routed cleanly to review_queue on org_mention
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["category"] == "irs990-self-grant"
    assert jq[0]["left_source_system"] == "org_mention"


def test_irs990_grants_refuses_planted_personal_recipient_column(tmp_path: Path) -> None:
    bad_pin = _pin(
        tmp_path / "irs990_pf_grants.parquet",
        pa.table({
            "filing_id": ["PF-1"],
            "ein": ["131684331"],
            "recipient_ein": ["530196605"],
            "recipient_person_name": ["Jane Private Citizen"],
            "paid_usd": [1000],
            "paid_status": ["exact"],
        }),
    )
    conn = Irs990GrantsConnector()
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"irs990_pf_grants": bad_pin},
            )
        )


# ---------------------------------------------------------------------------
# 2. LobbyingTargetsConnector Tests
# ---------------------------------------------------------------------------


def test_lobbying_targets_deduplicates_amendments_and_maps_agencies(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    profiles_pin = _pin(
        tmp_path / "lobbying_quarterly_profiles.parquet",
        pa.table({
            "profile_id": ["P-1", "P-2"],
            "registrant_id": ["401001", "21596"],  # 21596 is an EXCLUDED colliding House registrant!
            "client_id": ["90001", "90002"],
            "filing_year": [2025, 2025],
            "filing_period": ["first_quarter", "first_quarter"],
            "period_start": [date(2025, 1, 1), date(2025, 1, 1)],
            "period_end": [date(2025, 3, 31), date(2025, 3, 31)],
            "selected_filing_uuid": ["UUID-AMENDED", "UUID-COLLIDE"],
            "selection_status": ["selected", "selected"],
            "income": ["120000.00", "50000.00"],
            "income_status": ["reported_estimate", "reported_estimate"],
            "expenses": ["", ""],
            "expenses_status": ["source_null", "source_null"],
            "amendment_count": [1, 0],
        }),
    )
    # Include BOTH original UUID-ORIG (superseded!) and selected UUID-AMENDED to verify zero double counting.
    activities_pin = _pin(
        tmp_path / "lobbying_activities.parquet",
        pa.table({
            "filing_uuid": ["UUID-ORIG", "UUID-AMENDED", "UUID-AMENDED", "UUID-COLLIDE"],
            "activity_index": [0, 0, 1, 0],
            "general_issue_code": ["HCR", "HCR", "ENV", "TAX"],
            "government_entities": [
                [{"id": "1", "name": "SENATE"}],  # Superseded original -> MUST BE IGNORED
                [{"id": "1", "name": "SENATE"}, {"id": "2", "name": "Centers For Medicare and Medicaid Services (CMS)"}],
                [{"id": "3", "name": "Environmental Protection Agency (EPA)"}, {"id": "99", "name": "Unknown Mystery Commission"}],
                [{"id": "1", "name": "HOUSE OF REPRESENTATIVES"}],
            ],
        }),
    )
    convictions_pin = _pin(
        tmp_path / "lobbying_conviction_disclosures.parquet",
        pa.table({
            "filing_uuid": ["UUID-CONV-1"],
            "conviction_disclosure_index": [0],
            "lobbyist_id": ["123456"],
            "date": [date(2021, 6, 15)],
            "description": ["Conspiracy conviction disclosed under LD-203"],
        }),
    )

    conn = LobbyingTargetsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "lobbying_quarterly_profiles": profiles_pin,
                "lobbying_activities": activities_pin,
                "lobbying_conviction_disclosures": convictions_pin,
            },
        )
    )
    rels = out.rel_claim.to_pylist()

    # Check client 90001 -> us-senate: spend MUST be 120000.00 (NOT 240000.00!)
    sen_edges = [
        r for r in rels
        if r["relationship_type"] == "lobbied_agency"
        and r["subject_system"] == "lda_client"
        and r["subject_identifier"] == "90001"
        and r["object_identifier"] == "us-senate"
    ]
    assert len(sen_edges) == 1
    assert "dedup_spend_usd=120000.00" in sen_edges[0]["role_detail"]
    assert sen_edges[0]["object_system"] == "congressional_institution"

    # Check CMS and EPA mappings
    agency_ids = {r["object_identifier"] for r in rels if r["relationship_type"] == "lobbied_agency"}
    assert "centers-for-medicare-medicaid-services" in agency_ids
    assert "environmental-protection-agency" in agency_ids
    assert "us-house-of-representatives" in agency_ids

    # Colliding registrant 21596 MUST be excluded while client 90002 still emits
    reg_ids = {r["subject_identifier"] for r in rels if r["subject_system"] == "lda_registrant"}
    assert "401001" in reg_ids
    assert "21596" not in reg_ids

    # Conviction record emitted cleanly on lda_lobbyist
    conv_edges = [r for r in rels if r["relationship_type"] == "lobbyist_conviction_recorded"]
    assert len(conv_edges) == 1
    assert conv_edges[0]["subject_system"] == "lda_lobbyist"
    assert conv_edges[0]["subject_identifier"] == "123456"

    # Unmapped "Unknown Mystery Commission" held in review_queue (never fuzzy-guessed!)
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["category"] == "lda-target-agency-unmapped"


# ---------------------------------------------------------------------------
# 3. RulemakingCommentsConnector Tests (STRICT ORG-ONLY)
# ---------------------------------------------------------------------------


def test_rulemaking_comments_strict_org_only_drops_all_citizens_and_emits_law_firms(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    dockets_pin = _pin(
        tmp_path / "dockets.parquet",
        pa.table({
            "docket_id": ["EPA-HQ-OAR-2025-0001", "FDA-2025-N-0100", "MYST-2025-0001"],
            "agency_code": ["EPA", "FDA", "UNKNOWN99"],
            "rin": ["2060-AV01", "0910-AI11", None],
        }),
    )
    comments_pin = _pin(
        tmp_path / "comments.parquet",
        pa.table({
            "comment_id": [
                "C-CORP-1", "C-CORP-2", "C-CIT-1", "C-CIT-2", "C-CIT-3",
                "C-CIT-4", "C-CIT-5", "C-CIT-6", "C-WITHDRAWN", "C-UNMAPPED",
            ],
            "docket_id": [
                "EPA-HQ-OAR-2025-0001", "FDA-2025-N-0100",
                "EPA-HQ-OAR-2025-0001", "EPA-HQ-OAR-2025-0001", "EPA-HQ-OAR-2025-0001",
                "EPA-HQ-OAR-2025-0001", "EPA-HQ-OAR-2025-0001", "EPA-HQ-OAR-2025-0001",
                "EPA-HQ-OAR-2025-0001", "MYST-2025-0001",
            ],
            "agency_code": ["EPA", "FDA", "EPA", "EPA", "EPA", "EPA", "EPA", "EPA", "EPA", "UNKNOWN99"],
            "first_name": [
                "Private", "Secret", "Alice", "Bob", "Carol",
                "Dave", "Eve", "Frank", "Grace", "Heidi",
            ],
            "last_name": [
                "Contact", "Submitter", "Citizen", "Smith", "Jones",
                "Miller", "Brown", "Wilson", "Davis", "Clark",
            ],
            "organization": [
                "American Petroleum Institute",
                "Pfizer Inc.",
                None,
                "Individual",
                "Self",
                "Private Citizen",
                "N/A",
                "SMITH, JOHN",
                "Pfizer Inc.",  # Marked withdrawn in attributes -> MUST DROP
                "Pfizer Inc.",  # Unmapped agency -> review_queue
            ],
            "posted_date": ["2025-05-01"] * 10,
            "receive_date": ["2025-05-01"] * 10,
        }),
    )
    attrs_pin = _pin(
        tmp_path / "comment_attributes.parquet",
        pa.table({
            "comment_id": ["C-CORP-1", "C-CORP-2", "C-CIT-2", "C-WITHDRAWN"],
            "state_province_region": ["DC", "NY", "VA", "NY"],
            "address1": ["123 Private St", "456 Secret Ave", "789 Home Ln", "000 Way"],
            "submitter_rep": ["WilmerHale LLP", "Jane Doe, Esq.", "John Smith", "WilmerHale LLP"],
            "submitter_rep_address": ["1875 Penn Ave", "Home Rd", "Main St", "1875 Penn Ave"],
            "withdrawn": [False, False, False, True],
        }),
    )

    conn = RulemakingCommentsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "comments": comments_pin,
                "comment_attributes": attrs_pin,
                "dockets": dockets_pin,
            },
        )
    )
    rels = out.rel_claim.to_pylist()
    comment_edges = [r for r in rels if r["relationship_type"] == "commented_on_agency"]
    rep_edges = [r for r in rels if r["relationship_type"] == "represented_commenter"]

    # ONLY the 2 non-withdrawn corporate commenters survive (ZERO citizen rows!).
    assert len(comment_edges) == 2
    pfizer_edge = next(r for r in comment_edges if r["object_identifier"] == "food-and-drug-administration")
    assert pfizer_edge["subject_system"] == "sec"
    assert pfizer_edge["subject_identifier"] == "0000078003"

    api_edge = next(r for r in comment_edges if r["object_identifier"] == "environmental-protection-agency")
    assert api_edge["subject_system"] == "org_mention"
    assert api_edge["subject_mention_text"] == "American Petroleum Institute"

    # ONLY WilmerHale LLP emits represented_commenter ("Jane Doe, Esq." and "John Smith" DROPPED!).
    assert len(rep_edges) == 1
    assert rep_edges[0]["subject_system"] == "sam"
    assert rep_edges[0]["subject_identifier"] == "UEIWILMER001"

    # Verify ZERO PII strings (first_name/last_name/address1) leaked anywhere in output.
    serialized = str(rels) + str(out.judgement_or_queue.to_pylist())
    for leaked in ("Alice", "Private St", "Secret Ave", "Jane Doe", "Home Ln"):
        assert leaked not in serialized

    # Unmapped agency code held in review_queue
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["category"] == "reg-comments-agency-unmapped"


# ---------------------------------------------------------------------------
# 4. CmsOpenPaymentsConnector Tests (Teaching Hospitals & Manufacturers ONLY)
# ---------------------------------------------------------------------------


def test_cms_open_payments_excludes_all_physicians_and_emits_hospital_and_partb_edges(tmp_path: Path) -> None:
    base = _build_base_tables(tmp_path / "base")

    summaries_pin = _pin(
        tmp_path / "cms_open_payments_summaries.parquet",
        pa.table({
            "observation_id": ["OBS-H1", "OBS-H2", "OBS-E1", "OBS-PHYS-1", "OBS-NP-2"],
            "program_year": [2024, 2024, 2024, 2024, 2024],
            "aggregation_level": ["hospitals", "hospitals", "entities", "recipients", "hospitals"],
            "native_id": ["210009", "220071", "100000000286", "999888777", "210099"],
            "name": [
                "Johns Hopkins Hospital",
                "Massachusetts General Hospital",
                "Pfizer Inc.",
                "Dr. John Clinician MD",
                "Dr. Sneaky Physician",
            ],
            "recipient_type": [
                "Covered Recipient Teaching Hospital",
                "Covered Recipient Teaching Hospital",
                "",
                "Covered Recipient Physician",
                "Covered Recipient Physician",  # Planted clinician inside hospitals level -> MUST DROP!
            ],
            "npi": ["1992999999", "1881888888", "", "1234567890", "1112223334"],
            "state": ["MD", "MA", "NY", "CA", "TX"],
            "payment_category": ["General", "Research", "General", "General", "General"],
            "general_amount_usd": [Decimal("150000.00"), Decimal("50000.00"), Decimal("9000000.00"), Decimal("2500.00"), Decimal("900.00")],
            "research_amount_usd": [Decimal("0.00"), Decimal("200000.00"), Decimal("0.00"), Decimal("0.00"), Decimal("0.00")],
            "associated_research_amount_usd": [Decimal("0.00")] * 5,
            "general_payment_count": [12, 5, 500, 3, 1],
            "research_payment_count": [0, 8, 0, 0, 0],
        }),
    )
    pairs_pin = _pin(
        tmp_path / "cms_open_payments_hospital_payments.parquet",
        pa.table({
            "record_id": ["HP-1", "HP-2", "HP-BAD-DOC"],
            "program_year": [2024, 2024, 2024],
            "recipient_type": [
                "Covered Recipient Teaching Hospital",
                "Covered Recipient Teaching Hospital",
                "Covered Recipient Non-Physician Practitioner",  # MUST DROP!
            ],
            "reporting_entity_id": ["100000000286", "100000000286", "100000000286"],
            "reporting_entity_name": ["Pfizer Inc.", "Pfizer Inc.", "Pfizer Inc."],
            "teaching_hospital_ccn": ["210009", "220071", "210009"],
            "teaching_hospital_name": ["Johns Hopkins Hospital", "Massachusetts General Hospital", "Jane NP"],
            "teaching_hospital_npi": ["1992999999", "1881888888", "1234567890"],
            "teaching_hospital_state": ["MD", "MA", "MD"],
            "total_amount_usd": [Decimal("75000.50"), Decimal("42000.00"), Decimal("500.00")],
            "payment_count": [4, 2, 1],
            "payment_category": ["Research", "General", "General"],
        }),
    )
    partb_pin = _pin(
        tmp_path / "cms_part_b_manufacturer_associations.parquet",
        pa.table({
            "association_id": ["PB-1", "PB-2"],
            "program": ["Part B", "Part B"],
            "benefit_year": [2024, 2024],
            "hcpcs_code": ["J9035", "J9271"],
            "brand_name": ["DrugA", "DrugB"],
            "manufacturer_name": ["Pfizer Inc.", "Pfizer Inc."],
            "spending_allocation_status": ["not_allocated_in_source", "not_allocated_in_source"],
        }),
    )

    conn = CmsOpenPaymentsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "cms_open_payments_summaries": summaries_pin,
                "cms_open_payments_hospital_payments": pairs_pin,
                "cms_part_b_manufacturer_associations": partb_pin,
            },
        )
    )

    # Zero clinicians anywhere in entity_obs, id_claim, or rel_claim!
    obs = out.entity_obs.to_pylist()
    assert all(r["entity_kind"] == "organization" for r in obs)
    assert all("Clinician" not in r["canonical_name"] and "Physician" not in r["canonical_name"] for r in obs)

    # cms_ccn and npi attached strictly as is_primary=False (never merge keys)
    for ic in out.id_claim.to_pylist():
        assert ic["source_system"] in ("cms_ccn", "npi")
        assert ic["is_primary"] is False
        assert ic["source_identifier"] != "1234567890"

    rels = out.rel_claim.to_pylist()
    hosp_rels = [r for r in rels if r["relationship_type"] == "pharma_payment_to_hospital"]
    assert len(hosp_rels) == 2
    jhh_edge = next(r for r in hosp_rels if r["object_system"] == "cms_pac_id")
    assert jhh_edge["subject_system"] == "sec"
    assert jhh_edge["subject_identifier"] == "0000078003"
    assert jhh_edge["object_identifier"] == "0012345678"
    assert "total_usd=75000.50" in jhh_edge["role_detail"]

    mgh_edge = next(r for r in hosp_rels if r["object_system"] == "cms_open_payments_hospital")
    assert mgh_edge["object_identifier"] == "cms-hosp:220071"

    drug_rels = [r for r in rels if r["relationship_type"] == "manufactures_covered_drug"]
    assert len(drug_rels) == 1
    assert drug_rels[0]["subject_identifier"] == "0000078003"
    assert drug_rels[0]["object_identifier"] == "centers-for-medicare-medicaid-services"
    assert "hcpcs_count=2" in drug_rels[0]["role_detail"]
    assert "spending_allocation_status=not_allocated_in_source" in drug_rels[0]["role_detail"]


def test_cms_open_payments_refuses_planted_physician_table_and_columns(tmp_path: Path) -> None:
    conn = CmsOpenPaymentsConnector()
    bad_pin = _pin(
        tmp_path / "cms_open_payments_summaries.parquet",
        pa.table({
            "observation_id": ["1"],
            "program_year": [2024],
            "aggregation_level": ["hospitals"],
            "physician_first_name": ["John"],
            "physician_last_name": ["Clinician"],
        }),
    )
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"cms_open_payments_summaries": bad_pin},
            )
        )
