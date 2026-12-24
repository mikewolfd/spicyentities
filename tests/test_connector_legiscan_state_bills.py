"""Unit, negative-control, and real DuckDB engine-validation tests for LegiScanStateBillsConnector (ss-ckyg)."""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import entity_graph, guards, rulings
from spicyentities.connector_engine import (
    _NON_IDENTITY_HOLD_CATEGORIES,
    StatutoryWallViolationError,
    _validate_connector_output_duckdb,
)
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    validate_connector_registration,
)
from spicyentities.connectors import (
    LEGISCAN_CONNECTOR_CLASSES,
    LegiScanStateBillsConnector,
    get_legiscan_connectors,
)
from spicyentities.connectors.legiscan_state_bills import (
    ASSERTER_LEGISCAN_BILLS,
    RULING_BILL_AMBIGUOUS,
    RULING_EXT_ID_COLLISION,
    RULING_OPENSTATES_CANDIDATE,
    normalize_legiscan_external_id,
    normalize_state_code,
    parse_legiscan_bill_number,
    parse_lobbying_bill_ref,
    parse_reporting_year_window,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _pin(path: Path, table: pa.Table, *, system: str = "legiscan", scope: str = "unit") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T20:15:00Z",
        scope=scope,
    )


def _write_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    ocd_co_leg = "ocd-organization/11111111-1111-4111-8111-111111111111"
    ocd_ny_leg = "ocd-organization/22222222-2222-4222-8222-222222222222"
    ocd_tx_leg = "ocd-organization/33333333-3333-4333-8333-333333333333"
    ocd_co_sen = "ocd-person/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    ocd_ny_sen = "ocd-person/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    ocd_tx_2021 = "ocd-person/cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    ocd_tx_2025 = "ocd-person/dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    ocd_pierson_jr = "ocd-person/ffffffff-ffff-4fff-8fff-ffffffffffff"

    orgs = pa.table({
        "org_id": ["org:co_leg", "org:ny_leg", "org:tx_leg", "org:xcel"],
        "canonical_name": [
            "Colorado General Assembly",
            "New York State Legislature",
            "Texas Legislature",
            "Xcel Energy Inc.",
        ],
        "org_kind": [
            "state_legislative_body",
            "state_legislative_body",
            "state_legislative_body",
            "business",
        ],
        "parent_org_id": [None, None, None, None],
        "state": ["CO", "NY", "TX", "CO"],
        "country": ["US", "US", "US", "US"],
        "status": ["active", "active", "active", "active"],
        "audience": ["publishable", "publishable", "publishable", "publishable"],
    })
    people = pa.table({
        "person_id": [
            "person:caraveo",
            "person:evans",
            "person:rodriguez",
            "person:krueger",
            "person:tx2021",
            "person:tx2025",
            "person:judge",
            "person:pierson_jr",
            "person:john_bear_pa",
        ],
        "canonical_name": [
            "Yadira Caraveo",
            "Dwight Evans",
            "Robert Rodriguez",
            "Liz Krueger",
            "Alice Carter",
            "Bob Turner",
            "Hon. Samuel Judge",
            "Tommie Pierson Jr.",
            "John Bear",
        ],
        "normalized_name": [
            "yadira caraveo",
            "dwight evans",
            "robert rodriguez",
            "liz krueger",
            "alice carter",
            "bob turner",
            "samuel judge",
            "tommie pierson jr",
            "john bear",
        ],
        "birth_year": [1980, 1954, 1978, 1957, 1970, 1972, 1960, 1973, 1965],
        "primary_role": [
            "legislator",
            "legislator",
            "state_legislator",
            "state_legislator",
            "state_legislator",
            "state_legislator",
            "judge",
            "state_legislator",
            "state_legislator",
        ],
        "status": ["active"] * 9,
        "audience": ["publishable"] * 9,
    })
    ids = pa.table({
        "entity_kind": ["organization"] * 4 + ["person"] * 17,
        "person_id": [None] * 4 + [
            "person:caraveo", "person:caraveo",
            "person:evans", "person:evans",
            "person:rodriguez", "person:rodriguez",
            "person:krueger", "person:krueger",
            "person:tx2021", "person:tx2021",
            "person:tx2025", "person:tx2025",
            "person:judge", "person:judge",
            "person:pierson_jr", "person:pierson_jr",
            "person:john_bear_pa",
        ],
        "org_id": ["org:co_leg", "org:ny_leg", "org:tx_leg", "org:xcel"] + [None] * 17,
        "source_system": [
            "ocd_organization", "ocd_organization", "ocd_organization", "sec",
            "bioguide", "votesmart",
            "bioguide", "votesmart",
            "ocd_person", "votesmart",
            "ocd_person", "ballotpedia",
            "ocd_person", "votesmart",
            "ocd_person", "votesmart",
            "fjc", "votesmart",
            "ocd_person", "votesmart",
            "votesmart",
        ],
        "source_identifier": [
            ocd_co_leg, ocd_ny_leg, ocd_tx_leg, "0000072903",
            "C001134", "181770",
            "E000296", "9128",
            ocd_co_sen, "181713",
            ocd_ny_sen, "Liz Krueger",
            ocd_tx_2021, "500001",
            ocd_tx_2025, "500002",
            "9990001", "888888",
            ocd_pierson_jr, "124071",
            "60154",
        ],
        "is_primary": [
            True, True, True, True,
            True, False,
            True, False,
            True, False,
            True, False,
            True, False,
            True, False,
            True, False,
            True, False,
            True,
        ],
        "audience": ["publishable"] * 21,
    })
    redirects = pa.table({
        "entity_kind": pa.array([], type=pa.string()),
        "superseded_id": pa.array([], type=pa.string()),
        "current_id": pa.array([], type=pa.string()),
    })
    labels = pa.table({
        "entity_kind": pa.array([], type=pa.string()),
        "entity_id": pa.array([], type=pa.string()),
        "label": pa.array([], type=pa.string()),
    })

    paths = {
        "linked/organizations": base_dir / "organizations.parquet",
        "linked/people": base_dir / "people.parquet",
        "linked/entity-identifiers": base_dir / "entity-identifiers.parquet",
        "linked/entity-redirects": base_dir / "entity-redirects.parquet",
        "linked/entity-labels": base_dir / "entity-labels.parquet",
    }
    pq.write_table(orgs, paths["linked/organizations"])
    pq.write_table(people, paths["linked/people"])
    pq.write_table(ids, paths["linked/entity-identifiers"])
    pq.write_table(redirects, paths["linked/entity-redirects"])
    pq.write_table(labels, paths["linked/entity-labels"])
    return paths


def test_legiscan_registration_vocabularies_and_visual_review_doc() -> None:
    conn = LegiScanStateBillsConnector()
    assert validate_connector_registration(conn) == []
    assert LEGISCAN_CONNECTOR_CLASSES == (LegiScanStateBillsConnector,)
    assert [c.name for c in get_legiscan_connectors()] == ["legiscan_state_bills"]

    assert "legiscan_person" in guards.SYSTEM_DEFINITIONS
    assert "legiscan_person" in guards.PERSON_SYSTEMS
    assert "legiscan_person" not in guards.once_per_entity_systems()
    assert guards.system_pattern("legiscan_person") == r"^ls-person:[1-9][0-9]{0,11}$"
    assert "state_bill" not in guards.SYSTEM_DEFINITIONS

    assert guards.RELATIONSHIP_TYPES["lobbied_bill_sponsored_by"][1] == ("ocd_person", "bioguide")
    assert "lobbied_bill_sponsored_by" in guards.RELATIONSHIP_AUDIENCE_RULES
    assert guards.RELATIONSHIP_ASSERTERS[ASSERTER_LEGISCAN_BILLS] == "legiscan_state_bills"
    assert guards.LOCATOR_NAMESPACES[ASSERTER_LEGISCAN_BILLS] == "legiscan"
    assert entity_graph.classify_relationship_family("lobbied_bill_sponsored_by") == "lobbying_fara"

    for ruling_id in (RULING_EXT_ID_COLLISION, RULING_BILL_AMBIGUOUS, RULING_OPENSTATES_CANDIDATE):
        assert ruling_id in rulings.RULINGS
        assert rulings.RULINGS[ruling_id].disposition == "held"
    assert "legiscan-bill-join-ambiguous" in _NON_IDENTITY_HOLD_CATEGORIES

    review_doc = REPO_ROOT / conn.raw_visual_review_ref.review_doc_path
    assert review_doc.is_file()
    doc_text = review_doc.read_text(encoding="utf-8")
    assert conn.raw_visual_review_ref.original_sha256 in doc_text
    assert ("/" + "Users/") not in doc_text


def test_legiscan_normalizers_and_bill_parsers() -> None:
    assert normalize_state_code("US-CO") == "CO"
    assert normalize_state_code("ny") == "NY"
    assert normalize_state_code("USA") == ""

    assert normalize_legiscan_external_id("bioguide", "c001134") == "C001134"
    assert normalize_legiscan_external_id("bioguide", "INVALID") == ""
    assert normalize_legiscan_external_id("opensecrets", "n00038450") == "N00038450"
    assert normalize_legiscan_external_id("votesmart", 181770) == "181770"
    assert normalize_legiscan_external_id("votesmart", 0) == ""
    assert normalize_legiscan_external_id("ballotpedia", "Greg_Ball_(New_York)") == "Greg Ball (New York)"
    assert normalize_legiscan_external_id("ballotpedia", "https://ballotpedia.org/Liz_Krueger") == "Liz Krueger"

    assert parse_reporting_year_window("2025 - 2026") == (2025, 2026)
    assert parse_reporting_year_window("2020") == (2020, 2020)
    assert parse_reporting_year_window("unknown") is None

    assert parse_legiscan_bill_number("S00699") == ("S", 699)
    assert parse_legiscan_bill_number("HB1054") == ("HB", 1054)
    assert parse_legiscan_bill_number("OTHER25") is None

    # Colorado regular & special embedded-year formats
    assert parse_lobbying_bill_ref("US-CO", "HB20-1319", "Flavored Nicotine", "2019-2020") == ("HB", 1319, 2020, 2020, 0)
    assert parse_lobbying_bill_ref("US-CO", "SB25-B004", "AI Transparency", "2025-2026") == ("SB", 4, 2025, 2025, 1)
    assert parse_lobbying_bill_ref("US-CO", "OTHER25", "General lobbying", "2025-2026") is None

    # New York generic bill_or_subject_id + exact code in bill_or_subject_text
    assert parse_lobbying_bill_ref("US-NY", "State Bill", "S699-D", "2025 - 2026") == ("S", 699, 2025, 2026, 0)
    assert parse_lobbying_bill_ref("US-NY", "State Bill", "A7822", "2025 - 2026") == ("A", 7822, 2025, 2026, 0)
    assert parse_lobbying_bill_ref("US-NY", "State Bill", "Issues related to health insurance", "2025 - 2026") is None

    # Standard formats & Texas subject-code rejection
    assert parse_lobbying_bill_ref("US-TX", "H.B. 0001", "Budget", "2025") == ("HB", 1, 2025, 2025, 0)
    assert parse_lobbying_bill_ref("US-TX", "05", "Alcoholic Beverage Regulation", "2012") is None
    assert parse_lobbying_bill_ref("US-TX", "Other", "Not Applicable", "2014") is None
    assert parse_lobbying_bill_ref("US-TX", "HB 1", "No year", "") is None


def test_legiscan_end_to_end_duckdb_validation_and_negative_controls(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    conn = LegiScanStateBillsConnector()

    # 1. LegiScan people: covers multi-tenure, enrichment, cross-state collision, father/son, judge, committee, bio_json PII
    ls_people_tbl = pa.table({
        "people_id": [101, 305, 17981, 202, 303, 401, 402, 266, 22234, 15900, 999, 1481, 555],
        "state_abbr": ["CO", "PA", "US", "CO", "NY", "TX", "TX", "PA", "WY", "MO", "TX", "NY", "CO"],
        "role": ["Rep", "Rep", "Rep", "Sen", "Sen", "Rep", "Rep", "Rep", "Rep", "Rep", "Sen", "Rep", "Rep"],
        "party": ["D", "D", "D", "D", "D", "R", "R", "R", "R", "D", "R", None, "D"],
        "district": ["HD-031", "HD-203", "HD-PA-3", "SD-032", "SD-028", "HD-001", "HD-001", "HD-097", "HD-031", "HD-066", "SD-009", None, "HD-005"],
        "legislator_name": [
            "Yadira Caraveo",
            "Dwight Evans",
            "Dwight Evans",
            "Robert Rodriguez",
            "Liz Krueger",
            "Alice Carter",
            "Bob Turner",
            "John Bear",
            "John Bear",
            "Tommie Pierson",
            "Samuel Judge",
            "Rules",
            "Alex Valdez",
        ],
        "votesmart_id": [181770, 9128, 9128, 181713, 55235, 500001, 500002, 60154, 60154, 124071, 888888, None, 181741],
        "ballotpedia": [
            "Yadira_Caraveo",
            "Dwight_Evans",
            "Dwight_Evans",
            "Robert_Rodriguez_(Colorado)",
            "Liz_Krueger",
            "Alice_Carter",
            "Bob_Turner",
            "John_Bear_(Pennsylvania)",
            "John_Bear_(Wyoming)",
            "Tommie_Pierson_Sr.",
            "Samuel_Judge",
            None,
            "Alex_Valdez",
        ],
        "bioguide_id": ["C001134", None, "E000296", None, None, None, None, None, None, None, None, None, None],
        "opensecrets_id": ["N00049302", None, "N00038450", None, None, None, None, None, None, None, None, None, None],
        "ftm_eid": [44444, 13006152, 13006152, 55555, 66666, 77777, 88888, 13005820, 50052787, 4009594, 99999, None, 11111],
        "committee_sponsor": [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0],
        "bio_json": [
            '{"links":{"personal":{"email":"private@example.com","facebook":"https://fb.me/private"}}}'
        ] * 13,
        "first_seen_year": [2019, 2007, 2015, 2019, 2009, 2021, 2025, 2007, 2021, 2013, 2019, 2009, 2019],
        "last_seen_year": [2022, 2016, 2026, 2026, 2026, 2022, 2026, 2012, 2026, 2016, 2022, 2026, 2026],
    })

    # 2. LegiScan bills: CO regular, CO regular+special SB004, NY S00699, TX HB1 in 2021 vs 2025 regular vs TWO 2025 specials
    ls_bills_tbl = pa.table({
        "bill_id": [1346883, 1907428, 2042537, 1901450, 1467405, 1934188, 2041355, 2049999],
        "session_id": [1722, 2173, 2224, 2188, 1776, 2160, 2221, 2223],
        "state_abbr": ["CO", "CO", "CO", "NY", "TX", "TX", "TX", "TX"],
        "year_start": [2020, 2025, 2025, 2025, 2021, 2025, 2025, 2025],
        "year_end": [2020, 2025, 2025, 2026, 2022, 2026, 2025, 2025],
        "session_special": [0, 0, 1, 0, 0, 0, 1, 1],
        "bill_number": ["HB1319", "SB004", "SB004", "S00699", "HB1", "HB1", "HB1", "HB1"],
        "title": [
            "Prohibit Sale Of Flavored Nicotine Products",
            "Regulating Child Care Center Fees",
            "Increase Transparency for Algorithmic Systems",
            "Board of Elections Powers",
            "General Appropriations Bill 2021",
            "General Appropriations Bill 2025",
            "Special Session 1 Disaster Response",
            "Special Session 2 Disaster Response",
        ],
    })

    # 3. LegiScan sponsors: primary (1), co-sponsor (2), committee_sponsor=1, judicial sponsor
    ls_sponsors_tbl = pa.table({
        "bill_id": [1346883, 2042537, 2042537, 1901450, 1901450, 1467405, 1934188, 1934188],
        "session_id": [1722, 2224, 2224, 2188, 2188, 1776, 2160, 2160],
        "people_id": [101, 202, 101, 303, 1481, 401, 402, 999],
        "sponsor_type_id": [1, 1, 2, 1, 1, 1, 1, 1],
        "sponsor_order": [1, 1, 2, 1, 2, 1, 1, 2],
        "committee_sponsor": [0, 0, 0, 0, 1, 0, 0, 0],
    })

    # 4. Lobbying bill positions: CO regular, CO special SB25-B004, NY S699-D, TX HB1 2021, TX HB1 2025 Special (AMBIGUOUS!),
    #    plus rejected prose/subject/natural-person rows!
    lob_tbl = pa.table({
        "jurisdiction": ["US-CO", "US-CO", "US-NY", "US-NY", "US-TX", "US-TX", "US-TX", "US-CO", "US-CO"],
        "filing_id": ["F-1", "F-2", "F-3", "F-4", "F-5", "F-6", "F-7", "F-8", "F-9"],
        "reporting_year": [
            "2019-2020", "2025-2026", "2025 - 2026", "2025 - 2026",
            "2021", "2025 Special", "2012", "2025-2026", "2019-2020",
        ],
        "bill_or_subject_id": [
            "HB20-1319", "SB25-B004", "State Bill", "State Bill",
            "HB 1", "HB 1", "05", "OTHER25", "HB20-1319",
        ],
        "bill_or_subject_text": [
            "Flavored Nicotine", "AI Transparency", "S699-D", "Health insurance issues",
            "Budget 2021", "Disaster Special", "Alcoholic Beverage", "General", "Flavored Nicotine",
        ],
        "position_norm": ["oppose", "monitor", "support", "monitor", "support", "support", "unknown", "monitor", "oppose"],
        "client_name": [
            "JUUL Labs, Inc.",
            "Xcel Energy Inc.",
            "Natural Resources Defense Council",
            "Corning Incorporated",
            "Texas Energy Coalition",
            "Texas Energy Coalition",
            "Texas Beverage Association",
            "Xcel Energy Inc.",
            "John Doe",
        ],
        "firm_name": [None] * 9,
        "report_date": [
            date(2020, 3, 15), date(2025, 8, 22), date(2025, 5, 10), date(2025, 5, 11),
            date(2021, 4, 1), date(2025, 7, 15), date(2012, 6, 1), date(2025, 3, 1), date(2020, 3, 16),
        ],
    })

    # Optional OpenStates pins to verify held review_queue candidate (Alex Valdez) without auto-merge!
    os_ppl = pa.table({
        "ocd_person_id": ["ocd-person/45c957a4-0017-4c0c-8650-393d656fc5a0"],
        "name": ["Alex Valdez"],
        "state_code": ["CO"],
    })
    os_roles = pa.table({
        "ocd_person_id": ["ocd-person/45c957a4-0017-4c0c-8650-393d656fc5a0"],
        "role_kind": ["legislator_role"],
        "role_type": ["lower"],
        "district": ["5"],
        "start_date": ["2019-01-09"],
        "end_date": [None],
    })

    pins = {
        "legiscan_people": _pin(tmp_path / "ls_people.parquet", ls_people_tbl, system="legiscan"),
        "legiscan_bills": _pin(tmp_path / "ls_bills.parquet", ls_bills_tbl, system="legiscan"),
        "legiscan_sponsors": _pin(tmp_path / "ls_sponsors.parquet", ls_sponsors_tbl, system="legiscan"),
        "state_lobbying_bill_positions": _pin(tmp_path / "lob_pos.parquet", lob_tbl, system="spicy-regs"),
        "openstates_people": _pin(tmp_path / "os_ppl.parquet", os_ppl, system="spicy-regs"),
        "openstates_roles": _pin(tmp_path / "os_roles.parquet", os_roles, system="spicy-regs"),
    }

    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base_tables,
            input_pins=pins,
            scratch_dir=tmp_path / "scratch",
        )
    )

    # REAL DuckDB engine validation with ZERO monkeypatches!
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    id_rows = out.id_claim.to_pylist()
    rel_rows = out.rel_claim.to_pylist()
    jq_rows = out.judgement_or_queue.to_pylist()
    obs_rows = out.entity_obs.to_pylist()

    # 1. Verify multi-tenure Dwight Evans (305 PA + 17981 US) BOTH attach to bioguide:E000296!
    ls_claims = {(r["anchor_system"], r["anchor_identifier"], r["source_identifier"]) for r in id_rows if r["source_system"] == "legiscan_person"}
    assert ("bioguide", "E000296", "ls-person:305") in ls_claims
    assert ("bioguide", "E000296", "ls-person:17981") in ls_claims
    assert ("bioguide", "C001134", "ls-person:101") in ls_claims
    assert ("ocd_person", "ocd-person/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "ls-person:202") in ls_claims
    assert ("ocd_person", "ocd-person/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", "ls-person:303") in ls_claims

    # 2. Verify secondary enrichment normalized Ballotpedia underscores -> spaces & attached missing votesmart/opensecrets!
    enriched_bp = {(r["anchor_identifier"], r["source_identifier"]) for r in id_rows if r["source_system"] == "ballotpedia"}
    assert ("ocd-person/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "Robert Rodriguez (Colorado)") in enriched_bp
    assert ("C001134", "Yadira Caraveo") in enriched_bp
    enriched_vs = {(r["anchor_identifier"], r["source_identifier"]) for r in id_rows if r["source_system"] == "votesmart"}
    assert ("ocd-person/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", "55235") in enriched_vs
    enriched_os = {(r["anchor_identifier"], r["source_identifier"]) for r in id_rows if r["source_system"] == "opensecrets"}
    assert ("C001134", "N00049302") in enriched_os

    # 3. NEGATIVE CONTROLS on people:
    claimed_ls_ids = {r["source_identifier"] for r in id_rows if r["source_system"] == "legiscan_person"}
    assert "ls-person:266" not in claimed_ls_ids   # Cross-state John Bear PA/WY votesmart=60154 QUARANTINED!
    assert "ls-person:22234" not in claimed_ls_ids
    assert "ls-person:15900" not in claimed_ls_ids  # Father Tommie Pierson Sr. BLOCKED from merging with Jr.!
    assert "ls-person:999" not in claimed_ls_ids    # Judge Samuel Judge EXCLUDED (Daniel Anderl)!
    assert "ls-person:1481" not in claimed_ls_ids   # Committee Rules EXCLUDED!
    assert "ls-person:555" not in claimed_ls_ids    # Alex Valdez (no shared ext ID) NOT auto-merged!

    # 4. Verify review_queue holds: cross-state collision, ambiguous TX 2025 Special HB 1, and held OpenStates candidate!
    rq_by_cat = {}
    for q in jq_rows:
        if q["record_kind"] == "review_queue":
            rq_by_cat.setdefault(q["category"], []).append(q)
    assert "legiscan-external-id-collision" in rq_by_cat
    assert any("60154" in q["rationale_or_detail"] for q in rq_by_cat["legiscan-external-id-collision"])
    assert "legiscan-bill-join-ambiguous" in rq_by_cat
    assert any("HB1" in q["rationale_or_detail"] for q in rq_by_cat["legiscan-bill-join-ambiguous"])
    assert "legiscan-openstates-candidate" in rq_by_cat
    assert any("ls-person:555" in q["rationale_or_detail"] for q in rq_by_cat["legiscan-openstates-candidate"])

    # 5. Verify relationships: state_lobbied_bill (never synthetic bill org!) & lobbied_bill_sponsored_by (strictly primary public officials!)
    spon_edges = [r for r in rel_rows if r["relationship_type"] == "lobbied_bill_sponsored_by"]
    bill_edges = [r for r in rel_rows if r["relationship_type"] == "state_lobbied_bill"]

    # CO HB20-1319 -> JUUL -> bioguide:C001134 (Yadira Caraveo); natural-person "John Doe" skipped!
    assert any(
        r["subject_identifier"] == "slob-client:co:juul-labs-inc"
        and r["object_system"] == "bioguide"
        and r["object_identifier"] == "C001134"
        and "1346883" in r["role_detail"]
        and "positions=oppose" in r["role_detail"]
        for r in spon_edges
    )
    assert not any("john-doe" in r["subject_identifier"] for r in rel_rows)

    # CO Special SB25-B004 -> Xcel Energy (corroborated to sec:0000072903!) -> ocd_person Robert Rodriguez (NOT co-sponsor Caraveo!)
    assert any(
        r["subject_system"] == "sec"
        and r["subject_identifier"] == "0000072903"
        and r["object_identifier"] == "ocd-person/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        and "2042537" in r["role_detail"]
        and "SB004(2025S)" in r["role_detail"]
        for r in spon_edges
    )
    assert not any(
        r["subject_identifier"] == "0000072903" and r["object_identifier"] == "C001134"
        for r in spon_edges
    )

    # NY S699-D -> NRDC -> ocd_person Liz Krueger; committee sponsor flagged on state_lobbied_bill, NOT emitted as person edge!
    assert any(
        r["object_identifier"] == "ocd-person/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        and "1901450" in r["role_detail"]
        for r in spon_edges
    )
    assert any(
        r["object_system"] == "ocd_organization"
        and r["object_identifier"] == "ocd-organization/22222222-2222-4222-8222-222222222222"
        and "committee_sponsored=1" in r["role_detail"]
        for r in bill_edges
    )

    # Cross-session TX HB 1 isolation: 2021 lobbying links ONLY to 2021 sponsor (ocd_tx_2021), NEVER to 2025 sponsor (ocd_tx_2025) or judge!
    tx_spon_targets = {r["object_identifier"] for r in spon_edges if "state=TX;" in r["role_detail"]}
    assert tx_spon_targets == {"ocd-person/cccccccc-cccc-4ccc-8ccc-cccccccccccc"}

    # Zero synthetic bill organizations minted & zero personal email leaked from bio_json!
    assert all(o["role_or_kind"] in ("state_lobbying_client", "state_lobbying_firm") for o in obs_rows)
    for row in (*obs_rows, *id_rows, *rel_rows, *jq_rows):
        assert "private@example.com" not in str(row)


def test_legiscan_refuses_statutory_walls_and_pii_columns(tmp_path: Path) -> None:
    conn = LegiScanStateBillsConnector()
    dummy = pa.table({"people_id": [1], "state_abbr": ["CO"], "role": ["Rep"], "legislator_name": ["Jane Smith"]})

    # 1. 52 U.S.C. 30111(a)(4) forbidden pin path
    bad_52_pin = _pin(tmp_path / "fec_receipts.parquet", dummy, system="fec")
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                input_pins={"legiscan_people": bad_52_pin},
                scratch_dir=tmp_path / "s1",
            )
        )

    # 2. 5 U.S.C. 13107 forbidden disclosure path
    bad_5_pin = _pin(tmp_path / "house_disclosures.parquet", dummy, system="house")
    with pytest.raises(StatutoryWallViolationError):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                input_pins={"legiscan_people": bad_5_pin},
                scratch_dir=tmp_path / "s2",
            )
        )

    # 3. Personal PII column refused fail-closed
    pii_tbl = pa.table({
        "people_id": [1],
        "state_abbr": ["CO"],
        "role": ["Rep"],
        "legislator_name": ["Jane Smith"],
        "home_address": ["123 Private Ln"],
    })
    pii_pin = _pin(tmp_path / "ls_people_pii.parquet", pii_tbl, system="legiscan")
    with pytest.raises((StatutoryWallViolationError, ValueError)):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 24),
                base_tables={},
                input_pins={"legiscan_people": pii_pin},
                scratch_dir=tmp_path / "s3",
            )
        )
