"""Unit, negative-control, real DuckDB engine-validation, and end-to-end Stage 1-4 run_connectors()
integration tests for LegiScanStateBillsConnector (ss-ckyg)."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import build as seed_build, entity_graph, guards, precision, rulings
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.connector_engine import (
    _NON_IDENTITY_HOLD_CATEGORIES,
    EngineOptions,
    StatutoryWallViolationError,
    _validate_connector_output_duckdb,
    connector_phase,
    run_connectors,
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
    append_generational_suffix,
    derive_effective_state,
    normalize_legiscan_external_id,
    normalize_state_code,
    parse_legiscan_bill_number,
    parse_lobbying_bill_ref,
    parse_reporting_year_window,
)
from spicyentities.connectors.state_lobbying_and_travel import StateLobbyingAndTravelConnector
from tests.test_connector_engine import _OfflineDdkBackend, write_fixture_ledger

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
    ocd_bailey_sr = "ocd-person/12121212-1212-4212-8212-121212121212"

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
            "person:rooney_fl",
            "person:marshall_ga",
            "person:held_k000397",
            "person:bailey_sr",
            "person:va_cohen",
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
            "Thomas Rooney",
            "Jim Marshall",
            "Young Kim",
            "Billy Bailey Sr.",
            "Laura Jane Cohen",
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
            "thomas rooney",
            "jim marshall",
            "young kim",
            "billy bailey sr",
            "laura jane cohen",
        ],
        "birth_year": [1980, 1954, 1978, 1957, 1970, 1972, 1960, 1973, 1965, 1970, 1948, 1962, 1950, 1975],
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
            "legislator",
            "legislator",
            "legislator",
            "state_legislator",
            "state_legislator",
        ],
        "status": ["active"] * 14,
        "audience": ["publishable"] * 14,
    })
    ids = pa.table({
        "entity_kind": ["organization"] * 4 + ["person"] * 28,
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
            "person:rooney_fl", "person:rooney_fl", "person:rooney_fl",
            "person:marshall_ga", "person:marshall_ga", "person:marshall_ga",
            "person:held_k000397", "person:held_k000397",
            "person:bailey_sr", "person:bailey_sr",
            "person:va_cohen",
        ],
        "org_id": ["org:co_leg", "org:ny_leg", "org:tx_leg", "org:xcel"] + [None] * 28,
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
            "bioguide", "votesmart", "opensecrets",
            "bioguide", "votesmart", "opensecrets",
            "bioguide", "votesmart",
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
            "R000583", "107800", "N00029018",
            "M001146", "31916", "N00009635",
            "K000397", "151787",
            ocd_bailey_sr, "7533",
            "212047",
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
            True, False, False,
            True, False, False,
            True, False,
            True, False,
            True,
        ],
        "audience": ["publishable"] * 32,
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
    review_queue = pa.table({
        "queue_id": ["q:k000397"],
        "category": ["cl-elevated-judge-held"],
        "reason": ["Elevated judge hold"],
        "entity_kind": ["person"],
        "left_source_system": ["bioguide"],
        "left_source_identifier": ["K000397"],
        "right_source_system": ["courtlistener_person"],
        "right_source_identifier": ["9233"],
        "disposition": ["held"],
    })

    paths = {
        "linked/organizations": base_dir / "organizations.parquet",
        "linked/people": base_dir / "people.parquet",
        "linked/entity-identifiers": base_dir / "entity-identifiers.parquet",
        "linked/entity-redirects": base_dir / "entity-redirects.parquet",
        "linked/entity-labels": base_dir / "entity-labels.parquet",
        "linked/review-queue": base_dir / "review-queue.parquet",
    }
    pq.write_table(orgs, paths["linked/organizations"])
    pq.write_table(people, paths["linked/people"])
    pq.write_table(ids, paths["linked/entity-identifiers"])
    pq.write_table(redirects, paths["linked/entity-redirects"])
    pq.write_table(labels, paths["linked/entity-labels"])
    pq.write_table(review_queue, paths["linked/review-queue"])
    return paths


def test_legiscan_registration_vocabularies_phase1b_and_visual_review_doc() -> None:
    conn = LegiScanStateBillsConnector()
    assert validate_connector_registration(conn) == []
    assert conn.emit_judgements is False  # F1: opt-in positive person judgements
    assert connector_phase(conn) == 1     # F6: Phase 1B after openstates & state_lobbying_and_travel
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


def test_legiscan_normalizers_effective_state_suffix_and_bill_parsers() -> None:
    assert normalize_state_code("US-CO") == "CO"
    assert normalize_state_code("ny") == "NY"
    assert normalize_state_code("USA") == ""

    # F2: effective_state derives state from US districts AND Ballotpedia fallback!
    assert derive_effective_state("US", "HD-FL-17", "Thomas_Rooney_(Florida)") == "FL"
    assert derive_effective_state("US", "SD-PA", "Robert_Casey_(Pennsylvania)") == "PA"
    assert derive_effective_state("US", "", "Patrick_Murphy_(Florida)") == "FL"
    assert derive_effective_state("IL", "SD-027", "Tom_Rooney_(Illinois)") == "IL"

    # F4: suffix column appends valid generational suffixes only (ignoring non-generational typos)
    assert append_generational_suffix("Billy Bailey", "Jr.") == "Billy Bailey Jr."
    assert append_generational_suffix("Donald Payne Jr.", "Jr.") == "Donald Payne Jr."
    assert append_generational_suffix("Jane Smith", "Bagala") == "Jane Smith"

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

    # Colorado regular & special embedded-year formats; F8 strictly scoped to CO!
    assert parse_lobbying_bill_ref("US-CO", "HB20-1319", "Flavored Nicotine", "2019-2020") == ("HB", 1319, 2020, 2020, 0)
    assert parse_lobbying_bill_ref("US-CO", "SB25-B004", "AI Transparency", "2025-2026") == ("SB", 4, 2025, 2025, 1)
    assert parse_lobbying_bill_ref("US-CO", "OTHER25", "General lobbying", "2025-2026") is None
    assert parse_lobbying_bill_ref("US-TX", "HB20-1319", "Not Colorado", "2025") is None

    # New York generic bill_or_subject_id + exact code in bill_or_subject_text
    assert parse_lobbying_bill_ref("US-NY", "State Bill", "S699-D", "2025 - 2026") == ("S", 699, 2025, 2026, 0)
    assert parse_lobbying_bill_ref("US-NY", "State Bill", "A7822", "2025 - 2026") == ("A", 7822, 2025, 2026, 0)
    assert parse_lobbying_bill_ref("US-NY", "State Bill", "Issues related to health insurance", "2025 - 2026") is None

    # Standard formats & Texas subject-code rejection
    assert parse_lobbying_bill_ref("US-TX", "H.B. 0001", "Budget", "2025") == ("HB", 1, 2025, 2025, 0)
    assert parse_lobbying_bill_ref("US-TX", "05", "Alcoholic Beverage Regulation", "2012") is None
    assert parse_lobbying_bill_ref("US-TX", "Other", "Not Applicable", "2014") is None
    assert parse_lobbying_bill_ref("US-TX", "HB 1", "No year", "") is None


def test_legiscan_end_to_end_duckdb_validation_and_all_negative_controls(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    conn = LegiScanStateBillsConnector()

    # Covers: multi-tenure Dwight Evans (PA+US), US-vs-state collisions (Rooney IL vs FL, Marshall PA vs GA),
    # US-vs-US collision (Patrick Murphy PA vs FL), intra-state incompatible names (Cohen vs Henson VA),
    # cross-state non-US (John Bear PA vs WY), suffix-column generational conflict (Billy Bailey Jr. vs Sr.),
    # held base anchor (K000397), judge (Daniel Anderl), committee_sponsor=1, bio_json PII!
    ls_people_tbl = pa.table({
        "people_id": [
            101, 305, 17981, 202, 303, 401, 402,
            266, 22234, 15900, 999, 1481, 555,
            9316, 17982, 365, 9087, 9097, 15231,
            24979, 24980, 19999, 102,
        ],
        "state_abbr": [
            "CO", "PA", "US", "CO", "NY", "TX", "TX",
            "PA", "WY", "MO", "TX", "NY", "CO",
            "US", "IL", "PA", "US", "US", "US",
            "VA", "VA", "US", "WV",
        ],
        "role": [
            "Rep", "Rep", "Rep", "Sen", "Sen", "Rep", "Rep",
            "Rep", "Rep", "Rep", "Sen", "Rep", "Rep",
            "Rep", "Sen", "Rep", "Rep", "Rep", "Rep",
            "Rep", "Rep", "Rep", "Sen",
        ],
        "party": ["D"] * 23,
        "district": [
            "HD-031", "HD-203", "HD-PA-3", "SD-032", "SD-028", "HD-001", "HD-001",
            "HD-097", "HD-031", "HD-066", "SD-009", None, "HD-005",
            "HD-FL-17", "SD-027", "HD-014", "HD-GA-8", "HD-PA-8", "HD-FL-18",
            "HD-015", "HD-019", "HD-CA-40", "SD-009",
        ],
        "legislator_name": [
            "Yadira Caraveo", "Dwight Evans", "Dwight Evans", "Robert Rodriguez", "Liz Krueger", "Alice Carter", "Bob Turner",
            "John Bear", "John Bear", "Tommie Pierson", "Samuel Judge", "Rules", "Alex Valdez",
            "Thomas Rooney", "Tom Rooney", "James Marshall", "Jim Marshall", "Patrick Murphy", "Patrick Murphy",
            "Laura Jane Cohen", "Rozia Henson", "Young Kim", "Billy Bailey",
        ],
        "suffix": [
            "", "", "", "", "", "", "",
            "", "", "Sr.", "", "", "",
            "", "", "", "", "", "",
            "", "Jr.", "", "Jr.",
        ],
        "votesmart_id": [
            181770, 9128, 9128, 181713, 55235, 500001, 500002,
            60154, 60154, 124071, 888888, None, 181741,
            107800, 107800, 31916, 31916, 137652, 137652,
            212047, 212047, 151787, 7533,
        ],
        "ballotpedia": [
            "Yadira_Caraveo", "Dwight_Evans", "Dwight_Evans", "Robert_Rodriguez_(Colorado)", "Liz_Krueger", "Alice_Carter", "Bob_Turner",
            "John_Bear_(Pennsylvania)", "John_Bear_(Wyoming)", "Tommie_Pierson_Sr.", "Samuel_Judge", None, "Alex_Valdez",
            "Thomas_Rooney_(Florida)", "Tom_Rooney_(Illinois)", "Jim_Marshall", "James_Marshall_(Georgia)", "Patrick_J._Murphy_(Pennsylvania)", "Patrick_Murphy_(Florida)",
            "Laura_Jane_Cohen", "Rozia_Henson", "Young_Kim", None,
        ],
        "bioguide_id": [
            "C001134", None, "E000296", None, None, None, None,
            None, None, None, None, None, None,
            None, None, None, None, None, None,
            None, None, "K000397", None,
        ],
        "opensecrets_id": [
            "N00049302", None, "N00038450", None, None, None, None,
            None, None, None, None, None, None,
            "N00029018", None, None, "N00009635", None, None,
            None, None, None, None,
        ],
        "ftm_eid": [44444] * 23,
        "committee_sponsor": [0] * 11 + [1] + [0] * 11,
        "bio_json": [
            '{"links":{"personal":{"email":"private@example.com","facebook":"https://fb.me/private"}}}'
        ] * 23,
        "first_seen_year": [2019] * 23,
        "last_seen_year": [2026] * 23,
    })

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
    ls_sponsors_tbl = pa.table({
        "bill_id": [1346883, 2042537, 2042537, 1901450, 1901450, 1467405, 1934188, 1934188],
        "session_id": [1722, 2224, 2224, 2188, 2188, 1776, 2160, 2160],
        "people_id": [101, 202, 101, 303, 1481, 401, 402, 999],
        "sponsor_type_id": [1, 1, 2, 1, 1, 1, 1, 1],
        "sponsor_order": [1, 1, 2, 1, 2, 1, 1, 2],
        "committee_sponsor": [0, 0, 0, 0, 1, 0, 0, 0],
    })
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
    os_ppl = pa.table({
        "ocd_person_id": [
            "ocd-person/45c957a4-0017-4c0c-8650-393d656fc5a0",
            "ocd-person/99999999-9999-4999-8999-999999999999",
        ],
        "name": ["Alex Valdez", "Billy Bailey"],
        "state_code": ["CO", "WV"],
    })
    os_roles = pa.table({
        "ocd_person_id": [
            "ocd-person/45c957a4-0017-4c0c-8650-393d656fc5a0",
            "ocd-person/99999999-9999-4999-8999-999999999999",
        ],
        "role_kind": ["legislator_role", "legislator_role"],
        "role_type": ["lower", "upper"],
        "district": ["5", "9"],
        "start_date": ["2019-01-09", "2019-01-01"],
        "end_date": [None, None],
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

    # F1: default emit_judgements=False emits ZERO positive person judgements!
    assert [q for q in jq_rows if q["record_kind"] == "judgement"] == []

    # 1. Valid corroborated matches (including multi-tenure Dwight Evans PA+US and uncollided opensecrets on FL Rooney/GA Marshall)
    ls_claims = {(r["anchor_system"], r["anchor_identifier"], r["source_identifier"]) for r in id_rows if r["source_system"] == "legiscan_person"}
    assert ("bioguide", "E000296", "ls-person:305") in ls_claims
    assert ("bioguide", "E000296", "ls-person:17981") in ls_claims
    assert ("bioguide", "C001134", "ls-person:101") in ls_claims
    assert ("bioguide", "R000583", "ls-person:9316") in ls_claims   # FL Thomas Rooney via unique opensecrets
    assert ("bioguide", "M001146", "ls-person:9087") in ls_claims   # GA Jim Marshall via unique opensecrets
    assert ("ocd_person", "ocd-person/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "ls-person:202") in ls_claims
    assert ("ocd_person", "ocd-person/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", "ls-person:303") in ls_claims

    # 2. F2, F3, F4 NEGATIVE CONTROLS on people:
    claimed_ls_ids = {r["source_identifier"] for r in id_rows if r["source_system"] == "legiscan_person"}
    assert "ls-person:17982" not in claimed_ls_ids  # F2: IL Tom Rooney BLOCKED from FL R000583!
    assert "ls-person:365" not in claimed_ls_ids    # F2: PA James Marshall BLOCKED from GA M001146!
    assert "ls-person:9097" not in claimed_ls_ids   # F2: PA Patrick Murphy US-vs-US collision BLOCKED!
    assert "ls-person:15231" not in claimed_ls_ids  # F2: FL Patrick Murphy US-vs-US collision BLOCKED!
    assert "ls-person:24979" not in claimed_ls_ids  # F2: VA Laura Jane Cohen intra-state collision BLOCKED!
    assert "ls-person:24980" not in claimed_ls_ids  # F2: VA Rozia Henson Jr. intra-state collision BLOCKED!
    assert "ls-person:266" not in claimed_ls_ids    # F2: PA/WY John Bear cross-state collision BLOCKED!
    assert "ls-person:22234" not in claimed_ls_ids
    assert "ls-person:19999" not in claimed_ls_ids  # F3: Held base anchor bioguide:K000397 SKIPPED!
    assert "ls-person:102" not in claimed_ls_ids    # F4: Billy Bailey (suffix=Jr.) BLOCKED from Billy Bailey Sr.!
    assert "ls-person:15900" not in claimed_ls_ids  # F4: Tommie Pierson (suffix=Sr.) BLOCKED from Jr.!
    assert "ls-person:999" not in claimed_ls_ids    # Judge excluded (Daniel Anderl)!
    assert "ls-person:1481" not in claimed_ls_ids   # Committee excluded!
    assert "ls-person:555" not in claimed_ls_ids    # Unmatched Alex Valdez NOT auto-merged!

    # 3. Verify review_queue holds (all collisions, ambiguous TX 2025 Special HB 1, Alex Valdez candidate, NO Billy Bailey Jr. -> Billy Bailey!)
    rq_by_cat: dict[str, list[dict[str, object]]] = {}
    for q in jq_rows:
        if q["record_kind"] == "review_queue":
            rq_by_cat.setdefault(str(q["category"]), []).append(q)
    coll_details = [str(q["rationale_or_detail"]) for q in rq_by_cat.get("legiscan-external-id-collision", [])]
    for code in ("60154", "107800", "31916", "137652", "212047"):
        assert any(code in d for d in coll_details), f"Missing collision {code} in review_queue"
    assert any("HB1" in str(q["rationale_or_detail"]) for q in rq_by_cat.get("legiscan-bill-join-ambiguous", []))
    os_cand_details = [str(q["rationale_or_detail"]) for q in rq_by_cat.get("legiscan-openstates-candidate", [])]
    assert any("ls-person:555" in d for d in os_cand_details)
    # F4: Billy Bailey (suffix='Jr.' -> 'Billy Bailey Jr.') MUST NOT match OpenStates 'Billy Bailey' (no suffix)!
    assert not any("ls-person:102" in d for d in os_cand_details)

    # 4. Verify relationships & privacy wall
    spon_edges = [r for r in rel_rows if r["relationship_type"] == "lobbied_bill_sponsored_by"]
    bill_edges = [r for r in rel_rows if r["relationship_type"] == "state_lobbied_bill"]
    assert any(
        r["subject_identifier"] == "slob-client:co:juul-labs-inc"
        and r["object_system"] == "bioguide"
        and r["object_identifier"] == "C001134"
        and "1346883" in r["role_detail"]
        and "positions=oppose" in r["role_detail"]
        for r in spon_edges
    )
    assert not any("john-doe" in r["subject_identifier"] for r in rel_rows)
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
    assert any(
        r["object_system"] == "ocd_organization"
        and r["object_identifier"] == "ocd-organization/22222222-2222-4222-8222-222222222222"
        and "committee_sponsored=1" in r["role_detail"]
        for r in bill_edges
    )
    tx_spon_targets = {r["object_identifier"] for r in spon_edges if "state=TX;" in r["role_detail"]}
    assert tx_spon_targets == {"ocd-person/cccccccc-cccc-4ccc-8ccc-cccccccccccc"}
    assert all(o["role_or_kind"] in ("state_lobbying_client", "state_lobbying_firm") for o in obs_rows)
    for row in (*obs_rows, *id_rows, *rel_rows, *jq_rows):
        assert "private@example.com" not in str(row)

    # Verify opt-in emit_judgements=True still emits valid E3 judgements when explicitly enabled
    opt_in_out = LegiScanStateBillsConnector(emit_judgements=True).extract(
        ConnectorContext(
            as_of=date(2026, 12, 24),
            base_tables=base_tables,
            input_pins=pins,
            scratch_dir=tmp_path / "scratch_optin",
        )
    )
    _validate_connector_output_duckdb(
        LegiScanStateBillsConnector(emit_judgements=True),
        opt_in_out,
        allowed_source_shas=frozenset(p.sha256 for p in opt_in_out.source_pins),
        allow_tier2_mint=True,
    )
    assert any(
        q["record_kind"] == "judgement" and q["left_source_identifier"] == "ls-person:101"
        for q in opt_in_out.judgement_or_queue.to_pylist()
    )


def test_legiscan_real_stage1_to_stage4_run_connectors_with_phase1a_lobbying_and_holds(
    tmp_path: Path,
) -> None:
    """F7: Real end-to-end Stage 1-4 run_connectors() integration test against a frozen VerifiedBaseSnapshot.

    Co-runs Phase-1A StateLobbyingAndTravelConnector + Phase-1B LegiScanStateBillsConnector with:
    - Existing open identity hold in linked/review-queue.parquet (0 Stage 4C identifier-conflict!),
    - Shared slob-client:* anchor with differing capitalization across Phase 1A vs Phase 1B (0 obs_conflict!),
    - US-district cross-state collision (Tom Rooney IL vs FL, Patrick Murphy PA vs FL) & intra-state
      incompatible-name collision (Cohen vs Henson VA),
    - suffix-column generational conflict blocking (Billy Bailey Jr. vs Billy Bailey Sr.),
    - 0 uncovered strata under precision.person_merge_bearing_counts()!
    """
    project = seed_build.write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    res = seed_build.build_seed_release(
        tmp_path / "base-cat",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base-snapshot"
    snap_manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=snap_manifest.lock_sha256)

    # Pick two active publishable base legislators (bioguide) from the frozen fixture snapshot:
    # one stays clean (target_bio), one gets an open identity hold in linked/review-queue (held_bio)!
    ppl_rows = pq.read_table(base.tables["linked/people"]).to_pylist()
    id_rows_base = pq.read_table(base.tables["linked/entity-identifiers"]).to_pylist()
    bio_by_pid = {
        r["person_id"]: r["source_identifier"]
        for r in id_rows_base
        if r["entity_kind"] == "person" and r["source_system"] == "bioguide" and r["person_id"]
    }
    clean_leg_candidates = [
        (r["person_id"], bio_by_pid[r["person_id"]], r["canonical_name"])
        for r in ppl_rows
        if r["person_id"] in bio_by_pid
        and r["status"] == "active"
        and r["audience"] == "publishable"
        and r["primary_role"] == "legislator"
    ]
    assert len(clean_leg_candidates) >= 2
    target_pid, target_bio, target_name = clean_leg_candidates[0]
    held_pid, held_bio, held_name = clean_leg_candidates[1]

    # Inject a held open identity queue row on held_bio into base linked/review-queue.parquet
    # (exact scenario reproducing live base_v71 bioguide:K000397!).
    rq_tbl = pq.read_table(base.tables["linked/review-queue"])
    held_row = {col: None for col in rq_tbl.column_names}
    held_row.update({
        "queue_id": "q:test-held-bio",
        "category": "cl-elevated-judge-held",
        "reason": "Simulated elevated-judge hold on base bioguide",
        "entity_kind": "person",
        "left_source_system": "bioguide",
        "left_source_identifier": held_bio,
        "right_source_system": "courtlistener_person",
        "right_source_identifier": "9233",
        "proposed": "positive",
        "evidence_grade": None,
        "method_version": "seed-fixture@1",
        "locator": "seed:test#held_bio",
        "detail": f"Held bioguide {held_bio}",
        "source_sha256": "a" * 64,
        "disposition": "held",
        "ruling": "cl-elevated-judge-held",
    })
    aug_dir = tmp_path / "aug_base"
    aug_dir.mkdir(parents=True, exist_ok=True)
    aug_rq_path = aug_dir / "review-queue.parquet"
    pq.write_table(pa.concat_tables([rq_tbl, pa.Table.from_pylist([held_row], schema=rq_tbl.schema)]), aug_rq_path)
    aug_base = replace(
        base,
        tables={**base.tables, "linked/review-queue": aug_rq_path},
        prior_review_queue=aug_rq_path,
    )

    # Phase 1A StateLobbyingAndTravelConnector input: mints slob-client:co:acme-energy-corp with ALL-CAPS name!
    p1a_lob_tbl = pa.table({
        "record_id": ["R-1"],
        "state_code": ["CO"],
        "filing_year": [2025],
        "client_name": ["ACME ENERGY CORP"],
        "bill_number": ["HB25-1001"],
        "position": ["support"],
    })
    p1a_pin = _pin(tmp_path / "p1a_state_lobbying.parquet", p1a_lob_tbl, system="spicy-regs")

    # Phase 1B LegiScanStateBillsConnector inputs:
    # - Matches target_bio cleanly; tries held_bio (must skip -> 0 identifier-conflict!);
    # - Plants Tom Rooney IL vs FL, Patrick Murphy PA vs FL, Cohen vs Henson VA, Billy Bailey Jr. vs Sr.
    # - Uses Title-Case "Acme Energy Corp." (same slob-client:co:acme-energy-corp anchor as Phase 1A -> 0 obs_conflict!)
    ls_ppl_tbl = pa.table({
        "people_id": [501, 502, 9316, 17982, 9097, 15231, 24979, 24980, 102],
        "state_abbr": ["CO", "CO", "US", "IL", "US", "US", "VA", "VA", "WV"],
        "role": ["Rep", "Rep", "Rep", "Sen", "Rep", "Rep", "Rep", "Rep", "Sen"],
        "party": ["D"] * 9,
        "district": ["HD-001", "HD-002", "HD-FL-17", "SD-027", "HD-PA-8", "HD-FL-18", "HD-015", "HD-019", "SD-009"],
        "legislator_name": [
            target_name, held_name, "Thomas Rooney", "Tom Rooney",
            "Patrick Murphy", "Patrick Murphy", "Laura Jane Cohen", "Rozia Henson", "Billy Bailey",
        ],
        "suffix": ["", "", "", "", "", "", "", "Jr.", "Jr."],
        "votesmart_id": [700001, 700002, 107800, 107800, 137652, 137652, 212047, 212047, 7533],
        "ballotpedia": [
            target_name.replace(" ", "_"),
            held_name.replace(" ", "_"),
            "Thomas_Rooney_(Florida)",
            "Tom_Rooney_(Illinois)",
            "Patrick_J._Murphy_(Pennsylvania)",
            "Patrick_Murphy_(Florida)",
            "Laura_Jane_Cohen",
            "Rozia_Henson",
            None,
        ],
        "bioguide_id": [target_bio, held_bio, None, None, None, None, None, None, None],
        "opensecrets_id": [None] * 9,
        "committee_sponsor": [0] * 9,
        "first_seen_year": [2020] * 9,
        "last_seen_year": [2026] * 9,
    })
    ls_bills_tbl = pa.table({
        "bill_id": [990001],
        "session_id": [2173],
        "state_abbr": ["CO"],
        "year_start": [2025],
        "year_end": [2025],
        "session_special": [0],
        "bill_number": ["HB1001"],
        "title": ["Clean Grid Modernization Act"],
    })
    ls_spon_tbl = pa.table({
        "bill_id": [990001, 990001],
        "session_id": [2173, 2173],
        "people_id": [501, 502],
        "sponsor_type_id": [1, 1],
        "sponsor_order": [1, 2],
        "committee_sponsor": [0, 0],
    })
    p1b_lob_tbl = pa.table({
        "jurisdiction": ["US-CO"],
        "filing_id": ["F-99"],
        "reporting_year": ["2025-2026"],
        "bill_or_subject_id": ["HB25-1001"],
        "bill_or_subject_text": ["Clean Grid Modernization Act"],
        "position_norm": ["support"],
        "client_name": ["Acme Energy Corp."],
        "firm_name": [None],
        "report_date": [date(2025, 4, 15)],
    })

    out_dir = tmp_path / "engine_out"
    build_res = run_connectors(
        aug_base,
        (StateLobbyingAndTravelConnector(), LegiScanStateBillsConnector()),
        output_dir=out_dir,
        ledger=ledger_tail,
        options=EngineOptions(
            as_of=date(2026, 12, 24),
            allow_tier2_mint=True,
            two_phase=True,
            run_precision_gate=False,
        ),
        connector_input_pins={
            "state_lobbying_and_travel": {"state_lobbying:co": p1a_pin},
            "legiscan_state_bills": {
                "legiscan_people": _pin(tmp_path / "e2e_ls_ppl.parquet", ls_ppl_tbl, system="legiscan"),
                "legiscan_bills": _pin(tmp_path / "e2e_ls_bills.parquet", ls_bills_tbl, system="legiscan"),
                "legiscan_sponsors": _pin(tmp_path / "e2e_ls_spon.parquet", ls_spon_tbl, system="legiscan"),
                "state_lobbying_bill_positions": _pin(tmp_path / "e2e_lob.parquet", p1b_lob_tbl, system="spicy-regs"),
            },
        },
    )

    out_ids = pq.read_table(build_res.tables_dir / "linked/entity-identifiers.parquet").to_pylist()
    out_rels = pq.read_table(build_res.tables_dir / "linked/entity-relationships.parquet").to_pylist()
    out_rq = pq.read_table(build_res.tables_dir / "linked/review-queue.parquet").to_pylist()
    out_judg = pq.read_table(build_res.tables_dir / "linked/entity-judgements.parquet").to_pylist()

    # 1. ZERO Stage 4C identifier-conflict / e3-s13-held / obs_conflict rows!
    conflicts = [r for r in out_rq if r["category"] == "identifier-conflict" or r["ruling"] == "e3-s13-held"]
    assert conflicts == [], f"Unexpected Stage 4C identifier-conflict rows: {conflicts}"

    # 2. ZERO new uncovered strata under precision.person_merge_bearing_counts()!
    base_judg = pq.read_table(aug_base.tables["linked/entity-judgements"]).to_pylist()
    assert precision.person_merge_bearing_counts(out_judg) == precision.person_merge_bearing_counts(base_judg)

    # 3. Clean target_pid received ls-person:501; held_pid did NOT receive ls-person:502!
    ls_id_map = {r["source_identifier"]: r["person_id"] for r in out_ids if r["source_system"] == "legiscan_person"}
    assert ls_id_map.get("ls-person:501") == target_pid
    assert "ls-person:502" not in ls_id_map
    assert "ls-person:17982" not in ls_id_map
    assert "ls-person:9097" not in ls_id_map
    assert "ls-person:15231" not in ls_id_map
    assert "ls-person:24979" not in ls_id_map
    assert "ls-person:24980" not in ls_id_map

    # 4. Collisions quarantined cleanly in linked/review-queue.parquet!
    rq_details = [str(r["detail"]) for r in out_rq if r["category"] == "legiscan-external-id-collision"]
    for code in ("107800", "137652", "212047"):
        assert any(code in d for d in rq_details), f"Missing collision {code} in engine review-queue"

    # 5. Phase-1B reused Phase-1A slob-client:co:acme-energy-corp anchor and linked lobbied_bill_sponsored_by -> target_bio!
    assert any(
        r["relationship_type"] == "lobbied_bill_sponsored_by"
        and r["subject_system"] == "state_lobbying_client"
        and r["subject_identifier"] == "slob-client:co:acme-energy-corp"
        and r["object_system"] == "bioguide"
        and r["object_identifier"] == target_bio
        and "990001" in str(r["role_detail"])
        for r in out_rels
    )
    # Held sponsor held_bio must NOT receive lobbied_bill_sponsored_by edge!
    assert not any(
        r["relationship_type"] == "lobbied_bill_sponsored_by" and r["object_identifier"] == held_bio
        for r in out_rels
    )


def test_legiscan_refuses_statutory_walls_and_pii_columns(tmp_path: Path) -> None:
    conn = LegiScanStateBillsConnector()
    dummy = pa.table({"people_id": [1], "state_abbr": ["CO"], "role": ["Rep"], "legislator_name": ["Jane Smith"]})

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
