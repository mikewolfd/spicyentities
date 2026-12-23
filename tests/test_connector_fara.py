"""Unit tests for Wave 2C DOJ FARA connector (connectors/fara.py)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_arrow_table_schema,
)
from spicyentities.connectors.fara import (
    FARA_OPEN_STATUS_BASIS,
    FARA_RULING_INVERTED_DATES,
    FARA_RULING_SOLO_INDIVIDUAL,
    FaraConnector,
    clean_fara_text,
)

AS_OF = date(2026, 12, 23)


def _write_pin(path: Path, table: pa.Table, system: str) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    digest = sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=digest,
        observed_at="2026-12-20T11:26:33Z",
        scope=f"test:{system}",
    )


def _write_base_people(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    people_path = base_dir / "people.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {
                "person_id": "person:1111111111111111",
                "canonical_name": "Jane Policy",
                "normalized_name": "jane policy",
                "birth_year": 1975,
                "primary_role": "lobbyist",
                "status": "active",
                "audience": "publishable",
            },
            {
                "person_id": "person:2222222222222222",
                "canonical_name": "John Smith",
                "normalized_name": "john smith",
                "birth_year": 1970,
                "primary_role": "lobbyist",
                "status": "active",
                "audience": "publishable",
            },
            {
                "person_id": "person:3333333333333333",
                "canonical_name": "John Smith",
                "normalized_name": "john smith",
                "birth_year": 1980,
                "primary_role": "legislator",
                "status": "active",
                "audience": "publishable",
            },
            {
                "person_id": "person:4444444444444444",
                "canonical_name": "Private Citizen",
                "normalized_name": "private citizen",
                "birth_year": 1982,
                "primary_role": "sec_insider",
                "status": "active",
                "audience": "internal_evidence_only",
            },
            # P1-4: Namesake collision between publishable lobbyist and a judge!
            {
                "person_id": "person:5555555555555555",
                "canonical_name": "Morgan Judgeclash",
                "normalized_name": "morgan judgeclash",
                "birth_year": 1968,
                "primary_role": "lobbyist",
                "status": "active",
                "audience": "publishable",
            },
            {
                "person_id": "person:6666666666666666",
                "canonical_name": "Morgan Judgeclash",
                "normalized_name": "morgan judgeclash",
                "birth_year": 1955,
                "primary_role": "judge",
                "status": "active",
                "audience": "publishable",
            },
            # P1-4: Expired identifier (valid_through < as_of) must NOT match!
            {
                "person_id": "person:7777777777777777",
                "canonical_name": "Expired Agent",
                "normalized_name": "expired agent",
                "birth_year": 1960,
                "primary_role": "lobbyist",
                "status": "active",
                "audience": "publishable",
            },
        ]),
        people_path,
    )
    pq.write_table(
        pa.Table.from_pylist([
            {
                "entity_kind": "person",
                "source_system": "lda_lobbyist",
                "source_identifier": "15922",
                "person_id": "person:1111111111111111",
                "org_id": None,
                "is_primary": True,
                "valid_from": date(2015, 1, 1),
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "lda_lobbyist",
                "source_identifier": "99001",
                "person_id": "person:2222222222222222",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "bioguide",
                "source_identifier": "S000001",
                "person_id": "person:3333333333333333",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "sec_person",
                "source_identifier": "0001234567",
                "person_id": "person:4444444444444444",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "internal_evidence_only",
            },
            {
                "entity_kind": "person",
                "source_system": "lda_lobbyist",
                "source_identifier": "55555",
                "person_id": "person:5555555555555555",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "fjc",
                "source_identifier": "1234567",
                "person_id": "person:6666666666666666",
                "org_id": None,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "person",
                "source_system": "lda_lobbyist",
                "source_identifier": "77777",
                "person_id": "person:7777777777777777",
                "org_id": None,
                "is_primary": True,
                "valid_from": date(2010, 1, 1),
                "valid_through": date(2020, 12, 31),
                "audience": "publishable",
            },
        ]),
        ids_path,
    )
    return {
        "linked/people": people_path,
        "linked/entity-identifiers": ids_path,
    }


def test_clean_fara_text_cp1252_and_whitespace() -> None:
    assert clean_fara_text(" Washington\x00 ") == "Washington"
    assert clean_fara_text("20006 ") == "20006"
    # Leaked cp1252 C1 bytes: 0x92 right single quote, 0x96 en dash
    assert clean_fara_text("O\x92Connor\x96Global\xa0Partners LLC ") == "O’Connor–Global Partners LLC"


def test_fara_connector_quirks_privacy_and_glob_safe_paths(tmp_path: Path) -> None:
    conn = FaraConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.export_tier == "public_clean"
    assert conn.statutory_wall_attestation.excludes_52_usc_30111_a_4 is True
    assert conn.statutory_wall_attestation.private_individuals_internal is True

    # Directory containing DuckDB glob metacharacters [ ] ? to prove glob-safe Parquet reading.
    data_dir = tmp_path / "fara[2026]?slice"

    reg_table = pa.Table.from_pylist([
        {
            "registration_number": " 0042 ",
            "registrant_name": " O\x92Connor Strategies LLC ",
            "registration_date": date(2020, 1, 15),
            "termination_date": None,
            "registration_status": "no_termination_reported",
            "source_record_id": "reg-0042",
        },
        {
            "registration_number": "7810",
            "registrant_name": "Friess, Katherine ",
            "registration_date": date(2026, 12, 7),
            "termination_date": None,
            "registration_status": "no_termination_reported",
            "source_record_id": "reg-7810",
        },
        {
            "registration_number": "7811",
            "registrant_name": "Alex Solo",
            "registration_date": date(2024, 3, 1),
            "termination_date": None,
            "registration_status": "no_termination_reported",
            "source_record_id": "reg-7811",
        },
        {
            # P1-3 + Round-2 P1-1: Corporate registrant with inverted termination_date < registration_date ->
            # held in review_queue AND skipped from entity_obs/id_claim/label_claim so open_held_keys never blocks Stage 4E!
            "registration_number": "7812",
            "registrant_name": "Inverted Corp LLC",
            "registration_date": date(2024, 6, 1),
            "termination_date": date(2021, 1, 1),
            "registration_status": "terminated",
            "source_record_id": "reg-7812",
        },
        {
            # P1-3: Terminated registrant with NULL termination_date and an older filing date ->
            # effective_valid_through clamps to max(reg_d, max_filing) so valid_from <= valid_through always holds!
            "registration_number": "7813",
            "registrant_name": "Terminated Clamp LLC",
            "registration_date": date(2024, 6, 1),
            "termination_date": None,
            "registration_status": "terminated",
            "source_record_id": "reg-7813",
        },
    ])
    fp_table = pa.Table.from_pylist([
        {
            # NULL native_principal_id + open no_termination_reported -> assumed_open + recheck_on_refresh
            "registration_number": "0042 ",
            "native_principal_id": None,
            "principal_name": " Ministry of Trade\x96Republic ",
            "country": " BELGIUM ",
            "registration_date": date(2021, 5, 1),
            "termination_date": None,
            "relationship_status": "no_termination_reported",
            "source_record_id": "fp-1",
        },
        {
            # Terminated status with NULL termination_date -> NEVER assumed open; valid_through=last_observed_on
            "registration_number": "0042",
            "native_principal_id": None,
            "principal_name": "Former Tourism Board",
            "country": "FRANCE",
            "registration_date": date(2020, 6, 1),
            "termination_date": None,
            "relationship_status": "terminated",
            "source_record_id": "fp-2",
        },
        {
            # Explicit stated termination_date
            "registration_number": "0042",
            "native_principal_id": "NP-99",
            "principal_name": "Closed Export Council",
            "country": "JAPAN",
            "registration_date": date(2020, 2, 1),
            "termination_date": date(2023, 8, 31),
            "relationship_status": "terminated",
            "source_record_id": "fp-3",
        },
        {
            # Inverted dates -> held in review_queue
            "registration_number": "0042",
            "native_principal_id": None,
            "principal_name": "Inverted Date Principal",
            "country": "CANADA",
            "registration_date": date(2024, 5, 1),
            "termination_date": date(2022, 1, 1),
            "relationship_status": "terminated",
            "source_record_id": "fp-4",
        },
        {
            # Belongs to solo individual registrant 7810 -> excluded from public edges
            "registration_number": "7810",
            "native_principal_id": None,
            "principal_name": "Solo Foreign Principal",
            "country": "ITALY",
            "registration_date": date(2026, 12, 7),
            "termination_date": None,
            "relationship_status": "no_termination_reported",
            "source_record_id": "fp-5",
        },
    ])
    sf_table = pa.Table.from_pylist([
        {
            # Unambiguous match to publishable lobbyist Jane Policy -> emits fara_agent_at, NO address PII!
            "registration_number": "0042",
            "registrant_name": "O'Connor Strategies LLC",
            "registration_date": date(2020, 1, 15),
            "short_form_first_name": "Jane",
            "short_form_last_name": "Policy",
            "short_form_date": date(2022, 4, 1),
            "termination_date": None,
            "short_form_status": "no_termination_reported",
            "address_1": "123 Secret Home St",
            "address_2": "Apt 4B",
            "city": " Washington",
            "state": "DC",
            "zip": "20006 ",
            "source_record_id": "sf-1",
        },
        {
            # Duplicate short-form row for Jane Policy on same valid_from with earlier stated end -> open wins!
            "registration_number": "0042",
            "registrant_name": "O'Connor Strategies LLC",
            "registration_date": date(2020, 1, 15),
            "short_form_first_name": "Jane",
            "short_form_last_name": "Policy",
            "short_form_date": date(2022, 4, 1),
            "termination_date": date(2023, 1, 1),
            "short_form_status": "terminated",
            "address_1": "123 Secret Home St",
            "address_2": None,
            "city": "Washington",
            "state": "DC",
            "zip": "20006",
            "source_record_id": "sf-1b",
        },
        {
            # P2-8: Inverted short-form dates for publishable Jane Policy -> held in review_queue!
            "registration_number": "0042",
            "registrant_name": "O'Connor Strategies LLC",
            "registration_date": date(2020, 1, 15),
            "short_form_first_name": "Jane",
            "short_form_last_name": "Policy",
            "short_form_date": date(2024, 5, 1),
            "termination_date": date(2022, 1, 1),
            "short_form_status": "terminated",
            "address_1": "123 Secret Home St",
            "address_2": None,
            "city": "Washington",
            "state": "DC",
            "zip": "20006",
            "source_record_id": "sf-1c",
        },
        {
            # P1-4: Collides with a judge of the same name -> MUST NOT match!
            "registration_number": "0042",
            "registrant_name": "O'Connor Strategies LLC",
            "registration_date": date(2020, 1, 15),
            "short_form_first_name": "Morgan",
            "short_form_last_name": "Judgeclash",
            "short_form_date": date(2022, 4, 1),
            "termination_date": None,
            "short_form_status": "no_termination_reported",
            "address_1": "500 Court Rd",
            "address_2": None,
            "city": "Washington",
            "state": "DC",
            "zip": "20006",
            "source_record_id": "sf-judge",
        },
        {
            # P1-4: Expired base identifier at as_of -> MUST NOT match!
            "registration_number": "0042",
            "registrant_name": "O'Connor Strategies LLC",
            "registration_date": date(2020, 1, 15),
            "short_form_first_name": "Expired",
            "short_form_last_name": "Agent",
            "short_form_date": date(2022, 4, 1),
            "termination_date": None,
            "short_form_status": "no_termination_reported",
            "address_1": "600 Old Rd",
            "address_2": None,
            "city": "Washington",
            "state": "DC",
            "zip": "20006",
            "source_record_id": "sf-expired",
        },
        {
            # Ambiguous name (two John Smiths in base) -> dropped
            "registration_number": "0042",
            "registrant_name": "O'Connor Strategies LLC",
            "registration_date": date(2020, 1, 15),
            "short_form_first_name": "John",
            "short_form_last_name": "Smith",
            "short_form_date": date(2022, 4, 1),
            "termination_date": None,
            "short_form_status": "no_termination_reported",
            "address_1": "999 Private Ave",
            "address_2": None,
            "city": "Arlington",
            "state": "VA",
            "zip": "22201",
            "source_record_id": "sf-2",
        },
        {
            # Internal-only person -> dropped
            "registration_number": "0042",
            "registrant_name": "O'Connor Strategies LLC",
            "registration_date": date(2020, 1, 15),
            "short_form_first_name": "Private",
            "short_form_last_name": "Citizen",
            "short_form_date": date(2022, 4, 1),
            "termination_date": None,
            "short_form_status": "no_termination_reported",
            "address_1": "888 Hidden Rd",
            "address_2": None,
            "city": "Bethesda",
            "state": "MD",
            "zip": "20814",
            "source_record_id": "sf-3",
        },
        {
            # Self-match proving registrant 7811 ("Alex Solo") is a solo natural person
            "registration_number": "7811",
            "registrant_name": "Alex Solo",
            "registration_date": date(2024, 3, 1),
            "short_form_first_name": "Alex",
            "short_form_last_name": "Solo",
            "short_form_date": date(2024, 3, 1),
            "termination_date": None,
            "short_form_status": "no_termination_reported",
            "address_1": "777 Solo Ln",
            "address_2": None,
            "city": "Alexandria",
            "state": "VA",
            "zip": "22314",
            "source_record_id": "sf-4",
        },
    ])
    filings_table = pa.Table.from_pylist([
        {
            "registration_number": "0042",
            "principal_name": "Former Tourism Board",
            "stamped_date": date(2022, 11, 30),
        },
        {
            # Filing predates registrant 7813's reg_date -> valid_through must clamp to max(reg_d, max_filing)!
            "registration_number": "7813",
            "principal_name": "Old Filing",
            "stamped_date": date(2023, 1, 15),
        },
    ])

    pins = {
        "fara_registrants": _write_pin(data_dir / "fara_registrants.parquet", reg_table, "fara_reg"),
        "fara_foreign_principals": _write_pin(data_dir / "fara_foreign_principals.parquet", fp_table, "fara_reg"),
        "fara_short_forms": _write_pin(data_dir / "fara_short_forms.parquet", sf_table, "fara_reg"),
        "fara_filings": _write_pin(data_dir / "fara_filings.parquet", filings_table, "fara_reg"),
    }
    base_tables = _write_base_people(tmp_path / "base")

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins=pins,
    )
    out = conn.extract(ctx)

    # Exact Arrow schema check across all 5 tables
    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    # Corporate registrants 0042 & 7813 minted; inverted registrant 7812 & solo individuals 7810/7811 held (NOT in entity_obs)!
    obs_rows = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert set(obs_rows) == {"0042", "7813"}
    assert obs_rows["0042"]["canonical_name"] == "O’Connor Strategies LLC"
    assert obs_rows["0042"]["mint_tier"] == "tier1_minted"
    # P1-3: terminated registrant 7813 with older filing clamped to valid_from <= valid_through
    id_by_reg = {r["anchor_identifier"]: r for r in out.id_claim.to_pylist()}
    assert set(id_by_reg) == {"0042", "7813"}
    assert id_by_reg["7813"]["valid_from"] == date(2024, 6, 1)
    assert id_by_reg["7813"]["valid_through"] == date(2024, 6, 1)

    # Solo individual registrants 7810 & 7811 + inverted registrant/principal/short-form dates held in review_queue
    q_rows = out.judgement_or_queue.to_pylist()
    solo_holds = [r for r in q_rows if r["ruling"] == FARA_RULING_SOLO_INDIVIDUAL]
    assert {r["left_source_identifier"] for r in solo_holds} == {"7810", "7811"}
    inv_holds = [r for r in q_rows if r["ruling"] == FARA_RULING_INVERTED_DATES]
    assert len(inv_holds) == 3  # registrant 7812 + principal fp-4 + short-form sf-1c

    # Round-2 P1-1: ZERO overlap between new entity_obs/label_claim anchors and disposition='held' open_held_keys!
    held_keys = set()
    for q in q_rows:
        if q["record_kind"] == "review_queue" and q["disposition"] == "held":
            held_keys.add((q["entity_kind"], q["left_source_system"], q["left_source_identifier"]))
            if q["right_source_system"] and q["right_source_identifier"]:
                held_keys.add((q["entity_kind"], q["right_source_system"], q["right_source_identifier"]))
    assert ("organization", "fara_reg", "0042") not in held_keys
    assert ("organization", "fara_reg", "7812") in held_keys
    for obs in obs_rows.values():
        assert (obs["entity_kind"], obs["anchor_system"], obs["anchor_identifier"]) not in held_keys
    for lbl in out.label_claim.to_pylist():
        assert (lbl["entity_kind"], lbl["anchor_system"], lbl["anchor_identifier"]) not in held_keys

    # Verify principal edges & blank termination_date guards
    rels = out.rel_claim.to_pylist()
    fp_rels = {r["object_mention_text"]: r for r in rels if r["relationship_type"] == "fara_represents_principal"}
    assert set(fp_rels) == {"Ministry of Trade–Republic", "Former Tourism Board", "Closed Export Council"}

    # Open principal with NULL native_principal_id + NULL termination_date
    open_fp = fp_rels["Ministry of Trade–Republic"]
    assert open_fp["validity_basis"] == "observed_span"
    assert open_fp["valid_through"] is None
    assert open_fp["role_detail"] == "BELGIUM"
    open_loc = json.loads(open_fp["evidence_locator"].split("#", 1)[1])
    assert open_loc["principal_key_mode"] == "composite_reg_norm_name"
    assert open_loc["composite_key"] == "0042|ministry of trade republic"
    assert open_loc["open_status_basis"] == FARA_OPEN_STATUS_BASIS
    assert open_loc["recheck_on_refresh"] is True

    # Terminated status with NULL termination_date -> NEVER assumed open, bounded to last filing stamped_date!
    term_null_fp = fp_rels["Former Tourism Board"]
    assert term_null_fp["validity_basis"] == "observed_span"
    assert term_null_fp["valid_through"] == date(2022, 11, 30)
    term_loc = json.loads(term_null_fp["evidence_locator"].split("#", 1)[1])
    assert "open_status_basis" not in term_loc

    # Explicit termination_date -> validity_basis='stated'
    closed_fp = fp_rels["Closed Export Council"]
    assert closed_fp["validity_basis"] == "stated"
    assert closed_fp["valid_through"] == date(2023, 8, 31)
    closed_loc = json.loads(closed_fp["evidence_locator"].split("#", 1)[1])
    assert closed_loc["principal_key_mode"] == "native_principal_id"
    assert closed_loc["native_principal_id"] == "NP-99"

    # Short-form agent cross-link: ONLY unambiguous publishable Jane Policy emitted, assertion_basis='derived', ZERO address PII!
    sf_rels = [r for r in rels if r["relationship_type"] == "fara_agent_at"]
    assert len(sf_rels) == 1
    assert sf_rels[0]["subject_system"] == "lda_lobbyist"
    assert sf_rels[0]["subject_identifier"] == "15922"
    assert sf_rels[0]["object_identifier"] == "0042"
    assert sf_rels[0]["assertion_basis"] == "derived"
    assert sf_rels[0]["observation_count"] == 2
    assert sf_rels[0]["validity_basis"] == "observed_span"
    assert sf_rels[0]["valid_through"] is None
    sf_loc = json.loads(sf_rels[0]["evidence_locator"].split("#", 1)[1])
    assert sf_loc["open_status_basis"] == FARA_OPEN_STATUS_BASIS
    assert sf_loc["recheck_on_refresh"] is True

    # Ensure zero short-form residential address PII leaked anywhere in any table
    serialized = json.dumps([list(obs_rows.values()), out.id_claim.to_pylist(), rels, out.label_claim.to_pylist(), q_rows], default=str)
    for forbidden in ("123 Secret Home St", "Apt 4B", "999 Private Ave", "888 Hidden Rd", "777 Solo Ln"):
        assert forbidden not in serialized


def test_fara_refuses_tampered_input_pin(tmp_path: Path) -> None:
    p1 = tmp_path / "fara_registrants.parquet"
    p2 = tmp_path / "fara_foreign_principals.parquet"
    pin1 = _write_pin(p1, pa.Table.from_pylist([{"registration_number": "1", "registrant_name": "Acme LLC", "registration_date": date(2020, 1, 1), "termination_date": None, "registration_status": "no_termination_reported", "source_record_id": "1"}]), "fara_reg")
    pin2 = _write_pin(p2, pa.Table.from_pylist([{"registration_number": "1", "native_principal_id": None, "principal_name": "Foreign Org", "country": "UK", "registration_date": date(2020, 1, 1), "termination_date": None, "relationship_status": "no_termination_reported", "source_record_id": "1"}]), "fara_reg")
    bad_pin1 = ConnectorInputPin(
        system=pin1.system,
        provenance=pin1.provenance,
        path=pin1.path,
        sha256="0" * 64,
        observed_at=pin1.observed_at,
        scope=pin1.scope,
    )
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"fara_registrants": bad_pin1, "fara_foreign_principals": pin2},
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        FaraConnector().extract(ctx)


def test_fara_skips_quote_shifted_non_numeric_registration_numbers(tmp_path: Path) -> None:
    """Wave 2-VR catch: raw ForeignPrincipals.csv has 14 quote-shifted rows with country names in registration_number."""
    reg_pin = _write_pin(
        tmp_path / "fara_registrants.parquet",
        pa.Table.from_pylist([
            {
                "registration_number": "0042",
                "registrant_name": "Valid Strategies LLC",
                "registration_date": date(2020, 1, 1),
                "termination_date": None,
                "registration_status": "no_termination_reported",
                "source_record_id": "reg-1",
            },
            {
                "registration_number": "SAUDI ARABIA",
                "registrant_name": "Quote Shifted Org LLC",
                "registration_date": date(2020, 1, 1),
                "termination_date": None,
                "registration_status": "no_termination_reported",
                "source_record_id": "reg-shifted",
            },
            {
                "registration_number": "MEXICO",
                "registrant_name": "Another Shifted Org LLC",
                "registration_date": date(2020, 1, 1),
                "termination_date": None,
                "registration_status": "no_termination_reported",
                "source_record_id": "reg-shifted-2",
            },
        ]),
        "fara_reg",
    )
    fp_pin = _write_pin(
        tmp_path / "fara_foreign_principals.parquet",
        pa.Table.from_pylist([
            {
                "registration_number": "0042",
                "native_principal_id": None,
                "principal_name": "Valid Foreign Ministry",
                "country": "FRANCE",
                "registration_date": date(2021, 1, 1),
                "termination_date": None,
                "relationship_status": "no_termination_reported",
                "source_record_id": "fp-valid",
            },
            {
                "registration_number": "SAUDI ARABIA",
                "native_principal_id": None,
                "principal_name": "Shifted Principal One",
                "country": "01/01/2021",
                "registration_date": date(2021, 1, 1),
                "termination_date": None,
                "relationship_status": "no_termination_reported",
                "source_record_id": "fp-shifted-1",
            },
            {
                "registration_number": "MEXICO",
                "native_principal_id": None,
                "principal_name": "Shifted Principal Two",
                "country": "01/01/2021",
                "registration_date": date(2021, 1, 1),
                "termination_date": None,
                "relationship_status": "no_termination_reported",
                "source_record_id": "fp-shifted-2",
            },
        ]),
        "fara_reg",
    )
    out = FaraConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={"fara_registrants": reg_pin, "fara_foreign_principals": fp_pin},
        )
    )
    assert [r["anchor_identifier"] for r in out.entity_obs.to_pylist()] == ["0042"]
    assert [r["subject_identifier"] for r in out.rel_claim.to_pylist()] == ["0042"]
    assert [r["object_mention_text"] for r in out.rel_claim.to_pylist()] == ["Valid Foreign Ministry"]
