"""Unit & engine validation tests for Wave 3D OpenStates connector (connectors/openstates.py)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
)
from spicyentities.connectors.openstates import OpenStatesConnector
from tests.test_connector_cisa_gov import (
    _assert_no_open_held_collision,
    _patch_stream_3d_registries,
)

AS_OF = date(2026, 12, 23)


def _write_pin(path: Path, table: pa.Table, system: str) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T12:00:00Z",
        scope=f"test:{system}",
    )


def _write_base_people(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    people_p = base_dir / "people.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "person:1111111111111111",
                    "canonical_name": "Maria Alvarez",
                    "normalized_name": "maria alvarez",
                    "birth_year": 1974,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "person_id": "person:2222222222222222",
                    "canonical_name": "Judge Namesake",
                    "normalized_name": "judge namesake",
                    "birth_year": 1965,
                    "primary_role": "judge",
                    "status": "active",
                    "audience": "publishable",
                },
                # Finding 3 reproducer: legislator primary_role co-holding a secondary FJC judicial ID!
                {
                    "person_id": "person:3333333333333333",
                    "canonical_name": "Pat Formerjudge",
                    "normalized_name": "pat formerjudge",
                    "birth_year": 1960,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "person_id": "person:4444444444444444",
                    "canonical_name": "Sam Duplicate",
                    "normalized_name": "sam duplicate",
                    "birth_year": 1972,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        people_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "person",
                    "source_system": "bioguide",
                    "source_identifier": "A000371",
                    "person_id": "person:1111111111111111",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "wikidata",
                    "source_identifier": "Q999999",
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
                    "source_identifier": "F000111",
                    "person_id": "person:3333333333333333",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "fjc",
                    "source_identifier": "9876543",
                    "person_id": "person:3333333333333333",
                    "org_id": None,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "bioguide",
                    "source_identifier": "D000222",
                    "person_id": "person:4444444444444444",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ]
        ),
        ids_p,
    )
    return {"linked/people": people_p, "linked/entity-identifiers": ids_p}


def test_openstates_connector_relationships_crosslinks_cycles_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_3d_registries(monkeypatch)
    conn = OpenStatesConnector()
    assert isinstance(conn, ConnectorSpec)

    pid_cross = "ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1"
    pid_new = "ocd-person/a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    pid_multi_judge = "ocd-person/33333333-3333-4333-8333-333333333333"
    pid_dup1 = "ocd-person/44444444-4444-4444-8444-444444444441"
    pid_dup2 = "ocd-person/44444444-4444-4444-8444-444444444442"
    pid_exec = "ocd-person/55555555-5555-4555-8555-555555555555"
    oid_leg = "ocd-organization/f47ac10b-58cc-4372-a567-0e02b2c3d479"
    oid_house = "ocd-organization/11112222-3333-4444-8555-666677778888"
    oid_comm = "ocd-organization/01234567-89ab-4cde-8f01-23456789abcd"
    oid_cyc_a = "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    oid_cyc_b = "ocd-organization/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"

    data_dir = tmp_path / "openstates[50]?tx"
    people_pin = _write_pin(
        data_dir / "openstates_people.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_person_id": pid_cross,
                    "name": "Maria Alvarez",
                    "given_name": "Maria",
                    "family_name": "Alvarez",
                    "birth_year": 1974,
                    "primary_party": "Democratic",
                    "other_names_json": json.dumps(["M. Alvarez"]),
                    "external_ids_json": json.dumps(
                        {"bioguide": ["A000371"], "votesmart": ["189421"]}
                    ),
                    "state_code": "TX",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
                {
                    "ocd_person_id": pid_new,
                    "name": "Jordan Statehouse",
                    "given_name": "Jordan",
                    "family_name": "Statehouse",
                    "birth_year": 1981,
                    "primary_party": "Republican",
                    "other_names_json": json.dumps(["J. Statehouse"]),
                    "external_ids_json": json.dumps(
                        {"wikidata": ["Q999999"]}
                    ),  # points to judge -> must NOT cross-link!
                    "state_code": "TX",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
                # Finding 3: legislator co-holding secondary fjc ID must NOT cross-link (Daniel Anderl multi-ID guard)!
                {
                    "ocd_person_id": pid_multi_judge,
                    "name": "Pat Formerjudge",
                    "given_name": "Pat",
                    "family_name": "Formerjudge",
                    "birth_year": 1960,
                    "primary_party": "Democratic",
                    "other_names_json": "[]",
                    "external_ids_json": json.dumps({"bioguide": ["F000111"]}),
                    "state_code": "TX",
                    "record_status": "retired",
                    "role_bucket": "retired",
                    "source_locator_json": "{}",
                },
                # Finding 7: two distinct ocd_person rows claiming the same bioguide D000222 in one snapshot -> both held!
                {
                    "ocd_person_id": pid_dup1,
                    "name": "Sam Duplicate",
                    "given_name": "Sam",
                    "family_name": "Duplicate",
                    "birth_year": 1972,
                    "primary_party": "Democratic",
                    "other_names_json": "[]",
                    "external_ids_json": json.dumps({"bioguide": ["D000222"]}),
                    "state_code": "TX",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
                {
                    "ocd_person_id": pid_dup2,
                    "name": "Sam Duplicate",
                    "given_name": "Sam",
                    "family_name": "Duplicate",
                    "birth_year": 1972,
                    "primary_party": "Democratic",
                    "other_names_json": "[]",
                    "external_ids_json": json.dumps({"bioguide": ["D000222"]}),
                    "state_code": "TX",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
                # P2-2: executive/ bucket maps cleanly to executive_official (not state_legislator)!
                {
                    "ocd_person_id": pid_exec,
                    "name": "Taylor Governor",
                    "given_name": "Taylor",
                    "family_name": "Governor",
                    "birth_year": 1968,
                    "primary_party": "Republican",
                    "other_names_json": "[]",
                    "external_ids_json": "{}",
                    "state_code": "TX",
                    "record_status": "active",
                    "role_bucket": "executive",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "ocd_person",
    )
    orgs_pin = _write_pin(
        data_dir / "openstates_organizations.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_organization_id": oid_leg,
                    "name": "Texas Legislature",
                    "classification": "legislature",
                    "chamber": None,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": None,
                    "source_locator_json": "{}",
                },
                {
                    "ocd_organization_id": oid_house,
                    "name": "Texas House of Representatives",
                    "classification": "lower",
                    "chamber": "lower",
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": oid_leg,
                    "source_locator_json": "{}",
                },
                {
                    "ocd_organization_id": oid_comm,
                    "name": "House Judiciary Committee",
                    "classification": "committee",
                    "chamber": "lower",
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": oid_house,
                    "source_locator_json": "{}",
                },
                # Intentional 2-cycle must be suppressed from state_chamber_of and parent_anchor!
                {
                    "ocd_organization_id": oid_cyc_a,
                    "name": "Cycle Chamber A",
                    "classification": "committee",
                    "chamber": None,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": oid_cyc_b,
                    "source_locator_json": "{}",
                },
                {
                    "ocd_organization_id": oid_cyc_b,
                    "name": "Cycle Chamber B",
                    "classification": "committee",
                    "chamber": None,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "parent_organization_id": oid_cyc_a,
                    "source_locator_json": "{}",
                },
            ]
        ),
        "ocd_organization",
    )
    roles_pin = _write_pin(
        data_dir / "openstates_roles.parquet",
        pa.Table.from_pylist(
            [
                {
                    "role_record_id": "r1",
                    "ocd_person_id": pid_cross,
                    "role_kind": "legislator_role",
                    "role_type": "lower",
                    "ocd_organization_id": oid_house,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "district": "45",
                    "party": "Democratic",
                    "role_title": "lower",
                    "start_date": "2021-01-12",
                    "end_date": "2025-01-14",
                    "source_locator_json": "{}",
                },
                {
                    "role_record_id": "r2",
                    "ocd_person_id": pid_new,
                    "role_kind": "committee_member",
                    "role_type": "committee",
                    "ocd_organization_id": oid_comm,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "district": None,
                    "party": None,
                    "role_title": "chair",
                    "start_date": "2023-01-10",
                    "end_date": None,
                    "source_locator_json": "{}",
                },
                # Finding 4 reproducers: retired (None, 2018-12-31) AND incoming (2027-01-03, None)!
                {
                    "role_record_id": "r3-retired-no-start",
                    "ocd_person_id": pid_multi_judge,
                    "role_kind": "legislator_role",
                    "role_type": "lower",
                    "ocd_organization_id": oid_house,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "district": "7",
                    "party": "Democratic",
                    "role_title": "lower",
                    "start_date": None,
                    "end_date": "2018-12-31",
                    "source_locator_json": "{}",
                },
                {
                    "role_record_id": "r4-incoming-future-start",
                    "ocd_person_id": pid_new,
                    "role_kind": "legislator_role",
                    "role_type": "lower",
                    "ocd_organization_id": oid_house,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:tx/government",
                    "state_code": "TX",
                    "district": "19",
                    "party": "Republican",
                    "role_title": "lower",
                    "start_date": "2027-01-03",
                    "end_date": None,
                    "source_locator_json": "{}",
                },
            ]
        ),
        "ocd_person",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_people(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "openstates_people": people_pin,
                "openstates_organizations": orgs_pin,
                "openstates_roles": roles_pin,
            },
        )
    )

    # Maria Alvarez corroborated onto existing base bioguide A000371 via id_claim + positive judgement (no duplicate person obs!).
    # Multi-ID judge F000111, colliding duplicate claimants D000222, judicial Q999999, and executive official mint on ocd_person!
    person_obs = {
        r["anchor_identifier"]: r
        for r in out.entity_obs.to_pylist()
        if r["entity_kind"] == "person"
    }
    assert set(person_obs) == {pid_new, pid_multi_judge, pid_dup1, pid_dup2, pid_exec}
    assert person_obs[pid_new]["role_or_kind"] == "state_legislator"
    assert person_obs[pid_exec]["role_or_kind"] == "executive_official"

    id_claims = out.id_claim.to_pylist()
    assert len(id_claims) == 1
    assert id_claims[0]["anchor_system"] == "bioguide"
    assert id_claims[0]["anchor_identifier"] == "A000371"
    assert id_claims[0]["source_system"] == "ocd_person"
    assert id_claims[0]["source_identifier"] == pid_cross

    # Verify positive judgement ONLY for Maria Alvarez; review_queue holds votesmart, Q999999, F000111, and both D000222 claimants!
    judgements = [
        r for r in out.judgement_or_queue.to_pylist() if r["record_kind"] == "judgement"
    ]
    queues = [
        r
        for r in out.judgement_or_queue.to_pylist()
        if r["record_kind"] == "review_queue"
    ]
    assert len(judgements) == 1
    assert judgements[0]["right_source_system"] == "bioguide"
    assert len(queues) == 5

    # Verify all 3 relationship types, distinct asserters, Tarjan SCC cycle elimination, and Finding 4 monotonic dates!
    rels = out.rel_claim.to_pylist()
    rel_types = {r["relationship_type"] for r in rels}
    assert rel_types == {"state_legislator_in", "state_chamber_of", "committee_member"}
    cm_rel = next(r for r in rels if r["relationship_type"] == "committee_member")
    assert cm_rel["asserted_by"] == "openstates:committees"
    chamber_edges = {
        (r["subject_identifier"], r["object_identifier"])
        for r in rels
        if r["relationship_type"] == "state_chamber_of"
    }
    assert chamber_edges == {(oid_house, oid_leg), (oid_comm, oid_house)}
    assert all(
        r["asserted_by"] == "openstates:organizations"
        for r in rels
        if r["relationship_type"] == "state_chamber_of"
    )

    retired_rel = next(r for r in rels if r["subject_identifier"] == pid_multi_judge)
    assert retired_rel["valid_from"] == date(2018, 12, 31)
    assert retired_rel["valid_through"] == date(2018, 12, 31)
    assert retired_rel["first_observed_on"] == date(2018, 12, 31)
    assert retired_rel["last_observed_on"] == date(2018, 12, 31)

    incoming_rel = next(
        r
        for r in rels
        if r["subject_identifier"] == pid_new
        and r["relationship_type"] == "state_legislator_in"
    )
    assert incoming_rel["valid_from"] == date(2027, 1, 3)
    assert incoming_rel["first_observed_on"] == date(2027, 1, 3)
    assert incoming_rel["last_observed_on"] == date(2027, 1, 3)

    # Verify label_claim aliases!
    assert {r["label"] for r in out.label_claim.to_pylist()} == {
        "M. Alvarez",
        "J. Statehouse",
    }

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_openstates_connector_refuses_personal_pii_columns(tmp_path: Path) -> None:
    p_pin = _write_pin(
        tmp_path / "p.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_person_id": "ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1",
                    "name": "A",
                    "email": "x@y.z",
                }
            ]
        ),
        "ocd_person",
    )
    o_pin = _write_pin(
        tmp_path / "o.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_organization_id": "ocd-organization/11112222-3333-4444-8555-666677778888",
                    "name": "House",
                }
            ]
        ),
        "ocd_organization",
    )
    r_pin = _write_pin(
        tmp_path / "r.parquet",
        pa.Table.from_pylist([{"role_record_id": "1"}]),
        "ocd_person",
    )
    with pytest.raises(ValueError, match="personal PII"):
        OpenStatesConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path,
                input_pins={
                    "openstates_people": p_pin,
                    "openstates_organizations": o_pin,
                    "openstates_roles": r_pin,
                },
            )
        )


def test_openstates_merges_exact_name_birth_year_legislator_and_blocks_conflicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bug 4: Merge exact (normalized_name, birth_year) state_legislator onto unique state-compatible
    Congress legislator, while refusing cross-state conflicts, missing birth_year, and ambiguous pairs."""
    _patch_stream_3d_registries(monkeypatch)
    base_dir = tmp_path / "base_split"
    base_dir.mkdir()
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "person_id": "person:aa00000000000001",
                    "canonical_name": "Dana Rivera",
                    "normalized_name": "dana rivera",
                    "birth_year": 1978,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "person_id": "person:aa00000000000002",
                    "canonical_name": "Chris Morales",
                    "normalized_name": "chris morales",
                    "birth_year": 1970,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "person_id": "person:aa00000000000003",
                    "canonical_name": "Alex Chen",
                    "normalized_name": "alex chen",
                    "birth_year": None,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        base_dir / "people.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "person",
                    "source_system": "bioguide",
                    "source_identifier": "R000901",
                    "person_id": "person:aa00000000000001",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "fec_candidate",
                    "source_identifier": "H8CA12345",
                    "person_id": "person:aa00000000000001",
                    "org_id": None,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "bioguide",
                    "source_identifier": "M000902",
                    "person_id": "person:aa00000000000002",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "fec_candidate",
                    "source_identifier": "H8NY54321",
                    "person_id": "person:aa00000000000002",
                    "org_id": None,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "person",
                    "source_system": "bioguide",
                    "source_identifier": "C000903",
                    "person_id": "person:aa00000000000003",
                    "org_id": None,
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ]
        ),
        base_dir / "entity-identifiers.parquet",
    )
    pid_match = "ocd-person/10000000-0000-4000-8000-000000000001"
    pid_diff_state = "ocd-person/10000000-0000-4000-8000-000000000002"
    pid_no_byear = "ocd-person/10000000-0000-4000-8000-000000000003"
    pid_base_no_byear = "ocd-person/10000000-0000-4000-8000-000000000004"

    p_pin = _write_pin(
        tmp_path / "os_p.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_person_id": pid_match,
                    "name": "Dana Rivera",
                    "given_name": "Dana",
                    "family_name": "Rivera",
                    "birth_year": 1978,
                    "primary_party": "Democratic",
                    "other_names_json": "[]",
                    "external_ids_json": "{}",
                    "state_code": "CA",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
                # Same name & birth_year, DIFFERENT state (TX vs NY) -> must NOT merge!
                {
                    "ocd_person_id": pid_diff_state,
                    "name": "Chris Morales",
                    "given_name": "Chris",
                    "family_name": "Morales",
                    "birth_year": 1970,
                    "primary_party": "Republican",
                    "other_names_json": "[]",
                    "external_ids_json": "{}",
                    "state_code": "TX",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
                # Missing birth_year on OpenStates side -> must NOT merge!
                {
                    "ocd_person_id": pid_no_byear,
                    "name": "Dana Rivera",
                    "given_name": "Dana",
                    "family_name": "Rivera",
                    "birth_year": None,
                    "primary_party": "Democratic",
                    "other_names_json": "[]",
                    "external_ids_json": "{}",
                    "state_code": "CA",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
                # Missing birth_year on base legislator side -> must NOT merge!
                {
                    "ocd_person_id": pid_base_no_byear,
                    "name": "Alex Chen",
                    "given_name": "Alex",
                    "family_name": "Chen",
                    "birth_year": 1982,
                    "primary_party": "Democratic",
                    "other_names_json": "[]",
                    "external_ids_json": "{}",
                    "state_code": "CA",
                    "record_status": "active",
                    "role_bucket": "legislature",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "ocd_person",
    )
    o_pin = _write_pin(
        tmp_path / "os_o.parquet",
        pa.Table.from_pylist(
            [
                {
                    "ocd_organization_id": "ocd-organization/f47ac10b-58cc-4372-a567-0e02b2c3d479",
                    "name": "CA Leg",
                    "classification": "legislature",
                    "chamber": None,
                    "jurisdiction": "ocd-jurisdiction/country:us/state:ca/government",
                    "state_code": "CA",
                    "parent_organization_id": None,
                    "source_locator_json": "{}",
                }
            ]
        ),
        "ocd_organization",
    )
    r_pin = _write_pin(
        tmp_path / "os_r.parquet",
        pa.schema(
            [
                ("role_record_id", pa.string()),
                ("ocd_person_id", pa.string()),
                ("role_kind", pa.string()),
                ("role_type", pa.string()),
                ("ocd_organization_id", pa.string()),
                ("jurisdiction", pa.string()),
                ("state_code", pa.string()),
                ("district", pa.string()),
                ("party", pa.string()),
                ("role_title", pa.string()),
                ("start_date", pa.string()),
                ("end_date", pa.string()),
                ("source_locator_json", pa.string()),
            ]
        ).empty_table(),
        "ocd_person",
    )
    out = OpenStatesConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/people": base_dir / "people.parquet",
                "linked/entity-identifiers": base_dir / "entity-identifiers.parquet",
            },
            scratch_dir=tmp_path / "scratch_split",
            input_pins={
                "openstates_people": p_pin,
                "openstates_organizations": o_pin,
                "openstates_roles": r_pin,
            },
        )
    )
    minted = {r["anchor_identifier"] for r in out.entity_obs.to_pylist() if r["entity_kind"] == "person"}
    assert minted == {pid_diff_state, pid_no_byear, pid_base_no_byear}
    claims = out.id_claim.to_pylist()
    assert len(claims) == 1
    assert claims[0]["anchor_system"] == "bioguide"
    assert claims[0]["anchor_identifier"] == "R000901"
    assert claims[0]["source_identifier"] == pid_match
    judgements = [r for r in out.judgement_or_queue.to_pylist() if r["record_kind"] == "judgement"]
    assert len(judgements) == 1
    assert "normalized_name,birth_year" in judgements[0]["rationale_or_detail"]


def test_openstates_p0_redirects_state_corroboration_and_explicit_priority(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-1 & P0-2 counterexamples:
    - redirected fjc ID blocks fallback merge (Daniel Anderl);
    - unknown base state (no fec_candidate) NEVER wildcards against TX;
    - contradictory unmatched bioguide=Z999999 blocks fallback merge;
    - weak fallback row B never cancels verified explicit bioguide=T000222 row A;
    - non-'legislature' role_bucket never invokes fallback merge.
    """
    _patch_stream_3d_registries(monkeypatch)
    base_dir = tmp_path / "base_p0"
    base_dir.mkdir()
    pq.write_table(
        pa.Table.from_pylist(
            [
                # P0-1: redirected FJC judge merged into legislator person_id
                {
                    "person_id": "person:bb00000000000001",
                    "canonical_name": "Jordan Redirectjudge",
                    "normalized_name": "jordan redirectjudge",
                    "birth_year": 1975,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                # P0-2a: unknown state (no fec_candidate)
                {
                    "person_id": "person:bb00000000000002",
                    "canonical_name": "Robin Nostate",
                    "normalized_name": "robin nostate",
                    "birth_year": 1976,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                # P0-2b: valid CA legislator, tested with contradictory bioguide=Z999999
                {
                    "person_id": "person:bb00000000000003",
                    "canonical_name": "Casey Contra",
                    "normalized_name": "casey contra",
                    "birth_year": 1977,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                # P0-2c: verified explicit bioguide=T000222 + weak fallback claimant
                {
                    "person_id": "person:bb00000000000004",
                    "canonical_name": "Taylor Verified",
                    "normalized_name": "taylor verified",
                    "birth_year": 1979,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                # P0-2d: valid CA legislator, tested with role_bucket='other'
                {
                    "person_id": "person:bb00000000000005",
                    "canonical_name": "Morgan Otherbucket",
                    "normalized_name": "morgan otherbucket",
                    "birth_year": 1980,
                    "primary_role": "legislator",
                    "status": "active",
                    "audience": "publishable",
                },
                # Superseded judge person holding fjc ID (redirected -> bb00000000000001)
                {
                    "person_id": "person:bb00000000000099",
                    "canonical_name": "Jordan Redirectjudge",
                    "normalized_name": "jordan redirectjudge",
                    "birth_year": 1975,
                    "primary_role": "judge",
                    "status": "merged",
                    "audience": "publishable",
                },
            ]
        ),
        base_dir / "people.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "J000101", "person_id": "person:bb00000000000001", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "H8CA11101", "person_id": "person:bb00000000000001", "org_id": None, "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "fjc", "source_identifier": "5551234", "person_id": "person:bb00000000000099", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "N000102", "person_id": "person:bb00000000000002", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "C000103", "person_id": "person:bb00000000000003", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "H8CA11103", "person_id": "person:bb00000000000003", "org_id": None, "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "T000222", "person_id": "person:bb00000000000004", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "H8CA11104", "person_id": "person:bb00000000000004", "org_id": None, "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "O000105", "person_id": "person:bb00000000000005", "org_id": None, "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "H8CA11105", "person_id": "person:bb00000000000005", "org_id": None, "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ]
        ),
        base_dir / "entity-identifiers.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "superseded_id": "person:bb00000000000099",
                    "current_id": "person:bb00000000000001",
                    "entity_kind": "person",
                    "reason": "merged",
                    "since": date(2025, 1, 1),
                }
            ]
        ),
        base_dir / "entity-redirects.parquet",
    )

    p_redir = "ocd-person/20000000-0000-4000-8000-000000000001"
    p_nostate = "ocd-person/20000000-0000-4000-8000-000000000002"
    p_contra = "ocd-person/20000000-0000-4000-8000-000000000003"
    p_exp = "ocd-person/20000000-0000-4000-8000-000000000004"
    p_weak = "ocd-person/20000000-0000-4000-8000-000000000005"
    p_other = "ocd-person/20000000-0000-4000-8000-000000000006"

    p_pin = _write_pin(
        tmp_path / "os_p_p0.parquet",
        pa.Table.from_pylist(
            [
                {"ocd_person_id": p_redir, "name": "Jordan Redirectjudge", "given_name": "Jordan", "family_name": "Redirectjudge", "birth_year": 1975, "primary_party": "D", "other_names_json": "[]", "external_ids_json": "{}", "state_code": "CA", "record_status": "active", "role_bucket": "legislature", "source_locator_json": "{}"},
                {"ocd_person_id": p_nostate, "name": "Robin Nostate", "given_name": "Robin", "family_name": "Nostate", "birth_year": 1976, "primary_party": "D", "other_names_json": "[]", "external_ids_json": "{}", "state_code": "TX", "record_status": "active", "role_bucket": "legislature", "source_locator_json": "{}"},
                {"ocd_person_id": p_contra, "name": "Casey Contra", "given_name": "Casey", "family_name": "Contra", "birth_year": 1977, "primary_party": "D", "other_names_json": "[]", "external_ids_json": json.dumps({"bioguide": ["Z999999"]}), "state_code": "CA", "record_status": "active", "role_bucket": "legislature", "source_locator_json": "{}"},
                {"ocd_person_id": p_exp, "name": "Taylor Verified", "given_name": "Taylor", "family_name": "Verified", "birth_year": 1979, "primary_party": "D", "other_names_json": "[]", "external_ids_json": json.dumps({"bioguide": ["T000222"]}), "state_code": "CA", "record_status": "active", "role_bucket": "legislature", "source_locator_json": "{}"},
                {"ocd_person_id": p_weak, "name": "Taylor Verified", "given_name": "Taylor", "family_name": "Verified", "birth_year": 1979, "primary_party": "D", "other_names_json": "[]", "external_ids_json": "{}", "state_code": "CA", "record_status": "active", "role_bucket": "legislature", "source_locator_json": "{}"},
                {"ocd_person_id": p_other, "name": "Morgan Otherbucket", "given_name": "Morgan", "family_name": "Otherbucket", "birth_year": 1980, "primary_party": "D", "other_names_json": "[]", "external_ids_json": "{}", "state_code": "CA", "record_status": "active", "role_bucket": "other", "source_locator_json": "{}"},
            ]
        ),
        "ocd_person",
    )
    o_pin = _write_pin(
        tmp_path / "os_o_p0.parquet",
        pa.Table.from_pylist([{"ocd_organization_id": "ocd-organization/f47ac10b-58cc-4372-a567-0e02b2c3d479", "name": "CA Leg", "classification": "legislature", "chamber": None, "jurisdiction": "ocd-jurisdiction/country:us/state:ca/government", "state_code": "CA", "parent_organization_id": None, "source_locator_json": "{}"}]),
        "ocd_organization",
    )
    r_pin = _write_pin(
        tmp_path / "os_r_p0.parquet",
        pa.schema([("role_record_id", pa.string()), ("ocd_person_id", pa.string()), ("role_kind", pa.string()), ("role_type", pa.string()), ("ocd_organization_id", pa.string()), ("jurisdiction", pa.string()), ("state_code", pa.string()), ("district", pa.string()), ("party", pa.string()), ("role_title", pa.string()), ("start_date", pa.string()), ("end_date", pa.string()), ("source_locator_json", pa.string())]).empty_table(),
        "ocd_person",
    )
    out = OpenStatesConnector().extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/people": base_dir / "people.parquet",
                "linked/entity-identifiers": base_dir / "entity-identifiers.parquet",
                "linked/entity-redirects": base_dir / "entity-redirects.parquet",
            },
            scratch_dir=tmp_path / "scratch_p0",
            input_pins={"openstates_people": p_pin, "openstates_organizations": o_pin, "openstates_roles": r_pin},
        )
    )
    minted = {r["anchor_identifier"] for r in out.entity_obs.to_pylist() if r["entity_kind"] == "person"}
    assert minted == {p_redir, p_nostate, p_contra, p_weak, p_other}
    claims = out.id_claim.to_pylist()
    assert len(claims) == 1
    assert claims[0]["source_identifier"] == p_exp
    assert claims[0]["anchor_identifier"] == "T000222"
