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
        pa.Table.from_pylist([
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
        ]),
        people_p,
    )
    pq.write_table(
        pa.Table.from_pylist([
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
        ]),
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
    oid_leg = "ocd-organization/f47ac10b-58cc-4372-a567-0e02b2c3d479"
    oid_house = "ocd-organization/11112222-3333-4444-8555-666677778888"
    oid_comm = "ocd-organization/01234567-89ab-4cde-8f01-23456789abcd"
    oid_cyc_a = "ocd-organization/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    oid_cyc_b = "ocd-organization/bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"

    data_dir = tmp_path / "openstates[50]?tx"
    people_pin = _write_pin(
        data_dir / "openstates_people.parquet",
        pa.Table.from_pylist([
            {
                "ocd_person_id": pid_cross,
                "name": "Maria Alvarez",
                "given_name": "Maria",
                "family_name": "Alvarez",
                "birth_year": 1974,
                "primary_party": "Democratic",
                "other_names_json": json.dumps(["M. Alvarez"]),
                "external_ids_json": json.dumps({"bioguide": ["A000371"], "votesmart": ["189421"]}),
                "state_code": "TX",
                "record_status": "active",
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
                "external_ids_json": json.dumps({"wikidata": ["Q999999"]}),  # points to judge -> must NOT cross-link!
                "state_code": "TX",
                "record_status": "active",
                "source_locator_json": "{}",
            },
        ]),
        "ocd_person",
    )
    orgs_pin = _write_pin(
        data_dir / "openstates_organizations.parquet",
        pa.Table.from_pylist([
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
        ]),
        "ocd_organization",
    )
    roles_pin = _write_pin(
        data_dir / "openstates_roles.parquet",
        pa.Table.from_pylist([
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
        ]),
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
    person_obs = [r for r in out.entity_obs.to_pylist() if r["entity_kind"] == "person"]
    assert [r["anchor_identifier"] for r in person_obs] == [pid_new]
    assert person_obs[0]["role_or_kind"] == "state_legislator"

    id_claims = out.id_claim.to_pylist()
    assert len(id_claims) == 1
    assert id_claims[0]["anchor_system"] == "bioguide"
    assert id_claims[0]["anchor_identifier"] == "A000371"
    assert id_claims[0]["source_system"] == "ocd_person"
    assert id_claims[0]["source_identifier"] == pid_cross

    # Verify positive judgement for Maria Alvarez + review_queue holds for unmatched votesmart & judicial Q999999!
    judgements = [r for r in out.judgement_or_queue.to_pylist() if r["record_kind"] == "judgement"]
    queues = [r for r in out.judgement_or_queue.to_pylist() if r["record_kind"] == "review_queue"]
    assert len(judgements) == 1
    assert judgements[0]["right_source_system"] == "bioguide"
    assert len(queues) == 2

    # Verify all 3 relationship types + Tarjan SCC cycle elimination on state_chamber_of!
    rels = out.rel_claim.to_pylist()
    rel_types = {r["relationship_type"] for r in rels}
    assert rel_types == {"state_legislator_in", "state_chamber_of", "committee_member"}
    chamber_edges = {(r["subject_identifier"], r["object_identifier"]) for r in rels if r["relationship_type"] == "state_chamber_of"}
    assert chamber_edges == {(oid_house, oid_leg), (oid_comm, oid_house)}

    # Verify label_claim aliases!
    assert {r["label"] for r in out.label_claim.to_pylist()} == {"M. Alvarez", "J. Statehouse"}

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
        pa.Table.from_pylist([{"ocd_person_id": "ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1", "name": "A", "email": "x@y.z"}]),
        "ocd_person",
    )
    o_pin = _write_pin(tmp_path / "o.parquet", pa.Table.from_pylist([{"ocd_organization_id": "ocd-organization/11112222-3333-4444-8555-666677778888", "name": "House"}]), "ocd_organization")
    r_pin = _write_pin(tmp_path / "r.parquet", pa.Table.from_pylist([{"role_record_id": "1"}]), "ocd_person")
    with pytest.raises(ValueError, match="personal PII"):
        OpenStatesConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path,
                input_pins={"openstates_people": p_pin, "openstates_organizations": o_pin, "openstates_roles": r_pin},
            )
        )
