"""Unit tests for Wave 2C Treasury OFAC SDN connector (connectors/ofac.py)."""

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
from spicyentities.connectors.ofac import OfacConnector

AS_OF = date(2026, 12, 23)
NS = "{https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/ENHANCED_XML}"


def _write_pin(path: Path, table: pa.Table) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system="ofac_uid",
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-22T22:20:49Z",
        scope="test:ofac",
    )


def _xml_names(primary: str, alias: str) -> str:
    return json.dumps([
        {
            "name": f"{NS}names",
            "attributes": [],
            "content": [
                {
                    "name": f"{NS}name",
                    "attributes": [["id", "1"]],
                    "content": [
                        {
                            "name": f"{NS}translation",
                            "attributes": [["id", "10"]],
                            "content": [
                                {"name": f"{NS}isPrimary", "attributes": [], "content": ["true"]},
                                {"name": f"{NS}formattedFullName", "attributes": [], "content": [primary]},
                            ],
                        },
                        {
                            "name": f"{NS}translation",
                            "attributes": [["id", "11"]],
                            "content": [
                                {"name": f"{NS}isPrimary", "attributes": [], "content": ["false"]},
                                {"name": f"{NS}formattedFullName", "attributes": [], "content": [alias]},
                            ],
                        },
                    ],
                }
            ],
        }
    ])


def _xml_identifiers(lei: str | None = None, passport: str | None = None) -> str:
    docs = []
    if lei:
        docs.append({
            "name": f"{NS}identityDocument",
            "attributes": [["id", "100"]],
            "content": [
                {"name": f"{NS}type", "attributes": [], "content": ["Legal Entity Identifier (LEI)"]},
                {"name": f"{NS}documentNumber", "attributes": [], "content": [lei]},
                {"name": f"{NS}isValid", "attributes": [], "content": ["true"]},
            ],
        })
    if passport:
        docs.append({
            "name": f"{NS}identityDocument",
            "attributes": [["id", "101"]],
            "content": [
                {"name": f"{NS}type", "attributes": [], "content": ["Passport"]},
                {"name": f"{NS}documentNumber", "attributes": [], "content": [passport]},
                {"name": f"{NS}isValid", "attributes": [], "content": ["true"]},
            ],
        })
    return json.dumps([{"name": f"{NS}identityDocuments", "attributes": [], "content": docs}])


def _xml_relationships(items: list[tuple[str, str]]) -> str:
    rels = []
    for idx, (target_id, rel_type) in enumerate(items, start=1):
        rels.append({
            "name": f"{NS}relationship",
            "attributes": [["id", str(idx)]],
            "content": [
                {"name": f"{NS}type", "attributes": [], "content": [rel_type]},
                {"name": f"{NS}relatedEntity", "attributes": [["entityId", target_id]], "content": ["Target"]},
            ],
        })
    return json.dumps([{"name": f"{NS}relationships", "attributes": [], "content": rels}])


def test_ofac_filters_individuals_parses_xml_ast_and_guards_cycles(tmp_path: Path) -> None:
    conn = OfacConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.export_tier == "public_clean"
    assert conn.mint_tier == "tier2_ref"

    # Glob metacharacters in path to test glob-safe Parquet reader
    data_dir = tmp_path / "ofac[v2]?dir"
    locator_4632 = json.dumps({
        "member_name": "SDN_ENHANCED.XML",
        "source_xpath": "/*[1]/*[4]/*[77]",
        "observed_at": "2026-12-18T22:20:09+00:00",
    })
    obs_table = pa.Table.from_pylist([
        {
            # Non-individual Entity with valid LEI, dropped Passport, valid edge to 4243, blocked edge to Individual 9001, self-loop
            "entity_id": "4632",
            "entity_type_raw": "Entity",
            "primary_names_json": json.dumps(["SANCTIONED BANK CORP"]),
            "names_json": _xml_names("SANCTIONED BANK CORP", "SBC ALIAS"),
            "identifiers_json": _xml_identifiers(lei="5493001KJTIIGC8Y1R12", passport="P99887766"),
            "relationships_json": _xml_relationships([
                ("4243", "Owned or Controlled By"),
                ("9001", "Acting for or on behalf of"),
                ("4632", "Self Loop"),
            ]),
            "source_locator_json": locator_4632,
            "source_record_id": "rec-4632",
        },
        {
            # Non-individual Vessel
            "entity_id": "4243",
            "entity_type_raw": "Vessel",
            "primary_names_json": json.dumps(["MV EBANO"]),
            "names_json": json.dumps(["MV EBANO", "EBANO VESSEL"]),
            "identifiers_json": "[]",
            "relationships_json": "[]",
            "source_locator_json": locator_4632,
            "source_record_id": "rec-4243",
        },
        {
            # Individual SDN person -> MUST be strictly excluded from public export!
            "entity_id": "9001",
            "entity_type_raw": "Individual",
            "primary_names_json": json.dumps(["DOE, John Private"]),
            "names_json": _xml_names("DOE, John Private", "JOHNNY D"),
            "identifiers_json": _xml_identifiers(passport="P11223344"),
            "relationships_json": _xml_relationships([("4632", "Linked To")]),
            "source_locator_json": locator_4632,
            "source_record_id": "rec-9001",
        },
        {
            # Two separate 2-cycles (7001<->7002 and 8001<->8002) with acyclic inter-SCC bridge 7002 -> 8001!
            "entity_id": "7001",
            "entity_type_raw": "Entity",
            "primary_names_json": json.dumps(["CYCLE SHELL A"]),
            "names_json": "[]",
            "identifiers_json": "[]",
            "relationships_json": _xml_relationships([("7002", "Linked To")]),
            "source_locator_json": locator_4632,
            "source_record_id": "rec-7001",
        },
        {
            "entity_id": "7002",
            "entity_type_raw": "Aircraft",
            "primary_names_json": json.dumps(["CYCLE AIRCRAFT B"]),
            "names_json": "[]",
            "identifiers_json": "[]",
            "relationships_json": _xml_relationships([
                ("7001", "Linked To"),
                ("8001", "Subsidiary Of"),
            ]),
            "source_locator_json": locator_4632,
            "source_record_id": "rec-7002",
        },
        {
            "entity_id": "8001",
            "entity_type_raw": "Entity",
            "primary_names_json": json.dumps(["CYCLE SHELL C"]),
            "names_json": "[]",
            "identifiers_json": "[]",
            "relationships_json": _xml_relationships([("8002", "Linked To")]),
            "source_locator_json": locator_4632,
            "source_record_id": "rec-8001",
        },
        {
            "entity_id": "8002",
            "entity_type_raw": "Entity",
            "primary_names_json": json.dumps(["CYCLE SHELL D"]),
            "names_json": "[]",
            "identifiers_json": "[]",
            "relationships_json": _xml_relationships([("8001", "Linked To")]),
            "source_locator_json": locator_4632,
            "source_record_id": "rec-8002",
        },
    ])

    pin = _write_pin(data_dir / "ofac_entity_observations.parquet", obs_table)
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"ofac_entity_observations": pin},
    )
    out = conn.extract(ctx)

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    # Individual 9001 completely excluded from public tables
    obs_ids = {r["anchor_identifier"] for r in out.entity_obs.to_pylist()}
    assert obs_ids == {"4632", "4243", "7001", "7002", "8001", "8002"}
    assert "9001" not in obs_ids

    # Institutional LEI emitted, passports strictly dropped
    id_claims = out.id_claim.to_pylist()
    leis = [r for r in id_claims if r["source_system"] == "lei"]
    assert len(leis) == 1
    assert leis[0]["anchor_identifier"] == "4632"
    assert leis[0]["source_identifier"] == "5493001KJTIIGC8Y1R12"
    serialized = json.dumps([out.entity_obs.to_pylist(), id_claims, out.label_claim.to_pylist(), out.rel_claim.to_pylist()], default=str)
    assert "P99887766" not in serialized
    assert "P11223344" not in serialized
    assert "DOE, John Private" not in serialized

    # Aliases extracted cleanly from both XML AST and plain JSON list
    aliases = {(r["anchor_identifier"], r["label"]) for r in out.label_claim.to_pylist() if r["label_kind"] == "alias"}
    assert ("4632", "SBC ALIAS") in aliases
    assert ("4243", "EBANO VESSEL") in aliases

    # Relationships: acyclic 4632 -> 4243 AND inter-SCC bridge 7002 -> 8001 survive (intra-SCC cycles & individual dropped!)
    rels = {(r["subject_identifier"], r["object_identifier"]): r for r in out.rel_claim.to_pylist()}
    assert set(rels) == {("4632", "4243"), ("7002", "8001")}
    edge = rels[("4632", "4243")]
    assert edge["relationship_type"] == "ofac_related_to"
    assert edge["role_detail"] == "Owned or Controlled By"
    assert edge["valid_from"] == date(2026, 12, 18)
    loc_data = json.loads(edge["evidence_locator"].split("#", 1)[1])
    assert loc_data["member_name"] == "SDN_ENHANCED.XML"
    assert loc_data["source_xpath"] == "/*[1]/*[4]/*[77]"


def test_ofac_refuses_tampered_pin(tmp_path: Path) -> None:
    p = tmp_path / "ofac.parquet"
    pin = _write_pin(
        p,
        pa.Table.from_pylist([{
            "entity_id": "36",
            "entity_type_raw": "Entity",
            "primary_names_json": '["TEST ORG"]',
            "names_json": "[]",
            "identifiers_json": "[]",
            "relationships_json": "[]",
            "source_locator_json": "{}",
            "source_record_id": "1",
        }]),
    )
    bad_pin = ConnectorInputPin(
        system=pin.system,
        provenance=pin.provenance,
        path=pin.path,
        sha256="f" * 64,
        observed_at=pin.observed_at,
        scope=pin.scope,
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        OfacConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"ofac_entity_observations": bad_pin})
        )


def test_ofac_extracts_legal_entity_number_lei_label(tmp_path: Path) -> None:
    """Wave 2-VR P1 catch: SDN_ENHANCED.XML labels all 186 real LEIs as 'Legal Entity Number'."""
    xml_doc = [
        {
            "name": f"{NS}identityDocuments",
            "attributes": [],
            "content": [
                {
                    "name": f"{NS}identityDocument",
                    "attributes": [["id", "200"]],
                    "content": [
                        {"name": f"{NS}type", "attributes": [], "content": ["Legal Entity Number"]},
                        {"name": f"{NS}documentNumber", "attributes": [], "content": ["5493001KJTIIGC8Y1R12"]},
                        {"name": f"{NS}isValid", "attributes": [], "content": ["true"]},
                    ],
                },
                {
                    "name": f"{NS}identityDocument",
                    "attributes": [["id", "201"]],
                    "content": [
                        {"name": f"{NS}type", "attributes": [], "content": ["Passport"]},
                        {"name": f"{NS}documentNumber", "attributes": [], "content": ["P99999999"]},
                        {"name": f"{NS}isValid", "attributes": [], "content": ["true"]},
                    ],
                },
            ],
        }
    ]
    flat_doc = [
        {"type": "Legal Entity Number", "value": "529900T8BM49AURSDO55"},
        {"type": "National ID No.", "value": "SECRET-NAT-ID"},
    ]
    tbl = pa.Table.from_pylist([
        {
            "entity_id": "17013",
            "entity_type_raw": "Entity",
            "primary_names_json": '["SANCTIONED BANK PJSC"]',
            "names_json": "[]",
            "identifiers_json": json.dumps(xml_doc),
            "relationships_json": "[]",
            "source_locator_json": '{"member_name": "SDN_ENHANCED.XML", "observed_at": "2026-12-23"}',
            "source_record_id": "ofac-17013",
        },
        {
            "entity_id": "7116",
            "entity_type_raw": "Entity",
            "primary_names_json": '["FLAT LEI CORP"]',
            "names_json": "[]",
            "identifiers_json": json.dumps(flat_doc),
            "relationships_json": "[]",
            "source_locator_json": '{"member_name": "SDN_ENHANCED.XML", "observed_at": "2026-12-23"}',
            "source_record_id": "ofac-7116",
        },
    ])
    pin = _write_pin(tmp_path / "ofac_len.parquet", tbl)
    out = OfacConnector().extract(
        ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"ofac_entity_observations": pin})
    )
    lei_claims = {
        (r["anchor_identifier"], r["source_identifier"])
        for r in out.id_claim.to_pylist()
        if r["source_system"] == "lei"
    }
    assert lei_claims == {
        ("17013", "5493001KJTIIGC8Y1R12"),
        ("7116", "529900T8BM49AURSDO55"),
    }
    serialized = json.dumps(out.id_claim.to_pylist(), default=str)
    assert "P99999999" not in serialized
    assert "SECRET-NAT-ID" not in serialized
