"""Unit tests for Wave 2C ROR v2.16/v2.17 relationships connector & stream_2c.json manifest."""

from __future__ import annotations

import json
import zipfile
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
from spicyentities.connectors.ror_rels import (
    ROR_RULING_PARENT_CYCLE,
    RorRelsConnector,
    normalize_ror_id,
    tarjan_scc_cycle_nodes,
)

AS_OF = date(2026, 12, 23)


def _write_ror_zip_pin(zip_path: Path, member_name: str, records: list[dict]) -> ConnectorInputPin:
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, json.dumps(records))
    return ConnectorInputPin(
        system="ror",
        provenance="retained",
        path=zip_path,
        sha256=sha256(zip_path.read_bytes()).hexdigest(),
        observed_at="2026-11-19T00:00:00Z",
        scope="test:ror",
    )


def test_normalize_ror_id_and_tarjan_scc() -> None:
    assert normalize_ror_id("https://ror.org/03vek6s52") == "03vek6s52"
    assert normalize_ror_id("http://ror.org/05gxnyn08/") == "05gxnyn08"
    assert normalize_ror_id("03eftgw80") == "03eftgw80"
    assert normalize_ror_id("not-a-ror") is None

    # A -> B -> C -> A cycle, plus D -> A acyclic tail
    cyclic = tarjan_scc_cycle_nodes([("a", "b"), ("b", "c"), ("c", "a"), ("d", "a")])
    assert cyclic == {"a", "b", "c"}


def test_ror_rels_reciprocal_folding_d6_successor_not_merge_and_cycle_quarantine(tmp_path: Path) -> None:
    conn = RorRelsConnector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.export_tier == "public_clean"
    assert conn.raw_visual_review_ref.disposition == "valid"

    records = [
        # Reciprocal parent/child: Mills College (01ynb8e46) -> Northeastern (04t5xt781)
        {
            "id": "https://ror.org/01ynb8e46",
            "status": "active",
            "names": [{"value": "Mills College", "types": ["ror_display"]}],
            "locations": [{"geonames_details": {"country_code": "US"}}],
            "relationships": [
                {"type": "parent", "id": "https://ror.org/04t5xt781", "label": "Northeastern University"},
                {"type": "related", "id": "https://ror.org/03vek6s52", "label": "Harvard University"},
                {"type": "parent", "id": "https://ror.org/01ynb8e46", "label": "Self Loop"},
            ],
        },
        {
            "id": "https://ror.org/04t5xt781",
            "status": "active",
            "names": [{"value": "Northeastern University", "types": ["ror_display"]}],
            "locations": [{"geonames_details": {"country_code": "US"}}],
            "relationships": [
                {"type": "child", "id": "https://ror.org/01ynb8e46", "label": "Mills College"},
            ],
        },
        # ADJUDICATION D6: IUPUI (05gxnyn08) -> IU Indianapolis (03eftgw80) + Purdue Indianapolis (0482ksk80)
        # Reciprocal successor/predecessor must fold to ONE directed edge each, ZERO merge judgements!
        {
            "id": "https://ror.org/05gxnyn08",
            "status": "inactive",
            "names": [{"value": "Indiana University – Purdue University Indianapolis", "types": ["ror_display"]}],
            "relationships": [
                {"type": "successor", "id": "https://ror.org/03eftgw80", "label": "Indiana University Indianapolis"},
                {"type": "successor", "id": "https://ror.org/0482ksk80", "label": "Purdue University in Indianapolis"},
            ],
        },
        {
            "id": "https://ror.org/03eftgw80",
            "status": "active",
            "names": [{"value": "Indiana University Indianapolis", "types": ["ror_display"]}],
            "relationships": [
                {"type": "predecessor", "id": "https://ror.org/05gxnyn08", "label": "IUPUI"},
            ],
        },
        {
            "id": "https://ror.org/0482ksk80",
            "status": "active",
            "names": [{"value": "Purdue University in Indianapolis", "types": ["ror_display"]}],
            "relationships": [
                {"type": "predecessor", "id": "https://ror.org/05gxnyn08", "label": "IUPUI"},
            ],
        },
        # Parent 2-cycle: 0aaaa1111 <-> 0bbbb2222 -> MUST be quarantined via Tarjan SCC!
        {
            "id": "https://ror.org/0aaaa1111",
            "status": "active",
            "names": [{"value": "Cycle Org A", "types": ["ror_display"]}],
            "relationships": [
                {"type": "parent", "id": "https://ror.org/0bbbb2222", "label": "Cycle Org B"},
            ],
        },
        {
            "id": "https://ror.org/0bbbb2222",
            "status": "active",
            "names": [{"value": "Cycle Org B", "types": ["ror_display"]}],
            "relationships": [
                {"type": "parent", "id": "https://ror.org/0aaaa1111", "label": "Cycle Org A"},
            ],
        },
    ]

    zip_pin = _write_ror_zip_pin(
        tmp_path / "ror[v2.16]?dir" / "v2.16-2026-11-19-ror-data.zip",
        "v2.16-2026-11-19-ror-data_schema_v2.json",
        records,
    )
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        input_pins={"ror_data": zip_pin},
    )
    out = conn.extract(ctx)

    validate_arrow_table_schema(out.entity_obs, ENTITY_OBS_SCHEMA, label="entity_obs")
    validate_arrow_table_schema(out.id_claim, ID_CLAIM_SCHEMA, label="id_claim")
    validate_arrow_table_schema(out.rel_claim, REL_CLAIM_SCHEMA, label="rel_claim")
    validate_arrow_table_schema(out.label_claim, LABEL_CLAIM_SCHEMA, label="label_claim")
    validate_arrow_table_schema(out.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="judgement_or_queue")

    rels = out.rel_claim.to_pylist()
    parent_rels = [r for r in rels if r["relationship_type"] == "ror_parent_of"]
    succ_rels = [r for r in rels if r["relationship_type"] == "ror_successor_of"]

    # Reciprocal (01ynb8e46 parent 04t5xt781) + (04t5xt781 child 01ynb8e46) folded into ONE edge!
    # Cycle edges (0aaaa1111 <-> 0bbbb2222), self-loop, and 'related' are all excluded!
    assert len(parent_rels) == 1
    assert parent_rels[0]["subject_identifier"] == "01ynb8e46"
    assert parent_rels[0]["object_identifier"] == "04t5xt781"
    assert parent_rels[0]["observation_count"] == 2
    assert parent_rels[0]["role_detail"] == "parent_reciprocal"
    assert parent_rels[0]["valid_from"] == date(2026, 11, 19)
    assert parent_rels[0]["evidence_locator"].startswith(f"ror:ror_relationships@sha256:{zip_pin.sha256}#")

    # D6: successor edges are directed temporal edges ONLY, folded cleanly, ZERO merge judgements!
    assert len(succ_rels) == 2
    assert {(r["subject_identifier"], r["object_identifier"], r["observation_count"]) for r in succ_rels} == {
        ("05gxnyn08", "03eftgw80", 2),
        ("05gxnyn08", "0482ksk80", 2),
    }

    q_rows = out.judgement_or_queue.to_pylist()
    # ZERO identity merge judgements emitted! Only review_queue holds for the 2-cycle!
    assert all(r["record_kind"] == "review_queue" for r in q_rows)
    assert len(q_rows) == 2
    assert all(r["ruling"] == ROR_RULING_PARENT_CYCLE for r in q_rows)
    assert {(r["left_source_identifier"], r["right_source_identifier"]) for r in q_rows} == {
        ("0aaaa1111", "0bbbb2222"),
        ("0bbbb2222", "0aaaa1111"),
    }


def test_ror_rels_base_spine_scope_and_tier2_immediate_parent(tmp_path: Path) -> None:
    base_ids_path = tmp_path / "base[scope]" / "entity-identifiers.parquet"
    base_ids_path.parent.mkdir(parents=True, exist_ok=True)
    # Only child 01ynb8e46 is in base; immediate parent 04t5xt781 should be admitted as tier2_ref!
    # Unrelated pair 05gxnyn08 -> 03eftgw80 is NOT in base -> scoped out!
    pq.write_table(
        pa.Table.from_pylist([
            {
                "entity_kind": "organization",
                "source_system": "ror",
                "source_identifier": "01ynb8e46",
                "person_id": None,
                "org_id": "org:1111111111111111",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            }
        ]),
        base_ids_path,
    )

    records = [
        {
            "id": "https://ror.org/01ynb8e46",
            "status": "active",
            "names": [{"value": "Mills College", "types": ["ror_display"]}],
            "relationships": [{"type": "parent", "id": "https://ror.org/04t5xt781"}],
        },
        {
            "id": "https://ror.org/04t5xt781",
            "status": "active",
            "names": [{"value": "Northeastern University", "types": ["ror_display"]}],
            "locations": [{"geonames_details": {"country_code": "US"}}],
            "relationships": [],
        },
        {
            "id": "https://ror.org/05gxnyn08",
            "status": "inactive",
            "names": [{"value": "IUPUI", "types": ["ror_display"]}],
            "relationships": [{"type": "successor", "id": "https://ror.org/03eftgw80"}],
        },
    ]
    json_path = tmp_path / "v2.17-2026-12-01-ror-data.json"
    json_path.write_text(json.dumps(records), encoding="utf-8")
    pin = ConnectorInputPin(
        system="ror",
        provenance="retained",
        path=json_path,
        sha256=sha256(json_path.read_bytes()).hexdigest(),
        observed_at="2026-12-01T00:00:00Z",
        scope="test:ror:v2.17",
    )

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={"linked/entity-identifiers": base_ids_path},
        scratch_dir=tmp_path / "scratch",
        allow_tier2_mint=True,
        input_pins={"ror_data": pin},
    )
    out = RorRelsConnector().extract(ctx)

    assert out.rel_claim.num_rows == 1
    assert out.rel_claim.to_pylist()[0]["object_identifier"] == "04t5xt781"
    obs_rows = out.entity_obs.to_pylist()
    assert len(obs_rows) == 1
    assert obs_rows[0]["anchor_identifier"] == "04t5xt781"
    assert obs_rows[0]["mint_tier"] == "tier2_ref"
    assert obs_rows[0]["country"] == "US"


def test_stream_2c_fragment_manifest_integrity() -> None:
    fragment_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "spicyentities"
        / "connectors"
        / "fragments"
        / "stream_2c.json"
    )
    doc = json.loads(fragment_path.read_text(encoding="utf-8"))
    assert doc["stream"] == "2C"
    assert {c["name"] for c in doc["connectors"]} == {
        "fara",
        "ofac",
        "sam_excl",
        "oira",
        "fec_deep",
        "gsa_iolp",
        "ror_rels",
    }
    assert set(doc["refspec"]["expected_definition_names_add"]) == {
        "fara-reg-id",
        "ofac-uid",
        "sam-exclusion-id",
    }
    assert set(doc["guards"]["system_definitions"]) == {"fara_reg", "ofac_uid", "sam_exclusion_id"}
    assert set(doc["guards"]["relationship_types"]) == {
        "fara_represents_principal",
        "fara_agent_at",
        "ofac_related_to",
        "excluded_by_agency",
        "oira_meeting_with",
        "affiliated_committee",
        "leases_facility_from",
        "ror_parent_of",
        "ror_successor_of",
    }
    assert doc["guards"]["locator_namespaces"] == {"ror:relationships": "ror"}


def test_ror_rels_refuses_tampered_pin(tmp_path: Path) -> None:
    p = tmp_path / "ror.json"
    p.write_text("[]", encoding="utf-8")
    bad = ConnectorInputPin(
        system="ror",
        provenance="retained",
        path=p,
        sha256="3" * 64,
        observed_at="2026-11-19T00:00:00Z",
        scope="test:ror",
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        RorRelsConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"ror_data": bad})
        )
