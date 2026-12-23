"""Unit tests for Wave 2C ROR v2.16/v2.17 relationships connector & stream_2c.json manifest."""

from __future__ import annotations

import json
import zipfile
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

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
    tarjan_scc_cycle_map,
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
    # RefSpec ror-id canonical format is full URL https://ror.org/<9-char>
    assert normalize_ror_id("https://ror.org/03vek6s52") == "https://ror.org/03vek6s52"
    assert normalize_ror_id("http://ror.org/05gxnyn08/") == "https://ror.org/05gxnyn08"
    assert normalize_ror_id("03eftgw80") == "https://ror.org/03eftgw80"
    assert normalize_ror_id("not-a-ror") is None

    # Two distinct cycles (a<->b and c<->d) linked by an acyclic inter-SCC bridge b -> c!
    scc_map = tarjan_scc_cycle_map([("a", "b"), ("b", "a"), ("c", "d"), ("d", "c"), ("b", "c"), ("e", "a")])
    assert set(scc_map) == {"a", "b", "c", "d"}
    assert scc_map["a"] == scc_map["b"]
    assert scc_map["c"] == scc_map["d"]
    assert scc_map["b"] != scc_map["c"]  # Bridge b -> c crosses distinct SCCs!
    assert tarjan_scc_cycle_nodes([("a", "b"), ("b", "c"), ("c", "a"), ("d", "a")]) == {"a", "b", "c"}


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
        # Two separate 2-cycles connected by an acyclic inter-SCC bridge (0bbbb2222 -> 0cccc3333):
        # intra-SCC edges MUST be quarantined, while inter-SCC bridge 0bbbb2222 -> 0cccc3333 MUST survive!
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
                {"type": "parent", "id": "https://ror.org/0cccc3333", "label": "Cycle Org C"},
            ],
        },
        {
            "id": "https://ror.org/0cccc3333",
            "status": "active",
            "names": [{"value": "Cycle Org C", "types": ["ror_display"]}],
            "relationships": [
                {"type": "parent", "id": "https://ror.org/0dddd4444", "label": "Cycle Org D"},
            ],
        },
        {
            "id": "https://ror.org/0dddd4444",
            "status": "active",
            "names": [{"value": "Cycle Org D", "types": ["ror_display"]}],
            "relationships": [
                {"type": "parent", "id": "https://ror.org/0cccc3333", "label": "Cycle Org C"},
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

    # Reciprocal (Mills -> Northeastern) + acyclic inter-SCC bridge (0bbbb2222 -> 0cccc3333) both survive!
    # Intra-SCC cycle edges, self-loop, and 'related' are excluded!
    assert len(parent_rels) == 2
    by_parent_pair = {(r["subject_identifier"], r["object_identifier"]): r for r in parent_rels}
    mills_edge = by_parent_pair[("https://ror.org/01ynb8e46", "https://ror.org/04t5xt781")]
    assert mills_edge["observation_count"] == 2
    assert mills_edge["role_detail"] == "parent_reciprocal"
    assert mills_edge["valid_from"] == date(2026, 11, 19)
    assert mills_edge["evidence_locator"].startswith(f"ror:ror_relationships@sha256:{zip_pin.sha256}#")
    assert ("https://ror.org/0bbbb2222", "https://ror.org/0cccc3333") in by_parent_pair

    # D6: successor edges are directed temporal edges ONLY, folded cleanly, ZERO merge judgements!
    assert len(succ_rels) == 2
    assert {(r["subject_identifier"], r["object_identifier"], r["observation_count"]) for r in succ_rels} == {
        ("https://ror.org/05gxnyn08", "https://ror.org/03eftgw80", 2),
        ("https://ror.org/05gxnyn08", "https://ror.org/0482ksk80", 2),
    }

    q_rows = out.judgement_or_queue.to_pylist()
    # ZERO identity merge judgements emitted! Only review_queue holds for the 4 intra-SCC cycle edges!
    assert all(r["record_kind"] == "review_queue" for r in q_rows)
    assert len(q_rows) == 4
    assert all(r["ruling"] == ROR_RULING_PARENT_CYCLE for r in q_rows)
    assert {(r["left_source_identifier"], r["right_source_identifier"]) for r in q_rows} == {
        ("https://ror.org/0aaaa1111", "https://ror.org/0bbbb2222"),
        ("https://ror.org/0bbbb2222", "https://ror.org/0aaaa1111"),
        ("https://ror.org/0cccc3333", "https://ror.org/0dddd4444"),
        ("https://ror.org/0dddd4444", "https://ror.org/0cccc3333"),
    }


def test_ror_rels_base_spine_scope_and_tier2_immediate_parent(tmp_path: Path) -> None:
    base_ids_path = tmp_path / "base[scope]" / "entity-identifiers.parquet"
    base_ids_path.parent.mkdir(parents=True, exist_ok=True)
    # Only child 01ynb8e46 and base node 0bbbb2222 are in base; immediate parent 04t5xt781 is admitted as tier2_ref!
    # Unrelated pair 05gxnyn08 -> 03eftgw80 is NOT in base -> scoped out!
    # Non-base Tier-2 parent 0cccc3333 participates in a quarantined cycle (0cccc3333<->0dddd4444) ->
    # MUST NOT be admitted as entity_obs/label_claim so open_held_keys never blocks Stage 4E!
    pq.write_table(
        pa.Table.from_pylist([
            {
                "entity_kind": "organization",
                "source_system": "ror",
                "source_identifier": "https://ror.org/01ynb8e46",
                "person_id": None,
                "org_id": "org:1111111111111111",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "ror",
                "source_identifier": "https://ror.org/0bbbb2222",
                "person_id": None,
                "org_id": "org:2222222222222222",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
        ]),
        base_ids_path,
    )

    records = [
        {
            "id": "https://ror.org/01ynb8e46",
            "status": "active",
            "names": [{"value": "Mills College", "types": ["ror_display"]}],
            "relationships": [
                {"type": "parent", "id": "https://ror.org/04t5xt781"},
                {"type": "parent", "id": "https://ror.org/099999999"},
            ],
        },
        {
            "id": "https://ror.org/04t5xt781",
            "status": "active",
            "names": [{"value": "Northeastern University", "types": ["ror_display"]}],
            "locations": [{"geonames_details": {"country_code": "US"}}],
            "relationships": [],
        },
        {
            # Punctuation-only parent name -> normalize_name() is empty -> MUST NOT be admitted as Tier-2 parent!
            "id": "https://ror.org/099999999",
            "status": "active",
            "names": [{"value": "---", "types": ["ror_display"]}],
            "relationships": [],
        },
        {
            # Base child pointing to a non-base parent 0cccc3333 that is in a 2-cycle with base 0bbbb2222!
            "id": "https://ror.org/0bbbb2222",
            "status": "active",
            "names": [{"value": "Base Node B", "types": ["ror_display"]}],
            "relationships": [{"type": "parent", "id": "https://ror.org/0cccc3333"}],
        },
        {
            "id": "https://ror.org/0cccc3333",
            "status": "active",
            "names": [{"value": "Cyclic Non-Base Parent C", "types": ["ror_display"]}],
            "relationships": [{"type": "parent", "id": "https://ror.org/0bbbb2222"}],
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
    assert out.rel_claim.to_pylist()[0]["object_identifier"] == "https://ror.org/04t5xt781"
    obs_rows = out.entity_obs.to_pylist()
    assert len(obs_rows) == 1
    assert obs_rows[0]["anchor_identifier"] == "https://ror.org/04t5xt781"
    assert obs_rows[0]["mint_tier"] == "tier2_ref"
    assert obs_rows[0]["country"] == "US"
    # Verify cyclic non-base parent 0cccc3333 did NOT land in entity_obs/label_claim!
    assert all(r["anchor_identifier"] != "https://ror.org/0cccc3333" for r in out.label_claim.to_pylist())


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


def test_all_7_wave2c_connectors_pass_connector_engine_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Apply stream_2c.json declarations in-memory and verify _validate_connector_output_duckdb() on all 7 connectors."""
    from spicyentities import connector_engine
    from spicyentities.connectors.fara import FaraConnector
    from spicyentities.connectors.fec_deep import FecDeepConnector
    from spicyentities.connectors.gsa_iolp import GsaIolpConnector
    from spicyentities.connectors.ofac import OfacConnector
    from spicyentities.connectors.oira import OiraConnector
    from spicyentities.connectors.sam_excl import SamExclConnector
    from spicyentities.rulings import Ruling

    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "spicyentities"
        / "connectors"
        / "fragments"
        / "stream_2c.json"
    )
    frag = json.loads(frag_path.read_text(encoding="utf-8"))

    # Patch connector_engine's in-memory registry copies using ONLY stream_2c.json declarations;
    # existing systems like 'ror', 'sam', 'fec_committee', 'federal_agencies' keep their real RefSpec patterns!
    new_sys_defs = {**connector_engine.SYSTEM_DEFINITIONS, **frag["guards"]["system_definitions"]}
    new_sys_kinds = {
        **connector_engine.SYSTEM_KINDS,
        **{spec["system"]: spec["entity_kind"] for spec in frag["refspec"]["definitions"].values()},
    }
    new_rel_types = {
        **connector_engine.RELATIONSHIP_TYPES,
        **{rt: (tuple(pair[0]), tuple(pair[1])) for rt, pair in frag["guards"]["relationship_types"].items()},
    }
    new_asserters = {**connector_engine.RELATIONSHIP_ASSERTERS, **frag["guards"]["relationship_asserters"]}
    new_loc_ns = {**connector_engine.LOCATOR_NAMESPACES, **frag["guards"]["locator_namespaces"]}
    new_rulings = {
        **connector_engine.RULINGS,
        **{
            rid: Ruling(int(r["section"]), str(r["disposition"]), str(r["text"]))
            for rid, r in frag["rulings"].items()
        },
    }
    new_patterns = {spec["system"]: spec["pattern"] for spec in frag["refspec"]["definitions"].values()}
    orig_system_pattern = connector_engine.system_pattern

    def _patched_system_pattern(sys_name: str) -> str | None:
        if sys_name in new_patterns:
            return new_patterns[sys_name]
        return orig_system_pattern(sys_name)

    monkeypatch.setattr(connector_engine, "SYSTEM_DEFINITIONS", new_sys_defs)
    monkeypatch.setattr(connector_engine, "SYSTEM_KINDS", new_sys_kinds)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_TYPES", new_rel_types)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_ASSERTERS", new_asserters)
    monkeypatch.setattr(connector_engine, "LOCATOR_NAMESPACES", new_loc_ns)
    monkeypatch.setattr(connector_engine, "RULINGS", new_rulings)
    monkeypatch.setattr(connector_engine, "system_pattern", _patched_system_pattern)

    def _pin_pq(name: str, rows: list[dict], system: str) -> ConnectorInputPin:
        p = tmp_path / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist(rows), p)
        return ConnectorInputPin(
            system=system,
            provenance="catalog",
            path=p,
            sha256=sha256(p.read_bytes()).hexdigest(),
            observed_at="2026-12-20T00:00:00Z",
            scope=f"duckdb-val:{name}",
        )

    def _assert_no_open_held_anchor_collision(out_obj: Any, label: str) -> None:
        """Mirror connector_engine.py:1244-1260 open_held_keys -> obs_blocked_new -> resolved_label_claims check."""
        import duckdb as _duckdb

        con = _duckdb.connect(":memory:")
        try:
            con.register("c_obs", out_obj.entity_obs)
            con.register("c_id", out_obj.id_claim)
            con.register("c_lbl", out_obj.label_claim)
            con.register("c_jq", out_obj.judgement_or_queue)
            held_cte = """
                WITH open_held_keys AS (
                    SELECT DISTINCT entity_kind, left_source_system AS source_system, left_source_identifier AS source_identifier
                    FROM c_jq WHERE record_kind = 'review_queue' AND disposition = 'held'
                    UNION
                    SELECT DISTINCT entity_kind, right_source_system AS source_system, right_source_identifier AS source_identifier
                    FROM c_jq WHERE record_kind = 'review_queue' AND disposition = 'held'
                      AND right_source_system IS NOT NULL AND right_source_identifier IS NOT NULL
                )
            """
            blocked_obs = con.execute(
                held_cte
                + """
                SELECT COUNT(*) FROM c_obs AS o
                JOIN open_held_keys AS h
                  ON h.entity_kind = o.entity_kind
                 AND h.source_system = o.anchor_system
                 AND h.source_identifier = o.anchor_identifier
                """
            ).fetchone()[0]
            blocked_id = con.execute(
                held_cte
                + """
                SELECT COUNT(*) FROM c_id AS i
                JOIN open_held_keys AS h
                  ON h.entity_kind = i.entity_kind
                 AND h.source_system = i.anchor_system
                 AND h.source_identifier = i.anchor_identifier
                """
            ).fetchone()[0]
            blocked_lbl = con.execute(
                held_cte
                + """
                SELECT COUNT(*) FROM c_lbl AS l
                JOIN open_held_keys AS h
                  ON h.entity_kind = l.entity_kind
                 AND h.source_system = l.anchor_system
                 AND h.source_identifier = l.anchor_identifier
                """
            ).fetchone()[0]
            assert blocked_obs == 0, f"{label}: {blocked_obs} entity_obs anchor(s) collide with open_held_keys!"
            assert blocked_id == 0, f"{label}: {blocked_id} id_claim anchor(s) collide with open_held_keys!"
            assert blocked_lbl == 0, f"{label}: {blocked_lbl} label_claim anchor(s) collide with open_held_keys!"
        finally:
            con.close()

    # 1. FARA (includes healthy registrant 0042 + inverted registrant 7812 + solo 7810 + inverted principal fp-inv!)
    fara_pins = {
        "fara_registrants": _pin_pq("fara_reg", [
            {
                "registration_number": "0042", "registrant_name": "Acme Strategies LLC",
                "registration_date": date(2024, 1, 1), "termination_date": None,
                "registration_status": "no_termination_reported", "source_record_id": "1",
            },
            {
                "registration_number": "7812", "registrant_name": "Inverted Corp LLC",
                "registration_date": date(2024, 6, 1), "termination_date": date(2021, 1, 1),
                "registration_status": "terminated", "source_record_id": "2",
            },
            {
                "registration_number": "7810", "registrant_name": "Friess, Katherine ",
                "registration_date": date(2024, 1, 1), "termination_date": None,
                "registration_status": "no_termination_reported", "source_record_id": "3",
            },
        ], "fara_reg"),
        "fara_foreign_principals": _pin_pq("fara_fp", [
            {
                "registration_number": "0042", "native_principal_id": None,
                "principal_name": "Republic Trade Board", "country": "BELGIUM",
                "registration_date": date(2024, 2, 1), "termination_date": None,
                "relationship_status": "no_termination_reported", "source_record_id": "fp-1",
            },
            {
                "registration_number": "0042", "native_principal_id": None,
                "principal_name": "Inverted Principal", "country": "CANADA",
                "registration_date": date(2024, 5, 1), "termination_date": date(2022, 1, 1),
                "relationship_status": "terminated", "source_record_id": "fp-inv",
            },
        ], "fara_reg"),
    }
    fara_conn = FaraConnector()
    fara_out = fara_conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins=fara_pins))
    connector_engine._validate_connector_output_duckdb(
        fara_conn, fara_out, allowed_source_shas=frozenset(p.sha256 for p in fara_out.source_pins), allow_tier2_mint=True
    )
    _assert_no_open_held_anchor_collision(fara_out, "fara")

    # 2. OFAC
    ofac_pin = _pin_pq("ofac_obs", [
        {
            "entity_id": "4632", "entity_type_raw": "Entity",
            "primary_names_json": '["SANCTIONED CORP A"]', "names_json": '["SANCTIONED CORP A", "CORP A ALIAS"]',
            "identifiers_json": '[{"type":"LEI","value":"5493001KJTIIGC8Y1R12"}]',
            "relationships_json": '[{"entity_id":"4243","type":"Owned By"}]',
            "source_locator_json": '{"member_name":"SDN_ENHANCED.XML","observed_at":"2026-12-18T00:00:00Z"}',
            "source_record_id": "1",
        },
        {
            "entity_id": "4243", "entity_type_raw": "Vessel",
            "primary_names_json": '["MV EBANO"]', "names_json": "[]",
            "identifiers_json": "[]", "relationships_json": "[]",
            "source_locator_json": '{"member_name":"SDN_ENHANCED.XML","observed_at":"2026-12-18T00:00:00Z"}',
            "source_record_id": "2",
        },
    ], "ofac_uid")
    ofac_conn = OfacConnector()
    ofac_out = ofac_conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"ofac_entity_observations": ofac_pin}))
    connector_engine._validate_connector_output_duckdb(
        ofac_conn, ofac_out, allowed_source_shas=frozenset(p.sha256 for p in ofac_out.source_pins), allow_tier2_mint=True
    )
    _assert_no_open_held_anchor_collision(ofac_out, "ofac")

    # 3. SAM Exclusions (valid exclusion + inverted exclusion sharing same non-base UEI!)
    sam_pin = _pin_pq("sam_excl", [
        {
            "native_id": "46f774dc-79c1-4a03-b480-21a39b3069c8", "classification_raw": "Firm",
            "name_raw": "EXCLUDED FIRM LLC", "prefix_raw": "", "first_name_raw": "", "middle_name_raw": "",
            "last_name_raw": "", "suffix_raw": "", "uei": "XPZTY4KVJL51", "cage_code": "1AB23", "npi": "",
            "exclusion_program_raw": "Reciprocal", "excluding_agency_raw": "OFAC",
            "exclusion_type_raw": "Prohibition/Restriction", "active_date_raw": "2023-02-24",
            "termination_date_raw": "Indefinite", "creation_date_raw": "2023-02-24",
            "snapshot_date": "2026-11-25", "record_status_raw": "Active",
        },
        {
            "native_id": "55555555-5555-4555-8555-555555555555", "classification_raw": "Firm",
            "name_raw": "EXCLUDED FIRM LLC", "prefix_raw": "", "first_name_raw": "", "middle_name_raw": "",
            "last_name_raw": "", "suffix_raw": "", "uei": "XPZTY4KVJL51", "cage_code": "", "npi": "",
            "exclusion_program_raw": "Procurement", "excluding_agency_raw": "EPA",
            "exclusion_type_raw": "Ineligible", "active_date_raw": "2025-06-01",
            "termination_date_raw": "2024-01-01", "creation_date_raw": "2025-06-01",
            "snapshot_date": "2026-11-25", "record_status_raw": "Active",
        },
    ], "sam_exclusion_id")
    sam_conn = SamExclConnector()
    sam_out = sam_conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"sam_exclusion_observations": sam_pin}))
    connector_engine._validate_connector_output_duckdb(
        sam_conn, sam_out, allowed_source_shas=frozenset(p.sha256 for p in sam_out.source_pins), allow_tier2_mint=True
    )
    _assert_no_open_held_anchor_collision(sam_out, "sam_excl")

    # 4. OIRA
    oira_pin = _pin_pq("oira", [{
        "meeting_id": "758923", "rin": "0910-AI80", "agency_code": "FDA",
        "agency_name": "Food and Drug Administration", "title": "Food Rule",
        "rule_stage": "Final Rule", "meeting_date": "2024-12-20", "meeting_status": "Completed",
        "requestor_organization": "Food Industry Association", "requestor_name": "Private", "url": "",
    }], "federal_agencies")
    oira_conn = OiraConnector()
    oira_out = oira_conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"oira_meetings": oira_pin}))
    connector_engine._validate_connector_output_duckdb(
        oira_conn, oira_out, allowed_source_shas=frozenset(p.sha256 for p in oira_out.source_pins), allow_tier2_mint=True
    )
    _assert_no_open_held_anchor_collision(oira_out, "oira")

    # 5. FEC Deep
    fec_pins = {
        "fec_lobbyist_registrations": _pin_pq("fec_lobbyist_registrations", [{
            "committee_id": "C00894600", "committee_name": "GOOD PAC",
            "is_lobbyist": True, "committee_id_status": "source_id_shape",
            "filed_date": date(2024, 4, 1), "source_cycle": 2024,
        }], "fec_committee"),
        "fec_registration_statements": _pin_pq("fec_registration_statements", [{
            "record_id": "1", "committee_id": "C00894600", "committee_name": "GOOD PAC",
            "affiliated_committee_name": "GOODLANDER ALLIANCE", "affiliation_status": "source_name_only",
            "filed_committee_type": "N", "filed_committee_designation": "D", "organization_type": "",
            "receipt_date": date(2024, 12, 30), "source_cycle": 2024, "committee_id_status": "source_id_shape",
        }], "fec_committee"),
    }
    fec_conn = FecDeepConnector()
    fec_out = fec_conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins=fec_pins))
    connector_engine._validate_connector_output_duckdb(
        fec_conn, fec_out, allowed_source_shas=frozenset(p.sha256 for p in fec_out.source_pins), allow_tier2_mint=True
    )
    _assert_no_open_held_anchor_collision(fec_out, "fec_deep")

    # 6. GSA IOLP
    gsa_pin = _pin_pq("gsa_leases", [{
        "location_code": "CT0286", "asset_name": "IRS WATERBURY", "installation_name": "N/A",
        "gsa_region": "1", "city": "WATERBURY", "state": "CT", "ownership": "leased",
        "asset_type": "BUILDING", "lease_number": "LCT00286",
        "lease_effective_date": date(2021, 8, 20), "lease_expiration_date": date(2031, 8, 19),
        "snapshot_date": date(2026, 11, 24), "source_record_id": "1",
    }], "federal_agencies")
    gsa_conn = GsaIolpConnector()
    gsa_out = gsa_conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"gsa_iolp_leases": gsa_pin}))
    connector_engine._validate_connector_output_duckdb(
        gsa_conn, gsa_out, allowed_source_shas=frozenset(p.sha256 for p in gsa_out.source_pins), allow_tier2_mint=True
    )
    _assert_no_open_held_anchor_collision(gsa_out, "gsa_iolp")

    # 7. ROR Rels (uses REAL installed RefSpec ror-id regex ^https://ror\.org/0...$!)
    ror_pin = _write_ror_zip_pin(
        tmp_path / "v2.16-2026-11-19-ror-data.zip",
        "v2.16-2026-11-19-ror-data.json",
        [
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
                "relationships": [],
            },
            {
                "id": "https://ror.org/0aaaa1111",
                "status": "active",
                "names": [{"value": "Cycle A", "types": ["ror_display"]}],
                "relationships": [{"type": "parent", "id": "https://ror.org/0bbbb2222"}],
            },
            {
                "id": "https://ror.org/0bbbb2222",
                "status": "active",
                "names": [{"value": "Cycle B", "types": ["ror_display"]}],
                "relationships": [{"type": "parent", "id": "https://ror.org/0aaaa1111"}],
            },
        ],
    )
    ror_conn = RorRelsConnector()
    ror_out = ror_conn.extract(ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"ror_data": ror_pin}))
    assert ror_out.rel_claim.num_rows == 1
    connector_engine._validate_connector_output_duckdb(
        ror_conn, ror_out, allowed_source_shas=frozenset(p.sha256 for p in ror_out.source_pins), allow_tier2_mint=True
    )
    _assert_no_open_held_anchor_collision(ror_out, "ror_rels")
