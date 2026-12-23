"""Unit & engine validation tests for Wave 3D CISA .gov connector (connectors/cisa_gov.py)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, connector_spec, guards, ledger
from spicyentities.connector_spec import (
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
)
from spicyentities.connectors.cisa_gov import (
    CISA_CANONICAL_ORG_ID,
    CISA_FH_ANCHOR,
    CISA_GOV_METHOD_VERSION,
    CisaGovConnector,
    assert_cisa_no_dhs_fr_227,
)
from spicyentities.rulings import Ruling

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


def _patch_stream_3d_registries(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "spicyentities"
        / "connectors"
        / "fragments"
        / "stream_3d.json"
    )
    frag = json.loads(frag_path.read_text(encoding="utf-8"))
    g = frag["guards"]

    new_sys_defs = {**guards.SYSTEM_DEFINITIONS, **g["system_definitions"]}
    new_local_grammars = {**guards.LOCAL_GRAMMARS, **g["local_grammars"]}
    new_sys_kinds = {
        **guards.SYSTEM_KINDS,
        **{spec["system"]: spec["entity_kind"] for spec in frag["refspec"]["definitions"].values()},
        **g["local_system_kinds"],
    }
    new_non_merge = tuple(dict.fromkeys((*guards.NON_MERGE_KEY_SYSTEMS, *g["non_merge_key_systems_add"])))
    new_roles = tuple(dict.fromkeys((*guards.PERSON_PRIMARY_ROLES, *g["person_primary_roles_add"])))
    new_rel_types = {
        **guards.RELATIONSHIP_TYPES,
        **{rt: (tuple(pair[0]), tuple(pair[1])) for rt, pair in g["relationship_types"].items()},
    }
    new_asserters = {**guards.RELATIONSHIP_ASSERTERS, **g["relationship_asserters"]}
    new_aud_rules = {**guards.RELATIONSHIP_AUDIENCE_RULES, **{k: "PUBLIC_FEDERAL_RECORDS" for k in g["relationship_audience_rules"]}}
    new_rulings = {
        **connector_engine.RULINGS,
        **{rid: Ruling(int(r["section"]), str(r["disposition"]), str(r["text"])) for rid, r in frag["rulings"].items()},
    }
    new_patterns = {
        **{spec["system"]: spec["pattern"] for spec in frag["refspec"]["definitions"].values()},
        **g["local_grammars"],
    }
    new_mults = {spec["system"]: spec["multiplicity"] for spec in frag["refspec"]["definitions"].values()}
    orig_pattern = guards.system_pattern
    orig_mult = guards.system_multiplicity

    def _patched_pattern(sys_name: str) -> str | None:
        if sys_name in new_patterns:
            return new_patterns[sys_name]
        return orig_pattern(sys_name)

    def _patched_mult(sys_name: str) -> str | None:
        if sys_name in new_mults:
            return new_mults[sys_name]
        if sys_name in g["local_grammars"]:
            return None
        return orig_mult(sys_name)

    def _patched_once() -> tuple[str, ...]:
        return tuple(sorted(s for s in new_sys_defs if _patched_mult(s) == "once_per_entity"))

    for mod in (guards, connector_engine, connector_spec):
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", new_sys_defs)
        if hasattr(mod, "SYSTEM_KINDS"):
            monkeypatch.setattr(mod, "SYSTEM_KINDS", new_sys_kinds)
        if hasattr(mod, "NON_MERGE_KEY_SYSTEMS"):
            monkeypatch.setattr(mod, "NON_MERGE_KEY_SYSTEMS", new_non_merge)
        if hasattr(mod, "PERSON_PRIMARY_ROLES"):
            monkeypatch.setattr(mod, "PERSON_PRIMARY_ROLES", new_roles)
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", new_rel_types)
        if hasattr(mod, "RELATIONSHIP_ASSERTERS"):
            monkeypatch.setattr(mod, "RELATIONSHIP_ASSERTERS", new_asserters)
        if hasattr(mod, "RELATIONSHIP_AUDIENCE_RULES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_AUDIENCE_RULES", new_aud_rules)
        if hasattr(mod, "LOCAL_GRAMMARS"):
            monkeypatch.setattr(mod, "LOCAL_GRAMMARS", new_local_grammars)
        if hasattr(mod, "system_pattern"):
            monkeypatch.setattr(mod, "system_pattern", _patched_pattern)
        if hasattr(mod, "system_multiplicity"):
            monkeypatch.setattr(mod, "system_multiplicity", _patched_mult)
        if hasattr(mod, "once_per_entity_systems"):
            monkeypatch.setattr(mod, "once_per_entity_systems", _patched_once)
    monkeypatch.setattr(connector_engine, "RULINGS", new_rulings)
    assert hasattr(ledger, "mint_reference_id")
    return frag


def _assert_no_open_held_collision(out: Any) -> None:
    con = duckdb.connect(":memory:")
    try:
        con.register("c_obs", out.entity_obs)
        con.register("c_id", out.id_claim)
        con.register("c_lbl", out.label_claim)
        con.register("c_jq", out.judgement_or_queue)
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
        for tbl in ("c_obs", "c_id", "c_lbl"):
            hits = con.execute(
                held_cte
                + f"""
                SELECT COUNT(*) FROM {tbl} AS t
                JOIN open_held_keys AS h
                  ON h.entity_kind = t.entity_kind
                 AND h.source_system = t.anchor_system
                 AND h.source_identifier = t.anchor_identifier
                """
            ).fetchone()[0]
            assert hits == 0, f"{tbl} collided with open_held_keys ({hits} row(s))"
    finally:
        con.close()


def _write_base_cisa_and_agencies(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist([
            {
                "org_id": CISA_CANONICAL_ORG_ID,
                "canonical_name": "Cybersecurity and Infrastructure Security Agency",
                "org_kind": "federal_agency",
                "parent_org_id": "org:dhs0000000000001",
                "state": "VA",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            },
            {
                "org_id": "org:dhs0000000000001",
                "canonical_name": "Department of Homeland Security",
                "org_kind": "federal_agency",
                "parent_org_id": None,
                "state": "DC",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            },
            {
                "org_id": "org:epa0000000000001",
                "canonical_name": "Environmental Protection Agency",
                "org_kind": "federal_agency",
                "parent_org_id": None,
                "state": "DC",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            },
        ]),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist([
            {
                "entity_kind": "organization",
                "source_system": "federal_hierarchy_org",
                "source_identifier": "500044551",
                "person_id": None,
                "org_id": CISA_CANONICAL_ORG_ID,
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "regulations_gov_agency",
                "source_identifier": "CISA",
                "person_id": None,
                "org_id": CISA_CANONICAL_ORG_ID,
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "federal_agencies",
                "source_identifier": "homeland-security-department",
                "person_id": None,
                "org_id": "org:dhs0000000000001",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "federal_register_agency",
                "source_identifier": "227",
                "person_id": None,
                "org_id": "org:dhs0000000000001",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "federal_agencies",
                "source_identifier": "environmental-protection-agency",
                "person_id": None,
                "org_id": "org:epa0000000000001",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
        ]),
        ids_p,
    )
    return {"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p}


def test_cisa_gov_ss_dr3d_guard_state_local_tier2_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_3d_registries(monkeypatch)
    conn = CisaGovConnector()
    assert isinstance(conn, ConnectorSpec)

    data_dir = tmp_path / "cisa[2026]?slice"
    pin = _write_pin(
        data_dir / "cisa_dotgov_domains.parquet",
        pa.Table.from_pylist([
            {
                "domain_name": "cisa.gov",
                "domain_status": "exact",
                "domain_type_raw": "Federal - Executive",
                "domain_type_group": "federal_executive",
                "agency": "Department of Homeland Security",
                "organization_name": "Cybersecurity and Infrastructure Security Agency",
                "city": "Arlington",
                "state": "VA",
                "has_security_contact_email": True,
                "observed_at": "2026-12-23T12:00:00Z",
                "source_locator_json": "{}",
            },
            {
                "domain_name": "dhs.gov",
                "domain_status": "exact",
                "domain_type_raw": "Federal - Executive",
                "domain_type_group": "federal_executive",
                "agency": "Department of Homeland Security",
                "organization_name": "Department of Homeland Security",
                "city": "Washington",
                "state": "DC",
                "has_security_contact_email": True,
                "observed_at": "2026-12-23T12:00:00Z",
                "source_locator_json": "{}",
            },
            {
                "domain_name": "mysteryfederalboard.gov",
                "domain_status": "exact",
                "domain_type_raw": "Federal - Executive",
                "domain_type_group": "federal_executive",
                "agency": "Unmapped Commission",
                "organization_name": "Unmapped Commission",
                "city": "Washington",
                "state": "DC",
                "has_security_contact_email": False,
                "observed_at": "2026-12-23T12:00:00Z",
                "source_locator_json": "{}",
            },
            {
                "domain_name": "austintexas.gov",
                "domain_status": "exact",
                "domain_type_raw": "City",
                "domain_type_group": "city",
                "agency": "Non-Federal Agency",
                "organization_name": "City of Austin",
                "city": "Austin",
                "state": "TX",
                "has_security_contact_email": True,
                "observed_at": "2026-12-23T12:00:00Z",
                "source_locator_json": "{}",
            },
        ]),
        "dotgov_domain",
    )

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=_write_base_cisa_and_agencies(tmp_path / "base"),
        scratch_dir=tmp_path / "scratch",
        input_pins={"cisa_dotgov_domains": pin},
    )
    out = conn.extract(ctx)

    # 1. Verify cisa.gov attaches STRICTLY to CISA federal_hierarchy_org:500044551, NEVER DHS!
    claims_by_domain = {r["source_identifier"]: r for r in out.id_claim.to_pylist()}
    assert claims_by_domain["cisa.gov"]["anchor_system"] == CISA_FH_ANCHOR[0]
    assert claims_by_domain["cisa.gov"]["anchor_identifier"] == CISA_FH_ANCHOR[1]
    assert claims_by_domain["cisa.gov"]["is_primary"] is False
    # DHS domain still cleanly resolves to DHS without contaminating CISA!
    assert claims_by_domain["dhs.gov"]["anchor_system"] == "federal_agencies"
    assert claims_by_domain["dhs.gov"]["anchor_identifier"] == "homeland-security-department"

    # 2. State/local domain emits as Tier-2 ref_org (state_or_local_government) anchored on cisa_dotgov_org!
    obs = out.entity_obs.to_pylist()
    assert len(obs) == 1
    assert obs[0]["anchor_system"] == "cisa_dotgov_org"
    assert obs[0]["anchor_identifier"] == "dotgov:austintexas.gov"
    assert obs[0]["role_or_kind"] == "state_or_local_government"
    assert obs[0]["mint_tier"] == "tier2_ref"
    assert claims_by_domain["austintexas.gov"]["anchor_system"] == "cisa_dotgov_org"
    assert claims_by_domain["austintexas.gov"]["is_primary"] is False

    # 3. Unmapped federal domain held in review_queue via org_mention handle.
    q_rows = out.judgement_or_queue.to_pylist()
    assert len(q_rows) == 1
    assert q_rows[0]["ruling"] == "cisa-federal-unmapped-held"

    # 4. Passes connector_engine._validate_connector_output_duckdb() WITH NON_MERGE_KEY_SYSTEMS enabled + zero open_held_keys collision!
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_cisa_ss_dr3d_self_guard_blocks_dhs_227_attachment() -> None:
    bad_claim = pa.Table.from_pylist(
        [
            {
                "entity_kind": "organization",
                "anchor_system": "federal_hierarchy_org",
                "anchor_identifier": "500044551",
                "source_system": "federal_register_agency",
                "source_identifier": "227",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E2",
                "method_version": CISA_GOV_METHOD_VERSION,
                "source_sha256": "a" * 64,
                "evidence_locator": "test#1",
            }
        ],
        schema=ID_CLAIM_SCHEMA,
    )
    with pytest.raises(ValueError, match="guard:cisa-no-dhs-fr-227"):
        assert_cisa_no_dhs_fr_227(bad_claim, JUDGEMENT_OR_QUEUE_SCHEMA.empty_table())

    bad_domain_target = pa.Table.from_pylist(
        [
            {
                "entity_kind": "organization",
                "anchor_system": "federal_agencies",
                "anchor_identifier": "homeland-security-department",
                "source_system": "dotgov_domain",
                "source_identifier": "cisa.gov",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E2",
                "method_version": CISA_GOV_METHOD_VERSION,
                "source_sha256": "a" * 64,
                "evidence_locator": "test#2",
            }
        ],
        schema=ID_CLAIM_SCHEMA,
    )
    with pytest.raises(ValueError, match="guard:cisa-no-dhs-fr-227"):
        assert_cisa_no_dhs_fr_227(bad_domain_target, JUDGEMENT_OR_QUEUE_SCHEMA.empty_table())


def test_cisa_gov_refuses_security_contact_email_column(tmp_path: Path) -> None:
    pin = _write_pin(
        tmp_path / "bad.parquet",
        pa.Table.from_pylist([
            {
                "domain_name": "cisa.gov",
                "domain_type_raw": "Federal - Executive",
                "domain_type_group": "federal_executive",
                "agency": "DHS",
                "organization_name": "CISA",
                "city": "Arlington",
                "state": "VA",
                "security_contact_email": "leak@cisa.dhs.gov",
                "observed_at": "2026-12-23T12:00:00Z",
                "source_locator_json": "{}",
            }
        ]),
        "dotgov_domain",
    )
    with pytest.raises(ValueError, match="security_contact_email"):
        CisaGovConnector().extract(
            ConnectorContext(as_of=AS_OF, base_tables={}, scratch_dir=tmp_path, input_pins={"cisa_dotgov_domains": pin})
        )
