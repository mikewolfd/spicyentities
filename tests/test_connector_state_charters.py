"""Tests for Wave 4A StateChartersConnector, OpenDataFoundationEnclaveConnector, stream_4a.json, and Stage 1-4 run_connectors()."""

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
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import connector_engine, connector_spec, guards, ledger
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    ConnectorRegistrationError,
    EngineOptions,
    run_connectors,
)
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_connector_registration,
)
from spicyentities.connectors.state_charters import (
    RULING_AGENT_COLLISION,
    RULING_MANAGER_AMBIGUOUS,
    RULING_MANAGER_CYCLE,
    STATE_CHARTERS_ASSERTER,
    OpenDataFoundationEnclaveConnector,
    StateChartersConnector,
    is_strictly_corporate_manager,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.rulings import Ruling
from spicyentities.statutory_agent_stoplist import (
    StoplistLookup,
    write_stoplist_parquet,
)

AS_OF = date(2026, 12, 24)


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
        return {"queries": [], "rules": []}

    def execute_job(
        self,
        docspec_bin: str,
        limits: Any,
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: Any,
        input_digests: Any,
        spec_path: Path,
    ) -> dict[str, Any]:
        for out in job_spec["outputs"]:
            cols = out["settings"]["columns"]
            out_path = Path(out["path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(
                pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path
            )
        return {"status": "succeeded", "queries": []}

    def build_catalog(
        self,
        project_path: Path,
        *,
        metadata: Path,
        metadata_adapter: str,
        required_groups: tuple[str, ...],
        exports: tuple[str, ...],
        output: Path,
        current_selection: tuple[str, str],
        permitted_roots: tuple[Path, ...],
        docspec: str,
        docspec_limits: Any,
        docspec_evidence_dir: Path,
    ) -> Any:
        return ddk_build_catalog(
            project_path,
            metadata=metadata,
            metadata_adapter=metadata_adapter,
            required_groups=(),
            exports=exports,
            output=output,
            current_selection=current_selection,
            permitted_roots=permitted_roots,
        )


def _patch_stream_4a_registries(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "spicyentities"
        / "connectors"
        / "fragments"
        / "stream_4a.json"
    )
    frag = json.loads(frag_path.read_text(encoding="utf-8"))
    g = frag["guards"]

    new_sys_defs = {**guards.SYSTEM_DEFINITIONS, **g["system_definitions"]}
    new_sys_kinds = {
        **guards.SYSTEM_KINDS,
        **{
            spec["system"]: spec["entity_kind"]
            for spec in frag["refspec"]["definitions"].values()
        },
    }
    new_rel_types = {
        **guards.RELATIONSHIP_TYPES,
        **{
            rt: (tuple(pair[0]), tuple(pair[1]))
            for rt, pair in g["relationship_types"].items()
        },
    }
    new_asserters = {**guards.RELATIONSHIP_ASSERTERS, **g["relationship_asserters"]}
    new_aud_rules = {
        **guards.RELATIONSHIP_AUDIENCE_RULES,
        **{k: "PUBLIC_FEDERAL_RECORDS" for k in g["relationship_audience_rules"]},
    }
    new_rulings = {
        **connector_engine.RULINGS,
        **{
            rid: Ruling(int(r["section"]), str(r["disposition"]), str(r["text"]))
            for rid, r in frag["rulings"].items()
        },
    }
    new_patterns = {
        spec["system"]: spec["pattern"]
        for spec in frag["refspec"]["definitions"].values()
    }
    new_mults = {
        spec["system"]: spec["multiplicity"]
        for spec in frag["refspec"]["definitions"].values()
    }
    orig_pattern = guards.system_pattern
    orig_mult = guards.system_multiplicity

    def _patched_pattern(sys_name: str) -> str | None:
        if sys_name in new_patterns:
            return new_patterns[sys_name]
        return orig_pattern(sys_name)

    def _patched_mult(sys_name: str) -> str | None:
        if sys_name in new_mults:
            return new_mults[sys_name]
        return orig_mult(sys_name)

    def _patched_once() -> tuple[str, ...]:
        return tuple(
            sorted(s for s in new_sys_defs if _patched_mult(s) == "once_per_entity")
        )

    for mod in (guards, connector_engine, connector_spec):
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", new_sys_defs)
        if hasattr(mod, "SYSTEM_KINDS"):
            monkeypatch.setattr(mod, "SYSTEM_KINDS", new_sys_kinds)
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", new_rel_types)
        if hasattr(mod, "RELATIONSHIP_ASSERTERS"):
            monkeypatch.setattr(mod, "RELATIONSHIP_ASSERTERS", new_asserters)
        if hasattr(mod, "RELATIONSHIP_AUDIENCE_RULES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_AUDIENCE_RULES", new_aud_rules)
        if hasattr(mod, "system_pattern"):
            monkeypatch.setattr(mod, "system_pattern", _patched_pattern)
        if hasattr(mod, "system_multiplicity"):
            monkeypatch.setattr(mod, "system_multiplicity", _patched_mult)
        if hasattr(mod, "once_per_entity_systems"):
            monkeypatch.setattr(mod, "once_per_entity_systems", _patched_once)
    monkeypatch.setattr(connector_engine, "RULINGS", new_rulings)
    return frag


def _write_pin(
    path: Path, table: pa.Table, system: str = "state_charter"
) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope=f"test:{path.stem}",
    )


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


def _exec_datafusion_guard_in_duckdb(
    con: duckdb.DuckDBPyConnection, sql_query: str
) -> int:
    """Translate DataFusion `regexp_like` and `${object}` cleanly to DuckDB to execute fragment SQL guards live."""
    translated = sql_query.replace("regexp_like(", "regexp_matches(").replace(
        "${object}", "projected_relationships"
    )
    return int(con.execute(translated).fetchone()[0])


def _write_base_with_gleif_ra(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:aaaa111122223333",
                    "canonical_name": "Nutmeg Precision Holdings LLC",
                    "org_kind": "sam_entity",
                    "parent_org_id": None,
                    "state": "CT",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:bbbb111122223333",
                    "canonical_name": "Different Legal Name Corp",
                    "org_kind": "sam_entity",
                    "parent_org_id": None,
                    "state": "CT",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "YLQMY5SGNE55",
                    "person_id": None,
                    "org_id": "org:aaaa111122223333",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                # Exact Connecticut SOS GLEIF RA000600 match on 0001001!
                {
                    "entity_kind": "organization",
                    "source_system": "gleif_ra_entity",
                    "source_identifier": "RA000600|US-CT|0001001",
                    "person_id": None,
                    "org_id": "org:aaaa111122223333",
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "ZZZ999888777",
                    "person_id": None,
                    "org_id": "org:bbbb111122223333",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                # Name mismatch on RA000600|US-CT|0001002 -> MUST hold, NOT auto-corroborate!
                {
                    "entity_kind": "organization",
                    "source_system": "gleif_ra_entity",
                    "source_identifier": "RA000600|US-CT|0001002",
                    "person_id": None,
                    "org_id": "org:bbbb111122223333",
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                # Wrong RA code (RA000744 FDIC, NOT CT SOS RA000600!) -> MUST NOT corroborate!
                {
                    "entity_kind": "organization",
                    "source_system": "gleif_ra_entity",
                    "source_identifier": "RA000744|US-CT|0001003",
                    "person_id": None,
                    "org_id": "org:bbbb111122223333",
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ]
        ),
        ids_p,
    )
    return {"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p}


def test_corporate_manager_filter_strips_natural_persons() -> None:
    assert is_strictly_corporate_manager("Nutmeg Precision Holdings LLC") is True
    assert is_strictly_corporate_manager("Hartford Industrial Capital Group") is True
    assert is_strictly_corporate_manager("First National Bank of Connecticut") is True
    # Round-1 Blind Review P0-4 regression probes (zero AttributeError, zero natural-person leaks!):
    for person in (
        "Jane Doe",
        "Smith, John A.",
        "Robert M. Jones Jr.",
        "John Trust",
        "Mary Group",
        "Beacon Harbor Equity",
        "Mary Ann Bank",
        "Holdings, John",
        "Dr. Sarah Services",
        "Robert Services Jr.",
    ):
        assert is_strictly_corporate_manager(person) is False, person


def test_state_charters_connector_tier2_tarjan_scc_gleif_corroboration_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_4a_registries(monkeypatch)
    conn = StateChartersConnector()
    assert isinstance(conn, ConnectorSpec)
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []

    data_dir = tmp_path / "charters[4a]?ct"
    charters_tbl = pa.Table.from_pylist(
        [
            # Exact GLEIF RA000600 + name + active match -> positive judgement to SAM YLQMY5SGNE55!
            {
                "state_charter_id": "US-CT|0001001",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0001001",
                "legal_name": "Nutmeg Precision Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2019, 1, 10),
                "dissolution_date": None,
                "principal_address_norm": "120 CHARTER OAK AVE | HARTFORD | CT",
                "registered_agent_name_raw": "CT Corporation System",
                "registered_agent_name_norm": "CT CORPORATION SYSTEM",
                "registered_agent_address_norm": "67 BURNSIDE AVE | EAST HARTFORD | CT",
                "is_statutory_agent_name": True,
                "is_statutory_agent_address": True,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # Name mismatch on RA000600 -> held in review_queue (zero open_held_keys collision!)
            {
                "state_charter_id": "US-CT|0001002",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0001002",
                "legal_name": "Charter Operating Sub LLC",
                "status_norm": "active",
                "formation_date": date(2020, 5, 1),
                "dissolution_date": None,
                "principal_address_norm": "67 BURNSIDE AVE | EAST HARTFORD | CT",
                "registered_agent_name_raw": "CT Corporation System",
                "registered_agent_name_norm": "CT CORPORATION SYSTEM",
                "registered_agent_address_norm": "67 BURNSIDE AVE | EAST HARTFORD | CT",
                "is_statutory_agent_name": True,
                "is_statutory_agent_address": True,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # Cycle nodes: A <-> B (quarantined), plus acyclic inter-SCC bridge B -> C, and C <-> D (quarantined)!
            {
                "state_charter_id": "US-CT|0002001",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0002001",
                "legal_name": "Cycle Alpha Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2021, 1, 1),
                "dissolution_date": None,
                "principal_address_norm": "10 MAIN ST | HARTFORD | CT",
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "registered_agent_address_norm": None,
                "is_statutory_agent_name": False,
                "is_statutory_agent_address": False,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0002002",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0002002",
                "legal_name": "Cycle Beta Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2021, 1, 1),
                "dissolution_date": None,
                "principal_address_norm": "11 MAIN ST | HARTFORD | CT",
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "registered_agent_address_norm": None,
                "is_statutory_agent_name": False,
                "is_statutory_agent_address": False,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0002003",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0002003",
                "legal_name": "Cycle Gamma Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2021, 1, 1),
                "dissolution_date": None,
                "principal_address_norm": "12 MAIN ST | HARTFORD | CT",
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "registered_agent_address_norm": None,
                "is_statutory_agent_name": False,
                "is_statutory_agent_address": False,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0002004",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0002004",
                "legal_name": "Cycle Delta Holdings LLC",
                "status_norm": "active",
                "formation_date": date(2021, 1, 1),
                "dissolution_date": None,
                "principal_address_norm": "13 MAIN ST | HARTFORD | CT",
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "registered_agent_address_norm": None,
                "is_statutory_agent_name": False,
                "is_statutory_agent_address": False,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            # Two ambiguous active charters sharing the same name -> corporate manager link held!
            {
                "state_charter_id": "US-CT|0003001",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0003001",
                "legal_name": "Duplicate Manager Ventures LLC",
                "status_norm": "active",
                "formation_date": date(2022, 1, 1),
                "dissolution_date": None,
                "principal_address_norm": "20 MAIN ST | HARTFORD | CT",
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "registered_agent_address_norm": None,
                "is_statutory_agent_name": False,
                "is_statutory_agent_address": False,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0003002",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0003002",
                "legal_name": "Duplicate Manager Ventures LLC",
                "status_norm": "active",
                "formation_date": date(2022, 2, 1),
                "dissolution_date": None,
                "principal_address_norm": "21 MAIN ST | HARTFORD | CT",
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "registered_agent_address_norm": None,
                "is_statutory_agent_name": False,
                "is_statutory_agent_address": False,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
        ]
    )
    managers_tbl = pa.Table.from_pylist(
        [
            # Valid acyclic corporate manager: Nutmeg Precision Holdings (0001001) manages Charter Operating Sub (0001002)
            {
                "charter_id": "US-CT|0001002",
                "manager_name_raw": "Nutmeg Precision Holdings LLC",
                "manager_role_raw": "Managing Member",
                "manager_charter_id_optional": None,
                "source_locator_json": "{}",
            },
            # Natural person leaked into input -> MUST be stripped by defense-in-depth wall!
            {
                "charter_id": "US-CT|0001002",
                "manager_name_raw": "Jane Private Member",
                "manager_role_raw": "Member",
                "manager_charter_id_optional": None,
                "source_locator_json": "{}",
            },
            # Statutory registered agent listed as manager -> MUST be rejected by stoplist!
            {
                "charter_id": "US-CT|0001002",
                "manager_name_raw": "CT Corporation System",
                "manager_role_raw": "Agent",
                "manager_charter_id_optional": None,
                "source_locator_json": "{}",
            },
            # Ambiguous corporate manager matching 0003001 and 0003002 -> held in review_queue!
            {
                "charter_id": "US-CT|0001002",
                "manager_name_raw": "Duplicate Manager Ventures LLC",
                "manager_role_raw": "Manager",
                "manager_charter_id_optional": None,
                "source_locator_json": "{}",
            },
            # Tarjan SCC cycle 1: 0002001 <-> 0002002 (both edges quarantined!)
            {
                "charter_id": "US-CT|0002002",
                "manager_name_raw": "Cycle Alpha Holdings LLC",
                "manager_role_raw": "Manager",
                "manager_charter_id_optional": "US-CT|0002001",
                "source_locator_json": "{}",
            },
            {
                "charter_id": "US-CT|0002001",
                "manager_name_raw": "Cycle Beta Holdings LLC",
                "manager_role_raw": "Manager",
                "manager_charter_id_optional": "US-CT|0002002",
                "source_locator_json": "{}",
            },
            # Acyclic inter-SCC bridge: 0002002 -> 0002003 (MUST BE PRESERVED!)
            {
                "charter_id": "US-CT|0002003",
                "manager_name_raw": "Cycle Beta Holdings LLC",
                "manager_role_raw": "Managing Member",
                "manager_charter_id_optional": "US-CT|0002002",
                "source_locator_json": "{}",
            },
            # Tarjan SCC cycle 2: 0002003 <-> 0002004 (both edges quarantined!)
            {
                "charter_id": "US-CT|0002004",
                "manager_name_raw": "Cycle Gamma Holdings LLC",
                "manager_role_raw": "Manager",
                "manager_charter_id_optional": "US-CT|0002003",
                "source_locator_json": "{}",
            },
            {
                "charter_id": "US-CT|0002003",
                "manager_name_raw": "Cycle Delta Holdings LLC",
                "manager_role_raw": "Manager",
                "manager_charter_id_optional": "US-CT|0002004",
                "source_locator_json": "{}",
            },
        ]
    )
    stoplist_path = data_dir / "state_statutory_agent_stoplist.parquet"
    write_stoplist_parquet(StoplistLookup.default_seed_only(), stoplist_path)

    pins = {
        "state_business_charters": _write_pin(
            data_dir / "state_business_charters.parquet", charters_tbl
        ),
        "state_corporate_managers": _write_pin(
            data_dir / "state_corporate_managers.parquet", managers_tbl
        ),
        "state_statutory_agent_stoplist": ConnectorInputPin(
            system="state_charter",
            provenance="catalog",
            path=stoplist_path,
            sha256=sha256(stoplist_path.read_bytes()).hexdigest(),
            observed_at="2026-12-24T00:00:00Z",
            scope="test:stoplist",
        ),
    }

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_with_gleif_ra(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )

    # P0-1: Corroborated US-CT|0001001 attaches via id_claim onto Tier-1 sam:YLQMY5SGNE55 (ZERO duplicate entity_obs!),
    # while the 7 uncorroborated charters emit 100% Tier-2 ref_org (ZERO Tier-1, ZERO private individuals)!
    obs = out.entity_obs.to_pylist()
    assert len(obs) == 7
    assert "US-CT|0001001" not in {r["anchor_identifier"] for r in obs}
    assert all(r["mint_tier"] == "tier2_ref" for r in obs)
    assert all(r["entity_kind"] == "organization" for r in obs)
    assert all(r["role_or_kind"] == "state_registered_entity" for r in obs)
    # P0-2: Charter locators omit is_statutory_agent_* keys so benign locators never self-trigger guards!
    assert all("statutory_agent_address" not in r["evidence_locator"] for r in obs)

    id_claims = out.id_claim.to_pylist()
    assert len(id_claims) == 1
    assert id_claims[0]["anchor_system"] == "sam"
    assert id_claims[0]["anchor_identifier"] == "YLQMY5SGNE55"
    assert id_claims[0]["source_system"] == "state_charter"
    assert id_claims[0]["source_identifier"] == "US-CT|0001001"
    assert id_claims[0]["is_primary"] is False
    assert id_claims[0]["evidence_grade"] == "E2"

    # Relationships: ONLY acyclic 0001001 -> 0001002 AND acyclic inter-SCC bridge 0002002 -> 0002003!
    rels = {
        (r["subject_identifier"], r["object_identifier"]): r
        for r in out.rel_claim.to_pylist()
    }
    assert set(rels) == {
        ("US-CT|0001001", "US-CT|0001002"),
        ("US-CT|0002002", "US-CT|0002003"),
    }
    assert all(
        r["relationship_type"] == "state_corporate_manager_of" for r in rels.values()
    )
    assert all(r["asserted_by"] == STATE_CHARTERS_ASSERTER for r in rels.values())

    # Judgements & queue:
    # - 1 positive GLEIF RA000600 corroboration for US-CT|0001001 -> sam:YLQMY5SGNE55
    # - 1 held GLEIF mismatch (0001002)
    # - 1 held ambiguous manager (Duplicate Manager Ventures LLC)
    # - 4 held cyclic manager edges (A<->B and C<->D) with verdict_or_proposed='unsure' (P2-4)
    jq = out.judgement_or_queue.to_pylist()
    pos_j = [r for r in jq if r["record_kind"] == "judgement"]
    assert len(pos_j) == 1
    assert pos_j[0]["left_source_identifier"] == "US-CT|0001001"
    assert pos_j[0]["right_source_system"] == "sam"
    assert pos_j[0]["right_source_identifier"] == "YLQMY5SGNE55"
    assert pos_j[0]["evidence_grade"] == "E2"
    assert "statutory_agent_address" not in (pos_j[0]["rationale_or_detail"] or "")

    held_rows = [r for r in jq if r["record_kind"] == "review_queue"]
    held_rulings = [r["ruling"] for r in held_rows]
    assert held_rulings.count(RULING_AGENT_COLLISION) == 1
    assert held_rulings.count(RULING_MANAGER_AMBIGUOUS) == 1
    assert held_rulings.count(RULING_MANAGER_CYCLE) == 4
    assert all(
        r["verdict_or_proposed"] == "unsure"
        for r in held_rows
        if r["ruling"] == RULING_MANAGER_CYCLE
    )

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)

    # P2-1: allow_tier2_mint=False emits 0 entity_obs, attaches only corroborated GLEIF id_claim + judgement,
    # emits 0 dangling rel_claims referencing unminted charters, and passes DuckDB validation!
    out_nomint = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_with_gleif_ra(tmp_path / "base_nomint"),
            scratch_dir=tmp_path / "scratch_nomint",
            allow_tier2_mint=False,
            input_pins=pins,
        )
    )
    assert out_nomint.entity_obs.num_rows == 0
    assert out_nomint.id_claim.num_rows == 1
    assert out_nomint.rel_claim.num_rows == 0
    connector_engine._validate_connector_output_duckdb(
        conn,
        out_nomint,
        allowed_source_shas=frozenset(p.sha256 for p in out_nomint.source_pins),
        allow_tier2_mint=False,
    )
    _assert_no_open_held_collision(out_nomint)


def test_enclave_connector_refused_unless_include_enclave_sources_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_4a_registries(monkeypatch)
    enclave = OpenDataFoundationEnclaveConnector()
    assert isinstance(enclave, ConnectorSpec)
    assert enclave.export_tier == "enclave_only"

    # Registration fails closed by default
    violations = validate_connector_registration(enclave, include_enclave_sources=False)
    assert any("enclave_only" in v for v in violations)
    assert validate_connector_registration(enclave, include_enclave_sources=True) == []

    odf_pin = _write_pin(
        tmp_path / "odf_charters.parquet",
        pa.Table.from_pylist(
            [
                {
                    "state_charter_id": "US-DE|3728562",
                    "jurisdiction": "US-DE",
                    "legal_name": "Enclave Research Corp",
                    "status_norm": "active",
                }
            ]
        ),
    )

    with pytest.raises(PermissionError, match="enclave_only"):
        enclave.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s1",
                include_enclave_sources=False,
                input_pins={"odf_state_charters": odf_pin},
            )
        )

    out = enclave.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "s2",
            include_enclave_sources=True,
            allow_tier2_mint=True,
            input_pins={"odf_state_charters": odf_pin},
        )
    )
    obs = out.entity_obs.to_pylist()
    assert len(obs) == 1
    assert obs[0]["audience"] == "internal_evidence_only"
    assert obs[0]["mint_tier"] == "tier2_ref"
    connector_engine._validate_connector_output_duckdb(
        enclave,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )


def test_full_stage1_to_stage4_run_connectors_and_live_sql_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full Stage 1-4 integration test: GLEIF RA Tier-1 attachment (0 holds), 0 Tier-1 ledger rows, split SQL guards."""
    from dataclasses import replace

    frag = _patch_stream_4a_registries(monkeypatch)

    # 1. Build and freeze a real compact fixture catalog + ledger
    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    ledger_bytes_before = ledger_tail.read_bytes()
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    res = build_seed_release(
        tmp_path / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # P0-1/P0-2: Attach a real GLEIF RA000600 identifier onto an active publishable base Tier-1 org
    # so Stage 1-4 exercises real GLEIF corroboration -> id_claim + admitted positive judgement!
    probe_con = duckdb.connect(":memory:")
    try:
        probe_con.register(
            "orgs",
            probe_con.read_parquet(str(base.tables["linked/organizations"])),
        )
        probe_con.register(
            "ids",
            probe_con.read_parquet(str(base.tables["linked/entity-identifiers"])),
        )
        base_target_org, base_target_name, base_target_sys, base_target_id = (
            probe_con.execute(
                """
                SELECT o.org_id, o.canonical_name, i.source_system, i.source_identifier
                FROM orgs AS o
                JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
                WHERE o.status = 'active' AND o.audience = 'publishable' AND o.org_id LIKE 'org:%'
                ORDER BY o.org_id ASC
                LIMIT 1
                """
            ).fetchone()
        )
    finally:
        probe_con.close()

    base_ids_tbl = pq.read_table(base.tables["linked/entity-identifiers"])
    gleif_row = {
        "entity_kind": "organization",
        "source_system": "gleif_ra_entity",
        "source_identifier": "RA000600|US-CT|0008800",
        "person_id": None,
        "org_id": str(base_target_org),
        "is_primary": False,
        "valid_from": None,
        "valid_through": None,
        "audience": "publishable",
    }
    aug_ids_path = tmp_path / "augmented-entity-identifiers.parquet"
    pq.write_table(
        pa.concat_tables(
            [
                base_ids_tbl,
                pa.Table.from_pylist([gleif_row], schema=base_ids_tbl.schema),
            ]
        ),
        aug_ids_path,
    )
    base_with_gleif = replace(
        base,
        tables={**base.tables, "linked/entity-identifiers": aug_ids_path},
    )

    # 2. Prepare pinned CT charters (1 GLEIF-corroborated Tier-1 org + 2 Tier-2 ref_orgs) + corporate managers + stoplist
    in_dir = tmp_path / "inputs"
    charters_pin = _write_pin(
        in_dir / "state_business_charters.parquet",
        pa.Table.from_pylist(
            [
                {
                    "state_charter_id": "US-CT|0008800",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008800",
                    "legal_name": str(base_target_name),
                    "status_norm": "active",
                    "formation_date": date(2018, 1, 1),
                    "dissolution_date": None,
                    "principal_address_norm": "100 PEARL ST | HARTFORD | CT",
                    "registered_agent_name_raw": "CT Corporation System",
                    "registered_agent_name_norm": "CT CORPORATION SYSTEM",
                    "registered_agent_address_norm": "67 BURNSIDE AVE | EAST HARTFORD | CT",
                    "is_statutory_agent_name": True,
                    "is_statutory_agent_address": True,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                {
                    "state_charter_id": "US-CT|0008801",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008801",
                    "legal_name": "Hartford Parent Holdings LLC",
                    "status_norm": "active",
                    "formation_date": date(2019, 3, 1),
                    "dissolution_date": None,
                    "principal_address_norm": "100 PEARL ST | HARTFORD | CT",
                    "registered_agent_name_raw": "CT Corporation System",
                    "registered_agent_name_norm": "CT CORPORATION SYSTEM",
                    "registered_agent_address_norm": "67 BURNSIDE AVE | EAST HARTFORD | CT",
                    "is_statutory_agent_name": True,
                    "is_statutory_agent_address": True,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                {
                    "state_charter_id": "US-CT|0008802",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008802",
                    "legal_name": "Hartford Operating Sub LLC",
                    "status_norm": "active",
                    "formation_date": date(2020, 7, 15),
                    "dissolution_date": None,
                    "principal_address_norm": "100 PEARL ST | HARTFORD | CT",
                    "registered_agent_name_raw": "CT Corporation System",
                    "registered_agent_name_norm": "CT CORPORATION SYSTEM",
                    "registered_agent_address_norm": "67 BURNSIDE AVE | EAST HARTFORD | CT",
                    "is_statutory_agent_name": True,
                    "is_statutory_agent_address": True,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
            ]
        ),
    )
    managers_pin = _write_pin(
        in_dir / "state_corporate_managers.parquet",
        pa.Table.from_pylist(
            [
                {
                    "charter_id": "US-CT|0008802",
                    "manager_name_raw": "Hartford Parent Holdings LLC",
                    "manager_role_raw": "Managing Member",
                    "manager_charter_id_optional": None,
                    "source_locator_json": "{}",
                },
                {
                    "charter_id": "US-CT|0008802",
                    "manager_name_raw": "Alice Private Individual",
                    "manager_role_raw": "Member",
                    "manager_charter_id_optional": None,
                    "source_locator_json": "{}",
                },
            ]
        ),
    )
    stoplist_path = in_dir / "state_statutory_agent_stoplist.parquet"
    write_stoplist_parquet(StoplistLookup.default_seed_only(), stoplist_path)
    stoplist_pin = ConnectorInputPin(
        system="state_charter",
        provenance="catalog",
        path=stoplist_path,
        sha256=sha256(stoplist_path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope="test:stoplist",
    )

    # Confirm enclave connector is refused by run_connectors when include_enclave_sources=False!
    with pytest.raises(ConnectorRegistrationError, match="enclave_only"):
        run_connectors(
            base_with_gleif,
            [OpenDataFoundationEnclaveConnector()],
            output_dir=tmp_path / "enclave-refused",
            ledger=ledger_tail,
            options=EngineOptions(
                as_of=AS_OF,
                include_enclave_sources=False,
                allow_tier2_mint=True,
                input_pins={"odf_state_charters": charters_pin},
            ),
        )

    # 3. Execute full Stage 1-4 run_connectors() with StateChartersConnector!
    stage_dir = tmp_path / "stage4-out"
    result = run_connectors(
        base_with_gleif,
        [StateChartersConnector()],
        output_dir=stage_dir,
        ledger=ledger_tail,
        options=EngineOptions(
            as_of=AS_OF,
            allow_tier2_mint=True,
            input_pins={
                "state_business_charters": charters_pin,
                "state_corporate_managers": managers_pin,
                "state_statutory_agent_stoplist": stoplist_pin,
            },
        ),
    )

    # Verify ZERO Tier-1 ledger mutations (ledger tail bytes untouched!)
    assert ledger_tail.read_bytes() == ledger_bytes_before

    # Verify US-CT|0008800 attached directly onto Tier-1 base_target_org (0 duplicate ref_org, 0 identifier-conflict holds,
    # 1 admitted E2 positive judgement!), while uncorroborated 0008801 & 0008802 minted strictly as Tier-2 ref_org!
    exp_parent = ledger.mint_reference_id(
        "organization", "state_charter", "US-CT|0008801"
    )
    exp_sub = ledger.mint_reference_id("organization", "state_charter", "US-CT|0008802")

    tdir = result.tables_dir
    sql_guards = {g["name"]: g for g in frag["guards"]["sql_guards"]}
    assert set(sql_guards) == {
        "guard:no-registered-agent-merge",
        "guard:state-charter-no-private-individuals",
        "guard:state-charter-no-private-individuals-relationships",
    }
    assert (
        sql_guards["guard:no-registered-agent-merge"]["target"]
        == "answers/entity-resolution"
    )
    assert (
        sql_guards["guard:state-charter-no-private-individuals"]["target"]
        == "answers/entity-resolution"
    )
    assert (
        sql_guards["guard:state-charter-no-private-individuals-relationships"]["target"]
        == "answers/projected-relationships"
    )
    assert (
        "review_queue"
        not in sql_guards["guard:state-charter-no-private-individuals-relationships"][
            "query"
        ]
    )

    # 4A. Isolated seed-materialize DuckDB connection (entity_identifiers, entity_redirects, entity_judgements, review_queue)
    mat_con = duckdb.connect(":memory:")
    try:
        mat_con.register(
            "entity_identifiers",
            mat_con.read_parquet(str(tdir / "linked/entity-identifiers.parquet")),
        )
        mat_con.register(
            "entity_judgements",
            mat_con.read_parquet(str(tdir / "linked/entity-judgements.parquet")),
        )
        mat_con.register(
            "review_queue",
            mat_con.read_parquet(str(tdir / "linked/review-queue.parquet")),
        )
        mat_con.register(
            "entity_redirects",
            mat_con.read_parquet(str(tdir / "linked/entity-redirects.parquet")),
        )

        sc_ids = dict(
            mat_con.execute(
                "SELECT source_identifier, org_id FROM entity_identifiers WHERE source_system = 'state_charter'"
            ).fetchall()
        )
        assert sc_ids == {
            "US-CT|0008800": str(base_target_org),
            "US-CT|0008801": exp_parent,
            "US-CT|0008802": exp_sub,
        }
        # P0-1: 0 identifier-conflict holds & 1 admitted positive judgement!
        conflict_holds = mat_con.execute(
            """
            SELECT COUNT(*) FROM review_queue
            WHERE left_source_system = 'state_charter'
               OR right_source_system = 'state_charter'
               OR category = 'identifier-conflict'
            """
        ).fetchone()[0]
        assert conflict_holds == 0
        admitted_pos = mat_con.execute(
            """
            SELECT COUNT(*) FROM entity_judgements
            WHERE judgement = 'positive'
              AND retracted_at IS NULL
              AND (
                (left_source_system = 'state_charter'
                 AND left_source_identifier = 'US-CT|0008800'
                 AND right_source_system = ?
                 AND right_source_identifier = ?)
                OR
                (right_source_system = 'state_charter'
                 AND right_source_identifier = 'US-CT|0008800'
                 AND left_source_system = ?
                 AND left_source_identifier = ?)
              )
            """,
            [
                str(base_target_sys),
                str(base_target_id),
                str(base_target_sys),
                str(base_target_id),
            ],
        ).fetchone()[0]
        assert admitted_pos == 1

        # P0-2 + P0-3: Both answers/entity-resolution guards pass with 0 violations on real GLEIF positive judgement!
        for name in (
            "guard:no-registered-agent-merge",
            "guard:state-charter-no-private-individuals",
        ):
            spec = sql_guards[name]
            assert spec["mustBe"] == 0 and "regexp_full_match" not in spec["query"]
            assert _exec_datafusion_guard_in_duckdb(mat_con, spec["query"]) == 0

        # Negative probe P0-2: catches registered_agent_only, is_statutory_agent_address":true, AND single-locator E4!
        mat_con.execute(
            "CREATE TABLE bad_judgements AS SELECT * FROM entity_judgements"
        )
        mat_con.execute(
            """
            INSERT INTO bad_judgements VALUES
              ('jdg-bad-ra-1', 'organization', 'state_charter', 'US-CT|0008801',
               'state_charter', 'US-CT|0008802', 'positive', 'E4',
               'registered-agent-matcher@1.0', 'test', TIMESTAMP '2026-12-24 00:00:00',
               NULL, 'matched via registered_agent_only at 67 BURNSIDE AVE', 'publishable'),
              ('jdg-bad-ra-2', 'organization', 'state_charter', 'US-CT|0008801',
               'state_charter', 'US-CT|0008802', 'positive', 'E3',
               'custom@1.0', 'test', TIMESTAMP '2026-12-24 00:00:00',
               NULL, '{"is_statutory_agent_address":true}', 'publishable'),
              ('jdg-bad-ra-3', 'organization', 'state_charter', 'US-CT|0008801',
               'state_charter', 'US-CT|0008802', 'positive', 'E4',
               'custom@1.0', 'test', TIMESTAMP '2026-12-24 00:00:00',
               NULL, 'single locator only locators=[only_one]', 'publishable')
            """
        )
        mat_con.unregister("entity_judgements")
        mat_con.execute("CREATE VIEW entity_judgements AS SELECT * FROM bad_judgements")
        assert (
            _exec_datafusion_guard_in_duckdb(
                mat_con, sql_guards["guard:no-registered-agent-merge"]["query"]
            )
            == 3
        )

        # Negative probe P0-3: injected rekinded redirect ref_org -> person:... is caught!
        mat_con.execute("CREATE TABLE bad_redirects AS SELECT * FROM entity_redirects")
        mat_con.execute(
            """
            INSERT INTO bad_redirects (entity_kind, superseded_id, current_id, reason, since)
            VALUES ('organization', ?, 'person:1234567890abcdef', 'rekinded', DATE '2026-12-24')
            """,
            [exp_parent],
        )
        mat_con.unregister("entity_redirects")
        mat_con.execute("CREATE VIEW entity_redirects AS SELECT * FROM bad_redirects")
        assert (
            _exec_datafusion_guard_in_duckdb(
                mat_con,
                sql_guards["guard:state-charter-no-private-individuals"]["query"],
            )
            == 1
        )
    finally:
        mat_con.close()

    # 4B. Isolated seed-projections DuckDB connection (ZERO review_queue table bound!)
    proj_con = duckdb.connect(":memory:")
    try:
        proj_con.register(
            "entity_identifiers",
            proj_con.read_parquet(str(tdir / "linked/entity-identifiers.parquet")),
        )
        proj_con.register(
            "entity_redirects",
            proj_con.read_parquet(str(tdir / "linked/entity-redirects.parquet")),
        )
        proj_con.register(
            "entity_relationships",
            proj_con.read_parquet(str(tdir / "linked/entity-relationships.parquet")),
        )
        proj_con.execute(
            """
            CREATE VIEW projected_relationships AS
            SELECT
                e.relationship_type,
                e.subject_kind,
                e.subject_system,
                e.subject_identifier,
                COALESCE(sr.current_id, si.org_id, si.person_id) AS subject_entity_id,
                e.object_kind,
                e.object_system,
                e.object_identifier,
                COALESCE(orr.current_id, oi.org_id, oi.person_id) AS object_entity_id,
                e.asserted_by,
                e.audience
            FROM entity_relationships AS e
            LEFT JOIN entity_identifiers AS si
              ON si.source_system = e.subject_system AND si.source_identifier = e.subject_identifier
            LEFT JOIN entity_redirects AS sr ON sr.superseded_id = COALESCE(si.org_id, si.person_id)
            LEFT JOIN entity_identifiers AS oi
              ON oi.source_system = e.object_system AND oi.source_identifier = e.object_identifier
            LEFT JOIN entity_redirects AS orr ON orr.superseded_id = COALESCE(oi.org_id, oi.person_id)
            """
        )

        # Clean corporate manager edge passes in seed-projections without review_queue!
        mgr_edges = proj_con.execute(
            """
            SELECT subject_identifier, object_identifier, audience
            FROM entity_relationships
            WHERE relationship_type = 'state_corporate_manager_of'
            """
        ).fetchall()
        assert mgr_edges == [("US-CT|0008801", "US-CT|0008802", "publishable")]

        rel_guard_sql = sql_guards[
            "guard:state-charter-no-private-individuals-relationships"
        ]["query"]
        assert "regexp_full_match" not in rel_guard_sql
        assert _exec_datafusion_guard_in_duckdb(proj_con, rel_guard_sql) == 0

        # Negative probe 1 (P0-3): rekinded ref_org -> person:... caught in BOTH entity_relationships AND projected_relationships!
        proj_con.execute("CREATE TABLE bad_redirects AS SELECT * FROM entity_redirects")
        proj_con.execute(
            """
            INSERT INTO bad_redirects (entity_kind, superseded_id, current_id, reason, since)
            VALUES ('organization', ?, 'person:1234567890abcdef', 'rekinded', DATE '2026-12-24')
            """,
            [exp_parent],
        )
        proj_con.unregister("entity_redirects")
        proj_con.execute("CREATE VIEW entity_redirects AS SELECT * FROM bad_redirects")
        assert _exec_datafusion_guard_in_duckdb(proj_con, rel_guard_sql) == 2

        # Negative probe 2 (P0-3): multi-asserter projected_relationships row with person:* subject caught!
        proj_con.execute("DELETE FROM bad_redirects")
        proj_con.execute("DROP VIEW projected_relationships")
        proj_con.execute(
            """
            CREATE TABLE projected_relationships AS
            SELECT
                'state_corporate_manager_of' AS relationship_type,
                'organization' AS subject_kind,
                'sam' AS subject_system,
                'YLQMY5SGNE55' AS subject_identifier,
                'person:1234567890abcdef' AS subject_entity_id,
                'organization' AS object_kind,
                'sam' AS object_system,
                'ZZZ999888777' AS object_identifier,
                'org:aaaa111122223333' AS object_entity_id,
                'other:src,state-charter:corporate-officers' AS asserted_by,
                'publishable' AS audience
            """
        )
        assert _exec_datafusion_guard_in_duckdb(proj_con, rel_guard_sql) == 1
    finally:
        proj_con.close()


def test_state_charters_coerces_synthetic_0001_placeholder_dates_to_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1 regression: CT synthetic placeholder dates (< 1700-01-01, e.g. 0001-01-01) never leak into valid_from or obs dates."""
    _patch_stream_4a_registries(monkeypatch)
    conn = StateChartersConnector()

    charters_pin = _write_pin(
        tmp_path / "ct_placeholder_dates.parquet",
        pa.Table.from_pylist(
            [
                # 1. GLEIF-corroborated charter with synthetic 0001-01-01 formation_date -> id_claim.valid_from MUST be None!
                {
                    "state_charter_id": "US-CT|0001001",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0001001",
                    "legal_name": "Nutmeg Precision Holdings LLC",
                    "status_norm": "active",
                    "formation_date": date(1, 1, 1),
                    "dissolution_date": None,
                    "principal_address_norm": "120 CHARTER OAK AVE | HARTFORD | CT",
                    "registered_agent_name_raw": None,
                    "registered_agent_name_norm": None,
                    "registered_agent_address_norm": None,
                    "is_statutory_agent_name": False,
                    "is_statutory_agent_address": False,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                # 2. Corporate-managed charter with 0001-01-01 formation_date AND 0001-01-01 release_date -> falls back to AS_OF!
                {
                    "state_charter_id": "US-CT|2805344",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "2805344",
                    "legal_name": "Connecticut Placeholder Date LLC",
                    "status_norm": "active",
                    "formation_date": date(1, 1, 1),
                    "dissolution_date": None,
                    "principal_address_norm": "10 MAIN ST | HARTFORD | CT",
                    "registered_agent_name_raw": None,
                    "registered_agent_name_norm": None,
                    "registered_agent_address_norm": None,
                    "is_statutory_agent_name": False,
                    "is_statutory_agent_address": False,
                    "release_date": date(1, 1, 1),
                    "source_locator_json": "{}",
                },
                # 3. Valid pre-1800 historic charter (1792-05-01) -> preserved verbatim!
                {
                    "state_charter_id": "US-CT|0009999",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0009999",
                    "legal_name": "Hartford Historic Bank Corp",
                    "status_norm": "active",
                    "formation_date": date(1792, 5, 1),
                    "dissolution_date": None,
                    "principal_address_norm": "1 HISTORIC SQ | HARTFORD | CT",
                    "registered_agent_name_raw": None,
                    "registered_agent_name_norm": None,
                    "registered_agent_address_norm": None,
                    "is_statutory_agent_name": False,
                    "is_statutory_agent_address": False,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
            ]
        ),
    )
    managers_pin = _write_pin(
        tmp_path / "ct_placeholder_managers.parquet",
        pa.Table.from_pylist(
            [
                {
                    "charter_id": "US-CT|2805344",
                    "manager_name_raw": "Nutmeg Precision Holdings LLC",
                    "manager_role_raw": "Managing Member",
                    "manager_charter_id_optional": None,
                    "source_locator_json": "{}",
                },
                {
                    "charter_id": "US-CT|0009999",
                    "manager_name_raw": "Nutmeg Precision Holdings LLC",
                    "manager_role_raw": "Managing Member",
                    "manager_charter_id_optional": None,
                    "source_locator_json": "{}",
                },
            ]
        ),
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_with_gleif_ra(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            allow_tier2_mint=True,
            input_pins={
                "state_business_charters": charters_pin,
                "state_corporate_managers": managers_pin,
            },
        )
    )

    id_claims = out.id_claim.to_pylist()
    assert len(id_claims) == 1
    assert id_claims[0]["source_identifier"] == "US-CT|0001001"
    assert id_claims[0]["valid_from"] is None

    rels = {r["object_identifier"]: r for r in out.rel_claim.to_pylist()}
    assert rels["US-CT|2805344"]["valid_from"] == AS_OF
    assert rels["US-CT|2805344"]["first_observed_on"] == AS_OF
    assert rels["US-CT|2805344"]["last_observed_on"] == AS_OF
    assert rels["US-CT|0009999"]["valid_from"] == date(1792, 5, 1)

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_state_charters_default_backward_compat_ring1_mode_unchanged() -> None:
    """Default StateChartersConnector keeps linked_only_ring1=False and ring2_export_dir=None."""
    conn = StateChartersConnector()
    assert conn.linked_only_ring1 is False
    assert conn.ring2_export_dir is None

