"""Tests for Wave 3B GleifRrConnector, stream_3b.json, DuckDB validator, and full Stage 1-4 run_connectors()."""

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

from spicyentities import connector_engine, connector_spec
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
)
from spicyentities.connectors.gleif_rr import (
    FDIC_GLEIF_RA_CODE,
    RULING_PARENT_CYCLE_HELD,
    RULING_STATUS_HELD,
    RULING_UNCORROBORATED_HELD,
    SEC_EDGAR_GLEIF_RA_CODE,
    GleifRrConnector,
    _extract_state_2,
    _load_base_state,
    format_gleif_ra_entity,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.rulings import Ruling

AS_OF = date(2026, 12, 23)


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


def _patch_stream_3b_registries(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "spicyentities"
        / "connectors"
        / "fragments"
        / "stream_3b.json"
    )
    frag = json.loads(frag_path.read_text(encoding="utf-8"))

    new_sys_defs = {
        **connector_engine.SYSTEM_DEFINITIONS,
        **frag["guards"]["system_definitions"],
    }
    new_sys_kinds = {
        **connector_engine.SYSTEM_KINDS,
        **{
            spec["system"]: spec["entity_kind"]
            for spec in frag["refspec"]["definitions"].values()
        },
        "pudl_ex21_sub": "organization",
    }
    new_rel_types = {
        **connector_engine.RELATIONSHIP_TYPES,
        **{
            rt: (tuple(pair[0]), tuple(pair[1]))
            for rt, pair in frag["guards"]["relationship_types"].items()
        },
    }
    new_asserters = {
        **connector_engine.RELATIONSHIP_ASSERTERS,
        **frag["guards"]["relationship_asserters"],
    }
    new_loc_ns = {
        **connector_engine.LOCATOR_NAMESPACES,
        **frag["guards"]["locator_namespaces"],
    }
    new_aud_rules = {
        **connector_engine.RELATIONSHIP_AUDIENCE_RULES,
        **frag["guards"]["relationship_audience_rules"],
    }
    new_rulings = {
        **connector_engine.RULINGS,
        **{
            rid: Ruling(int(r["section"]), str(r["disposition"]), str(r["text"]))
            for rid, r in frag["rulings"].items()
        },
    }
    new_patterns = {
        **{
            spec["system"]: spec["pattern"]
            for spec in frag["refspec"]["definitions"].values()
        },
        **frag["guards"]["local_grammars"],
    }
    orig_system_pattern = connector_engine.system_pattern

    def _patched_system_pattern(sys_name: str) -> str | None:
        if sys_name in new_patterns:
            return new_patterns[sys_name]
        return orig_system_pattern(sys_name)

    def _patched_once_per_entity() -> tuple[str, ...]:
        return tuple(
            sorted(
                s
                for s in connector_engine.SYSTEM_DEFINITIONS
                if s not in frag["guards"]["system_definitions"]
                and connector_engine.guards_system_multiplicity(s) == "once_per_entity"
            )
        )

    from spicyentities import guards

    orig_once = guards.once_per_entity_systems

    def _safe_once() -> tuple[str, ...]:
        return orig_once()

    for mod in (connector_engine, connector_spec):
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", new_sys_defs)
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", new_rel_types)
        if hasattr(mod, "RELATIONSHIP_ASSERTERS"):
            monkeypatch.setattr(mod, "RELATIONSHIP_ASSERTERS", new_asserters)

    monkeypatch.setattr(connector_engine, "SYSTEM_KINDS", new_sys_kinds)
    monkeypatch.setattr(connector_engine, "LOCATOR_NAMESPACES", new_loc_ns)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_AUDIENCE_RULES", new_aud_rules)
    monkeypatch.setattr(connector_engine, "RULINGS", new_rulings)
    monkeypatch.setattr(connector_engine, "system_pattern", _patched_system_pattern)
    monkeypatch.setattr(connector_engine, "once_per_entity_systems", _safe_once)
    return frag


def _pin_parquet(
    tmp_path: Path, name: str, rows: list[dict[str, Any]], system: str = "lei"
) -> ConnectorInputPin:
    tmp_path.mkdir(parents=True, exist_ok=True)
    p = tmp_path / f"{name}.parquet"
    pq.write_table(pa.Table.from_pylist(rows), p)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=p,
        sha256=sha256(p.read_bytes()).hexdigest(),
        observed_at="2026-12-04T08:00:00Z",
        scope=f"test:{name}",
    )


def _assert_zero_open_held_collision(out: Any, label: str) -> None:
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
        for tbl_name, col_lbl in (
            ("c_obs", "entity_obs"),
            ("c_id", "id_claim"),
            ("c_lbl", "label_claim"),
        ):
            cnt = con.execute(
                held_cte
                + f"""
                SELECT COUNT(*) FROM {tbl_name} AS t
                JOIN open_held_keys AS h
                  ON h.entity_kind = t.entity_kind
                 AND h.source_system = t.anchor_system
                 AND h.source_identifier = t.anchor_identifier
                """
            ).fetchone()[0]
            assert cnt == 0, (
                f"{label}: {cnt} {col_lbl} anchor(s) collide with open_held_keys!"
            )
    finally:
        con.close()


def _build_synthetic_gleif_pins(tmp_path: Path) -> dict[str, ConnectorInputPin]:
    # LEIs (all valid 20-char ISO 17442 shapes)
    lei_child = "5493001KJTIIGC8Y1R12"  # Active ISSUED bank (RA000744 FDIC cert 3511)
    lei_direct = "7H6GLXDRUGQFU57RNE97"  # Active ISSUED CO holding co (RA000599 CO SOS 3511 -> Kill #6 test!)
    lei_ult = "KB1H1DSPRFMYMCUFXT09"  # Active ISSUED SEC registrant (RA000665 SEC 3511 -> Kill #6 test!)
    lei_fund = "001GPB6A9XPE8XJICC14"  # FUND category -> MUST be excluded!
    lei_retired = "B4TYDEB6GKMZO031MB27"  # RETIRED -> gleif-status-held!
    lei_lapsed = "529900T8BM49AURSDO55"  # LAPSED -> historical only!
    lei_cyc_a = "549300AAAA1111111101"  # 2-cycle A <-> B
    lei_cyc_b = "549300BBBB2222222202"  # 2-cycle A <-> B with acyclic bridge B -> C!
    lei_cyc_c = "549300CCCC3333333303"  # 2-cycle C <-> D
    lei_cyc_d = "549300DDDD4444444404"  # 2-cycle C <-> D

    lei2_rows = [
        {
            "lei": lei_child,
            "legal_name": "First Example National Bank",
            "legal_jurisdiction": "US",
            "hq_country": "US",
            "hq_region": "US-IL",
            "entity_category": "GENERAL",
            "entity_status": "ACTIVE",
            "registration_status": "ISSUED",
            "registration_authority_id": FDIC_GLEIF_RA_CODE,
            "registration_authority_entity_id": "3511",
            "gleif_ra_entity": "RA000744|US|3511",
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_direct,
            "legal_name": "Rocky Mountain Holdco LLC",
            "legal_jurisdiction": "US-CO",
            "hq_country": "US",
            "hq_region": "US-CO",
            "entity_category": "GENERAL",
            "entity_status": "ACTIVE",
            "registration_status": "ISSUED",
            "registration_authority_id": "RA000599",
            "registration_authority_entity_id": "3511",
            "gleif_ra_entity": "RA000599|US-CO|3511",
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_ult,
            "legal_name": "Apex Ultimate Parent Corp",
            "legal_jurisdiction": "US",
            "hq_country": "US",
            "hq_region": "US-NY",
            "entity_category": "GENERAL",
            "entity_status": "ACTIVE",
            "registration_status": "ISSUED",
            "registration_authority_id": SEC_EDGAR_GLEIF_RA_CODE,
            "registration_authority_entity_id": "3511",
            "gleif_ra_entity": "RA000665|US|3511",
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_fund,
            "legal_name": "Example Mutual Fund",
            "legal_jurisdiction": "US",
            "hq_country": "US",
            "hq_region": "US-MA",
            "entity_category": "FUND",
            "entity_status": "ACTIVE",
            "registration_status": "ISSUED",
            "registration_authority_id": SEC_EDGAR_GLEIF_RA_CODE,
            "registration_authority_entity_id": "S000005113",
            "gleif_ra_entity": "RA000665|US|S000005113",
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_retired,
            "legal_name": "Retired Shell Inc",
            "legal_jurisdiction": "US",
            "hq_country": "US",
            "hq_region": "US-DE",
            "entity_category": "GENERAL",
            "entity_status": "INACTIVE",
            "registration_status": "RETIRED",
            "registration_authority_id": "RA000602",
            "registration_authority_entity_id": "99999",
            "gleif_ra_entity": "RA000602|US|99999",
            "last_update_date": "2024-06-01T00:00:00Z",
        },
        {
            "lei": lei_lapsed,
            "legal_name": "Lapsed Regional Corp",
            "legal_jurisdiction": "US",
            "hq_country": "US",
            "hq_region": "US-TX",
            "entity_category": "GENERAL",
            "entity_status": "ACTIVE",
            "registration_status": "LAPSED",
            "registration_authority_id": "RA000608",
            "registration_authority_entity_id": "18839113",
            "gleif_ra_entity": "RA000608|US|18839113",
            "last_update_date": "2025-05-01T00:00:00Z",
        },
        *[
            {
                "lei": lei_val,
                "legal_name": f"Cycle Entity {idx}",
                "legal_jurisdiction": "US",
                "hq_country": "US",
                "hq_region": "US-DE",
                "entity_category": "GENERAL",
                "entity_status": "ACTIVE",
                "registration_status": "ISSUED",
                "registration_authority_id": None,
                "registration_authority_entity_id": None,
                "gleif_ra_entity": None,
                "last_update_date": "2026-11-01T00:00:00Z",
            }
            for idx, lei_val in enumerate(
                (lei_cyc_a, lei_cyc_b, lei_cyc_c, lei_cyc_d), start=1
            )
        ],
    ]

    rr_rows = [
        # Valid publishable direct consolidation (ACCOUNTS_FILING + FULLY_CORROBORATED + PUBLISHED + ACTIVE)
        {
            "child_lei": lei_child,
            "child_node_type": "LEI",
            "parent_lei": lei_direct,
            "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE",
            "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED",
            "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": "https://www.sec.gov/Archives/edgar/data/1/10k.htm",
            "relationship_period_start": "2020-01-01T00:00:00Z",
            "relationship_period_end": None,
            "accounting_period_start": "2025-01-01T00:00:00Z",
            "accounting_period_end": "2025-12-31T00:00:00Z",
            "document_filing_period_start": "2026-02-20T00:00:00Z",
            "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Valid publishable ultimate consolidation (distinct predicate gleif_ultimate_parent!)
        {
            "child_lei": lei_child,
            "child_node_type": "LEI",
            "parent_lei": lei_ult,
            "parent_node_type": "LEI",
            "relationship_type": "IS_ULTIMATELY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE",
            "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED",
            "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": "https://www.sec.gov/Archives/edgar/data/1/10k.htm",
            "relationship_period_start": "2020-01-01T00:00:00Z",
            "relationship_period_end": None,
            "accounting_period_start": "2025-01-01T00:00:00Z",
            "accounting_period_end": "2025-12-31T00:00:00Z",
            "document_filing_period_start": "2026-02-20T00:00:00Z",
            "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Uncorroborated ENTITY_SUPPLIED_ONLY edge on lei_direct -> lei_ult: MUST go internal_evidence_only + review_queue
        # WITHOUT colliding with open_held_keys for lei_direct or lei_ult!
        {
            "child_lei": lei_direct,
            "child_node_type": "LEI",
            "parent_lei": lei_ult,
            "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE",
            "registration_status": "PUBLISHED",
            "validation_sources": "ENTITY_SUPPLIED_ONLY",
            "validation_documents": "OTHER_OFFICIAL_DOCUMENTS",
            "validation_reference": None,
            "relationship_period_start": "2022-01-01T00:00:00Z",
            "relationship_period_end": None,
            "accounting_period_start": None,
            "accounting_period_end": None,
            "document_filing_period_start": None,
            "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Fund edge: MUST be excluded under Condition 1!
        {
            "child_lei": lei_fund,
            "child_node_type": "LEI",
            "parent_lei": lei_ult,
            "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE",
            "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED",
            "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": None,
            "relationship_period_start": "2020-01-01T00:00:00Z",
            "relationship_period_end": None,
            "accounting_period_start": None,
            "accounting_period_end": None,
            "document_filing_period_start": None,
            "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Retired child edge: MUST trigger gleif-status-held and emit ZERO rel_claim!
        {
            "child_lei": lei_retired,
            "child_node_type": "LEI",
            "parent_lei": lei_ult,
            "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE",
            "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED",
            "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": None,
            "relationship_period_start": "2018-01-01T00:00:00Z",
            "relationship_period_end": None,
            "accounting_period_start": None,
            "accounting_period_end": None,
            "document_filing_period_start": None,
            "document_filing_period_end": None,
            "last_update_date": "2024-06-01T00:00:00Z",
        },
        # Lapsed child edge: held as historical/uncorroborated, never publishable!
        {
            "child_lei": lei_lapsed,
            "child_node_type": "LEI",
            "parent_lei": lei_ult,
            "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE",
            "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED",
            "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": None,
            "relationship_period_start": "2019-01-01T00:00:00Z",
            "relationship_period_end": None,
            "accounting_period_start": None,
            "accounting_period_end": None,
            "document_filing_period_start": None,
            "document_filing_period_end": None,
            "last_update_date": "2025-05-01T00:00:00Z",
        },
        # Two cycles (A<->B and C<->D) connected by an acyclic inter-SCC bridge (B -> C)!
        *[
            {
                "child_lei": s,
                "child_node_type": "LEI",
                "parent_lei": t,
                "parent_node_type": "LEI",
                "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
                "relationship_status": "ACTIVE",
                "registration_status": "PUBLISHED",
                "validation_sources": "FULLY_CORROBORATED",
                "validation_documents": "ACCOUNTS_FILING",
                "validation_reference": "https://example.org/accounts",
                "relationship_period_start": "2021-01-01T00:00:00Z",
                "relationship_period_end": None,
                "accounting_period_start": None,
                "accounting_period_end": None,
                "document_filing_period_start": None,
                "document_filing_period_end": None,
                "last_update_date": "2026-11-01T00:00:00Z",
            }
            for s, t in (
                (lei_cyc_a, lei_cyc_b),
                (lei_cyc_b, lei_cyc_a),
                (lei_cyc_c, lei_cyc_d),
                (lei_cyc_d, lei_cyc_c),
                (lei_cyc_b, lei_cyc_c),  # Acyclic inter-SCC bridge MUST survive!
            )
        ],
    ]

    repex_rows = [
        {
            "lei": lei_ult,
            "exception_category": "ULTIMATE_ACCOUNTING_CONSOLIDATION_PARENT",
            "reasons_json": '["NO_KNOWN_PERSON"]',
            "references_json": "[]",
            "is_audit_only": True,
        }
    ]

    fdic_ref_rows = [
        {
            "fdic_cert": "3511",
            "bank_name": "First Example National Bank",
            "state": "IL",
            "active": True,
        },
    ]

    return {
        "gleif_lei2": _pin_parquet(tmp_path, "gleif_lei_entities", lei2_rows),
        "gleif_rr": _pin_parquet(tmp_path, "gleif_relationships", rr_rows),
        "gleif_repex": _pin_parquet(tmp_path, "gleif_reporting_exceptions", repex_rows),
        "gleif_bic": _pin_parquet(
            tmp_path,
            "gleif_bic",
            [{"bic": "CHASUS33XXX", "lei": lei_child}],
            system="bic",
        ),
        "gleif_mic": _pin_parquet(
            tmp_path, "gleif_mic", [{"mic": "XNYS", "lei": lei_ult}], system="mic"
        ),
        "gleif_isin": _pin_parquet(
            tmp_path,
            "gleif_isin",
            [{"isin": "US46625H1005", "lei": lei_ult}],
            system="lei",
        ),
        "gleif_oc": _pin_parquet(
            tmp_path,
            "gleif_oc",
            [{"oc_id": "us_co/3511", "lei": lei_direct}],
            system="lei",
        ),
        "fdic_reference": _pin_parquet(
            tmp_path, "fdic_ref", fdic_ref_rows, system="fdic_cert"
        ),
    }


def test_gleif_rr_conditions_kill6_crosswalks_cycles_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_3b_registries(monkeypatch)
    conn = GleifRrConnector()
    assert isinstance(conn, ConnectorSpec)
    assert format_gleif_ra_entity("RA000744", "US", "3511") == "RA000744|US|3511"
    assert format_gleif_ra_entity("RA000599", "US-CO", "3511") == "RA000599|US-CO|3511"

    pins = _build_synthetic_gleif_pins(tmp_path)
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )

    # Validate through real connector_engine DuckDB validator + zero open_held_keys collision!
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_zero_open_held_collision(out, "gleif_rr")

    rels = out.rel_claim.to_pylist()
    # Condition 2: distinct predicates gleif_direct_parent & gleif_ultimate_parent; NEVER SAM ultimate_parent!
    assert all(
        r["relationship_type"] in {"gleif_direct_parent", "gleif_ultimate_parent"}
        for r in rels
    )
    # Condition 1: ZERO edges from repex!
    assert all(
        "repex" not in r["evidence_locator"].lower()
        and "repex" not in r["asserted_by"].lower()
        for r in rels
    )
    # Condition 1: ZERO fund edges!
    assert all(r["subject_identifier"] != "001GPB6A9XPE8XJICC14" for r in rels)

    pub_rels = [r for r in rels if r["audience"] == "publishable"]
    int_rels = [r for r in rels if r["audience"] == "internal_evidence_only"]

    # Publishable: child->direct (direct), child->ult (ultimate), AND acyclic inter-SCC bridge cyc_b->cyc_c!
    assert {
        (r["relationship_type"], r["subject_identifier"], r["object_identifier"])
        for r in pub_rels
    } == {
        ("gleif_direct_parent", "5493001KJTIIGC8Y1R12", "7H6GLXDRUGQFU57RNE97"),
        ("gleif_ultimate_parent", "5493001KJTIIGC8Y1R12", "KB1H1DSPRFMYMCUFXT09"),
        ("gleif_direct_parent", "549300BBBB2222222202", "549300CCCC3333333303"),
    }
    # Condition 3: RELATIONSHIP_PERIOD kept separate from ACCOUNTING_PERIOD & DOCUMENT_FILING_PERIOD!
    direct_edge = next(
        r
        for r in pub_rels
        if r["subject_identifier"] == "5493001KJTIIGC8Y1R12"
        and r["relationship_type"] == "gleif_direct_parent"
    )
    assert direct_edge["valid_from"] == date(2020, 1, 1)
    assert direct_edge["valid_through"] is None
    ev_json = json.loads(direct_edge["evidence_locator"].split("#", 1)[1])
    assert ev_json["period_type"] == "RELATIONSHIP_PERIOD"
    assert ev_json["accounting_period"] == [
        "2025-01-01T00:00:00Z",
        "2025-12-31T00:00:00Z",
    ]
    assert ev_json["document_filing_period"] == ["2026-02-20T00:00:00Z", None]

    # Condition 2: ENTITY_SUPPLIED_ONLY direct->ult AND entity-lapsed lei_lapsed->ult stay internal_evidence_only!
    assert len(int_rels) == 2
    assert {
        (r["subject_identifier"], r["object_identifier"]) for r in int_rels
    } == {
        ("7H6GLXDRUGQFU57RNE97", "KB1H1DSPRFMYMCUFXT09"),
        ("529900T8BM49AURSDO55", "KB1H1DSPRFMYMCUFXT09"),
    }

    # Review queue checks: retired status hold + uncorroborated holds + 4 intra-SCC cycle holds!
    q_rows = out.judgement_or_queue.to_pylist()
    q_by_ruling = {}
    for q in q_rows:
        q_by_ruling.setdefault(q["ruling"], []).append(q)
    assert len(q_by_ruling[RULING_STATUS_HELD]) == 1
    assert (
        len(q_by_ruling[RULING_UNCORROBORATED_HELD]) == 2
    )  # ENTITY_SUPPLIED_ONLY + LAPSED child
    assert len(q_by_ruling[RULING_PARENT_CYCLE_HELD]) == 4  # A->B, B->A, C->D, D->C

    # Kill #6 & Crosswalks: composite gleif_ra_entity on all 3 non-cycle LEIs + active US RA LEI (lei_lapsed);
    # fdic_cert ONLY on RA000744 bank!
    id_claims = out.id_claim.to_pylist()
    ra_claims = {
        (c["anchor_identifier"], c["source_identifier"])
        for c in id_claims
        if c["source_system"] == "gleif_ra_entity"
    }
    assert ra_claims == {
        ("5493001KJTIIGC8Y1R12", "RA000744|US|3511"),
        ("7H6GLXDRUGQFU57RNE97", "RA000599|US-CO|3511"),
        ("KB1H1DSPRFMYMCUFXT09", "RA000665|US|3511"),
        ("529900T8BM49AURSDO55", "RA000608|US|18839113"),
    }
    fdic_claims = [
        (c["anchor_identifier"], c["source_identifier"])
        for c in id_claims
        if c["source_system"] == "fdic_cert"
    ]
    # ONLY RA000744 bank receives fdic_cert; CO SOS RA000599 and SEC RA000665 with bare "3511" are BLOCKED!
    assert fdic_claims == [("5493001KJTIIGC8Y1R12", "3511")]
    # BIC & MIC attached publishable; ZERO ISIN emitted by default; OC strictly internal_evidence_only (ODbL wall)!
    assert [
        (c["anchor_identifier"], c["source_identifier"])
        for c in id_claims
        if c["source_system"] == "bic"
    ] == [("5493001KJTIIGC8Y1R12", "CHASUS33XXX")]
    assert [
        (c["anchor_identifier"], c["source_identifier"])
        for c in id_claims
        if c["source_system"] == "mic"
    ] == [("KB1H1DSPRFMYMCUFXT09", "XNYS")]
    assert all(c["source_system"] != "isin" for c in id_claims)
    oc_claims = [c for c in id_claims if c["source_system"] == "opencorporates_id"]
    assert len(oc_claims) == 1
    assert oc_claims[0]["audience"] == "internal_evidence_only"
    assert oc_claims[0]["source_identifier"] == "us_co/3511"


def test_gleif_rr_full_stage_1_to_4_run_connectors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run GleifRrConnector end-to-end through full connector_engine.run_connectors() Stages 1-4."""
    _patch_stream_3b_registries(monkeypatch)
    root = tmp_path / "env"
    project = write_catalog_declarations(root / "datamap")
    ledger_tail = write_fixture_ledger(root / "ledger")
    fake_docspec = root / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    res = build_seed_release(
        root / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = root / "base_snap"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    pins = _build_synthetic_gleif_pins(tmp_path / "inputs")
    out_dir = tmp_path / "engine_out"
    build_res = run_connectors(
        base,
        [GleifRrConnector()],
        output_dir=out_dir,
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, allow_tier2_mint=True),
        input_pins=pins,
    )

    orgs = pq.read_table(
        build_res.tables_dir / "linked/organizations.parquet"
    ).to_pylist()
    gleif_orgs = [o for o in orgs if o["org_kind"] == "gleif_legal_entity"]
    assert len(gleif_orgs) == 6  # child, direct, ult, cyc_b, cyc_c, active US RA lei_lapsed (all ref_org:*)
    assert all(o["org_id"].startswith("ref_org:") for o in gleif_orgs)

    rels = pq.read_table(
        build_res.tables_dir / "linked/entity-relationships.parquet"
    ).to_pylist()
    gleif_rels = [r for r in rels if r["asserted_by"] == "gleif:rr-cdf"]
    assert len(gleif_rels) == 5
    assert sum(1 for r in gleif_rels if r["audience"] == "publishable") == 3
    assert sum(1 for r in gleif_rels if r["audience"] == "internal_evidence_only") == 2


def test_stream_3b_fragment_manifest_integrity() -> None:
    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "spicyentities"
        / "connectors"
        / "fragments"
        / "stream_3b.json"
    )
    doc = json.loads(frag_path.read_text(encoding="utf-8"))
    assert doc["stream"] == "3B"
    assert {c["name"] for c in doc["connectors"]} == {"gleif_rr", "pudl_ex21"}
    assert set(doc["refspec"]["expected_definition_names_add"]) == {
        "gleif-ra-entity-id",
        "iso-bic",
        "iso-mic",
    }
    assert set(doc["guards"]["relationship_types"]) == {
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "pudl_ex21_subsidiary_of",
    }
    assert set(doc["guards"]["entity_graph_parent_predicates_add"]) == {
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "pudl_ex21_subsidiary_of",
    }
    assert (
        doc["derived_tables"]["ultimate_controllers"]["assertion_basis_constant"]
        == "derived"
    )
    assert (
        doc["derived_tables"]["ultimate_controllers"][
            "isolated_from_entity_graph_cycle_edges"
        ]
        is True
    )


def test_stream_3b_sql_guards_live_execution() -> None:
    """Execute all 4 stream_3b.json SQL guards live in DuckDB against passing and failing fixtures (P0-1, P1-9, P2-1)."""
    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "spicyentities"
        / "connectors"
        / "fragments"
        / "stream_3b.json"
    )
    doc = json.loads(frag_path.read_text(encoding="utf-8"))
    guards_by_name = {g["name"]: g for g in doc["guards"]["sql_guards"]}
    assert set(guards_by_name) == {
        "guard:gleif-ra-namespaced",
        "guard:gleif-no-repex-edges",
        "guard:pudl-no-eia-bleed",
        "guard:alpha-icon-derived-isolated",
    }
    assert (
        guards_by_name["guard:gleif-ra-namespaced"]["target"]
        == "answers/entity-resolution"
    )
    for gname in (
        "guard:gleif-no-repex-edges",
        "guard:pudl-no-eia-bleed",
        "guard:alpha-icon-derived-isolated",
    ):
        assert guards_by_name[gname]["target"] == "answers/projected-relationships"
    assert all(g["mustBe"] == 0 for g in guards_by_name.values())

    def _run_guard(con: duckdb.DuckDBPyConnection, name: str) -> int:
        sql = guards_by_name[name]["query"].replace(
            "${object}", "projected_relationships"
        )
        return int(con.execute(sql).fetchone()[0])

    con = duckdb.connect(":memory:")
    try:
        # DataFusion exposes regexp_like(str, pattern); alias to DuckDB regexp_matches for live parity testing.
        con.execute("CREATE MACRO regexp_like(s, p) AS regexp_matches(s, p)")
        con.execute(
            """
            CREATE TABLE entity_identifiers (
                entity_kind VARCHAR, source_system VARCHAR, source_identifier VARCHAR, org_id VARCHAR
            );
            CREATE TABLE organizations (org_id VARCHAR, canonical_name VARCHAR);
            CREATE TABLE relationship_mentions (
                mention_system VARCHAR, mention_identifier VARCHAR, mention_text VARCHAR
            );
            CREATE TABLE entity_relationships (
                relationship_type VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
                object_system VARCHAR, object_identifier VARCHAR,
                asserted_by VARCHAR, method_version VARCHAR, evidence_locator VARCHAR, assertion_basis VARCHAR
            );
            CREATE TABLE projected_relationships (
                relationship_type VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR, subject_entity_id VARCHAR,
                object_system VARCHAR, object_identifier VARCHAR, object_entity_id VARCHAR, asserted_by VARCHAR
            );
            """
        )

        # Baseline clean rows: valid RA ID, existing non-ownership derived civic edges (seed-v70), and "Seia" org name!
        con.execute(
            """
            INSERT INTO entity_identifiers VALUES
                ('organization', 'gleif_ra_entity', 'RA000744|US|3511', 'org:bank'),
                ('organization', 'sec', '0001326801', 'org:seia_parent'),
                ('organization', 'pudl_ex21_sub', 'pudl-ex21-sub:0123456789abcdef', 'org:seia_sub');
            INSERT INTO organizations VALUES
                ('org:bank', 'First Example Bank'),
                ('org:seia_parent', 'Seia Energy Corp'),
                ('org:seia_sub', 'Seia Holdings LLC');
            INSERT INTO entity_relationships VALUES
                ('fara_agent_at', 'fara_reg', '1', 'sam', 'U1', 'doj:fara', 'fara@v1', 'spicy-regs:fara@sha256:0#1', 'derived'),
                ('former_official_of', 'bioguide', 'A1', 'federal_agencies', 'dod', 'senate:nom', 'nom@v1', 'spicy-regs:nom@sha256:0#1', 'derived'),
                ('appointed_by', 'bioguide', 'A1', 'bioguide', 'P1', 'senate:nom', 'nom@v1', 'spicy-regs:nom@sha256:0#2', 'derived'),
                ('gleif_direct_parent', 'lei', '5493001KJTIIGC8Y1R12', 'lei', '7H6GLXDRUGQFU57RNE97', 'gleif:rr-cdf', 'gleif-rr@v1', 'gleif:gleif_relationships@sha256:0#1', 'publisher_stated'),
                ('pudl_ex21_subsidiary_of', 'pudl_ex21_sub', 'pudl-ex21-sub:0123456789abcdef', 'sec', '0001326801', 'sec:pudl-exhibit21', 'pudl-ex21@v1', 'spicy-regs:pudl_ex21_subsidiaries@sha256:0#1', 'publisher_stated'),
                ('gleif_direct_parent', 'lei', '5493001KJTIIGC8Y1R12', 'lei', 'KB1H1DSPRFMYMCUFXT09', NULL, 'gleif-rr@v1', NULL, 'publisher_stated');
            INSERT INTO projected_relationships VALUES
                ('pudl_ex21_subsidiary_of', 'pudl_ex21_sub', 'pudl-ex21-sub:0123456789abcdef', 'org:seia_sub', 'sec', '0001326801', 'org:seia_parent', 'sec:pudl-exhibit21');
            """
        )
        for gname in guards_by_name:
            assert _run_guard(con, gname) == 0, f"Baseline should pass {gname}"

        # P0-1: alpha-icon violations in entity_relationships and ${object}
        con.execute(
            "INSERT INTO entity_relationships VALUES ('ultimate_controller', 'lei', 'A', 'lei', 'B', 'derived:alpha-icon', 'alpha-icon@v1', 'x', 'derived')"
        )
        assert _run_guard(con, "guard:alpha-icon-derived-isolated") == 1
        con.execute(
            "DELETE FROM entity_relationships WHERE relationship_type = 'ultimate_controller'"
        )
        con.execute(
            "INSERT INTO entity_relationships VALUES ('gleif_direct_parent', 'lei', 'A', 'lei', 'B', 'gleif:rr-cdf', 'gleif-rr@v1', 'x', 'derived')"
        )
        assert _run_guard(con, "guard:alpha-icon-derived-isolated") == 1
        con.execute(
            "DELETE FROM entity_relationships WHERE relationship_type = 'gleif_direct_parent' AND assertion_basis = 'derived'"
        )
        con.execute(
            "INSERT INTO projected_relationships VALUES ('ultimate_controller', 'lei', 'A', 'org:a', 'lei', 'B', 'org:b', 'derived:alpha-icon')"
        )
        assert _run_guard(con, "guard:alpha-icon-derived-isolated") == 1
        con.execute(
            "DELETE FROM projected_relationships WHERE relationship_type = 'ultimate_controller'"
        )
        assert _run_guard(con, "guard:alpha-icon-derived-isolated") == 0

        # P1-9: PUDL EIA bleed catches meta group <-> Cubico USA in entity_relationships AND ${object} (including multi-asserter!)
        con.execute(
            """
            INSERT INTO organizations VALUES ('org:meta_grp', 'meta group inc'), ('org:cubico', 'Cubico USA LLC');
            INSERT INTO entity_identifiers VALUES
                ('organization', 'pudl_ex21_sub', 'pudl-ex21-sub:1111111111111111', 'org:meta_grp'),
                ('organization', 'sec', '0009999999', 'org:cubico');
            INSERT INTO entity_relationships VALUES
                ('pudl_ex21_subsidiary_of', 'pudl_ex21_sub', 'pudl-ex21-sub:1111111111111111', 'sec', '0009999999', 'sec:pudl-exhibit21', 'pudl-ex21@v1', 'spicy-regs:pudl_ex21_subsidiaries@sha256:0#2', 'publisher_stated');
            """
        )
        assert _run_guard(con, "guard:pudl-no-eia-bleed") == 1
        con.execute(
            "DELETE FROM entity_relationships WHERE object_identifier = '0009999999'"
        )
        con.execute(
            "INSERT INTO projected_relationships VALUES ('pudl_ex21_subsidiary_of', 'pudl_ex21_sub', 'pudl-ex21-sub:1111111111111111', 'org:meta_grp', 'sec', '0009999999', 'org:cubico', 'gleif:rr-cdf;sec:pudl-exhibit21')"
        )
        assert _run_guard(con, "guard:pudl-no-eia-bleed") == 1
        con.execute(
            "DELETE FROM projected_relationships WHERE object_entity_id = 'org:cubico'"
        )
        con.execute(
            "INSERT INTO entity_relationships VALUES ('pudl_ex21_subsidiary_of', 'pudl_ex21_sub', 'pudl-ex21-sub:0123456789abcdef', 'sec', '0001326801', 'sec:pudl-exhibit21', 'pudl-ex21@v1', 'spicy-regs:pudl_ex21_subsidiaries@sha256:0#company_id_eia=64899', 'publisher_stated')"
        )
        assert _run_guard(con, "guard:pudl-no-eia-bleed") == 1
        con.execute(
            "DELETE FROM entity_relationships WHERE evidence_locator LIKE '%company_id_eia%'"
        )
        assert _run_guard(con, "guard:pudl-no-eia-bleed") == 0

        # P2-1: RA namespaced rejects NULL, bare ID, RA888888, RA999999; repex rejected in both tables
        con.execute(
            """
            INSERT INTO entity_identifiers VALUES
                ('organization', 'gleif_ra_entity', NULL, 'org:bad0'),
                ('organization', 'gleif_ra_entity', '3511', 'org:bad1'),
                ('organization', 'gleif_ra_entity', 'RA888888|US|123', 'org:bad2'),
                ('organization', 'gleif_ra_entity', 'RA999999|US|123', 'org:bad3');
            """
        )
        assert _run_guard(con, "guard:gleif-ra-namespaced") == 4
        con.execute(
            "INSERT INTO projected_relationships VALUES ('gleif_direct_parent', 'lei', 'A', 'org:a', 'lei', 'B', 'org:b', 'gleif:repex')"
        )
        assert _run_guard(con, "guard:gleif-no-repex-edges") == 1
    finally:
        con.close()


def test_gleif_rr_round2_regressions_ram_state_cycle_base_fdic_and_no_mint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify P1-1 (RAM scope), P1-2 (state), P1-3 (cycle isolation), P1-4 (as_of), P2-2 (no-mint), P2-3 (FDIC 1:1)."""
    _patch_stream_3b_registries(monkeypatch)

    # P1-2: _extract_state_2 MUST reject bare 2-letter ISO 3166-1 country codes and accept only US-<ST>.
    for bare_iso in ("DE", "CA", "IN", "KY", "GB", "US", "FR", "XX", "US-ZZ", "DE-BY"):
        assert _extract_state_2(bare_iso) is None, (
            f"Bare/non-US code {bare_iso!r} must return None"
        )
    assert _extract_state_2("US-DE") == "DE"
    assert _extract_state_2("US-NY") == "NY"
    assert _extract_state_2("US-DC") == "DC"
    assert _extract_state_2("US-PR") == "PR"

    # P1-4: _load_base_state enforces i.audience='publishable' and as_of validity bounds!
    base_dir = tmp_path / "base_tables"
    base_dir.mkdir(parents=True, exist_ok=True)
    ei_path = base_dir / "ei.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "lei",
                    "source_identifier": "54930011111111111101",
                    "org_id": "org:live",
                    "audience": "publishable",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                },
                {
                    "entity_kind": "organization",
                    "source_system": "lei",
                    "source_identifier": "54930022222222222202",
                    "org_id": "org:internal",
                    "audience": "internal_evidence_only",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                },
                {
                    "entity_kind": "organization",
                    "source_system": "lei",
                    "source_identifier": "54930033333333333303",
                    "org_id": "org:expired",
                    "audience": "publishable",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": date(2025, 12, 31),
                },
                {
                    "entity_kind": "organization",
                    "source_system": "fdic_cert",
                    "source_identifier": "7777",
                    "org_id": "org:expired_bank",
                    "audience": "publishable",
                    "valid_from": date(2020, 1, 1),
                    "valid_through": date(2025, 12, 31),
                },
            ]
        ),
        ei_path,
    )
    orgs_path = base_dir / "orgs.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:live",
                    "canonical_name": "Live Org",
                    "state": "NY",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:internal",
                    "canonical_name": "Int Org",
                    "state": "NY",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:expired",
                    "canonical_name": "Exp Org",
                    "state": "NY",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:expired_bank",
                    "canonical_name": "Exp Bank",
                    "state": "NY",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        orgs_path,
    )
    base_leis, base_fdic, _ = _load_base_state(
        {"linked/entity-identifiers": ei_path, "linked/organizations": orgs_path},
        as_of=AS_OF,
    )
    assert base_leis == {"54930011111111111101": "org:live"}
    assert base_fdic == {}

    # P1-1 + P1-2 + P1-3 + P2-3 scenario
    lei_de_child = "549300DE000000000001"  # German child (legal_jurisdiction='DE', hq_country='DE') -> state MUST be None!
    lei_de_parent = "549300DE000000000002"  # German parent; has DEAD/uncorroborated reverse edge parent -> child!
    lei_unrelated_ret = "549300UNREL000000099"  # Unrelated RETIRED LEI outside needed_leis -> MUST NOT queue!
    lei_bank1 = "549300BANK1000000001"  # Colliding RA000744 FDIC cert 9001 (bank 1)
    lei_bank2 = "549300BANK2000000002"  # Colliding RA000744 FDIC cert 9001 (bank 2) -> COUNT(DISTINCT lei)==2 -> BLOCKED!

    pins = {
        "gleif_lei2": _pin_parquet(
            tmp_path / "r2",
            "lei2",
            [
                {
                    "lei": lei_de_child,
                    "legal_name": "Deutsche Tochter GmbH",
                    "legal_jurisdiction": "DE",
                    "hq_country": "DE",
                    "hq_region": None,
                    "entity_category": "GENERAL",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                    "registration_authority_id": None,
                    "registration_authority_entity_id": None,
                    "gleif_ra_entity": None,
                    "last_update_date": "2026-11-01T00:00:00Z",
                },
                {
                    "lei": lei_de_parent,
                    "legal_name": "Deutsche Mutter AG",
                    "legal_jurisdiction": "US-DE",
                    "hq_country": "DE",
                    "hq_region": "DE-BY",
                    "entity_category": "GENERAL",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                    "registration_authority_id": None,
                    "registration_authority_entity_id": None,
                    "gleif_ra_entity": None,
                    "last_update_date": "2026-11-01T00:00:00Z",
                },
                {
                    "lei": lei_unrelated_ret,
                    "legal_name": "Unrelated Retired Corp",
                    "legal_jurisdiction": "US",
                    "hq_country": "US",
                    "hq_region": "US-DE",
                    "entity_category": "GENERAL",
                    "entity_status": "INACTIVE",
                    "registration_status": "RETIRED",
                    "registration_authority_id": "RA000602",
                    "registration_authority_entity_id": "12345",
                    "gleif_ra_entity": "RA000602|US|12345",
                    "last_update_date": "2020-01-01T00:00:00Z",
                },
                {
                    "lei": lei_bank1,
                    "legal_name": "Twin Bank One",
                    "legal_jurisdiction": "US",
                    "hq_country": "US",
                    "hq_region": "US-OH",
                    "entity_category": "GENERAL",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                    "registration_authority_id": FDIC_GLEIF_RA_CODE,
                    "registration_authority_entity_id": "9001",
                    "gleif_ra_entity": "RA000744|US|9001",
                    "last_update_date": "2026-11-01T00:00:00Z",
                },
                {
                    "lei": lei_bank2,
                    "legal_name": "Twin Bank One",
                    "legal_jurisdiction": "US",
                    "hq_country": "US",
                    "hq_region": "US-OH",
                    "entity_category": "GENERAL",
                    "entity_status": "ACTIVE",
                    "registration_status": "ISSUED",
                    "registration_authority_id": FDIC_GLEIF_RA_CODE,
                    "registration_authority_entity_id": "9001",
                    "gleif_ra_entity": "RA000744|US|9001",
                    "last_update_date": "2026-11-01T00:00:00Z",
                },
            ],
        ),
        "gleif_rr": _pin_parquet(
            tmp_path / "r2",
            "rr",
            [
                # Valid active corroborated edge: de_child -> de_parent
                {
                    "child_lei": lei_de_child,
                    "child_node_type": "LEI",
                    "parent_lei": lei_de_parent,
                    "parent_node_type": "LEI",
                    "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
                    "relationship_status": "ACTIVE",
                    "registration_status": "PUBLISHED",
                    "validation_sources": "FULLY_CORROBORATED",
                    "validation_documents": "ACCOUNTS_FILING",
                    "validation_reference": "https://example.de/annual",
                    "relationship_period_start": "2021-01-01T00:00:00Z",
                    "relationship_period_end": None,
                    "accounting_period_start": None,
                    "accounting_period_end": None,
                    "document_filing_period_start": None,
                    "document_filing_period_end": None,
                    "last_update_date": "2026-11-01T00:00:00Z",
                },
                # P1-3 poison attempt 1: uncorroborated reverse edge de_parent -> de_child MUST NOT quarantine valid edge!
                {
                    "child_lei": lei_de_parent,
                    "child_node_type": "LEI",
                    "parent_lei": lei_de_child,
                    "parent_node_type": "LEI",
                    "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
                    "relationship_status": "ACTIVE",
                    "registration_status": "PUBLISHED",
                    "validation_sources": "ENTITY_SUPPLIED_ONLY",
                    "validation_documents": "OTHER_OFFICIAL_DOCUMENTS",
                    "validation_reference": None,
                    "relationship_period_start": "2021-01-01T00:00:00Z",
                    "relationship_period_end": None,
                    "accounting_period_start": None,
                    "accounting_period_end": None,
                    "document_filing_period_start": None,
                    "document_filing_period_end": None,
                    "last_update_date": "2026-11-01T00:00:00Z",
                },
                # P1-3 poison attempt 2: INACTIVE historical reverse edge de_parent -> de_child MUST NOT quarantine!
                {
                    "child_lei": lei_de_parent,
                    "child_node_type": "LEI",
                    "parent_lei": lei_de_child,
                    "parent_node_type": "LEI",
                    "relationship_type": "IS_ULTIMATELY_CONSOLIDATED_BY",
                    "relationship_status": "INACTIVE",
                    "registration_status": "PUBLISHED",
                    "validation_sources": "FULLY_CORROBORATED",
                    "validation_documents": "ACCOUNTS_FILING",
                    "validation_reference": None,
                    "relationship_period_start": "2015-01-01T00:00:00Z",
                    "relationship_period_end": "2018-12-31T00:00:00Z",
                    "accounting_period_start": None,
                    "accounting_period_end": None,
                    "document_filing_period_start": None,
                    "document_filing_period_end": None,
                    "last_update_date": "2019-01-01T00:00:00Z",
                },
                # Colliding FDIC banks participate in RR so both are in eligible_lei_anchors
                {
                    "child_lei": lei_bank1,
                    "child_node_type": "LEI",
                    "parent_lei": lei_bank2,
                    "parent_node_type": "LEI",
                    "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
                    "relationship_status": "ACTIVE",
                    "registration_status": "PUBLISHED",
                    "validation_sources": "FULLY_CORROBORATED",
                    "validation_documents": "ACCOUNTS_FILING",
                    "validation_reference": "https://example.org/bank",
                    "relationship_period_start": "2022-01-01T00:00:00Z",
                    "relationship_period_end": None,
                    "accounting_period_start": None,
                    "accounting_period_end": None,
                    "document_filing_period_start": None,
                    "document_filing_period_end": None,
                    "last_update_date": "2026-11-01T00:00:00Z",
                },
            ],
        ),
        "fdic_reference": _pin_parquet(
            tmp_path / "r2",
            "fdic_ref",
            [
                {
                    "fdic_cert": "9001",
                    "bank_name": "Twin Bank One",
                    "state": "OH",
                    "active": True,
                }
            ],
            system="fdic_cert",
        ),
    }

    conn = GleifRrConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "r2_scratch",
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_zero_open_held_collision(out, "gleif_rr_r2")

    # P1-1: unrelated retired LEI is NOT queued into gleif-status-held!
    q_rows = out.judgement_or_queue.to_pylist()
    assert not any(q["ruling"] == RULING_STATUS_HELD for q in q_rows)

    # P1-2: German entities emit state=None (never "DE"!)
    obs_by_lei = {o["anchor_identifier"]: o for o in out.entity_obs.to_pylist()}
    assert (
        obs_by_lei[lei_de_child]["state"] is None
        and obs_by_lei[lei_de_child]["country"] == "DE"
    )
    assert (
        obs_by_lei[lei_de_parent]["state"] is None
        and obs_by_lei[lei_de_parent]["country"] == "DE"
    )

    # P1-3: Valid current de_child -> de_parent edge publishes cleanly (NOT quarantined into cycle hold)!
    pub_pairs = {
        (r["subject_identifier"], r["object_identifier"])
        for r in out.rel_claim.to_pylist()
        if r["audience"] == "publishable"
    }
    assert (lei_de_child, lei_de_parent) in pub_pairs
    assert not any(q["ruling"] == RULING_PARENT_CYCLE_HELD for q in q_rows)

    # P2-3: Multi-LEI colliding FDIC cert 9001 emits ZERO fdic_cert id_claim!
    fdic_claims = [
        c for c in out.id_claim.to_pylist() if c["source_system"] == "fdic_cert"
    ]
    assert fdic_claims == []

    # P2-2: allow_tier2_mint=False emits 0 entity_obs and passes DuckDB validator!
    out_nomint = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "r2_nomint_scratch",
            allow_tier2_mint=False,
            input_pins=pins,
        )
    )
    assert out_nomint.entity_obs.num_rows == 0
    connector_engine._validate_connector_output_duckdb(
        conn,
        out_nomint,
        allowed_source_shas=frozenset(p.sha256 for p in out_nomint.source_pins),
        allow_tier2_mint=False,
    )
