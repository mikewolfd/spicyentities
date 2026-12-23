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
            pq.write_table(pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path)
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

    new_sys_defs = {**connector_engine.SYSTEM_DEFINITIONS, **frag["guards"]["system_definitions"]}
    new_sys_kinds = {
        **connector_engine.SYSTEM_KINDS,
        **{spec["system"]: spec["entity_kind"] for spec in frag["refspec"]["definitions"].values()},
        "pudl_ex21_sub": "organization",
    }
    new_rel_types = {
        **connector_engine.RELATIONSHIP_TYPES,
        **{rt: (tuple(pair[0]), tuple(pair[1])) for rt, pair in frag["guards"]["relationship_types"].items()},
    }
    new_asserters = {**connector_engine.RELATIONSHIP_ASSERTERS, **frag["guards"]["relationship_asserters"]}
    new_loc_ns = {**connector_engine.LOCATOR_NAMESPACES, **frag["guards"]["locator_namespaces"]}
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
        **{spec["system"]: spec["pattern"] for spec in frag["refspec"]["definitions"].values()},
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


def _pin_parquet(tmp_path: Path, name: str, rows: list[dict[str, Any]], system: str = "lei") -> ConnectorInputPin:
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
        for tbl_name, col_lbl in (("c_obs", "entity_obs"), ("c_id", "id_claim"), ("c_lbl", "label_claim")):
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
            assert cnt == 0, f"{label}: {cnt} {col_lbl} anchor(s) collide with open_held_keys!"
    finally:
        con.close()


def _build_synthetic_gleif_pins(tmp_path: Path) -> dict[str, ConnectorInputPin]:
    # LEIs (all valid 20-char ISO 17442 shapes)
    lei_child = "5493001KJTIIGC8Y1R12"       # Active ISSUED bank (RA000744 FDIC cert 3511)
    lei_direct = "7H6GLXDRUGQFU57RNE97"      # Active ISSUED CO holding co (RA000599 CO SOS 3511 -> Kill #6 test!)
    lei_ult = "KB1H1DSPRFMYMCUFXT09"         # Active ISSUED SEC registrant (RA000665 SEC 3511 -> Kill #6 test!)
    lei_fund = "001GPB6A9XPE8XJICC14"        # FUND category -> MUST be excluded!
    lei_retired = "B4TYDEB6GKMZO031MB27"     # RETIRED -> gleif-status-held!
    lei_lapsed = "529900T8BM49AURSDO55"      # LAPSED -> historical only!
    lei_cyc_a = "549300AAAA1111111101"       # 2-cycle A <-> B
    lei_cyc_b = "549300BBBB2222222202"       # 2-cycle A <-> B with acyclic bridge B -> C!
    lei_cyc_c = "549300CCCC3333333303"       # 2-cycle C <-> D
    lei_cyc_d = "549300DDDD4444444404"       # 2-cycle C <-> D

    lei2_rows = [
        {
            "lei": lei_child, "legal_name": "First Example National Bank", "legal_jurisdiction": "US",
            "hq_country": "US", "hq_region": "US-IL", "entity_category": "GENERAL",
            "entity_status": "ACTIVE", "registration_status": "ISSUED",
            "registration_authority_id": FDIC_GLEIF_RA_CODE, "registration_authority_entity_id": "3511",
            "gleif_ra_entity": "RA000744|US|3511", "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_direct, "legal_name": "Rocky Mountain Holdco LLC", "legal_jurisdiction": "US-CO",
            "hq_country": "US", "hq_region": "US-CO", "entity_category": "GENERAL",
            "entity_status": "ACTIVE", "registration_status": "ISSUED",
            "registration_authority_id": "RA000599", "registration_authority_entity_id": "3511",
            "gleif_ra_entity": "RA000599|US-CO|3511", "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_ult, "legal_name": "Apex Ultimate Parent Corp", "legal_jurisdiction": "US",
            "hq_country": "US", "hq_region": "US-NY", "entity_category": "GENERAL",
            "entity_status": "ACTIVE", "registration_status": "ISSUED",
            "registration_authority_id": SEC_EDGAR_GLEIF_RA_CODE, "registration_authority_entity_id": "3511",
            "gleif_ra_entity": "RA000665|US|3511", "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_fund, "legal_name": "Example Mutual Fund", "legal_jurisdiction": "US",
            "hq_country": "US", "hq_region": "US-MA", "entity_category": "FUND",
            "entity_status": "ACTIVE", "registration_status": "ISSUED",
            "registration_authority_id": SEC_EDGAR_GLEIF_RA_CODE, "registration_authority_entity_id": "S000005113",
            "gleif_ra_entity": "RA000665|US|S000005113", "last_update_date": "2026-11-01T00:00:00Z",
        },
        {
            "lei": lei_retired, "legal_name": "Retired Shell Inc", "legal_jurisdiction": "US",
            "hq_country": "US", "hq_region": "US-DE", "entity_category": "GENERAL",
            "entity_status": "INACTIVE", "registration_status": "RETIRED",
            "registration_authority_id": "RA000602", "registration_authority_entity_id": "99999",
            "gleif_ra_entity": "RA000602|US|99999", "last_update_date": "2024-06-01T00:00:00Z",
        },
        {
            "lei": lei_lapsed, "legal_name": "Lapsed Regional Corp", "legal_jurisdiction": "US",
            "hq_country": "US", "hq_region": "US-TX", "entity_category": "GENERAL",
            "entity_status": "ACTIVE", "registration_status": "LAPSED",
            "registration_authority_id": "RA000608", "registration_authority_entity_id": "18839113",
            "gleif_ra_entity": "RA000608|US|18839113", "last_update_date": "2025-05-01T00:00:00Z",
        },
        *[
            {
                "lei": lei_val, "legal_name": f"Cycle Entity {idx}", "legal_jurisdiction": "US",
                "hq_country": "US", "hq_region": "US-DE", "entity_category": "GENERAL",
                "entity_status": "ACTIVE", "registration_status": "ISSUED",
                "registration_authority_id": None, "registration_authority_entity_id": None,
                "gleif_ra_entity": None, "last_update_date": "2026-11-01T00:00:00Z",
            }
            for idx, lei_val in enumerate((lei_cyc_a, lei_cyc_b, lei_cyc_c, lei_cyc_d), start=1)
        ],
    ]

    rr_rows = [
        # Valid publishable direct consolidation (ACCOUNTS_FILING + FULLY_CORROBORATED + PUBLISHED + ACTIVE)
        {
            "child_lei": lei_child, "child_node_type": "LEI",
            "parent_lei": lei_direct, "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE", "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED", "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": "https://www.sec.gov/Archives/edgar/data/1/10k.htm",
            "relationship_period_start": "2020-01-01T00:00:00Z", "relationship_period_end": None,
            "accounting_period_start": "2025-01-01T00:00:00Z", "accounting_period_end": "2025-12-31T00:00:00Z",
            "document_filing_period_start": "2026-02-20T00:00:00Z", "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Valid publishable ultimate consolidation (distinct predicate gleif_ultimate_parent!)
        {
            "child_lei": lei_child, "child_node_type": "LEI",
            "parent_lei": lei_ult, "parent_node_type": "LEI",
            "relationship_type": "IS_ULTIMATELY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE", "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED", "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": "https://www.sec.gov/Archives/edgar/data/1/10k.htm",
            "relationship_period_start": "2020-01-01T00:00:00Z", "relationship_period_end": None,
            "accounting_period_start": "2025-01-01T00:00:00Z", "accounting_period_end": "2025-12-31T00:00:00Z",
            "document_filing_period_start": "2026-02-20T00:00:00Z", "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Uncorroborated ENTITY_SUPPLIED_ONLY edge on lei_direct -> lei_ult: MUST go internal_evidence_only + review_queue
        # WITHOUT colliding with open_held_keys for lei_direct or lei_ult!
        {
            "child_lei": lei_direct, "child_node_type": "LEI",
            "parent_lei": lei_ult, "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE", "registration_status": "PUBLISHED",
            "validation_sources": "ENTITY_SUPPLIED_ONLY", "validation_documents": "OTHER_OFFICIAL_DOCUMENTS",
            "validation_reference": None,
            "relationship_period_start": "2022-01-01T00:00:00Z", "relationship_period_end": None,
            "accounting_period_start": None, "accounting_period_end": None,
            "document_filing_period_start": None, "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Fund edge: MUST be excluded under Condition 1!
        {
            "child_lei": lei_fund, "child_node_type": "LEI",
            "parent_lei": lei_ult, "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE", "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED", "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": None,
            "relationship_period_start": "2020-01-01T00:00:00Z", "relationship_period_end": None,
            "accounting_period_start": None, "accounting_period_end": None,
            "document_filing_period_start": None, "document_filing_period_end": None,
            "last_update_date": "2026-11-01T00:00:00Z",
        },
        # Retired child edge: MUST trigger gleif-status-held and emit ZERO rel_claim!
        {
            "child_lei": lei_retired, "child_node_type": "LEI",
            "parent_lei": lei_ult, "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE", "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED", "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": None,
            "relationship_period_start": "2018-01-01T00:00:00Z", "relationship_period_end": None,
            "accounting_period_start": None, "accounting_period_end": None,
            "document_filing_period_start": None, "document_filing_period_end": None,
            "last_update_date": "2024-06-01T00:00:00Z",
        },
        # Lapsed child edge: held as historical/uncorroborated, never publishable!
        {
            "child_lei": lei_lapsed, "child_node_type": "LEI",
            "parent_lei": lei_ult, "parent_node_type": "LEI",
            "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
            "relationship_status": "ACTIVE", "registration_status": "PUBLISHED",
            "validation_sources": "FULLY_CORROBORATED", "validation_documents": "ACCOUNTS_FILING",
            "validation_reference": None,
            "relationship_period_start": "2019-01-01T00:00:00Z", "relationship_period_end": None,
            "accounting_period_start": None, "accounting_period_end": None,
            "document_filing_period_start": None, "document_filing_period_end": None,
            "last_update_date": "2025-05-01T00:00:00Z",
        },
        # Two cycles (A<->B and C<->D) connected by an acyclic inter-SCC bridge (B -> C)!
        *[
            {
                "child_lei": s, "child_node_type": "LEI",
                "parent_lei": t, "parent_node_type": "LEI",
                "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY",
                "relationship_status": "ACTIVE", "registration_status": "PUBLISHED",
                "validation_sources": "FULLY_CORROBORATED", "validation_documents": "ACCOUNTS_FILING",
                "validation_reference": "https://example.org/accounts",
                "relationship_period_start": "2021-01-01T00:00:00Z", "relationship_period_end": None,
                "accounting_period_start": None, "accounting_period_end": None,
                "document_filing_period_start": None, "document_filing_period_end": None,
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
        {"fdic_cert": "3511", "bank_name": "First Example National Bank", "state": "IL", "active": True},
    ]

    return {
        "gleif_lei2": _pin_parquet(tmp_path, "gleif_lei_entities", lei2_rows),
        "gleif_rr": _pin_parquet(tmp_path, "gleif_relationships", rr_rows),
        "gleif_repex": _pin_parquet(tmp_path, "gleif_reporting_exceptions", repex_rows),
        "gleif_bic": _pin_parquet(tmp_path, "gleif_bic", [{"bic": "CHASUS33XXX", "lei": lei_child}], system="bic"),
        "gleif_mic": _pin_parquet(tmp_path, "gleif_mic", [{"mic": "XNYS", "lei": lei_ult}], system="mic"),
        "gleif_isin": _pin_parquet(tmp_path, "gleif_isin", [{"isin": "US46625H1005", "lei": lei_ult}], system="lei"),
        "gleif_oc": _pin_parquet(tmp_path, "gleif_oc", [{"oc_id": "us_co/3511", "lei": lei_direct}], system="lei"),
        "fdic_reference": _pin_parquet(tmp_path, "fdic_ref", fdic_ref_rows, system="fdic_cert"),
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
    assert all(r["relationship_type"] in {"gleif_direct_parent", "gleif_ultimate_parent"} for r in rels)
    # Condition 1: ZERO edges from repex!
    assert all("repex" not in r["evidence_locator"].lower() and "repex" not in r["asserted_by"].lower() for r in rels)
    # Condition 1: ZERO fund edges!
    assert all(r["subject_identifier"] != "001GPB6A9XPE8XJICC14" for r in rels)

    pub_rels = [r for r in rels if r["audience"] == "publishable"]
    int_rels = [r for r in rels if r["audience"] == "internal_evidence_only"]

    # Publishable: child->direct (direct), child->ult (ultimate), AND acyclic inter-SCC bridge cyc_b->cyc_c!
    assert {(r["relationship_type"], r["subject_identifier"], r["object_identifier"]) for r in pub_rels} == {
        ("gleif_direct_parent", "5493001KJTIIGC8Y1R12", "7H6GLXDRUGQFU57RNE97"),
        ("gleif_ultimate_parent", "5493001KJTIIGC8Y1R12", "KB1H1DSPRFMYMCUFXT09"),
        ("gleif_direct_parent", "549300BBBB2222222202", "549300CCCC3333333303"),
    }
    # Condition 3: RELATIONSHIP_PERIOD kept separate from ACCOUNTING_PERIOD & DOCUMENT_FILING_PERIOD!
    direct_edge = next(r for r in pub_rels if r["subject_identifier"] == "5493001KJTIIGC8Y1R12" and r["relationship_type"] == "gleif_direct_parent")
    assert direct_edge["valid_from"] == date(2020, 1, 1)
    assert direct_edge["valid_through"] is None
    ev_json = json.loads(direct_edge["evidence_locator"].split("#", 1)[1])
    assert ev_json["period_type"] == "RELATIONSHIP_PERIOD"
    assert ev_json["accounting_period"] == ["2025-01-01T00:00:00Z", "2025-12-31T00:00:00Z"]
    assert ev_json["document_filing_period"] == ["2026-02-20T00:00:00Z", None]

    # Condition 2: ENTITY_SUPPLIED_ONLY direct->ult stays internal_evidence_only!
    assert len(int_rels) == 1
    assert (int_rels[0]["subject_identifier"], int_rels[0]["object_identifier"]) == (
        "7H6GLXDRUGQFU57RNE97",
        "KB1H1DSPRFMYMCUFXT09",
    )

    # Review queue checks: retired status hold + uncorroborated holds + 4 intra-SCC cycle holds!
    q_rows = out.judgement_or_queue.to_pylist()
    q_by_ruling = {}
    for q in q_rows:
        q_by_ruling.setdefault(q["ruling"], []).append(q)
    assert len(q_by_ruling[RULING_STATUS_HELD]) == 1
    assert len(q_by_ruling[RULING_UNCORROBORATED_HELD]) == 2  # ENTITY_SUPPLIED_ONLY + LAPSED child
    assert len(q_by_ruling[RULING_PARENT_CYCLE_HELD]) == 4  # A->B, B->A, C->D, D->C

    # Kill #6 & Crosswalks: composite gleif_ra_entity on all 3 non-cycle LEIs; fdic_cert ONLY on RA000744 bank!
    id_claims = out.id_claim.to_pylist()
    ra_claims = {(c["anchor_identifier"], c["source_identifier"]) for c in id_claims if c["source_system"] == "gleif_ra_entity"}
    assert ra_claims == {
        ("5493001KJTIIGC8Y1R12", "RA000744|US|3511"),
        ("7H6GLXDRUGQFU57RNE97", "RA000599|US-CO|3511"),
        ("KB1H1DSPRFMYMCUFXT09", "RA000665|US|3511"),
    }
    fdic_claims = [(c["anchor_identifier"], c["source_identifier"]) for c in id_claims if c["source_system"] == "fdic_cert"]
    # ONLY RA000744 bank receives fdic_cert; CO SOS RA000599 and SEC RA000665 with bare "3511" are BLOCKED!
    assert fdic_claims == [("5493001KJTIIGC8Y1R12", "3511")]
    # BIC & MIC attached; ZERO ISIN or OpenCorporates emitted under public_clean!
    assert [(c["anchor_identifier"], c["source_identifier"]) for c in id_claims if c["source_system"] == "bic"] == [
        ("5493001KJTIIGC8Y1R12", "CHASUS33XXX")
    ]
    assert [(c["anchor_identifier"], c["source_identifier"]) for c in id_claims if c["source_system"] == "mic"] == [
        ("KB1H1DSPRFMYMCUFXT09", "XNYS")
    ]
    assert all(c["source_system"] not in {"isin", "oc", "opencorporates"} for c in id_claims)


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

    orgs = pq.read_table(build_res.tables_dir / "linked/organizations.parquet").to_pylist()
    gleif_orgs = [o for o in orgs if o["org_kind"] == "gleif_legal_entity"]
    assert len(gleif_orgs) == 5  # child, direct, ult, cyc_b, cyc_c (all ref_org:*)
    assert all(o["org_id"].startswith("ref_org:") for o in gleif_orgs)

    rels = pq.read_table(build_res.tables_dir / "linked/entity-relationships.parquet").to_pylist()
    gleif_rels = [r for r in rels if r["asserted_by"] == "gleif:rr-cdf"]
    assert len(gleif_rels) == 4
    assert sum(1 for r in gleif_rels if r["audience"] == "publishable") == 3
    assert sum(1 for r in gleif_rels if r["audience"] == "internal_evidence_only") == 1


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
    assert doc["derived_tables"]["ultimate_controllers"]["assertion_basis_constant"] == "derived"
    assert doc["derived_tables"]["ultimate_controllers"]["isolated_from_entity_graph_cycle_edges"] is True

