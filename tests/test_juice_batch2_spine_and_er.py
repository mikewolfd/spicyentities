"""Tests for Juice Tier-0 Batch 2: J0-1 Two-Phase Spine, CrossConnectorReconciler, ErCascade auto-load, and build pin propagation."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import build as build_mod
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    _propagate_shared_per_connector_pins,
    connector_phase,
    run_connectors,
)
from spicyentities.connector_spec import ConnectorContext, ConnectorInputPin
from spicyentities.connectors.gleif_rr import GleifRrConnector
from spicyentities.connectors.pudl_ex21 import PudlEx21Connector
from spicyentities.connectors.sec_edgar_spine import SecEdgarSpineConnector
from spicyentities.connectors.state_charters import StateChartersConnector
from spicyentities.er_cascade.calibration import (
    CalibrationArtifact,
    Stage3Config,
    default_challenge_jsonl_path,
    train_and_calibrate_stage3,
)
from spicyentities.er_cascade.runner import (
    CROSS_RECONCILE_METHOD_VERSION,
    RULING_CROSS_NAME_STATE_HELD,
    BlindAuditReceipt,
    CascadeConfig,
    CascadeGateError,
    CrossConnectorReconciler,
    ErCascadeConnector,
    is_distinctive_legal_org_name,
    load_entity_cards_from_tables,
    org_precision_gate,
    stratum_key_for_pair,
)
from spicyentities.fixtures import write_fixture_ledger
from tests.test_connector_gleif_rr import _OfflineDdkBackend
from tests.test_er_cascade import _generate_calibrated_training_dataset

AS_OF = date(2026, 12, 24)


def _pin_parquet(
    path: Path, rows: list[dict[str, Any]], *, system: str = "sec"
) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope=f"test:{path.stem}",
    )


def _make_base_snapshot(tmp_path: Path) -> tuple[Any, Path]:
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
    return base, ledger_tail


def _make_dummy_calibration(_tmp_path: Path) -> CalibrationArtifact:
    examples = _generate_calibrated_training_dataset(n_pairs=600, seed=20261224)
    return train_and_calibrate_stage3(
        examples,
        config=Stage3Config(n_splits=5, max_ece=0.03, strict_gate=True),
    )


def test_connector_phase_ordering_and_shared_gleif_pin_propagation(
    tmp_path: Path,
) -> None:
    assert connector_phase(SecEdgarSpineConnector()) == 0
    assert connector_phase(GleifRrConnector()) == 0
    assert connector_phase(PudlEx21Connector()) == 1
    assert connector_phase(StateChartersConnector()) == 1
    assert connector_phase(CrossConnectorReconciler()) == 2
    assert connector_phase(ErCascadeConnector()) == 2

    pin_lei2 = _pin_parquet(tmp_path / "lei2.parquet", [{"lei": "X"}], system="lei")
    pin_rr = _pin_parquet(tmp_path / "rr.parquet", [{"child_lei": "X"}], system="lei")

    per_conn = {"gleif_rr": {"gleif_lei2": pin_lei2, "gleif_rr": pin_rr}}
    prop_engine = _propagate_shared_per_connector_pins(per_conn)
    assert prop_engine["sec-capital-markets"]["gleif_lei2"] == pin_lei2
    assert prop_engine["sec-capital-markets"]["gleif_rr"] == pin_rr
    assert prop_engine["banks-fdic-lei-sam"]["gleif_lei2"] == pin_lei2
    assert "gleif_rr" not in prop_engine["banks-fdic-lei-sam"]

    prop_build = build_mod._propagate_shared_connector_pins(per_conn)
    assert prop_build is not None
    assert prop_build["sec-capital-markets"]["gleif_lei2"] == pin_lei2
    assert prop_build["sec-capital-markets"]["gleif_rr"] == pin_rr
    assert prop_build["banks-fdic-lei-sam"]["gleif_lei2"] == pin_lei2


def test_two_phase_spine_unlocks_pudl_ex21_gleif_charters_and_er_cascade(
    tmp_path: Path,
) -> None:
    """End-to-end 3-phase run_connectors(): Phase 1A -> Phase 1B -> Phase 2 (reconcile + er-cascade)."""
    base, ledger_tail = _make_base_snapshot(tmp_path)

    # Pick an active SAM UEI from the frozen base snapshot for Phase-2 reconciliation test.
    base_orgs = pq.read_table(base.tables["linked/organizations"]).to_pylist()
    base_ids = pq.read_table(base.tables["linked/entity-identifiers"]).to_pylist()
    sam_ids = [
        r for r in base_ids if r["source_system"] == "sam" and r["audience"] == "publishable"
    ]
    assert sam_ids
    sam_org = next(o for o in base_orgs if o["org_id"] == sam_ids[0]["org_id"])

    # Phase 1A Pin 1: sec_edgar_spine mints parent CIK 0009001001 & sub CIK 0009002002 (NOT in base!).
    edgar_pin = _pin_parquet(
        tmp_path / "inputs" / "sec_edgar_entities.parquet",
        [
            {
                "cik": "0009001001",
                "entity_name": "Cascadia Robotics Holdings Inc.",
                "entity_type": "operating",
                "sic": "3571",
                "ein": "471234567",
                "state_of_incorporation": "OR",
                "tickers": ["CRHI"],
                "exchanges": ["NYSE"],
                "former_names_json": json.dumps(
                    [{"name": "Cascadia Automation Inc.", "from": "2018-01-01", "to": "2021-12-31"}]
                ),
                "latest_filing_date": "2026-03-01",
                "has_10k": True,
                "has_13f": False,
                "has_form_d": False,
                "source_locator": "CIK0009001001.json",
            },
            {
                "cik": "0009002002",
                "entity_name": "Cascadia Actuators Corp.",
                "entity_type": "operating",
                "sic": "3571",
                "ein": "479876543",
                "state_of_incorporation": "OR",
                "tickers": [],
                "exchanges": [],
                "former_names_json": "[]",
                "latest_filing_date": "2026-03-01",
                "has_10k": True,
                "has_13f": False,
                "has_form_d": False,
                "source_locator": "CIK0009002002.json",
            },
        ],
        system="sec",
    )

    # Phase 1A Pin 2: gleif_rr mints active US RA LEIs for OR (hyphenated) and TX (41-zero + bidi!).
    lei_or = "549300OR000000000001"
    lei_tx = "549300TX000000000002"
    gleif_lei2_pin = _pin_parquet(
        tmp_path / "inputs" / "gleif_lei_entities.parquet",
        [
            {
                "lei": lei_or,
                "legal_name": "Willamette Precision Instruments Inc.",
                "legal_jurisdiction": "US-OR",
                "hq_country": "US",
                "hq_region": "US-OR",
                "entity_category": "GENERAL",
                "entity_status": "ACTIVE",
                "registration_status": "LAPSED",  # Active US legal entity with lapsed LEI fee!
                "registration_authority_id": "RA000631",
                "registration_authority_entity_id": "000004-14",
                "gleif_ra_entity": "RA000631|US-OR|000004-14",
                "last_update_date": "2025-06-01T00:00:00Z",
            },
            {
                "lei": lei_tx,
                "legal_name": "Brazos Aerospace Systems LLC",
                "legal_jurisdiction": "US-TX",
                "hq_country": "US",
                "hq_region": "US-TX",
                "entity_category": "GENERAL",
                "entity_status": "ACTIVE",
                "registration_status": "ISSUED",
                "registration_authority_id": "RA000637",
                "registration_authority_entity_id": "\u202d" + ("0" * 30) + "803713083\u202c",
                "gleif_ra_entity": None,
                "last_update_date": "2026-11-01T00:00:00Z",
            },
        ],
        system="lei",
    )
    gleif_rr_pin = _pin_parquet(
        tmp_path / "inputs" / "gleif_relationships.parquet",
        [
            {
                "child_lei": lei_or,
                "child_node_type": "LEI",
                "parent_lei": lei_tx,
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
            }
        ],
        system="lei",
    )

    # Phase 1B Pin 1: pudl_ex21 references Phase-1A parent CIK 0009001001 + both resolved & unminted sub CIKs!
    pudl_pin = _pin_parquet(
        tmp_path / "inputs" / "pudl_ex21.parquet",
        [
            {
                "filename_sec10k": "0009001001-23-000001.txt",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": "9001001",
                "parent_company_name": "Cascadia Robotics Holdings Inc.",
                "subsidiary_company_name": "Cascadia Actuators Corp.",
                "subsidiary_company_location": "Oregon",
                "fraction_owned": 1.0,
                "subsidiary_cik": "9002002",  # Case A1: resolved in Phase 1A!
            },
            {
                "filename_sec10k": "0009001001-23-000001.txt",
                "report_date": date(2023, 12, 31),
                "parent_company_cik": "9001001",
                "parent_company_name": "Cascadia Robotics Holdings Inc.",
                "subsidiary_company_name": "Cascadia Sensors LLC",
                "subsidiary_company_location": "Oregon",
                "fraction_owned": 1.0,
                "subsidiary_cik": "9003003",  # Case A2: unminted sub CIK -> id_claim onto pudl_ex21_sub!
            },
        ],
        system="sec",
    )

    # Phase 1B Pin 2: state_charters matching Phase-1A GLEIF OR/TX LEIs + Phase-2 same-state SEC org!
    charters_pin = _pin_parquet(
        tmp_path / "inputs" / "state_business_charters.parquet",
        [
            {
                "state_charter_id": "US-OR|00000414",
                "jurisdiction": "US-OR",
                "charter_number_raw": "00000414",
                "legal_name": "Willamette Precision Instruments Incorporated",  # registered_key == Inc!
                "status_norm": "unknown",
                "status_raw": None,  # OR active-only fix!
                "formation_date": date(2015, 3, 1),
                "dissolution_date": None,
                "release_date": AS_OF,
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-TX|0803713083",
                "jurisdiction": "US-TX",
                "charter_number_raw": "0803713083",
                "legal_name": "Brazos Aerospace Systems LLC",
                "status_norm": "active",
                "status_raw": "In existence",
                "formation_date": date(2019, 6, 15),
                "dissolution_date": None,
                "release_date": AS_OF,
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "source_locator_json": "{}",
            },
            # Exact same-state (OR) legal-name match to Phase-1A SEC issuer Cascadia Robotics Holdings Inc.!
            {
                "state_charter_id": "US-OR|99887766",
                "jurisdiction": "US-OR",
                "charter_number_raw": "99887766",
                "legal_name": "Cascadia Robotics Holdings Inc.",
                "status_norm": "unknown",
                "status_raw": None,
                "formation_date": date(2017, 1, 10),
                "dissolution_date": None,
                "release_date": AS_OF,
                "registered_agent_name_raw": None,
                "registered_agent_name_norm": None,
                "source_locator_json": "{}",
            },
        ],
        system="state_charter",
    )

    reconciler = CrossConnectorReconciler()
    er_conn = ErCascadeConnector(
        cards=(),  # Empty -> triggers auto_load_cards over FULL Phase-1+base catalog!
        calibration_artifact=_make_dummy_calibration(tmp_path),
        config=CascadeConfig(
            emit_mode="review_queue",
            challenge_path=default_challenge_jsonl_path(),
        ),
    )

    out_dir = tmp_path / "two_phase_out"
    res = run_connectors(
        base,
        [
            SecEdgarSpineConnector(),
            GleifRrConnector(),
            PudlEx21Connector(),
            StateChartersConnector(),
            reconciler,
            er_conn,
        ],
        output_dir=out_dir,
        ledger=ledger_tail,
        options=EngineOptions(
            as_of=AS_OF,
            allow_tier2_mint=True,
            two_phase=True,
            run_precision_gate=False,
        ),
        input_pins={
            "sec_edgar_entities": edgar_pin,
            "gleif_lei2": gleif_lei2_pin,
            "gleif_rr": gleif_rr_pin,
            "pudl_ex21": pudl_pin,
            "state_business_charters": charters_pin,
        },
    )

    assert len(res.connector_summaries) == 6
    ids = pq.read_table(res.tables_dir / "linked/entity-identifiers.parquet").to_pylist()
    rels = pq.read_table(res.tables_dir / "linked/entity-relationships.parquet").to_pylist()
    rq = pq.read_table(res.tables_dir / "linked/review-queue.parquet").to_pylist()

    # 1. Phase 1B pudl_ex21 saw Phase 1A sec_edgar_spine CIKs and emitted BOTH edges + subsidiary_cik id_claims!
    ex21_rels = [r for r in rels if r["relationship_type"] == "pudl_ex21_subsidiary_of"]
    assert len(ex21_rels) == 2
    assert any(
        r["subject_system"] == "sec"
        and r["subject_identifier"] == "0009002002"
        and r["object_identifier"] == "0009001001"
        for r in ex21_rels
    )
    # Unminted sub CIK 0009003003 attached via id_claim onto pudl_ex21_sub ref_org!
    assert any(
        r["source_system"] == "sec" and r["source_identifier"] == "0009003003"
        for r in ids
    )

    # 2. Phase 1B state_charters bridged BOTH Phase-1A GLEIF US LEIs (OR hyphenated + TX 41-zero/bidi)!
    oid_by_lei = {
        r["source_identifier"]: r["org_id"]
        for r in ids
        if r["source_system"] == "lei"
    }
    oid_by_charter = {
        r["source_identifier"]: r["org_id"]
        for r in ids
        if r["source_system"] == "state_charter"
    }
    assert oid_by_charter["US-OR|00000414"] == oid_by_lei[lei_or]
    assert oid_by_charter["US-TX|0803713083"] == oid_by_lei[lei_tx]

    # 3. Phase 2 CrossConnectorReconciler found Cascadia Robotics (OR SEC <-> OR state_charter)
    #    and held it fail-closed in review_queue (zero un-audited auto-merges!).
    assert reconciler.last_stats["name_state_proposals"] >= 1
    assert reconciler.last_stats["judgements_emitted"] == 0
    cross_q = [r for r in rq if r["ruling"] == RULING_CROSS_NAME_STATE_HELD]
    assert any("99887766" in str(r.get("detail", "")) for r in cross_q)

    # 4. Phase 2 ErCascadeConnector auto-loaded Phase-1+base cards (Tier-1 + Tier-2) cleanly
    #    and discovered the Phase-1A SEC <-> Phase-1B OR state_charter candidate pair!
    assert er_conn.last_result is not None
    admitted = er_conn.last_result.blocking.admitted_cards
    assert "sec:0009001001" in admitted
    assert "state_charter:US-OR|99887766" in admitted
    assert f"lei:{lei_or}" in admitted
    assert f"lei:{lei_tx}" in admitted
    assert er_conn.last_result.blocking.stats["surviving_candidates"] >= 1
    assert er_conn.last_result.emit_mode == "review_queue"
    assert sam_org["org_id"] is not None


def test_cross_connector_reconciler_negative_controls_and_org_precision_gate(
    tmp_path: Path,
) -> None:
    """Planted negative-control traps MUST NOT match in CrossConnectorReconciler; org_precision_gate fails closed."""
    # Unit checks on is_distinctive_legal_org_name
    assert is_distinctive_legal_org_name("Cascadia Robotics Holdings Inc.") is True
    assert is_distinctive_legal_org_name("Holdings LLC") is False
    assert is_distinctive_legal_org_name("Capital Partners LLC") is False
    assert is_distinctive_legal_org_name("First Services Inc.") is False
    assert is_distinctive_legal_org_name("CT Corporation System") is False
    assert is_distinctive_legal_org_name("Corporation Service Company") is False
    assert is_distinctive_legal_org_name("Plain Name Without Designator") is False

    base_dir = tmp_path / "tables"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    orig_p = base_dir / "originals.parquet"
    dummy_sha = "a" * 64
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "sha256": dummy_sha,
                    "byte_size": 10,
                    "media_type": "application/octet-stream",
                    "first_seen_at": None,
                    "storage_locator": "sources/test",
                }
            ]
        ),
        orig_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                # True positive pair: SAM vs TX state_charter, unique distinctive name in TX
                {"org_id": "org:tp_sam", "canonical_name": "Obsidian Photonics LLC", "org_kind": "sam_entity", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:tp_ch", "canonical_name": "Obsidian Photonics L.L.C.", "org_kind": "state_registered_entity", "state": "TX", "status": "active", "audience": "publishable"},
                # Negative 1: Bare generic token ("Holdings LLC") -> BLOCKED
                {"org_id": "org:gen_sam", "canonical_name": "Holdings LLC", "org_kind": "sam_entity", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:gen_ch", "canonical_name": "Holdings LLC", "org_kind": "state_registered_entity", "state": "TX", "status": "active", "audience": "publishable"},
                # Negative 2: Legal-form mismatch ("Inc" vs "LLC") -> BLOCKED
                {"org_id": "org:form_sam", "canonical_name": "Redwood Turbine Inc.", "org_kind": "sam_entity", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:form_ch", "canonical_name": "Redwood Turbine LLC", "org_kind": "state_registered_entity", "state": "TX", "status": "active", "audience": "publishable"},
                # Negative 3: Cross-state mismatch (TX vs CA) -> BLOCKED
                {"org_id": "org:st_sam", "canonical_name": "Zephyr Avionics LLC", "org_kind": "sam_entity", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:st_ch", "canonical_name": "Zephyr Avionics LLC", "org_kind": "state_registered_entity", "state": "CA", "status": "active", "audience": "publishable"},
                # Negative 4: Ambiguous 2 charters in same state -> BLOCKED
                {"org_id": "org:amb_sam", "canonical_name": "Granite Foundry LLC", "org_kind": "sam_entity", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:amb_ch1", "canonical_name": "Granite Foundry LLC", "org_kind": "state_registered_entity", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:amb_ch2", "canonical_name": "Granite Foundry LLC", "org_kind": "state_registered_entity", "state": "TX", "status": "active", "audience": "publishable"},
                # Negative 5: Private sec_reporting_trust -> BLOCKED
                {"org_id": "org:tr_sec", "canonical_name": "Cobalt Family Holdings LLC", "org_kind": "sec_reporting_trust", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:tr_ch", "canonical_name": "Cobalt Family Holdings LLC", "org_kind": "state_registered_entity", "state": "TX", "status": "active", "audience": "publishable"},
                # Negative 6: Conflicting once_per_entity (different SAM UEIs) -> BLOCKED
                {"org_id": "org:conf_1", "canonical_name": "Quartz Cryogenics LLC", "org_kind": "sam_entity", "state": "TX", "status": "active", "audience": "publishable"},
                {"org_id": "org:conf_2", "canonical_name": "Quartz Cryogenics LLC", "org_kind": "sec_registrant", "state": "TX", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "org_id": "org:tp_sam", "source_system": "sam", "source_identifier": "AAA111BBB222", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:tp_ch", "source_system": "state_charter", "source_identifier": "US-TX|10001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:gen_sam", "source_system": "sam", "source_identifier": "AAA111BBB223", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:gen_ch", "source_system": "state_charter", "source_identifier": "US-TX|10002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:form_sam", "source_system": "sam", "source_identifier": "AAA111BBB224", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:form_ch", "source_system": "state_charter", "source_identifier": "US-TX|10003", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:st_sam", "source_system": "sam", "source_identifier": "AAA111BBB225", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:st_ch", "source_system": "state_charter", "source_identifier": "US-CA|10004", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:amb_sam", "source_system": "sam", "source_identifier": "AAA111BBB226", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:amb_ch1", "source_system": "state_charter", "source_identifier": "US-TX|10005", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:amb_ch2", "source_system": "state_charter", "source_identifier": "US-TX|10006", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:tr_sec", "source_system": "sec", "source_identifier": "0008880001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "ref_org:tr_ch", "source_system": "state_charter", "source_identifier": "US-TX|10007", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:conf_1", "source_system": "sam", "source_identifier": "AAA111BBB228", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:conf_2", "source_system": "sec", "source_identifier": "0008880002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "org_id": "org:conf_2", "source_system": "sam", "source_identifier": "ZZZ999YYY888", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ]
        ),
        ids_p,
    )
    base_tables = {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "original/originals": orig_p,
    }

    # 1. Default fail-closed (no audit receipt): ONLY Obsidian Photonics LLC proposed, routed to review_queue!
    rec_default = CrossConnectorReconciler()
    out_def = rec_default.extract(
        ConnectorContext(as_of=AS_OF, base_tables=base_tables, scratch_dir=tmp_path / "sc1")
    )
    jq_def = out_def.judgement_or_queue.to_pylist()
    assert len(jq_def) == 1
    assert jq_def[0]["record_kind"] == "review_queue"
    assert jq_def[0]["ruling"] == RULING_CROSS_NAME_STATE_HELD
    assert "org:tp_sam" in jq_def[0]["rationale_or_detail"]
    assert "ref_org:tp_ch" in jq_def[0]["rationale_or_detail"]

    # 2. Underpowered blind audit (200/200 -> LB 0.9851 < 0.99) -> org_precision_gate FAILS CLOSED!
    skey = stratum_key_for_pair("organization", "sam", "state_charter", CROSS_RECONCILE_METHOD_VERSION)
    bad_path = tmp_path / "bad_receipt.json"
    bad_payload = {
        "stratum": skey,
        "method_version": CROSS_RECONCILE_METHOD_VERSION,
        "reviewer_family": "independent-blind-human-audit",
        "bound_method": "clopper_pearson_one_sided_95",
        "frame_N_h": 500,
        "sample_n": 200,
        "successes": 200,
    }
    bad_path.write_text(json.dumps(bad_payload), encoding="utf-8")
    bad_receipt = BlindAuditReceipt(
        stratum=skey,
        method_version=CROSS_RECONCILE_METHOD_VERSION,
        expected_sha256=sha256(bad_path.read_bytes()).hexdigest(),
        frame_N_h=500,
        sample_n=200,
        successes=200,
        receipt_path=bad_path,
    )
    with pytest.raises(CascadeGateError):
        org_precision_gate(bad_receipt, stratum=skey, emitted_positive_count=1)

    # 3. Verified 299/299 blind audit (LB 0.99003 >= 0.99) -> promotes cleanly to positive judgement!
    good_path = tmp_path / "good_receipt.json"
    good_payload = {**bad_payload, "sample_n": 299, "successes": 299}
    good_path.write_text(json.dumps(good_payload), encoding="utf-8")
    good_receipt = BlindAuditReceipt(
        stratum=skey,
        method_version=CROSS_RECONCILE_METHOD_VERSION,
        expected_sha256=sha256(good_path.read_bytes()).hexdigest(),
        frame_N_h=500,
        sample_n=299,
        successes=299,
        receipt_path=good_path,
    )
    rec_audited = CrossConnectorReconciler(org_audit_receipts=good_receipt)
    out_aud = rec_audited.extract(
        ConnectorContext(as_of=AS_OF, base_tables=base_tables, scratch_dir=tmp_path / "sc2")
    )
    jq_aud = out_aud.judgement_or_queue.to_pylist()
    assert len(jq_aud) == 1
    assert jq_aud[0]["record_kind"] == "judgement"
    assert jq_aud[0]["verdict_or_proposed"] == "positive"
    assert jq_aud[0]["audience"] == "publishable"

    # Also verify load_entity_cards_from_tables pre-filters cleanly and excludes sec_reporting_trust!
    cards = load_entity_cards_from_tables(base_tables, as_of=AS_OF, include_tier2=True)
    card_ids = {c.entity_id for c in cards}
    assert "org:tp_sam" in card_ids and "ref_org:tp_ch" in card_ids
    assert "org:tr_sec" not in card_ids
