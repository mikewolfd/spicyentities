"""End-to-end Wave 4 integration tests covering:
- All 3 Wave 4 connectors registered alongside Wave 2 + Wave 3 (32 total) + RefSpec (84 defs)
  + global once_per_entity state_charter multiplicity alignment + OpenDataFoundation enclave gate.
- All Wave 4 queue categories & rulings resolving cleanly in rulings.py.
- All 4 Wave 4 SQL guards tested offline AND in real DataFusion 53 (docspec) with clean & poisoned data.
- org_precision_gate() & org_merge_bearing_counts() (200/200 fail-closed, 299/299 CP pass,
  268/268 1s Wilson pass, er-cascade* & owner:rule-ratification@* non-exempt, seed-fixture@* &
  owner:adjudication exempt, backward-compatible precision_gate()).
- publication.v2.json graphArtifacts.familyShards, derivedTables.ultimate_controllers, and
  powerDiff.{latest,index,history} emission + publish_public.py & ddk_sidecar.py fail-closed checks.
- End-to-end 4A + 4B run_connectors() (mined statutory_agent_stoplist handoff, zero Tier-1 bloat,
  zero private individuals, freeze_base_snapshot() round-trip) and evaluation/datamap hygiene.
"""

from __future__ import annotations

import copy
import json
import os
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from refspec.spicyentities.definitions import EXPECTED_DEFINITION_NAMES

from spicyentities import (
    build as seed_build,
    ddk_sidecar as ds,
    entity_graph,
    guards,
    ledger,
    power_diff as pd_mod,
    precision,
    publish_public as pp,
    rulings,
)
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.bundles import BundleFile, Pins
from spicyentities.dossier import DossierSource
from spicyentities.connector_engine import EngineOptions, run_connectors
from spicyentities.connector_spec import (
    ConnectorInputPin,
    ConnectorSpec,
    validate_connector_registration,
)
from spicyentities.connectors import (
    ALL_CONNECTOR_CLASSES,
    ALL_CONNECTORS,
    WAVE2_CONNECTORS,
    WAVE3_CONNECTORS,
    WAVE4_CONNECTOR_CLASSES,
    WAVE4_CONNECTORS,
    ErCascadeConnector,
    OpenDataFoundationEnclaveConnector,
    StateChartersConnector,
    get_all_connectors,
    get_wave4_connectors,
)
from spicyentities.er_cascade.calibration import Stage3Config, train_and_calibrate_stage3
from spicyentities.er_cascade.features import BlockingConfig, EntityCard, FieldEvidence
from spicyentities.er_cascade.runner import (
    CHALLENGE_JSONL_SHA256,
    CascadeConfig,
    verify_challenge_zero_regressions,
)
from spicyentities.paths import DATAMAP_ROOT, REPO_ROOT
from spicyentities.report import load_challenge
from spicyentities.statutory_agent_stoplist import (
    FANOUT_THRESHOLD,
    mine_statutory_agent_stoplist_duckdb,
    write_stoplist_parquet,
)
from tests.test_connector_engine import _OfflineDdkBackend, write_fixture_ledger
from tests.test_ddk_sidecar import _build_realistic_v68_16_table_export
from tests.test_er_cascade import _generate_calibrated_training_dataset
from tests.test_failcases import _BACKEND as _DOCSPEC_BACKEND
from tests.test_failcases import _mutate as _mutate_seed_rows

AS_OF = date(2026, 12, 24)
SHA_A = "a" * 64
SHA_B = "b" * 64


def _sha256_file(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def _make_parquet_pin(
    directory: Path,
    filename: str,
    table: pa.Table,
    *,
    system: str,
    provenance: str = "retained",
    scope: str = "Wave 4 integration synthetic input",
) -> ConnectorInputPin:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / filename
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance=provenance,
        path=path,
        sha256=_sha256_file(path),
        observed_at="2026-12-24T00:00:00Z",
        scope=scope,
    )


def _df_to_duckdb(sql: str, target_table: str = "projected_relationships") -> str:
    q = sql.replace("${object}", target_table)
    q = q.replace("regexp_like(", "regexp_matches(")
    return q


def _make_org_pins(tmp_path: Path, audit_payloads: dict[str, dict[str, Any]]) -> Pins:
    tmp_path.mkdir(parents=True, exist_ok=True)
    pins_map: dict[str, BundleFile] = {}
    for pin_name, payload in audit_payloads.items():
        path = tmp_path / f"{pin_name}.json"
        raw = json.dumps(payload, sort_keys=True).encode("utf-8")
        path.write_bytes(raw)
        pins_map[pin_name] = BundleFile(
            name=pin_name,
            bundle="wave4-org-audit",
            path=path,
            sha256=sha256(raw).hexdigest(),
            byte_size=len(raw),
            source_url=None,
            fetched_at="2026-12-24T00:00:00Z",
        )
    return Pins(pins_map, key=(str(tmp_path), "wave4-synthetic"))


def _org_judgement(
    idx: int,
    *,
    left_sys: str = "sam",
    right_sys: str = "sec",
    method: str = "er-cascade-stage4@1.0.0",
    actor: str = "connector:er-cascade",
    judgement: str = "positive",
    retracted_at: datetime | None = None,
    entity_kind: str = "organization",
) -> dict[str, Any]:
    return {
        "judgement_id": f"jdg-{idx:016x}",
        "entity_kind": entity_kind,
        "left_source_system": left_sys,
        "left_source_identifier": f"L{idx:06d}",
        "right_source_system": right_sys,
        "right_source_identifier": f"R{idx:06d}",
        "judgement": judgement,
        "evidence_grade": "E4",
        "method_version": method,
        "actor": actor,
        "created_at": datetime(2026, 12, 24, tzinfo=UTC),
        "retracted_at": retracted_at,
        "rationale": f"stage=stage4;p_cal=0.995;locators=[loc:a:{idx},loc:b:{idx}]",
        "audience": "publishable",
    }


def _build_synthetic_calibrator() -> Any:
    """Build a verified synthetic Stage 3 CalibrationArtifact (ECE <= 0.03) with 0 challenge leakage."""
    examples = _generate_calibrated_training_dataset(n_pairs=600, seed=20261224)
    artifact = train_and_calibrate_stage3(
        examples,
        config=Stage3Config(n_splits=5, max_ece=0.03, strict_gate=True),
    )
    assert artifact.gate_passed
    assert artifact.metrics.ece <= 0.03
    return artifact


# ---------------------------------------------------------------------------
# 1. Wave 4 Connector Registry (32 total), RefSpec (113), Multiplicity & Enclave
# ---------------------------------------------------------------------------


def test_wave4_connectors_refspec_multiplicity_enclave_and_lineage() -> None:
    assert len(EXPECTED_DEFINITION_NAMES) == 113
    assert "state-charter-id" in EXPECTED_DEFINITION_NAMES
    required_defs = {stem for stem in guards.SYSTEM_DEFINITIONS.values() if stem is not None}
    assert required_defs <= set(EXPECTED_DEFINITION_NAMES)

    w4 = get_wave4_connectors()
    all_c = get_all_connectors()
    assert len(w4) == 3
    assert len(WAVE4_CONNECTORS) == 3
    assert len(WAVE4_CONNECTOR_CLASSES) == 3
    assert len(WAVE2_CONNECTORS) == 19
    assert len(WAVE3_CONNECTORS) == 10
    assert len(all_c) == 32
    assert len(ALL_CONNECTORS) == 32
    assert len(ALL_CONNECTOR_CLASSES) == 32
    assert [c.name for c in w4] == [
        "state_charters",
        "odf_state_charters_enclave",
        "er-cascade",
    ]
    assert len({c.name for c in all_c}) == 32

    # state_charter registration, grammar, global once_per_entity multiplicity & recovery
    assert guards.SYSTEM_DEFINITIONS["state_charter"] == "state-charter-id"
    assert guards.SYSTEM_KINDS["state_charter"] == "organization"
    assert guards.SYSTEM_SOURCES["state_charter"] == (
        ("bundle-identifier-claims", "source_identifier", False),
    )
    assert "state_charter" not in guards.MULTIPLICITY_OVERRIDES
    assert guards.system_multiplicity("state_charter") == "once_per_entity"
    assert "state_charter" in guards.once_per_entity_systems()
    assert "state_charter" in guards.anchor_recovery_systems()
    assert guards.system_pattern("state_charter") == r"^US-[A-Z]{2}\|[A-Za-z0-9._-]{1,64}$"

    # Relationship & asserter wiring
    assert guards.RELATIONSHIP_TYPES["state_corporate_manager_of"] == (
        ("state_charter",),
        ("state_charter",),
    )
    assert guards.RELATIONSHIP_AUDIENCE_RULES["state_corporate_manager_of"] == rulings.PUBLIC_FEDERAL_RECORDS
    assert guards.RELATIONSHIP_ASSERTERS["state-charter:corporate-officers"] == "state_corporate_managers"

    # Enclave connector MUST fail closed unless include_enclave_sources=True
    odf = OpenDataFoundationEnclaveConnector()
    assert odf.export_tier == "enclave_only"
    blocked = validate_connector_registration(odf, include_enclave_sources=False, allow_tier2_mint=True)
    assert blocked, "OpenDataFoundationEnclaveConnector must be refused without include_enclave_sources=True"
    assert any("enclave" in msg.lower() for msg in blocked)
    allowed = validate_connector_registration(odf, include_enclave_sources=True, allow_tier2_mint=True)
    assert allowed == []

    # Public Wave 4 connectors validate cleanly without include_enclave_sources
    lineage_text = (REPO_ROOT / "evaluation/lineage.md").read_text(encoding="utf-8")
    for connector in (StateChartersConnector(), ErCascadeConnector()):
        assert isinstance(connector, ConnectorSpec)
        assert connector.export_tier == "public_clean"
        assert (
            validate_connector_registration(
                connector,
                include_enclave_sources=False,
                allow_tier2_mint=True,
            )
            == []
        )
    for connector in w4:
        ref = connector.lineage_entry_ref
        assert ref.startswith("evaluation/lineage.md#")
        anchor = ref.split("#", 1)[1]
        assert f'id="{anchor}"' in lineage_text, f"Missing lineage anchor #{anchor}"

    # Verify ErCascadeConnector fails closed if extract() is called without calibration_artifact
    with pytest.raises(ValueError, match="CalibrationArtifact"):
        from spicyentities.connector_spec import ConnectorContext

        ErCascadeConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=Path("/tmp"),
                input_pins={},
                allow_tier2_mint=True,
                include_enclave_sources=False,
            )
        )


# ---------------------------------------------------------------------------
# 2. All Wave 4 Queue Categories & Rulings Resolve Cleanly in rulings.py
# ---------------------------------------------------------------------------


def test_wave4_queue_categories_and_rulings_complete() -> None:
    expected_categories = (
        "state-charter-agent-collision",
        "state-charter-agent-collision-held",
        "state-charter-manager-ambiguous",
        "state-charter-manager-ambiguous-held",
        "state-charter-manager-cycle",
        "state-charter-manager-cycle-held",
        "er-cascade-residual-held",
        "er-cascade-budget-deferred-held",
        "er-cascade-auto-positive-review",
        "er-cascade-llm-abstain-held",
        "er-cascade-anti-chain-cut-held",
    )
    sample_rows = [
        {"queue_id": f"rq-w4-{i:04d}", "category": cat, "method_version": "wave4@1.0", "detail": ""}
        for i, cat in enumerate(expected_categories)
    ]
    ruled = rulings.rule_queue(sample_rows, {})
    assert len(ruled) == len(expected_categories)
    for row in ruled:
        assert row["ruling"] in rulings.RULINGS
        assert row["disposition"] == "held"


# ---------------------------------------------------------------------------
# 3. Evaluation Files (challenge.jsonl 369 items + SHA pin) & Regenerated datamap/
# ---------------------------------------------------------------------------


def test_wave4_challenge_jsonl_pin_and_datamap_declarations() -> None:
    ch_path = REPO_ROOT / "evaluation/challenge.jsonl"
    assert _sha256_file(ch_path) == CHALLENGE_JSONL_SHA256
    items = load_challenge()
    assert len(items) == 369
    cats = {it["category"] for it in items}
    assert "state-charter-registered-agent-collision" in cats
    assert "state-charter-cross-state-non-merge" in cats

    # Both new items must be caught as regressions if proposed as false merges
    ra_left = EntityCard(
        card_id="ra_l",
        entity_kind="organization",
        source_system="state_charter",
        source_identifier="US-CT|0009001",
        canonical_name="Harbor Alpha LLC",
    )
    ra_right = EntityCard(
        card_id="ra_r",
        entity_kind="organization",
        source_system="state_charter",
        source_identifier="US-CT|0009002",
        canonical_name="Harbor Beta LLC",
    )
    rep_ra = verify_challenge_zero_regressions([(ra_left, ra_right)])
    assert rep_ra.passed is False
    assert any("US-CT|0009001" in r for r in rep_ra.regressions)

    xs_left = EntityCard(
        card_id="xs_l",
        entity_kind="organization",
        source_system="state_charter",
        source_identifier="US-CT|0009101",
        canonical_name="Summit Services LLC",
    )
    xs_right = EntityCard(
        card_id="xs_r",
        entity_kind="organization",
        source_system="state_charter",
        source_identifier="US-DE|0009102",
        canonical_name="Summit Services LLC",
    )
    rep_xs = verify_challenge_zero_regressions([(xs_left, xs_right)])
    assert rep_xs.passed is False
    assert any("US-CT|0009101" in r for r in rep_xs.regressions)

    # Regenerated datamap/ carries all 4 Wave 4 guards & state_charter with zero private paths
    answers_odcs = json.loads((DATAMAP_ROOT / "answers/answers.odcs.json").read_text(encoding="utf-8"))
    by_name = {obj["name"]: obj for obj in answers_odcs["schema"]}
    er_guard_map = {q["name"]: q["query"] for q in by_name["entity_resolution"]["quality"]}
    pr_guard_map = {q["name"]: q["query"] for q in by_name["projected_relationships"]["quality"]}

    assert "guard:no-registered-agent-merge" in er_guard_map
    assert "guard:state-charter-no-private-individuals" in er_guard_map
    assert "guard:er-cascade-no-prose-rationale" in er_guard_map
    assert "guard:state-charter-no-private-individuals-relationships" in pr_guard_map
    assert "review_queue" not in pr_guard_map["guard:state-charter-no-private-individuals-relationships"].lower()

    forbidden_tokens = (
        "/" + "Users/",
        "~" + "/",
        "." + "gemini",
        "anti" + "gravity",
        "/" + "private/",
    )
    for path in DATAMAP_ROOT.rglob("*.json"):
        txt = path.read_text(encoding="utf-8")
        for forbidden in forbidden_tokens:
            assert forbidden not in txt, f"Private path token {forbidden!r} leaked into {path}"


# ---------------------------------------------------------------------------
# 4. All 4 Wave 4 SQL Guards: Offline + Real DataFusion 53 (docspec) Tests
# ---------------------------------------------------------------------------


def test_wave4_sql_guards_dialect_and_offline_clean_vs_poisoned() -> None:
    er_guards = {r["name"]: r for r in guards.entity_resolution_guards()}
    pr_guards = {r["name"]: r for r in guards.relationship_guards()}

    w4_er_names = (
        "guard:no-registered-agent-merge",
        "guard:state-charter-no-private-individuals",
        "guard:er-cascade-no-prose-rationale",
    )
    for name in w4_er_names:
        assert name in er_guards
        sql = er_guards[name]["query"]
        assert "regexp_matches(" not in sql  # DataFusion 53 uses regexp_like, never DuckDB regexp_matches
        assert er_guards[name]["mustBe"] == 0

    pr_name = "guard:state-charter-no-private-individuals-relationships"
    assert pr_name in pr_guards
    assert "review_queue" not in pr_guards[pr_name]["query"].lower()
    assert "regexp_matches(" not in pr_guards[pr_name]["query"]

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TABLE entity_identifiers (
                entity_kind VARCHAR, source_system VARCHAR, source_identifier VARCHAR,
                person_id VARCHAR, org_id VARCHAR
            );
            CREATE TABLE entity_redirects (superseded_id VARCHAR, current_id VARCHAR);
            CREATE TABLE entity_judgements (
                judgement_id VARCHAR, entity_kind VARCHAR,
                left_source_system VARCHAR, left_source_identifier VARCHAR,
                right_source_system VARCHAR, right_source_identifier VARCHAR,
                judgement VARCHAR, evidence_grade VARCHAR, method_version VARCHAR,
                retracted_at TIMESTAMP, rationale VARCHAR
            );
            CREATE TABLE review_queue (
                queue_id VARCHAR, entity_kind VARCHAR,
                left_source_system VARCHAR, left_source_identifier VARCHAR,
                right_source_system VARCHAR, right_source_identifier VARCHAR,
                method_version VARCHAR, detail VARCHAR
            );
            CREATE TABLE entity_relationships (
                relationship_key VARCHAR, relationship_type VARCHAR,
                subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR,
                object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR,
                asserted_by VARCHAR
            );
            CREATE TABLE projected_relationships (
                relationship_key VARCHAR, relationship_type VARCHAR,
                subject_kind VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR, subject_entity_id VARCHAR,
                object_kind VARCHAR, object_system VARCHAR, object_identifier VARCHAR, object_entity_id VARCHAR,
                asserted_by VARCHAR
            );
            INSERT INTO entity_identifiers VALUES
                ('organization', 'state_charter', 'US-CT|0001001', NULL, 'ref_org:0000000000000001'),
                ('organization', 'state_charter', 'US-CT|0001002', NULL, 'ref_org:0000000000000002');
            INSERT INTO entity_judgements VALUES
                ('jdg-clean-1', 'organization', 'sam', 'SAM000000001', 'state_charter', 'US-CT|0001001',
                 'positive', 'E4', 'er-cascade-stage4@1.0.0', NULL,
                 'stage=stage4;p_cal=0.996;locators=[spicy-regs:a#1,spicy-regs:b#2]');
            INSERT INTO review_queue VALUES
                ('rq-clean-1', 'organization', 'sam', 'SAM000000002', 'sec', '0000123456',
                 'er-cascade-stage5@1.0.0',
                 'stage=stage5;verdict=abstain;locators=[because-foundation:1]');
            INSERT INTO entity_relationships VALUES
                ('k1', 'state_corporate_manager_of', 'organization', 'state_charter', 'US-CT|0001001',
                 'organization', 'state_charter', 'US-CT|0001002', 'state-charter:corporate-officers');
            INSERT INTO projected_relationships VALUES
                ('k1', 'state_corporate_manager_of', 'organization', 'state_charter', 'US-CT|0001001', 'ref_org:0000000000000001',
                 'organization', 'state_charter', 'US-CT|0001002', 'ref_org:0000000000000002', 'state-charter:corporate-officers');
            """
        )
        for name in w4_er_names:
            assert con.execute(_df_to_duckdb(er_guards[name]["query"])).fetchone()[0] == 0, name
        assert con.execute(_df_to_duckdb(pr_guards[pr_name]["query"])).fetchone()[0] == 0

        # Poison all 4 guards!
        con.execute(
            """
            INSERT INTO entity_judgements VALUES
                ('jdg-ra-bad', 'organization', 'state_charter', 'US-CT|0001001', 'state_charter', 'US-CT|0001002',
                 'positive', 'E4', 'registered-agent@1.0', NULL, 'registered_agent_only'),
                ('jdg-prose-bad', 'organization', 'sam', 'SAM000000001', 'sec', '0000123456',
                 'positive', 'E4', 'er-cascade-stage5@1.0.0', NULL, 'These look like the same company because of name.');
            INSERT INTO entity_identifiers VALUES
                ('person', 'state_charter', 'US-CT|0009999', 'person:0000000000000009', NULL);
            INSERT INTO projected_relationships VALUES
                ('k2', 'state_corporate_manager_of', 'organization', 'state_charter', 'US-CT|0001001', 'person:0000000000000009',
                 'organization', 'state_charter', 'US-CT|0001002', 'ref_org:0000000000000002', 'state-charter:corporate-officers');
            """
        )
        for name in w4_er_names:
            assert con.execute(_df_to_duckdb(er_guards[name]["query"])).fetchone()[0] > 0, name
        assert con.execute(_df_to_duckdb(pr_guards[pr_name]["query"])).fetchone()[0] > 0
    finally:
        con.close()


@pytest.mark.ddk_integration
def test_wave4_sql_guards_real_datafusion53_clean_and_poisoned(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Execute ALL 4 Wave 4 SQL guards directly inside real DataFusion 53 (docspec):
    1. Clean fixture release passes all 4 guards with 0 violations.
    2. Poisoned fixtures trigger each of the 4 Wave 4 guards in real DataFusion 53."""
    clean_dir = tmp_path / "clean_cat"
    accepted = seed_build.build_seed_release(
        clean_dir,
        first_release=True,
        fixture_only=True,
        backend=_DOCSPEC_BACKEND,
    )
    assert accepted.catalog_dir.is_dir()

    # Poison 1: guard:no-registered-agent-merge
    def _poison_ra(rows: dict[str, list[dict[str, Any]]], _ldg: Any) -> None:
        base_j = dict(rows["linked/entity-judgements"][0])
        base_j.update(
            {
                "judgement_id": "jdg-w4-ra-poison01",
                "judgement": "positive",
                "retracted_at": None,
                "method_version": "registered-agent-matcher@1.0",
                "rationale": "matched on registered_agent_only at 67 Burnside Ave",
            }
        )
        rows["linked/entity-judgements"].append(base_j)

    _mutate_seed_rows(monkeypatch, _poison_ra)
    with pytest.raises(ValueError, match="guard:no-registered-agent-merge"):
        seed_build.build_seed_release(
            tmp_path / "bad_ra",
            first_release=True,
            fixture_only=True,
            backend=_DOCSPEC_BACKEND,
        )
    monkeypatch.undo()

    # Poison 2: guard:state-charter-no-private-individuals
    def _poison_sc_person(rows: dict[str, list[dict[str, Any]]], _ldg: Any) -> None:
        rows["linked/review-queue"].append(
            {
                "queue_id": "rq-w4-person-bad01",
                "category": "state-charter-agent-collision",
                "reason": "poisoned person row",
                "entity_kind": "person",
                "left_source_system": "state_charter",
                "left_source_identifier": "US-CT|0001234",
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "unsure",
                "evidence_grade": None,
                "method_version": "state-charters-connector@1.0",
                "locator": "seed:state_charters#poison",
                "detail": "poisoned natural person",
                "source_sha256": SHA_A,
                "disposition": "held",
                "ruling": "state-charter-agent-collision-held",
            }
        )

    _mutate_seed_rows(monkeypatch, _poison_sc_person)
    with pytest.raises(ValueError, match="guard:state-charter-no-private-individuals"):
        seed_build.build_seed_release(
            tmp_path / "bad_sc_person",
            first_release=True,
            fixture_only=True,
            backend=_DOCSPEC_BACKEND,
        )
    monkeypatch.undo()

    # Poison 3: guard:er-cascade-no-prose-rationale
    def _poison_er_prose(rows: dict[str, list[dict[str, Any]]], _ldg: Any) -> None:
        rows["linked/review-queue"].append(
            {
                "queue_id": "rq-w4-prose-bad01",
                "category": "er-cascade-residual-held",
                "reason": "poisoned llm prose",
                "entity_kind": "organization",
                "left_source_system": "sam",
                "left_source_identifier": "AAA111BBB222",
                "right_source_system": "sec",
                "right_source_identifier": "0000000001",
                "proposed": "unsure",
                "evidence_grade": None,
                "method_version": "er-cascade-stage5@1.0.0",
                "locator": "seed:er_cascade#poison",
                "detail": "I think these two entities are probably the same company.",
                "source_sha256": SHA_A,
                "disposition": "held",
                "ruling": "er-cascade-residual-held",
            }
        )

    _mutate_seed_rows(monkeypatch, _poison_er_prose)
    with pytest.raises(ValueError, match="guard:er-cascade-no-prose-rationale"):
        seed_build.build_seed_release(
            tmp_path / "bad_prose",
            first_release=True,
            fixture_only=True,
            backend=_DOCSPEC_BACKEND,
        )
    monkeypatch.undo()

    # Poison 4: guard:state-charter-no-private-individuals-relationships (answers/projected-relationships; zero review_queue!)
    # Keep linked/entity-identifiers clean so batch 1 (answers/entity-resolution) passes and batch 2 fires!
    def _poison_sc_rel(rows: dict[str, list[dict[str, Any]]], _ldg: Any) -> None:
        bio_id = next(
            r["source_identifier"]
            for r in rows["linked/entity-identifiers"]
            if r["source_system"] == "bioguide"
        )
        rel_row = dict(rows["linked/entity-relationships"][0])
        rel_row.update(
            {
                "relationship_id": "rel-w4bad00000000001",
                "relationship_key": f"bioguide:{bio_id}|state_corporate_manager_of|state_charter:US-CT|0001002",
                "relationship_type": "state_corporate_manager_of",
                "subject_kind": "person",
                "subject_system": "bioguide",
                "subject_identifier": bio_id,
                "object_kind": "organization",
                "object_system": "state_charter",
                "object_identifier": "US-CT|0001002",
                "asserted_by": "state-charter:corporate-officers",
                "evidence_locator": f"spicy-regs:state_corporate_managers@sha256:{SHA_A}#1",
                "audience": "internal_evidence_only",
            }
        )
        rows["linked/entity-relationships"].append(rel_row)

    _mutate_seed_rows(monkeypatch, _poison_sc_rel)
    with pytest.raises(ValueError, match="guard:state-charter-no-private-individuals-relationships"):
        seed_build.build_seed_release(
            tmp_path / "bad_sc_rel",
            first_release=True,
            fixture_only=True,
            backend=_DOCSPEC_BACKEND,
        )
    monkeypatch.undo()


# ---------------------------------------------------------------------------
# 5. org_precision_gate() & org_merge_bearing_counts() Comprehensive Tests
# ---------------------------------------------------------------------------


def test_org_precision_gate_bounds_exemptions_and_fail_closed(tmp_path: Path) -> None:
    stratum = "organization:sam~sec@er-cascade-stage4@1.0.0"

    # 1. Exemptions: seed-fixture@* and owner:adjudication exempt; er-cascade* & owner:rule-ratification@* NEVER exempt
    j_mix = [
        _org_judgement(1, method="seed-fixture@1", actor="seed:builder"),  # exempt
        _org_judgement(2, method="manual-review@1", actor="owner:adjudication"),  # exempt
        _org_judgement(3, method="er-cascade-stage4@1.0.0", actor="owner:adjudication"),  # NEVER exempt!
        _org_judgement(4, method="er-cascade-stage5@1.0.0", actor="connector:er-cascade"),  # NEVER exempt!
        _org_judgement(5, method="custom-rule@1", actor="owner:rule-ratification@2026-12-24"),  # NEVER exempt!
        _org_judgement(6, method="er-cascade-stage4@1.0.0", judgement="negative"),  # ignored (negative)
        _org_judgement(7, method="er-cascade-stage4@1.0.0", retracted_at=datetime(2026, 12, 24, tzinfo=UTC)),  # retracted
        _org_judgement(8, method="er-cascade-stage4@1.0.0", entity_kind="person"),  # person ignored here
    ]
    counts = precision.org_merge_bearing_counts(j_mix)
    assert counts == {
        "organization:sam~sec@custom-rule@1": 1,
        "organization:sam~sec@er-cascade-stage4@1.0.0": 1,
        "organization:sam~sec@er-cascade-stage5@1.0.0": 1,
    }

    def _run_gate_for(n_sample: int, successes: int, N_h: int = 5000, bound_method: str = "clopper_pearson_one_sided_95") -> dict[str, Any]:
        pin_name = f"org-audit-{n_sample}-{successes}"
        payload = {
            "stratum": stratum,
            "N_h": N_h,
            "n": n_sample,
            "successes": successes,
            "errors": n_sample - successes,
            "census": False,
        }
        pins = _make_org_pins(tmp_path, {pin_name: payload})
        entry = precision.PostEstimateAuditEntry(
            stratum=stratum,
            evidence_pin=pin_name,
            N_h=N_h,
            n=n_sample,
            successes=successes,
            census=False,
            expected_sha256=pins[pin_name].sha256,
            validator=precision.make_json_audit_validator(
                stratum=stratum, N_h=N_h, n=n_sample, successes=successes, census=False
            ),
        )
        judgements = [_org_judgement(i) for i in range(10)]
        return precision.org_precision_gate(
            pins,
            judgements=judgements,
            post_estimate_registry=(entry,),
            bound_method=bound_method,
        )

    # 2. 200/200 MUST FAIL CLOSED under BOTH Clopper-Pearson (0.98513 < 0.99) and Wilson 1s (0.98665 < 0.99)!
    with pytest.raises(ValueError, match="below 99%"):
        _run_gate_for(200, 200, bound_method="clopper_pearson_one_sided_95")
    with pytest.raises(ValueError, match="below 99%"):
        _run_gate_for(200, 200, bound_method="wilson_one_sided_95")

    # 3. 298/298 fails CP; 299/299 passes CP (>= 0.99)!
    with pytest.raises(ValueError, match="below 99%"):
        _run_gate_for(298, 298, bound_method="clopper_pearson_one_sided_95")
    res_cp = _run_gate_for(299, 299, bound_method="clopper_pearson_one_sided_95")
    assert res_cp["class"] == "org_merge_bearing"
    assert res_cp["one_sided_lower"] >= 0.99
    assert res_cp["clopper_pearson_one_sided_lower"] == res_cp["one_sided_lower"]
    assert res_cp["release_rows"] == 10

    # 4. 267/267 fails Wilson 1s; 268/268 passes Wilson 1s (>= 0.99) while failing CP!
    with pytest.raises(ValueError, match="below 99%"):
        _run_gate_for(267, 267, bound_method="wilson_one_sided_95")
    with pytest.raises(ValueError, match="below 99%"):
        _run_gate_for(268, 268, bound_method="clopper_pearson_one_sided_95")
    res_w1 = _run_gate_for(268, 268, bound_method="wilson_one_sided_95")
    assert res_w1["one_sided_lower"] >= 0.99
    assert res_w1["wilson_one_sided_lower"] == res_w1["one_sided_lower"]
    assert res_w1["clopper_pearson_one_sided_lower"] < 0.99

    # 5. Uncovered stratum fails closed
    empty_pins = _make_org_pins(tmp_path, {})
    with pytest.raises(ValueError, match="uncovered organization merge-bearing strata"):
        precision.org_precision_gate(empty_pins, judgements=[_org_judgement(1)], post_estimate_registry=())

    # 6. Frame drift (release_count > N_h) fails closed
    pins_small = _make_org_pins(
        tmp_path,
        {"org-small": {"stratum": stratum, "N_h": 300, "n": 299, "successes": 299, "census": False}},
    )
    entry_small = precision.PostEstimateAuditEntry(
        stratum=stratum,
        evidence_pin="org-small",
        N_h=300,
        n=299,
        successes=299,
        census=False,
        expected_sha256=pins_small["org-small"].sha256,
        validator=precision.make_json_audit_validator(
            stratum=stratum, N_h=300, n=299, successes=299, census=False
        ),
    )
    with pytest.raises(ValueError, match="grew beyond the audited frame"):
        precision.org_precision_gate(
            pins_small,
            judgements=[_org_judgement(i) for i in range(301)],
            post_estimate_registry=(entry_small,),
        )

    # 7. Non-census er-cascade stratum with n < 200 fails closed even when pooled with a huge census stratum
    census_stratum = "organization:gleif_ra_entity~state_charter@state-charters-connector@1.0"
    pins_pool = _make_org_pins(
        tmp_path,
        {
            "org-under": {"stratum": stratum, "N_h": 250, "n": 150, "successes": 150, "census": False},
            "org-census": {"stratum": census_stratum, "N_h": 5000, "n": 5000, "successes": 5000, "census": True},
        },
    )
    with pytest.raises(ValueError, match="minimum audit floor 200"):
        precision.org_precision_gate(
            pins_pool,
            judgements=[
                _org_judgement(1, method="er-cascade-stage4@1.0.0"),
                _org_judgement(2, left_sys="gleif_ra_entity", right_sys="state_charter", method="state-charters-connector@1.0"),
            ],
            post_estimate_registry=(
                precision.PostEstimateAuditEntry(
                    stratum=stratum, evidence_pin="org-under", N_h=250, n=150, successes=150, census=False,
                    expected_sha256=pins_pool["org-under"].sha256,
                ),
                precision.PostEstimateAuditEntry(
                    stratum=census_stratum, evidence_pin="org-census", N_h=5000, n=5000, successes=5000, census=True,
                    expected_sha256=pins_pool["org-census"].sha256,
                ),
            ),
        )


# ---------------------------------------------------------------------------
# 6. publication.v2.json familyShards + derivedTables + powerDiff Emission & Validation
# ---------------------------------------------------------------------------


def test_publication_v2_family_shards_derived_tables_and_power_diff_fail_closed(tmp_path: Path) -> None:
    public_origin = "https://data.spicygov.ai"
    base_url = f"{public_origin}/spicyentities"

    # Build previous release (v1 + v2 without powerDiff)
    prev_dir, _ = _build_realistic_v68_16_table_export(
        tmp_path / "prev_work",
        public_base_url=public_origin,
        release_id="seed-v68-prev",
        emit_v2=True,
        emit_graph_artifacts=True,
        multi_part_relationships=True,
    )
    # Build current release with familyShards + derivedTables + powerDiff against prev_dir!
    curr_dir, v1_curr = _build_realistic_v68_16_table_export(
        tmp_path / "curr_work",
        public_base_url=public_origin,
        release_id="seed-v69-curr",
        emit_v2=True,
        emit_graph_artifacts=True,
        multi_part_relationships=True,
    )
    # Emit full v2 including derivedTables + powerDiff cleanly using publish_public._emit_publication_v2
    rel_prefix = v1_curr["prefix"]
    release_dir = curr_dir / rel_prefix
    written: dict[Path, str] = {}
    v2_manifest = pp._emit_publication_v2(
        v1_manifest=v1_curr,
        out_root=curr_dir,
        release_dir=release_dir,
        rel_prefix=rel_prefix,
        clean_base=base_url,
        shard_max_bytes=None,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
        power_diff_prev_dir=prev_dir,
        written_hashes=written,
    )

    # 1. Verify all 5 CSR family shards exist, <= 10 MB ZSTD, valid schema & metadata
    ga = v2_manifest["graphArtifacts"]
    assert ga["audience"] == "publishable"
    fshards = ga["familyShards"]
    assert set(fshards) == set(entity_graph.RELATIONSHIP_FAMILIES)
    for fam, pin in fshards.items():
        assert pin["path"] == f"{rel_prefix}/graph/graph_topology_{fam}.parquet"
        assert pin["url"] == f"{base_url}/{pin['path']}"
        fpath = curr_dir / pin["path"]
        assert fpath.is_file()
        assert 0 < pin["bytes"] <= entity_graph.FAMILY_SHARD_MAX_BYTES
        assert _sha256_file(fpath) == pin["sha256"]
        tbl = pq.read_table(fpath)
        assert tbl.schema.remove_metadata() == entity_graph.GRAPH_TOPOLOGY_SCHEMA
        assert tbl.num_rows == pin["rows"]
        meta = tbl.schema.metadata or {}
        assert b"spicyentities.rel_type_vocab" in meta
        assert meta[b"spicyentities.relationship_family"] == fam.encode("utf-8")

    # 2. Verify derivedTables.ultimate_controllers & powerDiff.{latest,index,history}
    assert v2_manifest["derivedTables"]["audience"] == "publishable"
    assert v2_manifest["derivedTables"]["ultimate_controllers"]["assertionBasis"] == "derived"
    pd_block = v2_manifest["powerDiff"]
    assert pd_block["audience"] == "publishable"
    assert pd_block["latest"]["path"].startswith(f"{rel_prefix}/power_diff/")
    assert pd_block["latest"]["path"].endswith(".v1.json")
    assert pd_block["index"]["path"] == f"{rel_prefix}/power_diff/index.json"
    assert len(pd_block["history"]) == 1
    assert (curr_dir / pd_block["latest"]["path"]).is_file()
    assert (curr_dir / pd_block["index"]["path"]).is_file()
    latest_doc = json.loads((curr_dir / pd_block["latest"]["path"]).read_text(encoding="utf-8"))
    assert latest_doc["schema_version"] == "spicyentities.power_diff.v1"
    assert latest_doc["privacy"]["audience"] == "publishable"
    assert latest_doc["privacy"]["contains_private_individuals"] is False

    # 3. Both publish_public.verify_export_dir() AND ddk_sidecar.validate_publication_manifest() PASS
    verified = pp.verify_export_dir(curr_dir)
    assert verified["audit"]["passed"] is True
    ds_pub = ds.validate_publication_manifest(
        v2_manifest,
        public_base_url="https://data.spicygov.ai",
        public_dir=curr_dir,
    )
    assert ds_pub.schema_version == "spicyentities.publication.v2"

    # 4. Backward compatibility: omitting familyShards AND omitting powerDiff MUST PASS both validators
    v2_legacy = copy.deepcopy(v2_manifest)
    v2_legacy["graphArtifacts"].pop("familyShards")
    v2_legacy.pop("powerDiff")
    ds.validate_publication_manifest(v2_legacy, public_base_url="https://data.spicygov.ai", public_dir=curr_dir)

    # 5. Fail-closed rejections in ddk_sidecar.validate_publication_manifest()
    bad_cases: list[tuple[str, Any, str]] = []

    def _case(label: str, mutator: Any, match: str) -> None:
        bad_cases.append((label, mutator, match))

    _case("bad_family_key", lambda m: m["graphArtifacts"]["familyShards"].__setitem__("unknown_fam", m["graphArtifacts"]["familyShards"]["ownership_control"]), "disallowed")
    _case("empty_family_shards", lambda m: m["graphArtifacts"].__setitem__("familyShards", {}), "non-empty")
    _case("bool_family_rows", lambda m: m["graphArtifacts"]["familyShards"]["ownership_control"].__setitem__("rows", True), "row count")
    _case("bool_family_bytes", lambda m: m["graphArtifacts"]["familyShards"]["ownership_control"].__setitem__("bytes", True), "byte size")
    _case("bad_family_audience", lambda m: m["graphArtifacts"]["familyShards"]["ownership_control"].__setitem__("audience", "internal_evidence_only"), "publishable")
    _case("cross_origin_family_url", lambda m: m["graphArtifacts"]["familyShards"]["ownership_control"].__setitem__("url", "https://evil.example/spicyentities/" + m["graphArtifacts"]["familyShards"]["ownership_control"]["path"]), "URL refusal")
    _case("bad_pd_audience", lambda m: m["powerDiff"].__setitem__("audience", "internal_evidence_only"), "publishable")
    _case("empty_pd", lambda m: m.__setitem__("powerDiff", {"audience": "publishable"}), "at least one")
    _case("bad_pd_key", lambda m: m["powerDiff"].__setitem__("secret", {}), "disallowed")
    _case("bool_pd_bytes", lambda m: m["powerDiff"]["latest"].__setitem__("bytes", True), "byte size")
    _case("bad_pd_sha", lambda m: m["powerDiff"]["latest"].__setitem__("sha256", "not-hex"), "sha256")
    _case("cross_origin_pd_url", lambda m: m["powerDiff"]["latest"].__setitem__("url", "https://evil.example/spicyentities/" + m["powerDiff"]["latest"]["path"]), "URL refusal")
    _case("traversal_pd_path", lambda m: m["powerDiff"]["latest"].__setitem__("path", f"{rel_prefix}/../escape.json"), "path")

    for label, mut, match in bad_cases:
        mutated = copy.deepcopy(v2_manifest)
        mut(mutated)
        with pytest.raises(ds.SidecarError, match=match):
            ds.validate_publication_manifest(
                mutated,
                public_base_url="https://data.spicygov.ai",
                public_dir=curr_dir,
            )

    # 6. Symlink & digest & privacy-payload rejections in BOTH verify_export_dir() and ddk_sidecar!
    v2_path = curr_dir / "publication.v2.json"
    orig_v2_bytes = v2_path.read_bytes()

    # 6a. Digest mismatch on powerDiff.latest
    tampered = copy.deepcopy(v2_manifest)
    tampered["powerDiff"]["latest"]["sha256"] = "0" * 64
    v2_path.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="digest/size mismatch"):
        pp.verify_export_dir(curr_dir)

    # 6b. Bool injection on familyShards bytes in verify_export_dir
    tampered_bool = copy.deepcopy(v2_manifest)
    tampered_bool["graphArtifacts"]["familyShards"]["ownership_control"]["bytes"] = True
    v2_path.write_text(json.dumps(tampered_bool), encoding="utf-8")
    with pytest.raises(ValueError, match="positive integer"):
        pp.verify_export_dir(curr_dir)

    # 6c. Symlink attack on powerDiff.latest
    v2_path.write_bytes(orig_v2_bytes)
    real_diff = curr_dir / pd_block["latest"]["path"]
    real_diff_bytes = real_diff.read_bytes()
    decoy = tmp_path / "outside_diff.json"
    decoy.write_bytes(real_diff_bytes)
    real_diff.unlink()
    os.symlink(decoy, real_diff)
    try:
        with pytest.raises(ValueError, match="symlink"):
            pp.verify_export_dir(curr_dir)
        with pytest.raises(ds.SidecarError, match="symlink"):
            ds.validate_publication_manifest(
                v2_manifest,
                public_base_url="https://data.spicygov.ai",
                public_dir=curr_dir,
            )
    finally:
        real_diff.unlink()
        real_diff.write_bytes(real_diff_bytes)

    # 6d. Symlink attack on familyShards
    real_fam = curr_dir / fshards["ownership_control"]["path"]
    real_fam_bytes = real_fam.read_bytes()
    decoy_fam = tmp_path / "outside_fam.parquet"
    decoy_fam.write_bytes(real_fam_bytes)
    real_fam.unlink()
    os.symlink(decoy_fam, real_fam)
    try:
        with pytest.raises(ValueError, match="symlink"):
            pp.verify_export_dir(curr_dir)
        with pytest.raises(ds.SidecarError, match="symlink"):
            ds.validate_publication_manifest(
                v2_manifest,
                public_base_url="https://data.spicygov.ai",
                public_dir=curr_dir,
            )
    finally:
        real_fam.unlink()
        real_fam.write_bytes(real_fam_bytes)

    # Confirm clean restore passes verify_export_dir again
    assert pp.verify_export_dir(curr_dir)["audit"]["passed"] is True


# ---------------------------------------------------------------------------
# 7. End-to-End 4A + 4B run_connectors() Integration & freeze_base_snapshot()
# ---------------------------------------------------------------------------


def test_wave4_4a_plus_4b_run_connectors_stoplist_handoff_and_snapshot_roundtrip(tmp_path: Path) -> None:
    # 1. Build compact fixture release and freeze a VerifiedBaseSnapshot (exact production engine path!)
    project = seed_build.write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    res = seed_build.build_seed_release(
        tmp_path / "base-cat",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base-snapshot"
    snap_manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=snap_manifest.lock_sha256)

    # Pick one active publishable Tier-1 org from base and note baseline counts
    base_orgs_tbl = pq.read_table(base.tables["linked/organizations"])
    base_people_count = pq.read_table(base.tables["linked/people"]).num_rows
    base_tier1_orgs = [
        r for r in base_orgs_tbl.to_pylist()
        if r["org_id"].startswith("org:") and r["status"] == "active" and r["audience"] == "publishable"
    ]
    assert base_tier1_orgs
    base_tier1_count = len([r for r in base_orgs_tbl.to_pylist() if r["org_id"].startswith("org:")])
    target_org = base_tier1_orgs[0]
    t1_org_id = target_org["org_id"]
    t1_org_name = target_org["canonical_name"]

    # Augment a local copy of linked/entity-identifiers with gleif_ra_entity RA000600|US-CT|0007001
    # on target_org inside an isolated scratch directory for run_connectors() corroboration test.
    aug_dir = tmp_path / "aug_tables"
    aug_dir.mkdir(parents=True, exist_ok=True)
    ids_tbl = pq.read_table(base.tables["linked/entity-identifiers"])
    gleif_row = {col: None for col in ids_tbl.column_names}
    gleif_row.update(
        {
            "entity_kind": "organization",
            "source_system": "gleif_ra_entity",
            "source_identifier": "RA000600|US-CT|0007001",
            "person_id": None,
            "org_id": t1_org_id,
            "is_primary": False,
            "valid_from": date(2020, 1, 1),
            "valid_through": None,
            "audience": "publishable",
        }
    )
    aug_ids_path = aug_dir / "entity-identifiers.parquet"
    pq.write_table(pa.concat_tables([ids_tbl, pa.Table.from_pylist([gleif_row], schema=ids_tbl.schema)]), aug_ids_path)
    from dataclasses import replace

    aug_base = replace(base, tables={**base.tables, "linked/entity-identifiers": aug_ids_path})

    # 2. Mine a real Stream 4A statutory_agent_stoplist.parquet with a newly discovered >20-charter building!
    raw_dir = tmp_path / "inputs"
    mined_building = "777 HARBOR MAILBOX SUITE 900 | HARTFORD | CT"
    mining_rows = [
        {
            "state_charter_id": f"US-CT|{i:07d}",
            "jurisdiction": "US-CT",
            "charter_number_raw": f"{i:07d}",
            "legal_name": f"Mailbox Shell {i} LLC",
            "status_norm": "active",
            "principal_address_norm": mined_building,
            "registered_agent_name_raw": "Harbor Mailbox Agents Inc.",
            "registered_agent_address_norm": mined_building,
        }
        for i in range(1, FANOUT_THRESHOLD + 5)
    ]
    mined_stoplist = mine_statutory_agent_stoplist_duckdb(mining_rows, fanout_threshold=FANOUT_THRESHOLD)
    stoplist_path = raw_dir / "state_statutory_agent_stoplist.parquet"
    stoplist_path.parent.mkdir(parents=True, exist_ok=True)
    write_stoplist_parquet(mined_stoplist, stoplist_path)
    stoplist_pin = ConnectorInputPin(
        system="state_statutory_agent_stoplist",
        provenance="catalog",
        path=stoplist_path,
        sha256=_sha256_file(stoplist_path),
        observed_at="2026-12-24T00:00:00Z",
        scope="Wave 4A mined stoplist",
    )

    # 3. Build 4A charters + corporate/personal managers input pins
    charters_tbl = pa.Table.from_pylist(
        [
            {
                "state_charter_id": "US-CT|0007001",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0007001",
                "legal_name": t1_org_name,
                "status_norm": "active",
                "formation_date": date(2020, 1, 1),
                "dissolution_date": None,
                "principal_address_norm": "100 MAIN ST | HARTFORD | CT",
                "registered_agent_name_raw": "CT CORPORATION SYSTEM",
                "registered_agent_name_norm": "CT CORPORATION SYSTEM",
                "registered_agent_address_norm": "67 BURNSIDE AVE | EAST HARTFORD | CT",
                "is_statutory_agent_name": True,
                "is_statutory_agent_address": True,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0007002",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0007002",
                "legal_name": "Charter Valley Operations LLC",
                "status_norm": "active",
                "formation_date": date(2021, 3, 15),
                "dissolution_date": None,
                "principal_address_norm": "200 ELM ST | NEW HAVEN | CT",
                "registered_agent_name_raw": "CORPORATION SERVICE COMPANY",
                "registered_agent_name_norm": "CORPORATION SERVICE COMPANY",
                "registered_agent_address_norm": "225 ASYLUM ST | HARTFORD | CT",
                "is_statutory_agent_name": True,
                "is_statutory_agent_address": True,
                "release_date": AS_OF,
                "source_locator_json": "{}",
            },
            {
                "state_charter_id": "US-CT|0007003",
                "jurisdiction": "US-CT",
                "charter_number_raw": "0007003",
                "legal_name": "Charter Valley Holdings Corp",
                "status_norm": "active",
                "formation_date": date(2018, 6, 1),
                "dissolution_date": None,
                "principal_address_norm": "300 OAK ST | STAMFORD | CT",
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
            # Corporate manager -> allowed edge US-CT|0007003 -> US-CT|0007002
            {
                "charter_id": "US-CT|0007002",
                "manager_name_raw": "Charter Valley Holdings Corp",
                "manager_role_raw": "MANAGING MEMBER",
                "manager_charter_id_optional": "US-CT|0007003",
                "source_locator_json": "{}",
            },
            # Natural-person manager -> MUST BE STRIPPED (zero private individuals!)
            {
                "charter_id": "US-CT|0007002",
                "manager_name_raw": "Jane Private Citizen",
                "manager_role_raw": "MEMBER",
                "manager_charter_id_optional": None,
                "source_locator_json": "{}",
            },
        ]
    )
    charters_pin = _make_parquet_pin(raw_dir, "state_business_charters.parquet", charters_tbl, system="state_business_charters")
    managers_pin = _make_parquet_pin(raw_dir, "state_corporate_managers.parquet", managers_tbl, system="state_corporate_managers")

    # 4. Build 4B ErCascadeConnector cards sharing ONLY the newly mined 4A building -> MUST BE SUPPRESSED by stoplist handoff!
    card_a = EntityCard(
        card_id="er_a",
        entity_kind="organization",
        source_system="sam",
        source_identifier="ERUEI0000001",
        canonical_name="Harbor Precision Group LLC",
        state="CT",
        city="Hartford",
        street_address="777 HARBOR MAILBOX SUITE 900",
        building_address_key=mined_building,
        evidence=(
            FieldEvidence(
                field_name="principal_address_norm",
                source_system="sam",
                source_sha256=stoplist_pin.sha256,
                evidence_locator=f"spicy-regs:sam@sha256:{stoplist_pin.sha256}#1",
                value=mined_building,
            ),
        ),
    )
    card_b = EntityCard(
        card_id="er_b",
        entity_kind="organization",
        source_system="sec",
        source_identifier="0009998887",
        canonical_name="Harbor Precision Group LLC",
        state="CT",
        city="Hartford",
        street_address="777 HARBOR MAILBOX SUITE 900",
        building_address_key=mined_building,
        evidence=(
            FieldEvidence(
                field_name="principal_address_norm",
                source_system="sec",
                source_sha256=stoplist_pin.sha256,
                evidence_locator=f"spicy-regs:sec@sha256:{stoplist_pin.sha256}#2",
                value=mined_building,
            ),
        ),
    )
    calibrator = _build_synthetic_calibrator()
    er_connector = ErCascadeConnector(
        cards=[card_a, card_b],
        calibration_artifact=calibrator,
        config=CascadeConfig(
            emit_mode="review_queue",
            blocking=BlockingConfig(min_rare_token_idf=0.0),
        ),
        source_pins=(stoplist_pin,),
    )

    # 5. Run 4A + 4B together through run_connectors()!
    loaded_ledger = ledger.load_ledger(ledger_tail)
    engine_out_dir = tmp_path / "wave4_engine_out"
    build_out = run_connectors(
        aug_base,
        (StateChartersConnector(), er_connector),
        output_dir=engine_out_dir,
        ledger=loaded_ledger,
        options=EngineOptions(
            as_of=AS_OF,
            allow_tier2_mint=True,
            include_enclave_sources=False,
        ),
        connector_input_pins={
            "state_charters": {
                "state_business_charters": charters_pin,
                "state_corporate_managers": managers_pin,
                "statutory_agent_stoplist": stoplist_pin,
            },
            "er-cascade": {
                "statutory_agent_stoplist": stoplist_pin,
            },
        },
    )
    assert len(build_out.connector_summaries) == 2

    # Verify 4A Tier-2 isolation (0 Tier-1 ledger bloat, 0 added private people)
    orgs_out = pq.read_table(build_out.tables_dir / "linked/organizations.parquet")
    people_out = pq.read_table(build_out.tables_dir / "linked/people.parquet")
    ids_out = pq.read_table(build_out.tables_dir / "linked/entity-identifiers.parquet")
    rels_out = pq.read_table(build_out.tables_dir / "linked/entity-relationships.parquet")
    rq_out = pq.read_table(build_out.tables_dir / "linked/review-queue.parquet")

    assert people_out.num_rows == base_people_count  # ZERO natural persons minted!
    tier1_orgs = [r["org_id"] for r in orgs_out.to_pylist() if r["org_id"].startswith("org:")]
    tier2_orgs = [r["org_id"] for r in orgs_out.to_pylist() if r["org_id"].startswith("ref_org:")]
    assert len(tier1_orgs) == base_tier1_count  # ZERO Tier-1 ledger bloat!
    assert len(tier2_orgs) == 2  # US-CT|0007002 and US-CT|0007003 minted strictly as ref_org:*!

    # Corroborated US-CT|0007001 attached directly to Tier-1 org via id_claim
    sc_id_map = {
        r["source_identifier"]: r["org_id"]
        for r in ids_out.to_pylist()
        if r["source_system"] == "state_charter"
    }
    assert sc_id_map["US-CT|0007001"] == t1_org_id
    assert sc_id_map["US-CT|0007002"].startswith("ref_org:")
    assert sc_id_map["US-CT|0007003"].startswith("ref_org:")

    # Corporate manager edge preserved, natural-person manager stripped
    sc_rels = [r for r in rels_out.to_pylist() if r["relationship_type"] == "state_corporate_manager_of"]
    assert len(sc_rels) == 1
    assert sc_rels[0]["subject_identifier"] == "US-CT|0007003"
    assert sc_rels[0]["object_identifier"] == "US-CT|0007002"

    # Verify 4B loaded Stream 4A's mined stoplist from input_pins["statutory_agent_stoplist"]
    assert er_connector.last_result is not None
    assert er_connector.last_result.feature_rows
    feat0 = er_connector.last_result.feature_rows[0]
    assert feat0.is_stoplist_addr_suppressed is True
    assert feat0.feature_map["non_stoplist_addr_match"] == 0.0

    # Verify er-cascade emitted ZERO prose in review_queue (structured grammar passes guard!)
    er_rq_rows = [r for r in rq_out.to_pylist() if str(r.get("method_version", "")).startswith("er-cascade")]
    assert er_rq_rows, "Expected default review_queue emission from er-cascade"
    for r in er_rq_rows:
        assert r["disposition"] == "held"
        assert str(r["detail"]).startswith("stage=stage")

    # 6. Verify full build_seed_release(..., base_snapshot=snap_dir, connectors=...) -> freeze_base_snapshot() round-trip!
    work_ledger = ledger.copy_ledger(tmp_path / "post_w4_ledger", ledger_tail)
    post_w4_res = seed_build.build_seed_release(
        tmp_path / "post-w4-cat",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        base_snapshot=snap_dir,
        connectors=(StateChartersConnector(), er_connector),
        connector_input_pins={
            "state_charters": {
                "state_business_charters": charters_pin,
                "state_corporate_managers": managers_pin,
                "statutory_agent_stoplist": stoplist_pin,
            },
            "er-cascade": {
                "statutory_agent_stoplist": stoplist_pin,
            },
        },
        ledger_path=work_ledger,
        include_enclave_sources=False,
    )
    frozen_dir = tmp_path / "frozen_wave4_snapshot"
    frozen_manifest = freeze_base_snapshot(
        catalog_dir=post_w4_res.catalog_dir,
        data_dir=post_w4_res.data_dir,
        output_dir=frozen_dir,
        ledger_path=work_ledger,
    )
    loaded = load_base_snapshot(frozen_dir, expected_lock_sha256=frozen_manifest.lock_sha256)
    assert loaded.manifest.lock_sha256 == frozen_manifest.lock_sha256
    assert "linked/organizations" in loaded.tables
    assert "linked/entity-identifiers" in loaded.tables
    loaded_sc_ids = [
        r["source_identifier"]
        for r in pq.read_table(loaded.tables["linked/entity-identifiers"]).to_pylist()
        if r["source_system"] == "state_charter"
    ]
    assert set(loaded_sc_ids) == {"US-CT|0007001", "US-CT|0007002", "US-CT|0007003"}


# ---------------------------------------------------------------------------
# 8. Round-1 Review Regressions: URN powerDiff, index.json Parity, 57/57
#    Relationship Families, Legacy verify_export_dir(), Precision & History Hardening
# ---------------------------------------------------------------------------


def test_wave4_relationship_family_57_of_57_parity() -> None:
    """Every registered guards.RELATIONSHIP_TYPES predicate maps to the exact canonical family
    shared with spicy-regs and spicygov (57/57 exact parity, zero unmapped)."""
    expected_families: dict[str, str] = {
        # lobbying_fara (8)
        "affiliated_organization": "lobbying_fara",
        "fara_agent_at": "lobbying_fara",
        "fara_represents_principal": "lobbying_fara",
        "foreign_entity_interest": "lobbying_fara",
        "lobbied_for": "lobbying_fara",
        "lobbies_for": "lobbying_fara",
        "lobbyist_at": "lobbying_fara",
        "oira_meeting_with": "lobbying_fara",
        # boards_leadership (19)
        "affiliated_committee": "boards_leadership",
        "authorized_committee": "boards_leadership",
        "cms_managing_control_of": "boards_leadership",
        "connected_organization": "boards_leadership",
        "director_of": "boards_leadership",
        "employed_by": "boards_leadership",
        "fiduciary_of": "boards_leadership",
        "former_insider_role_of": "boards_leadership",
        "insider_other_role_of": "boards_leadership",
        "joint_fundraising_participant": "boards_leadership",
        "leadership_pac_sponsor": "boards_leadership",
        "linked_candidate_committee": "boards_leadership",
        "nonprofit_officer_or_director_of": "boards_leadership",
        "officer_of": "boards_leadership",
        "political_org_director_of": "boards_leadership",
        "principal_campaign_committee": "boards_leadership",
        "sec_13f_manager_of": "boards_leadership",
        "sec_ncen_adviser_of": "boards_leadership",
        "state_corporate_manager_of": "boards_leadership",
        # ownership_control (18)
        "affiliated_exempt_org": "ownership_control",
        "cms_chow_successor_of": "ownership_control",
        "cms_direct_owner_of": "ownership_control",
        "cms_indirect_owner_of": "ownership_control",
        "cms_ma_parent_of": "ownership_control",
        "controlled_by_exempt_org": "ownership_control",
        "epa_tri_parent_of": "ownership_control",
        "fiscally_sponsored_by": "ownership_control",
        "gleif_direct_parent": "ownership_control",
        "gleif_ultimate_parent": "ownership_control",
        "pudl_ex21_subsidiary_of": "ownership_control",
        "related_taxable_org": "ownership_control",
        "ror_parent_of": "ownership_control",
        "ror_successor_of": "ownership_control",
        "sec_adv_direct_owner_of": "ownership_control",
        "sec_adv_indirect_owner_of": "ownership_control",
        "ten_percent_owner_of": "ownership_control",
        "ultimate_parent": "ownership_control",
        # sanctions_exclusions (2)
        "excluded_by_agency": "sanctions_exclusions",
        "ofac_related_to": "sanctions_exclusions",
        # revolving_door_hearings (10)
        "appointed_by": "revolving_door_hearings",
        "appointed_to": "revolving_door_hearings",
        "committee_member": "revolving_door_hearings",
        "former_official_of": "revolving_door_hearings",
        "judge_of": "revolving_door_hearings",
        "leases_facility_from": "revolving_door_hearings",
        "listed_affiliation_at_hearing": "revolving_door_hearings",
        "state_chamber_of": "revolving_door_hearings",
        "state_legislator_in": "revolving_door_hearings",
        "testified_representing": "revolving_door_hearings",
    }
    assert len(guards.RELATIONSHIP_TYPES) == 87
    assert set(expected_families).issubset(set(guards.RELATIONSHIP_TYPES))
    for rel_type, expected_fam in sorted(expected_families.items()):
        got = entity_graph.classify_relationship_family(rel_type)
        assert got == expected_fam, f"{rel_type!r}: expected {expected_fam!r}, got {got!r}"
        assert got in entity_graph.RELATIONSHIP_FAMILIES
    # Full 87-of-87 parity across Wave 4 + J0-6/J0-7 (3 predicates) + Wave C (26 predicates) + LegiScan (1 predicate)
    for rel_type in sorted(guards.RELATIONSHIP_TYPES):
        got = entity_graph.classify_relationship_family(rel_type)
        assert got in entity_graph.RELATIONSHIP_FAMILIES, f"Unmapped predicate: {rel_type!r}"


def test_power_diff_urn_release_ids_index_parity_and_legacy_verify_export_dir(tmp_path: Path) -> None:
    """Real colon-delimited URN release IDs work end-to-end across write_power_diff_artifacts(),
    _emit_publication_v2(), verify_export_dir(), and ddk_sidecar; index.json exposes latest/diffs/entries;
    omitting familyShards and powerDiff stays backward-compatible in verify_export_dir()."""
    public_origin = "https://data.spicygov.ai"
    base_url = f"{public_origin}/spicyentities"
    prev_urn = "urn:spicyentities:release:seed-v68:0123456789ab"
    curr_urn = "urn:spicyentities:release:seed-v69:fedcba987654"
    older_urn = "urn:spicyentities:release:seed-v67:112233445566"

    prev_dir, _ = _build_realistic_v68_16_table_export(
        tmp_path / "urn_prev",
        public_base_url=public_origin,
        release_id=prev_urn,
        emit_v2=True,
        emit_graph_artifacts=True,
        multi_part_relationships=True,
    )
    curr_dir, v1_curr = _build_realistic_v68_16_table_export(
        tmp_path / "urn_curr",
        public_base_url=public_origin,
        release_id=curr_urn,
        emit_v2=True,
        emit_graph_artifacts=True,
        multi_part_relationships=True,
    )

    rel_prefix = v1_curr["prefix"]
    release_dir = curr_dir / rel_prefix
    written: dict[Path, str] = {}
    v2_manifest = pp._emit_publication_v2(
        v1_manifest=v1_curr,
        out_root=curr_dir,
        release_dir=release_dir,
        rel_prefix=rel_prefix,
        clean_base=base_url,
        shard_max_bytes=None,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
        power_diff_prev_dir=prev_dir,
        written_hashes=written,
    )

    pd_block = v2_manifest["powerDiff"]
    latest_pin = pd_block["latest"]
    # Verbatim colon-delimited URN preserved in metadata
    assert latest_pin["prevReleaseId"] == prev_urn
    assert latest_pin["currReleaseId"] == curr_urn
    # Filename is sanitized (no colons, <= 128 chars, matches ddk_sidecar._SAFE_PART_RE)
    latest_filename = Path(latest_pin["path"]).name
    assert ":" not in latest_filename
    assert len(latest_filename) <= 128
    assert ds._SAFE_PART_RE.fullmatch(latest_filename)
    assert latest_filename.endswith(".v1.json")

    # Collision resistance: two long URNs sharing their first 43 chars yield distinct slugs
    slug_a = pd_mod._safe_release_filename_slug("urn:spicyentities:release:seed-v68:0123456789ab")
    slug_b = pd_mod._safe_release_filename_slug("urn:spicyentities:release:seed-v68:999999999999")
    assert slug_a != slug_b
    assert len(slug_a) <= 56 and len(slug_b) <= 56

    # index.json exposes latest, diffs, AND entries for both spicy-regs & spicygov parity
    index_doc = json.loads((curr_dir / pd_block["index"]["path"]).read_text(encoding="utf-8"))
    assert index_doc["schema_version"] == pd_mod.POWER_DIFF_INDEX_SCHEMA_VERSION
    assert index_doc["audience"] == "publishable"
    assert isinstance(index_doc["latest"], dict)
    assert index_doc["latest"]["prev_release_id"] == prev_urn
    assert index_doc["latest"]["curr_release_id"] == curr_urn
    assert index_doc["latest"]["prevReleaseId"] == prev_urn
    assert index_doc["latest"]["currReleaseId"] == curr_urn
    assert isinstance(index_doc["diffs"], list) and len(index_doc["diffs"]) == 1
    assert isinstance(index_doc["entries"], list) and index_doc["entries"] == index_doc["diffs"]
    assert index_doc["diffs"][0] == index_doc["latest"]

    # Both verify_export_dir() AND ddk_sidecar.validate_publication_manifest() PASS on URN release IDs
    assert pp.verify_export_dir(curr_dir)["audit"]["passed"] is True
    validated = ds.validate_publication_manifest(
        v2_manifest,
        public_base_url=public_origin,
        public_dir=curr_dir,
    )
    assert validated.release_id == curr_urn

    # Carry forward valid URN existing_history cleanly (both prefix/power_diff/ and power_diff/)
    valid_hist_path = f"{rel_prefix}/power_diff/older__to__prev.v1.json"
    hist_res = pd_mod.write_power_diff_artifacts(
        DossierSource(public_dir=prev_dir),
        DossierSource(public_dir=curr_dir),
        tmp_path / "hist_out",
        rel_prefix=rel_prefix,
        base_url=base_url,
        existing_history=[
            {
                "diff_id": "diff-older-to-prev",
                "prevReleaseId": older_urn,
                "currReleaseId": prev_urn,
                "path": valid_hist_path,
                "url": f"{base_url}/{valid_hist_path}",
                "sha256": "a" * 64,
                "bytes": 1024,
            }
        ],
    )
    assert len(hist_res["powerDiff"]["history"]) == 2
    assert hist_res["powerDiff"]["history"][1]["prevReleaseId"] == older_urn
    assert hist_res["powerDiff"]["history"][1]["currReleaseId"] == prev_urn
    hist_idx = json.loads((tmp_path / "hist_out" / "power_diff" / "index.json").read_text(encoding="utf-8"))
    assert len(hist_idx["diffs"]) == 2
    assert hist_idx["entries"] == hist_idx["diffs"]
    assert hist_idx["latest"]["curr_release_id"] == curr_urn

    # Backward compatibility: verify_export_dir() PASSES when BOTH familyShards AND powerDiff are omitted
    legacy_dir, v1_legacy = _build_realistic_v68_16_table_export(
        tmp_path / "legacy_v2_no_w4",
        public_base_url=public_origin,
        release_id=curr_urn,
        emit_v2=True,
        emit_graph_artifacts=True,
        multi_part_relationships=True,
    )
    v2_leg_path = legacy_dir / "publication.v2.json"
    v2_leg = json.loads(v2_leg_path.read_text(encoding="utf-8"))
    for fam_pin in v2_leg["graphArtifacts"].pop("familyShards", {}).values():
        (legacy_dir / fam_pin["path"]).unlink(missing_ok=True)
    v2_leg.pop("powerDiff", None)
    v2_leg_path.write_text(json.dumps(v2_leg, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    assert "familyShards" not in v2_leg["graphArtifacts"]
    assert "powerDiff" not in v2_leg
    assert pp.verify_export_dir(legacy_dir)["audit"]["passed"] is True
    ds.validate_publication_manifest(v2_leg, public_base_url=public_origin, public_dir=legacy_dir)

    # existing_history fail-closed rejections (traversal, disallowed prefix, cross-origin URL, bool bytes, bad sha, bad release_id)
    base_good_hist = {
        "prevReleaseId": older_urn,
        "currReleaseId": prev_urn,
        "path": valid_hist_path,
        "url": f"{base_url}/{valid_hist_path}",
        "sha256": "b" * 64,
        "bytes": 512,
    }
    bad_hist_cases: list[tuple[str, dict[str, Any], str]] = [
        ("traversal_dotdot", {**base_good_hist, "path": f"{rel_prefix}/power_diff/../escape.json", "url": None}, "traversal"),
        ("leading_slash", {**base_good_hist, "path": "/power_diff/a.json", "url": None}, "relative POSIX"),
        ("backslash", {**base_good_hist, "path": f"{rel_prefix}\\power_diff\\a.json", "url": None}, "relative POSIX"),
        ("wrong_prefix", {**base_good_hist, "path": "releases/other-rel/power_diff/a.json", "url": None}, "must stay under"),
        ("index_in_history", {**base_good_hist, "path": f"{rel_prefix}/power_diff/index.json", "url": None}, "not index.json"),
        ("cross_origin_url", {**base_good_hist, "url": f"https://evil.example/spicyentities/{valid_hist_path}"}, "same-origin"),
        ("mismatched_url", {**base_good_hist, "url": f"{base_url}/power_diff/different.json"}, "expected"),
        ("bool_bytes", {**base_good_hist, "bytes": True}, "bytes"),
        ("zero_bytes", {**base_good_hist, "bytes": 0}, "bytes"),
        ("bad_sha", {**base_good_hist, "sha256": "deadbeef"}, "sha256"),
        ("bad_audience", {**base_good_hist, "audience": "internal_evidence_only"}, "publishable"),
        ("whitespace_release_id", {**base_good_hist, "prevReleaseId": "urn:bad release"}, "whitespace"),
        ("conflicting_release_id", {**base_good_hist, "prev_release_id": "urn:other:release"}, "Conflicting"),
    ]
    for cname, bad_item, err_match in bad_hist_cases:
        with pytest.raises(ValueError, match=err_match):
            pd_mod.write_power_diff_artifacts(
                DossierSource(public_dir=prev_dir),
                DossierSource(public_dir=curr_dir),
                tmp_path / f"bad_hist_{cname}",
                rel_prefix=rel_prefix,
                base_url=base_url,
                existing_history=[bad_item],
            )


def test_wave4_precision_hardening_wilson_sequence_holds_and_est_v3_bools(tmp_path: Path) -> None:
    """wilson_one_sided_lower fails closed on NaN/inf/bool/out-of-range; org_precision_gate handles
    Sequence-typed held_strata and strictly validates est-v3 base_strata types."""
    # 1. wilson_one_sided_lower fail-closed validation
    for bad_point in (float("nan"), float("inf"), float("-inf"), True, False, -0.001, 1.001):
        with pytest.raises(ValueError, match="point"):
            precision.wilson_one_sided_lower(bad_point, 300.0)
    for bad_neff in (float("nan"), float("inf"), float("-inf"), True, False, 0.0, -5.0):
        with pytest.raises(ValueError, match="n_eff"):
            precision.wilson_one_sided_lower(1.0, bad_neff)
    for bad_alpha in (float("nan"), float("inf"), True, False, 0.0, 1.0, -0.05):
        with pytest.raises(ValueError, match="alpha"):
            precision.wilson_one_sided_lower(1.0, 300.0, alpha=bad_alpha)

    # 2. Sequence-typed held_strata handled identically to precision_gate()
    stratum = "organization:sam~sec@er-cascade-stage4@1"
    pins_299 = _make_org_pins(tmp_path / "seq_pins", {"org-audit-seq": {"n": 299, "successes": 299}})
    audit_sha = pins_299["org-audit-seq"].sha256
    entry_299 = precision.PostEstimateAuditEntry(
        stratum=stratum,
        evidence_pin="org-audit-seq",
        N_h=5000,
        n=299,
        successes=299,
        census=False,
        expected_sha256=audit_sha,
    )
    j_rows = [
        {
            "entity_kind": "organization",
            "left_source_system": "sam",
            "right_source_system": "sec",
            "method_version": "er-cascade-stage4@1",
            "judgement": "positive",
            "actor": "er-cascade",
            "retracted_at": None,
        }
        for _ in range(12)
    ]
    res = precision.org_precision_gate(
        pins_299,
        judgements=j_rows,
        post_estimate_registry=(entry_299,),
        held_strata=[
            {
                "stratum": stratum,
                "admitted": 12,
                "held": 5,
                "excluded": 2,
                "total_population": 19,
            }
        ],
    )
    rhd = res["recall_hold_diagnostic"]
    assert rhd["report_only"] is True
    assert rhd["per_stratum"][stratum]["held"] == 5
    assert rhd["per_stratum"][stratum]["excluded"] == 2
    assert rhd["per_stratum"][stratum]["admitted"] == 12
    assert rhd["per_stratum"][stratum]["hold_sources"]["resolved_by"] == "caller_override"

    # Conflicting admitted count in Sequence held_strata is refused
    with pytest.raises(ValueError, match="admitted=99 disagrees"):
        precision.org_precision_gate(
            pins_299,
            judgements=j_rows,
            post_estimate_registry=(entry_299,),
            held_strata=[{"stratum": stratum, "admitted": 99, "held": 1}],
        )

    # Duplicate stratum in Sequence held_strata is refused
    with pytest.raises(ValueError, match="Duplicate stratum"):
        precision.org_precision_gate(
            pins_299,
            judgements=j_rows,
            post_estimate_registry=(entry_299,),
            held_strata=[
                {"stratum": stratum, "held": 1},
                {"stratum": stratum, "held": 2},
            ],
        )

    # 3. Strict non-bool int and strict bool validation on est-v3 base_strata
    def _make_est_pins(stratum_entry: dict[str, Any], tag: str) -> Pins:
        return _make_org_pins(
            tmp_path / f"est_{tag}",
            {
                precision.ESTIMATE_PIN: {
                    "inputs": {},
                    "binomial_inputs": {"per_stratum": [stratum_entry]},
                }
            },
        )

    base_entry = {
        "stratum": "organization:lei~sam@deterministic@1",
        "class": precision.ORG_GATE_CLASS,
        "N_h": 500,
        "census": False,
        precision.GATE_SCENARIO: {"n": 300, "successes": 300},
    }
    # Clean est-v3 org stratum passes
    clean_est = precision.org_precision_gate(_make_est_pins(base_entry, "clean"), post_estimate_registry=())
    assert clean_est["one_sided_lower"] >= precision.THRESHOLD

    # Bool in N_h, n, successes, or non-bool in census is strictly rejected (TypeError)
    for tag, bad_entry in (
        ("bool_nh", {**base_entry, "N_h": True}),
        ("int_census", {**base_entry, "census": 1}),
        ("bool_n", {**base_entry, precision.GATE_SCENARIO: {"n": True, "successes": 1}}),
        ("bool_succ", {**base_entry, precision.GATE_SCENARIO: {"n": 300, "successes": True}}),
    ):
        with pytest.raises(TypeError):
            precision.org_precision_gate(_make_est_pins(bad_entry, tag), post_estimate_registry=())
