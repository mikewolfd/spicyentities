"""Tests for Phase 2B Part 2 (ss-t939):

1. Resumable content-addressed ``phase_cache_dir`` in ``connector_engine.py``:
   - Deterministic SHA-256 ``phase_key`` across multi-phase ``(0,0) -> (1,0) -> (1,1) -> (2,0)`` runs;
   - Atomic write (``<phase_key>.tmp`` -> ``os.replace`` -> ``<phase_key>/manifest.json`` with
     per-file ``file_digest`` SHA-256 + byte size + ``receiptSha256``);
   - Exact resume hit skipping re-extraction and producing bit-identical outputs;
   - Selective invalidation: changing a Phase 1B connector's input pin digest invalidates
     Phase 1B & Phase 2 while keeping Phase 1A cached; changing ``as_of`` invalidates all phases;
   - Fail-closed corruption detection: corrupting one cached Parquet (bit flip or truncation)
     or tampering with ``manifest.json`` NEVER silently reuses stale bytes (raises when
     ``fail_on_corrupt_phase_cache=True`` and cleanly rebuilds by default);
   - Fail-closed symlink refusal inside ``phase_cache_dir`` (root, phase dir, or cached Parquet).
2. Fail-closed production/GA ban on synthetic unit-test ``ErCascade`` calibration:
   - ``ErCascadeConnector`` and ``run_connectors()`` refuse ``tests.*`` / synthetic / fixture
     calibration sources and artifacts flagged ``synthetic=True`` unless explicitly opted in;
   - ``ReleaseConfig`` hardcodes ``allow_synthetic_calibration=False`` and refuses any attempt
     to enable synthetic calibration or reference ``tests.*`` calibration sources/files;
   - Valid non-synthetic calibration artifacts round-trip cleanly with exact SHA-256 + ECE checks.
3. Versioned in-repo declarative ``release_runner.py`` + CLI:
   - JSON and TOML config parsing with zero hardcoded developer home paths (refused fail-closed);
   - Fail-closed verification of ``pinned_inputs`` SHA-256 digests, symlinks, base snapshot lock,
     ``as_of`` monotonicity, and GA gate allowlist;
   - End-to-end ``validate-config`` and ``plan`` CLI commands reflecting live phase-cache hits/misses;
   - End-to-end ``execute_release_connectors()`` using ``phase_cache_dir``.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from dataclasses import dataclass, field, replace as dc_replace
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    PHASE_CACHE_MANIFEST_FILENAME,
    ConnectorEngineError,
    ConnectorRegistrationError,
    EngineOptions,
    PhaseCacheCorruptionError,
    UnissuedAnchorError,
    compute_phase_key,
    plan_connector_phases,
    resolve_ledger_head_sha256,
    run_connectors,
    verify_phase_cache_entry,
)
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.er_cascade.calibration import (
    LabeledPairExample,
    Stage3Config,
    train_and_calibrate_stage3,
)
from spicyentities.er_cascade.runner import (
    BlindAuditReceipt,
    ErCascadeConnector,
    is_synthetic_calibration_source,
    load_verified_calibration_artifact,
    serialize_calibration_artifact,
    validate_calibration_provenance,
)
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import copy_ledger, issue
from spicyentities.names import normalize_name
from spicyentities.release_runner import (
    RELEASE_CONFIG_SCHEMA_VERSION,
    ReleaseConfig,
    ReleaseConfigError,
    execute_release_connectors,
    load_release_config,
    main as release_runner_main,
    parse_release_config,
    plan_release,
    validate_release_config,
)

AS_OF = date(2026, 12, 24)
AS_OF_NEXT = date(2026, 12, 25)
VALID_HEX64 = "a" * 64


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    """Real DDK catalog builder using offline stub DocSpec jobs (zero external binary required)."""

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
                pa.table({c: pa.array([], type=pa.string()) for c in cols}),
                out_path,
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


def _valid_attestation() -> StatutoryWallAttestation:
    return StatutoryWallAttestation(
        excludes_52_usc_30111_a_4=True,
        excludes_5_usc_13107=True,
        excludes_daniel_anderl_pii=True,
        ein_never_merge_key=True,
        private_individuals_internal=True,
        notes="Clean synthetic phase-cache verification connector.",
    )


def _valid_visual_ref() -> RawVisualReviewRef:
    return RawVisualReviewRef(
        ticket_id="ss-t939",
        review_doc_path="evaluation/lineage.md",
        original_path="raw/phase-cache-fixture/sample.json",
        original_sha256=VALID_HEX64,
        locator_or_page="sample#1",
        viewed_image_path="evaluation/lineage.md",
        sample_limits="Bounded synthetic unit-test fixture.",
        disposition="valid",
    )


def _write_pin(path: Path, content: bytes, *, system: str = "sam") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-24T00:00:00Z",
        scope="ss-t939-test",
        source_url=None,
    )


def _dir_table_digests(tables_dir: Path) -> dict[str, str]:
    digests: dict[str, str] = {}
    for p in sorted(tables_dir.rglob("*.parquet")):
        rel = p.relative_to(tables_dir).as_posix()
        with p.open("rb") as fh:
            digests[rel] = hashlib.file_digest(fh, "sha256").hexdigest()
    return digests


def _build_calibrated_artifact():
    """Build a small deterministic Stage 3 CalibrationArtifact clearing ECE <= 0.03."""
    import math
    import random

    rng = random.Random(20261225)
    true_w = [3.2, 2.4, 1.5, 1.2, 1.4, 0.9, 2.1, 2.2, 0.6, 1.6, 0.9, 0.8, 0.8, 0.35, 1.3]
    true_bias = -7.8
    examples: list[LabeledPairExample] = []
    for i in range(450):
        bucket = i % 3
        if bucket == 0:
            feats = (
                rng.uniform(0.75, 1.0),
                rng.uniform(0.82, 1.0),
                1.0 if rng.random() < 0.65 else 0.0,
                1.0 if rng.random() < 0.85 else 0.0,
                1.0 if rng.random() < 0.9 else 0.0,
                1.0 if rng.random() < 0.65 else 0.0,
                1.0 if rng.random() < 0.55 else 0.0,
                1.0 if rng.random() < 0.50 else 0.0,
                rng.uniform(0.4, 1.0),
                rng.uniform(0.6, 1.0),
                1.0 if rng.random() < 0.2 else 0.0,
                float(rng.choice([0, 0, 1])),
                float(rng.choice([0, 1, 1])),
                rng.uniform(0.0, 2.5),
                float(rng.choice([2, 2, 3])),
            )
        elif bucket == 1:
            feats = (
                rng.uniform(0.45, 0.90),
                rng.uniform(0.55, 0.92),
                1.0 if rng.random() < 0.25 else 0.0,
                rng.choice([-1.0, 0.0, 1.0]),
                rng.choice([-1.0, 0.0, 1.0]),
                1.0 if rng.random() < 0.2 else 0.0,
                1.0 if rng.random() < 0.15 else 0.0,
                1.0 if rng.random() < 0.15 else 0.0,
                rng.uniform(0.0, 0.8),
                rng.uniform(0.2, 0.85),
                1.0 if rng.random() < 0.1 else 0.0,
                float(rng.choice([0, 0, 1])),
                float(rng.choice([0, 1, 1])),
                rng.uniform(0.0, 1.0),
                float(rng.choice([1, 2])),
            )
        else:
            feats = (
                rng.uniform(0.05, 0.55),
                rng.uniform(0.25, 0.72),
                0.0,
                rng.choice([-1.0, 0.0, 0.0]),
                rng.choice([-1.0, -1.0, 0.0]),
                0.0,
                0.0,
                0.0,
                rng.uniform(0.0, 0.3),
                rng.uniform(0.0, 0.3),
                0.0,
                0.0,
                0.0,
                0.0,
                1.0,
            )
        z = true_bias + sum(w * x for w, x in zip(true_w, feats, strict=True))
        p_true = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, z))))
        label = 1 if rng.random() < p_true else 0
        examples.append(
            LabeledPairExample(
                pair_id=f"p2b_pair_{i:04d}",
                entity_kind="organization",
                left_system="sam",
                left_identifier=f"P2BSAM{i:06d}",
                right_system="sec",
                right_identifier=f"{2000000000 + i:010d}",
                features=feats,
                label=label,
                method_version="blind-audit-panel@v1",
                actor="independent-panel",
            )
        )
    art = train_and_calibrate_stage3(
        examples,
        config=Stage3Config(n_splits=5, max_ece=0.03, strict_gate=True),
    )
    assert art.gate_passed and art.metrics.ece <= 0.03
    return art


@pytest.fixture(scope="module")
def frozen_env(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Freeze one compact DDK-locked fixture base snapshot for all tests in this module."""
    root = tmp_path_factory.mktemp("p2b_phase_cache_env")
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
    snap_dir = root / "base_snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    con = duckdb.connect(":memory:")
    try:
        con.register("orgs", con.read_parquet(str(base.tables["linked/organizations"])))
        con.register("ids", con.read_parquet(str(base.tables["linked/entity-identifiers"])))
        pub_orgs = con.execute(
            """
            SELECT o.org_id, i.source_system, i.source_identifier
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY o.org_id
            """
        ).fetchall()
    finally:
        con.close()

    return {
        "root": root,
        "snap_dir": snap_dir,
        "manifest": manifest,
        "base": base,
        "ledger_tail": ledger_tail,
        "pub_orgs": pub_orgs,
    }


@dataclass
class _CountingPhase0Connector:
    """Phase 0 (1A) Tier-2 spine minter recording exact ``extract()`` invocation counts."""

    pin_key: str = "spine_pin"
    tier2_uei: str = "A1B2C3D4E5F6"
    canonical_name: str = "Phase Zero Spine Holdings LLC"
    extract_calls: int = field(default=0, init=False)

    name: str = "phase0-spine-minter"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
    identifier_systems: tuple[str, ...] = ("sam",)
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        self.extract_calls += 1
        pin = ctx.input_pins[self.pin_key]
        obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": f"obs-{self.tier2_uei}",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": self.tier2_uei,
                    "canonical_name": self.canonical_name,
                    "normalized_name": normalize_name(self.canonical_name),
                    "role_or_kind": "sam_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "VA",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:phase0_spine@sha256:{pin.sha256}#1",
                }
            ],
            schema=ENTITY_OBS_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=obs,
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )


@dataclass
class _CountingPhase1BConnector:
    """Phase 1 (1B) cross-linker named ``pudl_ex21`` adding a DBA label onto the Phase 0 org."""

    pin_key: str = "p1b_pin"
    target_uei: str = "A1B2C3D4E5F6"
    label_text: str = "Phase 1B Crosslinked Subsidiary Alias"
    extract_calls: int = field(default=0, init=False)

    name: str = "pudl_ex21"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
    identifier_systems: tuple[str, ...] = ("sam",)
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        self.extract_calls += 1
        pin = ctx.input_pins[self.pin_key]
        # Verify Phase 0 org is already visible inside intermediate base_tables!
        con = duckdb.connect(":memory:")
        try:
            cnt = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?) "
                "WHERE source_system = 'sam' AND source_identifier = ?",
                [str(ctx.base_tables["linked/entity-identifiers"]), self.target_uei],
            ).fetchone()[0]
        finally:
            con.close()
        assert cnt == 1, "Phase 1B must see Phase 0 materialized entity in base_tables"

        lbl = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": self.target_uei,
                    "label_kind": "dba",
                    "label": f"{self.label_text} ({pin.sha256[:8]})",
                    "tenure": 0,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "source_sha256": pin.sha256,
                }
            ],
            schema=LABEL_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=lbl,
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )


@dataclass
class _CountingPhase2Connector:
    """Phase 2 non-ID-minting connector (``identifier_systems == ()``) recording extract calls."""

    pin_key: str = "p2_pin"
    extract_calls: int = field(default=0, init=False)

    name: str = "phase2-observer"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
    identifier_systems: tuple[str, ...] = ()
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        self.extract_calls += 1
        pin = ctx.input_pins[self.pin_key]
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )


# ---------------------------------------------------------------------------
# 1. Resumable Content-Addressed Phase Cache Tests
# ---------------------------------------------------------------------------


def test_phase_cache_resume_selective_invalidation_and_bit_parity(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_env["base"]
    ledger_tail = frozen_env["ledger_tail"]
    cache_dir = tmp_path / "phase_cache"

    pin0 = _write_pin(tmp_path / "inputs/p0.json", b'{"phase": 0, "rev": 1}')
    pin1 = _write_pin(tmp_path / "inputs/p1b.json", b'{"phase": "1b", "rev": 1}')
    pin2 = _write_pin(tmp_path / "inputs/p2.json", b'{"phase": 2, "rev": 1}')

    c0 = _CountingPhase0Connector()
    c1 = _CountingPhase1BConnector()
    c2 = _CountingPhase2Connector()
    per_pins = {
        c0.name: {"spine_pin": pin0},
        c1.name: {"p1b_pin": pin1},
        c2.name: {"p2_pin": pin2},
    }

    # Cold run: all 3 phases (0,0), (1,0), (2,0) miss and seal atomic manifest.json files.
    res1 = run_connectors(
        base,
        (c0, c1, c2),
        output_dir=tmp_path / "out_cold",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
        connector_input_pins=per_pins,
        phase_cache_dir=cache_dir,
    )
    assert (c0.extract_calls, c1.extract_calls, c2.extract_calls) == (1, 1, 1)
    assert [e["status"] for e in res1.phase_cache_events] == ["miss", "miss", "miss"]
    assert len(res1.phase_cache_events) == 3

    # Verify no leftover .tmp directories and every phase manifest has file_digest hashes.
    assert not list(cache_dir.glob("*.tmp"))
    for ev in res1.phase_cache_events:
        pdir = Path(ev["cacheDir"])
        manifest = json.loads((pdir / PHASE_CACHE_MANIFEST_FILENAME).read_text(encoding="utf-8"))
        assert manifest["phaseKey"] == ev["phaseKey"]
        assert "provenance/l1_holder_index.parquet" in manifest["files"]
        assert "tables/linked/organizations.parquet" in manifest["files"]

    # Warm resume with identical inputs: 100% cache hits (0 extract calls!) and exact table digests.
    res2 = run_connectors(
        base,
        (c0, c1, c2),
        output_dir=tmp_path / "out_warm",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
        connector_input_pins=per_pins,
        phase_cache_dir=cache_dir,
    )
    assert (c0.extract_calls, c1.extract_calls, c2.extract_calls) == (1, 1, 1)
    assert [e["status"] for e in res2.phase_cache_events] == ["hit", "hit", "hit"]
    assert _dir_table_digests(res1.tables_dir) == _dir_table_digests(res2.tables_dir)

    # Selective invalidation: change ONLY Phase 1B's input pin digest!
    # Phase 0 MUST stay a cache hit, while Phase 1B and downstream Phase 2 MUST invalidate & rebuild!
    pin1_v2 = _write_pin(tmp_path / "inputs/p1b_v2.json", b'{"phase": "1b", "rev": 2}')
    per_pins_v2 = {
        c0.name: {"spine_pin": pin0},
        c1.name: {"p1b_pin": pin1_v2},
        c2.name: {"p2_pin": pin2},
    }
    res3 = run_connectors(
        base,
        (c0, c1, c2),
        output_dir=tmp_path / "out_p1b_changed",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
        connector_input_pins=per_pins_v2,
        phase_cache_dir=cache_dir,
    )
    assert (c0.extract_calls, c1.extract_calls, c2.extract_calls) == (1, 2, 2)
    assert [e["status"] for e in res3.phase_cache_events] == ["hit", "miss", "miss"]
    assert res3.phase_cache_events[0]["phaseKey"] == res1.phase_cache_events[0]["phaseKey"]
    assert res3.phase_cache_events[1]["phaseKey"] != res1.phase_cache_events[1]["phaseKey"]
    assert res3.phase_cache_events[2]["phaseKey"] != res1.phase_cache_events[2]["phaseKey"]

    # Confirm the new label from pin1_v2 landed in output.
    labels = pq.read_table(res3.tables_dir / "linked/entity-labels.parquet").to_pylist()
    assert any(pin1_v2.sha256[:8] in str(row.get("label", "")) for row in labels)

    # Changing as_of MUST invalidate Phase 0 and all downstream phases!
    res4 = run_connectors(
        base,
        (c0, c1, c2),
        output_dir=tmp_path / "out_as_of_changed",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF_NEXT, two_phase=True, run_precision_gate=False),
        connector_input_pins=per_pins_v2,
        phase_cache_dir=cache_dir,
    )
    assert (c0.extract_calls, c1.extract_calls, c2.extract_calls) == (2, 3, 3)
    assert [e["status"] for e in res4.phase_cache_events] == ["miss", "miss", "miss"]
    assert res4.phase_cache_events[0]["phaseKey"] != res3.phase_cache_events[0]["phaseKey"]


def test_phase_cache_corrupt_parquet_and_symlink_fail_closed(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_env["base"]
    ledger_tail = frozen_env["ledger_tail"]
    cache_dir = tmp_path / "phase_cache_corrupt"

    pin0 = _write_pin(tmp_path / "inputs/p0.json", b'{"phase": 0}')
    pin1 = _write_pin(tmp_path / "inputs/p1.json", b'{"phase": 1}')
    c0 = _CountingPhase0Connector()
    c1 = _CountingPhase1BConnector()
    per_pins = {c0.name: {"spine_pin": pin0}, c1.name: {"p1b_pin": pin1}}

    res1 = run_connectors(
        base,
        (c0, c1),
        output_dir=tmp_path / "out1",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
        connector_input_pins=per_pins,
        phase_cache_dir=cache_dir,
    )
    assert (c0.extract_calls, c1.extract_calls) == (1, 1)

    p0_dir = Path(res1.phase_cache_events[0]["cacheDir"])
    p0_key = res1.phase_cache_events[0]["phaseKey"]
    org_pq = p0_dir / "tables/linked/organizations.parquet"

    # Flip one byte inside the cached Phase 0 Parquet file (same byte size, different SHA-256!).
    orig_bytes = org_pq.read_bytes()
    corrupted = bytearray(orig_bytes)
    corrupted[len(corrupted) // 2] ^= 0xFF
    org_pq.write_bytes(bytes(corrupted))

    # Direct verifier MUST fail closed!
    with pytest.raises(PhaseCacheCorruptionError, match="SHA-256 mismatch"):
        verify_phase_cache_entry(
            p0_dir,
            expected_phase_key=p0_key,
            expected_table_aliases=tuple(sorted(base.tables.keys())),
            phase_cache_root=cache_dir,
        )

    # Strict mode (`fail_on_corrupt_phase_cache=True`) MUST raise fail-closed (never reuse!).
    with pytest.raises(PhaseCacheCorruptionError, match="SHA-256 mismatch"):
        run_connectors(
            base,
            (c0, c1),
            output_dir=tmp_path / "out_strict_fail",
            ledger=ledger_tail,
            options=EngineOptions(
                as_of=AS_OF,
                two_phase=True,
                run_precision_gate=False,
                fail_on_corrupt_phase_cache=True,
            ),
            connector_input_pins=per_pins,
            phase_cache_dir=cache_dir,
        )
    assert (c0.extract_calls, c1.extract_calls) == (1, 1)

    # Default resume mode MUST detect corruption, discard corrupt entry, and rebuild Phase 0 cleanly!
    res2 = run_connectors(
        base,
        (c0, c1),
        output_dir=tmp_path / "out_rebuilt",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
        connector_input_pins=per_pins,
        phase_cache_dir=cache_dir,
    )
    assert c0.extract_calls == 2  # Rebuilt Phase 0!
    assert res2.phase_cache_events[0]["status"] == "rebuilt_after_corruption"
    assert res2.phase_cache_events[1]["status"] == "hit"  # Phase 1 stayed intact & verified!
    assert _dir_table_digests(res1.tables_dir) == _dir_table_digests(res2.tables_dir)

    # Symlink inside a cached phase MUST fail closed even when fail_on_corrupt_phase_cache=False!
    decoy = tmp_path / "decoy.parquet"
    decoy.write_bytes(orig_bytes)
    org_pq.unlink()
    os.symlink(decoy, org_pq)

    with pytest.raises(PhaseCacheCorruptionError, match="symbolic link refused"):
        run_connectors(
            base,
            (c0, c1),
            output_dir=tmp_path / "out_symlink_fail",
            ledger=ledger_tail,
            options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
            connector_input_pins=per_pins,
            phase_cache_dir=cache_dir,
        )

    # Symlink as phase_cache_dir root MUST also fail closed!
    sym_cache_root = tmp_path / "symlink_cache_root"
    os.symlink(cache_dir, sym_cache_root)
    with pytest.raises(PhaseCacheCorruptionError, match="symbolic link"):
        run_connectors(
            base,
            (c0, c1),
            output_dir=tmp_path / "out_symlink_root_fail",
            ledger=ledger_tail,
            options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
            connector_input_pins=per_pins,
            phase_cache_dir=sym_cache_root,
        )


def test_phase_key_ignores_path_names_and_timestamps_and_tracks_digests(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_env["base"]
    c0 = _CountingPhase0Connector()
    payload = b'{"identical_bytes": true}'
    pin_a = _write_pin(tmp_path / "dir_a/alpha.json", payload)
    pin_b = _write_pin(tmp_path / "dir_b/beta_renamed.json", payload)
    pin_diff = _write_pin(tmp_path / "dir_a/alpha_diff.json", b'{"identical_bytes": false}')

    key_a, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(c0,),
        global_pins={},
        per_connector_pins={c0.name: {"spine_pin": pin_a}},
        as_of=AS_OF,
    )
    key_b, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(c0,),
        global_pins={},
        per_connector_pins={c0.name: {"spine_pin": pin_b}},
        as_of=AS_OF,
    )
    key_diff, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(c0,),
        global_pins={},
        per_connector_pins={c0.name: {"spine_pin": pin_diff}},
        as_of=AS_OF,
    )
    # Identical bytes at different filenames/paths produce identical phase_key; different bytes differ!
    assert key_a == key_b
    assert key_a != key_diff

    # Conflicting phase_cache_dir between EngineOptions and run_connectors() fails closed.
    with pytest.raises(ConnectorEngineError, match="Conflicting phase_cache_dir"):
        run_connectors(
            base,
            (c0,),
            output_dir=tmp_path / "out_conflict",
            ledger=frozen_env["ledger_tail"],
            options=EngineOptions(as_of=AS_OF, phase_cache_dir=tmp_path / "cache_a"),
            phase_cache_dir=tmp_path / "cache_b",
        )


# ---------------------------------------------------------------------------
# 2. Fail-Closed Production Ban on Synthetic ErCascade Calibration
# ---------------------------------------------------------------------------


def test_er_cascade_refuses_synthetic_and_tests_calibration_provenance(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    artifact = _build_calibrated_artifact()

    # Detection helper catches tests.*, synthetic, fixture, and _generate_calibrated_training_dataset.
    for bad_source in (
        "tests.test_er_cascade._generate_calibrated_training_dataset",
        "tests/test_er_cascade.py",
        "synthetic-v72-calibration",
        "seed-fixture@v1",
        "unit-test-panel",
    ):
        assert is_synthetic_calibration_source(bad_source) is True
        with pytest.raises(ValueError, match="Refusing synthetic or unit-test"):
            ErCascadeConnector(
                cards=[],
                calibration_artifact=artifact,
                calibration_source=bad_source,
            )

    assert is_synthetic_calibration_source("blind-human-audit:2026-12-24-panel-v1") is False

    # Production/GA mode (`require_calibration_provenance=True`) refuses missing provenance!
    with pytest.raises(ValueError, match="requires explicit non-synthetic"):
        ErCascadeConnector(
            cards=[],
            calibration_artifact=artifact,
            require_calibration_provenance=True,
        )

    # Unit tests may explicitly opt in via allow_synthetic_calibration=True on BOTH connector & EngineOptions.
    synth_conn = ErCascadeConnector(
        cards=[],
        calibration_artifact=artifact,
        calibration_source="tests.test_er_cascade._generate_calibrated_training_dataset",
        allow_synthetic_calibration=True,
    )
    # Default EngineOptions (allow_synthetic_calibration=False) MUST refuse even opted-in connector!
    with pytest.raises(ConnectorRegistrationError, match="allow_synthetic_calibration"):
        run_connectors(
            frozen_env["base"],
            (synth_conn,),
            output_dir=tmp_path / "out_synth_refused",
            ledger=frozen_env["ledger_tail"],
            options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
        )

    # EngineOptions(allow_synthetic_calibration=True) permits isolated unit-test fixture run.
    res_ok = run_connectors(
        frozen_env["base"],
        (synth_conn,),
        output_dir=tmp_path / "out_synth_opted_in",
        ledger=frozen_env["ledger_tail"],
        options=EngineOptions(
            as_of=AS_OF,
            run_precision_gate=False,
            allow_synthetic_calibration=True,
        ),
    )
    assert (res_ok.tables_dir / "linked/review-queue.parquet").is_file()

    # Serialized JSON calibration artifact flagged synthetic=True MUST be refused unless opted in
    # (even when its filename looks clean!).
    synth_json = tmp_path / "ga_calibration_panel_flagged.json"
    synth_json.write_text(
        json.dumps(
            serialize_calibration_artifact(
                artifact,
                calibration_source="blind-human-audit:2026-12-24",
                synthetic=True,
            ),
            indent=2,
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="flagged synthetic=True"):
        load_verified_calibration_artifact(synth_json, allow_synthetic_calibration=False)

    # Filename itself containing 'synthetic' is also refused fail-closed.
    synth_name_json = tmp_path / "cal_flagged_synthetic.json"
    synth_name_json.write_text(
        json.dumps(
            serialize_calibration_artifact(
                artifact,
                calibration_source="blind-human-audit:2026-12-24",
                synthetic=False,
            ),
            indent=2,
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="calibration filename"):
        load_verified_calibration_artifact(synth_name_json, allow_synthetic_calibration=False)

    # Clean non-synthetic serialized calibration artifact loads and verifies cleanly.
    clean_json = tmp_path / "er_calibration_ga_v73.json"
    clean_payload = serialize_calibration_artifact(
        artifact,
        calibration_source="blind-human-audit:panel-2026-12-24",
        synthetic=False,
    )
    clean_json.write_text(
        json.dumps(clean_payload, indent=2),
        encoding="utf-8",
    )
    clean_sha = hashlib.sha256(clean_json.read_bytes()).hexdigest()
    loaded_art, loaded_src = load_verified_calibration_artifact(
        clean_json,
        expected_file_sha256=clean_sha,
        calibration_source="blind-human-audit:panel-2026-12-24",
        allow_synthetic_calibration=False,
    )
    assert loaded_src == "blind-human-audit:panel-2026-12-24"
    assert loaded_art.artifact_sha256 == clean_payload["artifact_sha256"]

    # Symlinked calibration artifact is refused fail-closed.
    sym_cal = tmp_path / "symlink_cal.json"
    os.symlink(clean_json, sym_cal)
    with pytest.raises(ValueError, match="symlink"):
        load_verified_calibration_artifact(sym_cal)

    # validate_calibration_provenance refuses non-bool flag tricks.
    with pytest.raises(ValueError, match="must be a bool"):
        validate_calibration_provenance(allow_synthetic_calibration="yes")  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 3. Declarative ReleaseConfig & CLI (validate-config / plan / execute) Tests
# ---------------------------------------------------------------------------


def _write_sample_release_config(
    work_dir: Path,
    *,
    snap_dir: Path,
    ledger_tail: Path,
    fmt: str = "json",
    include_er_cascade: bool = False,
    cal_artifact_path: Path | None = None,
    cal_source: str = "blind-human-audit:panel-2026-12-24",
) -> tuple[Path, Path]:
    pin_file = work_dir / "inputs/cisa_dotgov_domains.parquet"
    pin_bytes = b"PAR1-test-pin-payload"
    pin_file.parent.mkdir(parents=True, exist_ok=True)
    pin_file.write_bytes(pin_bytes)
    pin_sha = hashlib.sha256(pin_bytes).hexdigest()

    snap_rel = os.path.relpath(snap_dir, work_dir)
    ledger_rel = os.path.relpath(ledger_tail, work_dir)

    connectors: list[Any] = ["cisa_gov", "cross-connector-reconcile"]
    er_block: dict[str, Any] | None = None
    if include_er_cascade:
        assert cal_artifact_path is not None
        cal_sha = hashlib.sha256(cal_artifact_path.read_bytes()).hexdigest()
        connectors.append("er-cascade")
        er_block = {
            "calibration_artifact_path": os.path.relpath(cal_artifact_path, work_dir),
            "calibration_artifact_sha256": cal_sha,
            "calibration_source": cal_source,
            "emit_mode": "review_queue",
            "max_ece": 0.03,
        }

    if fmt == "json":
        cfg_doc: dict[str, Any] = {
            "schema_version": RELEASE_CONFIG_SCHEMA_VERSION,
            "release_id": "seed-v73-ga",
            "as_of": "2026-12-24",
            "base_snapshot_dir": snap_rel,
            "phase_cache_dir": "phase_cache",
            "output_dir": "out_release",
            "ledger_path": ledger_rel,
            "two_phase": True,
            "allow_synthetic_calibration": False,
            "connectors": connectors,
            "pinned_inputs": {
                "cisa_gov": {
                    "cisa_dotgov_domains": {
                        "system": "cisa_dotgov_domains",
                        "path": "inputs/cisa_dotgov_domains.parquet",
                        "sha256": pin_sha,
                        "provenance": "retained",
                        "observed_at": "2026-12-24T00:00:00Z",
                        "scope": "seed-v73-ga",
                    }
                }
            },
        }
        if er_block is not None:
            cfg_doc["er_cascade"] = er_block
        cfg_path = work_dir / "release.json"
        cfg_path.write_text(json.dumps(cfg_doc, indent=2) + "\n", encoding="utf-8")
    else:
        toml_lines = [
            f'schema_version = "{RELEASE_CONFIG_SCHEMA_VERSION}"',
            'release_id = "seed-v73-ga"',
            'as_of = "2026-12-24"',
            f'base_snapshot_dir = "{snap_rel}"',
            'phase_cache_dir = "phase_cache"',
            'output_dir = "out_release"',
            f'ledger_path = "{ledger_rel}"',
            "two_phase = true",
            "allow_synthetic_calibration = false",
            f"connectors = {json.dumps(connectors)}",
            "",
            '[pinned_inputs.cisa_gov.cisa_dotgov_domains]',
            'system = "cisa_dotgov_domains"',
            'path = "inputs/cisa_dotgov_domains.parquet"',
            f'sha256 = "{pin_sha}"',
            'provenance = "retained"',
            'observed_at = "2026-12-24T00:00:00Z"',
            'scope = "seed-v73-ga"',
        ]
        cfg_path = work_dir / "release.toml"
        cfg_path.write_text("\n".join(toml_lines) + "\n", encoding="utf-8")
    return cfg_path, pin_file


def test_release_runner_validate_config_and_plan_json_and_toml(
    frozen_env: dict[str, Any],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    artifact = _build_calibrated_artifact()
    cal_path = tmp_path / "ga_calibration_panel_20261224.json"
    cal_path.write_text(
        json.dumps(
            serialize_calibration_artifact(
                artifact,
                calibration_source="blind-human-audit:panel-2026-12-24",
                synthetic=False,
            ),
            indent=2,
        ),
        encoding="utf-8",
    )

    # 1. JSON config with ErCascade (verified non-synthetic artifact) passes validate-config & plan!
    cfg_json, _ = _write_sample_release_config(
        tmp_path,
        snap_dir=frozen_env["snap_dir"],
        ledger_tail=frozen_env["ledger_tail"],
        fmt="json",
        include_er_cascade=True,
        cal_artifact_path=cal_path,
    )
    rc_val = release_runner_main(["validate-config", str(cfg_json)])
    assert rc_val == 0
    val_out = json.loads(capsys.readouterr().out)
    assert val_out["valid"] is True
    assert val_out["releaseId"] == "seed-v73-ga"
    assert val_out["allowSyntheticCalibration"] is False
    assert val_out["verifiedPinCount"] == 1
    assert val_out["phaseCacheEnabled"] is True

    rc_plan = release_runner_main(["plan", str(cfg_json)])
    assert rc_plan == 0
    plan_out = json.loads(capsys.readouterr().out)
    assert plan_out["releaseId"] == "seed-v73-ga"
    assert plan_out["phaseCount"] == 2  # Phase 0 (cisa_gov) + Phase 2 (reconciler + er-cascade)
    assert plan_out["cachedPhaseHits"] == 0
    assert plan_out["phasesToBuild"] == 2
    assert [p["phaseBucket"] for p in plan_out["phases"]] == [[0, 0], [2, 0]]
    assert plan_out["phases"][1]["priorKey"] == plan_out["phases"][0]["phaseKey"]

    # 2. TOML config loads identically!
    cfg_toml, _ = _write_sample_release_config(
        tmp_path / "toml_case",
        snap_dir=frozen_env["snap_dir"],
        ledger_tail=frozen_env["ledger_tail"],
        fmt="toml",
    )
    loaded_toml = load_release_config(cfg_toml)
    assert isinstance(loaded_toml, ReleaseConfig)
    assert loaded_toml.allow_synthetic_calibration is False
    ctx_toml = validate_release_config(loaded_toml, base_dir=cfg_toml.parent)
    plan_toml = plan_release(ctx_toml)
    assert plan_toml["phaseCount"] == 2
    assert plan_toml["verifiedPinCount"] == 1

    # 3. Module CLI invocation (`python -m spicyentities.release_runner plan ...`) works cleanly!
    proc = subprocess.run(
        [sys.executable, "-m", "spicyentities.release_runner", "validate-config", str(cfg_toml)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["valid"] is True


def test_release_runner_refuses_host_paths_synthetic_cal_symlinks_and_pin_mismatch(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    cfg_json, pin_file = _write_sample_release_config(
        tmp_path / "good",
        snap_dir=frozen_env["snap_dir"],
        ledger_tail=frozen_env["ledger_tail"],
        fmt="json",
    )
    base_doc = json.loads(cfg_json.read_text(encoding="utf-8"))

    # 1. Hardcoded developer host path refused fail-closed!
    host_doc = dict(base_doc)
    host_doc["output_dir"] = "/" + "Users" + "/someone/artifacts/out"
    bad_host_cfg = tmp_path / "bad_host.json"
    bad_host_cfg.write_text(json.dumps(host_doc), encoding="utf-8")
    with pytest.raises(ReleaseConfigError, match="hardcoded host path"):
        load_release_config(bad_host_cfg)

    # 2. allow_synthetic_calibration=True refused fail-closed!
    synth_flag_doc = dict(base_doc)
    synth_flag_doc["allow_synthetic_calibration"] = True
    bad_synth_cfg = tmp_path / "bad_synth_flag.json"
    bad_synth_cfg.write_text(json.dumps(synth_flag_doc), encoding="utf-8")
    with pytest.raises(ReleaseConfigError, match="allow_synthetic_calibration"):
        load_release_config(bad_synth_cfg)

    # 3. er_cascade referencing tests.test_er_cascade refused fail-closed!
    artifact = _build_calibrated_artifact()
    cal_file = tmp_path / "good/cal_ga.json"
    cal_file.write_text(
        json.dumps(
            serialize_calibration_artifact(
                artifact,
                calibration_source="tests.test_er_cascade._generate_calibrated_training_dataset",
                synthetic=False,
            )
        ),
        encoding="utf-8",
    )
    er_bad_doc = dict(base_doc)
    er_bad_doc["connectors"] = ["cisa_gov", "er-cascade"]
    er_bad_doc["er_cascade"] = {
        "calibration_artifact_path": "cal_ga.json",
        "calibration_artifact_sha256": hashlib.sha256(cal_file.read_bytes()).hexdigest(),
        "calibration_source": "tests.test_er_cascade._generate_calibrated_training_dataset",
    }
    bad_er_cfg = tmp_path / "good/bad_er.json"
    bad_er_cfg.write_text(json.dumps(er_bad_doc), encoding="utf-8")
    with pytest.raises(ReleaseConfigError, match="synthetic or unit-test"):
        load_release_config(bad_er_cfg)

    # 4. Mutated pinned input bytes -> SHA-256 mismatch refused fail-closed!
    pin_file.write_bytes(b"TAMPERED-PIN-BYTES")
    loaded_good = load_release_config(cfg_json)
    with pytest.raises(ReleaseConfigError, match="SHA-256 mismatch"):
        validate_release_config(loaded_good, base_dir=cfg_json.parent)

    # 5. Symlinked pinned input file -> refused fail-closed!
    real_target = tmp_path / "good/real_target.parquet"
    real_target.write_bytes(b"PAR1-test-pin-payload")
    pin_file.unlink()
    os.symlink(real_target, pin_file)
    with pytest.raises(ReleaseConfigError, match="symbolic link refused"):
        validate_release_config(loaded_good, base_dir=cfg_json.parent)

    # 6. Unknown GA gate refused fail-closed!
    gate_doc = dict(base_doc)
    gate_doc["ga_gates"] = ["not_a_real_gate"]
    bad_gate_cfg = tmp_path / "bad_gate.json"
    bad_gate_cfg.write_text(json.dumps(gate_doc), encoding="utf-8")
    with pytest.raises(ReleaseConfigError, match="Unknown GA gate"):
        load_release_config(bad_gate_cfg)


def test_release_runner_execute_and_replan_shows_cache_hits(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """End-to-end validate -> plan(miss) -> execute(phase_cache_dir) -> plan(hit)."""
    pin0 = _write_pin(tmp_path / "inputs/p0.json", b'{"exec": 0}')
    pin1 = _write_pin(tmp_path / "inputs/p1.json", b'{"exec": 1}')

    snap_rel = os.path.relpath(frozen_env["snap_dir"], tmp_path)
    ledger_rel = os.path.relpath(frozen_env["ledger_tail"], tmp_path)
    cfg_doc = {
        "schema_version": RELEASE_CONFIG_SCHEMA_VERSION,
        "release_id": "seed-v73-exec-test",
        "as_of": AS_OF.isoformat(),
        "base_snapshot_dir": snap_rel,
        "phase_cache_dir": "phase_cache",
        "output_dir": "engine_out",
        "ledger_path": ledger_rel,
        "two_phase": True,
        "run_precision_gate": False,
        "allow_synthetic_calibration": False,
        "connectors": ["phase0-spine-minter", "pudl_ex21"],
        "pinned_inputs": {
            "phase0-spine-minter": {
                "spine_pin": {
                    "system": "sam",
                    "path": "inputs/p0.json",
                    "sha256": pin0.sha256,
                    "provenance": "retained",
                    "observed_at": "2026-12-24T00:00:00Z",
                    "scope": "ss-t939-test",
                }
            },
            "pudl_ex21": {
                "p1b_pin": {
                    "system": "sam",
                    "path": "inputs/p1.json",
                    "sha256": pin1.sha256,
                    "provenance": "retained",
                    "observed_at": "2026-12-24T00:00:00Z",
                    "scope": "ss-t939-test",
                }
            },
        },
    }
    cfg_path = tmp_path / "exec_release.json"
    cfg_path.write_text(json.dumps(cfg_doc, indent=2), encoding="utf-8")

    custom_registry = {
        "phase0-spine-minter": _CountingPhase0Connector,
        "pudl_ex21": _CountingPhase1BConnector,
    }
    cfg = load_release_config(cfg_path)
    ctx = validate_release_config(cfg, base_dir=tmp_path, connector_registry=custom_registry)

    plan_before = plan_release(ctx)
    assert plan_before["cachedPhaseHits"] == 0
    assert [p["cacheState"] for p in plan_before["phases"]] == ["miss", "miss"]

    exec_res = execute_release_connectors(ctx)
    assert [e["status"] for e in exec_res["phaseCacheEvents"]] == ["miss", "miss"]

    plan_after = plan_release(ctx)
    assert plan_after["cachedPhaseHits"] == 2
    assert plan_after["phasesToBuild"] == 0
    assert [p["cacheState"] for p in plan_after["phases"]] == ["hit", "hit"]


# ---------------------------------------------------------------------------
# 4. Round-1 Blind Code Review Hardening Regressions (All 8 Items)
# ---------------------------------------------------------------------------


@dataclass
class _AttrPinOptionConnector:
    """Connector with arbitrary options and constructor-embedded ``*_pin`` / ``input_pins`` fields."""

    custom_pin: ConnectorInputPin
    extra_pins: dict[str, ConnectorInputPin] = field(default_factory=dict)
    mint_us_ra_entities: bool = True
    emit_judgements: bool = False
    extract_calls: int = field(default=0, init=False)

    name: str = "attr-pin-option-conn"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
    identifier_systems: tuple[str, ...] = ("sam",)
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        self.extract_calls += 1
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(self.custom_pin, *self.extra_pins.values()),
        )


def test_r1_blocker1_and_warning6_connector_options_embedded_pins_and_receipts_invalidate_cache(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """BLOCKER 1 & WARNING 6: ANY connector option, constructor *_pin, pin metadata, or receipt field invalidates cache."""
    base = frozen_env["base"]
    ledger_tail = frozen_env["ledger_tail"]
    cache_dir = tmp_path / "cache_r1_b1"

    pin_a = _write_pin(tmp_path / "in/custom_a.json", b'{"v": 1}')
    pin_b = _write_pin(tmp_path / "in/custom_b.json", b'{"v": 2}')
    extra_1 = _write_pin(tmp_path / "in/extra_1.parquet", b"PAR1-extra-1")
    extra_2 = _write_pin(tmp_path / "in/extra_2.parquet", b"PAR1-extra-2")

    conn1 = _AttrPinOptionConnector(
        custom_pin=pin_a,
        extra_pins={"nested": extra_1},
        mint_us_ra_entities=True,
    )
    res1 = run_connectors(
        base,
        (conn1,),
        output_dir=tmp_path / "out1",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
        phase_cache_dir=cache_dir,
    )
    assert conn1.extract_calls == 1
    assert res1.phase_cache_events[0]["status"] == "miss"

    # Toggle arbitrary connector option (`mint_us_ra_entities=False`) -> MUST invalidate cache!
    conn_opt = _AttrPinOptionConnector(
        custom_pin=pin_a,
        extra_pins={"nested": extra_1},
        mint_us_ra_entities=False,
    )
    res_opt = run_connectors(
        base,
        (conn_opt,),
        output_dir=tmp_path / "out_opt",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
        phase_cache_dir=cache_dir,
    )
    assert conn_opt.extract_calls == 1
    assert res_opt.phase_cache_events[0]["phaseKey"] != res1.phase_cache_events[0]["phaseKey"]

    # Change constructor-embedded `custom_pin` or nested `extra_pins` -> MUST invalidate cache!
    conn_pin = _AttrPinOptionConnector(
        custom_pin=pin_b,
        extra_pins={"nested": extra_1},
        mint_us_ra_entities=True,
    )
    conn_extra = _AttrPinOptionConnector(
        custom_pin=pin_a,
        extra_pins={"nested": extra_2},
        mint_us_ra_entities=True,
    )
    key1, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(conn1,),
        global_pins={},
        per_connector_pins={},
        as_of=AS_OF,
    )
    key_pin, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(conn_pin,),
        global_pins={},
        per_connector_pins={},
        as_of=AS_OF,
    )
    key_extra, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(conn_extra,),
        global_pins={},
        per_connector_pins={},
        as_of=AS_OF,
    )
    assert len({key1, key_pin, key_extra}) == 3

    # Changing materialized pin metadata (observed_at / source_url / suffix) invalidates phase_key (WARNING 6).
    pin_diff_url = ConnectorInputPin(
        system=pin_a.system,
        provenance=pin_a.provenance,
        path=pin_a.path,
        sha256=pin_a.sha256,
        observed_at=pin_a.observed_at,
        scope=pin_a.scope,
        source_url="https://example.org/new-url.json",
    )
    conn_url = _AttrPinOptionConnector(
        custom_pin=pin_diff_url,
        extra_pins={"nested": extra_1},
        mint_us_ra_entities=True,
    )
    key_url, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(conn_url,),
        global_pins={},
        per_connector_pins={},
        as_of=AS_OF,
    )
    assert key_url != key1

    # Tampering with constructor-embedded pin on disk MUST fail closed even on cache hit!
    pin_a.path.write_bytes(b"TAMPERED-EMBEDDED-PIN")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        run_connectors(
            base,
            (conn1,),
            output_dir=tmp_path / "out_tampered_embedded_pin",
            ledger=ledger_tail,
            options=EngineOptions(as_of=AS_OF, two_phase=True, run_precision_gate=False),
            phase_cache_dir=cache_dir,
        )

    # WARNING 6: Changing ANY of the 7 BlindAuditReceipt semantic fields changes phase_key,
    # AND tampering with an attached receipt file on disk fails closed on cache hit!
    rec_file = tmp_path / "audit_receipt.json"
    rec_file.write_bytes(b'{"stratum": "organization:sam~sec@er-cascade-stage4@1.0.0"}')
    rec_sha = hashlib.sha256(rec_file.read_bytes()).hexdigest()
    art = _build_calibrated_artifact()
    rec1 = BlindAuditReceipt(
        stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
        method_version="er-cascade-stage4@1.0.0",
        expected_sha256=rec_sha,
        frame_N_h=500,
        sample_n=299,
        successes=299,
        reviewer_family="independent-panel-a",
        bound_method="clopper_pearson_one_sided_95",
        receipt_path=rec_file,
    )
    rec2 = dc_replace(rec1, frame_N_h=600)  # same stratum & expected_sha256, different frame_N_h!
    er1 = ErCascadeConnector(
        cards=[],
        calibration_artifact=art,
        calibration_source="blind-human-audit:panel-2026-12-24",
        blind_audit_receipt=rec1,
    )
    er2 = ErCascadeConnector(
        cards=[],
        calibration_artifact=art,
        calibration_source="blind-human-audit:panel-2026-12-24",
        blind_audit_receipt=rec2,
    )
    k_er1, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(er1,),
        global_pins={},
        per_connector_pins={},
        as_of=AS_OF,
    )
    k_er2, _, _ = compute_phase_key(
        phase_index=0,
        prior_key=base.manifest.lock_sha256,
        connectors=(er2,),
        global_pins={},
        per_connector_pins={},
        as_of=AS_OF,
    )
    assert k_er1 != k_er2

    # Run er1 into cache, then tamper with receipt file on disk -> cache hit MUST fail closed!
    cache_rec = tmp_path / "cache_receipt_hit"
    run_connectors(
        base,
        (er1,),
        output_dir=tmp_path / "out_rec_1",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
        phase_cache_dir=cache_rec,
    )
    rec_file.write_bytes(b"TAMPERED-RECEIPT")
    with pytest.raises(ConnectorEngineError, match="SHA-256 mismatch on cache hit"):
        run_connectors(
            base,
            (er1,),
            output_dir=tmp_path / "out_rec_2",
            ledger=ledger_tail,
            options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
            phase_cache_dir=cache_rec,
        )


def test_r1_blocker2_ledger_head_in_phase_key_prevents_unissued_anchor_bypass(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """BLOCKER 2: Switching to a different ledger (without a Tier-1 anchor) MUST miss cache and raise UnissuedAnchorError."""
    base = frozen_env["base"]
    orig_ledger = frozen_env["ledger_tail"]
    cache_dir = tmp_path / "cache_ledger_head"

    # Prepare two ledgers: ledger_with_anchor has our Tier-1 UEI issued; ledger_without does NOT.
    ledger_without = copy_ledger(tmp_path / "ledger_without", path=orig_ledger)
    ledger_with = copy_ledger(tmp_path / "ledger_with", path=orig_ledger)
    new_uei = "Q1W2E3R4T5Y6"
    issue(
        [("organization", "sam", new_uei)],
        path=ledger_with,
    )
    assert resolve_ledger_head_sha256(ledger_with) != resolve_ledger_head_sha256(ledger_without)

    pin_t1 = _write_pin(tmp_path / "in/t1.json", b'{"t1": true}')

    @dataclass
    class _Tier1Minter:
        name: str = "tier1-minter"
        version: str = "1.0.0"
        export_tier: ExportTier = "public_clean"
        mint_tier: MintTier = "tier1_minted"
        statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
        raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
        lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
        identifier_systems: tuple[str, ...] = ("sam",)
        relationship_types: tuple[str, ...] = ()
        asserters: tuple[str, ...] = ()

        def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
            p = ctx.input_pins["t1_pin"]
            obs = pa.Table.from_pylist(
                [
                    {
                        "obs_key": f"obs-{new_uei}",
                        "entity_kind": "organization",
                        "anchor_system": "sam",
                        "anchor_identifier": new_uei,
                        "canonical_name": "Ledger Head Isolation Test Corp",
                        "normalized_name": normalize_name("Ledger Head Isolation Test Corp"),
                        "role_or_kind": "sam_registrant",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": "VA",
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier1_minted",
                        "source_sha256": p.sha256,
                        "evidence_locator": f"spicy-regs:t1_test@sha256:{p.sha256}#1",
                    }
                ],
                schema=ENTITY_OBS_SCHEMA,
            )
            return ConnectorOutput(
                entity_obs=obs,
                id_claim=ID_CLAIM_SCHEMA.empty_table(),
                rel_claim=REL_CLAIM_SCHEMA.empty_table(),
                label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
                judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
                source_pins=(p,),
            )

    conn = _Tier1Minter()
    # 1. Run with issued ledger -> succeeds and caches under ledger_with's head_sha256!
    res_with = run_connectors(
        base,
        (conn,),
        output_dir=tmp_path / "out_with_ledger",
        ledger=ledger_with,
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
        connector_input_pins={conn.name: {"t1_pin": pin_t1}},
        phase_cache_dir=cache_dir,
    )
    assert res_with.phase_cache_events[0]["status"] == "miss"

    # 2. Re-run with ledger_without against the SAME cache_dir -> MUST NOT hit cache; MUST raise UnissuedAnchorError!
    with pytest.raises(UnissuedAnchorError):
        run_connectors(
            base,
            (conn,),
            output_dir=tmp_path / "out_without_ledger",
            ledger=ledger_without,
            options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
            connector_input_pins={conn.name: {"t1_pin": pin_t1}},
            phase_cache_dir=cache_dir,
        )


def test_r1_blocker3_dual_artifact_pin_mismatch_non_fixture_ban_and_strict_bool(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """BLOCKER 3: Dual artifact+pin mismatch, non-fixture default provenance ban, and non-bool attribute refusal."""
    art = _build_calibrated_artifact()

    # 1. Passing BOTH an in-memory calibration_artifact AND a dummy calibration_artifact_pin MUST fail closed!
    dummy_pin = _write_pin(tmp_path / "in/dummy_cal_file.json", b'{"not": "a_calibration"}')
    with pytest.raises(ValueError, match="Unsupported ErCascade calibration artifact schema|calibration"):
        ErCascadeConnector(
            cards=[],
            calibration_artifact=art,
            calibration_artifact_pin=dummy_pin,
            calibration_source="blind-human-audit:panel-2026-12-24",
        )

    # 2. Passing BOTH an in-memory artifact AND a mismatched valid pinned artifact MUST fail closed!
    other_art = _build_calibrated_artifact()
    cal_file = tmp_path / "in/valid_cal_ga.json"
    cal_payload = serialize_calibration_artifact(
        other_art,
        calibration_source="blind-human-audit:panel-2026-12-24",
        synthetic=False,
    )
    cal_file.write_text(json.dumps(cal_payload, indent=2), encoding="utf-8")
    valid_pin = _write_pin(cal_file, cal_file.read_bytes())
    # Tamper in-memory artifact's sha256 vs quantized pinned artifact sha256 (if different or forced diff)
    tampered_in_mem = dc_replace(art, artifact_sha256="b" * 64)
    with pytest.raises(ValueError, match="does not match verified calibration_artifact_pin"):
        ErCascadeConnector(
            cards=[],
            calibration_artifact=tampered_in_mem,
            calibration_artifact_pin=valid_pin,
            calibration_source="blind-human-audit:panel-2026-12-24",
        )

    # 3. Under require_calibration_provenance=True, in-memory calibration_artifact without calibration_source is refused!
    with pytest.raises(ValueError, match="in-memory calibration_artifact requires explicit non-synthetic"):
        validate_calibration_provenance(
            calibration_artifact=art,
            calibration_source=None,
            calibration_artifact_pin=valid_pin,
            allow_synthetic_calibration=False,
            require_calibration_provenance=True,
        )

    # 4. Non-fixture production snapshot (fixtureOnly=False) MUST fail closed by default when calibration_source is absent!
    non_fixture_manifest = tmp_path / "prod-seed-manifest.json"
    base_manifest_doc = json.loads(frozen_env["base"].seed_manifest.read_bytes())
    base_manifest_doc["fixtureOnly"] = False
    non_fixture_manifest.write_text(json.dumps(base_manifest_doc), encoding="utf-8")
    prod_base = dc_replace(frozen_env["base"], seed_manifest=non_fixture_manifest)

    bare_er_conn = ErCascadeConnector(cards=[], calibration_artifact=art)
    with pytest.raises(ConnectorRegistrationError, match="explicit non-synthetic calibration_source"):
        run_connectors(
            prod_base,
            (bare_er_conn,),
            output_dir=tmp_path / "out_prod_refused",
            ledger=frozen_env["ledger_tail"],
            options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
        )

    # 5. Non-bool allow_synthetic_calibration / require_calibration_provenance attribute is rejected (no truthy bool() coercion!).
    evil_conn = ErCascadeConnector(cards=[], calibration_artifact=art)
    object.__setattr__(evil_conn, "allow_synthetic_calibration", "yes")
    with pytest.raises(ConnectorRegistrationError, match="allow_synthetic_calibration must be a bool"):
        run_connectors(
            frozen_env["base"],
            (evil_conn,),
            output_dir=tmp_path / "out_evil_bool",
            ledger=frozen_env["ledger_tail"],
            options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
        )


def test_r1_blocker4_shared_planner_parity_with_phase2_reconciliation_and_shared_gleif_pins(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """BLOCKER 4: plan_release() and execute_release_connectors() compute IDENTICAL phase keys with
    run_phase2_reconciliation=True and shared gleif_rr -> sec-capital-markets pin propagation."""
    pin_gleif = _write_pin(tmp_path / "inputs/gleif_lei2.parquet", b"PAR1-gleif-lei2")
    pin_sec = _write_pin(tmp_path / "inputs/sec_adv.parquet", b"PAR1-sec-adv")

    @dataclass
    class _GleifStub:
        name: str = "gleif_rr"
        version: str = "1.0.0"
        export_tier: ExportTier = "public_clean"
        mint_tier: MintTier = "tier2_ref"
        statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
        raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
        lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
        identifier_systems: tuple[str, ...] = ("lei",)
        relationship_types: tuple[str, ...] = ()
        asserters: tuple[str, ...] = ()

        def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
            return ConnectorOutput(
                entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
                id_claim=ID_CLAIM_SCHEMA.empty_table(),
                rel_claim=REL_CLAIM_SCHEMA.empty_table(),
                label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
                judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
                source_pins=(ctx.input_pins["gleif_lei2"],),
            )

    @dataclass
    class _SecCapStub:
        name: str = "sec-capital-markets"
        version: str = "1.0.0"
        export_tier: ExportTier = "public_clean"
        mint_tier: MintTier = "tier2_ref"
        statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
        raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
        lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
        identifier_systems: tuple[str, ...] = ("sec",)
        relationship_types: tuple[str, ...] = ()
        asserters: tuple[str, ...] = ()

        def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
            # Verify gleif_lei2 was propagated into sec-capital-markets!
            assert "gleif_lei2" in ctx.input_pins
            return ConnectorOutput(
                entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
                id_claim=ID_CLAIM_SCHEMA.empty_table(),
                rel_claim=REL_CLAIM_SCHEMA.empty_table(),
                label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
                judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
                source_pins=(ctx.input_pins["sec_adv_firms"], ctx.input_pins["gleif_lei2"]),
            )

    snap_rel = os.path.relpath(frozen_env["snap_dir"], tmp_path)
    ledger_rel = os.path.relpath(frozen_env["ledger_tail"], tmp_path)
    cfg_doc = {
        "schema_version": RELEASE_CONFIG_SCHEMA_VERSION,
        "release_id": "seed-v73-p4-parity",
        "as_of": AS_OF.isoformat(),
        "base_snapshot_dir": snap_rel,
        "phase_cache_dir": "phase_cache",
        "output_dir": "engine_out",
        "ledger_path": ledger_rel,
        "two_phase": True,
        "run_precision_gate": False,
        "run_phase2_reconciliation": True,
        "allow_synthetic_calibration": False,
        "connectors": ["gleif_rr", "sec-capital-markets"],
        "pinned_inputs": {
            "gleif_rr": {
                "gleif_lei2": {
                    "system": "gleif_lei_entities",
                    "path": "inputs/gleif_lei2.parquet",
                    "sha256": pin_gleif.sha256,
                    "provenance": "retained",
                    "observed_at": "2026-12-24T00:00:00Z",
                    "scope": "seed-v73-p4-parity",
                }
            },
            "sec-capital-markets": {
                "sec_adv_firms": {
                    "system": "sec_adv_firms",
                    "path": "inputs/sec_adv.parquet",
                    "sha256": pin_sec.sha256,
                    "provenance": "retained",
                    "observed_at": "2026-12-24T00:00:00Z",
                    "scope": "seed-v73-p4-parity",
                }
            },
        },
    }
    cfg_path = tmp_path / "parity.json"
    cfg_path.write_text(json.dumps(cfg_doc, indent=2), encoding="utf-8")

    reg = {"gleif_rr": _GleifStub, "sec-capital-markets": _SecCapStub}
    cfg = load_release_config(cfg_path)
    ctx = validate_release_config(cfg, base_dir=tmp_path, connector_registry=reg)

    plan_before = plan_release(ctx)
    # 3 phases: (0,0) gleif_rr, (1,0) sec-capital-markets (with propagated gleif_lei2 pin!), (2,0) auto-added cross-connector-reconcile!
    assert plan_before["phaseCount"] == 3
    assert plan_before["phases"][1]["inputPinCount"] == 2  # sec_adv_firms + propagated gleif_lei2!
    assert plan_before["phases"][2]["connectors"][0]["name"] == "cross-connector-reconcile"
    assert [p["cacheState"] for p in plan_before["phases"]] == ["miss", "miss", "miss"]

    exec_res = execute_release_connectors(ctx)
    assert [e["phaseKey"] for e in exec_res["phaseCacheEvents"]] == [
        p["phaseKey"] for p in plan_before["phases"]
    ]

    plan_after = plan_release(ctx)
    assert plan_after["cachedPhaseHits"] == 3
    assert plan_after["phasesToBuild"] == 0
    assert [p["cacheState"] for p in plan_after["phases"]] == ["hit", "hit", "hit"]
    assert plan_connector_phases is not None


def test_r1_warning5_warning7_and_nit8_strict_types_nested_host_paths_ancestor_symlinks_and_corrupt_file(
    frozen_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """WARNING 5, WARNING 7 & NIT 8: JSON null/bool rejection, nested host paths, reserved er-cascade options,
    ancestor symlinks, and corrupt regular-file cleanup."""
    base_doc = {
        "schema_version": RELEASE_CONFIG_SCHEMA_VERSION,
        "release_id": "seed-v73-types",
        "as_of": AS_OF.isoformat(),
        "base_snapshot_dir": "snap",
        "output_dir": "out",
        "connectors": ["cisa_gov"],
        "pinned_inputs": {
            "cisa_gov": {
                "domains": {
                    "system": "cisa_dotgov_domains",
                    "path": "in/domains.parquet",
                    "sha256": VALID_HEX64,
                }
            }
        },
    }

    # WARNING 5a: null coerced to "None" or bool coerced to float/int MUST be rejected!
    null_path_doc = json.loads(json.dumps(base_doc))
    null_path_doc["output_dir"] = None
    with pytest.raises(ReleaseConfigError, match="output_dir must be a string"):
        parse_release_config(null_path_doc)

    null_pin_sys_doc = json.loads(json.dumps(base_doc))
    null_pin_sys_doc["pinned_inputs"]["cisa_gov"]["domains"]["system"] = None
    with pytest.raises(ReleaseConfigError, match="must be a string"):
        parse_release_config(null_pin_sys_doc)

    bool_ece_doc = json.loads(json.dumps(base_doc))
    bool_ece_doc["connectors"] = ["er-cascade"]
    bool_ece_doc["er_cascade"] = {
        "calibration_artifact_path": "cal.json",
        "calibration_artifact_sha256": VALID_HEX64,
        "calibration_source": "blind-human-audit:panel-2026-12-24",
        "max_ece": False,
    }
    with pytest.raises(ReleaseConfigError, match="must be a number \\(not bool\\)"):
        parse_release_config(bool_ece_doc)

    bool_cards_doc = json.loads(json.dumps(bool_ece_doc))
    bool_cards_doc["er_cascade"]["max_ece"] = 0.03
    bool_cards_doc["er_cascade"]["auto_load_max_cards"] = True
    with pytest.raises(ReleaseConfigError, match="must be an integer \\(not bool\\)"):
        parse_release_config(bool_cards_doc)

    # WARNING 5b: Nested list/dict host path in connector options MUST be rejected!
    nested_host_doc = json.loads(json.dumps(base_doc))
    nested_host_doc["connectors"] = [
        {
            "name": "cisa_gov",
            "options": {"nested": [{"bad": "/" + "Users/dev/secret"}]},
        }
    ]
    with pytest.raises(ReleaseConfigError, match="hardcoded host path"):
        parse_release_config(nested_host_doc)

    # WARNING 5c: Reserved er-cascade calibration/config keys in entry.options MUST be refused!
    reserved_er_doc = json.loads(json.dumps(base_doc))
    reserved_er_doc["connectors"] = [
        {
            "name": "er-cascade",
            "options": {"auto_load_max_cards": 100},
        }
    ]
    reserved_er_doc["er_cascade"] = {
        "calibration_artifact_path": "cal.json",
        "calibration_artifact_sha256": VALID_HEX64,
        "calibration_source": "blind-human-audit:panel-2026-12-24",
    }
    with pytest.raises(ReleaseConfigError, match="reserved calibration/config"):
        parse_release_config(reserved_er_doc)

    # WARNING 7: Ancestor symlink on phase_cache_dir and calibration artifact MUST be refused!
    real_parent = tmp_path / "real_parent"
    real_parent.mkdir()
    sym_parent = tmp_path / "sym_parent"
    os.symlink(real_parent, sym_parent)

    pin0 = _write_pin(tmp_path / "in/p0.json", b'{"anc": 1}')
    c0 = _CountingPhase0Connector()
    with pytest.raises(PhaseCacheCorruptionError, match="symbolic link ancestor refused"):
        run_connectors(
            frozen_env["base"],
            (c0,),
            output_dir=tmp_path / "out_sym_anc_cache",
            ledger=frozen_env["ledger_tail"],
            options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
            connector_input_pins={c0.name: {"spine_pin": pin0}},
            phase_cache_dir=sym_parent / "nested_cache",
        )

    art = _build_calibrated_artifact()
    real_cal = real_parent / "ga_cal.json"
    real_cal.write_text(
        json.dumps(
            serialize_calibration_artifact(
                art,
                calibration_source="blind-human-audit:panel-2026-12-24",
                synthetic=False,
            )
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="symlink ancestor component"):
        load_verified_calibration_artifact(sym_parent / "ga_cal.json")

    # NIT 8: Corrupt regular file at phase_dir path is cleanly removed (zero orphaned .corrupt.* files!).
    cache_nit = tmp_path / "cache_nit8"
    cache_nit.mkdir()
    plans = plan_connector_phases(
        base_lock_sha256=frozen_env["base"].manifest.lock_sha256,
        connectors=(c0,),
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
        ledger=frozen_env["ledger_tail"],
        connector_input_pins={c0.name: {"spine_pin": pin0}},
    )
    bogus_file = cache_nit / plans[0].phase_key
    bogus_file.write_bytes(b"corrupt-regular-file-not-a-dir")
    res_nit = run_connectors(
        frozen_env["base"],
        (c0,),
        output_dir=tmp_path / "out_nit8",
        ledger=frozen_env["ledger_tail"],
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
        connector_input_pins={c0.name: {"spine_pin": pin0}},
        phase_cache_dir=cache_nit,
    )
    assert res_nit.phase_cache_events[0]["status"] == "rebuilt_after_corruption"
    assert not list(cache_nit.glob(".corrupt.*"))


def test_phase_cache_ring2_external_sidecars_and_release_runner_expansion(
    tmp_path: Path,
    frozen_env: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Zero-copy verified external sidecar protocol for StateChartersConnector(linked_only_ring1=True) + release_runner."""
    import shutil

    from spicyentities.connectors.state_charters import (
        RING2_STATE_CHARTERS_MANIFEST_FILENAME,
        RING2_STATE_CHARTERS_REF_FILENAME,
        StateChartersConnector,
    )
    from tests.test_connector_state_charters import _patch_stream_4a_registries

    _patch_stream_4a_registries(monkeypatch)

    in_dir = tmp_path / "inputs"
    in_dir.mkdir(parents=True, exist_ok=True)
    charters_path = in_dir / "charters.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "state_charter_id": "US-CT|0008801",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008801",
                    "legal_name": "Hartford Edge Parent LLC",
                    "status_norm": "active",
                    "formation_date": date(2019, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                {
                    "state_charter_id": "US-CT|0008802",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0008802",
                    "legal_name": "Hartford Edge Child LLC",
                    "status_norm": "active",
                    "formation_date": date(2020, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
                {
                    "state_charter_id": "US-CT|0009991",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0009991",
                    "legal_name": "Isolated Ring Two Cafe LLC",
                    "status_norm": "active",
                    "formation_date": date(2021, 1, 1),
                    "dissolution_date": None,
                    "release_date": AS_OF,
                    "source_locator_json": "{}",
                },
            ]
        ),
        charters_path,
    )
    managers_path = in_dir / "managers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "charter_id": "US-CT|0008802",
                    "manager_name_raw": "Hartford Edge Parent LLC",
                    "manager_role_raw": "Managing Member",
                    "manager_charter_id_optional": "US-CT|0008801",
                    "source_locator_json": "{}",
                }
            ]
        ),
        managers_path,
    )
    charters_sha = hashlib.sha256(charters_path.read_bytes()).hexdigest()
    managers_sha = hashlib.sha256(managers_path.read_bytes()).hexdigest()
    pins = {
        "state_business_charters": ConnectorInputPin(
            system="state_charter",
            provenance="catalog",
            path=charters_path,
            sha256=charters_sha,
            observed_at="2026-12-24T00:00:00Z",
            scope="test:charters",
        ),
        "state_corporate_managers": ConnectorInputPin(
            system="state_charter",
            provenance="catalog",
            path=managers_path,
            sha256=managers_sha,
            observed_at="2026-12-24T00:00:00Z",
            scope="test:managers",
        ),
    }

    extract_calls = 0
    orig_extract = StateChartersConnector.extract

    def _counting_extract(self: StateChartersConnector, ctx: ConnectorContext) -> ConnectorOutput:
        nonlocal extract_calls
        extract_calls += 1
        return orig_extract(self, ctx)

    monkeypatch.setattr(StateChartersConnector, "extract", _counting_extract)

    cache_dir = tmp_path / "phase_cache"
    ring2_a = tmp_path / "run_a" / "ring2"
    ring2_b = tmp_path / "run_b" / "ring2"  # Same basename 'ring2', distinct parent!

    conn_a = StateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_a)
    conn_b = StateChartersConnector(linked_only_ring1=True, ring2_export_dir=ring2_b)
    conn_none = StateChartersConnector(linked_only_ring1=True, ring2_export_dir=None)
    conn_off = StateChartersConnector(linked_only_ring1=False)

    # Ring-1 phase_key MUST exclude ring2_export_dir while differing on linked_only_ring1!
    opts = EngineOptions(as_of=AS_OF, allow_tier2_mint=True, run_precision_gate=False)
    pk_a = plan_connector_phases(
        base_lock_sha256=frozen_env["base"].manifest.lock_sha256,
        connectors=(conn_a,),
        options=opts,
        ledger=frozen_env["ledger_tail"],
        input_pins=pins,
    )[0].phase_key
    pk_b = plan_connector_phases(
        base_lock_sha256=frozen_env["base"].manifest.lock_sha256,
        connectors=(conn_b,),
        options=opts,
        ledger=frozen_env["ledger_tail"],
        input_pins=pins,
    )[0].phase_key
    pk_none = plan_connector_phases(
        base_lock_sha256=frozen_env["base"].manifest.lock_sha256,
        connectors=(conn_none,),
        options=opts,
        ledger=frozen_env["ledger_tail"],
        input_pins=pins,
    )[0].phase_key
    pk_off = plan_connector_phases(
        base_lock_sha256=frozen_env["base"].manifest.lock_sha256,
        connectors=(conn_off,),
        options=opts,
        ledger=frozen_env["ledger_tail"],
        input_pins=pins,
    )[0].phase_key
    assert pk_a == pk_b == pk_none
    assert pk_a != pk_off

    # (a) Cold run -> miss, writes run_a/ring2, seals external_sidecars with ZERO host paths!
    res1 = run_connectors(
        frozen_env["base"],
        (conn_a,),
        output_dir=tmp_path / "out_a1",
        ledger=frozen_env["ledger_tail"],
        options=opts,
        input_pins=pins,
        phase_cache_dir=cache_dir,
    )
    assert res1.phase_cache_events[0]["status"] == "miss"
    assert extract_calls == 1
    assert (ring2_a / RING2_STATE_CHARTERS_REF_FILENAME).is_file()
    assert (ring2_a / RING2_STATE_CHARTERS_MANIFEST_FILENAME).is_file()

    manifest_raw = (
        Path(res1.phase_cache_events[0]["cacheDir"]) / PHASE_CACHE_MANIFEST_FILENAME
    ).read_text(encoding="utf-8")
    assert str(ring2_a) not in manifest_raw
    assert str(tmp_path) not in manifest_raw
    manifest_doc = json.loads(manifest_raw)
    assert "external_sidecars" in manifest_doc
    sc_entries = manifest_doc["external_sidecars"]["state_charters"]
    assert {e["filename"] for e in sc_entries} == {
        RING2_STATE_CHARTERS_REF_FILENAME,
        RING2_STATE_CHARTERS_MANIFEST_FILENAME,
    }
    assert all(set(e.keys()) == {"filename", "sha256", "size_bytes"} for e in sc_entries)

    # (b) Intact run_a/ring2 retry -> ZERO-COPY cache HIT (extract NOT called!)
    res2 = run_connectors(
        frozen_env["base"],
        (conn_a,),
        output_dir=tmp_path / "out_a2",
        ledger=frozen_env["ledger_tail"],
        options=opts,
        input_pins=pins,
        phase_cache_dir=cache_dir,
    )
    assert res2.phase_cache_events[0]["status"] == "hit"
    assert extract_calls == 1
    assert _dir_table_digests(res2.tables_dir) == _dir_table_digests(res1.tables_dir)

    # (c) Wiped run_a/ring2 -> forces cache MISS and cleanly recreates verified Ring-2 files!
    shutil.rmtree(ring2_a)
    res3 = run_connectors(
        frozen_env["base"],
        (conn_a,),
        output_dir=tmp_path / "out_a3",
        ledger=frozen_env["ledger_tail"],
        options=opts,
        input_pins=pins,
        phase_cache_dir=cache_dir,
    )
    assert res3.phase_cache_events[0]["status"] == "miss"
    assert extract_calls == 2
    assert (ring2_a / RING2_STATE_CHARTERS_REF_FILENAME).is_file()
    assert [
        r["state_charter_id"]
        for r in pq.read_table(ring2_a / RING2_STATE_CHARTERS_REF_FILENAME).to_pylist()
    ] == ["US-CT|0009991"]

    # (d) Tampered run_a/ring2 parquet -> forces cache MISS and cleanly repairs verified Ring-2 file!
    (ring2_a / RING2_STATE_CHARTERS_REF_FILENAME).write_bytes(b"tampered-bytes")
    res4 = run_connectors(
        frozen_env["base"],
        (conn_a,),
        output_dir=tmp_path / "out_a4",
        ledger=frozen_env["ledger_tail"],
        options=opts,
        input_pins=pins,
        phase_cache_dir=cache_dir,
    )
    assert res4.phase_cache_events[0]["status"] == "miss"
    assert extract_calls == 3
    assert [
        r["state_charter_id"]
        for r in pq.read_table(ring2_a / RING2_STATE_CHARTERS_REF_FILENAME).to_pylist()
    ] == ["US-CT|0009991"]

    # (e) Distinct parent with same basename (run_b/ring2) -> forces cache MISS & cleanly populates run_b/ring2!
    res_b1 = run_connectors(
        frozen_env["base"],
        (conn_b,),
        output_dir=tmp_path / "out_b1",
        ledger=frozen_env["ledger_tail"],
        options=opts,
        input_pins=pins,
        phase_cache_dir=cache_dir,
    )
    assert res_b1.phase_cache_events[0]["phaseKey"] == pk_a
    assert res_b1.phase_cache_events[0]["status"] == "miss"
    assert extract_calls == 4
    assert (ring2_b / RING2_STATE_CHARTERS_REF_FILENAME).is_file()
    assert (ring2_b / RING2_STATE_CHARTERS_MANIFEST_FILENAME).is_file()

    # Subsequent retry on intact run_b/ring2 -> cache HIT!
    res_b2 = run_connectors(
        frozen_env["base"],
        (conn_b,),
        output_dir=tmp_path / "out_b2",
        ledger=frozen_env["ledger_tail"],
        options=opts,
        input_pins=pins,
        phase_cache_dir=cache_dir,
    )
    assert res_b2.phase_cache_events[0]["status"] == "hit"
    assert extract_calls == 4

    # (f) Symlinked external sidecar on cache hit fails closed with PhaseCacheCorruptionError!
    decoy_pq = tmp_path / "decoy_sidecar.parquet"
    decoy_pq.write_bytes((ring2_b / RING2_STATE_CHARTERS_REF_FILENAME).read_bytes())
    (ring2_b / RING2_STATE_CHARTERS_REF_FILENAME).unlink()
    os.symlink(decoy_pq, ring2_b / RING2_STATE_CHARTERS_REF_FILENAME)
    with pytest.raises(PhaseCacheCorruptionError, match="symbolic link refused"):
        run_connectors(
            frozen_env["base"],
            (conn_b,),
            output_dir=tmp_path / "out_b_sym",
            ledger=frozen_env["ledger_tail"],
            options=opts,
            input_pins=pins,
            phase_cache_dir=cache_dir,
        )

    # (g) release_runner.py expands ${RING2_ROOT}/ring2 template & respects sidecar hit/miss in plan_release()!
    runner_root = tmp_path / "runner_ws"
    runner_root.mkdir()
    rel_cfg_doc = {
        "release_id": "test-ring2-release",
        "as_of": AS_OF.isoformat(),
        "base_snapshot_dir": "${SNAP_DIR}",
        "output_dir": "out_rel",
        "phase_cache_dir": "${CACHE_DIR}",
        "ledger_path": "${LEDGER_PATH}",
        "two_phase": True,
        "allow_tier2_mint": True,
        "run_precision_gate": False,
        "connectors": [
            {
                "name": "state_charters",
                "options": {
                    "linked_only_ring1": True,
                    "ring2_export_dir": "${RING2_PARENT}/ring2",
                },
            }
        ],
        "pinned_inputs": {
            "state_charters": {
                "state_business_charters": {
                    "system": "state_charter",
                    "provenance": "catalog",
                    "path": "${IN_DIR}/charters.parquet",
                    "sha256": charters_sha,
                    "observed_at": "2026-12-24T00:00:00Z",
                    "scope": "test:charters",
                },
                "state_corporate_managers": {
                    "system": "state_charter",
                    "provenance": "catalog",
                    "path": "${IN_DIR}/managers.parquet",
                    "sha256": managers_sha,
                    "observed_at": "2026-12-24T00:00:00Z",
                    "scope": "test:managers",
                },
            }
        },
    }
    env_map = {
        "SNAP_DIR": str(frozen_env["snap_dir"]),
        "CACHE_DIR": str(cache_dir),
        "LEDGER_PATH": str(frozen_env["ledger_tail"]),
        "IN_DIR": str(in_dir),
        "RING2_PARENT": str(tmp_path / "run_a"),
    }
    parsed_cfg = parse_release_config(rel_cfg_doc)
    validated_ctx = validate_release_config(
        parsed_cfg,
        base_dir=runner_root,
        env=env_map,
        verify_pins=True,
        verify_base_snapshot=True,
    )
    sc_inst = validated_ctx.connectors[0]
    assert isinstance(sc_inst, StateChartersConnector)
    assert sc_inst.linked_only_ring1 is True
    assert sc_inst.ring2_export_dir == ring2_a

    # plan_release reports 'hit' while run_a/ring2 is intact, and 'miss' once wiped!
    plan_hit = plan_release(validated_ctx)
    assert plan_hit["phases"][0]["cacheState"] == "hit"
    shutil.rmtree(ring2_a)
    plan_miss = plan_release(validated_ctx)
    assert plan_miss["phases"][0]["cacheState"] == "miss"

    # Contradictory release config (linked_only_ring1=False + ring2_export_dir) fails closed!
    bad_cfg_doc = json.loads(json.dumps(rel_cfg_doc))
    bad_cfg_doc["connectors"][0]["options"]["linked_only_ring1"] = False
    with pytest.raises(ReleaseConfigError, match="ring2_export_dir requires linked_only_ring1=True"):
        validate_release_config(
            parse_release_config(bad_cfg_doc),
            base_dir=runner_root,
            env=env_map,
            verify_pins=True,
            verify_base_snapshot=True,
        )
