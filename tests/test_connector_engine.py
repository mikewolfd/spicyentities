"""Tests for declarative ConnectorSpec protocol and streaming DuckDB/Arrow connector_engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import spicy_docs_persons
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities.base_snapshot import (
    VerifiedBaseSnapshot,
    freeze_base_snapshot,
    load_base_snapshot,
)
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    ConnectorEngineError,
    ConnectorRegistrationError,
    EngineOptions,
    StatutoryWallViolationError,
    UnissuedAnchorError,
    compute_phase_key,
    run_connectors,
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
    empty_connector_output,
)
from spicyentities.connectors.state_charters import StateChartersConnector
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.guards import (
    judgement_id,
    relationship_id,
    relationship_key,
)
from spicyentities.ledger import (
    copy_ledger,
    head_path_for,
    issue,
    load_ledger,
    load_ledger_index,
    mint_reference_id,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

AS_OF = date(2026, 11, 22)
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


def _file_sha256(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def _valid_attestation(**overrides: Any) -> StatutoryWallAttestation:
    base: dict[str, Any] = {
        "excludes_52_usc_30111_a_4": True,
        "excludes_5_usc_13107": True,
        "excludes_daniel_anderl_pii": True,
        "ein_never_merge_key": True,
        "private_individuals_internal": True,
        "notes": "Verified clean public institutional source.",
    }
    base.update(overrides)
    return StatutoryWallAttestation(**base)


def _valid_visual_ref(**overrides: Any) -> RawVisualReviewRef:
    base: dict[str, Any] = {
        "ticket_id": "ss-test-1b",
        "review_doc_path": "evaluation/visual-reviews/dummy-civic-review.md",
        "original_path": "raw/dummy-civic/sample.json",
        "original_sha256": VALID_HEX64,
        "locator_or_page": "record#1",
        "viewed_image_path": "evaluation/visual-reviews/dummy-civic-sample.png",
        "sample_limits": "Bounded 5-row synthetic sample; fixture-only verification.",
        "disposition": "valid",
    }
    base.update(overrides)
    return RawVisualReviewRef(**base)


def _make_pin(tmp_dir: Path, filename: str, content: bytes, *, system: str = "sam") -> ConnectorInputPin:
    p = tmp_dir / filename
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(content)
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=p,
        sha256=sha256(content).hexdigest(),
        observed_at="2026-11-22T00:00:00Z",
        scope=f"Synthetic retained test input for {system}.",
        source_url=None,
    )


@pytest.fixture(scope="module")
def frozen_fixture_env(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Build and freeze a real DDK-locked compact fixture catalog once for the module."""
    root = tmp_path_factory.mktemp("connector_engine_fixture")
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
    snap_dir = root / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Extract real existing publishable org anchors from base for test targets.
    con = duckdb.connect(":memory:")
    try:
        con.register("orgs", con.read_parquet(str(base.tables["linked/organizations"])))
        con.register("ids", con.read_parquet(str(base.tables["linked/entity-identifiers"])))
        con.register("people", con.read_parquet(str(base.tables["linked/people"])))
        pub_orgs = con.execute(
            """
            SELECT o.org_id, o.canonical_name, i.source_system, i.source_identifier
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'publishable'
            ORDER BY o.org_id
            """
        ).fetchall()
        internal_orgs = con.execute(
            """
            SELECT o.org_id, o.canonical_name, i.source_system, i.source_identifier
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'internal_evidence_only'
            ORDER BY o.org_id
            """
        ).fetchall()
        sam_pub_orgs = [r for r in pub_orgs if r[2] == "sam"]
        fec_cmtes = con.execute(
            """
            SELECT o.org_id, o.audience, i.source_identifier
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.source_system = 'fec_committee'
            ORDER BY o.org_id
            """
        ).fetchall()
        pub_people = con.execute(
            """
            SELECT p.person_id, p.canonical_name, i.source_system, i.source_identifier
            FROM people AS p
            JOIN ids AS i ON i.person_id = p.person_id AND i.is_primary = TRUE
            WHERE p.status = 'active' AND p.audience = 'publishable'
            ORDER BY p.person_id
            """
        ).fetchall()
    finally:
        con.close()

    return {
        "root": root,
        "base": base,
        "ledger_tail": ledger_tail,
        "pub_orgs": pub_orgs,
        "internal_orgs": internal_orgs,
        "sam_pub_orgs": sam_pub_orgs,
        "fec_cmtes": fec_cmtes,
        "pub_people": pub_people,
    }


@dataclass
class DummyCivicConnector:
    """Self-contained declarative ConnectorSpec (~140 LOC) exercising all 5 Arrow schemas."""

    pin: ConnectorInputPin
    target_org_anchor: tuple[str, str]
    sam_parent_uei: str
    fec_committee_id: str
    tier1_new_uei: str = "Z9X8C7V6B5N4"
    tier2_new_uei: str = "T2R3E4W5Q6A7"
    name: str = "dummy-civic-connector"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
    identifier_systems: tuple[str, ...] = ("sam", "lei", "ror", "fec_committee")
    relationship_types: tuple[str, ...] = (
        "ultimate_parent",
        "connected_organization",
        "insider_other_role_of",
    )
    asserters: tuple[str, ...] = (
        "usaspending:recipient-profile",
        "fec:committee-master",
        "sec:forms345",
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        sha = self.pin.sha256
        anc_sys, anc_id = self.target_org_anchor
        mention_text = "CIVIC RESEARCH ALLIANCE"
        mention_id = mention_identifier("fec-connected-org", normalize_name(mention_text))

        entity_obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": "obs-tier1-sam-org",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": self.tier1_new_uei,
                    "canonical_name": "Civic Research Alliance Inc.",
                    "normalized_name": normalize_name("Civic Research Alliance Inc."),
                    "role_or_kind": "sam_registrant",
                    "parent_anchor_system": "sam",
                    "parent_anchor_identifier": self.sam_parent_uei,
                    "state": "VA",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier1_minted",
                    "source_sha256": sha,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{sha}#t1",
                },
                {
                    "obs_key": "obs-tier2-sam-ref",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": self.tier2_new_uei,
                    "canonical_name": "Uncorroborated Roster Entity LLC",
                    "normalized_name": normalize_name("Uncorroborated Roster Entity LLC"),
                    "role_or_kind": "sam_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "DE",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": sha,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{sha}#t2",
                },
            ],
            schema=ENTITY_OBS_SCHEMA,
        )

        # Two corroborating claims (E3 + E1) targeting the SAME base organization -> allowed!
        id_claim = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": anc_sys,
                    "anchor_identifier": anc_id,
                    "source_system": "lei",
                    "source_identifier": "5493001KJTIIGC8Y1R12",
                    "is_primary": False,
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": "dummy-civic-lei@v1",
                    "source_sha256": sha,
                    "evidence_locator": f"spicy-regs:dummy_lei@sha256:{sha}#corrob-e3",
                },
                {
                    "entity_kind": "organization",
                    "anchor_system": anc_sys,
                    "anchor_identifier": anc_id,
                    "source_system": "lei",
                    "source_identifier": "5493001KJTIIGC8Y1R12",
                    "is_primary": False,
                    "valid_from": date(2020, 1, 1),
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "dummy-civic-lei@v1",
                    "source_sha256": sha,
                    "evidence_locator": f"spicy-regs:dummy_lei@sha256:{sha}#corrob-e1",
                },
            ],
            schema=ID_CLAIM_SCHEMA,
        )

        rel_claim = pa.Table.from_pylist(
            [
                {
                    "relationship_type": "ultimate_parent",
                    "subject_kind": "organization",
                    "subject_system": "sam",
                    "subject_identifier": self.tier1_new_uei,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "sam",
                    "object_identifier": self.sam_parent_uei,
                    "object_mention_text": None,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": date(2025, 1, 1),
                    "last_observed_on": ctx.as_of,
                    "observation_count": 2,
                    "role_detail": None,
                    "asserted_by": "usaspending:recipient-profile",
                    "method_version": "dummy-civic-rel@v1",
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{sha}#rel-parent",
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": sha,
                },
                {
                    "relationship_type": "connected_organization",
                    "subject_kind": "organization",
                    "subject_system": "fec_committee",
                    "subject_identifier": self.fec_committee_id,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "org_mention",
                    "object_identifier": mention_id,
                    "object_mention_text": mention_text,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "cycle",
                    "first_observed_on": date(2025, 1, 1),
                    "last_observed_on": ctx.as_of,
                    "observation_count": 1,
                    "role_detail": None,
                    "asserted_by": "fec:committee-master",
                    "method_version": "dummy-civic-rel@v1",
                    "evidence_locator": f"spicy-regs:fec_committee_history@sha256:{sha}#rel-conn",
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "publishable",
                    "source_sha256": sha,
                },
                # Non-publishable relationship type (not in RELATIONSHIP_AUDIENCE_RULES) -> engine narrows audience!
                {
                    "relationship_type": "insider_other_role_of",
                    "subject_kind": "organization",
                    "subject_system": "sec",
                    "subject_identifier": "0000000101",
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "sec",
                    "object_identifier": "0000000202",
                    "object_mention_text": None,
                    "valid_from": date(2025, 3, 1),
                    "valid_through": None,
                    "validity_basis": "observed_span",
                    "first_observed_on": date(2025, 3, 1),
                    "last_observed_on": ctx.as_of,
                    "observation_count": 1,
                    "role_detail": "Special Advisor Entity",
                    "asserted_by": "sec:forms345",
                    "method_version": "dummy-civic-rel@v1",
                    "evidence_locator": f"sec-dera:insider_transactions_form345@sha256:{sha}#rel-other",
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": sha,
                },
            ],
            schema=REL_CLAIM_SCHEMA,
        )

        label_claim = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": self.tier1_new_uei,
                    "label_kind": "dba",
                    "label": "Civic Alliance",
                    "tenure": 0,
                    "valid_from": date(2024, 1, 1),
                    "valid_through": None,
                    "source_sha256": sha,
                }
            ],
            schema=LABEL_CLAIM_SCHEMA,
        )

        # Pass mention side on right so engine must canonicalize pair order ('org_mention' < 'sam').
        judgement_or_queue = pa.Table.from_pylist(
            [
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": self.tier1_new_uei,
                    "right_source_system": "org_mention",
                    "right_source_identifier": mention_id,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E2",
                    "method_version": "dummy-civic-mention@v1",
                    "actor": "connector:dummy-civic",
                    "created_at": datetime(2026, 11, 22, 10, 30, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Exact normalized match to new Tier-1 SAM registrant.",
                    "audience": "publishable",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:fec_committee_history@sha256:{sha}#jdg-1",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": sha,
                },
                {
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": "Q1W2E3R4T5Y6",
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "identifier",
                    "evidence_grade": None,
                    "method_version": "dummy-civic-queue@v1",
                    "actor": "connector:dummy-civic",
                    "created_at": datetime(2026, 11, 22, 10, 30, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Queued uncorroborated candidate for manual review.",
                    "audience": "internal_evidence_only",
                    "category": "identifier-conflict",
                    "reason": "uncorroborated candidate queued by connector",
                    "locator": f"usaspending:recipient_profile@sha256:{sha}#q-1",
                    "disposition": "held",
                    "ruling": "e3-s13-held",
                    "source_sha256": sha,
                },
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )

        return ConnectorOutput(
            entity_obs=entity_obs,
            id_claim=id_claim,
            rel_claim=rel_claim,
            label_claim=label_claim,
            judgement_or_queue=judgement_or_queue,
            source_pins=(self.pin,),
        )


@dataclass
class _CustomConnector:
    """Helper connector for focused fail-closed gate & conflict tests."""

    output_fn: Any
    name: str = "custom-test-connector"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    statutory_wall_attestation: StatutoryWallAttestation = field(default_factory=_valid_attestation)
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_valid_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#independent-pairs"
    identifier_systems: tuple[str, ...] = ("sam", "lei", "ror", "ein", "bioguide", "fjc", "fec_committee")
    relationship_types: tuple[str, ...] = (
        "ultimate_parent",
        "connected_organization",
        "officer_of",
        "judge_of",
        "appointed_by",
    )
    asserters: tuple[str, ...] = (
        "usaspending:recipient-profile",
        "fec:committee-master",
        "sec:forms345",
        "fjc:service",
        "seed:constructed",
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        return self.output_fn(ctx)


def test_phase_key_tracks_persons_version_for_a_single_connector(monkeypatch: pytest.MonkeyPatch) -> None:
    connector = StateChartersConnector()

    def key() -> str:
        return compute_phase_key(
            phase_index=0,
            prior_key=VALID_HEX64,
            connectors=(connector,),
            global_pins={},
            per_connector_pins={},
            as_of=AS_OF,
        )[0]

    current = key()
    assert key() == current
    monkeypatch.setattr(spicy_docs_persons, "__version__", "0.1.0")
    assert key() != current


# ---------------------------------------------------------------------------
# 1. Zero-Connector Parity
# ---------------------------------------------------------------------------


def test_zero_connector_parity_bit_identical(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base: VerifiedBaseSnapshot = frozen_fixture_env["base"]
    ledger_idx = load_ledger_index(
        frozen_fixture_env["ledger_tail"],
        cache_path=tmp_path / "ledger_index.parquet",
    )
    out_dir = tmp_path / "zero-out"

    res = run_connectors(
        base,
        (),
        output_dir=out_dir,
        ledger=ledger_idx,
        options=EngineOptions(as_of=AS_OF),
    )

    assert res.tables_dir == out_dir / "tables"
    assert res.connector_summaries == ()
    assert len(res.source_specs) == len(base.manifest.source_specs)

    # Every L0/L1/L2/L3 Parquet + prior/* + l1_holder_index must be byte-for-byte identical.
    for alias, base_path in sorted(base.tables.items()):
        out_path = res.tables_dir / f"{alias}.parquet"
        assert out_path.is_file(), f"Missing {alias}"
        assert _file_sha256(out_path) == _file_sha256(base_path), f"Digest drift on {alias}"

    assert _file_sha256(res.prior_judgements_path) == _file_sha256(base.prior_judgements)
    assert _file_sha256(res.prior_review_queue_path) == _file_sha256(base.prior_review_queue)
    assert _file_sha256(res.l1_holder_index_path) == _file_sha256(base.l1_holder_index)


# ---------------------------------------------------------------------------
# 2. End-to-End Dummy Connector (~140 LOC) + Full Guard Verification
# ---------------------------------------------------------------------------


def test_dummy_valid_connector_end_to_end_and_guards(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base: VerifiedBaseSnapshot = frozen_fixture_env["base"]
    target_org = frozen_fixture_env["pub_orgs"][0]
    sam_parent = frozen_fixture_env["sam_pub_orgs"][0]
    fec_cmte = frozen_fixture_env["fec_cmtes"][0]

    # Copy ledger into temp workspace and pre-issue ONLY the Tier-1 anchor (Phase B workflow).
    work_ledger = copy_ledger(tmp_path / "ledger", frozen_fixture_env["ledger_tail"])
    issued_t1, = issue([("organization", "sam", "Z9X8C7V6B5N4")], work_ledger)
    ledger_idx = load_ledger_index(work_ledger, cache_path=tmp_path / "ledger_index.parquet")

    pin = _make_pin(tmp_path / "pins", "dummy-civic.json", b'{"records": [{"uei": "Z9X8C7V6B5N4"}]}\n', system="sam")
    connector = DummyCivicConnector(
        pin=pin,
        target_org_anchor=(target_org[2], target_org[3]),
        sam_parent_uei=sam_parent[3],
        fec_committee_id=fec_cmte[2],
    )

    out_dir = tmp_path / "dummy-out"
    res = run_connectors(
        base,
        (connector,),
        output_dir=out_dir,
        ledger=ledger_idx,
        options=EngineOptions(as_of=AS_OF),
    )

    assert len(res.connector_summaries) == 1
    assert res.connector_summaries[0]["name"] == "dummy-civic-connector"
    assert any(s["sha256"] == pin.sha256 for s in res.source_specs)

    # Prior comparands preserved verbatim!
    assert _file_sha256(res.prior_judgements_path) == _file_sha256(base.prior_judgements)
    assert _file_sha256(res.prior_review_queue_path) == _file_sha256(base.prior_review_queue)

    # Verify Tier-1 and Tier-2 entity routing + DuckDB guard invariants.
    expected_t2 = mint_reference_id("organization", "sam", "T2R3E4W5Q6A7")
    assert expected_t2.startswith("ref_org:")

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET TimeZone = 'UTC'")
        for name, rel in (
            ("orgs", "linked/organizations.parquet"),
            ("ids", "linked/entity-identifiers.parquet"),
            ("matches", "linked/entity-matches.parquet"),
            ("labels", "linked/entity-labels.parquet"),
            ("rels", "linked/entity-relationships.parquet"),
            ("judgements", "linked/entity-judgements.parquet"),
            ("queue", "linked/review-queue.parquet"),
            ("claims", "source/bundle-identifier-claims.parquet"),
            ("mentions", "source/relationship-mentions.parquet"),
            ("originals", "original/originals.parquet"),
            ("acquisitions", "original/acquisitions.parquet"),
        ):
            con.register(name, con.read_parquet(str(res.tables_dir / rel)))
        con.register("prior_j", con.read_parquet(str(res.prior_judgements_path)))
        con.register("prior_q", con.read_parquet(str(res.prior_review_queue_path)))
        con.register("holders", con.read_parquet(str(res.l1_holder_index_path)))

        # Both Tier-1 and Tier-2 orgs landed with exact expected IDs and parent_org_id.
        t1_row = con.execute(
            "SELECT org_id, parent_org_id, audience FROM orgs WHERE org_id = ?", [issued_t1]
        ).fetchone()
        assert t1_row == (issued_t1, sam_parent[0], "publishable")

        t2_row = con.execute(
            "SELECT org_id, canonical_name, audience FROM orgs WHERE org_id = ?", [expected_t2]
        ).fetchone()
        assert t2_row == (expected_t2, "Uncorroborated Roster Entity LLC", "publishable")

        # Corroborating E1 + E3 claims for SAME target landed once with winning E1 grade in entity_matches.
        lei_id_row = con.execute(
            "SELECT org_id, audience FROM ids WHERE source_system = 'lei' AND source_identifier = '5493001KJTIIGC8Y1R12'"
        ).fetchone()
        assert lei_id_row == (target_org[0], "publishable")
        lei_match = con.execute(
            "SELECT entity_id, evidence_grade, confidence FROM matches "
            "WHERE source_system = 'lei' AND source_key = '5493001KJTIIGC8Y1R12'"
        ).fetchone()
        assert lei_match == (target_org[0], "E1", 1.0)

        # Every newly added identifier has an L1 holder in l1_holder_index.parquet!
        for sys_name, ident in (
            ("sam", "Z9X8C7V6B5N4"),
            ("sam", "T2R3E4W5Q6A7"),
            ("lei", "5493001KJTIIGC8Y1R12"),
        ):
            hc = con.execute(
                "SELECT COUNT(*) FROM holders WHERE source_system = ? AND source_identifier = ? AND source_sha256 = ?",
                [sys_name, ident, pin.sha256],
            ).fetchone()[0]
            assert hc >= 1

        # Relationship key + relationship_id exact match & audience narrowing!
        expected_rk = relationship_key("sam", "Z9X8C7V6B5N4", "ultimate_parent", "sam", sam_parent[3])
        expected_rid = relationship_id(expected_rk, "usaspending:recipient-profile", "2025-01-01")
        rel_row = con.execute(
            "SELECT relationship_id, audience FROM rels WHERE relationship_key = ?", [expected_rk]
        ).fetchone()
        assert rel_row == (expected_rid, "publishable")

        # insider_other_role_of is NOT in RELATIONSHIP_AUDIENCE_RULES -> MUST be narrowed to internal_evidence_only!
        other_aud = con.execute(
            "SELECT audience FROM rels WHERE relationship_type = 'insider_other_role_of' AND subject_identifier = '0000000101'"
        ).fetchone()[0]
        assert other_aud == "internal_evidence_only"

        # Mention recorded in source/relationship-mentions and judgement canonicalized ('org_mention' < 'sam').
        m_id = mention_identifier("fec-connected-org", normalize_name("CIVIC RESEARCH ALLIANCE"))
        assert con.execute(
            "SELECT mention_text, edge_count FROM mentions WHERE mention_identifier = ?", [m_id]
        ).fetchone() == ("CIVIC RESEARCH ALLIANCE", 1)

        expected_jid = judgement_id(
            "organization",
            ("sam", "Z9X8C7V6B5N4"),
            ("org_mention", m_id),
            datetime(2026, 11, 22, 10, 30, 0, tzinfo=UTC),
        )
        j_row = con.execute(
            "SELECT judgement_id, left_source_system, right_source_system, audience "
            "FROM judgements WHERE judgement_id = ?",
            [expected_jid],
        ).fetchone()
        # P0-1: Mention judgements MUST stay internal_evidence_only to satisfy guard:judgement-audience-within-participants.
        assert j_row == (expected_jid, "org_mention", "sam", "internal_evidence_only")

        # P0-1: Direct SQL assertion mirroring guards.py guard:judgement-audience-within-participants verbatim!
        con.register("people", con.read_parquet(str(res.tables_dir / "linked/people.parquet")))
        judgement_aud_violations = con.execute(
            """
            WITH side AS (
                SELECT judgement_id, entity_kind, judgement,
                       left_source_system AS source_system, left_source_identifier AS source_identifier
                FROM judgements WHERE audience = 'publishable' AND retracted_at IS NULL
                UNION ALL
                SELECT judgement_id, entity_kind, judgement, right_source_system, right_source_identifier
                FROM judgements WHERE audience = 'publishable' AND retracted_at IS NULL
            ),
            aud AS (
                SELECT person_id AS entity_id, audience FROM people
                UNION ALL
                SELECT org_id AS entity_id, audience FROM orgs
            )
            SELECT COUNT(DISTINCT side.judgement_id)
            FROM side
            LEFT JOIN ids AS i
              ON i.entity_kind = side.entity_kind
             AND i.source_system = side.source_system
             AND i.source_identifier = side.source_identifier
            LEFT JOIN aud ON aud.entity_id = COALESCE(i.person_id, i.org_id)
            WHERE aud.audience IS NULL OR aud.audience <> 'publishable'
               OR side.judgement IS NULL OR side.judgement <> 'positive'
            """
        ).fetchone()[0]
        assert judgement_aud_violations == 0

        # Confirm connected_organization edge STILL resolved mention endpoint to publishable (if fec_cmte is publishable).
        conn_rel_aud = con.execute(
            "SELECT audience FROM rels WHERE relationship_type = 'connected_organization' AND object_identifier = ?",
            [m_id],
        ).fetchone()[0]
        assert conn_rel_aud == ("publishable" if fec_cmte[1] == "publishable" else "internal_evidence_only")

        # Label landed cleanly alongside auto-emitted canonical labels.
        assert con.execute(
            "SELECT COUNT(*) FROM labels WHERE entity_id = ? AND label_kind = 'dba' AND label = 'Civic Alliance'",
            [issued_t1],
        ).fetchone()[0] == 1

        # Core DocSpec guard invariants hold with 0 violations!
        # (a) Judgement pair order
        assert con.execute(
            "SELECT COUNT(*) FROM judgements WHERE NOT ("
            "left_source_system < right_source_system OR "
            "(left_source_system = right_source_system AND left_source_identifier < right_source_identifier))"
        ).fetchone()[0] == 0
        # (b) One current judgement per pair
        assert con.execute(
            "SELECT COUNT(*) FROM (SELECT entity_kind, left_source_system, left_source_identifier, "
            "right_source_system, right_source_identifier FROM judgements WHERE retracted_at IS NULL "
            "GROUP BY ALL HAVING COUNT(*) > 1)"
        ).fetchone()[0] == 0
        # (c) Judgement history preserved against prior_j
        assert con.execute(
            "SELECT COUNT(*) FROM prior_j AS p LEFT JOIN judgements AS c ON c.judgement_id = p.judgement_id "
            "WHERE c.judgement_id IS NULL"
        ).fetchone()[0] == 0
        # (d) Settled review_queue rows preserved against prior_q
        assert con.execute(
            "SELECT COUNT(*) FROM prior_q AS p LEFT JOIN queue AS c ON c.queue_id = p.queue_id "
            "WHERE p.disposition = 'closed' AND c.queue_id IS NULL"
        ).fetchone()[0] == 0
        # (e) Primary key uniqueness on entity_identifiers
        assert con.execute(
            "SELECT COUNT(*) FROM (SELECT entity_kind, source_system, source_identifier FROM ids "
            "GROUP BY ALL HAVING COUNT(*) > 1)"
        ).fetchone()[0] == 0
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 3. Export Tier, Attestation, Visual Review & Registration Fail-Closed Gates
# ---------------------------------------------------------------------------


def test_enclave_only_refused_by_default_and_internal_when_opted_in(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base: VerifiedBaseSnapshot = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    pin = _make_pin(tmp_path / "pins", "enclave.json", b'{"enclave": true}\n', system="sam")

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": "enclave-org-1",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": "E1N2C3L4A5V6",
                    "canonical_name": "Enclave Internal Entity",
                    "normalized_name": "enclave internal entity",
                    "role_or_kind": "sam_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "DC",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    # Even if connector requests publishable, enclave_only is forced internal_evidence_only!
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#enc1",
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

    enclave_conn = _CustomConnector(output_fn=_extract, name="enclave-test", export_tier="enclave_only", mint_tier="tier2_ref")

    # Default EngineOptions (include_enclave_sources=False) MUST refuse!
    with pytest.raises(ConnectorRegistrationError, match="enclave_only"):
        run_connectors(base, (enclave_conn,), output_dir=tmp_path / "refused", ledger=ledger, options=EngineOptions(as_of=AS_OF))

    # Opt-in succeeds and forces audience to internal_evidence_only.
    res = run_connectors(
        base,
        (enclave_conn,),
        output_dir=tmp_path / "allowed",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=True),
    )
    ref_id = mint_reference_id("organization", "sam", "E1N2C3L4A5V6")
    con = duckdb.connect(":memory:")
    try:
        aud = con.execute(
            "SELECT audience FROM read_parquet(?) WHERE org_id = ?",
            [str(res.tables_dir / "linked/organizations.parquet"), ref_id],
        ).fetchone()[0]
        assert aud == "internal_evidence_only"
    finally:
        con.close()


@pytest.mark.parametrize(
    "false_flag",
    [
        "excludes_52_usc_30111_a_4",
        "excludes_5_usc_13107",
        "excludes_daniel_anderl_pii",
        "ein_never_merge_key",
        "private_individuals_internal",
    ],
)
def test_statutory_wall_attestation_flag_false_refuses(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
    false_flag: str,
) -> None:
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    conn = _CustomConnector(
        output_fn=lambda _ctx: empty_connector_output(),
        statutory_wall_attestation=_valid_attestation(**{false_flag: False}),
    )
    with pytest.raises(StatutoryWallViolationError, match=false_flag):
        run_connectors(base, (conn,), output_dir=tmp_path / f"fail-{false_flag}", ledger=ledger, options=EngineOptions(as_of=AS_OF))


def test_visual_review_lineage_and_vocabulary_registration_refusals(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])

    # Invalid 64-hex SHA-256 on visual review ref.
    bad_vref = _CustomConnector(
        output_fn=lambda _ctx: empty_connector_output(),
        raw_visual_review_ref=_valid_visual_ref(original_sha256="not-a-64-hex-sha"),
    )
    with pytest.raises(ConnectorRegistrationError, match="original_sha256"):
        run_connectors(base, (bad_vref,), output_dir=tmp_path / "bad-vref", ledger=ledger, options=EngineOptions(as_of=AS_OF))

    # Empty lineage_entry_ref.
    bad_lineage = _CustomConnector(output_fn=lambda _ctx: empty_connector_output(), lineage_entry_ref="   ")
    with pytest.raises(ConnectorRegistrationError, match="lineage_entry_ref"):
        run_connectors(base, (bad_lineage,), output_dir=tmp_path / "bad-lineage", ledger=ledger, options=EngineOptions(as_of=AS_OF))

    # Unregistered identifier system / relationship type / asserter.
    bad_sys = _CustomConnector(output_fn=lambda _ctx: empty_connector_output(), identifier_systems=("unregistered_sys",))
    with pytest.raises(ConnectorRegistrationError, match="unregistered identifier_systems"):
        run_connectors(base, (bad_sys,), output_dir=tmp_path / "bad-sys", ledger=ledger, options=EngineOptions(as_of=AS_OF))

    bad_rel = _CustomConnector(output_fn=lambda _ctx: empty_connector_output(), relationship_types=("donated_to",))
    with pytest.raises(ConnectorRegistrationError, match="unregistered relationship_types"):
        run_connectors(base, (bad_rel,), output_dir=tmp_path / "bad-rel", ledger=ledger, options=EngineOptions(as_of=AS_OF))

    bad_asserter = _CustomConnector(output_fn=lambda _ctx: empty_connector_output(), asserters=("fec:receipts",))
    with pytest.raises(ConnectorRegistrationError, match="unregistered asserters"):
        run_connectors(base, (bad_asserter,), output_dir=tmp_path / "bad-ass", ledger=ledger, options=EngineOptions(as_of=AS_OF))


# ---------------------------------------------------------------------------
# 4. Statutory Wall Layer 1/2 Fail-Closed Tests
# ---------------------------------------------------------------------------


def test_statutory_wall_52_usc_30111_a_4_contributions_and_fec_person_mention_refused(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    pin = _make_pin(tmp_path / "pins", "contrib.json", b'{"test": 1}\n', system="fec_committee")
    sam_uei = frozen_fixture_env["sam_pub_orgs"][0][3]
    fec_cmte = frozen_fixture_env["fec_cmtes"][0][2]

    # (a) Contribution table locator (fec_receipts).
    def _extract_contrib(_ctx: ConnectorContext) -> ConnectorOutput:
        rel = pa.Table.from_pylist(
            [
                {
                    "relationship_type": "ultimate_parent",
                    "subject_kind": "organization",
                    "subject_system": "sam",
                    "subject_identifier": "A1B2C3D4E5F6",
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "sam",
                    "object_identifier": sam_uei,
                    "object_mention_text": None,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": None,
                    "last_observed_on": None,
                    "observation_count": 1,
                    "role_detail": None,
                    "asserted_by": "seed:constructed",
                    "method_version": "test@v1",
                    "evidence_locator": f"spicy-regs:fec_receipts@sha256:{pin.sha256}#row1",
                    "assertion_basis": "publisher_stated",
                    "audience": "internal_evidence_only",
                    "source_sha256": pin.sha256,
                }
            ],
            schema=REL_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    with pytest.raises(StatutoryWallViolationError, match="52 U.S.C. 30111"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_contrib),),
            output_dir=tmp_path / "fail-contrib",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    # (b) FEC asserter with person_mention endpoint.
    def _extract_fec_pm(_ctx: ConnectorContext) -> ConnectorOutput:
        rel = pa.Table.from_pylist(
            [
                {
                    "relationship_type": "connected_organization",
                    "subject_kind": "organization",
                    "subject_system": "fec_committee",
                    "subject_identifier": fec_cmte,
                    "subject_mention_text": None,
                    "object_kind": "person",
                    "object_system": "person_mention",
                    "object_identifier": mention_identifier("fec-donor", "jane doe"),
                    "object_mention_text": "Jane Doe",
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "cycle",
                    "first_observed_on": None,
                    "last_observed_on": None,
                    "observation_count": 1,
                    "role_detail": None,
                    "asserted_by": "fec:committee-master",
                    "method_version": "test@v1",
                    "evidence_locator": f"spicy-regs:fec_committee_history@sha256:{pin.sha256}#pm1",
                    "assertion_basis": "publisher_stated_name_endpoint",
                    "audience": "internal_evidence_only",
                    "source_sha256": pin.sha256,
                }
            ],
            schema=REL_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    with pytest.raises(StatutoryWallViolationError, match="person_mention"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_fec_pm),),
            output_dir=tmp_path / "fail-fec-pm",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )


def test_statutory_wall_5_usc_13107_financial_disclosures_refused(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    pin = _make_pin(tmp_path / "pins", "disc.json", b'{"test": 2}\n', system="sam")
    sam_uei = frozen_fixture_env["sam_pub_orgs"][0][3]

    def _extract_disc(_ctx: ConnectorContext) -> ConnectorOutput:
        rel = pa.Table.from_pylist(
            [
                {
                    "relationship_type": "ultimate_parent",
                    "subject_kind": "organization",
                    "subject_system": "sam",
                    "subject_identifier": "A1B2C3D4E5F6",
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "sam",
                    "object_identifier": sam_uei,
                    "object_mention_text": None,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": None,
                    "last_observed_on": None,
                    "observation_count": 1,
                    "role_detail": None,
                    "asserted_by": "seed:constructed",
                    "method_version": "test@v1",
                    "evidence_locator": f"spicy-regs:house_disclosure_2025@sha256:{pin.sha256}#d1",
                    "assertion_basis": "publisher_stated",
                    "audience": "internal_evidence_only",
                    "source_sha256": pin.sha256,
                }
            ],
            schema=REL_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rel,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    with pytest.raises(StatutoryWallViolationError, match="5 U.S.C. 13107"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_disc),),
            output_dir=tmp_path / "fail-disc",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )


def test_statutory_wall_bare_ein_merge_daniel_anderl_and_bad_method_version_refused(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    pin = _make_pin(tmp_path / "pins", "walls.json", b'{"test": 3}\n', system="sam")
    sam_uei = frozen_fixture_env["sam_pub_orgs"][0][3]

    # (a) Bare EIN positive merge judgement -> refused!
    def _extract_ein_merge(_ctx: ConnectorContext) -> ConnectorOutput:
        jq = pa.Table.from_pylist(
            [
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "ein",
                    "left_source_identifier": "999999901",
                    "right_source_system": "sam",
                    "right_source_identifier": sam_uei,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E2",
                    "method_version": "ein-merge@v1",
                    "actor": "connector:bad",
                    "created_at": datetime(2026, 11, 22, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Illegal EIN merge attempt.",
                    "audience": "internal_evidence_only",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:sec_issuers@sha256:{pin.sha256}#1",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                }
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=jq,
            source_pins=(pin,),
        )

    with pytest.raises(StatutoryWallViolationError, match="EIN/non-merge-key"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_ein_merge),),
            output_dir=tmp_path / "fail-ein",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    # (b) Daniel Anderl judicial residential PII -> refused!
    def _extract_anderl_pii(_ctx: ConnectorContext) -> ConnectorOutput:
        obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": "judge-pii",
                    "entity_kind": "person",
                    "anchor_system": "fjc",
                    "anchor_identifier": "9999999",
                    "canonical_name": "Hon. Jane Roe (Home Address: 123 Main St)",
                    "normalized_name": "hon jane roe home address 123 main st",
                    "role_or_kind": "judge",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "VA",
                    "country": "US",
                    "birth_year": 1965,
                    "status": "active",
                    "audience": "internal_evidence_only",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"fjc:judges@sha256:{pin.sha256}#j1",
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

    with pytest.raises(StatutoryWallViolationError, match="Daniel Anderl"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_anderl_pii),),
            output_dir=tmp_path / "fail-anderl",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    # (c) Bad method_version violating METHOD_VERSION_PATTERN -> refused!
    def _extract_bad_mv(_ctx: ConnectorContext) -> ConnectorOutput:
        claims = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": sam_uei,
                    "source_system": "lei",
                    "source_identifier": "5493001KJTIIGC8Y1R12",
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E2",
                    "method_version": "MISSING_AT_SIGN",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:lei@sha256:{pin.sha256}#1",
                }
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    with pytest.raises(ConnectorEngineError, match="METHOD_VERSION_PATTERN"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_bad_mv),),
            output_dir=tmp_path / "fail-mv",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )


# ---------------------------------------------------------------------------
# 5. UnissuedAnchorError (Read-Only Ledger) & Tier-2 Deterministic Reference IDs
# ---------------------------------------------------------------------------


def test_unissued_tier1_anchor_raises_and_never_mutates_ledger(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_fixture_env["base"]
    work_ledger = copy_ledger(tmp_path / "ledger", frozen_fixture_env["ledger_tail"])
    tail_before = work_ledger.read_bytes()
    head_before = head_path_for(work_ledger).read_bytes()
    pin = _make_pin(tmp_path / "pins", "unissued.json", b'{"t1": true}\n', system="sam")

    missing_anchors = [
        ("organization", "sam", "U1N2I3S4S5U6"),
        ("organization", "sam", "U7N8I9S0S1U2"),
    ]

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": f"obs-{idx}",
                    "entity_kind": kind,
                    "anchor_system": sys_name,
                    "anchor_identifier": ident,
                    "canonical_name": f"Unissued Org {idx}",
                    "normalized_name": f"unissued org {idx}",
                    "role_or_kind": "sam_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "MD",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier1_minted",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#u{idx}",
                }
                for idx, (kind, sys_name, ident) in enumerate(missing_anchors, start=1)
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

    conn = _CustomConnector(output_fn=_extract, name="tier1-unissued", mint_tier="tier1_minted")
    ledger_idx = load_ledger_index(work_ledger, cache_path=tmp_path / "idx1.parquet")

    with pytest.raises(UnissuedAnchorError) as exc_info:
        run_connectors(base, (conn,), output_dir=tmp_path / "should-fail", ledger=ledger_idx, options=EngineOptions(as_of=AS_OF))

    assert exc_info.value.unissued_anchors == tuple(sorted(missing_anchors))
    # Ledger files MUST be byte-for-byte untouched!
    assert work_ledger.read_bytes() == tail_before
    assert head_path_for(work_ledger).read_bytes() == head_before
    assert not (tmp_path / "should-fail").exists()

    # Phase B issuance -> re-run succeeds with updated LedgerIndex!
    issued_ids = issue(exc_info.value.unissued_anchors, work_ledger)
    updated_idx = load_ledger_index(work_ledger, cache_path=tmp_path / "idx1.parquet")
    res = run_connectors(base, (conn,), output_dir=tmp_path / "ok-after-issue", ledger=updated_idx, options=EngineOptions(as_of=AS_OF))

    orgs = pq.read_table(res.tables_dir / "linked/organizations.parquet")
    landed_ids = set(orgs["org_id"].to_pylist())
    assert set(issued_ids) <= landed_ids


def test_tier2_deterministic_reference_ids(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_fixture_env["base"]
    work_ledger = copy_ledger(tmp_path / "ledger", frozen_fixture_env["ledger_tail"])
    head_before = head_path_for(work_ledger).read_bytes()
    pin = _make_pin(tmp_path / "pins", "tier2.json", b'{"t2": true}\n', system="sam")

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": "t2-org",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": "R1E2F3O4R5G6",
                    "canonical_name": "Reference Tier Two Org",
                    "normalized_name": "reference tier two org",
                    "role_or_kind": "sam_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "CA",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#r1",
                },
                {
                    "obs_key": "t2-person",
                    "entity_kind": "person",
                    "anchor_system": "bioguide",
                    "anchor_identifier": "Z009999",
                    "canonical_name": "Reference Person",
                    "normalized_name": "reference person",
                    "role_or_kind": "legislator",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "NY",
                    "country": "US",
                    "birth_year": 1970,
                    "status": "active",
                    "audience": "internal_evidence_only",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:bioguide@sha256:{pin.sha256}#p1",
                },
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

    conn = _CustomConnector(output_fn=_extract, name="tier2-ref-conn", mint_tier="tier2_ref")
    ledger_idx = load_ledger_index(work_ledger, cache_path=tmp_path / "t2_idx.parquet")

    res1 = run_connectors(base, (conn,), output_dir=tmp_path / "t2-run1", ledger=ledger_idx, options=EngineOptions(as_of=AS_OF))
    res2 = run_connectors(base, (conn,), output_dir=tmp_path / "t2-run2", ledger=ledger_idx, options=EngineOptions(as_of=AS_OF))

    expected_org_id = mint_reference_id("organization", "sam", "R1E2F3O4R5G6")
    expected_person_id = mint_reference_id("person", "bioguide", "Z009999")
    assert expected_org_id.startswith("ref_org:")
    assert expected_person_id.startswith("ref_person:")
    assert head_path_for(work_ledger).read_bytes() == head_before

    orgs1 = set(pq.read_table(res1.tables_dir / "linked/organizations.parquet")["org_id"].to_pylist())
    orgs2 = set(pq.read_table(res2.tables_dir / "linked/organizations.parquet")["org_id"].to_pylist())
    ppl1 = set(pq.read_table(res1.tables_dir / "linked/people.parquet")["person_id"].to_pylist())
    assert expected_org_id in orgs1 and expected_org_id in orgs2
    assert expected_person_id in ppl1


# ---------------------------------------------------------------------------
# 6. CRITICAL Wave 0T Addendum (#2): NO Grade-Based Multi-Target Tie-Breaking!
# ---------------------------------------------------------------------------


def test_addendum2_e1_vs_e3_multi_target_tie_refuses_auto_assignment_and_holds(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """E1 claim to target_A + E3 claim to target_B for the SAME key MUST refuse auto-assignment and hold."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    target_b = frozen_fixture_env["pub_orgs"][1]
    assert target_a[0] != target_b[0]

    pin = _make_pin(tmp_path / "pins", "tie.json", b'{"conflict": true}\n', system="lei")
    contested_lei = "54930088888888888888"
    contested_mention = mention_identifier("fec-connected-org", "contested alliance")

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        # Both id_claim conflict (E1 -> target_A vs E3 -> target_B) AND mention judgement conflict!
        claims = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": contested_lei,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "tie-test@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:lei_a@sha256:{pin.sha256}#a",
                },
                {
                    "entity_kind": "organization",
                    "anchor_system": target_b[2],
                    "anchor_identifier": target_b[3],
                    "source_system": "lei",
                    "source_identifier": contested_lei,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": "tie-test@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:lei_b@sha256:{pin.sha256}#b",
                },
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        jq = pa.Table.from_pylist(
            [
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": contested_mention,
                    "right_source_system": target_a[2],
                    "right_source_identifier": target_a[3],
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E1",
                    "method_version": "tie-mention@v1",
                    "actor": "connector:tie",
                    "created_at": datetime(2026, 11, 22, 1, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "E1 mention claim to target_A",
                    "audience": "publishable",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:fec_committee_history@sha256:{pin.sha256}#ma",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                },
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": contested_mention,
                    "right_source_system": target_b[2],
                    "right_source_identifier": target_b[3],
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E3",
                    "method_version": "tie-mention@v1",
                    "actor": "connector:tie",
                    "created_at": datetime(2026, 11, 22, 1, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "E3 mention claim to target_B",
                    "audience": "publishable",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:fec_committee_history@sha256:{pin.sha256}#mb",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                },
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=jq,
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract, name="tie-breaker-test"),),
        output_dir=tmp_path / "tie-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )

    con = duckdb.connect(":memory:")
    try:
        ids_cnt = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE source_system = 'lei' AND source_identifier = ?",
            [str(res.tables_dir / "linked/entity-identifiers.parquet"), contested_lei],
        ).fetchone()[0]
        assert ids_cnt == 0, "NEVER pick E1 over E3 to auto-assign across distinct targets!"

        matches_cnt = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE source_system = 'lei' AND source_key = ?",
            [str(res.tables_dir / "linked/entity-matches.parquet"), contested_lei],
        ).fetchone()[0]
        assert matches_cnt == 0

        held_lei_rows = con.execute(
            "SELECT disposition, reason, detail FROM read_parquet(?) "
            "WHERE left_source_system = 'lei' AND left_source_identifier = ?",
            [str(res.tables_dir / "linked/review-queue.parquet"), contested_lei],
        ).fetchall()
        assert len(held_lei_rows) == 2
        assert all(row[0] == "held" for row in held_lei_rows)
        assert all("multi-target" in row[1] for row in held_lei_rows)
        assert all(target_a[0] in row[2] and target_b[0] in row[2] for row in held_lei_rows)

        # Mention positive judgements MUST also refuse auto-landing and quarantine!
        mention_j_cnt = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) "
            "WHERE left_source_identifier = ? OR right_source_identifier = ?",
            [str(res.tables_dir / "linked/entity-judgements.parquet"), contested_mention, contested_mention],
        ).fetchone()[0]
        assert mention_j_cnt == 0

        held_mention_rows = con.execute(
            "SELECT disposition, reason FROM read_parquet(?) "
            "WHERE left_source_identifier = ? OR right_source_identifier = ?",
            [str(res.tables_dir / "linked/review-queue.parquet"), contested_mention, contested_mention],
        ).fetchall()
        assert len(held_mention_rows) == 2
        assert all(row[0] == "held" and "multi-target" in row[1] for row in held_mention_rows)
    finally:
        con.close()


def test_addendum2_cross_connector_unresolved_open_hold_and_negative_quarantine(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Verify cross-connector tie, unresolved_count > 0, open held queue row, and unretracted negative all hold."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    target_b = frozen_fixture_env["pub_orgs"][1]
    pin = _make_pin(tmp_path / "pins", "add2.json", b'{"addendum2": true}\n', system="lei")

    lei_cross_tie = "54930077777777777777"
    lei_unresolved = "54930066666666666666"
    lei_open_hold = "54930055555555555555"
    lei_neg_blocked = "54930044444444444444"
    lei_clean_same_target = "54930033333333333333"

    def _extract_a(_ctx: ConnectorContext) -> ConnectorOutput:
        claims = pa.Table.from_pylist(
            [
                # Cross-connector tie (Connector A sends E1 -> target_A).
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": lei_cross_tie,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "conn-a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:a@sha256:{pin.sha256}#1",
                },
                # Unresolved anchor mixed with resolved E1 anchor -> unresolved_count == 1 > 0 -> MUST hold!
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": lei_unresolved,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "conn-a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:a@sha256:{pin.sha256}#2a",
                },
                {
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": "NO00EXIST001",
                    "source_system": "lei",
                    "source_identifier": lei_unresolved,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": "conn-a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:a@sha256:{pin.sha256}#2b",
                },
                # Blocked by open disposition='held' review_queue row!
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": lei_open_hold,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "conn-a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:a@sha256:{pin.sha256}#3",
                },
                # Blocked by unretracted negative judgement targeting target_A!
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": lei_neg_blocked,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "conn-a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:a@sha256:{pin.sha256}#4",
                },
                # Positive control: corroborating E3 claim to target_A (Connector B sends E1 to SAME target_A).
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": lei_clean_same_target,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": "conn-a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:a@sha256:{pin.sha256}#5",
                },
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        jq = pa.Table.from_pylist(
            [
                {
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "lei",
                    "left_source_identifier": lei_open_hold,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "identifier",
                    "evidence_grade": None,
                    "method_version": "conn-a@v1",
                    "actor": "connector:a",
                    "created_at": datetime(2026, 11, 22, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Existing open hold on LEI",
                    "audience": "internal_evidence_only",
                    "category": "identifier-conflict",
                    "reason": "open hold from upstream review",
                    "locator": f"spicy-regs:a@sha256:{pin.sha256}#hold",
                    "disposition": "held",
                    "ruling": "e3-s13-held",
                    "source_sha256": pin.sha256,
                },
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "lei",
                    "left_source_identifier": lei_neg_blocked,
                    "right_source_system": target_a[2],
                    "right_source_identifier": target_a[3],
                    "verdict_or_proposed": "negative",
                    "evidence_grade": "E4",
                    "method_version": "conn-a@v1",
                    "actor": "owner:adjudication",
                    "created_at": datetime(2026, 11, 22, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Verified distinct legal entity.",
                    "audience": "internal_evidence_only",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:a@sha256:{pin.sha256}#neg",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                },
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=jq,
            source_pins=(pin,),
        )

    def _extract_b(_ctx: ConnectorContext) -> ConnectorOutput:
        claims = pa.Table.from_pylist(
            [
                # Cross-connector tie (Connector B sends E3 -> target_B).
                {
                    "entity_kind": "organization",
                    "anchor_system": target_b[2],
                    "anchor_identifier": target_b[3],
                    "source_system": "lei",
                    "source_identifier": lei_cross_tie,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": "conn-b@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:b@sha256:{pin.sha256}#1",
                },
                # Positive control: corroborating E1 claim to SAME target_A!
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": lei_clean_same_target,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "conn-b@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:b@sha256:{pin.sha256}#2",
                },
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (
            _CustomConnector(output_fn=_extract_a, name="conn-alpha"),
            _CustomConnector(output_fn=_extract_b, name="conn-beta"),
        ),
        output_dir=tmp_path / "add2-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )

    con = duckdb.connect(":memory:")
    try:
        ids_p = str(res.tables_dir / "linked/entity-identifiers.parquet")
        matches_p = str(res.tables_dir / "linked/entity-matches.parquet")
        queue_p = str(res.tables_dir / "linked/review-queue.parquet")

        # All 4 blocked keys MUST NOT appear in entity-identifiers, and MUST appear held in review-queue!
        for blocked_key in (lei_cross_tie, lei_unresolved, lei_open_hold, lei_neg_blocked):
            assert con.execute(
                "SELECT COUNT(*) FROM read_parquet(?) WHERE source_system = 'lei' AND source_identifier = ?",
                [ids_p, blocked_key],
            ).fetchone()[0] == 0, f"Blocked key {blocked_key} must not auto-assign!"
            held_cnt = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?) "
                "WHERE left_source_system = 'lei' AND left_source_identifier = ? AND disposition = 'held'",
                [queue_p, blocked_key],
            ).fetchone()[0]
            assert held_cnt >= 1, f"Blocked key {blocked_key} must be held in review_queue!"

        # Positive control: SAME-target corroborating E1 + E3 claims succeed with E1 selected!
        assert con.execute(
            "SELECT org_id FROM read_parquet(?) WHERE source_system = 'lei' AND source_identifier = ?",
            [ids_p, lei_clean_same_target],
        ).fetchone() == (target_a[0],)
        assert con.execute(
            "SELECT entity_id, evidence_grade FROM read_parquet(?) "
            "WHERE source_system = 'lei' AND source_key = ?",
            [matches_p, lei_clean_same_target],
        ).fetchone() == (target_a[0], "E1")
    finally:
        con.close()


def test_addendum2_existing_base_owner_conflict_never_overwritten_by_e1_claim(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """An E1 claim attempting to re-assign an identifier already owned in base_identifiers MUST hold."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    existing_owner = frozen_fixture_env["sam_pub_orgs"][0]
    other_org = next(o for o in frozen_fixture_env["pub_orgs"] if o[0] != existing_owner[0])
    pin = _make_pin(tmp_path / "pins", "base-owner.json", b'{"base_conflict": true}\n', system="sam")

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        claims = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": other_org[2],
                    "anchor_identifier": other_org[3],
                    "source_system": "sam",
                    "source_identifier": existing_owner[3],
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "conflict-base@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:sam@sha256:{pin.sha256}#hijack",
                }
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract, name="base-conflict-test"),),
        output_dir=tmp_path / "base-conflict-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )

    con = duckdb.connect(":memory:")
    try:
        owner_after = con.execute(
            "SELECT org_id FROM read_parquet(?) WHERE source_system = 'sam' AND source_identifier = ?",
            [str(res.tables_dir / "linked/entity-identifiers.parquet"), existing_owner[3]],
        ).fetchall()
        assert owner_after == [(existing_owner[0],)]

        held = con.execute(
            "SELECT disposition, reason FROM read_parquet(?) "
            "WHERE left_source_system = 'sam' AND left_source_identifier = ? AND disposition = 'held'",
            [str(res.tables_dir / "linked/review-queue.parquet"), existing_owner[3]],
        ).fetchall()
        assert len(held) == 1
        assert "multi-target" in held[0][1]
    finally:
        con.close()


def test_tampered_input_pin_and_unpinned_source_sha_refused(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]

    # (a) Tampered input pin file -> ValueError before merge!
    bad_file = tmp_path / "pins/tampered.json"
    bad_file.parent.mkdir(parents=True, exist_ok=True)
    bad_file.write_bytes(b'{"tampered": true}\n')
    bad_pin = ConnectorInputPin(
        system="lei",
        provenance="retained",
        path=bad_file,
        sha256="f" * 64,
        observed_at="2026-11-22T00:00:00Z",
        scope="Tampered pin test.",
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=lambda _ctx: empty_connector_output((bad_pin,))),),
            output_dir=tmp_path / "fail-pin",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    # (b) Unpinned source_sha256 inside id_claim -> ConnectorEngineError!
    good_pin = _make_pin(tmp_path / "pins", "good.json", b'{"ok": true}\n', system="lei")

    def _extract_unpinned(_ctx: ConnectorContext) -> ConnectorOutput:
        claims = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": "54930011111111111111",
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E2",
                    "method_version": "unpinned@v1",
                    "source_sha256": "b" * 64,
                    "evidence_locator": f"spicy-regs:lei@sha256:{'b' * 64}#1",
                }
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(good_pin,),
        )

    with pytest.raises(ConnectorEngineError, match="unpinned source_sha256"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_unpinned),),
            output_dir=tmp_path / "fail-unpinned",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )


# ---------------------------------------------------------------------------
# 7. Blind-Review Regression Tests (P1-2, P1-3a/b/c, P1-4, P2-1, P2-2)
# ---------------------------------------------------------------------------


def test_p1_2_enclave_label_claim_on_publishable_entity_refused(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """P1-2: enclave_only label_claim targeting a publishable entity MUST raise StatutoryWallViolationError."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    pub_org = frozen_fixture_env["pub_orgs"][0]
    internal_org = frozen_fixture_env["internal_orgs"][0]
    pin = _make_pin(tmp_path / "pins", "enclave-lbl.json", b'{"enclave_lbl": true}\n', system="sam")

    def _extract_pub_leak(_ctx: ConnectorContext) -> ConnectorOutput:
        lbl = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": pub_org[2],
                    "anchor_identifier": pub_org[3],
                    "label_kind": "alias",
                    "label": "Enclave Confidential Alias",
                    "tenure": 0,
                    "valid_from": None,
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

    with pytest.raises(StatutoryWallViolationError, match="enclave_only label_claim"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_pub_leak, name="enclave-lbl-pub", export_tier="enclave_only"),),
            output_dir=tmp_path / "fail-enclave-lbl",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF, include_enclave_sources=True),
        )

    # Positive control: enclave_only label_claim on an internal_evidence_only entity succeeds cleanly.
    def _extract_internal_ok(_ctx: ConnectorContext) -> ConnectorOutput:
        lbl = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": internal_org[2],
                    "anchor_identifier": internal_org[3],
                    "label_kind": "alias",
                    "label": "Internal Only Alias",
                    "tenure": 0,
                    "valid_from": None,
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

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract_internal_ok, name="enclave-lbl-int", export_tier="enclave_only"),),
        output_dir=tmp_path / "ok-enclave-lbl",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=True),
    )
    con = duckdb.connect(":memory:")
    try:
        cnt = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE entity_id = ? AND label = 'Internal Only Alias'",
            [str(res.tables_dir / "linked/entity-labels.parquet"), internal_org[0]],
        ).fetchone()[0]
        assert cnt == 1
    finally:
        con.close()


def test_p1_3a_same_batch_id_claims_matching_negative_judgement_both_quarantine(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """P1-3(a): Two same-batch id_claims targeting the same entity with a negative judgement between them MUST both hold."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    pin = _make_pin(tmp_path / "pins", "p13a.json", b'{"p13a": true}\n', system="lei")
    lei_val = "54930099999999999991"
    ror_val = "https://ror.org/09abcde12"

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        claims = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "lei",
                    "source_identifier": lei_val,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "p13a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:p13a@sha256:{pin.sha256}#c1",
                },
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "ror",
                    "source_identifier": ror_val,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "p13a@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:p13a@sha256:{pin.sha256}#c2",
                },
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        jq = pa.Table.from_pylist(
            [
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "lei",
                    "left_source_identifier": lei_val,
                    "right_source_system": "ror",
                    "right_source_identifier": ror_val,
                    "verdict_or_proposed": "negative",
                    "evidence_grade": "E4",
                    "method_version": "p13a@v1",
                    "actor": "owner:adjudication",
                    "created_at": datetime(2026, 11, 22, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Verified distinct orgs.",
                    "audience": "internal_evidence_only",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:p13a@sha256:{pin.sha256}#neg",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                }
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=jq,
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract, name="p13a-neg-batch"),),
        output_dir=tmp_path / "p13a-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )

    con = duckdb.connect(":memory:")
    try:
        ids_p = str(res.tables_dir / "linked/entity-identifiers.parquet")
        queue_p = str(res.tables_dir / "linked/review-queue.parquet")
        # Neither c1 nor c2 may land on target_a!
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE source_identifier IN (?, ?)",
            [ids_p, lei_val, ror_val],
        ).fetchone()[0] == 0
        for key_val in (lei_val, ror_val):
            held = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?) "
                "WHERE left_source_identifier = ? AND disposition = 'held' AND reason LIKE '%negative%'",
                [queue_p, key_val],
            ).fetchone()[0]
            assert held >= 1
    finally:
        con.close()


def test_p1_3b_entity_obs_vs_id_claim_and_open_hold_quarantine(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """P1-3(b): New entity_obs contested by id_claim OR blocked by open_held_keys MUST quarantine to review_queue."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    pin = _make_pin(tmp_path / "pins", "p13b.json", b'{"p13b": true}\n', system="sam")
    contested_uei = "C1O2N3T4E5S6"
    held_uei = "H1E2L3D4U5E6"

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": "obs-contested",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": contested_uei,
                    "canonical_name": "Contested New Org",
                    "normalized_name": "contested new org",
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
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#c",
                },
                {
                    "obs_key": "obs-held",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": held_uei,
                    "canonical_name": "Held New Org",
                    "normalized_name": "held new org",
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
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#h",
                },
            ],
            schema=ENTITY_OBS_SCHEMA,
        )
        # Competing id_claim claims contested_uei belongs to existing target_a instead of new entity_obs!
        claims = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "sam",
                    "source_identifier": contested_uei,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E1",
                    "method_version": "p13b@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#claim-c",
                }
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        # Open hold blocks held_uei from minting via entity_obs.
        jq = pa.Table.from_pylist(
            [
                {
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": held_uei,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "identifier",
                    "evidence_grade": None,
                    "method_version": "p13b@v1",
                    "actor": "connector:p13b",
                    "created_at": datetime(2026, 11, 22, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Held SAM UEI",
                    "audience": "internal_evidence_only",
                    "category": "identifier-conflict",
                    "reason": "existing open hold",
                    "locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#q-h",
                    "disposition": "held",
                    "ruling": "e3-s13-held",
                    "source_sha256": pin.sha256,
                }
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=obs,
            id_claim=claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=jq,
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract, name="p13b-obs-conflict", mint_tier="tier2_ref"),),
        output_dir=tmp_path / "p13b-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )

    con = duckdb.connect(":memory:")
    try:
        orgs_p = str(res.tables_dir / "linked/organizations.parquet")
        ids_p = str(res.tables_dir / "linked/entity-identifiers.parquet")
        queue_p = str(res.tables_dir / "linked/review-queue.parquet")
        # Neither contested_uei nor held_uei may be minted or assigned!
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE org_id IN (?, ?)",
            [
                orgs_p,
                mint_reference_id("organization", "sam", contested_uei),
                mint_reference_id("organization", "sam", held_uei),
            ],
        ).fetchone()[0] == 0
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE source_system = 'sam' AND source_identifier IN (?, ?)",
            [ids_p, contested_uei, held_uei],
        ).fetchone()[0] == 0
        # Both the contested entity_obs AND competing id_claim are held in review_queue (not silently dropped)!
        contested_q = con.execute(
            "SELECT disposition, reason FROM read_parquet(?) "
            "WHERE left_source_system = 'sam' AND left_source_identifier = ? AND disposition = 'held'",
            [queue_p, contested_uei],
        ).fetchall()
        assert len(contested_q) == 2
        assert any("contested" in r[1] for r in contested_q)
        assert any("multi-target" in r[1] for r in contested_q)
    finally:
        con.close()


def test_p1_3c_retracted_positive_unindexed_or_double_mention_quarantined(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """P1-3(c): Retracted positive judgements still enforce endpoint existence and non-double-mention."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    pin = _make_pin(tmp_path / "pins", "p13c.json", b'{"p13c": true}\n', system="sam")
    m1 = mention_identifier("fec-connected-org", "mention alpha")
    m2 = mention_identifier("fec-connected-org", "mention beta")

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        jq = pa.Table.from_pylist(
            [
                # Retracted positive referencing an unindexed SAM UEI -> MUST quarantine!
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": target_a[2],
                    "left_source_identifier": target_a[3],
                    "right_source_system": "sam",
                    "right_source_identifier": "UN00INDEX001",
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E3",
                    "method_version": "p13c@v1",
                    "actor": "connector:p13c",
                    "created_at": datetime(2026, 11, 20, 0, 0, tzinfo=UTC),
                    "retracted_at": datetime(2026, 11, 21, 0, 0, tzinfo=UTC),
                    "rationale_or_detail": "Retracted unindexed positive.",
                    "audience": "internal_evidence_only",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:p13c@sha256:{pin.sha256}#r1",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                },
                # Retracted positive with TWO mention sides -> MUST quarantine!
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": m1,
                    "right_source_system": "org_mention",
                    "right_source_identifier": m2,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E3",
                    "method_version": "p13c@v1",
                    "actor": "connector:p13c",
                    "created_at": datetime(2026, 11, 20, 0, 0, tzinfo=UTC),
                    "retracted_at": datetime(2026, 11, 21, 0, 0, tzinfo=UTC),
                    "rationale_or_detail": "Retracted double-mention positive.",
                    "audience": "internal_evidence_only",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:p13c@sha256:{pin.sha256}#r2",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                },
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=jq,
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract, name="p13c-retracted"),),
        output_dir=tmp_path / "p13c-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )

    con = duckdb.connect(":memory:")
    try:
        jdg_p = str(res.tables_dir / "linked/entity-judgements.parquet")
        q_p = str(res.tables_dir / "linked/review-queue.parquet")
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE actor = 'connector:p13c'",
            [jdg_p],
        ).fetchone()[0] == 0
        held = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE method_version = 'p13c@v1' AND disposition = 'held'",
            [q_p],
        ).fetchone()[0]
        assert held == 2
    finally:
        con.close()


def test_p1_4_noncurrent_status_and_blank_role_or_kind_refused(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """P1-4: entity_obs.status must be in CURRENT_STATUSES and role_or_kind must be non-blank."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    pin = _make_pin(tmp_path / "pins", "p14.json", b'{"p14": true}\n', system="sam")

    def _obs(status: str, role_or_kind: str) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=pa.Table.from_pylist(
                [
                    {
                        "obs_key": "obs-p14",
                        "entity_kind": "organization",
                        "anchor_system": "sam",
                        "anchor_identifier": "P14S1T2A3T4U",
                        "canonical_name": "P14 Org",
                        "normalized_name": "p14 org",
                        "role_or_kind": role_or_kind,
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": "VA",
                        "country": "US",
                        "birth_year": None,
                        "status": status,
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin.sha256,
                        "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#1",
                    }
                ],
                schema=ENTITY_OBS_SCHEMA,
            ),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    for bad_status in ("merged", "split", "withdrawn", "duplicate"):
        with pytest.raises(ConnectorEngineError, match="non-current status"):
            run_connectors(
                base,
                (_CustomConnector(output_fn=lambda _ctx, st=bad_status: _obs(st, "sam_registrant"), mint_tier="tier2_ref"),),
                output_dir=tmp_path / f"fail-st-{bad_status}",
                ledger=ledger,
                options=EngineOptions(as_of=AS_OF),
            )

    with pytest.raises(ConnectorEngineError, match="role_or_kind"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=lambda _ctx: _obs("active", "   "), mint_tier="tier2_ref"),),
            output_dir=tmp_path / "fail-blank-role",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )


def test_p2_1_and_p2_2_hardening_options_locators_dedup_mentions_and_rulings(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """P2-1 & P2-2: bool/date strictness, scheme-stripped locators, deduped mention edge_count, and rulings validation."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    fec_cmte = frozen_fixture_env["fec_cmtes"][0]
    pin = _make_pin(tmp_path / "pins", "p22.json", b'{"p22": true}\n', system="sam")

    # P2-1: Reject datetime passed as as_of and non-bool boolean flags.
    with pytest.raises(ConnectorEngineError, match="datetime.date"):
        EngineOptions(as_of=datetime(2026, 11, 22, 0, 0, tzinfo=UTC))  # type: ignore[arg-type]
    with pytest.raises(ConnectorEngineError, match="must be a bool"):
        EngineOptions(as_of=AS_OF, include_enclave_sources="true")  # type: ignore[arg-type]
    with pytest.raises(ConnectorEngineError, match="must be a bool"):
        EngineOptions(as_of=AS_OF, allow_tier2_mint=1)  # type: ignore[arg-type]
    with pytest.raises(ConnectorEngineError, match="must be a bool"):
        EngineOptions(as_of=AS_OF, run_precision_gate=0)  # type: ignore[arg-type]

    # P2-2(a): file:fec_receipts.parquet#1 cannot bypass statutory wall on id_claim!
    def _extract_file_bypass(_ctx: ConnectorContext) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=pa.Table.from_pylist(
                [
                    {
                        "entity_kind": "organization",
                        "anchor_system": target_a[2],
                        "anchor_identifier": target_a[3],
                        "source_system": "lei",
                        "source_identifier": "54930011223344556677",
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": "p22@v1",
                        "source_sha256": pin.sha256,
                        "evidence_locator": "file:fec_receipts.parquet#1",
                    }
                ],
                schema=ID_CLAIM_SCHEMA,
            ),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    with pytest.raises(StatutoryWallViolationError, match="52 U.S.C. 30111"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_file_bypass),),
            output_dir=tmp_path / "fail-file-bypass",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    # P2-2(b): Unregistered review_queue ruling or mismatched disposition -> refused!
    def _extract_bad_ruling(ruling: str, disposition: str, proposed: str = "identifier") -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=pa.Table.from_pylist(
                [
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "sam",
                        "left_source_identifier": "Q1W2E3R4T5Y6",
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": proposed,
                        "evidence_grade": None,
                        "method_version": "p22@v1",
                        "actor": "connector:p22",
                        "created_at": datetime(2026, 11, 22, 0, 0, tzinfo=UTC),
                        "retracted_at": None,
                        "rationale_or_detail": "detail",
                        "audience": "internal_evidence_only",
                        "category": "identifier-conflict",
                        "reason": "test reason",
                        "locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#1",
                        "disposition": disposition,
                        "ruling": ruling,
                        "source_sha256": pin.sha256,
                    }
                ],
                schema=JUDGEMENT_OR_QUEUE_SCHEMA,
            ),
            source_pins=(pin,),
        )

    with pytest.raises(ConnectorEngineError, match="unregistered ruling"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=lambda _ctx: _extract_bad_ruling("not-a-real-ruling", "held")),),
            output_dir=tmp_path / "fail-unreg-ruling",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )
    with pytest.raises(ConnectorEngineError, match="ruling/disposition mismatch"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=lambda _ctx: _extract_bad_ruling("e3-s13-held", "closed")),),
            output_dir=tmp_path / "fail-disp-mismatch",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )
    with pytest.raises(ConnectorEngineError, match="missing required fields"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=lambda _ctx: _extract_bad_ruling("e3-s13-held", "held", proposed="   ")),),
            output_dir=tmp_path / "fail-blank-prop",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    # P2-2(c): Duplicate rel_claim rows for the same (relationship_key, asserted_by, valid_from)
    # MUST NOT double-count source/relationship-mentions.edge_count!
    dup_mention_text = "DEDUPED MENTION ORG"
    dup_mention_id = mention_identifier("fec-connected-org", normalize_name(dup_mention_text))

    def _extract_dup_rel(_ctx: ConnectorContext) -> ConnectorOutput:
        row = {
            "relationship_type": "connected_organization",
            "subject_kind": "organization",
            "subject_system": "fec_committee",
            "subject_identifier": fec_cmte[2],
            "subject_mention_text": None,
            "object_kind": "organization",
            "object_system": "org_mention",
            "object_identifier": dup_mention_id,
            "object_mention_text": dup_mention_text,
            "valid_from": date(2025, 1, 1),
            "valid_through": None,
            "validity_basis": "cycle",
            "first_observed_on": None,
            "last_observed_on": None,
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "fec:committee-master",
            "method_version": "p22@v1",
            "evidence_locator": f"spicy-regs:fec_committee_history@sha256:{pin.sha256}#dup1",
            "assertion_basis": "publisher_stated_name_endpoint",
            "audience": "internal_evidence_only",
            "source_sha256": pin.sha256,
        }
        row2 = {**row, "evidence_locator": f"spicy-regs:fec_committee_history@sha256:{pin.sha256}#dup2"}
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=pa.Table.from_pylist([row, row2], schema=REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract_dup_rel, name="p22-dedup-mentions"),),
        output_dir=tmp_path / "ok-dedup-mentions",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )
    con = duckdb.connect(":memory:")
    try:
        edge_cnt = con.execute(
            "SELECT edge_count FROM read_parquet(?) WHERE mention_identifier = ?",
            [str(res.tables_dir / "source/relationship-mentions.parquet"), dup_mention_id],
        ).fetchone()[0]
        assert edge_cnt == 1, f"Expected deduplicated edge_count=1, got {edge_cnt}"
    finally:
        con.close()

    # P2-2(d): Pinning an IRS EO BMF bulk roster system is refused!
    irs_pin = _make_pin(tmp_path / "pins", "irs-bulk.parquet", b"not-allowed\n", system="irs-eo-bmf")
    with pytest.raises(StatutoryWallViolationError, match="IRS EO BMF bulk roster"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=lambda _ctx: empty_connector_output((irs_pin,))),),
            output_dir=tmp_path / "fail-irs-pin",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )


def test_statutory_wall_locator_fragment_digits_no_false_positive(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Real-corpus regression (seed-v69): '#owner_cik=0001188727' fragment must not trip '%8872%',
    while forbidden Form 8872 tables/paths remain strictly refused."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    pin = _make_pin(tmp_path / "pins", "rl4.parquet", b"rl4-ok\n", system="sec")

    def _extract_ok_fragment(_ctx: ConnectorContext) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=pa.Table.from_pylist(
                [
                    {
                        "entity_kind": "organization",
                        "anchor_system": target_a[2],
                        "anchor_identifier": target_a[3],
                        "source_system": "lei",
                        "source_identifier": "54930011223344556677",
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": "rl4-frag@v1",
                        "source_sha256": pin.sha256,
                        "evidence_locator": "rl4_standing_role_edges.parquet#owner_cik=0001188727;audience_ruling=owner-sec-section16-officers-directors@2026-12-23",
                    }
                ],
                schema=ID_CLAIM_SCHEMA,
            ),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract_ok_fragment, name="rl4-frag-ok"),),
        output_dir=tmp_path / "ok-frag-8872",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )
    assert (res.tables_dir / "linked/entity-identifiers.parquet").is_file()

    # All 4 statutory-wall bypass locator shapes MUST still be refused fail-closed!
    for idx, (bad_loc, expected_match) in enumerate(
        (
            ("file:/data/irs527_form8872/part-0.parquet#row=1", "52 U.S.C. 30111"),
            ("https://user@host/fec_receipts.parquet#1", "52 U.S.C. 30111"),
            ("dir@v1/fec_receipts.parquet#1", "52 U.S.C. 30111"),
            ("/data/fec_receipts/part-0.parquet#1", "52 U.S.C. 30111"),
            ("https://host/api?table=fec_receipts#1", "52 U.S.C. 30111"),
            ("https://host/api?source=house_disclosure#1", "5 U.S.C. 13107"),
        ),
        start=1,
    ):
        def _make_bad_extract(locator_str: str) -> Any:
            def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
                return ConnectorOutput(
                    entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
                    id_claim=pa.Table.from_pylist(
                        [
                            {
                                "entity_kind": "organization",
                                "anchor_system": target_a[2],
                                "anchor_identifier": target_a[3],
                                "source_system": "lei",
                                "source_identifier": "54930011223344556677",
                                "is_primary": False,
                                "valid_from": None,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E2",
                                "method_version": "badloc@v1",
                                "source_sha256": pin.sha256,
                                "evidence_locator": locator_str,
                            }
                        ],
                        schema=ID_CLAIM_SCHEMA,
                    ),
                    rel_claim=REL_CLAIM_SCHEMA.empty_table(),
                    label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
                    judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
                    source_pins=(pin,),
                )
            return _extract

        with pytest.raises(StatutoryWallViolationError, match=expected_match):
            run_connectors(
                base,
                (_CustomConnector(output_fn=_make_bad_extract(bad_loc), name=f"bad-loc-{idx}"),),
                output_dir=tmp_path / f"fail-bad-loc-{idx}",
                ledger=ledger,
                options=EngineOptions(as_of=AS_OF),
            )


def test_cross_connector_org_kind_dedup_and_trust_conflict_refusal(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Real-corpus regression (seed-v69): shared tier2 org observed by sam_excl and usaspending-raw-parents
    with identical mint_tier & canonical_name deduplicates deterministically (preferring regulatory org_kind),
    while mint_tier/canonical_name/sec_reporting_trust conflicts still refuse fail-closed."""
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    pin = _make_pin(tmp_path / "pins", "shared_uei.json", b'{"uei": "W37AA8ZG6TN8"}\n', system="sam")

    def _obs_row(obs_key: str, role_or_kind: str, canonical_name: str = "TARGET CORPORATION") -> dict[str, Any]:
        return {
            "obs_key": obs_key,
            "entity_kind": "organization",
            "anchor_system": "sam",
            "anchor_identifier": "W37AA8ZG6TN8",
            "canonical_name": canonical_name,
            "normalized_name": "target",
            "role_or_kind": role_or_kind,
            "parent_anchor_system": None,
            "parent_anchor_identifier": None,
            "state": "MN",
            "country": "US",
            "birth_year": None,
            "status": "active",
            "audience": "publishable",
            "mint_tier": "tier2_ref",
            "source_sha256": pin.sha256,
            "evidence_locator": f"spicy-regs:sam_exclusion_observations@sha256:{pin.sha256}#{obs_key}",
        }

    c_sam = _CustomConnector(
        name="sam-excl-dup",
        mint_tier="tier2_ref",
        output_fn=lambda _ctx: ConnectorOutput(
            entity_obs=pa.Table.from_pylist([_obs_row("obs-sam", "excluded_organization")], schema=ENTITY_OBS_SCHEMA),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        ),
    )
    c_usa = _CustomConnector(
        name="usaspending-dup",
        mint_tier="tier2_ref",
        output_fn=lambda _ctx: ConnectorOutput(
            entity_obs=pa.Table.from_pylist(
                [_obs_row("obs-usa", "usaspending_parent_unregistered")], schema=ENTITY_OBS_SCHEMA
            ),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        ),
    )
    res = run_connectors(
        base,
        (c_usa, c_sam),
        output_dir=tmp_path / "ok-shared-org-kind",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )
    con = duckdb.connect(":memory:")
    try:
        kind = con.execute(
            "SELECT o.org_kind FROM read_parquet(?) o JOIN read_parquet(?) i ON i.org_id = o.org_id "
            "WHERE i.source_system = 'sam' AND i.source_identifier = 'W37AA8ZG6TN8'",
            [str(res.tables_dir / "linked/organizations.parquet"), str(res.tables_dir / "linked/entity-identifiers.parquet")],
        ).fetchone()[0]
        assert kind == "excluded_organization"
    finally:
        con.close()

    # sec_reporting_trust disagreement MUST still refuse fail-closed.
    c_trust = _CustomConnector(
        name="trust-conflict",
        mint_tier="tier2_ref",
        output_fn=lambda _ctx: ConnectorOutput(
            entity_obs=pa.Table.from_pylist([_obs_row("obs-trust", "sec_reporting_trust")], schema=ENTITY_OBS_SCHEMA),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        ),
    )
    with pytest.raises(ConnectorEngineError, match="Conflicting entity_obs definitions"):
        run_connectors(
            base,
            (c_sam, c_trust),
            output_dir=tmp_path / "fail-trust-conflict",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    # Effective-audience disagreement (internal_evidence_only or enclave_only vs publishable) MUST refuse fail-closed!
    c_internal = _CustomConnector(
        name="internal-org-obs",
        mint_tier="tier2_ref",
        output_fn=lambda _ctx: ConnectorOutput(
            entity_obs=pa.Table.from_pylist(
                [{**_obs_row("obs-int", "usaspending_parent_unregistered"), "audience": "internal_evidence_only"}],
                schema=ENTITY_OBS_SCHEMA,
            ),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        ),
    )
    with pytest.raises(ConnectorEngineError, match="Conflicting entity_obs definitions"):
        run_connectors(
            base,
            (c_sam, c_internal),
            output_dir=tmp_path / "fail-audience-conflict",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )

    c_enclave = _CustomConnector(
        name="enclave-org-obs",
        export_tier="enclave_only",
        mint_tier="tier2_ref",
        output_fn=lambda _ctx: ConnectorOutput(
            entity_obs=pa.Table.from_pylist(
                [_obs_row("obs-enc", "usaspending_parent_unregistered")],
                schema=ENTITY_OBS_SCHEMA,
            ),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        ),
    )
    with pytest.raises(ConnectorEngineError, match="Conflicting entity_obs definitions"):
        run_connectors(
            base,
            (c_sam, c_enclave),
            output_dir=tmp_path / "fail-enclave-audience-conflict",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF, include_enclave_sources=True),
        )


def test_relationship_holds_do_not_block_entity_obs_and_quarantined_obs_labels_skip_cleanly(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Real-corpus regression: edge holds (relationship-source-conflict) do not block entity_obs
    minting (while still blocking cross-entity id_claim merges), and labels attached to a legitimately
    identity-held entity_obs skip cleanly rather than raising unresolved-anchor errors.
    """
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    target_a = frozen_fixture_env["pub_orgs"][0]
    pin = _make_pin(tmp_path / "pins", "rel-hold-obs.json", b'{"rel_hold": true}\n', system="sam")
    rel_held_uei = "R1E2L3H4E5L6"
    id_held_uei = "I1D2H3E4L5D6"

    def _extract(_ctx: ConnectorContext) -> ConnectorOutput:
        obs = pa.Table.from_pylist(
            [
                {
                    "obs_key": "obs-rel-held",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": rel_held_uei,
                    "canonical_name": "TARGET EDGE HELD CORP",
                    "normalized_name": "target edge held corp",
                    "role_or_kind": "excluded_organization",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "MN",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:sam_exclusion_observations@sha256:{pin.sha256}#rel",
                },
                {
                    "obs_key": "obs-id-held",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": id_held_uei,
                    "canonical_name": "IDENTITY HELD CORP",
                    "normalized_name": "identity held corp",
                    "role_or_kind": "excluded_organization",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "VA",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:sam_exclusion_observations@sha256:{pin.sha256}#id",
                },
            ],
            schema=ENTITY_OBS_SCHEMA,
        )
        # Companion label_claims for both anchors.
        lbl = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": rel_held_uei,
                    "label_kind": "alias",
                    "label": "TARGET EDGE HELD ALIAS",
                    "tenure": 0,
                    "valid_from": None,
                    "valid_through": None,
                    "source_sha256": pin.sha256,
                },
                {
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": id_held_uei,
                    "label_kind": "alias",
                    "label": "IDENTITY HELD ALIAS",
                    "tenure": 0,
                    "valid_from": None,
                    "valid_through": None,
                    "source_sha256": pin.sha256,
                },
            ],
            schema=LABEL_CLAIM_SCHEMA,
        )
        # Attempt to auto-merge rel_held_uei onto target_a via id_claim AND positive judgement MUST
        # BOTH be quarantined under relationship-source-conflict (`e3-s3-same-name-reconciler`) even
        # though entity_obs mints!
        id_claims = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": target_a[2],
                    "anchor_identifier": target_a[3],
                    "source_system": "sam",
                    "source_identifier": rel_held_uei,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                    "evidence_grade": "E3",
                    "method_version": "rl5-merge-attempt@v1",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:rl5@sha256:{pin.sha256}#idclaim",
                }
            ],
            schema=ID_CLAIM_SCHEMA,
        )
        jq = pa.Table.from_pylist(
            [
                {
                    "record_kind": "judgement",
                    "entity_kind": "organization",
                    "left_source_system": target_a[2],
                    "left_source_identifier": target_a[3],
                    "right_source_system": "sam",
                    "right_source_identifier": rel_held_uei,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E3",
                    "method_version": "rl5-pos-attempt@v1",
                    "actor": "connector:rl5",
                    "created_at": datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "Attempted auto-merge across held same-name pair",
                    "audience": "publishable",
                    "category": None,
                    "reason": None,
                    "locator": f"spicy-regs:rl5@sha256:{pin.sha256}#pos",
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin.sha256,
                },
                {
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": target_a[3],
                    "right_source_system": "sam",
                    "right_source_identifier": rel_held_uei,
                    "verdict_or_proposed": "hold",
                    "evidence_grade": None,
                    "method_version": "rl5-test@v1",
                    "actor": "connector:rl5",
                    "created_at": datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "[held-same-name] parent edge conflict",
                    "audience": "internal_evidence_only",
                    "category": "relationship-source-conflict",
                    "reason": "same-name parent edge held",
                    "locator": f"spicy-regs:rl5@sha256:{pin.sha256}#1",
                    "disposition": "held",
                    "ruling": "e3-s3-same-name-reconciler",
                    "source_sha256": pin.sha256,
                },
                {
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": id_held_uei,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "relationship",
                    "evidence_grade": None,
                    "method_version": "id-test@v1",
                    "actor": "connector:id",
                    "created_at": datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "identity hold on UEI (proposed='relationship' MUST NOT bypass!)",
                    "audience": "internal_evidence_only",
                    "category": "identifier-conflict",
                    "reason": "existing identity conflict",
                    "locator": f"spicy-regs:id@sha256:{pin.sha256}#2",
                    "disposition": "held",
                    "ruling": "e3-s13-held",
                    "source_sha256": pin.sha256,
                },
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=obs,
            id_claim=id_claims,
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=lbl,
            judgement_or_queue=jq,
            source_pins=(pin,),
        )

    res = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract, name="rel-hold-obs-test", mint_tier="tier2_ref"),),
        output_dir=tmp_path / "rel-hold-obs-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )
    con = duckdb.connect(":memory:")
    try:
        orgs_p = str(res.tables_dir / "linked/organizations.parquet")
        ids_p = str(res.tables_dir / "linked/entity-identifiers.parquet")
        lbls_p = str(res.tables_dir / "linked/entity-labels.parquet")
        jdgs_p = str(res.tables_dir / "linked/entity-judgements.parquet")
        rq_p = str(res.tables_dir / "linked/review-queue.parquet")
        rel_id = mint_reference_id("organization", "sam", rel_held_uei)
        id_id = mint_reference_id("organization", "sam", id_held_uei)
        # Note: rel_held_uei was BOTH observed AND targeted by a competing id_claim onto target_a,
        # so P1-3(b) quarantines BOTH the contested obs & id_claim + positive judgement under held queue!
        # Let's also verify a clean rel_held_uei WITHOUT competing id_claim mints while positive judgement quarantines.
        assert con.execute("SELECT COUNT(*) FROM read_parquet(?) WHERE org_id = ?", [orgs_p, id_id]).fetchone()[0] == 0
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE label = 'IDENTITY HELD ALIAS'", [lbls_p]
        ).fetchone()[0] == 0
        # Cross-entity id_claim onto target_a MUST NOT land!
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE source_system = 'sam' AND source_identifier = ? AND org_id = ?",
            [ids_p, rel_held_uei, target_a[0]],
        ).fetchone()[0] == 0
        # Positive judgement across held same-name pair MUST NOT land and MUST be quarantined!
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE method_version = 'rl5-pos-attempt@v1'", [jdgs_p]
        ).fetchone()[0] == 0
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE method_version = 'rl5-pos-attempt@v1' AND disposition = 'held'",
            [rq_p],
        ).fetchone()[0] == 1
        assert con.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE method_version = 'rl5-merge-attempt@v1' AND disposition = 'held'",
            [rq_p],
        ).fetchone()[0] == 1
    finally:
        con.close()

    # Clean companion check: rel_held_uei WITH relationship-source-conflict (and NO competing id_claim)
    # mints its own ref_org + label cleanly while positive judgement across the held pair still quarantines!
    def _extract_rel_only(_ctx: ConnectorContext) -> ConnectorOutput:
        obs2 = pa.Table.from_pylist(
            [
                {
                    "obs_key": "obs-rel-held",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": rel_held_uei,
                    "canonical_name": "TARGET EDGE HELD CORP",
                    "normalized_name": "target edge held corp",
                    "role_or_kind": "excluded_organization",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "MN",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"spicy-regs:sam_exclusion_observations@sha256:{pin.sha256}#rel2",
                }
            ],
            schema=ENTITY_OBS_SCHEMA,
        )
        lbl2 = pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": rel_held_uei,
                    "label_kind": "alias",
                    "label": "TARGET EDGE HELD ALIAS",
                    "tenure": 0,
                    "valid_from": None,
                    "valid_through": None,
                    "source_sha256": pin.sha256,
                }
            ],
            schema=LABEL_CLAIM_SCHEMA,
        )
        jq2 = pa.Table.from_pylist(
            [
                {
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": target_a[3],
                    "right_source_system": "sam",
                    "right_source_identifier": rel_held_uei,
                    "verdict_or_proposed": "hold",
                    "evidence_grade": None,
                    "method_version": "rl5-test@v1",
                    "actor": "connector:rl5",
                    "created_at": datetime(2026, 12, 23, 0, 0, tzinfo=UTC),
                    "retracted_at": None,
                    "rationale_or_detail": "[held-same-name] parent edge conflict",
                    "audience": "internal_evidence_only",
                    "category": "relationship-source-conflict",
                    "reason": "same-name parent edge held",
                    "locator": f"spicy-regs:rl5@sha256:{pin.sha256}#1",
                    "disposition": "held",
                    "ruling": "e3-s3-same-name-reconciler",
                    "source_sha256": pin.sha256,
                }
            ],
            schema=JUDGEMENT_OR_QUEUE_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=obs2,
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=lbl2,
            judgement_or_queue=jq2,
            source_pins=(pin,),
        )

    res2 = run_connectors(
        base,
        (_CustomConnector(output_fn=_extract_rel_only, name="rel-hold-clean-mint", mint_tier="tier2_ref"),),
        output_dir=tmp_path / "rel-hold-clean-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )
    con2 = duckdb.connect(":memory:")
    try:
        rel_id = mint_reference_id("organization", "sam", rel_held_uei)
        assert con2.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE org_id = ?",
            [str(res2.tables_dir / "linked/organizations.parquet"), rel_id],
        ).fetchone()[0] == 1
        assert con2.execute(
            "SELECT COUNT(*) FROM read_parquet(?) WHERE entity_id = ? AND label = 'TARGET EDGE HELD ALIAS'",
            [str(res2.tables_dir / "linked/entity-labels.parquet"), rel_id],
        ).fetchone()[0] == 1
    finally:
        con2.close()

    # Truly dangling label_claim (never in base, never in obs_blocked_new) MUST still fail closed!
    def _extract_dangling(_ctx: ConnectorContext) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=pa.Table.from_pylist(
                [
                    {
                        "entity_kind": "organization",
                        "anchor_system": "sam",
                        "anchor_identifier": "N0E1V2E3R4S5",
                        "label_kind": "alias",
                        "label": "DANGLING LABEL",
                        "tenure": 0,
                        "valid_from": None,
                        "valid_through": None,
                        "source_sha256": pin.sha256,
                    }
                ],
                schema=LABEL_CLAIM_SCHEMA,
            ),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    with pytest.raises(ConnectorEngineError, match="label_claim row\\(s\\) reference an unresolved anchor"):
        run_connectors(
            base,
            (_CustomConnector(output_fn=_extract_dangling, name="dangling-lbl-test", mint_tier="tier2_ref"),),
            output_dir=tmp_path / "dangling-lbl-out",
            ledger=ledger,
            options=EngineOptions(as_of=AS_OF),
        )


def test_base_internal_relationship_promotes_when_connector_anchors_both_endpoints(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Real-corpus regression (seed-v69): when an existing base_relationships row was
    internal_evidence_only because an endpoint org was unminted, a public_clean connector
    minting the endpoint and re-emitting the same (relationship_key, asserted_by, valid_from)
    with audience='publishable' promotes the base row to publishable without duplicating it.
    """
    base = frozen_fixture_env["base"]
    ledger = load_ledger(frozen_fixture_env["ledger_tail"])
    sam_child = frozen_fixture_env["sam_pub_orgs"][0]
    pin = _make_pin(tmp_path / "pins", "rel-promo.json", b'{"promo": true}\n', system="sam")
    new_parent_uei = "P1R2O3M4O5U6"

    # First pass: emit the edge WITHOUT minting new_parent_uei -> lands as internal_evidence_only.
    def _edge_row(audience: str, loc: str) -> dict[str, Any]:
        return {
            "relationship_type": "ultimate_parent",
            "subject_kind": "organization",
            "subject_system": "sam",
            "subject_identifier": sam_child[3],
            "subject_mention_text": None,
            "object_kind": "organization",
            "object_system": "sam",
            "object_identifier": new_parent_uei,
            "object_mention_text": None,
            "valid_from": date(2025, 1, 1),
            "valid_through": None,
            "validity_basis": "snapshot",
            "first_observed_on": date(2025, 1, 1),
            "last_observed_on": date(2025, 1, 1),
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "usaspending:recipient-profile",
            "method_version": "promo-test@v1",
            "evidence_locator": loc,
            "assertion_basis": "publisher_stated",
            "audience": audience,
            "source_sha256": pin.sha256,
        }

    # Verify by mutating a copy of base_relationships? Easier: run a single pass with an internal
    # base relationship? Use an existing internal_evidence_only ultimate_parent OR construct a fresh
    # snapshot from pass 1! Even cleaner: verify directly against a 1-row internal base copy!
    import dataclasses
    import shutil
    snap_copy = tmp_path / "base-with-internal-rel"
    shutil.copytree(base.snapshot_dir, snap_copy)
    base_rel_p = snap_copy / "tables/linked/entity-relationships.parquet"
    orig_rel = pq.read_table(base_rel_p)
    rkey = f"sam:{sam_child[3]}|ultimate_parent|sam:{new_parent_uei}"
    extra_row = pa.Table.from_pylist(
        [
            {
                "relationship_id": "rel-deadbeef00001234",
                "relationship_key": rkey,
                "relationship_type": "ultimate_parent",
                "subject_kind": "organization",
                "subject_system": "sam",
                "subject_identifier": sam_child[3],
                "object_kind": "organization",
                "object_system": "sam",
                "object_identifier": new_parent_uei,
                "valid_from": date(2025, 1, 1),
                "valid_through": None,
                "validity_basis": "snapshot",
                "first_observed_on": date(2025, 1, 1),
                "last_observed_on": date(2025, 1, 1),
                "observation_count": 1,
                "role_detail": None,
                "asserted_by": "usaspending:recipient-profile",
                "method_version": "seed-v68@v1",
                "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#old",
                "assertion_basis": "publisher_stated",
                "audience": "internal_evidence_only",
                "source_sha256": pin.sha256,
            }
        ],
        schema=orig_rel.schema,
    )
    pq.write_table(pa.concat_tables([orig_rel, extra_row]), base_rel_p)
    patched_tables = dict(base.tables)
    patched_tables["linked/entity-relationships"] = base_rel_p
    patched_base = dataclasses.replace(base, tables=patched_tables)

    def _extract_promote(_ctx: ConnectorContext) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=pa.Table.from_pylist(
                [
                    {
                        "obs_key": "obs-parent",
                        "entity_kind": "organization",
                        "anchor_system": "sam",
                        "anchor_identifier": new_parent_uei,
                        "canonical_name": "NEWLY MINTED PARENT CORP",
                        "normalized_name": "newly minted parent corp",
                        "role_or_kind": "usaspending_parent_unregistered",
                        "parent_anchor_system": None,
                        "parent_anchor_identifier": None,
                        "state": "VA",
                        "country": "US",
                        "birth_year": None,
                        "status": "active",
                        "audience": "publishable",
                        "mint_tier": "tier2_ref",
                        "source_sha256": pin.sha256,
                        "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#obs",
                    }
                ],
                schema=ENTITY_OBS_SCHEMA,
            ),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=pa.Table.from_pylist(
                [_edge_row("publishable", f"usaspending:recipient_profile@sha256:{pin.sha256}#new")],
                schema=REL_CLAIM_SCHEMA,
            ),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    res = run_connectors(
        patched_base,
        (_CustomConnector(output_fn=_extract_promote, name="rel-promo-test", mint_tier="tier2_ref"),),
        output_dir=tmp_path / "rel-promo-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF),
    )
    con = duckdb.connect(":memory:")
    try:
        rows = con.execute(
            "SELECT relationship_id, audience, evidence_locator FROM read_parquet(?) WHERE relationship_key = ?",
            [str(res.tables_dir / "linked/entity-relationships.parquet"), rkey],
        ).fetchall()
        assert len(rows) == 1, f"Expected 1 promoted row (no duplicate!), got {rows}"
        assert rows[0][0] == "rel-deadbeef00001234"
        assert rows[0][1] == "publishable"
        assert rows[0][2].endswith("#new")
    finally:
        con.close()

    # Negative controls (Finding 8.4): sec_person ten_percent_owner_of, enclave_only, disputed_hearing_target,
    # and insider_other_role_of base edges MUST NEVER promote to publishable even when BOTH endpoints are publishable!
    from spicyentities.guards import DISPUTED_HEARING_UEIS

    disputed_uei = sorted(DISPUTED_HEARING_UEIS)[0]
    neg_sec_issuer = "0000111222"
    neg_sec_owner_org = "0000333444"
    neg_sec_person = "0000905631"
    neg_witness_key = "abcdef0123456789"
    neg_snap = tmp_path / "base-with-neg-rels"
    shutil.copytree(base.snapshot_dir, neg_snap)
    neg_rel_p = neg_snap / "tables/linked/entity-relationships.parquet"
    neg_orig_rel = pq.read_table(neg_rel_p)
    neg_rows = [
        {
            "relationship_id": "rel-neg0000000000001",
            "relationship_key": f"sec_person:{neg_sec_person}|ten_percent_owner_of|sec:{neg_sec_issuer}",
            "relationship_type": "ten_percent_owner_of",
            "subject_kind": "person",
            "subject_system": "sec_person",
            "subject_identifier": neg_sec_person,
            "object_kind": "organization",
            "object_system": "sec",
            "object_identifier": neg_sec_issuer,
            "valid_from": date(2025, 1, 1),
            "valid_through": None,
            "validity_basis": "observed_span",
            "first_observed_on": date(2025, 1, 1),
            "last_observed_on": date(2025, 1, 1),
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "sec:forms345",
            "method_version": "seed-v68@v1",
            "evidence_locator": f"sec-dera:insider_transactions_form345@sha256:{pin.sha256}#10pct",
            "assertion_basis": "publisher_stated",
            "audience": "internal_evidence_only",
            "source_sha256": pin.sha256,
        },
        {
            "relationship_id": "rel-neg0000000000002",
            "relationship_key": f"sec:{neg_sec_owner_org}|insider_other_role_of|sec:{neg_sec_issuer}",
            "relationship_type": "insider_other_role_of",
            "subject_kind": "organization",
            "subject_system": "sec",
            "subject_identifier": neg_sec_owner_org,
            "object_kind": "organization",
            "object_system": "sec",
            "object_identifier": neg_sec_issuer,
            "valid_from": date(2025, 1, 1),
            "valid_through": None,
            "validity_basis": "observed_span",
            "first_observed_on": date(2025, 1, 1),
            "last_observed_on": date(2025, 1, 1),
            "observation_count": 1,
            "role_detail": "Other",
            "asserted_by": "sec:forms345",
            "method_version": "seed-v68@v1",
            "evidence_locator": f"sec-dera:insider_transactions_form345@sha256:{pin.sha256}#other",
            "assertion_basis": "publisher_stated",
            "audience": "internal_evidence_only",
            "source_sha256": pin.sha256,
        },
        {
            "relationship_id": "rel-neg0000000000003",
            "relationship_key": f"ct_witness_appearance:{neg_witness_key}|testified_representing|sam:{disputed_uei}",
            "relationship_type": "testified_representing",
            "subject_kind": "person",
            "subject_system": "ct_witness_appearance",
            "subject_identifier": neg_witness_key,
            "object_kind": "organization",
            "object_system": "sam",
            "object_identifier": disputed_uei,
            "valid_from": date(2025, 1, 1),
            "valid_through": None,
            "validity_basis": "stated",
            "first_observed_on": date(2025, 1, 1),
            "last_observed_on": date(2025, 1, 1),
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "usaspending:recipient-profile",
            "method_version": "seed-v68@v1",
            "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#disp",
            "assertion_basis": "publisher_stated",
            "audience": "internal_evidence_only",
            "source_sha256": pin.sha256,
        },
        {
            "relationship_id": "rel-neg0000000000004",
            "relationship_key": f"sam:{sam_child[3]}|ultimate_parent|sam:{new_parent_uei}",
            "relationship_type": "ultimate_parent",
            "subject_kind": "organization",
            "subject_system": "sam",
            "subject_identifier": sam_child[3],
            "object_kind": "organization",
            "object_system": "sam",
            "object_identifier": new_parent_uei,
            "valid_from": date(2025, 2, 1),
            "valid_through": None,
            "validity_basis": "snapshot",
            "first_observed_on": date(2025, 2, 1),
            "last_observed_on": date(2025, 2, 1),
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "usaspending:recipient-profile",
            "method_version": "seed-v68@v1",
            "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#enc",
            "assertion_basis": "publisher_stated",
            "audience": "internal_evidence_only",
            "source_sha256": pin.sha256,
        },
    ]
    pq.write_table(pa.concat_tables([neg_orig_rel, pa.Table.from_pylist(neg_rows, schema=neg_orig_rel.schema)]), neg_rel_p)
    neg_tables = dict(base.tables)
    neg_tables["linked/entity-relationships"] = neg_rel_p
    neg_base = dataclasses.replace(base, tables=neg_tables)

    def _extract_neg_public(_ctx: ConnectorContext) -> ConnectorOutput:
        obs_neg = pa.Table.from_pylist(
            [
                {
                    "obs_key": "obs-p",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": new_parent_uei,
                    "canonical_name": "NEWLY MINTED PARENT CORP",
                    "normalized_name": "newly minted parent corp",
                    "role_or_kind": "usaspending_parent_unregistered",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "VA",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#obs-p",
                },
                {
                    "obs_key": "obs-d",
                    "entity_kind": "organization",
                    "anchor_system": "sam",
                    "anchor_identifier": disputed_uei,
                    "canonical_name": "DISPUTED HEARING ORG",
                    "normalized_name": "disputed hearing org",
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
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#obs-d",
                },
                {
                    "obs_key": "obs-sec-iss",
                    "entity_kind": "organization",
                    "anchor_system": "sec",
                    "anchor_identifier": neg_sec_issuer,
                    "canonical_name": "NEG SEC ISSUER CORP",
                    "normalized_name": "neg sec issuer corp",
                    "role_or_kind": "sec_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "DE",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"sec-dera:rl4@sha256:{pin.sha256}#obs-iss",
                },
                {
                    "obs_key": "obs-sec-own",
                    "entity_kind": "organization",
                    "anchor_system": "sec",
                    "anchor_identifier": neg_sec_owner_org,
                    "canonical_name": "NEG SEC OWNER CORP",
                    "normalized_name": "neg sec owner corp",
                    "role_or_kind": "sec_registrant",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": "DE",
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"sec-dera:rl4@sha256:{pin.sha256}#obs-own",
                },
                {
                    "obs_key": "obs-sec-per",
                    "entity_kind": "person",
                    "anchor_system": "sec_person",
                    "anchor_identifier": neg_sec_person,
                    "canonical_name": "PUBLIC SEC INSIDER",
                    "normalized_name": "public sec insider",
                    "role_or_kind": "sec_insider",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"sec-dera:rl4@sha256:{pin.sha256}#obs-per",
                },
                {
                    "obs_key": "obs-wit",
                    "entity_kind": "person",
                    "anchor_system": "ct_witness_appearance",
                    "anchor_identifier": neg_witness_key,
                    "canonical_name": "PUBLIC WITNESS PERSON",
                    "normalized_name": "public witness person",
                    "role_or_kind": "hearing_witness",
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": pin.sha256,
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#obs-wit",
                },
            ],
            schema=ENTITY_OBS_SCHEMA,
        )
        rels_neg = pa.Table.from_pylist(
            [
                {
                    "relationship_type": "ten_percent_owner_of",
                    "subject_kind": "person",
                    "subject_system": "sec_person",
                    "subject_identifier": neg_sec_person,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "sec",
                    "object_identifier": neg_sec_issuer,
                    "object_mention_text": None,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "observed_span",
                    "first_observed_on": date(2025, 1, 1),
                    "last_observed_on": date(2025, 1, 1),
                    "observation_count": 1,
                    "role_detail": None,
                    "asserted_by": "sec:forms345",
                    "method_version": "neg@v1",
                    "evidence_locator": f"sec-dera:insider_transactions_form345@sha256:{pin.sha256}#10pct-new",
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": pin.sha256,
                },
                {
                    "relationship_type": "insider_other_role_of",
                    "subject_kind": "organization",
                    "subject_system": "sec",
                    "subject_identifier": neg_sec_owner_org,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "sec",
                    "object_identifier": neg_sec_issuer,
                    "object_mention_text": None,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "observed_span",
                    "first_observed_on": date(2025, 1, 1),
                    "last_observed_on": date(2025, 1, 1),
                    "observation_count": 1,
                    "role_detail": "Other",
                    "asserted_by": "sec:forms345",
                    "method_version": "neg@v1",
                    "evidence_locator": f"sec-dera:insider_transactions_form345@sha256:{pin.sha256}#other-new",
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": pin.sha256,
                },
                {
                    "relationship_type": "testified_representing",
                    "subject_kind": "person",
                    "subject_system": "ct_witness_appearance",
                    "subject_identifier": neg_witness_key,
                    "subject_mention_text": None,
                    "object_kind": "organization",
                    "object_system": "sam",
                    "object_identifier": disputed_uei,
                    "object_mention_text": None,
                    "valid_from": date(2025, 1, 1),
                    "valid_through": None,
                    "validity_basis": "stated",
                    "first_observed_on": date(2025, 1, 1),
                    "last_observed_on": date(2025, 1, 1),
                    "observation_count": 1,
                    "role_detail": None,
                    "asserted_by": "usaspending:recipient-profile",
                    "method_version": "neg@v1",
                    "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#disp-new",
                    "assertion_basis": "publisher_stated",
                    "audience": "publishable",
                    "source_sha256": pin.sha256,
                },
            ],
            schema=REL_CLAIM_SCHEMA,
        )
        return ConnectorOutput(
            entity_obs=obs_neg,
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=rels_neg,
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    def _extract_neg_enclave(_ctx: ConnectorContext) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=pa.Table.from_pylist(
                [
                    {
                        "relationship_type": "ultimate_parent",
                        "subject_kind": "organization",
                        "subject_system": "sam",
                        "subject_identifier": sam_child[3],
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": "sam",
                        "object_identifier": new_parent_uei,
                        "object_mention_text": None,
                        "valid_from": date(2025, 2, 1),
                        "valid_through": None,
                        "validity_basis": "snapshot",
                        "first_observed_on": date(2025, 2, 1),
                        "last_observed_on": date(2025, 2, 1),
                        "observation_count": 1,
                        "role_detail": None,
                        "asserted_by": "usaspending:recipient-profile",
                        "method_version": "neg-enc@v1",
                        "evidence_locator": f"usaspending:recipient_profile@sha256:{pin.sha256}#enc-new",
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": pin.sha256,
                    }
                ],
                schema=REL_CLAIM_SCHEMA,
            ),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin,),
        )

    res_neg = run_connectors(
        neg_base,
        (
            _CustomConnector(
                output_fn=_extract_neg_public,
                name="neg-promo-pub",
                mint_tier="tier2_ref",
                identifier_systems=("sam", "sec", "sec_person", "ct_witness_appearance"),
                relationship_types=("ten_percent_owner_of", "insider_other_role_of", "testified_representing"),
            ),
            _CustomConnector(
                output_fn=_extract_neg_enclave,
                name="neg-promo-enc",
                export_tier="enclave_only",
                mint_tier="tier2_ref",
            ),
        ),
        output_dir=tmp_path / "neg-promo-out",
        ledger=ledger,
        options=EngineOptions(as_of=AS_OF, include_enclave_sources=True),
    )
    con_neg = duckdb.connect(":memory:")
    try:
        neg_auds = dict(
            con_neg.execute(
                "SELECT relationship_id, audience FROM read_parquet(?) "
                "WHERE relationship_id IN ('rel-neg0000000000001','rel-neg0000000000002','rel-neg0000000000003','rel-neg0000000000004')",
                [str(res_neg.tables_dir / "linked/entity-relationships.parquet")],
            ).fetchall()
        )
        assert neg_auds == {
            "rel-neg0000000000001": "internal_evidence_only",
            "rel-neg0000000000002": "internal_evidence_only",
            "rel-neg0000000000003": "internal_evidence_only",
            "rel-neg0000000000004": "internal_evidence_only",
        }
    finally:
        con_neg.close()


def test_build_seed_release_base_snapshot_multifile_connector_same_system_passes_ddk(
    frozen_fixture_env: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Multi-file connectors pinning multiple distinct artifacts under one (system, provenance, observedAt, scope)
    must not trigger DDK-CATALOG-007 (CATALOG-AUTHORITY-CONFLICT) during build_catalog."""
    pin_a = _make_pin(tmp_path, "faca_fy2024.json", b'{"fy":2024}', system="gsa_faca")
    pin_b = _make_pin(tmp_path, "faca_fy2025.json", b'{"fy":2025}', system="gsa_faca")
    # Duplicate pin_a verifies identical-content deduplication alongside distinct-file discrimination.
    assert pin_a.system == pin_b.system
    assert pin_a.observed_at == pin_b.observed_at
    assert pin_a.scope == pin_b.scope
    assert pin_a.sha256 != pin_b.sha256

    def _extract_multifile(_ctx: ConnectorContext) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin_a, pin_b, pin_a),
        )

    import json
    import shutil

    ledger_copy = tmp_path / "ledger"
    shutil.copytree(frozen_fixture_env["ledger_tail"].parent, ledger_copy)
    root = frozen_fixture_env["root"]

    res = build_seed_release(
        tmp_path / "cat-multifile",
        backend=_OfflineDdkBackend(),
        docspec=root / "mock-docspec",
        project_path=root / "datamap/project.ddk.json",
        base_snapshot=root / "base-snapshot",
        connectors=(
            _CustomConnector(
                output_fn=_extract_multifile,
                name="multifile-faca-test",
                mint_tier="tier2_ref",
            ),
        ),
        ledger_path=ledger_copy / "entity-ids.jsonl",
    )
    cat = json.loads((res.catalog_dir / "catalog.ddk.json").read_bytes())
    faca_sources = [
        s for s in cat["sources"]
        if (s.get("reference") or {}).get("value", {}).get("system") == "gsa_faca"
    ]
    assert len(faca_sources) == 2
    assert {s["reference"]["value"]["artifactSha256"] for s in faca_sources} == {
        pin_a.sha256,
        pin_b.sha256,
    }
    for src in faca_sources:
        assert src["reference"]["value"]["artifactSha256"] == src["content"]["value"]["sha256"]
        ref_json = json.dumps(src["reference"])
        for forbidden in ("/Use" + "rs/", "/ho" + "me/", "file://", str(tmp_path)):
            assert forbidden not in ref_json

    # Chained second incremental hop (v72 -> v73 -> v74): freeze hop-1 and rebuild with
    # re-pinned pin_a, new pin_c under gsa_faca, and a new shard under an existing base system (sam).
    snap_hop1 = tmp_path / "snap-hop1"
    freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_hop1,
        ledger_path=ledger_copy / "entity-ids.jsonl",
    )
    pin_c = _make_pin(tmp_path, "faca_fy2026.json", b'{"fy":2026}', system="gsa_faca")
    pin_sam_new = _make_pin(tmp_path, "sam_extra.json", b'{"sam":"extra"}', system="sam")

    def _extract_hop2(_ctx: ConnectorContext) -> ConnectorOutput:
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
            source_pins=(pin_a, pin_c, pin_sam_new),
        )

    res2 = build_seed_release(
        tmp_path / "cat-multifile-hop2",
        backend=_OfflineDdkBackend(),
        docspec=root / "mock-docspec",
        project_path=root / "datamap/project.ddk.json",
        base_snapshot=snap_hop1,
        connectors=(
            _CustomConnector(
                output_fn=_extract_hop2,
                name="multifile-faca-hop2-test",
                mint_tier="tier2_ref",
            ),
        ),
        ledger_path=ledger_copy / "entity-ids.jsonl",
    )
    cat2 = json.loads((res2.catalog_dir / "catalog.ddk.json").read_bytes())
    faca_sources2 = [
        s for s in cat2["sources"]
        if (s.get("reference") or {}).get("value", {}).get("system") == "gsa_faca"
    ]
    assert len(faca_sources2) == 3
    assert {s["reference"]["value"]["artifactSha256"] for s in faca_sources2} == {
        pin_a.sha256,
        pin_b.sha256,
        pin_c.sha256,
    }
    sam_sources2 = [
        s for s in cat2["sources"]
        if (s.get("reference") or {}).get("value", {}).get("system") == "sam"
    ]
    assert any(
        s["reference"]["value"].get("artifactSha256") == pin_sam_new.sha256
        for s in sam_sources2
    )



def _rerun_over_base(
    env: dict[str, Any], tmp_path: Path, *, pin: Any, relationship_type: str, asserter: str,
    carried: list[dict[str, Any]], claims: list[dict[str, Any]],
) -> tuple[int, list[dict[str, Any]]]:
    """Add edges to the base, rerun a connector that claims edges, and return the row count added and the type's rows."""
    import dataclasses

    base = env["base"]
    original = pq.read_table(base.tables["linked/entity-relationships"])
    rows = [
        {**edge, "relationship_id": f"rel-{n:016x}", "relationship_key": relationship_key(
            edge["subject_system"], edge["subject_identifier"], relationship_type,
            edge["object_system"], edge["object_identifier"])}
        for n, edge in enumerate(carried, start=1)
    ]
    patched = tmp_path / "entity-relationships.parquet"
    pq.write_table(pa.concat_tables([original, pa.Table.from_pylist(rows, schema=original.schema)]), patched)

    def extract(_ctx: ConnectorContext) -> ConnectorOutput:
        table = [{**edge, "subject_mention_text": None, "object_mention_text": None} for edge in claims]
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(), id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=pa.Table.from_pylist(table, schema=REL_CLAIM_SCHEMA),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(), source_pins=(pin,),
        )

    res = run_connectors(
        dataclasses.replace(base, tables={**base.tables, "linked/entity-relationships": patched}),
        (_CustomConnector(output_fn=extract, name="rerun", mint_tier="tier2_ref",
                          relationship_types=(relationship_type,), asserters=(asserter,)),),
        output_dir=tmp_path / "out", ledger=load_ledger(env["ledger_tail"]), options=EngineOptions(as_of=AS_OF),
    )
    merged = pq.read_table(res.tables_dir / "linked/entity-relationships.parquet")
    return merged.num_rows - original.num_rows, [
        r for r in merged.to_pylist() if r["relationship_type"] == relationship_type and r["asserted_by"] == asserter
    ]


def test_a_stated_end_closes_an_appointment_the_base_holds_open(
    frozen_fixture_env: dict[str, Any], tmp_path: Path,
) -> None:
    """A rerun connector that now knows the end replaces the base's open row. Only OPM's own newer Plum Book reopens one."""
    pin = _make_pin(tmp_path / "pins", "plum.json", b'{"plum": true}\n', system="opm_plum_appointee")
    start = date(2016, 9, 14)
    left = date(2025, 5, 8)

    def edge(who: str, end: date | None, loc: str, method: str = "opm-plum-connector@1.0") -> dict[str, Any]:
        return {
            "relationship_type": "appointed_to", "subject_kind": "person", "subject_system": "opm_plum_appointee",
            "subject_identifier": who, "object_kind": "organization", "object_system": "federal_agencies",
            "object_identifier": "library-of-congress", "valid_from": start, "valid_through": end,
            "validity_basis": "stated" if end else "snapshot", "first_observed_on": start,
            "last_observed_on": end or date(2026, 12, 24), "observation_count": 1, "role_detail": "Librarian [PAS]",
            "asserted_by": "opm:plum-book", "method_version": method,
            "evidence_locator": f"spicy-regs:opm_plum_positions@sha256:{pin.sha256}#{loc}",
            "assertion_basis": "publisher_stated", "audience": "internal_evidence_only", "source_sha256": pin.sha256,
        }

    open_id, ended_id = "plum:2026:00000000000000aa", "plum:2026:00000000000000bb"
    planned_id, moved_id = "plum:2026:00000000000000cc", "plum:2026:00000000000000dd"
    term_end = date(2030, 6, 30)
    other = "ferc-561-fed-fvra-connector@1.0"
    added, rows = _rerun_over_base(
        frozen_fixture_env, tmp_path, pin=pin, relationship_type="appointed_to", asserter="opm:plum-book",
        carried=[edge(open_id, None, "old"), edge(ended_id, left, "old"),
                 edge(planned_id, term_end, "old"), edge(moved_id, term_end, "old")],
        claims=[edge(open_id, left, "new"), edge(ended_id, None, "new", other),
                edge(planned_id, None, "new"), edge(moved_id, left, "new")],
    )
    assert added == 4
    got = {r["subject_identifier"]: r for r in rows if r["subject_identifier"].startswith("plum:2026:0")}
    assert (got[open_id]["valid_through"], got[open_id]["relationship_id"]) == (left, "rel-0000000000000001")
    assert got[open_id]["evidence_locator"].endswith("#new")
    assert got[ended_id]["valid_through"] == left and got[ended_id]["evidence_locator"].endswith("#old")
    assert (got[planned_id]["valid_through"], got[planned_id]["relationship_id"]) == (None, "rel-0000000000000003")
    assert (got[moved_id]["valid_through"], got[moved_id]["relationship_id"]) == (left, "rel-0000000000000004")


def test_a_whole_conviction_replaces_the_text_the_base_cut(
    frozen_fixture_env: dict[str, Any], tmp_path: Path,
) -> None:
    """Only the same text, now longer, replaces the base's. A different summary leaves the base's row in place."""
    pin = _make_pin(tmp_path / "pins", "conv.json", b'{"conv": true}\n', system="lobbying_conviction_disclosures")
    day = date(2010, 11, 15)

    def edge(who: str, text: str) -> dict[str, Any]:
        return {
            "relationship_type": "lobbyist_conviction_recorded", "subject_kind": "person",
            "subject_system": "lda_lobbyist", "subject_identifier": who, "object_kind": "organization",
            "object_system": "congressional_institution", "object_identifier": "us-senate", "valid_from": day,
            "valid_through": day, "validity_basis": "stated", "first_observed_on": day, "last_observed_on": day,
            "observation_count": 1, "role_detail": f"conviction_summary={text}", "asserted_by": "lda:conviction-records",
            "method_version": "lda-lobbying-targets@1.0",
            "evidence_locator": f"spicy-regs:lobbying_conviction_disclosures@sha256:{pin.sha256}#{who}",
            "assertion_basis": "publisher_stated", "audience": "internal_evidence_only", "source_sha256": pin.sha256,
        }

    added, rows = _rerun_over_base(
        frozen_fixture_env, tmp_path, pin=pin, relationship_type="lobbyist_conviction_recorded",
        asserter="lda:conviction-records",
        carried=[edge("9101", "one count of conspiracy to commit hone"), edge("9102", "wire fraud")],
        claims=[edge("9101", "one count of conspiracy to commit honest services fraud."), edge("9102", "a different, longer text")],
    )
    assert added == 2
    assert {r["subject_identifier"]: (r["relationship_id"], r["role_detail"]) for r in rows} == {
        "9101": ("rel-0000000000000001", "conviction_summary=one count of conspiracy to commit honest services fraud."),
        "9102": ("rel-0000000000000002", "conviction_summary=wire fraud"),
    }
