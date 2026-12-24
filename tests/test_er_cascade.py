"""Comprehensive unit & end-to-end tests for Wave 4B 5-Stage Context-Grounded AI ER Cascade.

Covers:
1. Stage 1: 4-pass blocking, Block Purging (> 50), StoplistProvider (seed + Parquet),
   all 3 statutory wall layers, non-merge keys, prior negatives, once_per_entity,
   FEC wall, person cannot-links, and CorpFam anti-subsidiary exclusions.
2. Stage 2: 15-feature entity-card vector, CohesER publishable graph context with
   LDBC FinBench deg <= 250 truncation, lineage.md D7 channel deduplication, and
   alpha-Core-Clique contraction preserving 100% of member evidence locators.
3. Stage 3: Leakage quarantine against real evaluation/challenge.jsonl (367 items),
   CorpFam, seed-fixture@*, and blind-neon-review-v2; 5-fold component GroupKFold
   with zero entity leakage; pure-Python L2 logistic + depth-2 additive boosted stumps;
   temperature scaling clearing 15-bin adaptive ECE <= 0.03 and failing closed when > 0.03.
4. Stage 4: EviLink-NA Dirichlet uncertainty u = K/(alpha_m + alpha_n + K), open-set
   1:1 rival margin Delta, Guarded UF transitive conflict blocking, iterative Tarjan
   anti-chaining bridge cutting, and joint partition co-calibration.
5. Stage 5: Bounded batched LLM residual ER with offline MockLLMClient (zero network),
   hard caps (<= 2000 pairs, canary 500, <= $25), replay cache, and VLDB 2026
   anti-hallucination programmatic cross-validator (hallucinated locator -> auto-abstain).
6. Commit boundary & full connector_engine integration: exact Clopper-Pearson & Wilson
   95% LB math (200/200 fails closed; 299/299 CP / 268/268 Wilson 1s clears), 367-item
   challenge zero-regression gate, stream_4b.json SQL guard, _validate_connector_output_duckdb,
   full Stage 1-4 run_connectors(), and open_held_keys verification.
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import connector_engine
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    _validate_connector_output_duckdb,
    run_connectors,
)
from spicyentities.connector_spec import (
    JUDGEMENT_OR_QUEUE_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    empty_connector_output,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.er_cascade import (
    FEATURE_NAMES,
    RULING_BUDGET_DEFERRED_HELD,
    RULING_RESIDUAL_HELD,
    STRUCTURED_POSITIVE_RATIONALE_RE,
    STRUCTURED_RATIONALE_RE,
    BlindAuditReceipt,
    BlockingConfig,
    CalibrationArtifact,
    CalibrationGateError,
    CascadeConfig,
    CascadeGateError,
    EntityCard,
    ErCascadeConnector,
    FieldEvidence,
    LabeledPairExample,
    LLMResidualConfig,
    PairPacket,
    ReplayCache,
    SeedStoplistProvider,
    Stage3Config,
    Stage4Thresholds,
    build_pair_packet,
    clopper_pearson_one_sided_95_lb,
    co_calibrate_partition_thresholds,
    compute_dirichlet_evidence,
    compute_evidential_scores,
    contract_alpha_core_cliques,
    deduplicate_lineage_channels,
    extract_pair_features,
    extract_stage2_features,
    quarantine_training_examples,
    route_stage4_pairs,
    run_er_cascade,
    run_stage1_blocking,
    run_stage5_llm_residual,
    stratified_group_kfold,
    stratum_key_for_pair,
    train_and_calibrate_stage3,
    validate_llm_response,
    verify_blind_audit_receipt,
    verify_calibration_artifact,
    verify_challenge_zero_regressions,
    wilson_one_sided_95_lb,
    wilson_two_sided_95_lb,
)
from spicyentities.er_cascade.calibration import (
    CalibrationMetrics,
    InterpretableDecisionModel,
    compute_adaptive_ece,
    default_challenge_jsonl_path,
    fit_temperature_scaling,
)
from spicyentities.er_cascade.features import (
    load_parent_subsidiary_pairs_from_parquet,
    load_prior_negatives_from_parquet,
)
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.hearing_representation import HELD as REPRESENTATION_HOLDS
from spicyentities.relationships import mention_identifier
from spicyentities.rulings import Ruling

AS_OF = date(2026, 12, 24)
SHA_A = "a" * 64
SHA_B = "b" * 64
SHA_C = "c" * 64
SHA_D = "d" * 64

FRAGMENT_PATH = (
    Path(__file__).resolve().parents[1]
    / "src/spicyentities/connectors/fragments/stream_4b.json"
)


# ---------------------------------------------------------------------------
# Helpers & Offline Mocks (ZERO Network Calls!)
# ---------------------------------------------------------------------------


def _ev(
    field_name: str,
    source_system: str,
    locator: str,
    value: str = "",
    *,
    sha: str = SHA_A,
    registrant_scope: str | None = None,
) -> FieldEvidence:
    return FieldEvidence(
        field_name=field_name,
        source_system=source_system,
        source_sha256=sha,
        evidence_locator=locator,
        value=value,
        registrant_scope=registrant_scope,
    )


def _make_org_card(
    card_id: str,
    *,
    source_system: str = "sam",
    source_identifier: str | None = None,
    canonical_name: str = "Helios Precision Robotics LLC",
    state: str | None = "VA",
    city: str | None = "Arlington",
    zip5: str | None = "22201",
    street_address: str | None = "400 Wilson Blvd",
    registered_agent_name: str | None = None,
    web_domain: str | None = None,
    legal_form: str | None = None,
    primary_role_or_kind: str = "sam_registrant",
    audience: str = "publishable",
    source_table: str = "sam_entities",
    active_start_year: int | None = 2018,
    active_end_year: int | None = 2025,
    alias_names: tuple[str, ...] = (),
    publishable_parents: frozenset[str] = frozenset(),
    publishable_hubs: frozenset[str] = frozenset(),
    publishable_neighbors: frozenset[str] = frozenset(),
    non_sensitive_anchors: dict[str, frozenset[str]] | None = None,
    evidence: tuple[FieldEvidence, ...] | None = None,
    link_degree: int = 4,
    priority_domain: bool = True,
    sha: str = SHA_A,
    entity_id: str | None = None,
) -> EntityCard:
    sid = source_identifier or f"ID{card_id.upper()[-8:]}"
    loc = f"spicy-regs:{source_table}@sha256:{sha}#id={sid}"
    evs = (
        evidence
        if evidence is not None
        else (
            _ev("canonical_name", source_system, loc, canonical_name, sha=sha),
            *(
                (
                    _ev(
                        "address",
                        source_system,
                        f"{loc}&f=addr",
                        f"{street_address} | {city} | {state}",
                        sha=sha,
                    ),
                )
                if street_address
                else ()
            ),
        )
    )
    return EntityCard(
        card_id=card_id,
        entity_kind="organization",
        source_system=source_system,
        source_identifier=sid,
        canonical_name=canonical_name,
        entity_id=entity_id,
        legal_form=legal_form,
        state=state,
        city=city,
        zip5=zip5,
        street_address=street_address,
        registered_agent_name=registered_agent_name,
        web_domain=web_domain,
        active_start_year=active_start_year,
        active_end_year=active_end_year,
        primary_role_or_kind=primary_role_or_kind,
        audience=audience,
        source_table=source_table,
        non_sensitive_anchors=non_sensitive_anchors or {},
        alias_names=alias_names,
        publishable_parents=publishable_parents,
        publishable_hubs=publishable_hubs,
        publishable_neighbors=publishable_neighbors,
        evidence=evs,
        link_degree=link_degree,
        priority_domain=priority_domain,
        evidence_locator=loc,
        source_sha256=sha,
    )


def _generate_calibrated_training_dataset(
    n_pairs: int = 600,
    seed: int = 20261224,
) -> list[LabeledPairExample]:
    """Generate a leakage-free, well-behaved probabilistic labeled dataset across disconnected pairs."""
    rng = random.Random(seed)
    # True underlying log-odds weights over FEATURE_NAMES so labels follow true Bayes probabilities.
    true_w = [
        3.2,  # name_idf_cosine
        2.4,  # name_jaro_winkler
        1.5,  # name_exact_norm
        1.2,  # legal_form_compat
        1.4,  # state_match
        0.9,  # zip5_match
        2.1,  # non_stoplist_addr_match
        2.2,  # domain_match
        0.6,  # temporal_overlap_ratio
        1.6,  # rare_token_jaccard
        0.9,  # alias_memory_match
        0.8,  # shared_publishable_parent_count
        0.8,  # shared_publishable_regulator_or_filing_hub
        0.35,  # neighborhood_adamic_adar
        1.3,  # independent_channel_count
    ]
    true_bias = -7.8

    examples: list[LabeledPairExample] = []
    for i in range(n_pairs):
        # Mix of clear matches, ambiguous middle band, and clear non-matches.
        bucket = i % 3
        if bucket == 0:
            # High-similarity regime
            name_cos = rng.uniform(0.75, 1.0)
            name_jw = rng.uniform(0.82, 1.0)
            exact = 1.0 if rng.random() < 0.65 else 0.0
            legal = 1.0 if rng.random() < 0.85 else 0.0
            state = 1.0 if rng.random() < 0.9 else 0.0
            zip5 = 1.0 if rng.random() < 0.65 else 0.0
            addr = 1.0 if rng.random() < 0.55 else 0.0
            dom = 1.0 if rng.random() < 0.50 else 0.0
            temp = rng.uniform(0.4, 1.0)
            rare = rng.uniform(0.6, 1.0)
            alias = 1.0 if rng.random() < 0.2 else 0.0
            par = float(rng.choice([0, 0, 1]))
            hub = float(rng.choice([0, 1, 1]))
            aa = rng.uniform(0.0, 2.5)
            ind = float(rng.choice([2, 2, 3]))
        elif bucket == 1:
            # Mid / ambiguous regime (gives informative calibration bins across [0.15, 0.85])
            name_cos = rng.uniform(0.45, 0.90)
            name_jw = rng.uniform(0.55, 0.92)
            exact = 1.0 if rng.random() < 0.25 else 0.0
            legal = rng.choice([-1.0, 0.0, 1.0])
            state = rng.choice([-1.0, 0.0, 1.0])
            zip5 = 1.0 if rng.random() < 0.2 else 0.0
            addr = 1.0 if rng.random() < 0.15 else 0.0
            dom = 1.0 if rng.random() < 0.15 else 0.0
            temp = rng.uniform(0.0, 0.8)
            rare = rng.uniform(0.2, 0.85)
            alias = 1.0 if rng.random() < 0.1 else 0.0
            par = float(rng.choice([0, 0, 1]))
            hub = float(rng.choice([0, 0, 1]))
            aa = rng.uniform(0.0, 1.0)
            ind = float(rng.choice([1, 2]))
        else:
            # Low-similarity regime
            name_cos = rng.uniform(0.05, 0.55)
            name_jw = rng.uniform(0.25, 0.72)
            exact = 0.0
            legal = rng.choice([-1.0, 0.0, 0.0])
            state = rng.choice([-1.0, -1.0, 0.0])
            zip5 = 0.0
            addr = 0.0
            dom = 0.0
            temp = rng.uniform(0.0, 0.3)
            rare = rng.uniform(0.0, 0.3)
            alias = 0.0
            par = 0.0
            hub = 0.0
            aa = 0.0
            ind = 1.0

        feats = (
            name_cos,
            name_jw,
            exact,
            legal,
            state,
            zip5,
            addr,
            dom,
            temp,
            rare,
            alias,
            par,
            hub,
            aa,
            ind,
        )
        z = true_bias + sum(w * x for w, x in zip(true_w, feats, strict=True))
        p_true = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, z))))
        label = 1 if rng.random() < p_true else 0
        examples.append(
            LabeledPairExample(
                pair_id=f"train_pair_{i:04d}",
                entity_kind="organization",
                left_system="sam",
                left_identifier=f"SAMTRN{i:06d}",
                right_system="sec",
                right_identifier=f"{1000000000 + i:010d}",
                features=feats,
                label=label,
                method_version="blind-audit-panel@v1",
                actor="independent-panel",
            )
        )
    return examples


@pytest.fixture(scope="module")
def calibrated_stage3_artifact() -> CalibrationArtifact:
    """Train one verified Stage 3 artifact with ECE <= 0.03 for downstream tests."""
    examples = _generate_calibrated_training_dataset(n_pairs=600, seed=20261224)
    artifact = train_and_calibrate_stage3(
        examples,
        config=Stage3Config(n_splits=5, max_ece=0.03, strict_gate=True),
    )
    assert artifact.gate_passed
    assert artifact.metrics.ece <= 0.03
    return artifact


class MockLLMClient:
    """Deterministic offline LLMClient mock (zero network calls)."""

    def __init__(self, responder: Any) -> None:
        self._responder = responder
        self.calls: list[list[str]] = []

    def adjudicate_batch(
        self, packets: list[PairPacket] | tuple[PairPacket, ...]
    ) -> list[dict[str, Any] | str]:
        self.calls.append([p.pair_id for p in packets])
        return [self._responder(p) for p in packets]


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


# ---------------------------------------------------------------------------
# 1. Stage 1 Tests — Blocking, Block Purging, Stoplist & Hard Exclusions
# ---------------------------------------------------------------------------


def test_stage1_four_blocking_passes_and_shared_domain_exclusions() -> None:
    # Build 65 background filler orgs so rare tokens naturally clear IDF >= 4.0!
    cards: list[EntityCard] = [
        _make_org_card(
            f"bg_{i:03d}",
            source_system="sam",
            source_identifier=f"BGUEI0000{i:03d}",
            canonical_name=f"Background Filler {i:03d} Industries LLC",
            state="OH",
            city="Columbus",
            zip5="43215",
            street_address=f"{100 + i} High St",
            web_domain=f"bgfiller{i:03d}.example.org",
        )
        for i in range(65)
    ]

    # Pass 1 (exact normalized_name + state): legal suffix differs, state matches.
    cards.extend(
        [
            _make_org_card(
                "p1_a",
                source_system="sam",
                source_identifier="P1UEI0000001",
                canonical_name="Aurora Borealis Avionics Corporation",
                state="CO",
                street_address="10 Pine St",
                zip5="80202",
            ),
            _make_org_card(
                "p1_b",
                source_system="sec",
                source_identifier="0001234501",
                canonical_name="Aurora Borealis Avionics Inc.",
                state="CO",
                street_address="99 Oak Ave",
                zip5="80301",
            ),
        ]
    )

    # Single-token generic name MUST NOT trigger Pass 1 blocking.
    cards.extend(
        [
            _make_org_card(
                "gen_a",
                source_system="sam",
                source_identifier="GENUEI000001",
                canonical_name="Holdings LLC",
                state="NY",
                street_address="11 Broadway",
                zip5="10004",
            ),
            _make_org_card(
                "gen_b",
                source_system="sec",
                source_identifier="0001234502",
                canonical_name="Holdings Corp",
                state="NY",
                street_address="22 Wall St",
                zip5="10005",
            ),
        ]
    )

    # Pass 2 (BM25 rare token IDF >= 4.0 + jurisdiction): shares rare token "xylophonics".
    cards.extend(
        [
            _make_org_card(
                "p2_a",
                source_system="sam",
                source_identifier="P2UEI0000001",
                canonical_name="Xylophonics Acoustic Telemetry Systems",
                state="MA",
                street_address="5 Charles St",
                zip5="02114",
            ),
            _make_org_card(
                "p2_b",
                source_system="sec",
                source_identifier="0001234503",
                canonical_name="Xylophonics Labs North America",
                state="MA",
                street_address="88 Newbury St",
                zip5="02116",
            ),
        ]
    )

    # Pass 3 (non-stoplist building address + zip5 + token overlap >= 0.50).
    cards.extend(
        [
            _make_org_card(
                "p3_a",
                source_system="sam",
                source_identifier="P3UEI0000001",
                canonical_name="Meridian Quantum Photonics",
                state="WA",
                city="Seattle",
                street_address="750 Terry Ave Suite 400",
                zip5="98109",
            ),
            _make_org_card(
                "p3_b",
                source_system="sec",
                source_identifier="0001234504",
                canonical_name="Meridian Quantum",
                state="WA",
                city="Seattle",
                street_address="750 Terry Avenue Floor 8",
                zip5="98109",
            ),
        ]
    )

    # Pass 4 (canonical corporate web domain) + excluded shared domains (linkedin.com, sec.gov).
    cards.extend(
        [
            _make_org_card(
                "p4_a",
                source_system="sam",
                source_identifier="P4UEI0000001",
                canonical_name="Vanguardia Biologics",
                state="CA",
                street_address="100 Mission St",
                zip5="94105",
                web_domain="https://www.vanguardia-bio.com/about",
            ),
            _make_org_card(
                "p4_b",
                source_system="sec",
                source_identifier="0001234505",
                canonical_name="V Bio Therapeutic Holdings",
                state="NJ",
                street_address="200 River Rd",
                zip5="07030",
                web_domain="vanguardia-bio.com",
            ),
            _make_org_card(
                "shared_dom_a",
                source_system="sam",
                source_identifier="SDUEI0000001",
                canonical_name="Unrelated Alpha Bakeries",
                state="TX",
                street_address="1 Main St",
                zip5="78701",
                web_domain="https://linkedin.com/company/alpha",
            ),
            _make_org_card(
                "shared_dom_b",
                source_system="sec",
                source_identifier="0001234506",
                canonical_name="Unrelated Beta Foundry",
                state="FL",
                street_address="2 Palm Ave",
                zip5="33101",
                web_domain="linkedin.com",
            ),
        ]
    )

    res = run_stage1_blocking(
        cards, config=BlockingConfig(max_block_size=50, min_rare_token_idf=4.0)
    )
    by_pair = {(c.left_id, c.right_id): c for c in res.candidates}

    assert ("p1_a", "p1_b") in by_pair
    assert "name_state" in by_pair[("p1_a", "p1_b")].blocking_passes

    assert ("gen_a", "gen_b") not in by_pair

    assert ("p2_a", "p2_b") in by_pair
    assert "bm25_rare_tokens" in by_pair[("p2_a", "p2_b")].blocking_passes

    assert ("p3_a", "p3_b") in by_pair
    assert "non_stoplist_addr_zip" in by_pair[("p3_a", "p3_b")].blocking_passes

    assert ("p4_a", "p4_b") in by_pair
    assert "corporate_web_domain" in by_pair[("p4_a", "p4_b")].blocking_passes

    assert ("shared_dom_a", "shared_dom_b") not in by_pair


def test_stage1_block_purging_cardinality_gt_50() -> None:
    # 51 distinct orgs colliding on the same name+state block -> entire block MUST be purged!
    cards = [
        _make_org_card(
            f"crowd_{i:02d}",
            source_system="lda_registrant",
            source_identifier=f"990{i:03d}",
            canonical_name="Summit Capitol Partners LLC",
            state="DC",
            street_address=f"{100 + i} K St NW",
            zip5="20006",
        )
        for i in range(51)
    ]
    res = run_stage1_blocking(cards, config=BlockingConfig(max_block_size=50))
    assert len(res.candidates) == 0
    assert len(res.purged_blocks) >= 1
    assert any(
        pb.cardinality == 51 and pb.reason == "block_cardinality_gt_50"
        for pb in res.purged_blocks
    )


def test_stage1_and_stage2_stoplist_seed_and_parquet_provider(tmp_path: Path) -> None:
    # Write a synthetic Stream 4A mined state_statutory_agent_stoplist.parquet with a newly mined building!
    stoplist_path = tmp_path / "state_statutory_agent_stoplist.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entry_kind": "address",
                    "normalized_key": "500 CUSTOM RA TOWER | HARTFORD | CT",
                    "distinct_charter_count": 45,
                    "jurisdictions": "US-CT",
                    "source_basis": "dynamic_fanout_gt_20",
                },
                {
                    "entry_kind": "agent_name",
                    "normalized_key": "custom mega statutory agent",
                    "distinct_charter_count": 38,
                    "jurisdictions": "US-CT",
                    "source_basis": "dynamic_fanout_gt_20",
                },
            ]
        ),
        stoplist_path,
    )
    provider = SeedStoplistProvider.from_parquet(stoplist_path)

    # 1. Seed Delaware CT Corp address (1209 Orange St, Wilmington, DE) & PO Box -> NEVER block in Pass 3!
    de_a = _make_org_card(
        "de_a",
        source_system="sam",
        source_identifier="DEUEI0000001",
        canonical_name="Zephyr Maritime Logistics",
        state="DE",
        city="Wilmington",
        street_address="1209 Orange Street Suite 200",
        zip5="19801",
    )
    de_b = _make_org_card(
        "de_b",
        source_system="sec",
        source_identifier="0009000001",
        canonical_name="Zephyr Maritime",
        state="DE",
        city="Wilmington",
        street_address="1209 Orange St",
        zip5="19801",
    )
    # 2. Mined Parquet address from 4A -> skipped in Pass 3 & forced 0.0 in Stage 2!
    ct_a = _make_org_card(
        "ct_a",
        source_system="sam",
        source_identifier="CTUEI0000001",
        canonical_name="Nutmeg Precision Optics",
        state="CT",
        city="Hartford",
        street_address="500 Custom RA Tower Suite 12",
        zip5="06103",
    )
    ct_b = _make_org_card(
        "ct_b",
        source_system="sec",
        source_identifier="0009000002",
        canonical_name="Nutmeg Precision Optics",
        state="CT",
        city="Hartford",
        street_address="500 Custom RA Tower",
        zip5="06103",
    )
    # 3. PO Box address -> skipped in Pass 3 & forced 0.0 in Stage 2!
    po_a = _make_org_card(
        "po_a",
        source_system="sam",
        source_identifier="POUEI0000001",
        canonical_name="Granite Ridge Forestry",
        state="NH",
        city="Concord",
        street_address="P.O. Box 445",
        zip5="03301",
    )
    po_b = _make_org_card(
        "po_b",
        source_system="sec",
        source_identifier="0009000003",
        canonical_name="Granite Ridge Forestry",
        state="NH",
        city="Concord",
        street_address="PO Box 445",
        zip5="03301",
    )

    res = run_stage1_blocking([de_a, de_b, ct_a, ct_b, po_a, po_b], stoplist=provider)
    assert res.stats["stoplisted_addr_skips"] == 6
    by_pair = {(c.left_id, c.right_id): c for c in res.candidates}
    # de_a/de_b had different stripped names and only shared stoplisted DE address -> 0 pairs!
    assert ("de_a", "de_b") not in by_pair
    # ct_a/ct_b paired ONLY via Pass 1 name_state, NOT Pass 3 addr!
    assert ("ct_a", "ct_b") in by_pair
    assert "non_stoplist_addr_zip" not in by_pair[("ct_a", "ct_b")].blocking_passes

    # Stage 2 MUST force non_stoplist_addr_match == 0.0 and zip5_match == 0.0 on stoplisted/PO Box pairs!
    feats_ct = extract_pair_features(
        ct_a, ct_b, pair_id="ct_a__ct_b", stoplist=provider
    )
    assert feats_ct.is_stoplist_addr_suppressed is True
    assert feats_ct.feature_map["non_stoplist_addr_match"] == 0.0
    assert feats_ct.feature_map["zip5_match"] == 0.0

    feats_po = extract_pair_features(
        po_a, po_b, pair_id="po_a__po_b", stoplist=provider
    )
    assert feats_po.is_stoplist_addr_suppressed is True
    assert feats_po.feature_map["non_stoplist_addr_match"] == 0.0


def test_stage1_statutory_walls_non_merge_keys_and_corpfam_exclusions(
    tmp_path: Path,
) -> None:
    # 3 Statutory Wall layers + internal_evidence_only + ALL non-merge keys.
    bad_cards = [
        _make_org_card("c_contrib", source_table="fec_receipts_2024"),
        _make_org_card("c_discl", source_table="house_disclosure_ptr"),
        EntityCard(
            card_id="c_judge_pii",
            entity_kind="person",
            source_system="fjc",
            source_identifier="123456",
            canonical_name="Hon. Jane Doe",
            primary_role_or_kind="judge",
            street_address="123 Home Lane",
            audience="publishable",
            evidence_locator=f"spicy-regs:fjc_judges@sha256:{SHA_A}#id=123456",
            source_sha256=SHA_A,
        ),
        _make_org_card("c_internal", audience="internal_evidence_only"),
        _make_org_card("c_ein", source_system="ein", source_identifier="12-3456789"),
        _make_org_card("c_ccn", source_system="cms_ccn", source_identifier="010001"),
        _make_org_card("c_opeid", source_system="opeid", source_identifier="00123400"),
        _make_org_card(
            "c_reggov", source_system="regulations_gov_agency", source_identifier="EPA"
        ),
        _make_org_card(
            "c_dotgov", source_system="dotgov_domain", source_identifier="example.gov"
        ),
        _make_org_card(
            "c_frs", source_system="epa_frs", source_identifier="110000123456"
        ),
        _make_org_card(
            "c_tri",
            source_system="epa_tri_facility",
            source_identifier="12345ABCDE12345",
        ),
        _make_org_card(
            "c_ra", source_system="registered_agent", source_identifier="RA1"
        ),
        _make_org_card(
            "c_shaddr", source_system="shared_address", source_identifier="ADDR1"
        ),
    ]
    res_cards = run_stage1_blocking(bad_cards)
    assert len(res_cards.admitted_cards) == 0
    assert len(res_cards.excluded_cards) == len(bad_cards)
    reasons = {e.item_key: e.reason for e in res_cards.excluded_cards}
    assert reasons["c_contrib"] == "statutory_wall_52_usc_30111_a_4"
    assert reasons["c_discl"] == "statutory_wall_5_usc_13107"
    assert reasons["c_judge_pii"] == "daniel_anderl_judicial_pii"
    assert reasons["c_internal"] == "internal_evidence_only"
    assert reasons["c_ein"] == "non_merge_key_system:ein"
    assert reasons["c_ccn"] == "non_merge_key_system:cms_ccn"

    # Pair-level hard exclusions: prior negative, once_per_entity, FEC wall, person cannot-links, CorpFam!
    prior_neg_path = tmp_path / "entity-judgements.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "left_source_system": "sam",
                    "left_source_identifier": "NEGUEI000001",
                    "right_source_system": "sec",
                    "right_source_identifier": "0007777777",
                    "judgement": "negative",
                    "retracted_at": None,
                }
            ]
        ),
        prior_neg_path,
    )
    prior_negs = load_prior_negatives_from_parquet(prior_neg_path)

    proj_rel_path = tmp_path / "projected_relationships.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "relationship_type": "pudl_ex21_subsidiary_of",
                    "audience": "publishable",
                    "subject_entity_id": "org:sub001",
                    "object_entity_id": "org:par001",
                    "subject_system": "sec",
                    "subject_identifier": "0008888881",
                    "object_system": "sam",
                    "object_identifier": "PARUEI000001",
                }
            ]
        ),
        proj_rel_path,
    )
    parent_subs = load_parent_subsidiary_pairs_from_parquet(proj_rel_path)

    pair_cards = [
        # Prior negative pair:
        _make_org_card(
            "neg_l",
            source_system="sam",
            source_identifier="NEGUEI000001",
            canonical_name="Cascade Grid Power",
            state="OR",
        ),
        _make_org_card(
            "neg_r",
            source_system="sec",
            source_identifier="0007777777",
            canonical_name="Cascade Grid Power",
            state="OR",
        ),
        # once_per_entity collision (two distinct SAM UEIs):
        _make_org_card(
            "ope_l",
            source_system="sam",
            source_identifier="SAMUEI000001",
            canonical_name="Twin Peaks Biotech",
            state="UT",
        ),
        _make_org_card(
            "ope_r",
            source_system="sam",
            source_identifier="SAMUEI000002",
            canonical_name="Twin Peaks Biotech",
            state="UT",
        ),
        # FEC political_committee vs corporate org wall:
        _make_org_card(
            "fec_l",
            source_system="fec_committee",
            source_identifier="C00123456",
            canonical_name="Keystone Energy",
            state="PA",
            primary_role_or_kind="political_committee",
        ),
        _make_org_card(
            "fec_r",
            source_system="sam",
            source_identifier="KEYUEI000001",
            canonical_name="Keystone Energy",
            state="PA",
            primary_role_or_kind="sam_registrant",
        ),
        # CorpFam parent vs subsidiary (MUST NEVER propose identity merge!):
        _make_org_card(
            "cf_par",
            entity_id="org:par001",
            source_system="sam",
            source_identifier="PARUEI000001",
            canonical_name="Apex Dynamics Global",
            state="TX",
        ),
        _make_org_card(
            "cf_sub",
            entity_id="org:sub001",
            source_system="sec",
            source_identifier="0008888881",
            canonical_name="Apex Dynamics Global",
            state="TX",
        ),
        # Person hard cannot-links (Jr vs Sr, middle conflict, birth-year gap):
        EntityCard(
            card_id="per_jr",
            entity_kind="person",
            source_system="bioguide",
            source_identifier="A000001",
            canonical_name="Robert A. Vance Jr.",
            normalized_name="robert vance",
            state="VA",
            birth_year=1982,
            audience="publishable",
            source_sha256=SHA_A,
            evidence_locator=f"spicy-regs:bioguide@sha256:{SHA_A}#id=A000001",
        ),
        EntityCard(
            card_id="per_sr",
            entity_kind="person",
            source_system="lda_lobbyist",
            source_identifier="90001",
            canonical_name="Robert B. Vance Sr.",
            normalized_name="robert vance",
            state="VA",
            birth_year=1954,
            audience="publishable",
            source_sha256=SHA_B,
            evidence_locator=f"spicy-regs:lda@sha256:{SHA_B}#id=90001",
        ),
    ]
    res_pairs = run_stage1_blocking(
        pair_cards,
        prior_negatives=prior_negs,
        parent_subsidiary_pairs=parent_subs,
    )
    assert len(res_pairs.candidates) == 0
    excl_map = {e.item_key: e.reason for e in res_pairs.excluded_pairs}
    assert excl_map["neg_l__neg_r"] == "prior_negative_judgement"
    assert excl_map["ope_l__ope_r"] == "once_per_entity_collision:sam"
    assert excl_map["fec_l__fec_r"] == "fec_filer_wall"
    assert excl_map["cf_par__cf_sub"] == "corpfam_parent_subsidiary"
    assert excl_map["per_jr__per_sr"].startswith("person_suffix_conflict:")


# ---------------------------------------------------------------------------
# 2. Stage 2 Tests — CohesER Context, Lineage D7 & alpha-Core-Clique Contraction
# ---------------------------------------------------------------------------


def test_stage2_lineage_d7_deduplication_exact_rules() -> None:
    # Exact D7 pairs from evaluation/lineage.md:
    assert len(deduplicate_lineage_channels(["congress-legislators", "wikidata"])) == 1
    assert len(deduplicate_lineage_channels(["scorecard", "ipeds"])) == 1
    assert len(deduplicate_lineage_channels(["ror", "wikidata"])) == 1
    assert (
        len(
            deduplicate_lineage_channels(
                [
                    "lda_registrant:55443#2024Q1",
                    "lda_registrant:55443#2024Q2",
                    "lda_registrant:55443#2024Q3",
                ]
            )
        )
        == 1
    )
    # Independent issuers stay distinct:
    assert len(deduplicate_lineage_channels(["sam", "sec"])) == 2
    assert len(deduplicate_lineage_channels(["bioguide", "fjc"])) == 2
    assert len(deduplicate_lineage_channels(["sam", "gleif_rr", "state_charter"])) == 3


def test_stage2_features_adamic_adar_truncation_and_alpha_core_clique() -> None:
    # Build 300 cards sharing a mega-hub neighbor ("hub:mega" has deg=300 > 250 -> truncated!),
    # plus a low-degree shared neighbor ("nbr:rare" has deg=3 <= 250 -> included!).
    a = _make_org_card(
        "org_a",
        source_system="sam",
        source_identifier="CLQ000000001",
        canonical_name="Solstice Quantum Instrumentation LLC",
        state="CO",
        city="Boulder",
        street_address="200 Pearl St",
        zip5="80302",
        web_domain="solstice-quantum.io",
        alias_names=("Solstice Instruments",),
        publishable_parents=frozenset({"org:parent_x"}),
        publishable_hubs=frozenset({"sec_crd:12345"}),
        publishable_neighbors=frozenset({"hub:mega", "nbr:rare"}),
        sha=SHA_A,
    )
    b = _make_org_card(
        "org_b",
        source_system="sec",
        source_identifier="0001112223",
        canonical_name="Solstice Quantum Instrumentation Inc",
        state="CO",
        city="Boulder",
        street_address="200 Pearl Street Suite 300",
        zip5="80302",
        web_domain="solstice-quantum.io",
        publishable_parents=frozenset({"org:parent_x"}),
        publishable_hubs=frozenset({"sec_crd:12345"}),
        publishable_neighbors=frozenset({"hub:mega", "nbr:rare"}),
        sha=SHA_B,
    )
    c = _make_org_card(
        "org_c",
        source_system="lei",
        source_identifier="5493001KJTIIGC8Y1R12",
        canonical_name="Solstice Quantum Instrumentation",
        state="CO",
        city="Boulder",
        street_address="200 Pearl St",
        zip5="80302",
        web_domain="solstice-quantum.io",
        publishable_parents=frozenset({"org:parent_x"}),
        publishable_hubs=frozenset({"sec_crd:12345"}),
        publishable_neighbors=frozenset({"hub:mega", "nbr:rare"}),
        sha=SHA_C,
    )
    # Check Adamic-Adar hub truncation: deg(hub:mega) = 300 > 250 ignored; deg(nbr:rare) = 3 counted!
    nbr_deg = {"hub:mega": 300, "nbr:rare": 3}
    frow = extract_pair_features(a, b, pair_id="org_a__org_b", neighbor_degrees=nbr_deg)
    assert len(frow.features) == len(FEATURE_NAMES)
    assert math.isclose(
        frow.feature_map["neighborhood_adamic_adar"], 1.0 / math.log(3.0), rel_tol=1e-9
    )
    assert frow.feature_map["shared_publishable_parent_count"] == 1.0
    assert frow.feature_map["shared_publishable_regulator_or_filing_hub"] == 1.0
    assert frow.feature_map["non_stoplist_addr_match"] == 1.0
    assert frow.feature_map["domain_match"] == 1.0
    assert frow.feature_map["independent_channel_count"] >= 2.0

    # Test alpha-Core-Clique contraction: 3 mutually consistent records contract into 1 medoid
    # super-record while preserving ALL member (source_sha256, evidence_locator) pairs!
    blk = run_stage1_blocking([a, b, c])
    frows = extract_stage2_features(blk)
    clq = contract_alpha_core_cliques(
        blk.admitted_cards, frows, alpha=2.5, min_clique_similarity=0.85
    )
    assert clq.clique_count == 1
    assert clq.super_record_count == 1
    assert clq.contraction_ratio == 3.0
    sr = clq.super_records[0]
    assert set(sr.member_card_ids) == {"org_a", "org_b", "org_c"}
    preserved_shas = {sha for sha, _ in sr.preserved_locators}
    assert preserved_shas == {SHA_A, SHA_B, SHA_C}


# ---------------------------------------------------------------------------
# 3. Stage 3 Tests — Quarantine, GroupKFold & Temperature Scaling ECE <= 0.03
# ---------------------------------------------------------------------------


def test_stage3_leakage_quarantine_blocks_challenge_corpfam_fixtures_and_circular() -> (
    None
):
    # Read real challenge item from evaluation/challenge.jsonl (367 items).
    ch_path = default_challenge_jsonl_path()
    first_item = json.loads(ch_path.read_text(encoding="utf-8").splitlines()[0])
    ch_kind = first_item["entity_kind"]
    ch_l_sys, ch_l_id = first_item["left"]["system"], first_item["left"]["id"]
    ch_r_sys, ch_r_id = first_item["right"]["system"], first_item["right"]["id"]

    dummy_feats = (0.8,) * len(FEATURE_NAMES)
    examples = [
        # 1. Direct challenge item -> MUST be quarantined!
        LabeledPairExample(
            "ex_ch_direct",
            ch_kind,
            ch_l_sys,
            ch_l_id,
            ch_r_sys,
            ch_r_id,
            dummy_feats,
            0,
        ),
        # 2. Transitively connected component touching a challenge entity -> MUST be quarantined!
        LabeledPairExample(
            "ex_ch_hop1",
            ch_kind,
            ch_l_sys,
            ch_l_id,
            "lda_lobbyist",
            "999991",
            dummy_feats,
            1,
        ),
        LabeledPairExample(
            "ex_ch_hop2",
            ch_kind,
            "lda_lobbyist",
            "999991",
            "lda_lobbyist",
            "999992",
            dummy_feats,
            1,
        ),
        # 3. CorpFam parent-subsidiary pair -> MUST be quarantined!
        LabeledPairExample(
            "ex_corpfam",
            "organization",
            "sam",
            "CF001",
            "sec",
            "0001",
            dummy_feats,
            0,
            is_corpfam_pair=True,
        ),
        # 4. seed-fixture@* -> MUST be quarantined!
        LabeledPairExample(
            "ex_fix",
            "organization",
            "sam",
            "FX001",
            "sec",
            "0002",
            dummy_feats,
            1,
            method_version="seed-fixture@v1",
        ),
        # 5. Circular single-model audit (blind-neon-review-v2) -> MUST be quarantined!
        LabeledPairExample(
            "ex_circ",
            "person",
            "ct_witness_appearance",
            "w1",
            "lda_lobbyist",
            "l1",
            dummy_feats,
            1,
            reviewer="blind-neon-review-v2",
        ),
        # 6. Retracted judgement -> MUST be quarantined!
        LabeledPairExample(
            "ex_ret",
            "organization",
            "sam",
            "RT001",
            "sec",
            "0003",
            dummy_feats,
            1,
            retracted=True,
        ),
        # 7. Clean independent audited pair -> ADMITTED!
        LabeledPairExample(
            "ex_clean",
            "organization",
            "sam",
            "CLN001",
            "sec",
            "000999",
            dummy_feats,
            1,
            method_version="blind-panel@v1",
        ),
    ]

    admitted, report = quarantine_training_examples(examples, challenge_path=ch_path)
    assert [e.pair_id for e in admitted] == ["ex_clean"]
    assert report.dropped_challenge_entity == 3  # direct + hop1 + hop2!
    assert report.dropped_corpfam == 1
    assert report.dropped_seed_fixture == 1
    assert report.dropped_circular_audit == 1
    assert report.dropped_retracted == 1


def test_stage3_stratified_group_kfold_zero_entity_leakage() -> None:
    dummy_feats = (0.5,) * len(FEATURE_NAMES)
    examples: list[LabeledPairExample] = []
    # Build 20 multi-edge entity components (each has 3 connected edges sharing entities).
    for g in range(20):
        lbl = g % 2
        examples.append(
            LabeledPairExample(
                f"g{g}_e1",
                "organization",
                "sam",
                f"S{g}A",
                "sec",
                f"C{g}A",
                dummy_feats,
                lbl,
            )
        )
        examples.append(
            LabeledPairExample(
                f"g{g}_e2",
                "organization",
                "sec",
                f"C{g}A",
                "lei",
                f"L{g}A",
                dummy_feats,
                lbl,
            )
        )
        examples.append(
            LabeledPairExample(
                f"g{g}_e3",
                "organization",
                "sam",
                f"S{g}A",
                "lei",
                f"L{g}A",
                dummy_feats,
                lbl,
            )
        )

    folds = stratified_group_kfold(examples, n_splits=5)
    assert len(set(folds)) == 5
    # Verify ZERO entities appear in more than one fold!
    entity_to_folds: dict[tuple[str, str, str], set[int]] = {}
    for ex, f in zip(examples, folds, strict=True):
        entity_to_folds.setdefault(
            (ex.entity_kind, ex.left_system, ex.left_identifier), set()
        ).add(f)
        entity_to_folds.setdefault(
            (ex.entity_kind, ex.right_system, ex.right_identifier), set()
        ).add(f)
    assert all(len(fs) == 1 for fs in entity_to_folds.values())


def test_stage3_calibration_ece_gate_pass_and_fail_fallback(
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # 1. Verify calibrated artifact passes ECE <= 0.03 and serializes/deserializes identically.
    verify_calibration_artifact(calibrated_stage3_artifact, max_ece=0.03)
    assert calibrated_stage3_artifact.metrics.ece <= 0.03
    assert calibrated_stage3_artifact.metrics.n_bins == 15
    assert 0.05 <= calibrated_stage3_artifact.model.temperature <= 20.0

    # Tampered artifact digest MUST fail closed!
    tampered_art = CalibrationArtifact(
        model=calibrated_stage3_artifact.model,
        metrics=calibrated_stage3_artifact.metrics,
        quarantine_report=calibrated_stage3_artifact.quarantine_report,
        fold_assignments=calibrated_stage3_artifact.fold_assignments,
        oof_logits=calibrated_stage3_artifact.oof_logits,
        oof_calibrated_probs=calibrated_stage3_artifact.oof_calibrated_probs,
        oof_labels=calibrated_stage3_artifact.oof_labels,
        max_ece_threshold=calibrated_stage3_artifact.max_ece_threshold,
        gate_passed=True,
        artifact_sha256="f" * 64,
    )
    with pytest.raises(CalibrationGateError, match="SHA-256 mismatch"):
        verify_calibration_artifact(tampered_art, max_ece=0.03)

    roundtrip = InterpretableDecisionModel.from_dict(
        calibrated_stage3_artifact.model.to_dict()
    )
    sample_x = (
        0.95,
        0.96,
        1.0,
        1.0,
        1.0,
        1.0,
        1.0,
        1.0,
        0.9,
        0.9,
        0.0,
        1.0,
        1.0,
        0.9,
        3.0,
    )
    assert math.isclose(
        calibrated_stage3_artifact.model.predict_proba(sample_x),
        roundtrip.predict_proba(sample_x),
        abs_tol=1e-7,
    )

    # Verify Temperature Scaling directly cures overconfident logits (ECE > 0.03 -> ECE <= 0.03)!
    overconf_logits = [z * 4.0 for z in calibrated_stage3_artifact.oof_logits]
    oof_y = list(calibrated_stage3_artifact.oof_labels)
    raw_overconf_probs = [
        1.0 / (1.0 + math.exp(-max(-35.0, min(35.0, z)))) for z in overconf_logits
    ]
    ece_before, _ = compute_adaptive_ece(raw_overconf_probs, oof_y, n_bins=15)
    t_fitted = fit_temperature_scaling(overconf_logits, oof_y)
    cal_probs = [
        1.0 / (1.0 + math.exp(-max(-35.0, min(35.0, z / t_fitted))))
        for z in overconf_logits
    ]
    ece_after, _ = compute_adaptive_ece(cal_probs, oof_y, n_bins=15)
    assert ece_before > 0.03
    assert t_fitted > 2.5
    assert ece_after <= 0.03

    # 2. Verify CalibrationGateError triggers when ECE > 0.03 (e.g. tight threshold or miscalibrated data).
    tiny_examples = _generate_calibrated_training_dataset(n_pairs=60, seed=7)
    with pytest.raises(CalibrationGateError):
        train_and_calibrate_stage3(
            tiny_examples,
            config=Stage3Config(n_splits=5, max_ece=0.001, strict_gate=True),
        )

    # 3. Verify failed calibration artifact forces review_queue-only fallback in review_queue mode
    #    and raises CascadeGateError in emit_mode='judgement'!
    bad_art = train_and_calibrate_stage3(
        tiny_examples,
        config=Stage3Config(n_splits=5, max_ece=0.001, strict_gate=False),
    )
    assert bad_art.gate_passed is False

    c1 = _make_org_card(
        "fb_1",
        source_system="sam",
        source_identifier="FBUEI0000001",
        canonical_name="Boreal Optics LLC",
        state="OR",
        web_domain="boreal-optics.com",
    )
    c2 = _make_org_card(
        "fb_2",
        source_system="sec",
        source_identifier="0005551111",
        canonical_name="Boreal Optics Inc",
        state="OR",
        web_domain="boreal-optics.com",
        sha=SHA_B,
    )

    res_fb = run_er_cascade(
        [c1, c2],
        calibration_artifact=bad_art,
        config=CascadeConfig(emit_mode="review_queue", max_ece=0.001),
    )
    assert len(res_fb.stage4.auto_positives) == 0
    assert all(
        row["record_kind"] == "review_queue"
        for row in res_fb.judgement_or_queue.to_pylist()
    )

    with pytest.raises(CascadeGateError, match="Gate 1"):
        run_er_cascade(
            [c1, c2],
            calibration_artifact=bad_art,
            config=CascadeConfig(emit_mode="judgement", max_ece=0.001),
        )


# ---------------------------------------------------------------------------
# 4. Stage 4 Tests — EviLink-NA, Rival Margin, Guarded UF & Tarjan Bridges
# ---------------------------------------------------------------------------


def test_stage4_dirichlet_uncertainty_and_open_set_rival_margin() -> None:
    # Subjective logic conservation: b_match + b_non + u == 1.0, and single-channel has high u!
    a_m1, a_n1, b_m1, b_n1, u1 = compute_dirichlet_evidence(
        p_cal=0.95, raw_logit=3.0, independent_channel_count=1
    )
    assert math.isclose(b_m1 + b_n1 + u1, 1.0, abs_tol=1e-12)
    assert math.isclose(u1, 2.0 / (a_m1 + a_n1 + 2.0), abs_tol=1e-12)
    assert u1 > 0.30  # single channel cannot bypass default u_max=0.25!

    _, _, b_m2, b_n2, u2 = compute_dirichlet_evidence(
        p_cal=0.97, raw_logit=4.5, independent_channel_count=3
    )
    assert math.isclose(b_m2 + b_n2 + u2, 1.0, abs_tol=1e-12)
    assert u2 < 0.15

    # Open-set 1:1 rival margin: entity u scores 0.96 vs v1 AND 0.91 vs v2 -> Delta = 0.05 < 0.15 -> BOTH abstain!
    u_card = _make_org_card(
        "u",
        source_system="sam",
        source_identifier="UUEI00000001",
        canonical_name="Summit Health",
        state="TX",
    )
    v1_card = _make_org_card(
        "v1",
        source_system="sec",
        source_identifier="0001000001",
        canonical_name="Summit Health",
        state="TX",
        sha=SHA_B,
    )
    v2_card = _make_org_card(
        "v2",
        source_system="lei",
        source_identifier="5493001KJTIIGC8Y1R12",
        canonical_name="Summit Health",
        state="TX",
        sha=SHA_C,
    )
    cards = {"u": u_card, "v1": v1_card, "v2": v2_card}

    f1 = extract_pair_features(u_card, v1_card, pair_id="u__v1")
    f2 = extract_pair_features(u_card, v2_card, pair_id="u__v2")
    scores = compute_evidential_scores([f1, f2], [4.0, 3.0], [0.96, 0.91])
    assert math.isclose(scores[0].rival_margin, 0.05, abs_tol=1e-9)

    st4 = route_stage4_pairs(
        scores, cards, thresholds=Stage4Thresholds(tau_pos=0.92, delta_min=0.15)
    )
    assert len(st4.auto_positives) == 0
    assert len(st4.residual_ambiguous) == 2
    assert any(
        r.route_reason == "open_set_rival_margin_below_delta"
        for r in st4.residual_ambiguous
    )


def test_stage4_guarded_uf_and_tarjan_anti_chaining_bridge_cut() -> None:
    # Part A: Transitive once_per_entity collision: A (sam:1) ~ B (sec:1) ~ C (sam:2)!
    # A~B and B~C individually have zero collision, but merging both puts sam:1 & sam:2 in one entity!
    a = _make_org_card(
        "a",
        source_system="sam",
        source_identifier="SAMUEI111111",
        canonical_name="Nova Robotics",
        state="MA",
        web_domain="nova-rob.com",
    )
    b = _make_org_card(
        "b",
        source_system="sec",
        source_identifier="0002222222",
        canonical_name="Nova Robotics",
        state="MA",
        web_domain="nova-rob.com",
        sha=SHA_B,
    )
    c = _make_org_card(
        "c",
        source_system="sam",
        source_identifier="SAMUEI222222",
        canonical_name="Nova Robotics",
        state="MA",
        web_domain="nova-rob.com",
        sha=SHA_C,
    )
    cards_uf = {"a": a, "b": b, "c": c}
    f_ab = extract_pair_features(a, b, pair_id="a__b")
    f_bc = extract_pair_features(b, c, pair_id="b__c")
    sc_uf = compute_evidential_scores([f_ab, f_bc], [5.0, 4.5], [0.98, 0.95])
    # Set delta_min=0.0 so both pass initial threshold and Guarded UF is explicitly exercised.
    res_uf = route_stage4_pairs(
        sc_uf,
        cards_uf,
        thresholds=Stage4Thresholds(tau_pos=0.90, delta_min=-1.0, u_max=0.35),
    )
    assert res_uf.audit.uf_conflict_cuts == 1
    assert res_uf.audit.once_per_entity_violations == 0
    assert len(res_uf.auto_positives) == 1
    assert res_uf.auto_positives[0].score.pair_id == "a__b"

    # Part B: Dumbbell graph — two tight 3-node cliques joined by ONE weak bridge (n2 -- n3)!
    # Iterative Tarjan bridge finder MUST cut ONLY the weak bridge!
    systems = ["sam", "sec", "lei", "fdic_cert", "ror", "wikidata_org"]
    ids = [
        "DMB000000001",
        "0003333331",
        "5493001KJTIIGC8Y1R12",
        "12345",
        "https://ror.org/012345678",
        "Q123456",
    ]
    d_cards = {
        f"n{i}": _make_org_card(
            f"n{i}",
            source_system=systems[i],
            source_identifier=ids[i],
            canonical_name="Dumbbell Labs LLC",
            state="NY",
            web_domain="dumbbell-labs.org",
            sha=SHA_A if i % 2 == 0 else SHA_B,
        )
        for i in range(6)
    }
    # Clique 1: (n0,n1), (n1,n2), (n0,n2) all p=0.99; Clique 2: (n3,n4), (n4,n5), (n3,n5) all p=0.99;
    # Weak bridge: (n2,n3) p=0.93 < bridge_min_p_cal=0.96!
    edge_specs = [
        ("n0", "n1", 0.99),
        ("n1", "n2", 0.99),
        ("n0", "n2", 0.99),
        ("n3", "n4", 0.99),
        ("n4", "n5", 0.99),
        ("n3", "n5", 0.99),
        ("n2", "n3", 0.93),
    ]
    frows = [
        extract_pair_features(d_cards[u], d_cards[v], pair_id=f"{u}__{v}")
        for u, v, _ in edge_specs
    ]
    logits = [5.0 if p > 0.95 else 2.6 for _, _, p in edge_specs]
    probs = [p for _, _, p in edge_specs]
    sc_db = compute_evidential_scores(frows, logits, probs)
    res_db = route_stage4_pairs(
        sc_db,
        d_cards,
        thresholds=Stage4Thresholds(
            tau_pos=0.90,
            delta_min=-1.0,
            u_max=0.35,
            bridge_min_p_cal=0.96,
            bridge_min_margin=-1.0,
            bridge_max_u=0.35,
        ),
    )
    assert res_db.audit.tarjan_bridge_cuts == 1
    assert len(res_db.clusters) == 2
    assert {set(cl).__len__() for cl in res_db.clusters} == {3}
    assert any(
        r.score.pair_id == "n2__n3"
        and r.route_reason == "tarjan_anti_chaining_weak_bridge"
        for r in res_db.residual_ambiguous
    )


def test_stage4_joint_partition_co_calibration() -> None:
    cards: dict[str, EntityCard] = {}
    frows = []
    logits = []
    probs = []
    truth: dict[str, int] = {}
    # 20 clean positive pairs (high prob, 2+ channels) + 10 false pairs (medium-high prob 0.86..0.91).
    for i in range(20):
        left_c = _make_org_card(
            f"tp_l{i}",
            source_system="sam",
            source_identifier=f"TPUEI{i:07d}",
            canonical_name=f"Vertex Bio {i}",
            state="CA",
            web_domain=f"vertexbio{i}.com",
        )
        right_c = _make_org_card(
            f"tp_r{i}",
            source_system="sec",
            source_identifier=f"{1000000000 + i:010d}",
            canonical_name=f"Vertex Bio {i}",
            state="CA",
            web_domain=f"vertexbio{i}.com",
            sha=SHA_B,
        )
        cards[left_c.card_id] = left_c
        cards[right_c.card_id] = right_c
        pid = f"{left_c.card_id}__{right_c.card_id}"
        frows.append(extract_pair_features(left_c, right_c, pair_id=pid))
        logits.append(4.8)
        probs.append(0.98)
        truth[pid] = 1
    for i in range(10):
        left_c = _make_org_card(
            f"fp_l{i}",
            source_system="sam",
            source_identifier=f"FPUEI{i:07d}",
            canonical_name=f"Delta Ventures {i}",
            state="TX",
            web_domain=f"deltav{i}.com",
        )
        right_c = _make_org_card(
            f"fp_r{i}",
            source_system="sec",
            source_identifier=f"{2000000000 + i:010d}",
            canonical_name=f"Delta Ventures {i}",
            state="TX",
            web_domain=f"deltav{i}.com",
            sha=SHA_B,
        )
        cards[left_c.card_id] = left_c
        cards[right_c.card_id] = right_c
        pid = f"{left_c.card_id}__{right_c.card_id}"
        frows.append(extract_pair_features(left_c, right_c, pair_id=pid))
        logits.append(2.0)
        probs.append(0.88)
        truth[pid] = 0

    scores = compute_evidential_scores(frows, logits, probs)
    report = co_calibrate_partition_thresholds(
        scores, truth, cards, target_cluster_precision=0.99
    )
    assert report.cluster_precision >= 0.99
    assert report.cluster_false_positives == 0
    assert report.cluster_true_positives == 20
    assert report.thresholds.tau_pos >= 0.90


# ---------------------------------------------------------------------------
# 5. Stage 5 Tests — VLDB 2026 Anti-Hallucination, Caps & Replay Cache
# ---------------------------------------------------------------------------


def test_stage5_vldb2026_hallucinated_locator_and_cross_validation() -> None:
    cfg = LLMResidualConfig(min_match_confidence=0.85)
    left = _make_org_card(
        "s5_l",
        source_system="sam",
        source_identifier="S5UEI0000001",
        canonical_name="Polaris Grid Storage LLC",
        state="NV",
        evidence=(
            _ev(
                "canonical_name",
                "sam",
                f"spicy-regs:sam@sha256:{SHA_A}#id=S5UEI0000001",
                "Polaris Grid Storage LLC",
                sha=SHA_A,
            ),
            _ev(
                "address",
                "sam",
                f"spicy-regs:sam@sha256:{SHA_A}#addr=1",
                "1209 ORANGE ST | WILMINGTON | DE",
                sha=SHA_A,
            ),
        ),
    )
    right = _make_org_card(
        "s5_r",
        source_system="sec",
        source_identifier="0005559991",
        canonical_name="Polaris Grid Storage Inc",
        state="NV",
        evidence=(
            _ev(
                "canonical_name",
                "sec",
                f"spicy-regs:sec@sha256:{SHA_B}#cik=0005559991",
                "Polaris Grid Storage Inc",
                sha=SHA_B,
            ),
            _ev(
                "address",
                "sec",
                f"spicy-regs:sec@sha256:{SHA_B}#addr=1",
                "1209 ORANGE ST | WILMINGTON | DE",
                sha=SHA_B,
            ),
        ),
    )
    pkt = build_pair_packet("s5_l__s5_r", left, right, blocking_group="g1", config=cfg)

    # 1. Hallucinated locator ID ("L99" not in allowed_locator_ids) -> IMMEDIATE AUTO-ABSTAIN!
    d_hall = validate_llm_response(
        pkt,
        {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.97,
            "evidence_locator_ids": ["L1", "L99", "R1"],
            "conflict_flags": [],
        },
        config=cfg,
    )
    assert d_hall.final_verdict == "abstain"
    assert d_hall.abstain_reason == "hallucinated_locator"
    assert d_hall.hallucinated_locator_ids == ("L99",)
    assert d_hall.expanded_locators == ()

    # 2. Extra prose key ("rationale" / "explanation") -> schema_violation auto-abstain!
    d_prose = validate_llm_response(
        pkt,
        {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.95,
            "evidence_locator_ids": ["L2", "R2"],
            "conflict_flags": [],
            "explanation": "Because both entities share the same name and address.",
        },
        config=cfg,
    )
    assert d_prose.final_verdict == "abstain"
    assert d_prose.abstain_reason == "schema_violation"

    # 3. Malformed JSON / NaN confidence -> schema_violation auto-abstain!
    assert (
        validate_llm_response(pkt, "{not valid json", config=cfg).abstain_reason
        == "schema_violation"
    )
    assert (
        validate_llm_response(
            pkt,
            {
                "pair_id": pkt.pair_id,
                "verdict": "match",
                "confidence": float("nan"),
                "evidence_locator_ids": ["L2", "R2"],
                "conflict_flags": [],
            },
            config=cfg,
        ).abstain_reason
        == "schema_violation"
    )

    # 4. Conflict flags present -> auto-abstain!
    d_flag = validate_llm_response(
        pkt,
        {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.95,
            "evidence_locator_ids": ["L2", "R2"],
            "conflict_flags": ["state_conflict"],
        },
        config=cfg,
    )
    assert d_flag.final_verdict == "abstain"
    assert d_flag.abstain_reason == "conflict_flags_present"

    # 5. Missing right-side locator (L-only) -> auto-abstain!
    d_one = validate_llm_response(
        pkt,
        {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.95,
            "evidence_locator_ids": ["L2"],
            "conflict_flags": [],
        },
        config=cfg,
    )
    assert d_one.final_verdict == "abstain"
    assert d_one.abstain_reason == "missing_two_sided_locators"

    # 6. Stoplisted statutory-agent address locators only ("L1" & "R1" are address fields sorted before canonical_name)!
    addr_l = next(
        k
        for k, v in pkt.locator_map.items()
        if k.startswith("L") and v.field_name == "address"
    )
    addr_r = next(
        k
        for k, v in pkt.locator_map.items()
        if k.startswith("R") and v.field_name == "address"
    )
    d_stop = validate_llm_response(
        pkt,
        {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.96,
            "evidence_locator_ids": [addr_l, addr_r],
            "conflict_flags": [],
        },
        config=cfg,
    )
    assert d_stop.final_verdict == "abstain"
    assert d_stop.abstain_reason == "stoplisted_evidence_only"

    # 7. Lineage-copied single-source locators (ROR + Wikidata -> D7 collapses to 1!) -> auto-abstain!
    ror_l = _make_org_card(
        "lin_l",
        source_system="ror",
        source_identifier="https://ror.org/012345678",
        canonical_name="Pacific Ocean Institute",
        evidence=(
            _ev(
                "canonical_name",
                "ror",
                f"spicy-regs:ror@sha256:{SHA_A}#id=1",
                "Pacific Ocean Institute",
                sha=SHA_A,
            ),
        ),
    )
    wd_r = _make_org_card(
        "lin_r",
        source_system="wikidata_org",
        source_identifier="Q999111",
        canonical_name="Pacific Ocean Institute",
        evidence=(
            _ev(
                "canonical_name",
                "wikidata_org",
                f"spicy-regs:wd@sha256:{SHA_B}#id=Q999111",
                "Pacific Ocean Institute",
                sha=SHA_B,
            ),
        ),
    )
    pkt_lin = build_pair_packet(
        "lin_l__lin_r", ror_l, wd_r, blocking_group="g_lin", config=cfg
    )
    d_lin = validate_llm_response(
        pkt_lin,
        {
            "pair_id": pkt_lin.pair_id,
            "verdict": "match",
            "confidence": 0.95,
            "evidence_locator_ids": ["L1", "R1"],
            "conflict_flags": [],
        },
        config=cfg,
    )
    assert d_lin.final_verdict == "abstain"
    assert d_lin.abstain_reason == "single_lineage_collapsed"

    # 8. Valid two-sided independent-lineage match (SAM + SEC canonical_name) -> verified match, ZERO prose!
    name_l = next(
        k
        for k, v in pkt.locator_map.items()
        if k.startswith("L") and v.field_name == "canonical_name"
    )
    name_r = next(
        k
        for k, v in pkt.locator_map.items()
        if k.startswith("R") and v.field_name == "canonical_name"
    )
    d_ok = validate_llm_response(
        pkt,
        {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.94,
            "evidence_locator_ids": [name_l, name_r],
            "conflict_flags": [],
        },
        config=cfg,
    )
    assert d_ok.final_verdict == "match"
    assert len(d_ok.expanded_locators) == 2
    assert len(d_ok.independent_channels) == 2
    prov = d_ok.structured_provenance()
    assert "locators=[" in prov
    assert SHA_A[:12] in prov and SHA_B[:12] in prov


def test_stage5_budget_caps_canary_limit_and_replay_cache(tmp_path: Path) -> None:
    # Hard fail-closed config validation:
    with pytest.raises(ValueError, match="max_pairs_per_run"):
        LLMResidualConfig(max_pairs_per_run=2001)
    with pytest.raises(ValueError, match="max_usd_cost"):
        LLMResidualConfig(max_usd_cost=25.01)
    assert (
        LLMResidualConfig(max_pairs_per_run=2000, canary_mode=True).effective_max_pairs
        == 500
    )

    # 8 eligible pairs with max_pairs_per_run=5 and batch_size=3 -> 5 called in 2 batches, 3 budget-deferred!
    cards: dict[str, EntityCard] = {}
    frows = []
    for i in range(8):
        left_c = _make_org_card(
            f"b_l{i}",
            source_system="sam",
            source_identifier=f"BUEI000000{i}",
            canonical_name=f"Titan Foundry {i}",
            state="PA",
            link_degree=5,
        )
        right_c = _make_org_card(
            f"b_r{i}",
            source_system="sec",
            source_identifier=f"000444000{i}",
            canonical_name=f"Titan Foundry {i}",
            state="PA",
            link_degree=5,
            sha=SHA_B,
        )
        cards[left_c.card_id] = left_c
        cards[right_c.card_id] = right_c
        frows.append(
            extract_pair_features(
                left_c,
                right_c,
                pair_id=f"{left_c.card_id}__{right_c.card_id}",
                blocking_group="blk_shared",
            )
        )

    scores = compute_evidential_scores(frows, [1.2] * 8, [0.75] * 8)
    st4 = route_stage4_pairs(scores, cards)
    assert len(st4.residual_ambiguous) == 8

    cache_file = tmp_path / "llm_replay_cache.jsonl"
    cfg = LLMResidualConfig(max_pairs_per_run=5, batch_size=3, cache_path=cache_file)

    def _responder(pkt: PairPacket) -> dict[str, Any]:
        nl = next(
            k
            for k, v in pkt.locator_map.items()
            if k.startswith("L") and v.field_name == "canonical_name"
        )
        nr = next(
            k
            for k, v in pkt.locator_map.items()
            if k.startswith("R") and v.field_name == "canonical_name"
        )
        return {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.92,
            "evidence_locator_ids": [nl, nr],
            "conflict_flags": [],
        }

    client = MockLLMClient(_responder)
    res1 = run_stage5_llm_residual(
        st4.residual_ambiguous, cards, llm_client=client, config=cfg
    )
    assert res1.stats.llm_pairs_called == 5
    assert res1.stats.llm_batches_called == 2  # batch of 3 + batch of 2
    assert res1.stats.budget_deferred_pairs == 3
    assert res1.stats.stop_reason == "max_pairs_per_run_reached"
    assert res1.stats.verified_matches == 5
    assert cache_file.is_file()

    # Second run loading replay cache from disk: first 5 served from cache (0 LLM calls for those 5)!
    client2 = MockLLMClient(_responder)
    res2 = run_stage5_llm_residual(
        st4.residual_ambiguous[:5],
        cards,
        llm_client=client2,
        config=LLMResidualConfig(max_pairs_per_run=5, batch_size=3),
        replay_cache=ReplayCache.load_jsonl(cache_file),
    )
    assert res2.stats.cache_hits == 5
    assert res2.stats.llm_pairs_called == 0
    assert res2.stats.usd_cost_spent == 0.0
    assert res2.stats.verified_matches == 5
    assert len(client2.calls) == 0


# ---------------------------------------------------------------------------
# 6. Commit Boundary Gates, Exact Precision Math & Real Challenge Check
# ---------------------------------------------------------------------------


def _write_receipt_file(
    tmp_path: Path,
    filename: str,
    *,
    stratum: str,
    method_version: str = "er-cascade-stage4@1.0.0",
    frame_N_h: int = 500,
    sample_n: int = 299,
    successes: int = 299,
    reviewer_family: str = "independent-blind-human-audit",
    bound_method: Any = "clopper_pearson_one_sided_95",
) -> BlindAuditReceipt:
    """Write a canonical digest-pinned blind-audit receipt JSON file and return ``BlindAuditReceipt``."""
    p = tmp_path / filename
    payload = {
        "stratum": stratum,
        "method_version": method_version,
        "reviewer_family": reviewer_family,
        "bound_method": bound_method,
        "frame_N_h": frame_N_h,
        "sample_n": sample_n,
        "successes": successes,
    }
    raw = json.dumps(payload, sort_keys=True).encode("utf-8")
    p.write_bytes(raw)
    return BlindAuditReceipt(
        stratum=stratum,
        method_version=method_version,
        expected_sha256=sha256(raw).hexdigest(),
        frame_N_h=frame_N_h,
        sample_n=sample_n,
        successes=successes,
        reviewer_family=reviewer_family,
        bound_method=bound_method,
        receipt_path=p,
    )


def test_commit_boundary_exact_precision_bounds_and_four_gates(
    tmp_path: Path,
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # Verify exact Wilson and Clopper-Pearson math!
    w1_200 = wilson_one_sided_95_lb(200, 200)
    cp_200 = clopper_pearson_one_sided_95_lb(200, 200)
    assert 0.9866 < w1_200 < 0.9867  # 0.98665 < 0.99!
    assert cp_200 < 0.99

    assert wilson_one_sided_95_lb(267, 267) < 0.99
    assert wilson_one_sided_95_lb(268, 268) >= 0.99

    assert clopper_pearson_one_sided_95_lb(298, 298) < 0.99
    assert clopper_pearson_one_sided_95_lb(299, 299) >= 0.99

    assert wilson_two_sided_95_lb(380, 380) < 0.99
    assert wilson_two_sided_95_lb(381, 381) >= 0.99

    # 200/200 MUST FAIL CLOSED under BOTH Wilson 1s and Clopper-Pearson 1s (with real digest-pinned files)!
    rec_200_w1 = _write_receipt_file(
        tmp_path,
        "audit_200_w1.json",
        stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
        sample_n=200,
        successes=200,
        bound_method="wilson_one_sided_95",
    )
    with pytest.raises(CascadeGateError, match="0.99"):
        verify_blind_audit_receipt(rec_200_w1, emitted_positive_count=10)

    rec_200_cp = _write_receipt_file(
        tmp_path,
        "audit_200_cp.json",
        stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
        sample_n=200,
        successes=200,
        bound_method="clopper_pearson_one_sided_95",
    )
    with pytest.raises(CascadeGateError, match="0.99"):
        verify_blind_audit_receipt(rec_200_cp, emitted_positive_count=10)

    # 299/299 Clopper-Pearson with verified digest file CLEARS >= 0.99!
    rec_299 = _write_receipt_file(
        tmp_path,
        "blind_audit_299.json",
        stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
        sample_n=299,
        successes=299,
        bound_method="clopper_pearson_one_sided_95",
    )
    ver_cp = verify_blind_audit_receipt(rec_299, emitted_positive_count=10)
    assert ver_cp.clopper_pearson_1s_lb >= 0.99
    assert ver_cp.wilson_1s_lb >= 0.99

    # 268/268 one-sided Wilson with verified digest file CLEARS >= 0.99!
    rec_268 = _write_receipt_file(
        tmp_path,
        "blind_audit_268_w1.json",
        stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
        frame_N_h=400,
        sample_n=268,
        successes=268,
        bound_method="wilson_one_sided_95",
    )
    ver_w1 = verify_blind_audit_receipt(rec_268, emitted_positive_count=10)
    assert ver_w1.governing_lower_bound >= 0.99

    # Circular reviewer_family (blind-neon-review-v2) MUST FAIL CLOSED!
    rec_circ = _write_receipt_file(
        tmp_path,
        "blind_audit_circular.json",
        stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
        sample_n=300,
        successes=300,
        reviewer_family="blind-neon-review-v2",
    )
    with pytest.raises(CascadeGateError, match="circular"):
        verify_blind_audit_receipt(rec_circ, emitted_positive_count=5)

    # Real evaluation/challenge.jsonl (367 base + 2 Wave 4 org negatives = 369 items!) Gate 2 verification:
    clean_ch = verify_challenge_zero_regressions([], [])
    assert clean_ch.total_items_checked == 369
    assert clean_ch.passed is True

    # Inject a false positive on real challenge item ch-fa35235c1c05 (ror vs wikidata_org, expected="different")!
    ch_bad_l = _make_org_card(
        "ch_l",
        source_system="ror",
        source_identifier="https://ror.org/036554539",
        canonical_name="Hospital Unit",
    )
    ch_bad_r = _make_org_card(
        "ch_r",
        source_system="wikidata_org",
        source_identifier="Q7895038",
        canonical_name="University System",
        sha=SHA_B,
    )
    bad_ch = verify_challenge_zero_regressions([(ch_bad_l, ch_bad_r)])
    assert bad_ch.passed is False
    assert any("ch-fa35235c1c05" in r for r in bad_ch.regressions)

    # Inject a false negative on real challenge item ch-9cd684b708af (expected="same")!
    ch_same_l = _make_org_card(
        "ch_sl",
        source_system="ipeds_unitid",
        source_identifier="241377",
        canonical_name="Caribbean University",
    )
    ch_same_r = _make_org_card(
        "ch_sr",
        source_system="wikidata_org",
        source_identifier="Q5039438",
        canonical_name="Caribbean University",
        sha=SHA_B,
    )
    bad_neg = verify_challenge_zero_regressions([], [(ch_same_l, ch_same_r)])
    assert bad_neg.passed is False
    assert any("ch-9cd684b708af" in r for r in bad_neg.regressions)


# ---------------------------------------------------------------------------
# 7. Full connector_engine Integration (_validate_connector_output_duckdb,
#    run_connectors Stages 1-4, open_held_keys, stream_4b.json SQL guard!)
# ---------------------------------------------------------------------------


def test_connector_engine_full_integration_open_held_keys_and_sql_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # 1. Load fragments/stream_4b.json and register its rulings in connector_engine (Phase A convention).
    frag = json.loads(FRAGMENT_PATH.read_text(encoding="utf-8"))
    assert frag["stream"] == "4B"
    assert RULING_RESIDUAL_HELD in frag["rulings"]
    assert RULING_BUDGET_DEFERRED_HELD in frag["rulings"]
    assert frag["precision_py_handoff"]["org_precision_gate"]["threshold"] == 0.99

    patched_rulings = {
        **connector_engine.RULINGS,
        **{
            rid: Ruling(int(r["section"]), str(r["disposition"]), str(r["text"]))
            for rid, r in frag["rulings"].items()
        },
    }
    monkeypatch.setattr(connector_engine, "RULINGS", patched_rulings)

    # 2. Build a real frozen compact DDK base snapshot (just like tests/test_connector_engine.py).
    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    seed_res = build_seed_release(
        tmp_path / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=seed_res.catalog_dir,
        data_dir=seed_res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Query two real active publishable organizations from the frozen base snapshot!
    con = duckdb.connect(":memory:")
    try:
        con.register("orgs", con.read_parquet(str(base.tables["linked/organizations"])))
        con.register(
            "ids", con.read_parquet(str(base.tables["linked/entity-identifiers"]))
        )
        pub_orgs = con.execute(
            """
            SELECT o.org_id, o.canonical_name, i.source_system, i.source_identifier
            FROM orgs AS o
            JOIN ids AS i ON i.org_id = o.org_id AND i.is_primary = TRUE
            WHERE o.status = 'active' AND o.audience = 'publishable'
              AND i.source_system IN ('sam', 'sec', 'lei', 'fdic_cert', 'ror')
            ORDER BY o.org_id
            """
        ).fetchall()
    finally:
        con.close()
    assert len(pub_orgs) >= 2
    org1_id, org1_name, org1_sys, org1_ident = pub_orgs[0]
    org2_id, org2_name, org2_sys, org2_ident = pub_orgs[1]

    # Pin a synthetic Stream 4A statutory-agent stoplist Parquet via EngineOptions.input_pins!
    stoplist_parquet = tmp_path / "state_statutory_agent_stoplist.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entry_kind": "address",
                    "normalized_key": "777 HIGH FANOUT RA BLVD | DOVER | DE",
                    "distinct_charter_count": 64,
                    "jurisdictions": "US-DE",
                    "source_basis": "dynamic_fanout_gt_20",
                }
            ]
        ),
        stoplist_parquet,
    )
    stoplist_sha = sha256(stoplist_parquet.read_bytes()).hexdigest()
    stoplist_pin = ConnectorInputPin(
        system="sam",
        provenance="derived_pinned",
        path=stoplist_parquet,
        sha256=stoplist_sha,
        observed_at="2026-12-24T00:00:00Z",
        scope="Wave 4A statutory-agent stoplist pin bound into Wave 4B cascade.",
    )

    # Create entity cards backed by the pinned SHA so _validate_connector_output_duckdb passes source_sha256!
    card_1 = _make_org_card(
        "e2e_1",
        entity_id=org1_id,
        source_system=org1_sys,
        source_identifier=org1_ident,
        canonical_name="Aurora Precision Systems LLC",
        state="VA",
        city="Reston",
        street_address="1200 Sunrise Valley Dr",
        zip5="20191",
        web_domain="aurora-precision-test.org",
        sha=stoplist_sha,
    )
    card_2 = _make_org_card(
        "e2e_2",
        entity_id=org2_id,
        source_system=org2_sys if org2_sys != org1_sys else "sec",
        source_identifier=org2_ident if org2_sys != org1_sys else "0001234567",
        canonical_name="Aurora Precision Systems Inc",
        state="VA",
        city="Reston",
        street_address="1200 Sunrise Valley Drive Suite 200",
        zip5="20191",
        web_domain="aurora-precision-test.org",
        sha=stoplist_sha,
    )
    # Add a genuinely ambiguous Stage 4 residual pair (single lineage-copied channel ROR + Wikidata,
    # differing addresses & no domain -> high uncertainty u > u_max -> Stage 4 residual_ambiguous ->
    # Stage 5 hits max_pairs_per_run=0 -> emits RULING_BUDGET_DEFERRED_HELD!).
    card_3 = _make_org_card(
        "e2e_3",
        source_system="ror",
        source_identifier="https://ror.org/05x2bcf33",
        canonical_name="Beacon Hill Analytics",
        state="MA",
        city="Boston",
        street_address="10 Beacon St",
        zip5="02108",
        link_degree=5,
        sha=stoplist_sha,
    )
    card_4 = _make_org_card(
        "e2e_4",
        source_system="wikidata_org",
        source_identifier="Q98765432",
        canonical_name="Beacon Hill Analytics",
        state="MA",
        city="Cambridge",
        street_address="99 Mt Auburn St",
        zip5="02138",
        link_degree=5,
        sha=stoplist_sha,
    )

    # Run default emit_mode="review_queue" with max_pairs_per_run=0 so Stage 5 exercises budget deferral cleanly!
    connector = ErCascadeConnector(
        cards=[card_1, card_2, card_3, card_4],
        calibration_artifact=calibrated_stage3_artifact,
        config=CascadeConfig(
            emit_mode="review_queue",
            llm_residual=LLMResidualConfig(max_pairs_per_run=0),
        ),
        llm_client=MockLLMClient(
            lambda p: {
                "pair_id": p.pair_id,
                "verdict": "abstain",
                "confidence": 0.5,
                "evidence_locator_ids": [],
                "conflict_flags": [],
            }
        ),
        source_pins=(stoplist_pin,),
    )

    # First verify direct _validate_connector_output_duckdb() on extract() output!
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base.tables,
        scratch_dir=tmp_path / "scratch_direct",
        input_pins={"statutory_agent_stoplist": stoplist_pin},
    )
    out = connector.extract(ctx)
    assert out.entity_obs.num_rows == 0
    assert out.id_claim.num_rows == 0
    assert out.rel_claim.num_rows == 0
    assert out.label_claim.num_rows == 0
    assert out.judgement_or_queue.num_rows >= 2

    _validate_connector_output_duckdb(
        connector,
        out,
        allowed_source_shas=frozenset({stoplist_sha}),
        allow_tier2_mint=True,
    )

    # Also test a second companion connector emitting a positive judgement on org1 (which is HELD by ErCascadeConnector!)
    # to prove connector_engine's `open_held_keys` blocks positive judgements on held ER cascade keys!
    @dataclass
    class _AttemptPositiveOnHeldConnector:
        name: str = "test-held-probe"
        version: str = "1.0.0"
        export_tier: ExportTier = "public_clean"
        mint_tier: MintTier = "tier1_minted"
        statutory_wall_attestation: StatutoryWallAttestation = field(
            default_factory=lambda: StatutoryWallAttestation(
                True, True, True, True, True
            )
        )
        raw_visual_review_ref: RawVisualReviewRef = field(
            default_factory=lambda: RawVisualReviewRef(
                ticket_id="ss-test-4b",
                review_doc_path="evaluation/visual-reviews/test.md",
                original_path="raw/test.parquet",
                original_sha256=stoplist_sha,
                locator_or_page="row#1",
                viewed_image_path="evaluation/visual-reviews/test.png",
                sample_limits="Test probe",
                disposition="valid",
            )
        )
        lineage_entry_ref: str = "evaluation/lineage.md#er-cascade-wave4b"
        identifier_systems: tuple[str, ...] = ()
        relationship_types: tuple[str, ...] = ()
        asserters: tuple[str, ...] = ()

        def extract(self, _ctx: ConnectorContext) -> ConnectorOutput:
            base_empty = empty_connector_output(source_pins=(stoplist_pin,))
            jq = pa.Table.from_pylist(
                [
                    {
                        "record_kind": "judgement",
                        "entity_kind": "organization",
                        "left_source_system": org1_sys,
                        "left_source_identifier": org1_ident,
                        "right_source_system": org2_sys
                        if org2_sys != org1_sys
                        else "sec",
                        "right_source_identifier": org2_ident
                        if org2_sys != org1_sys
                        else "0001234567",
                        "verdict_or_proposed": "positive",
                        "evidence_grade": "E4",
                        "method_version": "probe-test@1.0.0",
                        "actor": "probe-test",
                        "created_at": datetime(2026, 12, 24, 0, 0, tzinfo=UTC),
                        "retracted_at": None,
                        "rationale_or_detail": f"locators=[{stoplist_sha[:12]}:probe]",
                        "audience": "publishable",
                        "category": None,
                        "reason": None,
                        "locator": f"spicy-regs:probe@sha256:{stoplist_sha}#1",
                        "disposition": None,
                        "ruling": None,
                        "source_sha256": stoplist_sha,
                    }
                ],
                schema=JUDGEMENT_OR_QUEUE_SCHEMA,
            )
            return ConnectorOutput(
                entity_obs=base_empty.entity_obs,
                id_claim=base_empty.id_claim,
                rel_claim=base_empty.rel_claim,
                label_claim=base_empty.label_claim,
                judgement_or_queue=jq,
                source_pins=(stoplist_pin,),
            )

    out_dir = tmp_path / "engine_out_review"
    eng_res = run_connectors(
        base,
        [connector, _AttemptPositiveOnHeldConnector()],
        output_dir=out_dir,
        ledger=ledger_tail,
        options=EngineOptions(
            as_of=AS_OF,
            input_pins={"statutory_agent_stoplist": stoplist_pin},
        ),
    )

    # Verify review_queue landed er-cascade rows AND open_held_keys quarantined the concurrent positive judgement!
    q_rows = pq.read_table(
        eng_res.tables_dir / "linked/review-queue.parquet"
    ).to_pylist()
    j_rows = pq.read_table(
        eng_res.tables_dir / "linked/entity-judgements.parquet"
    ).to_pylist()

    er_q = [
        r for r in q_rows if str(r.get("method_version", "")).startswith("er-cascade")
    ]
    assert len(er_q) >= 2
    assert all(r["disposition"] == "held" for r in er_q)
    assert any(r["ruling"] == RULING_RESIDUAL_HELD for r in er_q)
    assert any(r["ruling"] == RULING_BUDGET_DEFERRED_HELD for r in er_q)

    # Verify probe positive judgement was NOT admitted into entity_judgements (blocked by open_held_keys!).
    assert not any(r["method_version"] == "probe-test@1.0.0" for r in j_rows)
    assert any(
        r["method_version"] == "probe-test@1.0.0"
        and "open held review_queue row blocks positive judgement"
        in str(r.get("reason", ""))
        for r in q_rows
    )

    # Verify stream_4b.json SQL guard `guard:er-cascade-no-prose-rationale` passes with 0 violations in DuckDB!
    # (Translate DataFusion regexp_like -> DuckDB regexp_matches for DuckDB verification.)
    sql_guard = frag["guards"]["sql_guards"][0]["query"].replace(
        "regexp_like(", "regexp_matches("
    )
    gcon = duckdb.connect(":memory:")
    try:
        gcon.register(
            "entity_judgements",
            pq.read_table(eng_res.tables_dir / "linked/entity-judgements.parquet"),
        )
        gcon.register(
            "review_queue",
            pq.read_table(eng_res.tables_dir / "linked/review-queue.parquet"),
        )
        violations = int(gcon.execute(sql_guard).fetchone()[0])
        assert violations == 0

        # Negative test of the SQL guard itself: inject a prose rationale and prove the guard catches it!
        gcon.execute(
            "CREATE TEMP TABLE bad_j AS SELECT * FROM entity_judgements LIMIT 0;"
            "INSERT INTO bad_j VALUES ('jdg-bad1', 'organization', 'sam', 'A', 'sec', 'B', 'positive', 'E4', "
            "'er-cascade-stage5@1.0.0', 'er-cascade:stage5', TIMESTAMPTZ '2026-12-24 00:00:00+00', NULL, "
            "'explanation=Because the two entities look identical', 'publishable');"
        )
        gcon.unregister("entity_judgements")
        gcon.execute("CREATE TEMP VIEW entity_judgements AS SELECT * FROM bad_j")
        assert int(gcon.execute(sql_guard).fetchone()[0]) == 1
    finally:
        gcon.close()

    # 3. Verify opt-in emit_mode="judgement" end-to-end through REAL connector_engine.run_connectors()!
    #    (a) Stage 4C-admissible mention -> base org pair lands directly in linked/entity-judgements.parquet!
    #    (b) Cross-entity distinct-entity_id pair routes cleanly to review_queue + cross_entity_merge_proposals
    #        with ZERO bogus `identifier-conflict` quarantines!
    mention_id = mention_identifier("er-test", "Aurora Precision Systems")
    card_mention = _make_org_card(
        "e2e_mention",
        source_system="org_mention",
        source_identifier=mention_id,
        canonical_name="Aurora Precision Systems LLC",
        state="VA",
        city="Reston",
        street_address="1200 Sunrise Valley Dr",
        zip5="20191",
        web_domain="aurora-precision-test.org",
        sha=stoplist_sha,
    )
    card_2_sys = org2_sys if org2_sys != org1_sys else "sec"
    card_2_ident = org2_ident if org2_sys != org1_sys else "0001234567"
    card_org_cross_a = _make_org_card(
        "e2e_cross_a",
        entity_id=org1_id,
        source_system=org1_sys,
        source_identifier=org1_ident,
        canonical_name="Solstice Quantum Photonics LLC",
        state="CO",
        city="Boulder",
        street_address="900 Pearl St",
        zip5="80302",
        web_domain="solstice-photonics-test.org",
        sha=stoplist_sha,
    )
    card_org_cross_b = _make_org_card(
        "e2e_cross_b",
        entity_id=org2_id,
        source_system=card_2_sys,
        source_identifier=card_2_ident,
        canonical_name="Solstice Quantum Photonics Inc",
        state="CO",
        city="Boulder",
        street_address="900 Pearl Street Suite 10",
        zip5="80302",
        web_domain="solstice-photonics-test.org",
        sha=stoplist_sha,
    )
    stratum_mention = stratum_key_for_pair(
        "organization", "org_mention", org1_sys, "er-cascade-stage4@1.0.0"
    )
    stratum_cross = stratum_key_for_pair(
        "organization", org1_sys, card_2_sys, "er-cascade-stage4@1.0.0"
    )
    rec_mention = _write_receipt_file(
        tmp_path,
        "er_cascade_299_mention.json",
        stratum=stratum_mention,
        method_version="er-cascade-stage4@1.0.0",
        frame_N_h=500,
        sample_n=299,
        successes=299,
    )
    rec_cross = _write_receipt_file(
        tmp_path,
        "er_cascade_299_cross.json",
        stratum=stratum_cross,
        method_version="er-cascade-stage4@1.0.0",
        frame_N_h=500,
        sample_n=299,
        successes=299,
    )

    # Run 3a: Mention-to-org positive admitted cleanly into linked/entity-judgements.parquet!
    judgement_mention_conn = ErCascadeConnector(
        cards=[card_1, card_mention],
        calibration_artifact=calibrated_stage3_artifact,
        config=CascadeConfig(
            emit_mode="judgement",
            stage4_thresholds=Stage4Thresholds(
                tau_pos=0.80, u_max=0.35, delta_min=0.10
            ),
        ),
        blind_audit_receipt=rec_mention,
        source_pins=(stoplist_pin,),
    )
    out_j_dir = tmp_path / "engine_out_judgement_admit"
    eng_j_res = run_connectors(
        base,
        [judgement_mention_conn],
        output_dir=out_j_dir,
        ledger=ledger_tail,
        options=EngineOptions(
            as_of=AS_OF,
            input_pins={"statutory_agent_stoplist": stoplist_pin},
        ),
    )
    j_admitted = [
        r
        for r in pq.read_table(
            eng_j_res.tables_dir / "linked/entity-judgements.parquet"
        ).to_pylist()
        if r.get("method_version") == "er-cascade-stage4@1.0.0"
    ]
    q_conflicts = [
        r
        for r in pq.read_table(
            eng_j_res.tables_dir / "linked/review-queue.parquet"
        ).to_pylist()
        if r.get("method_version") == "er-cascade-stage4@1.0.0"
        and r.get("category") == "identifier-conflict"
    ]
    assert len(j_admitted) == 1
    assert j_admitted[0]["judgement"] == "positive"
    assert STRUCTURED_POSITIVE_RATIONALE_RE.fullmatch(j_admitted[0]["rationale"])
    assert len(q_conflicts) == 0  # ZERO Stage 4C quarantines!

    # Run 3b: Cross-entity distinct entity_ids routed cleanly as cross_entity_merge_proposal (0 identifier-conflict!).
    judgement_cross_conn = ErCascadeConnector(
        cards=[card_org_cross_a, card_org_cross_b],
        calibration_artifact=calibrated_stage3_artifact,
        config=CascadeConfig(
            emit_mode="judgement",
            stage4_thresholds=Stage4Thresholds(
                tau_pos=0.80, u_max=0.35, delta_min=0.10
            ),
        ),
        blind_audit_receipt=rec_cross,
        source_pins=(stoplist_pin,),
    )
    out_cross_dir = tmp_path / "engine_out_judgement_cross"
    eng_cross_res = run_connectors(
        base,
        [judgement_cross_conn],
        output_dir=out_cross_dir,
        ledger=ledger_tail,
        options=EngineOptions(
            as_of=AS_OF,
            input_pins={"statutory_agent_stoplist": stoplist_pin},
        ),
    )
    assert judgement_cross_conn.last_result is not None
    assert len(judgement_cross_conn.last_result.cross_entity_merge_proposals) == 1
    q_cross_rows = [
        r
        for r in pq.read_table(
            eng_cross_res.tables_dir / "linked/review-queue.parquet"
        ).to_pylist()
        if r.get("method_version") == "er-cascade-stage4@1.0.0"
    ]
    assert len(q_cross_rows) == 1
    assert q_cross_rows[0]["category"] == RULING_RESIDUAL_HELD
    assert q_cross_rows[0]["ruling"] == RULING_RESIDUAL_HELD
    assert q_cross_rows[0]["reason"] == "cross_entity_merge_proposal_for_ledger_closure"
    assert "cross_entity_merge_proposal=1" in q_cross_rows[0]["detail"]
    assert not any(r["category"] == "identifier-conflict" for r in q_cross_rows)


def test_statutory_wall_8872_fragment_no_false_positive_and_stage5_transitive_cut(
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # 1. Numeric '8872' inside #fragment (e.g. #owner_cik=0001188727) MUST NOT false-positive,
    #    while 'irs527_form8872' in the table path MUST be blocked!
    ok_card = _make_org_card(
        "ok_cik",
        source_system="sec",
        source_identifier="0001188727",
        canonical_name="Safe Issuer Corp",
        source_table="sec_issuers",
    )
    bad_8872 = _make_org_card(
        "bad_8872",
        source_system="sam",
        source_identifier="BADUEI008872",
        canonical_name="Form 8872 Contributor Table",
        source_table="irs527_form8872_contributions",
    )
    blk = run_stage1_blocking([ok_card, bad_8872])
    assert "ok_cik" in blk.admitted_cards
    assert "bad_8872" not in blk.admitted_cards
    assert any(
        e.item_key == "bad_8872" and e.reason == "statutory_wall_52_usc_30111_a_4"
        for e in blk.excluded_cards
    )

    # 2. Combined Stage 4 + Stage 5 Guarded UF demotes a Stage 5 LLM match that would
    #    create a transitive once_per_entity collision (A sam:1 ~ B sec:1 ~ C sam:2)!
    a = _make_org_card(
        "s5t_a",
        source_system="sam",
        source_identifier="TRNUEI000001",
        canonical_name="Orion Marine Robotics LLC",
        state="VA",
        city="Norfolk",
        street_address="300 Waterside Dr",
        zip5="23510",
        web_domain="orion-marine.io",
        sha=SHA_A,
    )
    b = _make_org_card(
        "s5t_b",
        source_system="sec",
        source_identifier="0006667771",
        canonical_name="Orion Marine Robotics Inc",
        state="VA",
        city="Norfolk",
        street_address="300 Waterside Drive",
        zip5="23510",
        web_domain="orion-marine.io",
        sha=SHA_B,
    )
    # C shares name+state with B (diff addr/domain) so B~C lands in Stage 4 residual -> Stage 5!
    # Even if LLM says "match" for B~C with valid locators, combined Guarded UF MUST cut it
    # because A (sam:TRNUEI000001) and C (sam:TRNUEI000002) have colliding SAM UEIs!
    c = _make_org_card(
        "s5t_c",
        source_system="sam",
        source_identifier="TRNUEI000002",
        canonical_name="Orion Marine Robotics LLC",
        state="VA",
        city="Richmond",
        street_address="999 Broad St",
        zip5="23219",
        web_domain=None,
        sha=SHA_C,
    )

    def _always_match_responder(pkt: PairPacket) -> dict[str, Any]:
        nl = next(
            k
            for k, v in pkt.locator_map.items()
            if k.startswith("L") and v.field_name == "canonical_name"
        )
        nr = next(
            k
            for k, v in pkt.locator_map.items()
            if k.startswith("R") and v.field_name == "canonical_name"
        )
        return {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.94,
            "evidence_locator_ids": [nl, nr],
            "conflict_flags": [],
        }

    res = run_er_cascade(
        [a, b, c],
        calibration_artifact=calibrated_stage3_artifact,
        config=CascadeConfig(
            emit_mode="review_queue",
            stage4_thresholds=Stage4Thresholds(
                tau_pos=0.80, u_max=0.35, delta_min=-1.0
            ),
        ),
        llm_client=MockLLMClient(_always_match_responder),
    )
    assert res.final_partition_audit.once_per_entity_violations == 0
    assert res.final_partition_audit.transitive_negative_violations == 0
    # At most one of (a,b) or (b,c) may be in final_positive_pairs — NEVER both!
    assert len(res.final_positive_pairs) <= 1


# ---------------------------------------------------------------------------
# 8. Round-1 Blind-Review Regression Suite (ALL P0, P1 & P2 Findings!)
# ---------------------------------------------------------------------------


def test_p0_2_gate3_wrong_stratum_missing_path_and_bool_counts_rejected(
    tmp_path: Path,
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # 1. Bool counts MUST fail TypeError everywhere (True != 1!).
    with pytest.raises(TypeError):
        clopper_pearson_one_sided_95_lb(True, 300)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        wilson_one_sided_95_lb(300, True)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        BlindAuditReceipt(
            stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
            method_version="er-cascade-stage4@1.0.0",
            expected_sha256=SHA_A,
            frame_N_h=500,
            sample_n=True,  # type: ignore[arg-type]
            successes=299,
        )

    # 2. receipt_path=None MUST fail closed!
    with pytest.raises(CascadeGateError, match="receipt_path is required"):
        verify_blind_audit_receipt(
            BlindAuditReceipt(
                stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
                method_version="er-cascade-stage4@1.0.0",
                expected_sha256=SHA_A,
                frame_N_h=500,
                sample_n=299,
                successes=299,
                receipt_path=None,
            ),
            emitted_positive_count=1,
        )

    # 3. JSON file tampering/mismatch on reviewer_family / bound_method / method_version / bool MUST fail closed!
    bad_json = tmp_path / "bad_reviewer.json"
    bad_raw = json.dumps(
        {
            "stratum": "organization:sam~sec@er-cascade-stage4@1.0.0",
            "method_version": "er-cascade-stage4@1.0.0",
            "reviewer_family": "different-reviewer",
            "bound_method": "clopper_pearson_one_sided_95",
            "frame_N_h": 500,
            "sample_n": 299,
            "successes": 299,
        },
        sort_keys=True,
    ).encode("utf-8")
    bad_json.write_bytes(bad_raw)
    with pytest.raises(CascadeGateError, match="reviewer_family"):
        verify_blind_audit_receipt(
            BlindAuditReceipt(
                stratum="organization:sam~sec@er-cascade-stage4@1.0.0",
                method_version="er-cascade-stage4@1.0.0",
                expected_sha256=sha256(bad_raw).hexdigest(),
                frame_N_h=500,
                sample_n=299,
                successes=299,
                reviewer_family="independent-blind-human-audit",
                receipt_path=bad_json,
            ),
            emitted_positive_count=1,
        )

    # 4. Wrong-stratum receipt in run_er_cascade(emit_mode='judgement') MUST fail closed!
    wrong_rec = _write_receipt_file(
        tmp_path,
        "wrong_stratum.json",
        stratum="organization:lei~sec@er-cascade-stage4@1.0.0",
        method_version="er-cascade-stage4@1.0.0",
    )
    c1 = _make_org_card(
        "g3_a",
        source_system="sam",
        source_identifier="G3UEI0000001",
        canonical_name="Meridian Optical Labs LLC",
        state="CO",
        web_domain="meridian-opt.io",
        sha=SHA_A,
    )
    c2 = _make_org_card(
        "g3_b",
        source_system="sec",
        source_identifier="0001239876",
        canonical_name="Meridian Optical Labs Inc",
        state="CO",
        web_domain="meridian-opt.io",
        sha=SHA_B,
    )
    with pytest.raises(
        CascadeGateError, match="no matching digest-pinned BlindAuditReceipt"
    ):
        run_er_cascade(
            [c1, c2],
            calibration_artifact=calibrated_stage3_artifact,
            config=CascadeConfig(
                emit_mode="judgement",
                stage4_thresholds=Stage4Thresholds(
                    tau_pos=0.80, u_max=0.35, delta_min=0.10
                ),
            ),
            blind_audit_receipt=wrong_rec,
        )


def test_p0_3_stage4_locked_priority_and_zero_silently_dropped_pairs(
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # Reproduce exact 3-node case:
    # p_a (sam:1) ~ p_b (sec:1) is a strong calibrated Stage 4 auto_positive (~0.99+),
    # while p_b (sec:1) ~ p_c (sam:2) lands in Stage 4 residual -> Stage 5 LLM returns confidence=0.9999!
    # Uncalibrated Stage 5 confidence=0.9999 MUST NOT evict locked Stage 4 p_a~p_b,
    # AND demoted p_b~p_c MUST appear in review_queue (ZERO silently vanished pairs!).
    p_a = _make_org_card(
        "p_a",
        source_system="sam",
        source_identifier="LOCKUEI00001",
        canonical_name="Vanguard Quantum Sensors LLC",
        state="VA",
        city="McLean",
        street_address="1500 Tysons Blvd",
        zip5="22102",
        web_domain="vanguard-qsensors.io",
        publishable_parents=frozenset({"org:par_lock"}),
        publishable_hubs=frozenset({"sec_crd:7777"}),
        sha=SHA_A,
    )
    p_b = _make_org_card(
        "p_b",
        source_system="sec",
        source_identifier="0007778889",
        canonical_name="Vanguard Quantum Sensors Inc",
        state="VA",
        city="McLean",
        street_address="1500 Tysons Boulevard Suite 400",
        zip5="22102",
        web_domain="vanguard-qsensors.io",
        publishable_parents=frozenset({"org:par_lock"}),
        publishable_hubs=frozenset({"sec_crd:7777"}),
        sha=SHA_B,
    )
    p_c = _make_org_card(
        "p_c",
        source_system="sam",
        source_identifier="LOCKUEI00002",
        canonical_name="Vanguard Quantum Sensors LLC",
        state="VA",
        city="Reston",
        street_address="8800 Leesburg Pike",
        zip5="20190",
        web_domain=None,
        sha=SHA_C,
    )

    def _overconfident_llm(pkt: PairPacket) -> dict[str, Any]:
        nl = next(
            k
            for k, v in pkt.locator_map.items()
            if k.startswith("L") and v.field_name == "canonical_name"
        )
        nr = next(
            k
            for k, v in pkt.locator_map.items()
            if k.startswith("R") and v.field_name == "canonical_name"
        )
        return {
            "pair_id": pkt.pair_id,
            "verdict": "match",
            "confidence": 0.9999,
            "evidence_locator_ids": [nl, nr],
            "conflict_flags": [],
        }

    # Ensure p_a~p_b scores above tau_pos (Stage 4 auto_positive) while p_b~p_c scores below tau_pos (Stage 4 residual -> Stage 5)!
    f_blk = run_stage1_blocking([p_a, p_b, p_c])
    f_rows = extract_stage2_features(f_blk)
    p_map = {
        r.pair_id: calibrated_stage3_artifact.model.predict_proba(r.features)
        for r in f_rows
    }
    assert p_map["p_a__p_b"] > p_map["p_b__p_c"]
    midpoint_tau = 0.5 * (p_map["p_a__p_b"] + p_map["p_b__p_c"])

    res = run_er_cascade(
        [p_a, p_b, p_c],
        calibration_artifact=calibrated_stage3_artifact,
        config=CascadeConfig(
            emit_mode="review_queue",
            stage4_thresholds=Stage4Thresholds(
                tau_pos=midpoint_tau, u_max=0.35, delta_min=-1.0
            ),
            enable_clique_contraction=False,
        ),
        llm_client=MockLLMClient(_overconfident_llm),
    )
    # 1. Stage 4 auto_positive p_a__p_b MUST stay locked in final_positive_pairs!
    assert [(pid, origin) for pid, origin, _, _ in res.final_positive_pairs] == [
        ("p_a__p_b", "stage4")
    ]
    assert res.final_partition_audit.once_per_entity_violations == 0
    # 2. ZERO silently dropped pairs: BOTH p_a__p_b (positive) and p_b__p_c (demoted Stage 5 -> review_queue) emitted!
    jq_rows = res.judgement_or_queue.to_pylist()
    assert len(jq_rows) == 2
    demoted_row = next(r for r in jq_rows if r["verdict_or_proposed"] == "review")
    assert demoted_row["disposition"] == "held"
    assert demoted_row["ruling"] == RULING_RESIDUAL_HELD
    assert "once_per_entity_collision:sam" in demoted_row["reason"]


def test_p0_4_corpfam_autoloaded_from_linked_entity_relationships(
    tmp_path: Path,
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # Build a real frozen DDK base snapshot (which carries linked/entity-relationships, NOT answers/projected-relationships).
    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    seed_res = build_seed_release(
        tmp_path / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=seed_res.catalog_dir,
        data_dir=seed_res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)
    assert "answers/projected-relationships" not in base.tables
    assert "linked/entity-relationships" in base.tables

    # Append a synthetic pudl_ex21_subsidiary_of edge to a temporary copy of linked/entity-relationships!
    rel_copy = tmp_path / "entity-relationships-with-corpfam.parquet"
    rel_schema = pq.read_schema(base.tables["linked/entity-relationships"])
    existing_rels = pq.read_table(
        base.tables["linked/entity-relationships"]
    ).to_pylist()
    existing_rels.append(
        {
            "relationship_id": "rel-0123456789abcdef",
            "relationship_key": "sec:0005554443|pudl_ex21_subsidiary_of|sam:PARCORP00001",
            "relationship_type": "pudl_ex21_subsidiary_of",
            "subject_kind": "organization",
            "subject_system": "sec",
            "subject_identifier": "0005554443",
            "object_kind": "organization",
            "object_system": "sam",
            "object_identifier": "PARCORP00001",
            "valid_from": date(2023, 1, 1),
            "valid_through": date(2023, 12, 31),
            "validity_basis": "filing_period",
            "first_observed_on": date(2023, 12, 31),
            "last_observed_on": date(2023, 12, 31),
            "observation_count": 1,
            "role_detail": "subsidiary",
            "asserted_by": "sec:pudl-exhibit21",
            "method_version": "pudl-ex21@v1",
            "evidence_locator": f"spicy-regs:pudl_ex21_subsidiaries@sha256:{SHA_A}#1",
            "assertion_basis": "primary_source",
            "audience": "publishable",
            "source_sha256": SHA_A,
        }
    )
    pq.write_table(pa.Table.from_pylist(existing_rels, schema=rel_schema), rel_copy)

    base_tables_patched = {**base.tables, "linked/entity-relationships": rel_copy}
    par_card = _make_org_card(
        "cf_auto_par",
        source_system="sam",
        source_identifier="PARCORP00001",
        canonical_name="Helios Holding Group",
        state="DE",
        web_domain="helios-group-test.io",
        sha=SHA_A,
    )
    sub_card = _make_org_card(
        "cf_auto_sub",
        source_system="sec",
        source_identifier="0005554443",
        canonical_name="Helios Holding Group",
        state="DE",
        web_domain="helios-group-test.io",
        sha=SHA_B,
    )
    conn = ErCascadeConnector(
        cards=[par_card, sub_card],
        calibration_artifact=calibrated_stage3_artifact,
        # NOTE: ZERO manual parent_subsidiary_pairs passed — MUST auto-load from linked/entity-relationships!
    )
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables_patched,
        scratch_dir=tmp_path / "scratch_cf",
    )
    out = conn.extract(ctx)
    assert out.judgement_or_queue.num_rows == 0
    assert conn.last_result is not None
    assert len(conn.last_result.blocking.candidates) == 0
    assert any(
        e.reason == "corpfam_parent_subsidiary"
        for e in conn.last_result.blocking.excluded_pairs
    )


def test_p1_1_lineage_d7_no_pseudo_channel_inflation() -> None:
    # 1. ROR + Wikidata sharing identical non-stoplist address + web domain + state + name
    #    MUST remain independent_channel_count == 1.0 (NO artificial channel:* inflation!).
    ror_c = _make_org_card(
        "d7_ror",
        source_system="ror",
        source_identifier="https://ror.org/012345678",
        canonical_name="Pacific Marine Institute",
        state="CA",
        city="Monterey",
        street_address="886 Cannery Row",
        zip5="93940",
        web_domain="pacific-marine-inst.org",
        sha=SHA_A,
    )
    wd_c = _make_org_card(
        "d7_wd",
        source_system="wikidata_org",
        source_identifier="Q55443322",
        canonical_name="Pacific Marine Institute",
        state="CA",
        city="Monterey",
        street_address="886 Cannery Row",
        zip5="93940",
        web_domain="pacific-marine-inst.org",
        sha=SHA_B,
    )
    f_same_lineage = extract_pair_features(ror_c, wd_c, pair_id="d7_ror__d7_wd")
    assert f_same_lineage.feature_map["non_stoplist_addr_match"] == 1.0
    assert f_same_lineage.feature_map["domain_match"] == 1.0
    assert f_same_lineage.feature_map["independent_channel_count"] == 1.0

    # 2. SAM + SEC with conflicting states & differing addresses and ZERO corroborating signals
    #    MUST NOT inflate to independent_channel_count == 2.0 from bare name participation!
    sam_c = _make_org_card(
        "d7_sam",
        source_system="sam",
        source_identifier="D7UEI0000001",
        canonical_name="Granite Peak Services LLC",
        state="TX",
        city="Austin",
        street_address="100 Congress Ave",
        zip5="78701",
        web_domain=None,
        sha=SHA_A,
    )
    sec_c = _make_org_card(
        "d7_sec",
        source_system="sec",
        source_identifier="0009911223",
        canonical_name="Granite Peak Services Inc",
        state="CA",
        city="San Diego",
        street_address="500 Broadway",
        zip5="92101",
        web_domain=None,
        sha=SHA_B,
    )
    f_conflict = extract_pair_features(sam_c, sec_c, pair_id="d7_sam__d7_sec")
    assert f_conflict.feature_map["state_match"] == -1.0
    assert f_conflict.feature_map["independent_channel_count"] <= 1.0

    # 3. Truly corroborated SAM + SEC (same state + non-stoplist addr/domain) gets 2.0!
    sec_ok = _make_org_card(
        "d7_sec_ok",
        source_system="sec",
        source_identifier="0009911224",
        canonical_name="Granite Peak Services Inc",
        state="TX",
        city="Austin",
        street_address="100 Congress Ave",
        zip5="78701",
        web_domain="granitepeak-test.com",
        sha=SHA_B,
    )
    f_ok = extract_pair_features(sam_c, sec_ok, pair_id="d7_sam__d7_sec_ok")
    assert f_ok.feature_map["independent_channel_count"] == 2.0


def test_p1_2_stage5_nan_bool_cache_collision_none_poison_and_4a_fields() -> None:
    # 1. NaN / Inf / bool / negative / string configs MUST raise ValueError!
    with pytest.raises(ValueError, match="finite"):
        LLMResidualConfig(max_usd_cost=float("nan"))
    with pytest.raises(ValueError, match="finite"):
        LLMResidualConfig(max_usd_cost=float("inf"))
    with pytest.raises(ValueError, match="finite"):
        LLMResidualConfig(min_match_confidence=float("nan"))
    with pytest.raises(ValueError, match="bool"):
        LLMResidualConfig(canary_mode="yes")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="int"):
        LLMResidualConfig(max_pairs_per_run=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="non-negative"):
        LLMResidualConfig(input_cost_per_1m_tokens=-0.5)

    cfg = LLMResidualConfig(min_match_confidence=0.85)
    l1 = _make_org_card(
        "c_l",
        source_system="sam",
        source_identifier="CKUEI0000001",
        canonical_name="Polaris Labs",
        evidence=(
            _ev(
                "canonical_name",
                "sam",
                f"spicy-regs:sam@sha256:{SHA_A}#1",
                "Polaris Labs",
                sha=SHA_A,
            ),
        ),
    )
    r1 = _make_org_card(
        "c_r",
        source_system="sec",
        source_identifier="0004455661",
        canonical_name="Polaris Labs",
        evidence=(
            _ev(
                "canonical_name",
                "sec",
                f"spicy-regs:sec@sha256:{SHA_B}#1",
                "Polaris Labs",
                sha=SHA_B,
            ),
        ),
    )
    r1_mut = _make_org_card(
        "c_r",
        source_system="sec",
        source_identifier="0004455661",
        canonical_name="Polaris Labs",
        evidence=(
            _ev(
                "canonical_name",
                "sec",
                f"spicy-regs:sec@sha256:{SHA_C}#999",
                "Polaris Labs UPDATED",
                sha=SHA_C,
            ),
        ),
    )
    # 2. Mutating FieldEvidence or pair_id MUST change cache_key (zero stale cache collision!).
    p_orig = build_pair_packet("pair_1", l1, r1, blocking_group="g", config=cfg)
    p_mut = build_pair_packet("pair_1", l1, r1_mut, blocking_group="g", config=cfg)
    p_pid = build_pair_packet("pair_2", l1, r1, blocking_group="g", config=cfg)
    assert p_orig.cache_key != p_mut.cache_key
    assert p_orig.cache_key != p_pid.cache_key

    # 3. Transient omitted (None) response MUST NOT poison ReplayCache!
    cache = ReplayCache()
    frow = extract_pair_features(l1, r1, pair_id="c_l__c_r", blocking_group="g")
    st4 = route_stage4_pairs(
        compute_evidential_scores([frow], [1.0], [0.73]), {"c_l": l1, "c_r": r1}
    )
    omit_client = MockLLMClient(lambda _p: None)
    # Return empty batch so by_pid.get(pkt.pair_id) is None!
    omit_client.adjudicate_batch = lambda _pkts: []  # type: ignore[method-assign]
    r_omit = run_stage5_llm_residual(
        st4.residual_ambiguous,
        {"c_l": l1, "c_r": r1},
        llm_client=omit_client,
        config=cfg,
        replay_cache=cache,
    )
    assert r_omit.decisions[0].abstain_reason == "schema_violation"
    assert len(cache.entries) == 0  # Cache was NOT poisoned with None!

    # 4. Stream 4A field names (principal_address_norm, registered_agent_name_raw) caught as stoplisted!
    s4a_l = _make_org_card(
        "s4a_l",
        source_system="state_charter",
        source_identifier="US-CT|0001234",
        canonical_name="Harbor View LLC",
        evidence=(
            _ev(
                "principal_address_norm",
                "state_charter",
                f"spicy-regs:sc@sha256:{SHA_A}#1",
                "1209 ORANGE ST | WILMINGTON | DE",
                sha=SHA_A,
            ),
        ),
    )
    s4a_r = _make_org_card(
        "s4a_r",
        source_system="sam",
        source_identifier="HVUEI0000001",
        canonical_name="Harbor View LLC",
        evidence=(
            _ev(
                "registered_agent_name_raw",
                "sam",
                f"spicy-regs:sam@sha256:{SHA_B}#1",
                "NRAI Corporate Services",
                sha=SHA_B,
            ),
        ),
    )
    pkt_4a = build_pair_packet(
        "s4a_l__s4a_r", s4a_l, s4a_r, blocking_group="g", config=cfg
    )
    d_4a = validate_llm_response(
        pkt_4a,
        {
            "pair_id": pkt_4a.pair_id,
            "verdict": "match",
            "confidence": 0.95,
            "evidence_locator_ids": ["L1", "R1"],
            "conflict_flags": [],
        },
        config=cfg,
    )
    assert d_4a.final_verdict == "abstain"
    assert d_4a.abstain_reason == "stoplisted_evidence_only"


def test_p1_3_stage3_nan_ece_and_temperature_fail_closed(
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    nan_metrics = CalibrationMetrics(
        n_samples=600,
        n_bins=15,
        ece=float("nan"),
        nll_uncalibrated=0.2,
        nll_calibrated=0.2,
        brier_calibrated=0.05,
        bins=(),
    )
    nan_art = CalibrationArtifact(
        model=calibrated_stage3_artifact.model,
        metrics=nan_metrics,
        quarantine_report=calibrated_stage3_artifact.quarantine_report,
        fold_assignments=calibrated_stage3_artifact.fold_assignments,
        oof_logits=calibrated_stage3_artifact.oof_logits,
        oof_calibrated_probs=calibrated_stage3_artifact.oof_calibrated_probs,
        oof_labels=calibrated_stage3_artifact.oof_labels,
        max_ece_threshold=0.03,
        gate_passed=True,
        artifact_sha256=SHA_A,
    )
    with pytest.raises(ValueError):
        nan_art.recompute_sha256()
    with pytest.raises(CalibrationGateError, match="non-finite"):
        verify_calibration_artifact(nan_art, max_ece=0.03)

    zero_n_art = CalibrationArtifact(
        model=calibrated_stage3_artifact.model,
        metrics=CalibrationMetrics(0, 0, 0.0, 0.0, 0.0, 0.0, ()),
        quarantine_report=calibrated_stage3_artifact.quarantine_report,
        fold_assignments=(),
        oof_logits=(),
        oof_calibrated_probs=(),
        oof_labels=(),
        max_ece_threshold=0.03,
        gate_passed=True,
        artifact_sha256=SHA_A,
    )
    with pytest.raises(CalibrationGateError, match="n_samples"):
        verify_calibration_artifact(zero_n_art, max_ece=0.03)


def test_p1_4_statutory_source_system_judicial_anchor_alias_and_one_sided_ra() -> None:
    # 1. Statutory wall checks card.source_system & ev.source_system!
    c_sys_contrib = _make_org_card(
        "sys_contrib",
        source_system="fec_receipts",
        source_table="generic_table",
        evidence=(
            _ev(
                "canonical_name",
                "fec_receipts",
                f"spicy-regs:clean@sha256:{SHA_A}#1",
                "Org",
            ),
        ),
    )
    c_ev_discl = _make_org_card(
        "ev_discl",
        source_system="sam",
        source_table="sam_entities",
        evidence=(
            _ev(
                "canonical_name",
                "house_disclosure",
                f"spicy-regs:clean@sha256:{SHA_A}#2",
                "Org",
            ),
        ),
    )
    # 2. Judicial PII via non_sensitive_anchors={"fjc": ...} AND via alias_names!
    c_jud_anchor = EntityCard(
        card_id="jud_anchor_pii",
        entity_kind="person",
        source_system="bioguide",
        source_identifier="J000001",
        canonical_name="John Smith",
        non_sensitive_anchors={"fjc": frozenset({"998877"})},
        street_address="42 Residential Rd",
        audience="publishable",
        source_sha256=SHA_A,
        evidence_locator=f"spicy-regs:bio@sha256:{SHA_A}#1",
    )
    c_jud_alias = EntityCard(
        card_id="jud_alias_pii",
        entity_kind="person",
        source_system="fjc",
        source_identifier="998878",
        canonical_name="Hon. Mary Jones",
        alias_names=("home address 99 Elm St",),
        audience="publishable",
        source_sha256=SHA_A,
        evidence_locator=f"spicy-regs:fjc@sha256:{SHA_A}#2",
    )
    blk = run_stage1_blocking([c_sys_contrib, c_ev_discl, c_jud_anchor, c_jud_alias])
    assert len(blk.admitted_cards) == 0
    excl = {e.item_key: e.reason for e in blk.excluded_cards}
    assert excl["sys_contrib"] == "statutory_wall_52_usc_30111_a_4"
    assert excl["ev_discl"] == "statutory_wall_5_usc_13107"
    assert excl["jud_anchor_pii"] == "daniel_anderl_judicial_pii"
    assert excl["jud_alias_pii"] == "daniel_anderl_judicial_pii"

    # 3. One-sided registered_agent_name suppresses Stage 2 non_stoplist_addr_match (matching Stage 1 `or`!)
    one_ra_l = _make_org_card(
        "ra_one_l",
        source_system="sam",
        source_identifier="RAONE0000001",
        canonical_name="Harbor Photonics",
        state="CT",
        city="New Haven",
        street_address="55 Church St",
        zip5="06510",
        registered_agent_name="CT Corporation System",
    )
    one_ra_r = _make_org_card(
        "ra_one_r",
        source_system="sec",
        source_identifier="0007788991",
        canonical_name="Harbor Photonics",
        state="CT",
        city="New Haven",
        street_address="55 Church St",
        zip5="06510",
        registered_agent_name=None,
    )
    frow = extract_pair_features(one_ra_l, one_ra_r, pair_id="ra_one_l__ra_one_r")
    assert frow.is_stoplist_addr_suppressed is True
    assert frow.feature_map["non_stoplist_addr_match"] == 0.0
    assert frow.feature_map["zip5_match"] == 0.0


def test_p1_5_hearing_representation_held_1713_keys_blocked() -> None:
    assert len(REPRESENTATION_HOLDS) == 1713
    held_key = REPRESENTATION_HOLDS[0]
    w_card = EntityCard(
        card_id="wit_held",
        entity_kind="person",
        source_system="ct_witness_appearance",
        source_identifier=f"ct:{held_key}",
        canonical_name="Test Witness",
        audience="publishable",
        source_sha256=SHA_A,
        evidence_locator=f"spicy-regs:ct@sha256:{SHA_A}#1",
    )
    other = EntityCard(
        card_id="wit_other",
        entity_kind="person",
        source_system="lda_lobbyist",
        source_identifier="55501",
        canonical_name="Test Witness",
        audience="publishable",
        source_sha256=SHA_B,
        evidence_locator=f"spicy-regs:lda@sha256:{SHA_B}#1",
    )
    rep = verify_challenge_zero_regressions([(w_card, other)])
    assert rep.passed is False
    assert any(
        f"hearing-representation:held:ct:{held_key}" in r for r in rep.regressions
    )


def test_p1_6_positive_structured_grammar_sql_guard() -> None:
    frag = json.loads(FRAGMENT_PATH.read_text(encoding="utf-8"))
    sql_guard = frag["guards"]["sql_guards"][0]["query"].replace(
        "regexp_like(", "regexp_matches("
    )
    con = duckdb.connect(":memory:")
    try:
        # 1. Legitimate locator containing 'because-foundation' -> 0 violations!
        good_rat = (
            f"stage=stage4;route=auto_positive;reason=calibrated_evidential_partition_verified;"
            f"p_cal=0.9850;u=0.0800;margin=0.4000;ind_channels=2;"
            f"locators=[{SHA_A[:12]}:spicy-regs:sam@sha256:{SHA_A}#org=because-foundation]"
        )
        assert STRUCTURED_POSITIVE_RATIONALE_RE.fullmatch(good_rat)
        con.execute(
            "CREATE TEMP TABLE entity_judgements (method_version VARCHAR, retracted_at TIMESTAMPTZ, "
            "judgement VARCHAR, rationale VARCHAR);"
            "CREATE TEMP TABLE review_queue (method_version VARCHAR, detail VARCHAR);"
            "INSERT INTO entity_judgements VALUES ('er-cascade-stage4@1.0.0', NULL, 'positive', ?);",
            [good_rat],
        )
        assert int(con.execute(sql_guard).fetchone()[0]) == 0

        # 2. Arbitrary LLM prose WITHOUT any old blocklisted words -> CAUGHT (violations == 1)!
        con.execute("DELETE FROM entity_judgements;")
        con.execute(
            "INSERT INTO entity_judgements VALUES ('er-cascade-stage5@1.0.0', NULL, 'positive', "
            "'Confirmed same corporate entity via address match.');"
        )
        assert int(con.execute(sql_guard).fetchone()[0]) == 1

        # 3. Active positive judgement with empty locators=[] -> CAUGHT (violations == 1)!
        con.execute("DELETE FROM entity_judgements;")
        con.execute(
            "INSERT INTO entity_judgements VALUES ('er-cascade-stage4@1.0.0', NULL, 'positive', "
            "'stage=stage4;route=auto_positive;locators=[]');"
        )
        assert int(con.execute(sql_guard).fetchone()[0]) == 1

        # 4. Arbitrary prose in review_queue.detail -> CAUGHT (violations == 1)!
        con.execute("DELETE FROM entity_judgements;")
        con.execute(
            "INSERT INTO review_queue VALUES ('er-cascade-stage5@1.0.0', 'Needs human review of similar names');"
        )
        assert int(con.execute(sql_guard).fetchone()[0]) == 1
    finally:
        con.close()


def test_p2_polish_clique_stage5_dedup_visual_ref_non_match_floor_and_ra_acronyms(
    calibrated_stage3_artifact: CalibrationArtifact,
) -> None:
    # P2-5: Short RA acronym word-boundary matches!
    stop = SeedStoplistProvider()
    assert stop.is_statutory_agent_name("NRAI Corporate Services") is True
    assert stop.is_statutory_agent_name("RASI Registered Agent LLC") is True
    assert stop.is_statutory_agent_name("Bizee Formation Services") is True
    assert stop.is_statutory_agent_name("Unraised Capital LLC") is False

    # P2-3: Honest RawVisualReviewRef with real challenge.jsonl SHA-256 and unresolved_gap disposition!
    real_ch_sha = sha256(default_challenge_jsonl_path().read_bytes()).hexdigest()
    conn_ref = ErCascadeConnector(
        cards=[], calibration_artifact=calibrated_stage3_artifact
    ).raw_visual_review_ref
    assert conn_ref.original_sha256 == real_ch_sha
    assert conn_ref.disposition == "unresolved_gap"

    # P2-4: Low-confidence or < 2 locator non_match downgrades to abstain -> review_queue instead of silent drop!
    cfg5 = LLMResidualConfig(min_match_confidence=0.85)
    l_nm = _make_org_card(
        "nm_l",
        source_system="sam",
        source_identifier="NMUEI0000001",
        canonical_name="Cascade Bio",
    )
    r_nm = _make_org_card(
        "nm_r",
        source_system="sec",
        source_identifier="0003216549",
        canonical_name="Cascade Bio",
        sha=SHA_B,
    )
    pkt_nm = build_pair_packet(
        "nm_l__nm_r", l_nm, r_nm, blocking_group="g_nm", config=cfg5
    )
    d_low_nm = validate_llm_response(
        pkt_nm,
        {
            "pair_id": pkt_nm.pair_id,
            "verdict": "non_match",
            "confidence": 0.55,
            "evidence_locator_ids": ["L1", "R1"],
            "conflict_flags": [],
        },
        config=cfg5,
    )
    assert d_low_nm.final_verdict == "abstain"
    assert d_low_nm.abstain_reason == "ungrounded_or_low_confidence_non_match"

    d_1loc_nm = validate_llm_response(
        pkt_nm,
        {
            "pair_id": pkt_nm.pair_id,
            "verdict": "non_match",
            "confidence": 0.95,
            "evidence_locator_ids": ["L1"],
            "conflict_flags": [],
        },
        config=cfg5,
    )
    assert d_1loc_nm.final_verdict == "abstain"
    assert d_1loc_nm.abstain_reason == "ungrounded_or_low_confidence_non_match"

    d_ok_nm = validate_llm_response(
        pkt_nm,
        {
            "pair_id": pkt_nm.pair_id,
            "verdict": "non_match",
            "confidence": 0.92,
            "evidence_locator_ids": ["L1", "R1"],
            "conflict_flags": ["distinct_hq"],
        },
        config=cfg5,
    )
    assert d_ok_nm.final_verdict == "non_match"

    # P2-1: CliqueContractionResult deduplicates redundant Stage 5 LLM calls on clique peers!
    # Build a 2-node clique (c_a, c_b) + a residual node c_c that shares name+state with BOTH c_a and c_b!
    # Without clique dedup, Stage 5 would call LLM twice (c_a~c_c and c_b~c_c); WITH clique dedup, ONLY ONCE!
    c_a = _make_org_card(
        "clq_a",
        source_system="sam",
        source_identifier="CLQUEI000001",
        canonical_name="Aurora Telemetry Systems LLC",
        state="VA",
        city="Herndon",
        street_address="100 Sunrise Dr",
        zip5="20170",
        web_domain="aurora-telemetry-clq.io",
        sha=SHA_A,
    )
    c_b = _make_org_card(
        "clq_b",
        source_system="sec",
        source_identifier="0005432109",
        canonical_name="Aurora Telemetry Systems Inc",
        state="VA",
        city="Herndon",
        street_address="100 Sunrise Drive Suite 5",
        zip5="20170",
        web_domain="aurora-telemetry-clq.io",
        sha=SHA_B,
    )
    c_c = _make_org_card(
        "clq_c",
        source_system="lei",
        source_identifier="5493001KJTIIGC8Y1R12",
        canonical_name="Aurora Telemetry",
        state="MD",
        city="Bethesda",
        street_address="900 King St",
        zip5="20814",
        web_domain="aurora-telemetry-clq.io",
        sha=SHA_C,
    )
    dedup_client = MockLLMClient(
        lambda p: {
            "pair_id": p.pair_id,
            "verdict": "abstain",
            "confidence": 0.60,
            "evidence_locator_ids": [],
            "conflict_flags": [],
        }
    )
    res_clq = run_er_cascade(
        [c_a, c_b, c_c],
        calibration_artifact=calibrated_stage3_artifact,
        config=CascadeConfig(
            emit_mode="review_queue",
            stage4_thresholds=Stage4Thresholds(tau_pos=0.9999, u_max=0.05),
            enable_clique_contraction=True,
        ),
        llm_client=dedup_client,
    )
    assert res_clq.clique_contraction is not None
    assert res_clq.clique_contraction.clique_count >= 1
    assert res_clq.clique_deduped_stage5_pairs >= 1
    assert res_clq.stage5.stats.llm_pairs_called < len(
        res_clq.stage4.residual_ambiguous
    )
    # Zero silently dropped pairs: every non-negative pair in feature_rows is present in judgement_or_queue!
    assert res_clq.judgement_or_queue.num_rows == len(res_clq.feature_rows)
    assert STRUCTURED_RATIONALE_RE.fullmatch(
        res_clq.judgement_or_queue.to_pylist()[0]["rationale_or_detail"]
    )
