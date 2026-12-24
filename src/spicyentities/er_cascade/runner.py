"""End-to-End Orchestrator & Commit Boundary for the Wave 4B 5-Stage AI ER Cascade.

References:
- Two-Phase Commit Boundary: Beranek 2026 (arXiv:2610.37407v2 / OpenAlex:W7224082825)
- Precision Gate Math: spicyentities.precision.beta_ppf (one-sided 95% Clopper-Pearson)
  and exact Wilson score lower bounds (200/200 -> 0.98665 < 0.99 FAILS CLOSED;
  299/299 CP / 268/268 one-sided Wilson / 381/381 two-sided Wilson clears >= 0.99).

Commit Boundary Invariants:
1. ``ErCascadeConnector`` implements ``ConnectorSpec`` and emits STRICTLY
   ``ConnectorOutput.judgement_or_queue`` (``entity_obs``, ``id_claim``,
   ``rel_claim``, and ``label_claim`` are ALL empty Arrow tables!).
2. Defaults to ``emit_mode = "review_queue"`` (``disposition = 'held'``,
   ``ruling = 'er-cascade-residual-held'`` or ``'er-cascade-budget-deferred-held'``).
3. Opt-in ``emit_mode = "judgement"`` raises ``CascadeGateError`` unless ALL FOUR pass:
   (a) Verified Stage 3 ``CalibrationArtifact`` with ``ECE <= 0.03`` and valid SHA-256;
   (b) ``0`` regressions across ALL 367 items in ``evaluation/challenge.jsonl``;
   (c) Digest-pinned ``BlindAuditReceipt`` mathematically clearing ``>= 0.99`` 95% LB;
   (d) Combined Stage 4 + Stage 5 Guarded Union-Find + iterative Tarjan anti-chaining
       confirms ``0`` ``once_per_entity``, ``0`` transitive negative, and ``0`` CorpFam violations.
4. NEVER persists LLM free-text rationale prose; all provenance uses structured
   ``locators=[...]`` pointing to verbatim primary-source ``(source_sha256, evidence_locator)`` pairs.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa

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
    is_hex64,
    stream_file_sha256_and_size,
    verify_input_pin,
)
from spicyentities.er_cascade.calibration import (
    CIRCULAR_AUDIT_MARKERS,
    DEFAULT_MAX_ECE,
    CalibrationArtifact,
    CalibrationGateError,
    default_challenge_jsonl_path,
    verify_calibration_artifact,
)
from spicyentities.er_cascade.evilink_abstain import (
    EvidentialScore,
    PartitionAuditStats,
    RoutedPair,
    Stage4Result,
    Stage4Thresholds,
    compute_evidential_scores,
    route_stage4_pairs,
    verify_partition_invariants,
)
from spicyentities.er_cascade.features import (
    BlockingConfig,
    BlockingResult,
    CliqueContractionResult,
    EntityCard,
    PairFeatureRow,
    SeedStoplistProvider,
    StoplistProvider,
    contract_alpha_core_cliques,
    extract_stage2_features,
    load_parent_subsidiary_pairs_from_parquet,
    load_prior_negatives_from_parquet,
    run_stage1_blocking,
)
from spicyentities.er_cascade.llm_residual import (
    LLMClient,
    LLMResidualConfig,
    ReplayCache,
    Stage5Result,
    run_stage5_llm_residual,
)
from spicyentities.guards import DISPUTED_HEARING_UEIS, WITNESS_REVISION_HOLDS
from spicyentities.precision import ALPHA, THRESHOLD, beta_ppf

EmitMode = Literal["review_queue", "judgement"]
BoundMethod = Literal[
    "clopper_pearson_one_sided_95",
    "wilson_one_sided_95",
    "wilson_two_sided_95",
]

RULING_RESIDUAL_HELD = "er-cascade-residual-held"
RULING_BUDGET_DEFERRED_HELD = "er-cascade-budget-deferred-held"
CASCADE_METHOD_VERSION = "er-cascade@v1"
CASCADE_STAGE4_METHOD_VERSION = "er-cascade-stage4@1.0.0"
CASCADE_STAGE5_METHOD_VERSION = "er-cascade-stage5@1.0.0"

MIN_AUDIT_SAMPLE_FLOOR: int = 200
_Z_ONE_SIDED_95: float = 1.6448536269514722
_Z_TWO_SIDED_95: float = 1.959963984540054

# Matches disallowed free-text prose markers mirrored by guard:er-cascade-no-prose-rationale.
_PROSE_RATIONALE_RE = re.compile(
    r"(?i)(explanation\s*=|llm_rationale\s*=|free_text\s*=|reasoning\s*=|"
    r"\bbecause\b|\btherefore\b|\bthe two entities\b|\bthis appears to be\b)"
)

_DEFAULT_VISUAL_REVIEW_REF = RawVisualReviewRef(
    ticket_id="ss-wave4b-er-cascade",
    review_doc_path="evaluation/visual-reviews/er-cascade-wave4b-review.md",
    original_path="evaluation/challenge.jsonl",
    original_sha256="0" * 64,
    locator_or_page="challenge.jsonl#1-367",
    viewed_image_path="evaluation/visual-reviews/er-cascade-wave4b-calibration.png",
    sample_limits="Bounded review of Stage 3 calibration bins, Stage 4 abstention margins, and Stage 5 locator-only receipts.",
    disposition="valid",
)


class CascadeGateError(ValueError):
    """Raised when ``emit_mode='judgement'`` fails any of the four commit-boundary gates."""


# ---------------------------------------------------------------------------
# Exact Precision Lower Bounds & Digest-Pinned Blind Audit Verification
# ---------------------------------------------------------------------------


def clopper_pearson_one_sided_95_lb(successes: int, n: int) -> float:
    """Exact one-sided 95% Clopper-Pearson lower bound using ``spicyentities.precision.beta_ppf``.

    At 0 errors: ``200/200 -> 0.98513 < 0.99`` (fails); ``299/299 -> 0.99003 >= 0.99`` (passes).
    """
    if n <= 0 or successes < 0 or successes > n:
        raise ValueError(f"Invalid binomial counts: successes={successes}, n={n}")
    if successes == 0:
        return 0.0
    return float(beta_ppf(ALPHA, float(successes), float(n - successes + 1)))


def wilson_lower_bound(successes: int, n: int, *, z: float = _Z_ONE_SIDED_95) -> float:
    """Exact Wilson score lower bound for binomial ``(successes, n)`` at critical value ``z``.

    At 0 errors:
    - One-sided 95% (``z=1.6448536...``): ``200/200 -> 0.98665 < 0.99`` (fails);
      ``268/268 -> 0.99001 >= 0.99`` (passes).
    - Two-sided 95% (``z=1.9599640...``): ``381/381 -> 0.99002 >= 0.99`` (passes).
    """
    if n <= 0 or successes < 0 or successes > n:
        raise ValueError(f"Invalid binomial counts: successes={successes}, n={n}")
    p_hat = successes / float(n)
    z2 = z * z
    denom = 1.0 + z2 / float(n)
    center = p_hat + z2 / (2.0 * n)
    rad = z * math.sqrt((p_hat * (1.0 - p_hat) + z2 / (4.0 * n)) / float(n))
    return max(0.0, min(1.0, (center - rad) / denom))


def wilson_one_sided_95_lb(successes: int, n: int) -> float:
    """Exact one-sided 95% Wilson score lower bound."""
    return wilson_lower_bound(successes, n, z=_Z_ONE_SIDED_95)


def wilson_two_sided_95_lb(successes: int, n: int) -> float:
    """Exact two-sided 95% Wilson score lower bound."""
    return wilson_lower_bound(successes, n, z=_Z_TWO_SIDED_95)


@dataclass(frozen=True, slots=True)
class BlindAuditReceipt:
    """Digest-pinned stratified blind-audit receipt required before ``emit_mode='judgement'``."""

    stratum: str
    method_version: str
    expected_sha256: str
    frame_N_h: int
    sample_n: int
    successes: int
    reviewer_family: str = "independent-blind-human-audit"
    bound_method: BoundMethod = "clopper_pearson_one_sided_95"
    receipt_path: Path | None = None


@dataclass(frozen=True, slots=True)
class BlindAuditVerification:
    """Verified statistical lower bounds from a digest-pinned ``BlindAuditReceipt``."""

    stratum: str
    sample_n: int
    successes: int
    frame_N_h: int
    point_estimate: float
    clopper_pearson_1s_lb: float
    wilson_1s_lb: float
    wilson_2s_lb: float
    governing_method: BoundMethod
    governing_lower_bound: float
    receipt_sha256: str


def verify_blind_audit_receipt(
    receipt: BlindAuditReceipt | None,
    *,
    emitted_positive_count: int,
    threshold: float = THRESHOLD,
) -> BlindAuditVerification:
    """Fail closed unless ``receipt`` is digest-verified, non-circular, and clears ``>= 0.99`` 95% LB."""
    if receipt is None:
        raise CascadeGateError(
            "emit_mode='judgement' refused: missing digest-pinned BlindAuditReceipt clearing >= 0.99 95% LB"
        )
    if not is_hex64(receipt.expected_sha256):
        raise CascadeGateError(
            f"BlindAuditReceipt.expected_sha256 must be 64 lowercase hex chars, got {receipt.expected_sha256!r}"
        )
    rev_low = (receipt.reviewer_family or "").strip().lower()
    if not rev_low or any(marker in rev_low for marker in CIRCULAR_AUDIT_MARKERS):
        raise CascadeGateError(
            f"BlindAuditReceipt refused: circular or blank reviewer_family {receipt.reviewer_family!r}"
        )
    if receipt.sample_n < MIN_AUDIT_SAMPLE_FLOOR:
        raise CascadeGateError(
            f"BlindAuditReceipt({receipt.stratum!r}) refused: sample_n={receipt.sample_n} "
            f"< minimum audit floor {MIN_AUDIT_SAMPLE_FLOOR}"
        )
    if receipt.frame_N_h < receipt.sample_n:
        raise CascadeGateError(
            f"BlindAuditReceipt({receipt.stratum!r}) refused: frame_N_h={receipt.frame_N_h} < sample_n={receipt.sample_n}"
        )
    if emitted_positive_count > receipt.frame_N_h:
        raise CascadeGateError(
            f"BlindAuditReceipt({receipt.stratum!r}) refused: emitted positives ({emitted_positive_count}) "
            f"exceed audited frame N_h ({receipt.frame_N_h})"
        )
    if receipt.successes < 0 or receipt.successes > receipt.sample_n:
        raise CascadeGateError(
            f"BlindAuditReceipt({receipt.stratum!r}) invalid successes={receipt.successes} for sample_n={receipt.sample_n}"
        )

    if receipt.receipt_path is not None:
        rpath = Path(receipt.receipt_path)
        if not rpath.is_file():
            raise CascadeGateError(f"BlindAuditReceipt file missing: {rpath}")
        actual_sha, _ = stream_file_sha256_and_size(rpath)
        if actual_sha != receipt.expected_sha256:
            raise CascadeGateError(
                f"BlindAuditReceipt SHA-256 mismatch for {rpath}: "
                f"expected {receipt.expected_sha256[:12]}, got {actual_sha[:12]}"
            )
        payload = json.loads(rpath.read_text(encoding="utf-8"))
        for field_name, expected_val in (
            ("stratum", receipt.stratum),
            ("frame_N_h", receipt.frame_N_h),
            ("sample_n", receipt.sample_n),
            ("successes", receipt.successes),
        ):
            if payload.get(field_name) != expected_val:
                raise CascadeGateError(
                    f"BlindAuditReceipt file field mismatch on {field_name!r}: "
                    f"file={payload.get(field_name)!r} != receipt={expected_val!r}"
                )

    cp_lb = clopper_pearson_one_sided_95_lb(receipt.successes, receipt.sample_n)
    w1_lb = wilson_one_sided_95_lb(receipt.successes, receipt.sample_n)
    w2_lb = wilson_two_sided_95_lb(receipt.successes, receipt.sample_n)

    bounds_by_method: dict[BoundMethod, float] = {
        "clopper_pearson_one_sided_95": cp_lb,
        "wilson_one_sided_95": w1_lb,
        "wilson_two_sided_95": w2_lb,
    }
    if receipt.bound_method not in bounds_by_method:
        raise CascadeGateError(f"Unsupported bound_method: {receipt.bound_method!r}")
    gov_lb = bounds_by_method[receipt.bound_method]

    if gov_lb < threshold:
        raise CascadeGateError(
            f"BlindAuditReceipt({receipt.stratum!r}) refused: {receipt.successes}/{receipt.sample_n} yields "
            f"{receipt.bound_method}={gov_lb:.5f} < {threshold:.2f} "
            f"(CP_1s={cp_lb:.5f}, Wilson_1s={w1_lb:.5f}, Wilson_2s={w2_lb:.5f}); "
            "requires >= 299/299 (CP 1s) or >= 268/268 (Wilson 1s) at 0 errors"
        )

    return BlindAuditVerification(
        stratum=receipt.stratum,
        sample_n=receipt.sample_n,
        successes=receipt.successes,
        frame_N_h=receipt.frame_N_h,
        point_estimate=receipt.successes / float(receipt.sample_n),
        clopper_pearson_1s_lb=cp_lb,
        wilson_1s_lb=w1_lb,
        wilson_2s_lb=w2_lb,
        governing_method=receipt.bound_method,
        governing_lower_bound=gov_lb,
        receipt_sha256=receipt.expected_sha256,
    )


# ---------------------------------------------------------------------------
# Gate 2: Challenge Benchmark Zero-Regression Check (All 367 Items)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ChallengeRegressionReport:
    """Result of checking proposed cascade merges/negatives against all items in ``challenge.jsonl``."""

    total_items_checked: int
    expected_different_checked: int
    expected_same_checked: int
    unlabeled_checked: int
    regressions: tuple[str, ...]

    @property
    def passed(self) -> bool:
        return len(self.regressions) == 0


def verify_challenge_zero_regressions(
    proposed_positive_pairs: Sequence[tuple[EntityCard, EntityCard]],
    proposed_negative_pairs: Sequence[tuple[EntityCard, EntityCard]] = (),
    *,
    challenge_path: Path | None = None,
) -> ChallengeRegressionReport:
    """Check proposed cascade positives (including transitive closure!) & negatives against ``challenge.jsonl``."""
    path = (
        default_challenge_jsonl_path()
        if challenge_path is None
        else Path(challenge_path)
    )
    if not path.is_file():
        raise CascadeGateError(f"Challenge benchmark file missing: {path}")

    # Build transitive Union-Find over ALL proposed positive pairs (connecting every anchor on each card).
    parent: dict[tuple[str, str, str], tuple[str, str, str]] = {}

    def _find(x: tuple[str, str, str]) -> tuple[str, str, str]:
        while parent.get(x, x) != x:
            parent[x] = parent.get(parent[x], parent[x])
            x = parent[x]
        return x

    def _union(a: tuple[str, str, str], b: tuple[str, str, str]) -> None:
        ra, rb = _find(a), _find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    regressions: list[str] = []
    disputed_ueis = set(DISPUTED_HEARING_UEIS)
    witness_holds = set(WITNESS_REVISION_HOLDS)

    for left, right in proposed_positive_pairs:
        l_keys = [
            (left.entity_kind, s, v)
            for s, vals in left.all_anchor_map().items()
            for v in vals
        ]
        r_keys = [
            (right.entity_kind, s, v)
            for s, vals in right.all_anchor_map().items()
            for v in vals
        ]
        all_keys = l_keys + r_keys
        for k in all_keys:
            parent.setdefault(k, k)
            if k[1] == "sam" and k[2] in disputed_ueis:
                regressions.append(f"hearing-namesakes:disputed_uei:{k[2]}")
            if k[1] == "ct_witness_appearance" and any(
                h in k[2] for h in witness_holds
            ):
                regressions.append(f"hearing-representation:witness_hold:{k[2]}")
        for k in all_keys[1:]:
            _union(all_keys[0], k)

    neg_pairs_set: set[tuple[str, str, str, str, str]] = set()
    for left, right in proposed_negative_pairs:
        for ls, lvals in left.all_anchor_map().items():
            for lv in lvals:
                for rs, rvals in right.all_anchor_map().items():
                    for rv in rvals:
                        a, b = sorted(((ls, lv), (rs, rv)))
                        neg_pairs_set.add((left.entity_kind, a[0], a[1], b[0], b[1]))

    total = 0
    n_diff = 0
    n_same = 0
    n_unlab = 0
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            text = line.strip()
            if not text:
                continue
            item = json.loads(text)
            total += 1
            item_id = str(item["item_id"])
            kind = str(item["entity_kind"])
            expected = str(item["expected"])
            lk = (kind, str(item["left"]["system"]), str(item["left"]["id"]))
            rk = (kind, str(item["right"]["system"]), str(item["right"]["id"]))

            if expected == "different":
                n_diff += 1
                if lk in parent and rk in parent and _find(lk) == _find(rk):
                    regressions.append(
                        f"challenge_false_merge:{item_id}:{lk[1]}:{lk[2]}~{rk[1]}:{rk[2]}"
                    )
            elif expected == "same":
                n_same += 1
                a, b = sorted(((lk[1], lk[2]), (rk[1], rk[2])))
                if (kind, a[0], a[1], b[0], b[1]) in neg_pairs_set:
                    regressions.append(
                        f"challenge_false_negative:{item_id}:{a[0]}:{a[1]}~{b[0]}:{b[1]}"
                    )
            else:
                n_unlab += 1

    return ChallengeRegressionReport(
        total_items_checked=total,
        expected_different_checked=n_diff,
        expected_same_checked=n_same,
        unlabeled_checked=n_unlab,
        regressions=tuple(sorted(set(regressions))),
    )


# ---------------------------------------------------------------------------
# Combined Stage 4 + Stage 5 Final Partition Safety Check & Cascade Orchestration
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CascadeConfig:
    """Top-level configuration for the 5-stage Wave 4B AI ER Cascade."""

    emit_mode: EmitMode = "review_queue"
    blocking: BlockingConfig = field(default_factory=BlockingConfig)
    stage4_thresholds: Stage4Thresholds = field(default_factory=Stage4Thresholds)
    llm_residual: LLMResidualConfig = field(default_factory=LLMResidualConfig)
    max_ece: float = DEFAULT_MAX_ECE
    precision_threshold: float = THRESHOLD
    challenge_path: Path | None = None
    actor_stage4: str = "er-cascade:stage4"
    actor_stage5: str = "er-cascade:stage5"
    enable_clique_contraction: bool = True

    def __post_init__(self) -> None:
        if self.emit_mode not in ("review_queue", "judgement"):
            raise ValueError(
                f"CascadeConfig.emit_mode must be 'review_queue' or 'judgement', got {self.emit_mode!r}"
            )


@dataclass(frozen=True, slots=True)
class CascadeResult:
    """Complete auditable trace of Stages 1 through 5 + commit-boundary output."""

    blocking: BlockingResult
    feature_rows: tuple[PairFeatureRow, ...]
    clique_contraction: CliqueContractionResult | None
    evidential_scores: tuple[EvidentialScore, ...]
    stage4: Stage4Result
    stage5: Stage5Result
    final_positive_pairs: tuple[
        tuple[str, str, str, str], ...
    ]  # (pair_id, stage, left_id, right_id)
    final_partition_audit: PartitionAuditStats
    challenge_report: ChallengeRegressionReport
    blind_audit_verification: BlindAuditVerification | None
    emit_mode: EmitMode
    judgement_or_queue: pa.Table


def _structured_stage4_detail(
    rp: RoutedPair, left: EntityCard, right: EntityCard
) -> str:
    sc = rp.score
    locs: list[str] = []
    for card in (left, right):
        for ev in card.all_evidence():
            if ev.source_sha256 and ev.evidence_locator:
                locs.append(f"{ev.source_sha256[:12]}:{ev.evidence_locator}")
    loc_str = ",".join(sorted(set(locs)))
    detail = (
        f"stage=stage4;route={rp.route};reason={rp.route_reason};p_cal={sc.p_cal:.4f};"
        f"u={sc.uncertainty_u:.4f};margin={sc.rival_margin:.4f};"
        f"ind_channels={sc.independent_channel_count};locators=[{loc_str}]"
    )
    if _PROSE_RATIONALE_RE.search(detail):
        raise CascadeGateError(
            f"Disallowed prose marker detected in Stage 4 rationale: {detail!r}"
        )
    return detail


def _first_primary_locator(
    left: EntityCard,
    right: EntityCard,
    expanded_locators: Sequence[tuple[str, str]] = (),
    fallback_sha: str = "",
) -> tuple[str, str]:
    """Return a verified ``(source_sha256, locator)`` pair for ``judgement_or_queue``."""
    if expanded_locators:
        sha, loc = expanded_locators[0]
        if is_hex64(sha) and loc.strip():
            return sha, loc
    for card in (left, right):
        for ev in card.all_evidence():
            if is_hex64(ev.source_sha256) and ev.evidence_locator.strip():
                return ev.source_sha256, ev.evidence_locator
        if is_hex64(card.source_sha256) and card.evidence_locator.strip():
            return card.source_sha256, card.evidence_locator
    sha_use = fallback_sha if is_hex64(fallback_sha) else ("0" * 64)
    return (
        sha_use,
        f"er-cascade:{left.source_system}:{left.source_identifier}~{right.source_system}:{right.source_identifier}",
    )


def run_er_cascade(
    cards: Sequence[EntityCard],
    *,
    calibration_artifact: CalibrationArtifact,
    config: CascadeConfig | None = None,
    stoplist: StoplistProvider | None = None,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    llm_client: LLMClient | None = None,
    replay_cache: ReplayCache | None = None,
    blind_audit_receipt: BlindAuditReceipt | None = None,
    created_at: datetime | None = None,
    fallback_source_sha256: str = "",
) -> CascadeResult:
    """Execute the full 5-Stage Context-Grounded AI ER Cascade and build ``judgement_or_queue``."""
    cfg = CascadeConfig() if config is None else config
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist
    ts_utc = datetime.now(UTC) if created_at is None else created_at.astimezone(UTC)

    # Check Stage 3 calibration status (review_queue mode degrades safely; judgement mode fails closed!).
    calibration_ok = True
    try:
        verify_calibration_artifact(calibration_artifact, max_ece=cfg.max_ece)
    except CalibrationGateError as exc:
        calibration_ok = False
        if cfg.emit_mode == "judgement":
            raise CascadeGateError(
                f"Gate 1 (Calibration ECE <= {cfg.max_ece}) failed: {exc}"
            ) from exc

    # Stage 1: Deterministic 4-pass blocking + Block Purging + hard fail-closed exclusions.
    blocking_res = run_stage1_blocking(
        cards,
        stoplist=stop,
        prior_negatives=prior_negatives,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
        config=cfg.blocking,
    )

    # Stage 2: Multi-signal features + CohesER publishable graph context + alpha-Core-Clique contraction.
    feature_rows = extract_stage2_features(
        blocking_res, stoplist=stop, config=cfg.blocking
    )
    clique_res = (
        contract_alpha_core_cliques(
            blocking_res.admitted_cards,
            feature_rows,
            alpha=cfg.blocking.alpha_clique_mad,
            min_clique_similarity=cfg.blocking.min_clique_similarity,
            prior_negatives=prior_negatives,
            parent_subsidiary_pairs=parent_subsidiary_pairs,
        )
        if cfg.enable_clique_contraction
        else None
    )

    # Stage 3 Inference: Interpretable decision model + temperature-scaled probabilities.
    raw_logits = [
        calibration_artifact.model.predict_logit(r.features) for r in feature_rows
    ]
    cal_probs = [
        calibration_artifact.model.predict_proba(r.features) for r in feature_rows
    ]

    # Stage 4: EviLink-NA evidential abstention + Guarded UF + Tarjan anti-chaining.
    evidential_scores = compute_evidential_scores(feature_rows, raw_logits, cal_probs)
    stage4_res = route_stage4_pairs(
        evidential_scores,
        blocking_res.admitted_cards,
        thresholds=cfg.stage4_thresholds,
        prior_negatives=prior_negatives,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
        calibration_passed=calibration_ok,
    )

    # Stage 5: Bounded batched LLM residual ER over Stage 4 residual_ambiguous pairs.
    stage5_res = run_stage5_llm_residual(
        stage4_res.residual_ambiguous,
        blocking_res.admitted_cards,
        llm_client=llm_client,
        config=cfg.llm_residual,
        replay_cache=replay_cache,
        stoplist=stop,
    )

    # Combined Final Partition Verification (Stage 4 auto_positive U Stage 5 verified match):
    # Re-run Guarded UF + Tarjan anti-chaining over the union so Stage 5 matches can NEVER
    # introduce transitive once_per_entity, negative-judgement, or CorpFam violations!
    stage4_by_pid = {rp.score.pair_id: rp for rp in stage4_res.routed_pairs}
    stage5_by_pid = {d.pair_id: d for d in stage5_res.decisions}

    combined_scores: list[EvidentialScore] = []
    pair_origin: dict[str, str] = {}
    for rp in stage4_res.auto_positives:
        combined_scores.append(rp.score)
        pair_origin[rp.score.pair_id] = "stage4"

    for dec in stage5_res.decisions:
        if dec.final_verdict == "match":
            orig_sc = stage4_by_pid[dec.pair_id].score
            # Elevate verified Stage 5 match with its locator-verified independent channels.
            promoted_sc = EvidentialScore(
                pair_id=orig_sc.pair_id,
                left_id=orig_sc.left_id,
                right_id=orig_sc.right_id,
                entity_kind=orig_sc.entity_kind,
                raw_logit=orig_sc.raw_logit,
                p_cal=max(orig_sc.p_cal, dec.confidence),
                alpha_match=orig_sc.alpha_match,
                alpha_non=orig_sc.alpha_non,
                belief_match=orig_sc.belief_match,
                belief_non=orig_sc.belief_non,
                uncertainty_u=min(orig_sc.uncertainty_u, cfg.stage4_thresholds.u_max),
                rival_margin=max(orig_sc.rival_margin, cfg.stage4_thresholds.delta_min),
                left_rival_prob=orig_sc.left_rival_prob,
                right_rival_prob=orig_sc.right_rival_prob,
                independent_channel_count=max(
                    orig_sc.independent_channel_count, len(dec.independent_channels)
                ),
                independent_channels=dec.independent_channels,
                has_e1_e2_anchor=orig_sc.has_e1_e2_anchor,
                blocking_group=orig_sc.blocking_group,
            )
            combined_scores.append(promoted_sc)
            pair_origin[dec.pair_id] = "stage5"

    combined_thr = Stage4Thresholds(
        tau_pos=min(
            cfg.stage4_thresholds.tau_pos, cfg.llm_residual.min_match_confidence
        ),
        tau_neg=cfg.stage4_thresholds.tau_neg,
        u_max=cfg.stage4_thresholds.u_max,
        delta_min=cfg.stage4_thresholds.delta_min,
        min_independent_channels=2,
        bridge_min_p_cal=cfg.stage4_thresholds.bridge_min_p_cal,
        bridge_min_margin=cfg.stage4_thresholds.bridge_min_margin,
        bridge_max_u=cfg.stage4_thresholds.bridge_max_u,
    )
    final_partition = route_stage4_pairs(
        combined_scores,
        blocking_res.admitted_cards,
        thresholds=combined_thr,
        prior_negatives=prior_negatives,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
        calibration_passed=calibration_ok,
    )
    final_pos_pids = {rp.score.pair_id for rp in final_partition.auto_positives}
    demoted_stage5_pids = {
        rp.score.pair_id
        for rp in final_partition.residual_ambiguous
        if rp.cut_by_partitioner
    }

    # Verify Gate 4 invariant explicitly on final clusters.
    ope_v, neg_v, corp_v = verify_partition_invariants(
        final_partition.clusters,
        blocking_res.admitted_cards,
        prior_negatives=prior_negatives,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
    )
    final_audit = PartitionAuditStats(
        total_pairs=len(feature_rows),
        auto_positive_count=len(final_pos_pids),
        auto_negative_count=len(stage4_res.auto_negatives)
        + sum(1 for d in stage5_res.decisions if d.final_verdict == "non_match"),
        residual_ambiguous_count=len(feature_rows)
        - len(final_pos_pids)
        - len(stage4_res.auto_negatives)
        - sum(1 for d in stage5_res.decisions if d.final_verdict == "non_match"),
        uf_conflict_cuts=stage4_res.audit.uf_conflict_cuts
        + final_partition.audit.uf_conflict_cuts,
        tarjan_bridge_cuts=stage4_res.audit.tarjan_bridge_cuts
        + final_partition.audit.tarjan_bridge_cuts,
        cluster_count=final_partition.audit.cluster_count,
        max_cluster_size=final_partition.audit.max_cluster_size,
        once_per_entity_violations=ope_v,
        transitive_negative_violations=neg_v,
        corpfam_violations=corp_v,
    )

    # Gate 2: Check ALL 367 items in evaluation/challenge.jsonl!
    pos_card_pairs = [
        (
            blocking_res.admitted_cards[rp.score.left_id],
            blocking_res.admitted_cards[rp.score.right_id],
        )
        for rp in final_partition.auto_positives
    ]
    neg_card_pairs = [
        (
            blocking_res.admitted_cards[rp.score.left_id],
            blocking_res.admitted_cards[rp.score.right_id],
        )
        for rp in stage4_res.auto_negatives
    ] + [
        (
            blocking_res.admitted_cards[d.left_id],
            blocking_res.admitted_cards[d.right_id],
        )
        for d in stage5_res.decisions
        if d.final_verdict == "non_match"
    ]
    challenge_report = verify_challenge_zero_regressions(
        pos_card_pairs,
        neg_card_pairs,
        challenge_path=cfg.challenge_path,
    )

    # Enforce ALL FOUR Commit-Boundary Gates when emit_mode == "judgement"!
    blind_verification: BlindAuditVerification | None = None
    if cfg.emit_mode == "judgement":
        # Gate 1 already checked above (and re-asserted here).
        if not calibration_ok:
            raise CascadeGateError(
                "Gate 1 failed: Stage 3 calibration artifact did not clear ECE <= 0.03"
            )
        # Gate 2: Zero regressions across evaluation/challenge.jsonl.
        if not challenge_report.passed:
            raise CascadeGateError(
                f"Gate 2 failed: {len(challenge_report.regressions)} challenge regression(s): "
                f"{challenge_report.regressions[:5]}"
            )
        # Gate 3: Digest-pinned blind audit clearing >= 0.99 95% LB.
        blind_verification = verify_blind_audit_receipt(
            blind_audit_receipt,
            emitted_positive_count=len(final_pos_pids),
            threshold=cfg.precision_threshold,
        )
        # Gate 4: Zero once_per_entity, zero transitive negative, zero CorpFam violations.
        if ope_v > 0 or neg_v > 0 or corp_v > 0:
            raise CascadeGateError(
                f"Gate 4 failed: partition audit violations "
                f"(once_per_entity={ope_v}, transitive_negative={neg_v}, corpfam={corp_v})"
            )

    # Build strictly typed JUDGEMENT_OR_QUEUE_SCHEMA Arrow table (zero LLM prose!).
    rows: list[dict[str, Any]] = []
    final_positive_tuples: list[tuple[str, str, str, str]] = []

    def _append_row(
        *,
        record_kind: Literal["judgement", "review_queue"],
        left: EntityCard,
        right: EntityCard,
        verdict_or_proposed: str,
        evidence_grade: str | None,
        method_version: str,
        actor: str,
        rationale_or_detail: str,
        category: str | None,
        reason: str | None,
        locator: str,
        disposition: str | None,
        ruling: str | None,
        source_sha256: str,
    ) -> None:
        if _PROSE_RATIONALE_RE.search(rationale_or_detail):
            raise CascadeGateError(
                f"VLDB 2026 anti-prose gate refused rationale_or_detail: {rationale_or_detail!r}"
            )
        # Canonical deterministic left/right ordering matching connector_engine pair normalization.
        a = (left.source_system, left.source_identifier)
        b = (right.source_system, right.source_identifier)
        if a <= b:
            ls, li, rs, ri = a[0], a[1], b[0], b[1]
        else:
            ls, li, rs, ri = b[0], b[1], a[0], a[1]
        rows.append(
            {
                "record_kind": record_kind,
                "entity_kind": left.entity_kind,
                "left_source_system": ls,
                "left_source_identifier": li,
                "right_source_system": rs,
                "right_source_identifier": ri,
                "verdict_or_proposed": verdict_or_proposed,
                "evidence_grade": evidence_grade,
                "method_version": method_version,
                "actor": actor,
                "created_at": ts_utc,
                "retracted_at": None,
                "rationale_or_detail": rationale_or_detail,
                "audience": "publishable",
                "category": category,
                "reason": reason,
                "locator": locator,
                "disposition": disposition,
                "ruling": ruling,
                "source_sha256": source_sha256,
            }
        )

    # 1. Emit final verified positives (Stage 4 auto_positive + Stage 5 verified matches).
    for rp in sorted(final_partition.auto_positives, key=lambda r: r.score.pair_id):
        pid = rp.score.pair_id
        origin = pair_origin[pid]
        left = blocking_res.admitted_cards[rp.score.left_id]
        right = blocking_res.admitted_cards[rp.score.right_id]
        final_positive_tuples.append((pid, origin, left.card_id, right.card_id))

        if origin == "stage5":
            dec = stage5_by_pid[pid]
            sha, loc = _first_primary_locator(
                left, right, dec.expanded_locators, fallback_source_sha256
            )
            detail = dec.structured_provenance()
            method_v = CASCADE_STAGE5_METHOD_VERSION
            actor = cfg.actor_stage5
            grade = "E4"
        else:
            sha, loc = _first_primary_locator(left, right, (), fallback_source_sha256)
            detail = _structured_stage4_detail(stage4_by_pid[pid], left, right)
            method_v = CASCADE_STAGE4_METHOD_VERSION
            actor = cfg.actor_stage4
            grade = "E3" if rp.score.has_e1_e2_anchor else "E4"

        if cfg.emit_mode == "judgement":
            _append_row(
                record_kind="judgement",
                left=left,
                right=right,
                verdict_or_proposed="positive",
                evidence_grade=grade,
                method_version=method_v,
                actor=actor,
                rationale_or_detail=detail,
                category=None,
                reason=None,
                locator=loc,
                disposition=None,
                ruling=None,
                source_sha256=sha,
            )
        else:
            _append_row(
                record_kind="review_queue",
                left=left,
                right=right,
                verdict_or_proposed="positive",
                evidence_grade=grade,
                method_version=method_v,
                actor=actor,
                rationale_or_detail=detail,
                category=RULING_RESIDUAL_HELD,
                reason=f"{origin}_calibrated_positive_held_default_mode",
                locator=loc,
                disposition="held",
                ruling=RULING_RESIDUAL_HELD,
                source_sha256=sha,
            )

    # 2. Emit Stage 5 residual abstains, budget deferrals, and anti-chaining cuts as review_queue (held).
    emitted_pids = set(final_pos_pids)
    for dec in stage5_res.decisions:
        if dec.pair_id in emitted_pids:
            continue
        if dec.final_verdict == "non_match":
            continue
        left = blocking_res.admitted_cards[dec.left_id]
        right = blocking_res.admitted_cards[dec.right_id]
        sha, loc = _first_primary_locator(
            left, right, dec.expanded_locators, fallback_source_sha256
        )
        if dec.deferred_budget:
            cat = RULING_BUDGET_DEFERRED_HELD
            ruling = RULING_BUDGET_DEFERRED_HELD
            reason = dec.abstain_reason or "stage5_budget_cap_reached"
        else:
            cat = RULING_RESIDUAL_HELD
            ruling = RULING_RESIDUAL_HELD
            if dec.pair_id in demoted_stage5_pids:
                reason = "stage5_match_cut_by_partition_anti_chaining"
            else:
                reason = dec.abstain_reason or stage4_by_pid[dec.pair_id].route_reason
        detail = dec.structured_provenance()
        _append_row(
            record_kind="review_queue",
            left=left,
            right=right,
            verdict_or_proposed="review",
            evidence_grade=None,
            method_version=CASCADE_STAGE5_METHOD_VERSION,
            actor=cfg.actor_stage5,
            rationale_or_detail=detail,
            category=cat,
            reason=reason,
            locator=loc,
            disposition="held",
            ruling=ruling,
            source_sha256=sha,
        )
        emitted_pids.add(dec.pair_id)

    # 3. Any residual pair not in stage5 (should be empty, defensive guard).
    for rp in stage4_res.residual_ambiguous:
        if rp.score.pair_id in emitted_pids:
            continue
        left = blocking_res.admitted_cards[rp.score.left_id]
        right = blocking_res.admitted_cards[rp.score.right_id]
        sha, loc = _first_primary_locator(left, right, (), fallback_source_sha256)
        _append_row(
            record_kind="review_queue",
            left=left,
            right=right,
            verdict_or_proposed="review",
            evidence_grade=None,
            method_version=CASCADE_STAGE4_METHOD_VERSION,
            actor=cfg.actor_stage4,
            rationale_or_detail=_structured_stage4_detail(rp, left, right),
            category=RULING_RESIDUAL_HELD,
            reason=rp.route_reason,
            locator=loc,
            disposition="held",
            ruling=RULING_RESIDUAL_HELD,
            source_sha256=sha,
        )
        emitted_pids.add(rp.score.pair_id)

    jq_table = (
        pa.Table.from_pylist(rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
        if rows
        else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
    )

    return CascadeResult(
        blocking=blocking_res,
        feature_rows=feature_rows,
        clique_contraction=clique_res,
        evidential_scores=evidential_scores,
        stage4=stage4_res,
        stage5=stage5_res,
        final_positive_pairs=tuple(final_positive_tuples),
        final_partition_audit=final_audit,
        challenge_report=challenge_report,
        blind_audit_verification=blind_verification,
        emit_mode=cfg.emit_mode,
        judgement_or_queue=jq_table,
    )


# ---------------------------------------------------------------------------
# Declarative ConnectorSpec Implementation (Zero Direct Spine Mutations!)
# ---------------------------------------------------------------------------


@dataclass
class ErCascadeConnector:
    """Declarative ``ConnectorSpec`` wrapping the 5-stage AI ER Cascade.

    Emits STRICTLY ``judgement_or_queue`` (all other 4 Arrow tables are guaranteed empty).
    Binds Stream 4A's mined ``state_statutory_agent_stoplist.parquet`` automatically when
    provided via ``ctx.input_pins["statutory_agent_stoplist"]``.
    """

    cards: Sequence[EntityCard]
    calibration_artifact: CalibrationArtifact
    config: CascadeConfig = field(default_factory=CascadeConfig)
    stoplist: StoplistProvider | None = None
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset()
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset()
    llm_client: LLMClient | None = None
    replay_cache: ReplayCache | None = None
    blind_audit_receipt: BlindAuditReceipt | None = None
    source_pins: tuple[ConnectorInputPin, ...] = ()
    last_result: CascadeResult | None = field(default=None, init=False, repr=False)

    # ConnectorSpec declarative attributes:
    name: str = "er-cascade"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Strictly read-only over publishable entity cards; emits only judgement_or_queue; "
                "defaults to review_queue(disposition='held') and never persists LLM prose."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: _DEFAULT_VISUAL_REVIEW_REF
    )
    lineage_entry_ref: str = "evaluation/lineage.md#er-cascade-wave4b"
    identifier_systems: tuple[str, ...] = ()
    relationship_types: tuple[str, ...] = ()
    asserters: tuple[str, ...] = ()

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Run Stages 1-5 and emit strictly ``ConnectorOutput(judgement_or_queue=...)``."""
        active_pins: list[ConnectorInputPin] = list(self.source_pins)
        stop = self.stoplist

        # Bind 4A's mined statutory-agent stoplist cleanly via ConnectorContext.input_pins if present.
        if stop is None and "statutory_agent_stoplist" in ctx.input_pins:
            stoplist_pin = ctx.input_pins["statutory_agent_stoplist"]
            verify_input_pin(stoplist_pin)
            stop = SeedStoplistProvider.from_parquet(stoplist_pin.path)
            if stoplist_pin not in active_pins:
                active_pins.append(stoplist_pin)

        # Load prior negative judgements from base snapshot if available and not explicitly overridden.
        negatives = set(self.prior_negatives)
        prior_j_path = ctx.base_tables.get("linked/entity-judgements")
        if prior_j_path is not None and Path(prior_j_path).is_file():
            negatives |= load_prior_negatives_from_parquet(Path(prior_j_path))

        # Load CorpFam parent-subsidiary pairs from projected_relationships if present in base tables.
        parent_subs = set(self.parent_subsidiary_pairs)
        proj_rel_path = ctx.base_tables.get("answers/projected-relationships")
        if proj_rel_path is not None and Path(proj_rel_path).is_file():
            parent_subs |= load_parent_subsidiary_pairs_from_parquet(
                Path(proj_rel_path)
            )

        fallback_sha = active_pins[0].sha256 if active_pins else ""
        created_dt = datetime(
            ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, 0, 0, tzinfo=UTC
        )

        result = run_er_cascade(
            self.cards,
            calibration_artifact=self.calibration_artifact,
            config=self.config,
            stoplist=stop,
            prior_negatives=frozenset(negatives),
            parent_subsidiary_pairs=frozenset(parent_subs),
            llm_client=self.llm_client,
            replay_cache=self.replay_cache,
            blind_audit_receipt=self.blind_audit_receipt,
            created_at=created_dt,
            fallback_source_sha256=fallback_sha,
        )
        self.last_result = result

        # Commit Boundary Invariant: ALL non-judgement tables are STRICTLY empty!
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=result.judgement_or_queue,
            source_pins=tuple(active_pins),
        )


__all__ = [
    "CASCADE_METHOD_VERSION",
    "CASCADE_STAGE4_METHOD_VERSION",
    "CASCADE_STAGE5_METHOD_VERSION",
    "MIN_AUDIT_SAMPLE_FLOOR",
    "RULING_BUDGET_DEFERRED_HELD",
    "RULING_RESIDUAL_HELD",
    "BlindAuditReceipt",
    "BlindAuditVerification",
    "BoundMethod",
    "CascadeConfig",
    "CascadeGateError",
    "CascadeResult",
    "ChallengeRegressionReport",
    "EmitMode",
    "ErCascadeConnector",
    "clopper_pearson_one_sided_95_lb",
    "run_er_cascade",
    "verify_blind_audit_receipt",
    "verify_challenge_zero_regressions",
    "wilson_lower_bound",
    "wilson_one_sided_95_lb",
    "wilson_two_sided_95_lb",
]
