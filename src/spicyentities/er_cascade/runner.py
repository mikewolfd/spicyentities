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
   (a) Verified Stage 3 ``CalibrationArtifact`` with finite ``ECE <= 0.03`` and valid SHA-256;
   (b) ``0`` regressions across ALL 367 items in ``evaluation/challenge.jsonl`` plus
       ``DISPUTED_HEARING_UEIS``, ``WITNESS_REVISION_HOLDS``, and ``hearing_representation.HELD``;
   (c) Per-stratum digest-pinned ``BlindAuditReceipt`` (with verified on-disk file & SHA-256)
       covering EVERY emitted positive stratum and mathematically clearing ``>= 0.99`` 95% LB;
   (d) Stage 4 locked Guarded Union-Find + incremental Stage 5 compatibility & Tarjan
       anti-chaining confirming ``0`` ``once_per_entity``, ``0`` transitive negative, and
       ``0`` CorpFam violations, with zero silently dropped pairs.
4. Stage 4C alignment (``guard:positive-judgement-applied``): emits ``record_kind='judgement'``
   ONLY for Stage 4C-admissible pairs (mention-to-entity or same-entity confirmation);
   cross-entity spine merge proposals route cleanly to ``review_queue`` (``disposition='held'``)
   and ``CascadeResult.cross_entity_merge_proposals`` for offline Phase B ledger closure.
5. Positive structured-grammar provenance ONLY (``STRUCTURED_RATIONALE_RE``): ZERO LLM prose!
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import tempfile
from collections import Counter, defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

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
    CalibrationMetrics,
    InterpretableDecisionModel,
    QuarantineReport,
    default_challenge_jsonl_path,
    verify_calibration_artifact,
)
from spicyentities.er_cascade.evilink_abstain import (
    EvidentialScore,
    PartitionAuditStats,
    RoutedPair,
    Stage4Result,
    Stage4Thresholds,
    _canonical_edge,
    _connected_components,
    _find_bridges_iterative,
    compute_evidential_scores,
    route_stage4_pairs,
    verify_partition_invariants,
)
from spicyentities.er_cascade.features import (
    GENERIC_SINGLE_TOKENS,
    OWNERSHIP_SUBSIDIARY_PREDICATES,
    _LEGAL_SUFFIX_TOKENS,
    BlockingConfig,
    BlockingResult,
    CliqueContractionResult,
    EntityCard,
    PairFeatureRow,
    SeedStoplistProvider,
    StoplistProvider,
    check_pair_hard_exclusions,
    contract_alpha_core_cliques,
    extract_stage2_features,
    load_parent_subsidiary_pairs_from_parquet,
    load_prior_negatives_from_parquet,
    run_stage1_blocking,
    strip_legal_suffixes,
)
from spicyentities.er_cascade.llm_residual import (
    LLMClient,
    LLMResidualConfig,
    LLMValidatedDecision,
    ReplayCache,
    Stage5Result,
    Stage5Stats,
    run_stage5_llm_residual,
)
from spicyentities.guards import (
    DISPUTED_HEARING_UEIS,
    MENTION_SYSTEMS,
    NON_MERGE_KEY_SYSTEMS,
    WITNESS_REVISION_HOLDS,
    once_per_entity_systems,
)
from spicyentities.hearing_representation import HELD as REPRESENTATION_HOLDS
from spicyentities.names import normalize_name, normalized_sql, registered_key, registered_sql
from spicyentities.precision import ALPHA, THRESHOLD, beta_ppf
from spicyentities.relationships import mention_identifier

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

# Positive structured-grammar allowlist mirrored by guard:er-cascade-no-prose-rationale!
# Disallows ANY arbitrary prose sentences outside structured key=value;locators=[...] tokens,
# while permitting legitimate primary-source locator text (e.g. 'because-foundation') inside [...].
STRUCTURED_RATIONALE_PATTERN: str = (
    r"^stage=stage[45];[A-Za-z0-9_.,:;=@|/~+-]+;locators=\[[^\]]*\]$"
)
STRUCTURED_POSITIVE_RATIONALE_PATTERN: str = (
    r"^stage=stage[45];[A-Za-z0-9_.,:;=@|/~+-]+;locators=\[[^\]]+\]$"
)
STRUCTURED_RATIONALE_RE = re.compile(STRUCTURED_RATIONALE_PATTERN)
STRUCTURED_POSITIVE_RATIONALE_RE = re.compile(STRUCTURED_POSITIVE_RATIONALE_PATTERN)

# Pinned SHA-256 of evaluation/challenge.jsonl (369 items: 367 base + 2 Wave 4 org negatives)
# with honest unresolved_gap disposition until human raw visual-review sign-off before judgement promotion.
CHALLENGE_JSONL_SHA256 = (
    "4316527f19d908592290c4535f5164d252a13be4fd2063333eafee971339d766"
)
_DEFAULT_VISUAL_REVIEW_REF = RawVisualReviewRef(
    ticket_id="ss-wave4b-er-cascade",
    review_doc_path="evaluation/lineage.md",
    original_path="evaluation/challenge.jsonl",
    original_sha256=CHALLENGE_JSONL_SHA256,
    locator_or_page="challenge.jsonl#1-369",
    viewed_image_path="pending:wave4-int-visual-review",
    sample_limits=(
        "Pending human raw visual review sign-off prior to 4-INT judgement promotion; "
        "connector defaults to emit_mode='review_queue'."
    ),
    disposition="unresolved_gap",
)


class CascadeGateError(ValueError):
    """Raised when ``emit_mode='judgement'`` fails any of the four commit-boundary gates."""


def _require_strict_int(value: Any, name: str) -> int:
    """Reject ``bool`` and non-``int`` values cleanly (prevents True==1 / False==0 bypasses)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            f"{name} must be an int (not {type(value).__name__}): {value!r}"
        )
    return value


def stratum_key_for_pair(
    entity_kind: str,
    left_source_system: str,
    right_source_system: str,
    method_version: str,
) -> str:
    """Canonical precision-gate stratum key ``<kind>:<sysA>~<sysB>@<method_version>``."""
    a, b = sorted((left_source_system, right_source_system))
    return f"{entity_kind}:{a}~{b}@{method_version}"


# ---------------------------------------------------------------------------
# Exact Precision Lower Bounds & Digest-Pinned Blind Audit Verification
# ---------------------------------------------------------------------------


def clopper_pearson_one_sided_95_lb(successes: int, n: int) -> float:
    """Exact one-sided 95% Clopper-Pearson lower bound using ``spicyentities.precision.beta_ppf``.

    At 0 errors: ``200/200 -> 0.98513 < 0.99`` (fails); ``299/299 -> 0.99003 >= 0.99`` (passes).
    """
    _require_strict_int(successes, "successes")
    _require_strict_int(n, "n")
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
    _require_strict_int(successes, "successes")
    _require_strict_int(n, "n")
    if (
        isinstance(z, bool)
        or not isinstance(z, (int, float))
        or not math.isfinite(float(z))
        or float(z) <= 0.0
    ):
        raise ValueError(f"Invalid Wilson critical value z={z!r}")
    if n <= 0 or successes < 0 or successes > n:
        raise ValueError(f"Invalid binomial counts: successes={successes}, n={n}")
    p_hat = successes / float(n)
    zf = float(z)
    z2 = zf * zf
    denom = 1.0 + z2 / float(n)
    center = p_hat + z2 / (2.0 * n)
    rad = zf * math.sqrt((p_hat * (1.0 - p_hat) + z2 / (4.0 * n)) / float(n))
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

    def __post_init__(self) -> None:
        _require_strict_int(
            self.frame_N_h, f"BlindAuditReceipt({self.stratum!r}).frame_N_h"
        )
        _require_strict_int(
            self.sample_n, f"BlindAuditReceipt({self.stratum!r}).sample_n"
        )
        _require_strict_int(
            self.successes, f"BlindAuditReceipt({self.stratum!r}).successes"
        )


@dataclass(frozen=True, slots=True)
class BlindAuditVerification:
    """Verified statistical lower bounds from a digest-pinned ``BlindAuditReceipt``."""

    stratum: str
    method_version: str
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
    expected_stratum: str | None = None,
    threshold: float = THRESHOLD,
) -> BlindAuditVerification:
    """Fail closed unless ``receipt`` is file+SHA-256 verified, stratum-matched, and clears ``>= 0.99`` 95% LB."""
    if receipt is None:
        raise CascadeGateError(
            "emit_mode='judgement' refused: missing digest-pinned BlindAuditReceipt clearing >= 0.99 95% LB"
        )
    _require_strict_int(emitted_positive_count, "emitted_positive_count")
    if emitted_positive_count < 0:
        raise CascadeGateError(
            f"emitted_positive_count must be >= 0, got {emitted_positive_count}"
        )
    if not isinstance(receipt.stratum, str) or not receipt.stratum.strip():
        raise CascadeGateError("BlindAuditReceipt.stratum must be a non-empty string")
    if expected_stratum is not None and receipt.stratum != expected_stratum:
        raise CascadeGateError(
            f"BlindAuditReceipt stratum mismatch: receipt={receipt.stratum!r} != expected={expected_stratum!r}"
        )
    if (
        not isinstance(receipt.method_version, str)
        or not receipt.method_version.strip()
    ):
        raise CascadeGateError(
            "BlindAuditReceipt.method_version must be a non-empty string"
        )
    if f"@{receipt.method_version}" not in receipt.stratum:
        raise CascadeGateError(
            f"BlindAuditReceipt.stratum ({receipt.stratum!r}) does not match "
            f"method_version ({receipt.method_version!r})"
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
    if receipt.receipt_path is None:
        raise CascadeGateError(
            f"BlindAuditReceipt({receipt.stratum!r}) refused: receipt_path is required for on-disk SHA-256 verification"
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

    # Mandatory on-disk file existence, exact SHA-256 digest, and ALL 7 schema fields!
    rpath = Path(receipt.receipt_path)
    if not rpath.is_file():
        raise CascadeGateError(f"BlindAuditReceipt file missing: {rpath}")
    actual_sha, _ = stream_file_sha256_and_size(rpath)
    if actual_sha != receipt.expected_sha256:
        raise CascadeGateError(
            f"BlindAuditReceipt SHA-256 mismatch for {rpath}: "
            f"expected {receipt.expected_sha256[:12]}, got {actual_sha[:12]}"
        )
    try:
        payload = json.loads(rpath.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise CascadeGateError(
            f"BlindAuditReceipt file is not valid JSON: {rpath}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise CascadeGateError(
            f"BlindAuditReceipt JSON root must be an object: {rpath}"
        )

    for str_field, expected_val in (
        ("stratum", receipt.stratum),
        ("method_version", receipt.method_version),
        ("reviewer_family", receipt.reviewer_family),
        ("bound_method", receipt.bound_method),
    ):
        file_val = payload.get(str_field)
        if not isinstance(file_val, str) or file_val != expected_val:
            raise CascadeGateError(
                f"BlindAuditReceipt file field mismatch on {str_field!r}: "
                f"file={file_val!r} != receipt={expected_val!r}"
            )
    for int_field, expected_int in (
        ("frame_N_h", receipt.frame_N_h),
        ("sample_n", receipt.sample_n),
        ("successes", receipt.successes),
    ):
        file_val = payload.get(int_field)
        if (
            isinstance(file_val, bool)
            or not isinstance(file_val, int)
            or file_val != expected_int
        ):
            raise CascadeGateError(
                f"BlindAuditReceipt file field mismatch on {int_field!r}: "
                f"file={file_val!r} ({type(file_val).__name__}) != receipt={expected_int!r}"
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
        method_version=receipt.method_version,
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
# Gate 2: Challenge Benchmark Zero-Regression Check (All 367 Items + Holds)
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
    """Check proposed cascade positives (including transitive closure!) & negatives against ``challenge.jsonl``
    plus ``DISPUTED_HEARING_UEIS``, ``WITNESS_REVISION_HOLDS``, and ``hearing_representation.HELD`` (1,713 keys)."""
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
    repr_holds = set(REPRESENTATION_HOLDS)

    def _extract_witness_hex16(ident: str) -> str:
        # ct_witness_appearance identifiers are either 16-hex directly or carry a 16-hex suffix/token.
        m = re.search(r"([0-9a-f]{16})", ident.lower())
        return m.group(1) if m else ident.lower()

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
            if k[1] == "ct_witness_appearance":
                w_hex = _extract_witness_hex16(k[2])
                if w_hex in witness_holds or any(h in k[2] for h in witness_holds):
                    regressions.append(
                        f"hearing-representation:witness_revision_hold:{k[2]}"
                    )
                if w_hex in repr_holds:
                    regressions.append(f"hearing-representation:held:{k[2]}")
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
# Stage 4C Entity-Index Loading & Cross-Entity Merge Proposals
# ---------------------------------------------------------------------------


def load_entity_identifier_index(
    path: Path,
    *,
    candidate_keys: Collection[tuple[str, str, str]] | None = None,
    scratch_dir: Path | None = None,
) -> dict[tuple[str, str, str], str]:
    """Load ``(entity_kind, source_system, source_identifier) -> entity_id`` via spillable DuckDB.

    When ``candidate_keys`` is supplied, joins against a small Arrow table inside DuckDB so
    only keys for the active candidate cards are returned (never loading 22M rows into Python!).
    """
    path = Path(path)
    if candidate_keys is not None:
        uniq_keys = sorted(
            {(str(k), str(s), str(i)) for k, s, i in candidate_keys if k and s and i}
        )
        if not uniq_keys:
            return {}
    else:
        uniq_keys = None

    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="er_eid_idx_"
    ) as tmp_dir_str:
        spill_dir = Path(tmp_dir_str) / "spill"
        spill_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute("SET memory_limit = '2GB'")
            con.execute("SET threads = 3")
            con.execute("SET preserve_insertion_order = false")
            con.execute(
                f"SET temp_directory = '{str(spill_dir).replace(chr(39), chr(39) * 2)}'"
            )
            _register_parquet_duck(con, "b_ids", path)
            cols = {
                str(r[0]).lower() for r in con.execute("DESCRIBE b_ids").fetchall()
            }
            eid_expr = (
                "COALESCE(CAST(org_id AS VARCHAR), CAST(person_id AS VARCHAR))"
                if ("org_id" in cols and "person_id" in cols)
                else (
                    "CAST(org_id AS VARCHAR)"
                    if "org_id" in cols
                    else "CAST(person_id AS VARCHAR)"
                )
            )
            if uniq_keys is not None:
                con.register(
                    "_cand_keys",
                    pa.table(
                        {
                            "entity_kind": pa.array(
                                [k for k, _, _ in uniq_keys], type=pa.string()
                            ),
                            "source_system": pa.array(
                                [s for _, s, _ in uniq_keys], type=pa.string()
                            ),
                            "source_identifier": pa.array(
                                [i for _, _, i in uniq_keys], type=pa.string()
                            ),
                        }
                    ),
                )
                rows = con.execute(
                    f"""
                    SELECT i.entity_kind, i.source_system, i.source_identifier, {eid_expr} AS eid
                    FROM b_ids AS i
                    SEMI JOIN _cand_keys AS ck
                      ON ck.entity_kind = i.entity_kind
                     AND ck.source_system = i.source_system
                     AND ck.source_identifier = i.source_identifier
                    WHERE {eid_expr} IS NOT NULL
                    ORDER BY i.entity_kind, i.source_system, i.source_identifier, eid
                    """
                ).fetchall()
            else:
                rows = con.execute(
                    f"""
                    SELECT entity_kind, source_system, source_identifier, {eid_expr} AS eid
                    FROM b_ids
                    WHERE entity_kind IS NOT NULL
                      AND source_system IS NOT NULL
                      AND source_identifier IS NOT NULL
                      AND {eid_expr} IS NOT NULL
                    ORDER BY entity_kind, source_system, source_identifier, eid
                    """
                ).fetchall()
        finally:
            con.close()

    index: dict[tuple[str, str, str], str] = {}
    for kind, sys_name, ident, eid in rows:
        if kind and sys_name and ident and eid:
            index[(str(kind), str(sys_name), str(ident))] = str(eid)
    return index


@dataclass(frozen=True, slots=True)
class CrossEntityMergeProposal:
    """Verified cross-entity merge proposal routed for offline Phase B ledger/redirect closure."""

    pair_id: str
    stage: str
    entity_kind: str
    left_source_system: str
    left_source_identifier: str
    left_entity_id: str
    right_source_system: str
    right_source_identifier: str
    right_entity_id: str
    evidence_grade: str
    method_version: str
    structured_detail: str
    locator: str
    source_sha256: str


# ---------------------------------------------------------------------------
# Locked Stage 4 + Incremental Stage 5 Partition Integration (Zero Evictions!)
# ---------------------------------------------------------------------------


def _merge_locked_stage4_with_stage5(
    stage4_res: Stage4Result,
    stage5_decisions: Sequence[LLMValidatedDecision],
    stage4_by_pid: Mapping[str, RoutedPair],
    cards: Mapping[str, EntityCard],
    *,
    thresholds: Stage4Thresholds,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    calibration_passed: bool = True,
) -> tuple[
    tuple[tuple[str, str, EvidentialScore], ...],
    dict[str, str],
    tuple[tuple[str, ...], ...],
    int,
    int,
]:
    """Lock calibrated Stage 4 ``auto_positive`` edges first, then incrementally admit compatible Stage 5 matches.

    Guarantees:
    - Uncalibrated Stage 5 LLM ``confidence`` NEVER outranks or evicts a locked calibrated Stage 4 ``auto_positive``.
    - Every Stage 5 match that would create a transitive ``once_per_entity``, negative, CorpFam,
      or weak Tarjan bridge conflict is demoted to ``demoted_reasons`` (and routed to ``review_queue``).
    """
    ope_set = frozenset(once_per_entity_systems())
    parent_uf: dict[str, str] = {}
    members_uf: dict[str, set[str]] = {}

    def _find(x: str) -> str:
        if x not in parent_uf:
            parent_uf[x] = x
            members_uf[x] = {x}
        while parent_uf[x] != x:
            parent_uf[x] = parent_uf[parent_uf[x]]
            x = parent_uf[x]
        return x

    def _union_roots(ra: str, rb: str) -> None:
        if ra == rb:
            return
        if (len(members_uf[ra]), rb) < (len(members_uf[rb]), ra):
            ra, rb = rb, ra
        parent_uf[rb] = ra
        members_uf[ra] |= members_uf[rb]
        del members_uf[rb]

    def _can_merge_roots(ra: str, rb: str) -> str | None:
        for na in members_uf[ra]:
            ca = cards.get(na)
            if ca is None:
                continue
            for nb in members_uf[rb]:
                cb = cards.get(nb)
                if cb is None:
                    continue
                excl = check_pair_hard_exclusions(
                    ca,
                    cb,
                    prior_negatives=prior_negatives,
                    parent_subsidiary_pairs=parent_subsidiary_pairs,
                    once_per_entity_set=ope_set,
                )
                if excl is not None:
                    return f"locked_stage4_uf_{excl}"
        return None

    admitted_edges: dict[tuple[str, str], tuple[str, EvidentialScore]] = {}
    demoted_reasons: dict[str, str] = {}
    uf_cuts = 0
    bridge_cuts = 0

    # 1. Lock calibrated Stage 4 auto_positives first (already UF + Tarjan verified!).
    for rp in sorted(stage4_res.auto_positives, key=lambda r: r.score.pair_id):
        sc = rp.score
        ek = _canonical_edge(sc.left_id, sc.right_id)
        ru, rv = _find(sc.left_id), _find(sc.right_id)
        if ru != rv:
            _union_roots(ru, rv)
        admitted_edges[ek] = ("stage4", sc)

    # 2. Incrementally evaluate Stage 5 verified matches without ever evicting Stage 4 edges!
    s5_matches = sorted(
        (d for d in stage5_decisions if d.final_verdict == "match"),
        key=lambda d: (-d.confidence, d.pair_id),
    )
    for dec in s5_matches:
        if not calibration_passed:
            demoted_reasons[dec.pair_id] = "calibration_gate_failed_fallback"
            continue
        orig_sc = stage4_by_pid[dec.pair_id].score
        ek = _canonical_edge(orig_sc.left_id, orig_sc.right_id)
        if ek in admitted_edges:
            continue
        ru, rv = _find(orig_sc.left_id), _find(orig_sc.right_id)
        if ru != rv:
            conflict = _can_merge_roots(ru, rv)
            if conflict is not None:
                uf_cuts += 1
                demoted_reasons[dec.pair_id] = conflict
                continue

        # Check if adding this Stage 5 match creates a weak Tarjan bridge in a |V| >= 3 component.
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
            uncertainty_u=min(orig_sc.uncertainty_u, thresholds.u_max),
            rival_margin=orig_sc.rival_margin,
            left_rival_prob=orig_sc.left_rival_prob,
            right_rival_prob=orig_sc.right_rival_prob,
            independent_channel_count=max(
                orig_sc.independent_channel_count, len(dec.independent_channels)
            ),
            independent_channels=dec.independent_channels,
            has_e1_e2_anchor=orig_sc.has_e1_e2_anchor,
            blocking_group=orig_sc.blocking_group,
        )
        trial_edges = {k: sc for k, (_, sc) in admitted_edges.items()}
        trial_edges[ek] = promoted_sc
        trial_nodes = sorted({n for pair in trial_edges for n in pair})
        comp_of_edge = next(
            (c for c in _connected_components(trial_nodes, trial_edges) if ek[0] in c),
            [],
        )
        if len(comp_of_edge) >= 3:
            cset = set(comp_of_edge)
            sub_adj: dict[str, list[str]] = {n: [] for n in comp_of_edge}
            for u, v in trial_edges:
                if u in cset and v in cset:
                    sub_adj[u].append(v)
                    sub_adj[v].append(u)
            bridges = _find_bridges_iterative(comp_of_edge, sub_adj)
            if ek in bridges and (
                dec.confidence < thresholds.bridge_min_p_cal
                or orig_sc.rival_margin < thresholds.bridge_min_margin
            ):
                bridge_cuts += 1
                demoted_reasons[dec.pair_id] = (
                    "stage5_match_cut_by_tarjan_anti_chaining"
                )
                continue

        if ru != rv:
            _union_roots(ru, rv)
        admitted_edges[ek] = ("stage5", promoted_sc)

    final_pos = tuple(
        (sc.pair_id, origin, sc)
        for _, (origin, sc) in sorted(
            admitted_edges.items(), key=lambda kv: kv[1][1].pair_id
        )
    )
    edge_map = {k: sc for k, (_, sc) in admitted_edges.items()}
    active_nodes = sorted({n for ek in edge_map for n in ek})
    clusters = tuple(
        tuple(c) for c in _connected_components(active_nodes, edge_map) if len(c) >= 2
    )
    return final_pos, demoted_reasons, clusters, uf_cuts, bridge_cuts


# ---------------------------------------------------------------------------
# P2-1: Clique Contraction Stage 5 De-duplication Helper
# ---------------------------------------------------------------------------


def _run_stage5_with_clique_dedup(
    residual_pairs: Sequence[RoutedPair],
    cards: Mapping[str, EntityCard],
    clique_res: CliqueContractionResult | None,
    *,
    llm_client: LLMClient | None,
    config: LLMResidualConfig,
    replay_cache: ReplayCache | None,
    stoplist: StoplistProvider,
) -> tuple[Stage5Result, int]:
    """Use ``alpha-Core-Clique`` medoid super-records to avoid redundant Stage 5 LLM calls on clique peers."""
    if clique_res is None or clique_res.clique_count == 0 or not residual_pairs:
        return (
            run_stage5_llm_residual(
                residual_pairs,
                cards,
                llm_client=llm_client,
                config=config,
                replay_cache=replay_cache,
                stoplist=stoplist,
            ),
            0,
        )

    c2s = clique_res.card_to_super_id
    super_by_id = {sr.super_id: sr for sr in clique_res.super_records}

    by_super_pair: dict[tuple[str, str], list[RoutedPair]] = defaultdict(list)
    reps: list[RoutedPair] = []
    for rp in residual_pairs:
        sl = c2s.get(rp.score.left_id, rp.score.left_id)
        sr = c2s.get(rp.score.right_id, rp.score.right_id)
        if sl == sr:
            # Intra-clique pair was NOT auto-accepted by Stage 4 (e.g. single D7 lineage channel),
            # so keep it eligible for Stage 5 adjudication rather than dropping it from LLM review.
            reps.append(rp)
        else:
            spk = (sl, sr) if sl <= sr else (sr, sl)
            by_super_pair[spk].append(rp)

    peers_by_rep_pid: dict[str, list[RoutedPair]] = {}
    deduped_count = 0

    for spk in sorted(by_super_pair):
        group = by_super_pair[spk]
        med_a = super_by_id[spk[0]].medoid_card_id if spk[0] in super_by_id else spk[0]
        med_b = super_by_id[spk[1]].medoid_card_id if spk[1] in super_by_id else spk[1]
        med_edge = _canonical_edge(med_a, med_b)
        group_sorted = sorted(
            group,
            key=lambda r: (
                0
                if _canonical_edge(r.score.left_id, r.score.right_id) == med_edge
                else 1,
                -r.score.p_cal,
                r.score.pair_id,
            ),
        )
        rep = group_sorted[0]
        reps.append(rep)
        if len(group_sorted) > 1:
            peers_by_rep_pid[rep.score.pair_id] = group_sorted[1:]
            deduped_count += len(group_sorted) - 1

    base_s5 = run_stage5_llm_residual(
        reps,
        cards,
        llm_client=llm_client,
        config=config,
        replay_cache=replay_cache,
        stoplist=stoplist,
    )
    rep_dec_by_pid = {d.pair_id: d for d in base_s5.decisions}
    all_decisions: list[LLMValidatedDecision] = list(base_s5.decisions)

    # Propagate representative outcomes safely to skipped inter-clique peers (never auto-promoting peers
    # without their own verified locators: peers inherit non_match/abstain or route to review_queue).
    for rep_pid, peers in peers_by_rep_pid.items():
        rep_dec = rep_dec_by_pid[rep_pid]
        for peer in peers:
            if rep_dec.final_verdict == "non_match":
                all_decisions.append(
                    LLMValidatedDecision(
                        pair_id=peer.score.pair_id,
                        left_id=peer.score.left_id,
                        right_id=peer.score.right_id,
                        entity_kind=peer.score.entity_kind,
                        raw_verdict="clique_medoid_propagated_non_match",
                        final_verdict="non_match",
                        confidence=rep_dec.confidence,
                        abstain_reason=None,
                        verified_locator_ids=rep_dec.verified_locator_ids,
                        expanded_locators=rep_dec.expanded_locators,
                        independent_channels=rep_dec.independent_channels,
                        conflict_flags=rep_dec.conflict_flags,
                        hallucinated_locator_ids=(),
                        from_cache=True,
                        cache_key=rep_dec.cache_key,
                    )
                )
            else:
                all_decisions.append(
                    LLMValidatedDecision(
                        pair_id=peer.score.pair_id,
                        left_id=peer.score.left_id,
                        right_id=peer.score.right_id,
                        entity_kind=peer.score.entity_kind,
                        raw_verdict="clique_medoid_deduped",
                        final_verdict="abstain",
                        confidence=rep_dec.confidence,
                        abstain_reason=f"clique_medoid_deduped:{rep_dec.final_verdict}",
                        verified_locator_ids=(),
                        expanded_locators=rep_dec.expanded_locators,
                        independent_channels=rep_dec.independent_channels,
                        conflict_flags=rep_dec.conflict_flags,
                        hallucinated_locator_ids=(),
                        from_cache=True,
                        cache_key=rep_dec.cache_key,
                        deferred_budget=rep_dec.deferred_budget,
                    )
                )

    all_decisions.sort(key=lambda d: d.pair_id)
    st = base_s5.stats
    merged_stats = Stage5Stats(
        eligible_pairs=st.eligible_pairs,
        ineligible_pairs=st.ineligible_pairs,
        cache_hits=st.cache_hits,
        llm_pairs_called=st.llm_pairs_called,
        llm_batches_called=st.llm_batches_called,
        budget_deferred_pairs=sum(1 for d in all_decisions if d.deferred_budget),
        verified_matches=sum(1 for d in all_decisions if d.final_verdict == "match"),
        verified_non_matches=sum(
            1 for d in all_decisions if d.final_verdict == "non_match"
        ),
        abstained_pairs=sum(1 for d in all_decisions if d.final_verdict == "abstain"),
        schema_violation_rejections=st.schema_violation_rejections,
        hallucinated_locator_rejections=st.hallucinated_locator_rejections,
        missing_two_sided_rejections=st.missing_two_sided_rejections,
        conflict_flag_rejections=st.conflict_flag_rejections,
        stoplist_evidence_rejections=st.stoplist_evidence_rejections,
        single_lineage_rejections=st.single_lineage_rejections,
        low_confidence_rejections=st.low_confidence_rejections,
        input_tokens_used=st.input_tokens_used,
        output_tokens_used=st.output_tokens_used,
        usd_cost_spent=st.usd_cost_spent,
        stop_reason=st.stop_reason,
    )
    return Stage5Result(
        decisions=tuple(all_decisions), stats=merged_stats
    ), deduped_count


# ---------------------------------------------------------------------------
# Top-Level Config, Result & Orchestrator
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
    cross_entity_merge_proposals: tuple[CrossEntityMergeProposal, ...]
    final_partition_audit: PartitionAuditStats
    challenge_report: ChallengeRegressionReport
    blind_audit_verification: BlindAuditVerification | None
    blind_audit_verifications: Mapping[str, BlindAuditVerification]
    clique_deduped_stage5_pairs: int
    emit_mode: EmitMode
    judgement_or_queue: pa.Table


def _sanitize_locator_for_brackets(loc: str) -> str:
    return (
        loc.replace("]", "%5D")
        .replace("[", "%5B")
        .replace("\n", " ")
        .replace("\r", " ")
    )


def _sanitize_kv_token(val: str) -> str:
    # Restrict structured kv tokens strictly to the allowlist alphabet (no spaces or prose!).
    cleaned = re.sub(r"[^A-Za-z0-9_.,:=@|/~+-]", "_", (val or "").strip())
    return cleaned or "none"


def _structured_stage4_detail(
    rp: RoutedPair,
    left: EntityCard,
    right: EntityCard,
    *,
    cross_entity_merge_proposal: bool = False,
) -> str:
    sc = rp.score
    locs: list[str] = []
    for card in (left, right):
        for ev in card.all_evidence():
            if ev.source_sha256 and ev.evidence_locator:
                locs.append(
                    f"{ev.source_sha256[:12]}:{_sanitize_locator_for_brackets(ev.evidence_locator)}"
                )
    loc_str = ",".join(sorted(set(locs)))
    extra = ";cross_entity_merge_proposal=1" if cross_entity_merge_proposal else ""
    detail = (
        f"stage=stage4;route={_sanitize_kv_token(rp.route)};reason={_sanitize_kv_token(rp.route_reason)};"
        f"p_cal={sc.p_cal:.4f};u={sc.uncertainty_u:.4f};margin={sc.rival_margin:.4f};"
        f"ind_channels={sc.independent_channel_count}{extra};locators=[{loc_str}]"
    )
    if not STRUCTURED_RATIONALE_RE.fullmatch(detail):
        raise CascadeGateError(
            f"Structured provenance grammar violation on Stage 4 detail: {detail!r}"
        )
    return detail


def _structured_stage5_detail(
    dec: LLMValidatedDecision,
    *,
    cross_entity_merge_proposal: bool = False,
) -> str:
    loc_str = ",".join(
        f"{sha[:12]}:{_sanitize_locator_for_brackets(loc)}"
        for sha, loc in dec.expanded_locators
    )
    reason_part = (
        f";abstain_reason={_sanitize_kv_token(dec.abstain_reason)}"
        if dec.abstain_reason
        else ""
    )
    extra = ";cross_entity_merge_proposal=1" if cross_entity_merge_proposal else ""
    detail = (
        f"stage=stage5;verdict={_sanitize_kv_token(dec.final_verdict)};conf={dec.confidence:.4f};"
        f"ind_channels={len(dec.independent_channels)}{reason_part}{extra};locators=[{loc_str}]"
    )
    if not STRUCTURED_RATIONALE_RE.fullmatch(detail):
        raise CascadeGateError(
            f"Structured provenance grammar violation on Stage 5 detail: {detail!r}"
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


def _normalize_receipt_map(
    receipts: BlindAuditReceipt
    | Mapping[str, BlindAuditReceipt]
    | Sequence[BlindAuditReceipt]
    | None,
) -> dict[str, BlindAuditReceipt]:
    if receipts is None:
        return {}
    if isinstance(receipts, BlindAuditReceipt):
        return {receipts.stratum: receipts}
    if isinstance(receipts, Mapping):
        out: dict[str, BlindAuditReceipt] = {}
        for k, v in receipts.items():
            if not isinstance(v, BlindAuditReceipt):
                raise CascadeGateError(
                    f"Invalid BlindAuditReceipt for stratum {k!r}: {type(v).__name__}"
                )
            out[v.stratum] = v
        return out
    out_seq: dict[str, BlindAuditReceipt] = {}
    for item in receipts:
        if not isinstance(item, BlindAuditReceipt):
            raise CascadeGateError(
                f"Invalid BlindAuditReceipt entry: {type(item).__name__}"
            )
        out_seq[item.stratum] = item
    return out_seq


def _classify_stage4c_admission(
    left: EntityCard,
    right: EntityCard,
    indexed_entity_ids: Mapping[tuple[str, str, str], str] | None,
) -> tuple[
    Literal["admit_judgement", "cross_entity_merge_proposal", "unindexed_endpoint"],
    str | None,
    str | None,
]:
    """Determine whether Stage 4C ``connector_engine`` can admit a positive judgement without quarantine."""
    l_is_mention = left.source_system in MENTION_SYSTEMS
    r_is_mention = right.source_system in MENTION_SYSTEMS

    def _resolve_eid(card: EntityCard) -> str | None:
        if indexed_entity_ids is not None:
            return indexed_entity_ids.get(
                (card.entity_kind, card.source_system, card.source_identifier)
            )
        return card.entity_id

    l_eid = None if l_is_mention else _resolve_eid(left)
    r_eid = None if r_is_mention else _resolve_eid(right)

    if l_is_mention and r_is_mention:
        return "unindexed_endpoint", None, None
    if l_is_mention != r_is_mention:
        target_eid = r_eid if l_is_mention else l_eid
        if indexed_entity_ids is not None and target_eid is None:
            return "unindexed_endpoint", l_eid, r_eid
        return "admit_judgement", l_eid, r_eid

    # Both non-mention sides:
    if l_eid is not None and r_eid is not None:
        if l_eid == r_eid:
            return "admit_judgement", l_eid, r_eid
        return "cross_entity_merge_proposal", l_eid, r_eid
    if indexed_entity_ids is not None:
        return "unindexed_endpoint", l_eid, r_eid
    # Standalone call without base entity index or entity_id annotations:
    return "admit_judgement", l_eid, r_eid


def run_er_cascade(
    cards: Sequence[EntityCard],
    *,
    calibration_artifact: CalibrationArtifact,
    config: CascadeConfig | None = None,
    stoplist: StoplistProvider | None = None,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    indexed_entity_ids: Mapping[tuple[str, str, str], str] | None = None,
    llm_client: LLMClient | None = None,
    replay_cache: ReplayCache | None = None,
    blind_audit_receipt: BlindAuditReceipt
    | Mapping[str, BlindAuditReceipt]
    | Sequence[BlindAuditReceipt]
    | None = None,
    created_at: datetime | None = None,
    fallback_source_sha256: str = "",
) -> CascadeResult:
    """Execute the full 5-Stage Context-Grounded AI ER Cascade and build ``judgement_or_queue``."""
    cfg = CascadeConfig() if config is None else config
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist
    ts_utc = datetime.now(UTC) if created_at is None else created_at.astimezone(UTC)

    # Gate 1: Stage 3 calibration check (review_queue mode degrades safely; judgement mode fails closed!).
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

    # Stage 5: Bounded batched LLM residual ER with P2-1 alpha-Core-Clique medoid de-duplication!
    stage5_res, clique_deduped_s5 = _run_stage5_with_clique_dedup(
        stage4_res.residual_ambiguous,
        blocking_res.admitted_cards,
        clique_res,
        llm_client=llm_client,
        config=cfg.llm_residual,
        replay_cache=replay_cache,
        stoplist=stop,
    )

    # P0-3: Lock calibrated Stage 4 auto_positives FIRST, then incrementally merge compatible Stage 5 matches!
    stage4_by_pid = {rp.score.pair_id: rp for rp in stage4_res.routed_pairs}
    stage5_by_pid = {d.pair_id: d for d in stage5_res.decisions}

    (
        final_pos_entries,
        demoted_s5_reasons,
        final_clusters,
        extra_uf_cuts,
        extra_bridge_cuts,
    ) = _merge_locked_stage4_with_stage5(
        stage4_res,
        stage5_res.decisions,
        stage4_by_pid,
        blocking_res.admitted_cards,
        thresholds=cfg.stage4_thresholds,
        prior_negatives=prior_negatives,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
        calibration_passed=calibration_ok,
    )
    final_pos_pids = {pid for pid, _, _ in final_pos_entries}

    # Gate 4 invariant audit on final clusters.
    ope_v, neg_v, corp_v = verify_partition_invariants(
        final_clusters,
        blocking_res.admitted_cards,
        prior_negatives=prior_negatives,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
    )
    verified_neg_pids = {rp.score.pair_id for rp in stage4_res.auto_negatives} | {
        d.pair_id for d in stage5_res.decisions if d.final_verdict == "non_match"
    }
    final_audit = PartitionAuditStats(
        total_pairs=len(feature_rows),
        auto_positive_count=len(final_pos_pids),
        auto_negative_count=len(verified_neg_pids),
        residual_ambiguous_count=len(feature_rows)
        - len(final_pos_pids)
        - len(verified_neg_pids),
        uf_conflict_cuts=stage4_res.audit.uf_conflict_cuts + extra_uf_cuts,
        tarjan_bridge_cuts=stage4_res.audit.tarjan_bridge_cuts + extra_bridge_cuts,
        cluster_count=len(final_clusters),
        max_cluster_size=max((len(c) for c in final_clusters), default=0),
        once_per_entity_violations=ope_v,
        transitive_negative_violations=neg_v,
        corpfam_violations=corp_v,
    )

    # Gate 2: Check ALL 367 items in evaluation/challenge.jsonl + DISPUTED_HEARING_UEIS + WITNESS_REVISION_HOLDS + REPRESENTATION_HOLDS!
    pos_card_pairs = [
        (
            blocking_res.admitted_cards[sc.left_id],
            blocking_res.admitted_cards[sc.right_id],
        )
        for _, _, sc in final_pos_entries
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

    # Compute exact per-stratum positive counts for Gate 3 verification!
    emitted_strata_counts: Counter[str] = Counter()
    for _pid, origin, sc in final_pos_entries:
        left = blocking_res.admitted_cards[sc.left_id]
        right = blocking_res.admitted_cards[sc.right_id]
        method_v = (
            CASCADE_STAGE5_METHOD_VERSION
            if origin == "stage5"
            else CASCADE_STAGE4_METHOD_VERSION
        )
        skey = stratum_key_for_pair(
            left.entity_kind, left.source_system, right.source_system, method_v
        )
        emitted_strata_counts[skey] += 1

    # Enforce ALL FOUR Commit-Boundary Gates when emit_mode == "judgement"!
    blind_verifications: dict[str, BlindAuditVerification] = {}
    if cfg.emit_mode == "judgement":
        if not calibration_ok:
            raise CascadeGateError(
                "Gate 1 failed: Stage 3 calibration artifact did not clear ECE <= 0.03"
            )
        if not challenge_report.passed:
            raise CascadeGateError(
                f"Gate 2 failed: {len(challenge_report.regressions)} challenge regression(s): "
                f"{challenge_report.regressions[:5]}"
            )
        # Gate 3 (P0-2): Per-stratum digest-pinned blind audit clearing >= 0.99 95% LB!
        receipt_map = _normalize_receipt_map(blind_audit_receipt)
        if not receipt_map:
            raise CascadeGateError(
                "Gate 3 failed: emit_mode='judgement' requires digest-pinned BlindAuditReceipt(s) "
                "covering every emitted positive stratum and clearing >= 0.99 95% LB"
            )
        if emitted_strata_counts:
            for skey, cnt in sorted(emitted_strata_counts.items()):
                rec = receipt_map.get(skey)
                if rec is None:
                    raise CascadeGateError(
                        f"Gate 3 failed: emitted positive stratum {skey!r} ({cnt} row(s)) "
                        f"has no matching digest-pinned BlindAuditReceipt "
                        f"(supplied strata: {sorted(receipt_map.keys())})"
                    )
                blind_verifications[skey] = verify_blind_audit_receipt(
                    rec,
                    emitted_positive_count=cnt,
                    expected_stratum=skey,
                    threshold=cfg.precision_threshold,
                )
        else:
            for skey, rec in sorted(receipt_map.items()):
                blind_verifications[skey] = verify_blind_audit_receipt(
                    rec,
                    emitted_positive_count=0,
                    expected_stratum=skey,
                    threshold=cfg.precision_threshold,
                )
        if ope_v > 0 or neg_v > 0 or corp_v > 0:
            raise CascadeGateError(
                f"Gate 4 failed: partition audit violations "
                f"(once_per_entity={ope_v}, transitive_negative={neg_v}, corpfam={corp_v})"
            )

    # Build strictly typed JUDGEMENT_OR_QUEUE_SCHEMA Arrow table (positive structured grammar ONLY!).
    rows: list[dict[str, Any]] = []
    final_positive_tuples: list[tuple[str, str, str, str]] = []
    cross_entity_proposals: list[CrossEntityMergeProposal] = []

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
        if not STRUCTURED_RATIONALE_RE.fullmatch(rationale_or_detail):
            raise CascadeGateError(
                f"VLDB 2026 structured-grammar gate refused rationale_or_detail: {rationale_or_detail!r}"
            )
        if record_kind == "judgement" and verdict_or_proposed == "positive":
            if not STRUCTURED_POSITIVE_RATIONALE_RE.fullmatch(rationale_or_detail):
                raise CascadeGateError(
                    "Active positive judgement MUST carry non-empty primary-source locators=[.+]: "
                    f"{rationale_or_detail!r}"
                )
        # Canonical deterministic left/right ordering matching connector_engine pair normalization.
        a = (left.source_system, left.source_identifier)
        b = (right.source_system, right.source_identifier)
        if a <= b:
            ls, li, rs, ri = a[0], a[1], b[0], b[1]
        else:
            ls, li, rs, ri = b[0], b[1], a[0], a[1]
        has_mention = (ls in MENTION_SYSTEMS) or (rs in MENTION_SYSTEMS)
        row_audience = (
            "internal_evidence_only"
            if (record_kind == "judgement" and has_mention)
            else "publishable"
        )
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
                "audience": row_audience,
                "category": category,
                "reason": reason,
                "locator": locator,
                "disposition": disposition,
                "ruling": ruling,
                "source_sha256": source_sha256,
            }
        )

    # 1. Emit final verified positives (Stage 4 locked auto_positives + compatible Stage 5 matches).
    for pid, origin, sc in final_pos_entries:
        left = blocking_res.admitted_cards[sc.left_id]
        right = blocking_res.admitted_cards[sc.right_id]
        final_positive_tuples.append((pid, origin, left.card_id, right.card_id))

        if origin == "stage5":
            dec = stage5_by_pid[pid]
            sha, loc = _first_primary_locator(
                left, right, dec.expanded_locators, fallback_source_sha256
            )
            method_v = CASCADE_STAGE5_METHOD_VERSION
            actor = cfg.actor_stage5
            grade = "E4"
        else:
            sha, loc = _first_primary_locator(left, right, (), fallback_source_sha256)
            method_v = CASCADE_STAGE4_METHOD_VERSION
            actor = cfg.actor_stage4
            grade = "E3" if sc.has_e1_e2_anchor else "E4"

        if cfg.emit_mode == "judgement":
            # P0-1: Align with connector_engine Stage 4C (guard:positive-judgement-applied)!
            admit_status, l_eid, r_eid = _classify_stage4c_admission(
                left, right, indexed_entity_ids
            )
            if admit_status == "admit_judgement":
                detail = (
                    _structured_stage5_detail(stage5_by_pid[pid])
                    if origin == "stage5"
                    else _structured_stage4_detail(stage4_by_pid[pid], left, right)
                )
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
            elif admit_status == "cross_entity_merge_proposal":
                assert l_eid is not None and r_eid is not None
                detail = (
                    _structured_stage5_detail(
                        stage5_by_pid[pid], cross_entity_merge_proposal=True
                    )
                    if origin == "stage5"
                    else _structured_stage4_detail(
                        stage4_by_pid[pid],
                        left,
                        right,
                        cross_entity_merge_proposal=True,
                    )
                )
                cross_entity_proposals.append(
                    CrossEntityMergeProposal(
                        pair_id=pid,
                        stage=origin,
                        entity_kind=left.entity_kind,
                        left_source_system=left.source_system,
                        left_source_identifier=left.source_identifier,
                        left_entity_id=l_eid,
                        right_source_system=right.source_system,
                        right_source_identifier=right.source_identifier,
                        right_entity_id=r_eid,
                        evidence_grade=grade,
                        method_version=method_v,
                        structured_detail=detail,
                        locator=loc,
                        source_sha256=sha,
                    )
                )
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
                    reason="cross_entity_merge_proposal_for_ledger_closure",
                    locator=loc,
                    disposition="held",
                    ruling=RULING_RESIDUAL_HELD,
                    source_sha256=sha,
                )
            else:
                detail = (
                    _structured_stage5_detail(stage5_by_pid[pid])
                    if origin == "stage5"
                    else _structured_stage4_detail(stage4_by_pid[pid], left, right)
                )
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
                    reason="unindexed_endpoint_held_for_review",
                    locator=loc,
                    disposition="held",
                    ruling=RULING_RESIDUAL_HELD,
                    source_sha256=sha,
                )
        else:
            detail = (
                _structured_stage5_detail(stage5_by_pid[pid])
                if origin == "stage5"
                else _structured_stage4_detail(stage4_by_pid[pid], left, right)
            )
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

    # 2. Emit EVERY Stage 5 non-positive/non-negative (abstains, budget deferrals, demoted matches) to review_queue.
    emitted_pids = set(final_pos_pids)
    for dec in stage5_res.decisions:
        if dec.pair_id in emitted_pids or dec.final_verdict == "non_match":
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
            if dec.pair_id in demoted_s5_reasons:
                reason = demoted_s5_reasons[dec.pair_id]
            else:
                reason = dec.abstain_reason or stage4_by_pid[dec.pair_id].route_reason
        detail = _structured_stage5_detail(dec)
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

    # 3. Zero-vanish safety net: emit ANY remaining non-negative candidate pair to review_queue!
    for frow in feature_rows:
        if frow.pair_id in emitted_pids or frow.pair_id in verified_neg_pids:
            continue
        rp = stage4_by_pid[frow.pair_id]
        left = blocking_res.admitted_cards[frow.left_id]
        right = blocking_res.admitted_cards[frow.right_id]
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
        emitted_pids.add(frow.pair_id)

    jq_table = (
        pa.Table.from_pylist(rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
        if rows
        else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
    )
    first_ver = next(iter(blind_verifications.values()), None)

    return CascadeResult(
        blocking=blocking_res,
        feature_rows=feature_rows,
        clique_contraction=clique_res,
        evidential_scores=evidential_scores,
        stage4=stage4_res,
        stage5=stage5_res,
        final_positive_pairs=tuple(final_positive_tuples),
        cross_entity_merge_proposals=tuple(cross_entity_proposals),
        final_partition_audit=final_audit,
        challenge_report=challenge_report,
        blind_audit_verification=first_ver,
        blind_audit_verifications=blind_verifications,
        clique_deduped_stage5_pairs=clique_deduped_s5,
        emit_mode=cfg.emit_mode,
        judgement_or_queue=jq_table,
    )


# ---------------------------------------------------------------------------
# Post-Wave-3/4A Auto-Loading of EntityCards from Full Phase-1+Base Catalog
# ---------------------------------------------------------------------------


def _register_parquet_duck(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> None:
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def load_entity_cards_from_tables(
    base_tables: Mapping[str, Path],
    *,
    as_of: date | None = None,
    include_tier2: bool = True,
    max_cards: int = 250_000,
    scratch_dir: Path | None = None,
) -> tuple[EntityCard, ...]:
    """Load publishable active organization ``EntityCard``s from a full Phase-1+base catalog.

    Scales cleanly to 10M+ state-charter catalogs by running spillable DuckDB with a
    ``temp_directory`` and pre-filtering ``state_charter`` Tier-2 rows strictly to charters
    sharing a non-empty ``(reg_key, state)`` with at least one other distinct active
    publishable organization!
    """
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    if (
        orgs_path is None
        or ids_path is None
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return ()

    redir_path = base_tables.get("linked/entity-redirects")
    labels_path = base_tables.get("linked/entity-labels")
    rels_path = base_tables.get("linked/entity-relationships")
    once_sys = set(once_per_entity_systems())
    non_merge_in = ", ".join(f"'{s}'" for s in sorted(NON_MERGE_KEY_SYSTEMS))
    tier_filter = "" if include_tier2 else "AND o.org_id LIKE 'org:%'"
    as_of_clause = (
        f"AND (i.valid_from IS NULL OR i.valid_from <= DATE '{as_of.isoformat()}') "
        f"AND (i.valid_through IS NULL OR i.valid_through >= DATE '{as_of.isoformat()}')"
        if as_of is not None
        else ""
    )

    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="er_cards_"
    ) as tmp_dir_str:
        spill_dir = Path(tmp_dir_str) / "spill"
        spill_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute("SET memory_limit = '2GB'")
            con.execute("SET threads = 3")
            con.execute("SET preserve_insertion_order = false")
            con.execute("SET TimeZone = 'UTC'")
            con.execute(
                f"SET temp_directory = '{str(spill_dir).replace(chr(39), chr(39) * 2)}'"
            )
            _register_parquet_duck(con, "c_orgs", Path(orgs_path))
            _register_parquet_duck(con, "c_ids", Path(ids_path))
            if redir_path is not None and Path(redir_path).is_file():
                _register_parquet_duck(con, "c_redir", Path(redir_path))
                redir_join = "LEFT JOIN c_redir AS r ON r.superseded_id = i.org_id"
                resolved_oid = "COALESCE(r.current_id, i.org_id)"
            else:
                redir_join = ""
                resolved_oid = "i.org_id"

            o_cols = {
                str(r[0]).lower() for r in con.execute("DESCRIBE c_orgs").fetchall()
            }
            norm_expr = (
                f"COALESCE(NULLIF(TRIM(o.normalized_name), ''), {normalized_sql('o.canonical_name')})"
                if "normalized_name" in o_cols
                else normalized_sql("o.canonical_name")
            )
            reg_expr = registered_sql(norm_expr)
            # Active publishable non-trust orgs with a non-merge-key primary anchor.
            con.execute(
                f"""
                CREATE TEMP TABLE _cand_base AS
                WITH resolved_ids AS (
                    SELECT {resolved_oid} AS org_id,
                           i.source_system,
                           i.source_identifier,
                           i.is_primary
                    FROM c_ids AS i
                    {redir_join}
                    WHERE i.entity_kind = 'organization'
                      AND i.org_id IS NOT NULL
                      AND i.audience = 'publishable'
                      {as_of_clause}
                ),
                prim_id AS (
                    SELECT
                        org_id,
                        MIN(struct_pack(
                            prio := CASE WHEN is_primary THEN 0 ELSE 1 END,
                            sys := source_system,
                            ident := source_identifier
                        )) AS w
                    FROM resolved_ids
                    WHERE source_system NOT IN ({non_merge_in})
                    GROUP BY org_id
                ),
                active_orgs AS (
                    SELECT
                        o.org_id,
                        o.canonical_name,
                        {norm_expr} AS norm_name,
                        {reg_expr} AS reg_key,
                        o.org_kind,
                        UPPER(TRIM(COALESCE(o.state, ''))) AS state_2,
                        p.w.sys AS source_system,
                        p.w.ident AS source_identifier
                    FROM c_orgs AS o
                    JOIN prim_id AS p ON p.org_id = o.org_id
                    WHERE o.status = 'active'
                      AND o.audience = 'publishable'
                      AND COALESCE(o.org_kind, '') <> 'sec_reporting_trust'
                      AND o.canonical_name IS NOT NULL
                      AND TRIM(o.canonical_name) <> ''
                      {tier_filter}
                ),
                shared_name_state AS (
                    SELECT reg_key, state_2
                    FROM active_orgs
                    WHERE reg_key <> '' AND length(state_2) = 2
                    GROUP BY reg_key, state_2
                    HAVING COUNT(DISTINCT org_id) >= 2
                )
                SELECT ao.*
                FROM active_orgs AS ao
                LEFT JOIN shared_name_state AS s
                  ON s.reg_key = ao.reg_key AND s.state_2 = ao.state_2
                WHERE ao.org_id LIKE 'org:%'
                   OR ao.source_system <> 'state_charter'
                   OR s.reg_key IS NOT NULL
                ORDER BY CASE WHEN ao.org_id LIKE 'org:%' THEN 0 ELSE 1 END,
                         ao.org_id ASC
                LIMIT {int(max_cards)}
                """
            )

            selected_rows = con.execute(
                """
                SELECT org_id, canonical_name, norm_name, org_kind, state_2,
                       source_system, source_identifier
                FROM _cand_base
                ORDER BY org_id ASC
                """
            ).fetchall()
            if not selected_rows:
                return ()

            # Collect non-sensitive once_per_entity anchors for selected orgs.
            anchors_by_oid: dict[str, dict[str, set[str]]] = defaultdict(
                lambda: defaultdict(set)
            )
            for oid, ssys, sid in con.execute(
                f"""
                SELECT {resolved_oid} AS org_id, i.source_system, i.source_identifier
                FROM c_ids AS i
                {redir_join}
                SEMI JOIN _cand_base AS cb ON cb.org_id = {resolved_oid}
                WHERE i.entity_kind = 'organization'
                  AND i.audience = 'publishable'
                  {as_of_clause}
                """
            ).fetchall():
                if str(ssys) in once_sys:
                    anchors_by_oid[str(oid)][str(ssys)].add(str(sid))

            aliases_by_oid: dict[str, list[str]] = defaultdict(list)
            if labels_path is not None and Path(labels_path).is_file():
                _register_parquet_duck(con, "c_lbl", Path(labels_path))
                for oid, lbl in con.execute(
                    """
                    SELECT l.entity_id, l.label
                    FROM c_lbl AS l
                    SEMI JOIN _cand_base AS cb ON cb.org_id = l.entity_id
                    WHERE l.entity_kind = 'organization'
                      AND l.label_kind IN ('former', 'dba', 'alias', 'short')
                      AND l.label IS NOT NULL
                    """
                ).fetchall():
                    aliases_by_oid[str(oid)].append(str(lbl))

            parents_by_oid: dict[str, set[str]] = defaultdict(set)
            if rels_path is not None and Path(rels_path).is_file():
                _register_parquet_duck(con, "c_rels", Path(rels_path))
                own_in = ", ".join(
                    f"'{p}'" for p in sorted(OWNERSHIP_SUBSIDIARY_PREDICATES)
                )
                for child_oid, parent_oid in con.execute(
                    f"""
                    SELECT cb_s.org_id, cb_o.org_id
                    FROM c_rels AS r
                    JOIN _cand_base AS cb_s
                      ON cb_s.source_system = r.subject_system
                     AND cb_s.source_identifier = r.subject_identifier
                    JOIN _cand_base AS cb_o
                      ON cb_o.source_system = r.object_system
                     AND cb_o.source_identifier = r.object_identifier
                    WHERE r.audience = 'publishable'
                      AND r.relationship_type IN ({own_in})
                    """
                ).fetchall():
                    if child_oid and parent_oid and child_oid != parent_oid:
                        parents_by_oid[str(child_oid)].add(str(parent_oid))

            cards: list[EntityCard] = []
            for oid, cname, nname, okind, st2, ssys, sid in selected_rows:
                oid_s = str(oid)
                norm_s = normalize_name(str(cname)) or str(nname)
                ns_anchors = {
                    sys_k: frozenset(vals)
                    for sys_k, vals in anchors_by_oid.get(oid_s, {}).items()
                }
                cards.append(
                    EntityCard(
                        card_id=f"{ssys}:{sid}",
                        entity_kind="organization",
                        source_system=str(ssys),
                        source_identifier=str(sid),
                        canonical_name=str(cname),
                        normalized_name=norm_s,
                        entity_id=oid_s,
                        state=str(st2) if len(str(st2 or "")) == 2 else None,
                        primary_role_or_kind=str(okind or ""),
                        audience="publishable",
                        source_table="linked/organizations",
                        non_sensitive_anchors=ns_anchors,
                        alias_names=tuple(sorted(set(aliases_by_oid.get(oid_s, ())))[:10]),
                        publishable_parents=frozenset(parents_by_oid.get(oid_s, ())),
                        evidence_locator=f"catalog:linked/organizations#{oid_s}",
                    )
                )
            return tuple(cards)
        finally:
            con.close()


# ---------------------------------------------------------------------------
# Phase-2 Cross-Connector Spine Reconciler (J0-1) + org_precision_gate()
# ---------------------------------------------------------------------------

CROSS_RECONCILE_METHOD_VERSION = "cross-connector-reconcile@1.0"
CROSS_RECONCILE_ACTOR = "connector:cross-connector-reconcile"
RULING_CROSS_NAME_STATE_HELD = "cross-connector-name-state-held"

_CROSS_EXPLICIT_DESIGNATORS: frozenset[str] = frozenset(
    {
        "llc",
        "pllc",
        "inc",
        "incorporated",
        "corp",
        "corporation",
        "lp",
        "llp",
        "lllp",
        "ltd",
        "limited",
        "plc",
        "bancorp",
        "na",
        "fsb",
        "pc",
        "pa",
    }
)
_CROSS_GENERIC_BARE_STEMS: frozenset[str] = (
    GENERIC_SINGLE_TOKENS
    | _LEGAL_SUFFIX_TOKENS
    | frozenset(
        {
            "holdings",
            "holding",
            "ventures",
            "properties",
            "enterprises",
            "investments",
            "investment",
            "management",
            "partners",
            "partnership",
            "services",
            "solutions",
            "group",
            "capital",
            "fund",
            "funds",
            "realty",
            "trust",
            "associates",
            "consulting",
            "industries",
            "development",
            "financial",
            "advisors",
            "advisers",
            "equity",
            "assets",
            "global",
            "national",
            "international",
            "american",
            "united",
            "first",
        }
    )
)
_SPINE_RECONCILE_SYSTEMS: frozenset[str] = frozenset(
    {"sam", "sec", "sec_crd", "cms_pac_id", "lei", "fdic_cert"}
)
_US_STATES_2: frozenset[str] = frozenset(
    {
        "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
        "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
        "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
        "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
        "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
        "DC", "PR", "VI", "GU", "AS", "MP",
    }
)


def is_distinctive_legal_org_name(
    raw_name: str, *, stoplist: StoplistProvider | None = None
) -> bool:
    """Strict deterministic corporate-name guard for same-state cross-connector reconciliation.

    Requires an unambiguous legal-entity designator, rejects statutory agents/registered-agent
    stoplist names, and rejects bare generic stems (e.g., ``Holdings LLC``, ``Capital Partners LLC``).
    """
    norm = registered_key(normalize_name(raw_name))
    if not norm:
        return False
    stop = stoplist or SeedStoplistProvider()
    if stop.is_statutory_agent_name(norm):
        return False
    tokens = norm.split()
    if len(tokens) < 2:
        return False
    if not (set(tokens) & _CROSS_EXPLICIT_DESIGNATORS):
        return False
    stem = strip_legal_suffixes(norm)
    stem_tokens = [t for t in stem.split() if len(t) >= 2]
    if not stem_tokens:
        return False
    # Require at least one truly distinctive non-generic stem token of length >= 3.
    distinctive = [
        t for t in stem_tokens if t not in _CROSS_GENERIC_BARE_STEMS and len(t) >= 3
    ]
    return len(distinctive) >= 1


def org_precision_gate(
    receipts: BlindAuditReceipt
    | Mapping[str, BlindAuditReceipt]
    | Sequence[BlindAuditReceipt]
    | None,
    *,
    stratum: str,
    emitted_positive_count: int,
    threshold: float = THRESHOLD,
) -> BlindAuditVerification | None:
    """Verify whether a digest-pinned ``BlindAuditReceipt`` clears ``>= 0.99`` 95% LB for ``stratum``.

    Returns ``BlindAuditVerification`` if verified; returns ``None`` if no receipt is supplied
    (signaling fail-closed ``review_queue`` routing); raises ``CascadeGateError`` if a supplied
    receipt for ``stratum`` is malformed or fails ``>= 0.99``.
    """
    if receipts is None:
        return None
    if isinstance(receipts, BlindAuditReceipt):
        receipt_map: dict[str, BlindAuditReceipt] = {receipts.stratum: receipts}
    elif isinstance(receipts, Mapping):
        receipt_map = {str(k): v for k, v in receipts.items()}
    else:
        receipt_map = {r.stratum: r for r in receipts}
    receipt = receipt_map.get(stratum)
    if receipt is None:
        return None
    return verify_blind_audit_receipt(
        receipt,
        emitted_positive_count=emitted_positive_count,
        expected_stratum=stratum,
        threshold=threshold,
    )


@dataclass
class CrossConnectorReconciler:
    """Phase-2 declarative ``ConnectorSpec`` reconciling full Phase-1+base organizations.

    Runs over the materialized Phase-1+base catalog (NEVER stale pre-Wave-3 snapshots!) and
    discovers:
    1. Any remaining unlinked exact deterministic ``gleif_ra_entity <-> state_charter`` pairs
       (with official state-SOS RA code + bidi/OR-hyphen/TX-zero normalization + exact legal name).
    2. Deterministic ``SAM`` / ``ADV`` / ``CMS`` / ``SEC`` / ``LEI`` <-> ``state_charter`` and
       Tier-1 same-state exact ``registered_key`` legal-name pairs guarded by
       ``is_distinctive_legal_org_name()``, strict 1:1 uniqueness on BOTH sides, zero
       ``once_per_entity`` / negative / open-hold / CorpFam conflicts, and fail-closed
       ``org_precision_gate()`` (routes to ``review_queue`` with ``cross-connector-name-state-held``
       unless a verified digest-pinned ``BlindAuditReceipt`` clears ``>= 0.99`` 95% LB!).
    """

    org_audit_receipts: (
        BlindAuditReceipt
        | Mapping[str, BlindAuditReceipt]
        | Sequence[BlindAuditReceipt]
        | None
    ) = None
    stoplist: StoplistProvider | None = None
    source_pins: tuple[ConnectorInputPin, ...] = ()
    last_stats: dict[str, int] = field(default_factory=dict, init=False, repr=False)
    last_verified_merge_proposals: tuple[CrossEntityMergeProposal, ...] = field(
        default=(), init=False, repr=False
    )

    name: str = "cross-connector-reconcile"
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
                "Read-only Phase-2 cross-connector reconciler over full Phase-1+base publishable "
                "organizations; executes Pass A/B candidate discovery inside disk-backed spillable "
                "DuckDB, enforces strict whole-bucket 1:1 uniqueness, pairwise conflict checks, "
                "corporate-designator + non-generic + stoplist walls, fail-closed org_precision_gate(), "
                "and Stage 4C-safe CrossEntityMergeProposal routing."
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
        orgs_path = ctx.base_tables.get("linked/organizations")
        ids_path = ctx.base_tables.get("linked/entity-identifiers")
        if (
            orgs_path is None
            or ids_path is None
            or not Path(orgs_path).is_file()
            or not Path(ids_path).is_file()
        ):
            self.last_stats = {
                "gleif_ra_proposals": 0,
                "name_state_proposals": 0,
                "verified_merge_proposals": 0,
                "judgements_emitted": 0,
                "queue_rows_emitted": 0,
            }
            self.last_verified_merge_proposals = ()
            return ConnectorOutput(
                entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
                id_claim=ID_CLAIM_SCHEMA.empty_table(),
                rel_claim=REL_CLAIM_SCHEMA.empty_table(),
                label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
                judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
                source_pins=self.source_pins,
            )

        from spicyentities.connectors.state_charters import (
            GLEIF_STATE_SOS_RA_CODES,
            _sql_normalize_charter_match,
            normalize_charter_number_for_gleif_match,
        )

        active_pins = list(self.source_pins)
        stop = self.stoplist
        if stop is None:
            stoplist_pin = ctx.input_pins.get(
                "statutory_agent_stoplist"
            ) or ctx.input_pins.get("state_statutory_agent_stoplist")
            if stoplist_pin is not None:
                verify_input_pin(stoplist_pin)
                stop = SeedStoplistProvider.from_parquet(stoplist_pin.path)
                if stoplist_pin not in active_pins:
                    active_pins.append(stoplist_pin)
            else:
                stop = SeedStoplistProvider()

        redir_path = ctx.base_tables.get("linked/entity-redirects")
        judg_path = ctx.base_tables.get("linked/entity-judgements")
        rq_path = ctx.base_tables.get("linked/review-queue")
        rels_path = ctx.base_tables.get("linked/entity-relationships")
        orig_path = ctx.base_tables.get("original/originals")

        fallback_sha = active_pins[0].sha256 if active_pins else ""
        if not fallback_sha and orig_path is not None and Path(orig_path).is_file():
            con_sha = duckdb.connect(":memory:")
            try:
                _register_parquet_duck(con_sha, "orig", Path(orig_path))
                row_sha = con_sha.execute(
                    "SELECT sha256 FROM orig WHERE sha256 IS NOT NULL ORDER BY sha256 ASC LIMIT 1"
                ).fetchone()
                if row_sha and row_sha[0]:
                    fallback_sha = str(row_sha[0])
            finally:
                con_sha.close()

        once_sys = set(once_per_entity_systems())
        non_merge_in = ", ".join(f"'{s}'" for s in sorted(NON_MERGE_KEY_SYSTEMS))
        spine_sys_in = ", ".join(f"'{s}'" for s in sorted(_SPINE_RECONCILE_SYSTEMS))
        us_states_in = ", ".join(f"'{s}'" for s in sorted(_US_STATES_2))
        as_of_sql = f"DATE '{ctx.as_of.isoformat()}'"
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        # Execute Pass A & Pass B candidate discovery inside a disk-backed spillable DuckDB
        # connection so 10M-22M base catalogs NEVER materialize full Python dicts or OOM!
        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        org_meta: dict[str, dict[str, Any]] = {}
        gleif_ra_index: dict[tuple[str, str], list[str]] = defaultdict(list)
        charter_index: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)
        held_anchors: set[tuple[str, str]] = set()

        with tempfile.TemporaryDirectory(
            dir=ctx.scratch_dir, prefix="cross_reconcile_duck_"
        ) as duck_dir_str:
            duck_dir = Path(duck_dir_str)
            tmp_db = duck_dir / "cross_reconcile.duckdb"
            spill_dir = duck_dir / "spill"
            spill_dir.mkdir(parents=True, exist_ok=True)
            tmp_db.unlink(missing_ok=True)
            Path(f"{tmp_db}.wal").unlink(missing_ok=True)
            con = duckdb.connect(str(tmp_db))
            try:
                con.execute("SET memory_limit = '2GB'")
                con.execute("SET threads = 3")
                con.execute("SET preserve_insertion_order = false")
                con.execute("SET TimeZone = 'UTC'")
                con.execute(
                    f"SET temp_directory = '{str(spill_dir).replace(chr(39), chr(39) * 2)}'"
                )
                _register_parquet_duck(con, "b_orgs", Path(orgs_path))
                _register_parquet_duck(con, "b_ids", Path(ids_path))
                if redir_path is not None and Path(redir_path).is_file():
                    _register_parquet_duck(con, "b_redir", Path(redir_path))
                    redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
                    resolved_oid = "COALESCE(r.current_id, i.org_id)"
                else:
                    redir_join = ""
                    resolved_oid = "i.org_id"

                con.execute(
                    f"""
                    CREATE TABLE _resolved_ids AS
                    SELECT
                        {resolved_oid} AS org_id,
                        i.source_system,
                        i.source_identifier,
                        COALESCE(i.is_primary, FALSE) AS is_primary
                    FROM b_ids AS i
                    {redir_join}
                    WHERE i.entity_kind = 'organization'
                      AND i.org_id IS NOT NULL
                      AND i.audience = 'publishable'
                      AND (i.valid_from IS NULL OR i.valid_from <= {as_of_sql})
                      AND (i.valid_through IS NULL OR i.valid_through >= {as_of_sql})
                    """
                )
                con.execute(
                    f"""
                    CREATE TABLE _prim_id AS
                    SELECT
                        org_id,
                        MIN(struct_pack(
                            prio := CASE
                                WHEN is_primary AND source_system IN ({spine_sys_in}) THEN 0
                                WHEN is_primary THEN 1
                                ELSE 2
                            END,
                            sys := source_system,
                            ident := source_identifier
                        )) AS w
                    FROM _resolved_ids
                    WHERE source_system NOT IN ({non_merge_in})
                    GROUP BY org_id
                    """
                )

                norm_expr = normalized_sql("o.canonical_name")
                reg_expr = registered_sql(norm_expr)
                con.execute(
                    f"""
                    CREATE TABLE _active_orgs AS
                    SELECT
                        o.org_id,
                        o.canonical_name,
                        {norm_expr} AS norm_name,
                        {reg_expr} AS reg_key,
                        COALESCE(o.org_kind, '') AS org_kind,
                        CASE
                            WHEN UPPER(TRIM(COALESCE(o.state, ''))) IN ({us_states_in})
                                THEN UPPER(TRIM(COALESCE(o.state, '')))
                            ELSE ''
                        END AS state_2,
                        p.w.sys AS prim_sys,
                        p.w.ident AS prim_id
                    FROM b_orgs AS o
                    JOIN _prim_id AS p ON p.org_id = o.org_id
                    WHERE o.status = 'active'
                      AND o.audience = 'publishable'
                      AND COALESCE(o.org_kind, '') <> 'sec_reporting_trust'
                      AND o.canonical_name IS NOT NULL
                      AND TRIM(o.canonical_name) <> ''
                      AND {norm_expr} <> ''
                    """
                )

                # Pass A candidate discovery inside disk-backed DuckDB: exact (jur, match_num) joins!
                ra_jurs: list[str] = []
                ra_codes: list[str] = []
                for jur_k, codes_v in sorted(GLEIF_STATE_SOS_RA_CODES.items()):
                    for code_v in codes_v:
                        ra_jurs.append(jur_k)
                        ra_codes.append(code_v)
                con.register(
                    "_allowed_ra",
                    pa.table(
                        {
                            "jur": pa.array(ra_jurs, type=pa.string()),
                            "ra_code": pa.array(ra_codes, type=pa.string()),
                        }
                    ),
                )
                ra_match_sql = _sql_normalize_charter_match("jur", "raw_nid")
                ch_match_sql = _sql_normalize_charter_match("jur", "raw_nid")
                con.execute(
                    f"""
                    CREATE TABLE _pass_a_ra AS
                    WITH parsed AS (
                        SELECT
                            ri.org_id,
                            UPPER(TRIM(split_part(ri.source_identifier, '|', 1))) AS ra_code,
                            UPPER(TRIM(split_part(ri.source_identifier, '|', 2))) AS jur,
                            split_part(ri.source_identifier, '|', 3) AS raw_nid
                        FROM _resolved_ids AS ri
                        SEMI JOIN _active_orgs AS ao ON ao.org_id = ri.org_id
                        WHERE ri.source_system = 'gleif_ra_entity'
                          AND length(ri.source_identifier) - length(replace(ri.source_identifier, '|', '')) = 2
                    )
                    SELECT DISTINCT p.org_id, p.jur, {ra_match_sql} AS match_num
                    FROM parsed AS p
                    SEMI JOIN _allowed_ra AS ar ON ar.jur = p.jur AND ar.ra_code = p.ra_code
                    WHERE {ra_match_sql} <> ''
                    """
                )
                con.execute(
                    f"""
                    CREATE TABLE _pass_a_ch AS
                    WITH parsed AS (
                        SELECT
                            ri.org_id,
                            UPPER(TRIM(split_part(ri.source_identifier, '|', 1))) AS jur,
                            substr(ri.source_identifier, instr(ri.source_identifier, '|') + 1) AS raw_nid
                        FROM _resolved_ids AS ri
                        SEMI JOIN _active_orgs AS ao ON ao.org_id = ri.org_id
                        WHERE ri.source_system = 'state_charter'
                          AND instr(ri.source_identifier, '|') > 1
                    )
                    SELECT DISTINCT p.org_id, p.jur, {ch_match_sql} AS match_num
                    FROM parsed AS p
                    WHERE {ch_match_sql} <> ''
                    """
                )
                con.execute(
                    """
                    CREATE TABLE _pass_a_cand_oids AS
                    SELECT DISTINCT ra.org_id
                    FROM _pass_a_ra AS ra
                    JOIN _pass_a_ch AS ch
                      ON ch.jur = ra.jur AND ch.match_num = ra.match_num AND ch.org_id <> ra.org_id
                    UNION
                    SELECT DISTINCT ch.org_id
                    FROM _pass_a_ra AS ra
                    JOIN _pass_a_ch AS ch
                      ON ch.jur = ra.jur AND ch.match_num = ra.match_num AND ch.org_id <> ra.org_id
                    """
                )

                # Pass B candidate discovery inside disk-backed DuckDB: shared (state_2, reg_key) with >= 1 spine org!
                con.execute(
                    f"""
                    CREATE TABLE _pass_b_cand_oids AS
                    WITH shared_buckets AS (
                        SELECT state_2, reg_key
                        FROM _active_orgs
                        WHERE state_2 <> ''
                          AND reg_key <> ''
                        GROUP BY state_2, reg_key
                        HAVING COUNT(DISTINCT org_id) >= 2
                           AND BOOL_OR(prim_sys IN ({spine_sys_in}))
                    )
                    SELECT DISTINCT ao.org_id
                    FROM _active_orgs AS ao
                    SEMI JOIN shared_buckets AS sb
                      ON sb.state_2 = ao.state_2 AND sb.reg_key = ao.reg_key
                    """
                )

                con.execute(
                    """
                    CREATE TABLE _cand_orgs AS
                    SELECT org_id FROM _pass_a_cand_oids
                    UNION
                    SELECT org_id FROM _pass_b_cand_oids
                    """
                )

                # Fetch ONLY surviving candidate orgs & their identifiers into Python!
                for oid, cname, nname, rkey, okind, st2, psys, pid in con.execute(
                    """
                    SELECT ao.org_id, ao.canonical_name, ao.norm_name, ao.reg_key,
                           ao.org_kind, ao.state_2, ao.prim_sys, ao.prim_id
                    FROM _active_orgs AS ao
                    SEMI JOIN _cand_orgs AS co ON co.org_id = ao.org_id
                    ORDER BY ao.org_id ASC
                    """
                ).fetchall():
                    oid_s = str(oid)
                    org_meta[oid_s] = {
                        "org_id": oid_s,
                        "canonical_name": str(cname),
                        "norm_name": str(nname),
                        "reg_key": str(rkey),
                        "org_kind": str(okind),
                        "state": str(st2),
                        "primary": (str(psys), str(pid)),
                        "systems": defaultdict(set),
                    }

                if org_meta:
                    con.execute(
                        """
                        CREATE TABLE _cand_ids AS
                        SELECT ri.org_id, ri.source_system, ri.source_identifier
                        FROM _resolved_ids AS ri
                        SEMI JOIN _cand_orgs AS co ON co.org_id = ri.org_id
                        """
                    )
                    for oid, ssys, sid in con.execute(
                        """
                        SELECT org_id, source_system, source_identifier
                        FROM _cand_ids
                        ORDER BY org_id, source_system, source_identifier
                        """
                    ).fetchall():
                        oid_s = str(oid)
                        meta = org_meta.get(oid_s)
                        if meta is None:
                            continue
                        sys_s, sid_s = str(ssys), str(sid)
                        meta["systems"][sys_s].add(sid_s)
                        if sys_s == "gleif_ra_entity":
                            parts = sid_s.split("|")
                            if len(parts) == 3:
                                ra_code, jur, raw_nid = (
                                    parts[0].upper(),
                                    parts[1].upper(),
                                    parts[2],
                                )
                                if ra_code in GLEIF_STATE_SOS_RA_CODES.get(jur, ()):
                                    norm_nid = normalize_charter_number_for_gleif_match(
                                        jur, raw_nid
                                    )
                                    if norm_nid and oid_s not in gleif_ra_index[(jur, norm_nid)]:
                                        gleif_ra_index[(jur, norm_nid)].append(oid_s)
                        elif sys_s == "state_charter":
                            parts = sid_s.split("|", 1)
                            if len(parts) == 2:
                                jur, raw_nid = parts[0].upper(), parts[1]
                                norm_nid = normalize_charter_number_for_gleif_match(
                                    jur, raw_nid
                                )
                                if norm_nid:
                                    charter_index[(jur, norm_nid)].append((oid_s, sid_s))

                    if rq_path is not None and Path(rq_path).is_file():
                        _register_parquet_duck(con, "b_rq", Path(rq_path))
                        for ls, li, rs, ri in con.execute(
                            """
                            SELECT DISTINCT
                                q.left_source_system,
                                q.left_source_identifier,
                                q.right_source_system,
                                q.right_source_identifier
                            FROM b_rq AS q
                            WHERE q.entity_kind = 'organization'
                              AND q.disposition = 'held'
                              AND (
                                  EXISTS (
                                      SELECT 1 FROM _cand_ids AS ci
                                      WHERE ci.source_system = q.left_source_system
                                        AND ci.source_identifier = q.left_source_identifier
                                  )
                                  OR EXISTS (
                                      SELECT 1 FROM _cand_ids AS ci
                                      WHERE ci.source_system = q.right_source_system
                                        AND ci.source_identifier = q.right_source_identifier
                                  )
                              )
                            """
                        ).fetchall():
                            if ls and li:
                                held_anchors.add((str(ls), str(li)))
                            if rs and ri:
                                held_anchors.add((str(rs), str(ri)))
            finally:
                con.close()

        prior_negatives: set[tuple[str, str, str, str, str]] = set()
        if org_meta and judg_path is not None and Path(judg_path).is_file():
            prior_negatives = set(
                load_prior_negatives_from_parquet(
                    Path(judg_path),
                    entity_kind="organization",
                    scratch_dir=ctx.scratch_dir,
                )
            )
        parent_subs: set[tuple[str, str]] = set()
        if org_meta and rels_path is not None and Path(rels_path).is_file():
            cand_anchors_all = [
                (s, v)
                for m in org_meta.values()
                for s, vals in m["systems"].items()
                for v in vals
            ]
            parent_subs = set(
                load_parent_subsidiary_pairs_from_parquet(
                    Path(rels_path),
                    entity_identifiers_path=Path(ids_path),
                    candidate_entity_ids=set(org_meta),
                    candidate_anchors=cand_anchors_all,
                    scratch_dir=ctx.scratch_dir,
                )
            )

        def _has_pair_conflict(oid_a: str, oid_b: str) -> bool:
            if oid_a == oid_b:
                return True
            ma, mb = org_meta[oid_a], org_meta[oid_b]
            pa_anc, pb_anc = ma["primary"], mb["primary"]
            if pa_anc is None or pb_anc is None:
                return True
            if (oid_a, oid_b) in parent_subs or (oid_b, oid_a) in parent_subs:
                return True
            # Check once_per_entity collisions across ALL systems held by either org.
            for sys_k in once_sys:
                va = ma["systems"].get(sys_k)
                vb = mb["systems"].get(sys_k)
                if va and vb and va != vb:
                    return True
            # Check held_anchors across ALL identifiers (not just primary) on both orgs!
            a_all = [
                (sa, va) for sa, vals in ma["systems"].items() for va in vals
            ]
            b_all = [
                (sb, vb) for sb, vals in mb["systems"].items() for vb in vals
            ]
            for anc in a_all:
                if anc in held_anchors:
                    return True
            for anc in b_all:
                if anc in held_anchors:
                    return True
            # Check prior negative judgements AND parent-subsidiary pairs across the full
            # Cartesian product of ma["systems"] x mb["systems"]!
            for sa, va in a_all:
                a_key = (sa, va)
                a_tok = f"{sa}:{va}"
                for sb, vb in b_all:
                    b_key = (sb, vb)
                    if prior_negatives:
                        (ls, li), (rs, ri) = sorted((a_key, b_key))
                        if ("organization", ls, li, rs, ri) in prior_negatives:
                            return True
                    if parent_subs:
                        b_tok = f"{sb}:{vb}"
                        if (a_tok, b_tok) in parent_subs or (b_tok, a_tok) in parent_subs:
                            return True
            return False

        proposed_pairs: list[dict[str, Any]] = []
        seen_org_pairs: set[tuple[str, str]] = set()

        # Pass A: Exact remaining GLEIF state-SOS RA <-> state_charter links across full catalog.
        for key in sorted(gleif_ra_index):
            ra_oids = gleif_ra_index[key]
            ch_entries = charter_index.get(key)
            if not ch_entries or len(ra_oids) != 1 or len(ch_entries) != 1:
                continue
            oid_a = ra_oids[0]
            oid_b, _cid_b = ch_entries[0]
            if _has_pair_conflict(oid_a, oid_b):
                continue
            ma, mb = org_meta[oid_a], org_meta[oid_b]
            if not (
                ma["norm_name"] == mb["norm_name"]
                or (ma["reg_key"] and ma["reg_key"] == mb["reg_key"])
            ):
                continue
            pair_ord = tuple(sorted((oid_a, oid_b)))
            if pair_ord in seen_org_pairs:
                continue
            seen_org_pairs.add(pair_ord)
            proposed_pairs.append(
                {
                    "rule": "gleif_ra_exact",
                    "left_oid": oid_a,
                    "right_oid": oid_b,
                    "grade": "E2",
                    "detail_key": f"{key[0]}|{key[1]}",
                }
            )

        # Pass B: Same-state exact registered_key legal-name reconciliation (SAM/ADV/CMS/SEC/LEI
        # <-> state_charter & cross-spine Tier-1/Tier-2 pairs) with strict whole-bucket 1:1
        # uniqueness + full all-pairs conflict guard!
        buckets: dict[tuple[str, str], list[str]] = defaultdict(list)
        for oid_s, meta in org_meta.items():
            if not meta["state"] or not meta["reg_key"] or meta["primary"] is None:
                continue
            if not is_distinctive_legal_org_name(meta["canonical_name"], stoplist=stop):
                continue
            buckets[(meta["state"], meta["reg_key"])].append(oid_s)

        for (st_2, reg_k), oids in sorted(buckets.items()):
            if len(oids) < 2:
                continue
            by_prim_sys: dict[str, list[str]] = defaultdict(list)
            for oid_s in oids:
                by_prim_sys[org_meta[oid_s]["primary"][0]].append(oid_s)
            # Whole-bucket 1:1 ambiguity guard: if ANY system has >1 distinct org in this
            # (state, reg_key) bucket, reject the ENTIRE bucket (never drop the ambiguous
            # system and link remaining orgs!).
            if any(len(sys_oids) > 1 for sys_oids in by_prim_sys.values()):
                continue
            unique_sys_oids = {
                sys_k: sys_oids[0]
                for sys_k, sys_oids in by_prim_sys.items()
                if sys_k in _SPINE_RECONCILE_SYSTEMS or sys_k == "state_charter"
            }
            if len(unique_sys_oids) < 2:
                continue
            # Require at least one federal/authoritative spine system (never bare charter <-> charter!).
            spine_present = sorted(
                s for s in unique_sys_oids if s in _SPINE_RECONCILE_SYSTEMS
            )
            if not spine_present:
                continue
            # Full pairwise conflict check across ALL org pairs in the bucket (not only star edges
            # from anchor_oid) so transitive 3-system contradictions are strictly refused!
            bucket_oids = [unique_sys_oids[s] for s in sorted(unique_sys_oids)]
            bucket_has_conflict = False
            for idx_i in range(len(bucket_oids)):
                for idx_j in range(idx_i + 1, len(bucket_oids)):
                    if _has_pair_conflict(bucket_oids[idx_i], bucket_oids[idx_j]):
                        bucket_has_conflict = True
                        break
                if bucket_has_conflict:
                    break
            if bucket_has_conflict:
                continue

            anchor_sys = spine_present[0]
            anchor_oid = unique_sys_oids[anchor_sys]
            for other_sys in sorted(unique_sys_oids):
                if other_sys == anchor_sys:
                    continue
                other_oid = unique_sys_oids[other_sys]
                pair_ord = tuple(sorted((anchor_oid, other_oid)))
                if pair_ord in seen_org_pairs:
                    continue
                seen_org_pairs.add(pair_ord)
                proposed_pairs.append(
                    {
                        "rule": "same_state_exact_legal_name",
                        "left_oid": anchor_oid,
                        "right_oid": other_oid,
                        "grade": "E3",
                        "detail_key": f"{st_2}|{reg_k}",
                    }
                )

        # Group by stratum to evaluate org_precision_gate() cleanly.
        by_stratum_counts: Counter[str] = Counter()
        for prop in proposed_pairs:
            ls = org_meta[prop["left_oid"]]["primary"][0]
            rs = org_meta[prop["right_oid"]]["primary"][0]
            skey = stratum_key_for_pair(
                "organization", ls, rs, CROSS_RECONCILE_METHOD_VERSION
            )
            prop["stratum"] = skey
            by_stratum_counts[skey] += 1

        verified_strata: set[str] = set()
        for skey, cnt in sorted(by_stratum_counts.items()):
            ver = org_precision_gate(
                self.org_audit_receipts,
                stratum=skey,
                emitted_positive_count=cnt,
            )
            if ver is not None:
                verified_strata.add(skey)

        jq_rows: list[dict[str, Any]] = []
        verified_merge_proposals: list[CrossEntityMergeProposal] = []
        judgements_emitted = 0
        queue_rows_emitted = 0
        gleif_ra_proposals = 0
        name_state_proposals = 0

        for prop in proposed_pairs:
            ma = org_meta[prop["left_oid"]]
            mb = org_meta[prop["right_oid"]]
            la_sys, la_id = ma["primary"]
            rb_sys, rb_id = mb["primary"]
            if prop["rule"] == "gleif_ra_exact":
                gleif_ra_proposals += 1
            else:
                name_state_proposals += 1
            loc = (
                f"seed:organizations#{ma['org_id']}|{mb['org_id']}"
                if fallback_sha
                else f"seed:organizations#{ma['org_id']}"
            )
            detail = (
                f"rule={prop['rule']};left_org={ma['org_id']};right_org={mb['org_id']};"
                f"left={la_sys}:{la_id};right={rb_sys}:{rb_id};key={prop['detail_key']}"
            )
            if prop["stratum"] in verified_strata:
                # Mirror ErCascadeConnector Stage 4C alignment: emit direct `judgement` ONLY for
                # mention-to-entity or same-entity pairs; route verified cross-entity spine merges
                # cleanly to CrossEntityMergeProposal + non-poisoning org_mention review_queue so
                # Stage 4C never quarantines them with identifier-conflict / e3-s13-held!
                stage4c_admissible = (
                    la_sys in MENTION_SYSTEMS
                    or rb_sys in MENTION_SYSTEMS
                    or ma["org_id"] == mb["org_id"]
                )
                if stage4c_admissible:
                    judgements_emitted += 1
                    jq_rows.append(
                        {
                            "record_kind": "judgement",
                            "entity_kind": "organization",
                            "left_source_system": la_sys,
                            "left_source_identifier": la_id,
                            "right_source_system": rb_sys,
                            "right_source_identifier": rb_id,
                            "verdict_or_proposed": "positive",
                            "evidence_grade": prop["grade"],
                            "method_version": CROSS_RECONCILE_METHOD_VERSION,
                            "actor": CROSS_RECONCILE_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": detail,
                            "audience": "publishable",
                            "category": None,
                            "reason": None,
                            "locator": loc,
                            "disposition": None,
                            "ruling": None,
                            "source_sha256": fallback_sha,
                        }
                    )
                else:
                    verified_merge_proposals.append(
                        CrossEntityMergeProposal(
                            pair_id=f"{prop['rule']}:{ma['org_id']}|{mb['org_id']}",
                            stage="cross_connector_reconcile",
                            entity_kind="organization",
                            left_source_system=la_sys,
                            left_source_identifier=la_id,
                            left_entity_id=ma["org_id"],
                            right_source_system=rb_sys,
                            right_source_identifier=rb_id,
                            right_entity_id=mb["org_id"],
                            evidence_grade=prop["grade"],
                            method_version=CROSS_RECONCILE_METHOD_VERSION,
                            structured_detail=detail,
                            locator=loc,
                            source_sha256=fallback_sha,
                        )
                    )
                    queue_rows_emitted += 1
                    handle = mention_identifier(
                        "cross-reconcile-verified", f"{ma['org_id']}|{mb['org_id']}"
                    )
                    jq_rows.append(
                        {
                            "record_kind": "review_queue",
                            "entity_kind": "organization",
                            "left_source_system": "org_mention",
                            "left_source_identifier": handle,
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "positive",
                            "evidence_grade": prop["grade"],
                            "method_version": CROSS_RECONCILE_METHOD_VERSION,
                            "actor": CROSS_RECONCILE_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": f"verified_audit=true;{detail}",
                            "audience": "internal_evidence_only",
                            "category": "cross-connector-name-state",
                            "reason": "verified_cross_entity_merge_proposal_for_ledger_closure",
                            "locator": loc,
                            "disposition": "held",
                            "ruling": RULING_CROSS_NAME_STATE_HELD,
                            "source_sha256": fallback_sha,
                        }
                    )
            else:
                queue_rows_emitted += 1
                handle = mention_identifier(
                    "cross-reconcile", f"{ma['org_id']}|{mb['org_id']}"
                )
                jq_rows.append(
                    {
                        "record_kind": "review_queue",
                        "entity_kind": "organization",
                        "left_source_system": "org_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "positive",
                        "evidence_grade": prop["grade"],
                        "method_version": CROSS_RECONCILE_METHOD_VERSION,
                        "actor": CROSS_RECONCILE_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": detail,
                        "audience": "internal_evidence_only",
                        "category": "cross-connector-name-state",
                        "reason": (
                            f"{prop['rule']} cross-connector candidate held pending org_precision_gate() blind audit"
                        ),
                        "locator": loc,
                        "disposition": "held",
                        "ruling": RULING_CROSS_NAME_STATE_HELD,
                        "source_sha256": fallback_sha,
                    }
                )

        self.last_verified_merge_proposals = tuple(verified_merge_proposals)
        self.last_stats = {
            "gleif_ra_proposals": gleif_ra_proposals,
            "name_state_proposals": name_state_proposals,
            "verified_merge_proposals": len(verified_merge_proposals),
            "judgements_emitted": judgements_emitted,
            "queue_rows_emitted": queue_rows_emitted,
        }
        jq_tbl = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )
        return ConnectorOutput(
            entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
            id_claim=ID_CLAIM_SCHEMA.empty_table(),
            rel_claim=REL_CLAIM_SCHEMA.empty_table(),
            label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
            judgement_or_queue=jq_tbl,
            source_pins=tuple(active_pins),
        )


# ---------------------------------------------------------------------------
# Fail-Closed Synthetic / Unit-Test Calibration Provenance Guard
# ---------------------------------------------------------------------------

SYNTHETIC_CALIBRATION_RE = re.compile(
    r"(?i)("
    r"(?:^|[^a-z0-9])tests(?:\.|/)"
    r"|(?:^|[^a-z0-9])test_[a-z0-9_]+"
    r"|pytest"
    r"|unittest"
    r"|synthetic"
    r"|_generate_calibrated_training_dataset"
    r"|seed-fixture@"
    r"|fixture[-_]?only"
    r"|unit[-_]?test"
    r"|mock[-_]?calibrat"
    r"|dummy[-_]?calibrat"
    r"|fake[-_]?calibrat"
    r")"
)

_SYSTEM_SYMLINK_ROOTS: frozenset[Path] = frozenset({Path("/var"), Path("/tmp"), Path("/etc")})


def _reject_symlinks_on_artifact_path(path: Path, *, label: str) -> None:
    """Refuse symlinks on ``path`` or any existing ancestor component (allowing macOS system roots)."""
    if path.is_symlink():
        raise ValueError(f"Refusing symlink for {label}: {path}")
    probe = path
    chain: list[Path] = []
    while True:
        chain.append(probe)
        parent = probe.parent
        if parent == probe:
            break
        probe = parent
    for candidate in reversed(chain):
        if candidate in _SYSTEM_SYMLINK_ROOTS:
            continue
        if candidate.is_symlink():
            raise ValueError(
                f"Refusing symlink ancestor component at {candidate} for {label}: {path}"
            )


def is_synthetic_calibration_source(value: str) -> bool:
    """Return True if ``value`` names a synthetic, fixture, or ``tests.*`` calibration source."""
    if not isinstance(value, str):
        return True
    stripped = value.strip()
    if not stripped:
        return True
    return bool(SYNTHETIC_CALIBRATION_RE.search(stripped))


def validate_calibration_provenance(
    *,
    calibration_artifact: CalibrationArtifact | None = None,
    calibration_source: str | None = None,
    calibration_artifact_pin: ConnectorInputPin | None = None,
    allow_synthetic_calibration: bool = False,
    require_calibration_provenance: bool = False,
) -> None:
    """Fail closed if ER cascade calibration provenance is synthetic, test-sourced, or missing in GA mode.

    Raises ``ValueError`` (or ``CascadeGateError``) whenever:
    - ``allow_synthetic_calibration`` or ``require_calibration_provenance`` is not a ``bool``;
    - ``calibration_source``, ``calibration_artifact_pin`` metadata/filename, or
      ``calibration_artifact.model.model_version`` references ``tests.*``, synthetic,
      fixture, or unit-test calibration datasets while ``allow_synthetic_calibration=False``;
    - ``require_calibration_provenance=True`` (GA/production mode) and:
      - an in-memory ``calibration_artifact`` is passed without an explicit non-synthetic
        ``calibration_source`` (even if ``calibration_artifact_pin`` is also set), OR
      - neither a non-blank ``calibration_source`` nor a digest-pinned
        ``calibration_artifact_pin`` is supplied.
    """
    if not isinstance(allow_synthetic_calibration, bool):
        raise ValueError(
            "allow_synthetic_calibration must be a bool, "
            f"got {type(allow_synthetic_calibration).__name__}"
        )
    if not isinstance(require_calibration_provenance, bool):
        raise ValueError(
            "require_calibration_provenance must be a bool, "
            f"got {type(require_calibration_provenance).__name__}"
        )

    if calibration_source is not None:
        if not isinstance(calibration_source, str) or not calibration_source.strip():
            raise ValueError("calibration_source must be a non-empty string when provided")
        if is_synthetic_calibration_source(calibration_source) and not allow_synthetic_calibration:
            raise ValueError(
                "Refusing synthetic or unit-test ErCascade calibration source "
                f"{calibration_source!r} in non-test/GA mode "
                "(pass allow_synthetic_calibration=True ONLY in isolated unit-test fixtures)."
            )

    if calibration_artifact_pin is not None:
        if not isinstance(calibration_artifact_pin, ConnectorInputPin):
            raise ValueError(
                "calibration_artifact_pin must be a ConnectorInputPin, "
                f"got {type(calibration_artifact_pin).__name__}"
            )
        pin_fields = (
            ("system", calibration_artifact_pin.system),
            ("scope", calibration_artifact_pin.scope),
            ("filename", Path(calibration_artifact_pin.path).name),
            ("source_url", calibration_artifact_pin.source_url or ""),
        )
        for field_name, field_val in pin_fields:
            if (
                field_val
                and is_synthetic_calibration_source(field_val)
                and not allow_synthetic_calibration
            ):
                raise ValueError(
                    "Refusing synthetic or unit-test ErCascade calibration_artifact_pin "
                    f"({field_name}={field_val!r}) in non-test/GA mode."
                )

    if calibration_artifact is not None:
        model_version = getattr(getattr(calibration_artifact, "model", None), "model_version", "")
        if (
            isinstance(model_version, str)
            and model_version
            and is_synthetic_calibration_source(model_version)
            and not allow_synthetic_calibration
        ):
            raise ValueError(
                "Refusing synthetic or unit-test ErCascade CalibrationArtifact "
                f"(model_version={model_version!r}) in non-test/GA mode."
            )

    if require_calibration_provenance and not allow_synthetic_calibration:
        if calibration_artifact is not None and calibration_source is None:
            raise ValueError(
                "Production/GA ErCascade build with an in-memory calibration_artifact requires "
                "explicit non-synthetic calibration_source provenance."
            )
        if calibration_source is None and calibration_artifact_pin is None:
            raise ValueError(
                "Production/GA ErCascade build requires explicit non-synthetic "
                "calibration_source or digest-pinned calibration_artifact_pin."
            )


def serialize_calibration_artifact(
    artifact: CalibrationArtifact,
    *,
    calibration_source: str,
    synthetic: bool = False,
) -> dict[str, Any]:
    """Serialize a verified ``CalibrationArtifact`` with explicit provenance metadata.

    Re-computes ``artifact_sha256`` from the round-tripped quantized ``InterpretableDecisionModel``
    so serialized JSON files match ``verify_calibration_artifact()`` after ``from_dict()`` reload.
    """
    if not isinstance(calibration_source, str) or not calibration_source.strip():
        raise ValueError("calibration_source must be a non-empty string")
    if not isinstance(synthetic, bool):
        raise ValueError(f"synthetic must be a bool, got {type(synthetic).__name__}")
    payload = artifact.canonical_payload()
    roundtripped_model = InterpretableDecisionModel.from_dict(payload["model"])
    canonical_for_disk = CalibrationArtifact(
        model=roundtripped_model,
        metrics=CalibrationMetrics(
            n_samples=int(payload["metrics"]["n_samples"]),
            n_bins=int(payload["metrics"]["n_bins"]),
            ece=float(payload["metrics"]["ece"]),
            nll_uncalibrated=float(payload["metrics"]["nll_uncalibrated"]),
            nll_calibrated=float(payload["metrics"]["nll_calibrated"]),
            brier_calibrated=float(payload["metrics"]["brier_calibrated"]),
            bins=(),
        ),
        quarantine_report=artifact.quarantine_report,
        fold_assignments=(),
        oof_logits=(),
        oof_calibrated_probs=(),
        oof_labels=(),
        max_ece_threshold=artifact.max_ece_threshold,
        gate_passed=artifact.gate_passed,
        artifact_sha256="",
    )
    out = canonical_for_disk.canonical_payload()
    out["artifact_sha256"] = canonical_for_disk.recompute_sha256()
    out["calibration_source"] = calibration_source.strip()
    out["synthetic"] = synthetic
    return out


def load_verified_calibration_artifact(
    path: Path,
    *,
    expected_file_sha256: str | None = None,
    calibration_source: str | None = None,
    allow_synthetic_calibration: bool = False,
    max_ece: float = DEFAULT_MAX_ECE,
) -> tuple[CalibrationArtifact, str]:
    """Load, verify digest & provenance, and validate ``ECE <= max_ece`` for a JSON calibration artifact.

    Refuses symlinks (including ancestor symlinks), SHA-256 mismatches, malformed schemas,
    synthetic/test provenance (unless ``allow_synthetic_calibration=True``), and failed
    calibration gates fail-closed. Reads bytes once to eliminate double-open TOCTOU.
    """
    artifact_path = Path(path)
    _reject_symlinks_on_artifact_path(
        artifact_path, label="ErCascade calibration artifact"
    )
    if not artifact_path.is_file():
        raise ValueError(f"ErCascade calibration artifact file missing: {artifact_path}")
    if not isinstance(allow_synthetic_calibration, bool):
        raise ValueError(
            "allow_synthetic_calibration must be a bool, "
            f"got {type(allow_synthetic_calibration).__name__}"
        )

    if is_synthetic_calibration_source(artifact_path.name) and not allow_synthetic_calibration:
        raise ValueError(
            f"Refusing synthetic or unit-test ErCascade calibration filename {artifact_path.name!r} "
            "in non-test/GA mode."
        )

    try:
        raw_bytes = artifact_path.read_bytes()
    except OSError as exc:
        raise ValueError(
            f"Failed to read ErCascade calibration artifact {artifact_path}: {exc}"
        ) from exc

    if expected_file_sha256 is not None:
        if not is_hex64(expected_file_sha256):
            raise ValueError(
                f"expected_file_sha256 must be 64 lowercase hex chars, got {expected_file_sha256!r}"
            )
        actual_sha = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha != expected_file_sha256:
            raise ValueError(
                f"ErCascade calibration artifact SHA-256 mismatch for {artifact_path}: "
                f"expected {expected_file_sha256}, got {actual_sha}"
            )

    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(
            f"Failed to parse ErCascade calibration artifact JSON {artifact_path}: {exc}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise ValueError(
            f"ErCascade calibration artifact root must be a JSON object: {artifact_path}"
        )
    if payload.get("schema") != "er_cascade_calibration.v1":
        raise ValueError(
            f"Unsupported ErCascade calibration artifact schema {payload.get('schema')!r}; "
            "expected 'er_cascade_calibration.v1'"
        )

    for synth_key in ("synthetic", "is_synthetic"):
        synth_val = payload.get(synth_key)
        if synth_val is not None and not isinstance(synth_val, bool):
            raise ValueError(
                f"ErCascade calibration artifact field {synth_key!r} must be a bool, "
                f"got {type(synth_val).__name__}"
            )
        if synth_val is True and not allow_synthetic_calibration:
            raise ValueError(
                f"Refusing ErCascade calibration artifact flagged {synth_key}=True "
                f"({artifact_path}) in non-test/GA mode."
            )

    # Check every embedded provenance descriptor inside the JSON file.
    embedded_source: str | None = None
    for prov_key in (
        "calibration_source",
        "training_source",
        "dataset_source",
        "provenance",
        "source_module",
    ):
        raw_val = payload.get(prov_key)
        if raw_val is None:
            continue
        if not isinstance(raw_val, str) or not raw_val.strip():
            raise ValueError(
                f"ErCascade calibration artifact field {prov_key!r} must be a non-empty string"
            )
        validate_calibration_provenance(
            calibration_source=raw_val,
            allow_synthetic_calibration=allow_synthetic_calibration,
        )
        if prov_key == "calibration_source":
            embedded_source = raw_val.strip()

    if calibration_source is not None:
        validate_calibration_provenance(
            calibration_source=calibration_source,
            allow_synthetic_calibration=allow_synthetic_calibration,
        )
        if embedded_source is not None and embedded_source != calibration_source.strip():
            raise ValueError(
                f"ErCascade calibration_source mismatch between caller ({calibration_source.strip()!r}) "
                f"and artifact JSON ({embedded_source!r})"
            )

    effective_source = (
        calibration_source.strip()
        if calibration_source is not None
        else embedded_source
    )
    if effective_source is None:
        raise ValueError(
            f"ErCascade calibration artifact {artifact_path} is missing explicit "
            "non-synthetic calibration_source provenance."
        )

    model_doc = payload.get("model")
    metrics_doc = payload.get("metrics")
    q_doc = payload.get("quarantine_report")
    art_sha = payload.get("artifact_sha256")
    if (
        not isinstance(model_doc, Mapping)
        or not isinstance(metrics_doc, Mapping)
        or not isinstance(q_doc, Mapping)
        or not is_hex64(art_sha)
    ):
        raise ValueError(
            f"ErCascade calibration artifact {artifact_path} is missing required "
            "model, metrics, quarantine_report, or 64-hex artifact_sha256."
        )

    try:
        model = InterpretableDecisionModel.from_dict(model_doc)
        metrics = CalibrationMetrics(
            n_samples=int(metrics_doc["n_samples"]),
            n_bins=int(metrics_doc["n_bins"]),
            ece=float(metrics_doc["ece"]),
            nll_uncalibrated=float(metrics_doc["nll_uncalibrated"]),
            nll_calibrated=float(metrics_doc["nll_calibrated"]),
            brier_calibrated=float(metrics_doc["brier_calibrated"]),
            bins=(),
        )
        quarantine = QuarantineReport(
            input_count=int(q_doc["input_count"]),
            admitted_count=int(q_doc["admitted_count"]),
            dropped_challenge_entity=int(q_doc["dropped_challenge_entity"]),
            dropped_corpfam=int(q_doc["dropped_corpfam"]),
            dropped_seed_fixture=int(q_doc["dropped_seed_fixture"]),
            dropped_circular_audit=int(q_doc["dropped_circular_audit"]),
            dropped_retracted=int(q_doc["dropped_retracted"]),
        )
        gate_passed = payload.get("gate_passed")
        if not isinstance(gate_passed, bool):
            raise ValueError("gate_passed must be a bool")
        max_ece_thr = float(payload["max_ece_threshold"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(
            f"Malformed ErCascade calibration artifact {artifact_path}: {exc}"
        ) from exc

    artifact = CalibrationArtifact(
        model=model,
        metrics=metrics,
        quarantine_report=quarantine,
        fold_assignments=(),
        oof_logits=(),
        oof_calibrated_probs=(),
        oof_labels=(),
        max_ece_threshold=max_ece_thr,
        gate_passed=gate_passed,
        artifact_sha256=str(art_sha),
    )
    validate_calibration_provenance(
        calibration_artifact=artifact,
        calibration_source=effective_source,
        allow_synthetic_calibration=allow_synthetic_calibration,
        require_calibration_provenance=True,
    )
    verify_calibration_artifact(artifact, max_ece=max_ece)
    return artifact, effective_source


# ---------------------------------------------------------------------------
# Declarative ConnectorSpec Implementation (Zero Direct Spine Mutations!)
# ---------------------------------------------------------------------------


@dataclass
class ErCascadeConnector:
    """Declarative ``ConnectorSpec`` wrapping the 5-stage AI ER Cascade.

    Emits STRICTLY ``judgement_or_queue`` (all other 4 Arrow tables are guaranteed empty).
    Binds Stream 4A's mined ``state_statutory_agent_stoplist.parquet`` automatically when
    provided via ``ctx.input_pins["statutory_agent_stoplist"]``, and auto-loads active
    publishable Tier-1/Tier-2 ``EntityCard``s from ``ctx.base_tables`` when ``cards`` is empty.
    """

    cards: Sequence[EntityCard] = ()
    calibration_artifact: CalibrationArtifact | None = None
    calibration_source: str | None = None
    calibration_artifact_pin: ConnectorInputPin | None = None
    allow_synthetic_calibration: bool = False
    require_calibration_provenance: bool = False
    config: CascadeConfig = field(default_factory=CascadeConfig)
    stoplist: StoplistProvider | None = None
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset()
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset()
    llm_client: LLMClient | None = None
    replay_cache: ReplayCache | None = None
    blind_audit_receipt: (
        BlindAuditReceipt
        | Mapping[str, BlindAuditReceipt]
        | Sequence[BlindAuditReceipt]
        | None
    ) = None
    source_pins: tuple[ConnectorInputPin, ...] = ()
    auto_load_cards: bool = True
    auto_load_include_tier2: bool = True
    auto_load_max_cards: int = 250_000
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

    def __post_init__(self) -> None:
        validate_calibration_provenance(
            calibration_artifact=self.calibration_artifact,
            calibration_source=self.calibration_source,
            calibration_artifact_pin=self.calibration_artifact_pin,
            allow_synthetic_calibration=self.allow_synthetic_calibration,
            require_calibration_provenance=self.require_calibration_provenance,
        )
        if self.calibration_artifact is not None and self.calibration_artifact_pin is not None:
            verify_input_pin(self.calibration_artifact_pin)
            pinned_art, _ = load_verified_calibration_artifact(
                self.calibration_artifact_pin.path,
                expected_file_sha256=self.calibration_artifact_pin.sha256,
                calibration_source=self.calibration_source,
                allow_synthetic_calibration=self.allow_synthetic_calibration,
                max_ece=self.config.max_ece,
            )
            if pinned_art.artifact_sha256 != self.calibration_artifact.artifact_sha256:
                raise ValueError(
                    "ErCascadeConnector calibration_artifact does not match verified "
                    f"calibration_artifact_pin (in-memory={self.calibration_artifact.artifact_sha256[:12]}, "
                    f"pinned={pinned_art.artifact_sha256[:12]})"
                )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Run Stages 1-5 and emit strictly ``ConnectorOutput(judgement_or_queue=...)``."""
        validate_calibration_provenance(
            calibration_artifact=self.calibration_artifact,
            calibration_source=self.calibration_source,
            calibration_artifact_pin=self.calibration_artifact_pin,
            allow_synthetic_calibration=self.allow_synthetic_calibration,
            require_calibration_provenance=self.require_calibration_provenance,
        )
        active_pins: list[ConnectorInputPin] = list(self.source_pins)
        active_artifact = self.calibration_artifact
        if self.calibration_artifact_pin is not None:
            verify_input_pin(self.calibration_artifact_pin)
            pinned_artifact, _ = load_verified_calibration_artifact(
                self.calibration_artifact_pin.path,
                expected_file_sha256=self.calibration_artifact_pin.sha256,
                calibration_source=self.calibration_source,
                allow_synthetic_calibration=self.allow_synthetic_calibration,
                max_ece=self.config.max_ece,
            )
            if active_artifact is None:
                active_artifact = pinned_artifact
            elif pinned_artifact.artifact_sha256 != active_artifact.artifact_sha256:
                raise ValueError(
                    "ErCascadeConnector calibration_artifact does not match verified "
                    f"calibration_artifact_pin (in-memory={active_artifact.artifact_sha256[:12]}, "
                    f"pinned={pinned_artifact.artifact_sha256[:12]})"
                )
            if self.calibration_artifact_pin not in active_pins:
                active_pins.append(self.calibration_artifact_pin)
        if active_artifact is None:
            raise ValueError(
                "ErCascadeConnector requires a verified CalibrationArtifact before extract()"
            )
        stop = self.stoplist

        # Bind 4A's mined statutory-agent stoplist cleanly via ConnectorContext.input_pins if present.
        if stop is None:
            stoplist_pin = ctx.input_pins.get(
                "statutory_agent_stoplist"
            ) or ctx.input_pins.get("state_statutory_agent_stoplist")
            if stoplist_pin is not None:
                verify_input_pin(stoplist_pin)
                stop = SeedStoplistProvider.from_parquet(stoplist_pin.path)
                if stoplist_pin not in active_pins:
                    active_pins.append(stoplist_pin)

        # Resolve active_cards FIRST so base entity-identifier & CorpFam queries filter strictly
        # to the candidate card set inside spillable DuckDB (zero 22M-row Python dicts!).
        active_cards: Sequence[EntityCard] = self.cards
        if not active_cards and self.auto_load_cards:
            active_cards = load_entity_cards_from_tables(
                ctx.base_tables,
                as_of=ctx.as_of,
                include_tier2=self.auto_load_include_tier2,
                max_cards=self.auto_load_max_cards,
                scratch_dir=ctx.scratch_dir,
            )

        cand_keys: set[tuple[str, str, str]] = set()
        cand_eids: set[str] = set()
        cand_anchors: set[tuple[str, str]] = set()
        for card in active_cards:
            if card.entity_id:
                cand_eids.add(card.entity_id)
            cand_keys.add((card.entity_kind, card.source_system, card.source_identifier))
            cand_anchors.add((card.source_system, card.source_identifier))
            for sys_k, vals in card.all_anchor_map().items():
                for val_k in vals:
                    cand_keys.add((card.entity_kind, sys_k, val_k))
                    cand_anchors.add((sys_k, val_k))

        # Load prior negative judgements from base snapshot if present.
        negatives = set(self.prior_negatives)
        prior_j_path = ctx.base_tables.get("linked/entity-judgements")
        if prior_j_path is not None and Path(prior_j_path).is_file():
            negatives |= load_prior_negatives_from_parquet(
                Path(prior_j_path), scratch_dir=ctx.scratch_dir
            )

        # Load base entity identifier index strictly for active_cards (P0-1 Stage 4C alignment).
        ent_id_path = ctx.base_tables.get("linked/entity-identifiers")
        indexed_eids: dict[tuple[str, str, str], str] | None = None
        if ent_id_path is not None and Path(ent_id_path).is_file():
            indexed_eids = load_entity_identifier_index(
                Path(ent_id_path),
                candidate_keys=cand_keys,
                scratch_dir=ctx.scratch_dir,
            )
            cand_eids.update(indexed_eids.values())

        # P0-4: Load CorpFam parent-subsidiary pairs from BOTH linked/entity-relationships
        # (guaranteed in VerifiedBaseSnapshot) AND answers/projected-relationships if present,
        # filtered strictly to active_cards inside spillable DuckDB!
        parent_subs = set(self.parent_subsidiary_pairs)
        for rel_alias in (
            "answers/projected-relationships",
            "linked/entity-relationships",
        ):
            rel_path = ctx.base_tables.get(rel_alias)
            if rel_path is not None and Path(rel_path).is_file():
                parent_subs |= load_parent_subsidiary_pairs_from_parquet(
                    Path(rel_path),
                    entity_identifiers_path=Path(ent_id_path) if ent_id_path else None,
                    candidate_entity_ids=cand_eids,
                    candidate_anchors=cand_anchors,
                    scratch_dir=ctx.scratch_dir,
                )

        fallback_sha = active_pins[0].sha256 if active_pins else ""
        if not fallback_sha:
            orig_path = ctx.base_tables.get("original/originals")
            if orig_path is not None and Path(orig_path).is_file():
                con_sha = duckdb.connect(":memory:")
                try:
                    _register_parquet_duck(con_sha, "orig", Path(orig_path))
                    row_sha = con_sha.execute(
                        "SELECT sha256 FROM orig WHERE sha256 IS NOT NULL ORDER BY sha256 ASC LIMIT 1"
                    ).fetchone()
                    if row_sha and row_sha[0]:
                        fallback_sha = str(row_sha[0])
                finally:
                    con_sha.close()
        created_dt = datetime(
            ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, 0, 0, tzinfo=UTC
        )

        result = run_er_cascade(
            active_cards,
            calibration_artifact=active_artifact,
            config=self.config,
            stoplist=stop,
            prior_negatives=frozenset(negatives),
            parent_subsidiary_pairs=frozenset(parent_subs),
            indexed_entity_ids=indexed_eids,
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
    "CHALLENGE_JSONL_SHA256",
    "CROSS_RECONCILE_ACTOR",
    "CROSS_RECONCILE_METHOD_VERSION",
    "MIN_AUDIT_SAMPLE_FLOOR",
    "RULING_BUDGET_DEFERRED_HELD",
    "RULING_CROSS_NAME_STATE_HELD",
    "RULING_RESIDUAL_HELD",
    "STRUCTURED_POSITIVE_RATIONALE_PATTERN",
    "STRUCTURED_POSITIVE_RATIONALE_RE",
    "STRUCTURED_RATIONALE_PATTERN",
    "STRUCTURED_RATIONALE_RE",
    "SYNTHETIC_CALIBRATION_RE",
    "BlindAuditReceipt",
    "BlindAuditVerification",
    "BoundMethod",
    "CascadeConfig",
    "CascadeGateError",
    "CascadeResult",
    "ChallengeRegressionReport",
    "CrossConnectorReconciler",
    "CrossEntityMergeProposal",
    "EmitMode",
    "ErCascadeConnector",
    "clopper_pearson_one_sided_95_lb",
    "is_distinctive_legal_org_name",
    "is_synthetic_calibration_source",
    "load_entity_cards_from_tables",
    "load_entity_identifier_index",
    "load_verified_calibration_artifact",
    "org_precision_gate",
    "run_er_cascade",
    "serialize_calibration_artifact",
    "stratum_key_for_pair",
    "validate_calibration_provenance",
    "verify_blind_audit_receipt",
    "verify_challenge_zero_regressions",
    "wilson_lower_bound",
    "wilson_one_sided_95_lb",
    "wilson_two_sided_95_lb",
]
