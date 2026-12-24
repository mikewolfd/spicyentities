"""Stage 5: Bounded, Batched, Replay-Cached LLM Residual ER with VLDB 2026 Anti-Hallucination Contract.

References:
- LLM Self-Explanations / Anti-Hallucination Locator Verification: Teofili et al. 2026
  (VLDB 2026, arXiv:2606.01210v1 / OpenAlex:W7163596985)
- Blocking-Grouped Batching: CE-RAG4EM (arXiv:2602.05708v2) & BATCHER (OpenAlex:W4400909484)
- Lineage Independence (D7): evaluation/lineage.md

Hard Safety Contracts:
1. Dependency-injected ``LLMClient`` protocol + deterministic SHA-256 content-hash replay
   cache — ZERO network calls in CI tests!
2. Hard fail-closed caps: ``max_pairs_per_run <= 2000`` (canary ``500``), ``batch_size = 10``,
   ``max_input_tokens``, ``max_output_tokens``, ``max_usd_cost <= $25.00``. Budget overflow
   stops LLM calls cleanly and routes remaining pairs to ``review_queue`` under
   ``ruling = 'er-cascade-budget-deferred-held'``.
3. VLDB 2026 Anti-Hallucination Contract: STRICT JSON schema (``pair_id``, ``verdict``,
   ``confidence``, ``evidence_locator_ids``, ``conflict_flags``; ``additionalProperties: false``).
   NEVER persist LLM free-text explanations as audit provenance!
4. Programmatic Cross-Validation (auto-abstain on ANY violation):
   - Malformed JSON / extra keys / missing keys / non-finite confidence -> ``abstain`` (``schema_violation``).
   - ANY cited locator ID outside ``packet.allowed_locator_ids`` -> IMMEDIATE ``abstain`` (``hallucinated_locator``)!
   - ``match`` requires >= 1 ``L*`` AND >= 1 ``R*`` locator, ``conflict_flags == []``, non-stoplisted
     evidence, AND >= 2 lineage-independent clusters per ``evaluation/lineage.md`` D7!
   - Verified IDs expand back to verbatim ``(source_sha256, evidence_locator)`` strings (``locators=[...]``).
"""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable

from spicyentities.er_cascade.evilink_abstain import RoutedPair
from spicyentities.er_cascade.features import (
    EntityCard,
    FieldEvidence,
    SeedStoplistProvider,
    StoplistProvider,
    deduplicate_lineage_channels,
    is_address_or_agent_field,
)

HARD_MAX_PAIRS_PER_RUN: int = 2000
CANARY_MAX_PAIRS_PER_RUN: int = 500
HARD_MAX_USD_COST: float = 25.0
DEFAULT_BATCH_SIZE: int = 10

LLMVerdict = Literal["match", "non_match", "abstain"]

ALLOWED_LLM_RESPONSE_KEYS: frozenset[str] = frozenset(
    {
        "pair_id",
        "verdict",
        "confidence",
        "evidence_locator_ids",
        "conflict_flags",
    }
)

ALLOWED_LLM_VERDICTS: frozenset[str] = frozenset({"match", "non_match", "abstain"})

# Strict JSON Schema exported for prompt instructions and client structured-output enforcement.
LLM_RESPONSE_JSON_SCHEMA: Mapping[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "pair_id",
        "verdict",
        "confidence",
        "evidence_locator_ids",
        "conflict_flags",
    ],
    "properties": {
        "pair_id": {"type": "string", "minLength": 1},
        "verdict": {"type": "string", "enum": ["match", "non_match", "abstain"]},
        "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
        "evidence_locator_ids": {
            "type": "array",
            "items": {"type": "string", "pattern": "^[LR][1-9][0-9]*$"},
        },
        "conflict_flags": {
            "type": "array",
            "items": {"type": "string", "minLength": 1},
        },
    },
}


@dataclass(frozen=True, slots=True)
class LLMResidualConfig:
    """Hard fail-closed caps and configuration for Stage 5 batched LLM residual ER."""

    model_id: str = "er-residual-llm-v1"
    prompt_version: str = "er-residual-prompt@v1"
    max_pairs_per_run: int = HARD_MAX_PAIRS_PER_RUN
    canary_mode: bool = False
    batch_size: int = DEFAULT_BATCH_SIZE
    max_input_tokens: int = 2_000_000
    max_output_tokens: int = 400_000
    max_usd_cost: float = HARD_MAX_USD_COST
    input_cost_per_1m_tokens: float = 1.25
    output_cost_per_1m_tokens: float = 5.0
    min_hub_link_degree: int = 3
    min_match_confidence: float = 0.85
    cache_path: Path | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.canary_mode, bool):
            raise ValueError(
                f"LLMResidualConfig.canary_mode must be bool, got {type(self.canary_mode).__name__}"
            )
        for field_name, val in (
            ("max_pairs_per_run", self.max_pairs_per_run),
            ("batch_size", self.batch_size),
            ("max_input_tokens", self.max_input_tokens),
            ("max_output_tokens", self.max_output_tokens),
            ("min_hub_link_degree", self.min_hub_link_degree),
        ):
            if isinstance(val, bool) or not isinstance(val, int):
                raise ValueError(
                    f"LLMResidualConfig.{field_name} must be int (not {type(val).__name__}), got {val!r}"
                )
        for field_name, val in (
            ("max_usd_cost", self.max_usd_cost),
            ("input_cost_per_1m_tokens", self.input_cost_per_1m_tokens),
            ("output_cost_per_1m_tokens", self.output_cost_per_1m_tokens),
            ("min_match_confidence", self.min_match_confidence),
        ):
            if (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or not math.isfinite(float(val))
            ):
                raise ValueError(
                    f"LLMResidualConfig.{field_name} must be a finite number, got {val!r}"
                )
        if (
            self.max_pairs_per_run < 0
            or self.max_pairs_per_run > HARD_MAX_PAIRS_PER_RUN
        ):
            raise ValueError(
                f"LLMResidualConfig.max_pairs_per_run must be in [0, {HARD_MAX_PAIRS_PER_RUN}], "
                f"got {self.max_pairs_per_run}"
            )
        if self.batch_size < 1 or self.batch_size > 50:
            raise ValueError(
                f"LLMResidualConfig.batch_size must be in [1, 50], got {self.batch_size}"
            )
        if self.max_input_tokens < 0 or self.max_output_tokens < 0:
            raise ValueError("Token caps must be non-negative")
        if self.min_hub_link_degree < 0:
            raise ValueError("min_hub_link_degree must be non-negative")
        if self.max_usd_cost < 0.0 or self.max_usd_cost > HARD_MAX_USD_COST:
            raise ValueError(
                f"LLMResidualConfig.max_usd_cost must be in [0.0, {HARD_MAX_USD_COST}], "
                f"got {self.max_usd_cost}"
            )
        if self.input_cost_per_1m_tokens < 0.0 or self.output_cost_per_1m_tokens < 0.0:
            raise ValueError("Token cost rates must be non-negative")
        if not (0.0 <= self.min_match_confidence <= 1.0):
            raise ValueError("min_match_confidence must be in [0.0, 1.0]")

    @property
    def effective_max_pairs(self) -> int:
        if self.canary_mode:
            return min(self.max_pairs_per_run, CANARY_MAX_PAIRS_PER_RUN)
        return self.max_pairs_per_run


@dataclass(frozen=True, slots=True)
class PairPacket:
    """Grounded entity-pair packet enumerating opaque primary-source locator IDs (``L1..Lm``, ``R1..Rn``)."""

    pair_id: str
    entity_kind: str
    left_id: str
    right_id: str
    blocking_group: str
    left_card: Mapping[str, Any]
    right_card: Mapping[str, Any]
    locator_map: Mapping[str, FieldEvidence]
    allowed_locator_ids: frozenset[str]
    cache_key: str
    estimated_input_tokens: int
    estimated_output_tokens: int = 120


@dataclass(frozen=True, slots=True)
class LLMValidatedDecision:
    """Programmatically verified Stage 5 decision (zero LLM prose persisted!)."""

    pair_id: str
    left_id: str
    right_id: str
    entity_kind: str
    raw_verdict: str
    final_verdict: LLMVerdict
    confidence: float
    abstain_reason: str | None
    verified_locator_ids: tuple[str, ...]
    expanded_locators: tuple[tuple[str, str], ...]
    independent_channels: tuple[str, ...]
    conflict_flags: tuple[str, ...]
    hallucinated_locator_ids: tuple[str, ...]
    from_cache: bool
    cache_key: str
    deferred_budget: bool = False
    ineligible_not_hub: bool = False

    def structured_provenance(self) -> str:
        """Return verbatim primary-source locator provenance string (ZERO LLM free-text prose!)."""
        loc_items = ",".join(f"{sha[:12]}:{loc}" for sha, loc in self.expanded_locators)
        reason_part = (
            f";abstain_reason={self.abstain_reason}" if self.abstain_reason else ""
        )
        return (
            f"stage=stage5;verdict={self.final_verdict};conf={self.confidence:.4f};"
            f"ind_channels={len(self.independent_channels)}{reason_part};locators=[{loc_items}]"
        )


@dataclass(frozen=True, slots=True)
class Stage5Stats:
    """Audit and cost telemetry for a Stage 5 batched LLM residual run."""

    eligible_pairs: int
    ineligible_pairs: int
    cache_hits: int
    llm_pairs_called: int
    llm_batches_called: int
    budget_deferred_pairs: int
    verified_matches: int
    verified_non_matches: int
    abstained_pairs: int
    schema_violation_rejections: int
    hallucinated_locator_rejections: int
    missing_two_sided_rejections: int
    conflict_flag_rejections: int
    stoplist_evidence_rejections: int
    single_lineage_rejections: int
    low_confidence_rejections: int
    input_tokens_used: int
    output_tokens_used: int
    usd_cost_spent: float
    stop_reason: str | None


@dataclass(frozen=True, slots=True)
class Stage5Result:
    """Full output of Stage 5 bounded batched LLM residual ER."""

    decisions: tuple[LLMValidatedDecision, ...]
    stats: Stage5Stats


@runtime_checkable
class LLMClient(Protocol):
    """Dependency-injected LLM adjudication protocol (offline mocks in CI, zero network calls)."""

    def adjudicate_batch(
        self, packets: Sequence[PairPacket]
    ) -> Sequence[Mapping[str, Any] | str]: ...


# ---------------------------------------------------------------------------
# Deterministic Content-Hash Replay Cache
# ---------------------------------------------------------------------------


@dataclass
class ReplayCache:
    """Content-hash deterministic replay cache for Stage 5 LLM batch responses."""

    entries: dict[str, Any] = field(default_factory=dict)

    def get(self, cache_key: str) -> tuple[bool, Any]:
        if cache_key in self.entries:
            return True, self.entries[cache_key]
        return False, None

    def put(self, cache_key: str, raw_response: Any) -> None:
        self.entries[cache_key] = raw_response

    def save_jsonl(self, path: Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            for key in sorted(self.entries):
                line = json.dumps(
                    {"cache_key": key, "response": self.entries[key]}, sort_keys=True
                )
                handle.write(line + "\n")

    @classmethod
    def load_jsonl(cls, path: Path) -> ReplayCache:
        cache = cls()
        p = Path(path)
        if not p.is_file():
            return cache
        with p.open("r", encoding="utf-8") as handle:
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                obj = json.loads(text)
                cache.entries[str(obj["cache_key"])] = obj["response"]
        return cache


# ---------------------------------------------------------------------------
# PairPacket Construction & Deterministic Cache Keying
# ---------------------------------------------------------------------------


def _card_summary_payload(
    card: EntityCard, stoplist: StoplistProvider
) -> dict[str, Any]:
    addr_key = card.resolved_building_address_key()
    safe_addr = "" if stoplist.is_statutory_agent_address(addr_key) else addr_key
    return {
        "card_id": card.card_id,
        "entity_kind": card.entity_kind,
        "source_system": card.source_system,
        "source_identifier": card.source_identifier,
        "canonical_name": card.canonical_name,
        "normalized_name": card.resolved_normalized_name(),
        "legal_form": card.resolved_legal_form(),
        "state": card.resolved_state(),
        "web_domain": card.resolved_web_domain(),
        "non_stoplist_address": safe_addr,
        "active_years": [card.active_start_year, card.active_end_year],
        "aliases": sorted(set(card.alias_names)),
    }


def _estimate_tokens(payload: Any) -> int:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return max(32, (len(raw) + 3) // 4)


def build_pair_packet(
    pair_id: str,
    left: EntityCard,
    right: EntityCard,
    *,
    blocking_group: str,
    config: LLMResidualConfig,
    stoplist: StoplistProvider | None = None,
) -> PairPacket:
    """Build a canonical grounded ``PairPacket`` with opaque ``L1..Lm`` and ``R1..Rn`` locator IDs."""
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist
    locator_map: dict[str, FieldEvidence] = {}

    left_evs = sorted(
        left.all_evidence(),
        key=lambda e: (
            e.field_name,
            e.source_system,
            e.evidence_locator,
            e.source_sha256,
        ),
    )
    right_evs = sorted(
        right.all_evidence(),
        key=lambda e: (
            e.field_name,
            e.source_system,
            e.evidence_locator,
            e.source_sha256,
        ),
    )
    for idx, ev in enumerate(left_evs, start=1):
        locator_map[f"L{idx}"] = ev
    for idx, ev in enumerate(right_evs, start=1):
        locator_map[f"R{idx}"] = ev

    left_summary = _card_summary_payload(left, stop)
    right_summary = _card_summary_payload(right, stop)
    allowed_ids = frozenset(locator_map.keys())
    canonical_locators = {
        lid: {
            "field_name": ev.field_name,
            "source_system": ev.source_system,
            "source_sha256": ev.source_sha256,
            "evidence_locator": ev.evidence_locator,
            "value": ev.value,
            "registrant_scope": ev.registrant_scope,
        }
        for lid, ev in sorted(locator_map.items())
    }
    cache_payload = {
        "schema": "er_llm_v1",
        "pair_id": pair_id,
        "model_id": config.model_id,
        "prompt_version": config.prompt_version,
        "left": left_summary,
        "right": right_summary,
        "allowed_locator_ids": sorted(allowed_ids),
        "locator_map": canonical_locators,
    }
    canonical_bytes = json.dumps(
        cache_payload, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    cache_key = sha256(canonical_bytes).hexdigest()

    prompt_payload = {
        **cache_payload,
        "locators": {
            lid: {
                "field": ev.field_name,
                "source_system": ev.source_system,
                "value": ev.value,
            }
            for lid, ev in sorted(locator_map.items())
        },
    }
    est_in = _estimate_tokens(prompt_payload) + 64
    return PairPacket(
        pair_id=pair_id,
        entity_kind=left.entity_kind,
        left_id=left.card_id,
        right_id=right.card_id,
        blocking_group=blocking_group,
        left_card=left_summary,
        right_card=right_summary,
        locator_map=locator_map,
        allowed_locator_ids=allowed_ids,
        cache_key=cache_key,
        estimated_input_tokens=est_in,
    )


# ---------------------------------------------------------------------------
# VLDB 2026 Programmatic Cross-Validator (Fail-Closed Auto-Abstain!)
# ---------------------------------------------------------------------------


def validate_llm_response(
    packet: PairPacket,
    raw_response: Mapping[str, Any] | str | Any,
    *,
    config: LLMResidualConfig,
    stoplist: StoplistProvider | None = None,
    from_cache: bool = False,
) -> LLMValidatedDecision:
    """Programmatically cross-validate one LLM output against the VLDB 2026 anti-hallucination contract.

    ANY schema violation, unknown key (including prose fields!), hallucinated locator ID,
    missing two-sided evidence, conflict flag, stoplisted agent/address reliance, or
    single-lineage collapse forces IMMEDIATE ``final_verdict = "abstain"``.
    """
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist

    def _abstain(
        reason: str,
        *,
        raw_verdict: str = "invalid",
        confidence: float = 0.0,
        conflict_flags: tuple[str, ...] = (),
        hallucinated: tuple[str, ...] = (),
    ) -> LLMValidatedDecision:
        return LLMValidatedDecision(
            pair_id=packet.pair_id,
            left_id=packet.left_id,
            right_id=packet.right_id,
            entity_kind=packet.entity_kind,
            raw_verdict=raw_verdict,
            final_verdict="abstain",
            confidence=confidence,
            abstain_reason=reason,
            verified_locator_ids=(),
            expanded_locators=(),
            independent_channels=(),
            conflict_flags=conflict_flags,
            hallucinated_locator_ids=hallucinated,
            from_cache=from_cache,
            cache_key=packet.cache_key,
        )

    # 1. Strict JSON parsing & exact schema check (additionalProperties: false — zero prose allowed!).
    parsed: Any = raw_response
    if isinstance(raw_response, str):
        try:
            parsed = json.loads(raw_response)
        except json.JSONDecodeError:
            return _abstain("schema_violation")
    if not isinstance(parsed, Mapping):
        return _abstain("schema_violation")
    keys = set(parsed.keys())
    if keys != ALLOWED_LLM_RESPONSE_KEYS:
        return _abstain("schema_violation")

    resp_pair_id = parsed["pair_id"]
    if not isinstance(resp_pair_id, str) or resp_pair_id != packet.pair_id:
        return _abstain("schema_violation")

    raw_verdict = parsed["verdict"]
    if not isinstance(raw_verdict, str) or raw_verdict not in ALLOWED_LLM_VERDICTS:
        return _abstain("schema_violation")

    raw_conf = parsed["confidence"]
    if (
        isinstance(raw_conf, bool)
        or not isinstance(raw_conf, (int, float))
        or not math.isfinite(float(raw_conf))
        or not (0.0 <= float(raw_conf) <= 1.0)
    ):
        return _abstain("schema_violation", raw_verdict=raw_verdict)
    confidence = float(raw_conf)

    raw_loc_ids = parsed["evidence_locator_ids"]
    if not isinstance(raw_loc_ids, list) or not all(
        isinstance(x, str) and x.strip() for x in raw_loc_ids
    ):
        return _abstain(
            "schema_violation", raw_verdict=raw_verdict, confidence=confidence
        )
    cited_ids = tuple(dict.fromkeys(x.strip() for x in raw_loc_ids))

    raw_flags = parsed["conflict_flags"]
    if not isinstance(raw_flags, list) or not all(
        isinstance(x, str) and x.strip() for x in raw_flags
    ):
        return _abstain(
            "schema_violation", raw_verdict=raw_verdict, confidence=confidence
        )
    conflict_flags = tuple(dict.fromkeys(x.strip() for x in raw_flags))

    # 2. Hallucinated Locator Check: set(evidence_locator_ids) <= set(packet.allowed_locator_ids).
    hallucinated = tuple(sorted(set(cited_ids) - packet.allowed_locator_ids))
    if hallucinated:
        return _abstain(
            "hallucinated_locator",
            raw_verdict=raw_verdict,
            confidence=confidence,
            conflict_flags=conflict_flags,
            hallucinated=hallucinated,
        )

    # Expand verified locator IDs back to verbatim primary-source (source_sha256, evidence_locator).
    verified_evs = [packet.locator_map[lid] for lid in cited_ids]
    expanded_locs = tuple(
        sorted(
            {
                (ev.source_sha256, ev.evidence_locator)
                for ev in verified_evs
                if ev.source_sha256 and ev.evidence_locator
            }
        )
    )

    if raw_verdict == "abstain":
        return LLMValidatedDecision(
            pair_id=packet.pair_id,
            left_id=packet.left_id,
            right_id=packet.right_id,
            entity_kind=packet.entity_kind,
            raw_verdict=raw_verdict,
            final_verdict="abstain",
            confidence=confidence,
            abstain_reason="llm_abstained",
            verified_locator_ids=cited_ids,
            expanded_locators=expanded_locs,
            independent_channels=deduplicate_lineage_channels(
                ev.lineage_source_key for ev in verified_evs
            ),
            conflict_flags=conflict_flags,
            hallucinated_locator_ids=(),
            from_cache=from_cache,
            cache_key=packet.cache_key,
        )

    if raw_verdict == "non_match":
        # P2-4: Require high confidence and grounded >= 2 primary-source locators for non_match;
        # low-confidence or ungrounded non_match downgrades to abstain -> review_queue instead of silent drop.
        if (
            confidence < config.min_match_confidence
            or len(cited_ids) < 2
            or not expanded_locs
        ):
            return _abstain(
                "ungrounded_or_low_confidence_non_match",
                raw_verdict=raw_verdict,
                confidence=confidence,
                conflict_flags=conflict_flags,
            )
        return LLMValidatedDecision(
            pair_id=packet.pair_id,
            left_id=packet.left_id,
            right_id=packet.right_id,
            entity_kind=packet.entity_kind,
            raw_verdict=raw_verdict,
            final_verdict="non_match",
            confidence=confidence,
            abstain_reason=None,
            verified_locator_ids=cited_ids,
            expanded_locators=expanded_locs,
            independent_channels=deduplicate_lineage_channels(
                ev.lineage_source_key for ev in verified_evs
            ),
            conflict_flags=conflict_flags,
            hallucinated_locator_ids=(),
            from_cache=from_cache,
            cache_key=packet.cache_key,
        )

    # 3. Strict Match Cross-Validation (verdict == "match").
    if confidence < config.min_match_confidence:
        return _abstain(
            "low_confidence",
            raw_verdict=raw_verdict,
            confidence=confidence,
            conflict_flags=conflict_flags,
        )

    if conflict_flags:
        return _abstain(
            "conflict_flags_present",
            raw_verdict=raw_verdict,
            confidence=confidence,
            conflict_flags=conflict_flags,
        )

    # Filter out any cited evidence relying on stoplisted statutory agent or mail-drop address
    # (matching Stream 4A address/agent field names like principal_address_norm, registered_agent_name_raw).
    clean_ids: list[str] = []
    clean_evs: list[FieldEvidence] = []
    saw_stoplisted = False
    for lid in cited_ids:
        ev = packet.locator_map[lid]
        is_stop = is_address_or_agent_field(ev.field_name) and (
            stop.is_statutory_agent_address(ev.value)
            or stop.is_statutory_agent_name(ev.value)
        )
        if is_stop:
            saw_stoplisted = True
            continue
        clean_ids.append(lid)
        clean_evs.append(ev)

    has_left = any(lid.startswith("L") for lid in clean_ids)
    has_right = any(lid.startswith("R") for lid in clean_ids)
    if saw_stoplisted and not (has_left and has_right):
        return _abstain(
            "stoplisted_evidence_only",
            raw_verdict=raw_verdict,
            confidence=confidence,
            conflict_flags=conflict_flags,
        )
    if not (has_left and has_right):
        return _abstain(
            "missing_two_sided_locators",
            raw_verdict=raw_verdict,
            confidence=confidence,
            conflict_flags=conflict_flags,
        )

    # Lineage independence check per evaluation/lineage.md D7:
    # cited locators MUST NOT collapse to a single lineage-copied source!
    ind_channels = deduplicate_lineage_channels(
        ev.lineage_source_key for ev in clean_evs
    )
    if len(ind_channels) < 2:
        return _abstain(
            "single_lineage_collapsed",
            raw_verdict=raw_verdict,
            confidence=confidence,
            conflict_flags=conflict_flags,
        )

    clean_expanded = tuple(
        sorted(
            {
                (ev.source_sha256, ev.evidence_locator)
                for ev in clean_evs
                if ev.source_sha256 and ev.evidence_locator
            }
        )
    )
    if not clean_expanded:
        return _abstain(
            "missing_primary_source_locator",
            raw_verdict=raw_verdict,
            confidence=confidence,
            conflict_flags=conflict_flags,
        )

    return LLMValidatedDecision(
        pair_id=packet.pair_id,
        left_id=packet.left_id,
        right_id=packet.right_id,
        entity_kind=packet.entity_kind,
        raw_verdict=raw_verdict,
        final_verdict="match",
        confidence=confidence,
        abstain_reason=None,
        verified_locator_ids=tuple(clean_ids),
        expanded_locators=clean_expanded,
        independent_channels=ind_channels,
        conflict_flags=(),
        hallucinated_locator_ids=(),
        from_cache=from_cache,
        cache_key=packet.cache_key,
    )


# ---------------------------------------------------------------------------
# Stage 5 Bounded Batched Residual Runner
# ---------------------------------------------------------------------------


def is_stage5_eligible(
    left: EntityCard, right: EntityCard, *, config: LLMResidualConfig
) -> bool:
    """Return True iff at least one endpoint is a high-value hub or priority domain entity."""
    return (
        left.link_degree >= config.min_hub_link_degree
        or right.link_degree >= config.min_hub_link_degree
        or left.priority_domain
        or right.priority_domain
    )


def run_stage5_llm_residual(
    residual_pairs: Sequence[RoutedPair],
    cards: Mapping[str, EntityCard],
    *,
    llm_client: LLMClient | None,
    config: LLMResidualConfig | None = None,
    replay_cache: ReplayCache | None = None,
    stoplist: StoplistProvider | None = None,
) -> Stage5Result:
    """Execute Stage 5 bounded batched LLM residual adjudication with strict caps and replay cache."""
    cfg = LLMResidualConfig() if config is None else config
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist
    cache = (
        replay_cache
        if replay_cache is not None
        else (
            ReplayCache.load_jsonl(cfg.cache_path) if cfg.cache_path else ReplayCache()
        )
    )

    decisions: list[LLMValidatedDecision] = []
    eligible_packets: list[PairPacket] = []
    ineligible_count = 0

    for rp in sorted(
        residual_pairs,
        key=lambda r: (r.score.blocking_group, -r.score.p_cal, r.score.pair_id),
    ):
        left = cards[rp.score.left_id]
        right = cards[rp.score.right_id]
        if not is_stage5_eligible(left, right, config=cfg):
            ineligible_count += 1
            decisions.append(
                LLMValidatedDecision(
                    pair_id=rp.score.pair_id,
                    left_id=left.card_id,
                    right_id=right.card_id,
                    entity_kind=left.entity_kind,
                    raw_verdict="skipped_ineligible",
                    final_verdict="abstain",
                    confidence=0.0,
                    abstain_reason="ineligible_not_hub",
                    verified_locator_ids=(),
                    expanded_locators=(),
                    independent_channels=(),
                    conflict_flags=(),
                    hallucinated_locator_ids=(),
                    from_cache=False,
                    cache_key="",
                    deferred_budget=False,
                    ineligible_not_hub=True,
                )
            )
            continue
        eligible_packets.append(
            build_pair_packet(
                rp.score.pair_id,
                left,
                right,
                blocking_group=rp.score.blocking_group,
                config=cfg,
                stoplist=stop,
            )
        )

    # First serve deterministic cache hits (0 live LLM calls, 0 USD cost, STILL cross-validated!).
    uncached_by_group: dict[str, list[PairPacket]] = defaultdict(list)
    cache_hits = 0
    for pkt in eligible_packets:
        hit, cached_raw = cache.get(pkt.cache_key)
        if hit:
            cache_hits += 1
            decisions.append(
                validate_llm_response(
                    pkt, cached_raw, config=cfg, stoplist=stop, from_cache=True
                )
            )
        else:
            uncached_by_group[pkt.blocking_group].append(pkt)

    # Build blocking-grouped batches of size <= batch_size (CE-RAG4EM / BATCHER).
    ordered_uncached: list[PairPacket] = []
    for grp in sorted(uncached_by_group):
        ordered_uncached.extend(uncached_by_group[grp])

    max_pairs = cfg.effective_max_pairs
    pairs_called = 0
    batches_called = 0
    input_tokens_used = 0
    output_tokens_used = 0
    usd_spent = 0.0
    budget_deferred = 0
    stop_reason: str | None = None

    def _defer_remaining(remaining: Sequence[PairPacket], reason: str) -> None:
        nonlocal budget_deferred, stop_reason
        if stop_reason is None:
            stop_reason = reason
        for pkt in remaining:
            budget_deferred += 1
            decisions.append(
                LLMValidatedDecision(
                    pair_id=pkt.pair_id,
                    left_id=pkt.left_id,
                    right_id=pkt.right_id,
                    entity_kind=pkt.entity_kind,
                    raw_verdict="deferred_budget",
                    final_verdict="abstain",
                    confidence=0.0,
                    abstain_reason=reason,
                    verified_locator_ids=(),
                    expanded_locators=(),
                    independent_channels=(),
                    conflict_flags=(),
                    hallucinated_locator_ids=(),
                    from_cache=False,
                    cache_key=pkt.cache_key,
                    deferred_budget=True,
                )
            )

    if llm_client is None:
        if ordered_uncached:
            _defer_remaining(ordered_uncached, "no_llm_client_configured")
    else:
        idx = 0
        total_uncached = len(ordered_uncached)
        while idx < total_uncached:
            rem_pair_cap = max_pairs - pairs_called
            if rem_pair_cap <= 0:
                _defer_remaining(ordered_uncached[idx:], "max_pairs_per_run_reached")
                break
            # Build batch respecting blocking group boundary & remaining pair cap.
            grp = ordered_uncached[idx].blocking_group
            batch: list[PairPacket] = []
            while (
                idx < total_uncached
                and len(batch) < min(cfg.batch_size, rem_pair_cap)
                and ordered_uncached[idx].blocking_group == grp
            ):
                pkt = ordered_uncached[idx]
                cand_in = (
                    input_tokens_used
                    + sum(p.estimated_input_tokens for p in batch)
                    + pkt.estimated_input_tokens
                )
                cand_out = (
                    output_tokens_used
                    + sum(p.estimated_output_tokens for p in batch)
                    + pkt.estimated_output_tokens
                )
                cand_usd = (cand_in / 1_000_000.0) * cfg.input_cost_per_1m_tokens + (
                    cand_out / 1_000_000.0
                ) * cfg.output_cost_per_1m_tokens
                if cand_in > cfg.max_input_tokens:
                    if not batch:
                        _defer_remaining(
                            ordered_uncached[idx:], "max_input_tokens_reached"
                        )
                        idx = total_uncached
                    break
                if cand_out > cfg.max_output_tokens:
                    if not batch:
                        _defer_remaining(
                            ordered_uncached[idx:], "max_output_tokens_reached"
                        )
                        idx = total_uncached
                    break
                if cand_usd > cfg.max_usd_cost + 1e-12:
                    if not batch:
                        _defer_remaining(ordered_uncached[idx:], "max_usd_cost_reached")
                        idx = total_uncached
                    break
                batch.append(pkt)
                idx += 1

            if not batch:
                break

            batch_in_toks = sum(p.estimated_input_tokens for p in batch)
            batch_out_toks = sum(p.estimated_output_tokens for p in batch)
            batch_usd = (batch_in_toks / 1_000_000.0) * cfg.input_cost_per_1m_tokens + (
                batch_out_toks / 1_000_000.0
            ) * cfg.output_cost_per_1m_tokens
            raw_outputs = list(llm_client.adjudicate_batch(batch))
            batches_called += 1
            pairs_called += len(batch)
            input_tokens_used += batch_in_toks
            output_tokens_used += batch_out_toks
            usd_spent += batch_usd

            # Map responses strictly by pair_id (falling back to positional only if dict missing pair_id).
            by_pid: dict[str, Any] = {}
            for pos, raw_item in enumerate(raw_outputs):
                if isinstance(raw_item, Mapping) and isinstance(
                    raw_item.get("pair_id"), str
                ):
                    by_pid[raw_item["pair_id"]] = raw_item
                elif isinstance(raw_item, str):
                    try:
                        parsed_tmp = json.loads(raw_item)
                        if isinstance(parsed_tmp, Mapping) and isinstance(
                            parsed_tmp.get("pair_id"), str
                        ):
                            by_pid[parsed_tmp["pair_id"]] = raw_item
                        elif pos < len(batch):
                            by_pid[batch[pos].pair_id] = raw_item
                    except json.JSONDecodeError:
                        if pos < len(batch):
                            by_pid[batch[pos].pair_id] = raw_item
                elif pos < len(batch):
                    by_pid[batch[pos].pair_id] = raw_item

            for pkt in batch:
                raw_resp = by_pid.get(pkt.pair_id)
                # Never poison the replay cache with transient omitted (None) responses!
                if raw_resp is not None:
                    cache.put(pkt.cache_key, raw_resp)
                decisions.append(
                    validate_llm_response(
                        pkt, raw_resp, config=cfg, stoplist=stop, from_cache=False
                    )
                )

    if cfg.cache_path is not None:
        cache.save_jsonl(cfg.cache_path)

    decisions.sort(key=lambda d: d.pair_id)
    stats = Stage5Stats(
        eligible_pairs=len(eligible_packets),
        ineligible_pairs=ineligible_count,
        cache_hits=cache_hits,
        llm_pairs_called=pairs_called,
        llm_batches_called=batches_called,
        budget_deferred_pairs=budget_deferred,
        verified_matches=sum(1 for d in decisions if d.final_verdict == "match"),
        verified_non_matches=sum(
            1 for d in decisions if d.final_verdict == "non_match"
        ),
        abstained_pairs=sum(1 for d in decisions if d.final_verdict == "abstain"),
        schema_violation_rejections=sum(
            1 for d in decisions if d.abstain_reason == "schema_violation"
        ),
        hallucinated_locator_rejections=sum(
            1 for d in decisions if d.abstain_reason == "hallucinated_locator"
        ),
        missing_two_sided_rejections=sum(
            1 for d in decisions if d.abstain_reason == "missing_two_sided_locators"
        ),
        conflict_flag_rejections=sum(
            1 for d in decisions if d.abstain_reason == "conflict_flags_present"
        ),
        stoplist_evidence_rejections=sum(
            1 for d in decisions if d.abstain_reason == "stoplisted_evidence_only"
        ),
        single_lineage_rejections=sum(
            1 for d in decisions if d.abstain_reason == "single_lineage_collapsed"
        ),
        low_confidence_rejections=sum(
            1 for d in decisions if d.abstain_reason == "low_confidence"
        ),
        input_tokens_used=input_tokens_used,
        output_tokens_used=output_tokens_used,
        usd_cost_spent=round(usd_spent, 6),
        stop_reason=stop_reason,
    )
    return Stage5Result(decisions=tuple(decisions), stats=stats)


__all__ = [
    "ALLOWED_LLM_RESPONSE_KEYS",
    "ALLOWED_LLM_VERDICTS",
    "CANARY_MAX_PAIRS_PER_RUN",
    "DEFAULT_BATCH_SIZE",
    "HARD_MAX_PAIRS_PER_RUN",
    "HARD_MAX_USD_COST",
    "LLM_RESPONSE_JSON_SCHEMA",
    "LLMClient",
    "LLMResidualConfig",
    "LLMValidatedDecision",
    "LLMVerdict",
    "PairPacket",
    "ReplayCache",
    "Stage5Result",
    "Stage5Stats",
    "build_pair_packet",
    "is_stage5_eligible",
    "run_stage5_llm_residual",
    "validate_llm_response",
]
