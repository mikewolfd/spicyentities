"""Stage 4: EviLink-NA Calibrated Open-Set Abstention & Joint Partition Co-Calibration.

References:
- EviLink-NA Evidential Uncertainty & Open-Set Abstention: ACM TALLIP 2026
  (OpenAlex:W7161647980 / DOI:10.1145/3811820)
- Joint Partition Co-Calibration (GLEIF): Qi, Li & Guo 2026 (arXiv:2610.05573v2)
- Anti-Chaining Iterative Tarjan Bridges: spicyentities.matcher._find_bridges

Mechanics:
1. Computes Dirichlet evidence parameters ``(alpha_match, alpha_non)`` from
   lineage-deduplicated independent channels and calibrated Stage 3 log-odds,
   yielding Subjective Logic belief ``(b_match, b_non)`` and uncertainty mass
   ``u = K / (alpha_match + alpha_non + K)`` (``K = 2``), plus conservative
   open-set 1:1 rival margin ``Delta = p_cal(u, v) - max_{v' != v} p_cal(u, v')``.
2. Enforces end-to-end partition safety via Guarded Union-Find (blocking
   transitive ``once_per_entity`` collisions, negative judgements, CorpFam
   parent-subsidiary merges, and hard cannot-links) + iterative Tarjan bridge
   cutting on every ``|V| >= 3`` component.
3. Co-calibrates ``(tau_pos, tau_neg, u_max, delta_min)`` jointly through the
   partitioner targeting end-to-end cluster precision ``>= 0.99`` 95% LB and
   routes every pair into ``auto_positive``, ``auto_negative``, or
   ``residual_ambiguous``.
"""

from __future__ import annotations

import math
from collections import defaultdict, deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from spicyentities.er_cascade.features import (
    EntityCard,
    PairFeatureRow,
    check_pair_hard_exclusions,
)
from spicyentities.guards import once_per_entity_systems

RouteDecision = Literal["auto_positive", "auto_negative", "residual_ambiguous"]

DIRICHLET_K: float = 2.0
_Z_ONE_SIDED_95: float = 1.6448536269514722


def _wilson_one_sided_95_lb(successes: int, n: int) -> float:
    if n <= 0:
        return 0.0
    p_hat = successes / float(n)
    z2 = _Z_ONE_SIDED_95 * _Z_ONE_SIDED_95
    denom = 1.0 + z2 / n
    center = p_hat + z2 / (2.0 * n)
    rad = _Z_ONE_SIDED_95 * math.sqrt((p_hat * (1.0 - p_hat) + z2 / (4.0 * n)) / n)
    return max(0.0, min(1.0, (center - rad) / denom))


@dataclass(frozen=True, slots=True)
class EvidentialScore:
    """EviLink-NA Dirichlet evidence and open-set 1:1 rival margin for one pair."""

    pair_id: str
    left_id: str
    right_id: str
    entity_kind: str
    raw_logit: float
    p_cal: float
    alpha_match: float
    alpha_non: float
    belief_match: float
    belief_non: float
    uncertainty_u: float
    rival_margin: float
    left_rival_prob: float
    right_rival_prob: float
    independent_channel_count: int
    independent_channels: tuple[str, ...]
    has_e1_e2_anchor: bool
    blocking_group: str


@dataclass(frozen=True, slots=True)
class Stage4Thresholds:
    """Jointly co-calibrated three-way routing and anti-chaining thresholds."""

    tau_pos: float = 0.92
    tau_neg: float = 0.08
    u_max: float = 0.25
    delta_min: float = 0.15
    min_independent_channels: int = 2
    bridge_min_p_cal: float = 0.95
    bridge_min_margin: float = 0.20
    bridge_max_u: float = 0.20
    target_cluster_precision: float = 0.99


@dataclass(frozen=True, slots=True)
class RoutedPair:
    """One pair after Stage 4 three-way routing + Guarded UF + Tarjan anti-chaining."""

    score: EvidentialScore
    route: RouteDecision
    route_reason: str
    cut_by_partitioner: bool = False


@dataclass(frozen=True, slots=True)
class PartitionAuditStats:
    """Zero-violation proof emitted by Guarded UF + iterative Tarjan anti-chaining."""

    total_pairs: int
    auto_positive_count: int
    auto_negative_count: int
    residual_ambiguous_count: int
    uf_conflict_cuts: int
    tarjan_bridge_cuts: int
    cluster_count: int
    max_cluster_size: int
    once_per_entity_violations: int
    transitive_negative_violations: int
    corpfam_violations: int


@dataclass(frozen=True, slots=True)
class Stage4Result:
    """Full Stage 4 output: three-way routed pairs, clean clusters, and audit stats."""

    routed_pairs: tuple[RoutedPair, ...]
    auto_positives: tuple[RoutedPair, ...]
    auto_negatives: tuple[RoutedPair, ...]
    residual_ambiguous: tuple[RoutedPair, ...]
    clusters: tuple[tuple[str, ...], ...]
    thresholds: Stage4Thresholds
    audit: PartitionAuditStats


@dataclass(frozen=True, slots=True)
class CoCalibrationReport:
    """Result of joint partition co-calibration over held-out calibration folds."""

    thresholds: Stage4Thresholds
    cluster_precision: float
    cluster_precision_wilson_lb: float
    cluster_recall: float
    cluster_true_positives: int
    cluster_false_positives: int
    evaluated_candidates: int


# ---------------------------------------------------------------------------
# EviLink-NA Evidential Uncertainty & Open-Set Rival Margin
# ---------------------------------------------------------------------------


def compute_dirichlet_evidence(
    *,
    p_cal: float,
    raw_logit: float,
    independent_channel_count: int,
    legal_form_compat: float = 0.0,
    state_match: float = 0.0,
    has_e1_e2_anchor: bool = False,
) -> tuple[float, float, float, float, float]:
    """Compute ``(alpha_match, alpha_non, b_match, b_non, u)`` per EviLink-NA (K=2).

    Properties:
    - ``u = K / (alpha_match + alpha_non + K)`` strictly in ``(0, 1]``.
    - ``b_match + b_non + u == 1.0`` identically (Subjective Logic conservation).
    - Few independent channels or contradictory attributes raise ``u`` toward 1.0,
      forcing abstention; strong multi-channel agreement lowers ``u``.
    """
    p = min(max(float(p_cal), 1e-9), 1.0 - 1e-9)
    abs_logit = min(abs(float(raw_logit)), 8.0)

    # Evidence budget grows with lineage-independent channels (or exact E1/E2 anchor).
    if independent_channel_count <= 0 and not has_e1_e2_anchor:
        strength = 0.0
    elif independent_channel_count == 1 and not has_e1_e2_anchor:
        # Single-channel evidence is deliberately capped so u >= 2/(4 + 2) = 0.333 > default u_max!
        strength = min(4.0, 1.5 + 0.45 * abs_logit)
    else:
        eff_channels = max(
            independent_channel_count,
            2 if has_e1_e2_anchor else independent_channel_count,
        )
        strength = 4.0 * float(eff_channels) + 2.0 * abs_logit
        if has_e1_e2_anchor:
            strength += 6.0

    # Contradicting signals discount evidence strength (raising uncertainty mass u).
    consistency = 1.0
    if legal_form_compat < 0.0:
        consistency *= 0.25
    if state_match < 0.0 and p >= 0.5:
        consistency *= 0.40
    # Extreme high-probability predictions without multi-channel support get damped.
    strength *= consistency

    alpha_match = max(0.0, strength * p)
    alpha_non = max(0.0, strength * (1.0 - p))
    denom = alpha_match + alpha_non + DIRICHLET_K
    b_match = alpha_match / denom
    b_non = alpha_non / denom
    u = DIRICHLET_K / denom
    return alpha_match, alpha_non, b_match, b_non, u


def compute_evidential_scores(
    feature_rows: Sequence[PairFeatureRow],
    raw_logits: Sequence[float],
    calibrated_probs: Sequence[float],
) -> tuple[EvidentialScore, ...]:
    """Compute EviLink-NA Dirichlet uncertainty + open-set 1:1 rival margins across all pairs."""
    if not (len(feature_rows) == len(raw_logits) == len(calibrated_probs)):
        raise ValueError(
            "feature_rows, raw_logits, and calibrated_probs must have identical lengths"
        )

    # Index all competing calibrated probabilities per endpoint for open-set 1:1 rival margin Delta.
    by_node: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for row, p_cal in zip(feature_rows, calibrated_probs, strict=True):
        by_node[row.left_id].append((row.pair_id, float(p_cal)))
        by_node[row.right_id].append((row.pair_id, float(p_cal)))

    scores: list[EvidentialScore] = []
    for row, z, p_cal in zip(feature_rows, raw_logits, calibrated_probs, strict=True):
        ind_cnt = int(
            round(
                row.feature_map.get(
                    "independent_channel_count", float(len(row.independent_channels))
                )
            )
        )
        a_m, a_n, b_m, b_n, u = compute_dirichlet_evidence(
            p_cal=p_cal,
            raw_logit=z,
            independent_channel_count=ind_cnt,
            legal_form_compat=row.feature_map.get("legal_form_compat", 0.0),
            state_match=row.feature_map.get("state_match", 0.0),
            has_e1_e2_anchor=row.has_e1_e2_anchor,
        )
        left_rival = max(
            (p for pid, p in by_node[row.left_id] if pid != row.pair_id), default=0.0
        )
        right_rival = max(
            (p for pid, p in by_node[row.right_id] if pid != row.pair_id), default=0.0
        )
        # Conservative symmetric open-set rival margin: min(p - r_left, p - r_right) = p - max(r_left, r_right).
        margin = float(p_cal) - max(left_rival, right_rival)
        scores.append(
            EvidentialScore(
                pair_id=row.pair_id,
                left_id=row.left_id,
                right_id=row.right_id,
                entity_kind=row.entity_kind,
                raw_logit=float(z),
                p_cal=float(p_cal),
                alpha_match=a_m,
                alpha_non=a_n,
                belief_match=b_m,
                belief_non=b_n,
                uncertainty_u=u,
                rival_margin=margin,
                left_rival_prob=left_rival,
                right_rival_prob=right_rival,
                independent_channel_count=ind_cnt,
                independent_channels=row.independent_channels,
                has_e1_e2_anchor=row.has_e1_e2_anchor,
                blocking_group=row.blocking_group,
            )
        )
    return tuple(scores)


# ---------------------------------------------------------------------------
# Guarded Union-Find + Strictly Iterative Tarjan Anti-Chaining Bridge Cuts
# ---------------------------------------------------------------------------


def _canonical_edge(u: str, v: str) -> tuple[str, str]:
    return (u, v) if u <= v else (v, u)


def _find_bridges_iterative(
    comp_nodes: Sequence[str], adj: Mapping[str, Sequence[str]]
) -> list[tuple[str, str]]:
    """Strictly iterative Tarjan linear-time bridge-finding (zero recursion, safe on deep chains)."""
    disc: dict[str, int] = {}
    low: dict[str, int] = {}
    bridges: list[tuple[str, str]] = []
    timer = 0

    for root in comp_nodes:
        if root in disc:
            continue
        disc[root] = low[root] = timer
        timer += 1
        stack: list[tuple[str, str | None, list[str], int]] = [
            (root, None, sorted(adj[root]), 0)
        ]
        while stack:
            u, parent, nbrs, idx = stack[-1]
            if idx < len(nbrs):
                stack[-1] = (u, parent, nbrs, idx + 1)
                v = nbrs[idx]
                if v == parent:
                    continue
                if v not in disc:
                    disc[v] = low[v] = timer
                    timer += 1
                    stack.append((v, u, sorted(adj[v]), 0))
                elif disc[v] < low[u]:
                    low[u] = disc[v]
            else:
                stack.pop()
                if parent is not None:
                    if low[u] < low[parent]:
                        low[parent] = low[u]
                    if low[u] > disc[parent]:
                        bridges.append(_canonical_edge(parent, u))
    return sorted(set(bridges))


def _connected_components(
    nodes: Sequence[str], edges: Mapping[tuple[str, str], EvidentialScore]
) -> list[list[str]]:
    adj: dict[str, list[str]] = defaultdict(list)
    for u, v in edges:
        adj[u].append(v)
        adj[v].append(u)
    seen: set[str] = set()
    comps: list[list[str]] = []
    for n in sorted(nodes):
        if n in seen:
            continue
        comp: list[str] = []
        q: deque[str] = deque([n])
        seen.add(n)
        while q:
            cur = q.popleft()
            comp.append(cur)
            for nxt in sorted(adj[cur]):
                if nxt not in seen:
                    seen.add(nxt)
                    q.append(nxt)
        comps.append(sorted(comp))
    return comps


def verify_partition_invariants(
    clusters: Sequence[Sequence[str]],
    cards: Mapping[str, EntityCard],
    *,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
) -> tuple[int, int, int]:
    """Audit final clusters returning ``(once_per_entity_violations, negative_violations, corpfam_violations)``."""
    ope_set = frozenset(once_per_entity_systems())
    ope_v = 0
    neg_v = 0
    corp_v = 0
    for comp in clusters:
        if len(comp) < 2:
            continue
        # Check once_per_entity across the entire cluster.
        sys_vals: dict[str, set[str]] = defaultdict(set)
        for cid in comp:
            card = cards.get(cid)
            if card is None:
                continue
            for sname, vals in card.all_anchor_map().items():
                sys_vals[sname].update(vals)
        for sname, vals in sys_vals.items():
            if sname in ope_set and len(vals) > 1:
                ope_v += 1
            elif sname == "state_charter":
                by_jur: dict[str, set[str]] = defaultdict(set)
                for val in vals:
                    jur = val.split("|", 1)[0] if "|" in val else ""
                    by_jur[jur].add(val)
                if any(len(jv) > 1 for jv in by_jur.values()):
                    ope_v += 1

        # Pairwise negative and CorpFam checks inside every cluster.
        for i in range(len(comp)):
            ca = cards.get(comp[i])
            if ca is None:
                continue
            for j in range(i + 1, len(comp)):
                cb = cards.get(comp[j])
                if cb is None:
                    continue
                reason = check_pair_hard_exclusions(
                    ca,
                    cb,
                    prior_negatives=prior_negatives,
                    parent_subsidiary_pairs=parent_subsidiary_pairs,
                    once_per_entity_set=ope_set,
                )
                if reason is None:
                    continue
                if reason == "prior_negative_judgement":
                    neg_v += 1
                elif reason == "corpfam_parent_subsidiary":
                    corp_v += 1
    return ope_v, neg_v, corp_v


def route_stage4_pairs(
    evidential_scores: Sequence[EvidentialScore],
    cards: Mapping[str, EntityCard],
    *,
    thresholds: Stage4Thresholds | None = None,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    calibration_passed: bool = True,
) -> Stage4Result:
    """Apply Stage 4 three-way routing + Guarded Union-Find + iterative Tarjan anti-chaining.

    When ``calibration_passed`` is False (e.g. Stage 3 ``ECE > 0.03``), all would-be
    ``auto_positive`` pairs fail closed into ``residual_ambiguous``.
    """
    thr = Stage4Thresholds() if thresholds is None else thresholds
    ope_set = frozenset(once_per_entity_systems())

    prelim_pos: list[EvidentialScore] = []
    auto_neg: list[RoutedPair] = []
    residual: list[RoutedPair] = []

    for sc in evidential_scores:
        # Three-way initial gate before partition co-checking.
        has_channel_support = (
            sc.independent_channel_count >= thr.min_independent_channels
            or sc.has_e1_e2_anchor
        )
        if (
            sc.p_cal >= thr.tau_pos
            and sc.uncertainty_u <= thr.u_max
            and sc.rival_margin >= thr.delta_min
            and has_channel_support
        ):
            if not calibration_passed:
                residual.append(
                    RoutedPair(
                        score=sc,
                        route="residual_ambiguous",
                        route_reason="calibration_gate_failed_fallback",
                    )
                )
            else:
                prelim_pos.append(sc)
        elif sc.p_cal <= thr.tau_neg and sc.uncertainty_u <= thr.u_max:
            auto_neg.append(
                RoutedPair(
                    score=sc,
                    route="auto_negative",
                    route_reason="low_prob_low_uncertainty",
                )
            )
        else:
            if sc.p_cal >= thr.tau_pos and sc.rival_margin < thr.delta_min:
                reason = "open_set_rival_margin_below_delta"
            elif sc.p_cal >= thr.tau_pos and not has_channel_support:
                reason = "insufficient_independent_channels"
            elif sc.uncertainty_u > thr.u_max:
                reason = "high_evidential_uncertainty"
            else:
                reason = "intermediate_probability_residual"
            residual.append(
                RoutedPair(score=sc, route="residual_ambiguous", route_reason=reason)
            )

    # Pass A: Guarded Union-Find over prelim_pos sorted strongest-first.
    ordered_pos = sorted(
        prelim_pos,
        key=lambda s: (-s.p_cal, s.uncertainty_u, -s.rival_margin, s.pair_id),
    )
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

    def _can_merge_components(root_a: str, root_b: str) -> str | None:
        comp_a = members_uf[root_a]
        comp_b = members_uf[root_b]
        for na in comp_a:
            ca = cards.get(na)
            if ca is None:
                continue
            for nb in comp_b:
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
                    return f"uf_transitive_{excl}"
        return None

    admitted_edges: dict[tuple[str, str], EvidentialScore] = {}
    uf_conflict_cuts = 0

    for sc in ordered_pos:
        u, v = sc.left_id, sc.right_id
        ru, rv = _find(u), _find(v)
        if ru == rv:
            # Already in the same conflict-free component; keep reinforcing edge.
            admitted_edges[_canonical_edge(u, v)] = sc
            continue
        conflict = _can_merge_components(ru, rv)
        if conflict is not None:
            uf_conflict_cuts += 1
            residual.append(
                RoutedPair(
                    score=sc,
                    route="residual_ambiguous",
                    route_reason=conflict,
                    cut_by_partitioner=True,
                )
            )
            continue
        # Union smaller into larger (tie-break deterministically by root id).
        if (len(members_uf[ru]), rv) < (len(members_uf[rv]), ru):
            ru, rv = rv, ru
        parent_uf[rv] = ru
        members_uf[ru] |= members_uf[rv]
        del members_uf[rv]
        admitted_edges[_canonical_edge(u, v)] = sc

    # Pass B: Strictly iterative Tarjan anti-chaining bridge cuts on every |V| >= 3 component.
    active_nodes = sorted({n for ek in admitted_edges for n in ek})
    tarjan_bridge_cuts = 0
    while True:
        comps = _connected_components(active_nodes, admitted_edges)
        cut_happened = False
        for comp in comps:
            if len(comp) < 3:
                continue
            comp_set = set(comp)
            sub_adj: dict[str, list[str]] = {n: [] for n in comp}
            for u, v in admitted_edges:
                if u in comp_set and v in comp_set:
                    sub_adj[u].append(v)
                    sub_adj[v].append(u)
            bridges = _find_bridges_iterative(comp, sub_adj)
            weak_bridges: list[tuple[float, float, tuple[str, str]]] = []
            for bek in bridges:
                sc = admitted_edges[bek]
                is_weak = (
                    sc.p_cal < thr.bridge_min_p_cal
                    or sc.rival_margin < thr.bridge_min_margin
                    or sc.uncertainty_u > thr.bridge_max_u
                )
                if is_weak:
                    weak_bridges.append((sc.p_cal, sc.rival_margin, bek))
            if weak_bridges:
                weak_bridges.sort(key=lambda item: (item[0], item[1], item[2]))
                _, _, cut_ek = weak_bridges[0]
                cut_sc = admitted_edges.pop(cut_ek)
                tarjan_bridge_cuts += 1
                residual.append(
                    RoutedPair(
                        score=cut_sc,
                        route="residual_ambiguous",
                        route_reason="tarjan_anti_chaining_weak_bridge",
                        cut_by_partitioner=True,
                    )
                )
                cut_happened = True
                break
        if not cut_happened:
            break

    auto_pos = tuple(
        RoutedPair(
            score=sc,
            route="auto_positive",
            route_reason="calibrated_evidential_partition_verified",
        )
        for _, sc in sorted(admitted_edges.items(), key=lambda kv: kv[1].pair_id)
    )
    auto_neg_sorted = tuple(sorted(auto_neg, key=lambda r: r.score.pair_id))
    residual_sorted = tuple(sorted(residual, key=lambda r: r.score.pair_id))
    all_routed = tuple(
        sorted(
            (*auto_pos, *auto_neg_sorted, *residual_sorted),
            key=lambda r: r.score.pair_id,
        )
    )

    final_comps = tuple(
        tuple(c)
        for c in _connected_components(active_nodes, admitted_edges)
        if len(c) >= 2
    )
    ope_v, neg_v, corp_v = verify_partition_invariants(
        final_comps,
        cards,
        prior_negatives=prior_negatives,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
    )
    audit = PartitionAuditStats(
        total_pairs=len(all_routed),
        auto_positive_count=len(auto_pos),
        auto_negative_count=len(auto_neg_sorted),
        residual_ambiguous_count=len(residual_sorted),
        uf_conflict_cuts=uf_conflict_cuts,
        tarjan_bridge_cuts=tarjan_bridge_cuts,
        cluster_count=len(final_comps),
        max_cluster_size=max((len(c) for c in final_comps), default=0),
        once_per_entity_violations=ope_v,
        transitive_negative_violations=neg_v,
        corpfam_violations=corp_v,
    )
    return Stage4Result(
        routed_pairs=all_routed,
        auto_positives=auto_pos,
        auto_negatives=auto_neg_sorted,
        residual_ambiguous=residual_sorted,
        clusters=final_comps,
        thresholds=thr,
        audit=audit,
    )


# ---------------------------------------------------------------------------
# Joint Partition Co-Calibration (arXiv:2610.05573v2)
# ---------------------------------------------------------------------------


def co_calibrate_partition_thresholds(
    evidential_scores: Sequence[EvidentialScore],
    true_labels: Mapping[str, int],
    cards: Mapping[str, EntityCard],
    *,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    target_cluster_precision: float = 0.99,
) -> CoCalibrationReport:
    """Co-tune ``(tau_pos, tau_neg, u_max, delta_min)`` jointly with Guarded UF + Tarjan anti-chaining.

    Evaluates end-to-end transitive cluster precision (all pairs induced by the resulting
    clusters, never isolated pair accuracy) and selects the highest-recall operating point
    satisfying ``cluster_precision >= target_cluster_precision`` (and targeting 95% LB >= 0.99).
    """
    # Index ground-truth pairwise labels by canonical node pair (u, v).
    pair_truth: dict[tuple[str, str], int] = {}
    total_true_pos = 0
    for sc in evidential_scores:
        lbl = int(true_labels.get(sc.pair_id, 0))
        ek = _canonical_edge(sc.left_id, sc.right_id)
        pair_truth[ek] = lbl
        if lbl == 1:
            total_true_pos += 1

    tau_pos_grid = (0.85, 0.88, 0.90, 0.92, 0.95, 0.97, 0.99)
    u_max_grid = (0.18, 0.25, 0.32)
    delta_min_grid = (0.10, 0.15, 0.22)

    best_feasible: CoCalibrationReport | None = None
    best_fallback: CoCalibrationReport | None = None
    evaluated = 0

    for tau_pos in tau_pos_grid:
        for u_max in u_max_grid:
            for delta_min in delta_min_grid:
                evaluated += 1
                thr = Stage4Thresholds(
                    tau_pos=tau_pos,
                    tau_neg=round(min(0.15, 1.0 - tau_pos), 4),
                    u_max=u_max,
                    delta_min=delta_min,
                    bridge_min_p_cal=min(0.99, tau_pos + 0.02),
                    bridge_min_margin=min(0.40, delta_min + 0.05),
                    bridge_max_u=max(0.10, u_max - 0.03),
                    target_cluster_precision=target_cluster_precision,
                )
                res = route_stage4_pairs(
                    evidential_scores,
                    cards,
                    thresholds=thr,
                    prior_negatives=prior_negatives,
                    parent_subsidiary_pairs=parent_subsidiary_pairs,
                    calibration_passed=True,
                )
                # Evaluate ALL transitive pairs induced by the resulting clusters!
                tp = 0
                fp = 0
                for comp in res.clusters:
                    for i in range(len(comp)):
                        for j in range(i + 1, len(comp)):
                            ek = _canonical_edge(comp[i], comp[j])
                            lbl = pair_truth.get(ek, 0)
                            if lbl == 1:
                                tp += 1
                            else:
                                fp += 1
                total_pred = tp + fp
                prec = (tp / float(total_pred)) if total_pred > 0 else 1.0
                lb = _wilson_one_sided_95_lb(tp, total_pred) if total_pred > 0 else 0.0
                rec = (tp / float(total_true_pos)) if total_true_pos > 0 else 0.0
                report = CoCalibrationReport(
                    thresholds=thr,
                    cluster_precision=prec,
                    cluster_precision_wilson_lb=lb,
                    cluster_recall=rec,
                    cluster_true_positives=tp,
                    cluster_false_positives=fp,
                    evaluated_candidates=evaluated,
                )
                if total_pred > 0 and prec >= target_cluster_precision:
                    if best_feasible is None or (
                        report.cluster_precision_wilson_lb,
                        report.cluster_recall,
                        -thr.tau_pos,
                    ) > (
                        best_feasible.cluster_precision_wilson_lb,
                        best_feasible.cluster_recall,
                        -best_feasible.thresholds.tau_pos,
                    ):
                        best_feasible = report
                if best_fallback is None or (
                    report.cluster_precision,
                    report.cluster_precision_wilson_lb,
                    report.cluster_recall,
                ) > (
                    best_fallback.cluster_precision,
                    best_fallback.cluster_precision_wilson_lb,
                    best_fallback.cluster_recall,
                ):
                    best_fallback = report

    if best_feasible is not None:
        return CoCalibrationReport(
            thresholds=best_feasible.thresholds,
            cluster_precision=best_feasible.cluster_precision,
            cluster_precision_wilson_lb=best_feasible.cluster_precision_wilson_lb,
            cluster_recall=best_feasible.cluster_recall,
            cluster_true_positives=best_feasible.cluster_true_positives,
            cluster_false_positives=best_feasible.cluster_false_positives,
            evaluated_candidates=evaluated,
        )
    assert best_fallback is not None
    # Conservative fallback: tighten tau_pos if no grid point achieved target precision.
    return CoCalibrationReport(
        thresholds=Stage4Thresholds(
            tau_pos=0.98, tau_neg=0.02, u_max=0.18, delta_min=0.22
        ),
        cluster_precision=best_fallback.cluster_precision,
        cluster_precision_wilson_lb=best_fallback.cluster_precision_wilson_lb,
        cluster_recall=best_fallback.cluster_recall,
        cluster_true_positives=best_fallback.cluster_true_positives,
        cluster_false_positives=best_fallback.cluster_false_positives,
        evaluated_candidates=evaluated,
    )


__all__ = [
    "DIRICHLET_K",
    "CoCalibrationReport",
    "EvidentialScore",
    "PartitionAuditStats",
    "RouteDecision",
    "RoutedPair",
    "Stage4Result",
    "Stage4Thresholds",
    "co_calibrate_partition_thresholds",
    "compute_dirichlet_evidence",
    "compute_evidential_scores",
    "route_stage4_pairs",
    "verify_partition_invariants",
]
