"""Stage 3: Interpretable Local Decision Model + Leakage-Quarantined GroupKFold +
Temperature Scaling with Hard ``ECE <= 0.03`` Gate.

References:
- Interpretable Decision Models: Steiner, Peeters & Bizer 2026 (arXiv:2610.34626v2)
- Temperature Scaling Calibration: Kamsteeg et al. 2025 (arXiv:2509.19557v2)
- CorpFam Parent-Subsidiary Quarantine: Gupta 2026 (arXiv:2609.04269v1)

Implementation guarantees:
- Zero heavy ML/GPU packages (100% deterministic pure-Python stdlib math;
  L2-regularized Logistic Regression solved via damped Newton/IRLS + depth-2
  additive gradient-boosted decision stumps, fully JSON-serializable).
- Mandatory leakage quarantine excluding ALL items and connected entities from
  ``evaluation/challenge.jsonl``, ALL CorpFam parent-subsidiary pairs, ALL
  ``seed-fixture@*`` rows, and ALL circular single-model audits
  (``blind-neon-review-v2``).
- Stratified GroupKFold (``k = 5``) grouped by Union-Find connected entity
  component so zero entities leak between train, calibration, and test folds.
- Convex 1D minimization of out-of-fold NLL for temperature ``T in [0.05, 20.0]``
  and 15-bin adaptive ECE gate raising ``CalibrationGateError`` when ``ECE > 0.03``.
"""

from __future__ import annotations

import json
import math
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities.er_cascade.features import FEATURE_NAMES

DEFAULT_MAX_ECE: float = 0.03
DEFAULT_ECE_BINS: int = 15
TEMP_MIN: float = 0.05
TEMP_MAX: float = 20.0

CIRCULAR_AUDIT_MARKERS: tuple[str, ...] = (
    "blind-neon-review-v2",
    "blind-neon-review",
    "single-model-circular",
    "self-audit-circular",
)


class CalibrationGateError(ValueError):
    """Raised when Stage 3 held-out calibration fails ``ECE <= 0.03`` (forces review_queue fallback)."""

    def __init__(
        self, ece: float, threshold: float = DEFAULT_MAX_ECE, message: str | None = None
    ) -> None:
        self.ece = ece
        self.threshold = threshold
        super().__init__(
            message
            or f"Stage 3 calibration gate failed: 15-bin adaptive ECE={ece:.5f} exceeds threshold {threshold:.5f}; "
            "auto_positive routing refused (forcing review_queue-only fallback)."
        )


def _sigmoid(x: float) -> float:
    if x >= 35.0:
        return 1.0 - 1e-15
    if x <= -35.0:
        return 1e-15
    if x >= 0.0:
        z = math.exp(-x)
        return 1.0 / (1.0 + z)
    z = math.exp(x)
    return z / (1.0 + z)


def _binary_nll(
    logits: Sequence[float], labels: Sequence[int], temperature: float = 1.0
) -> float:
    if not logits:
        return 0.0
    inv_t = 1.0 / temperature
    total = 0.0
    for z, y in zip(logits, labels, strict=True):
        s = z * inv_t
        # Stable log(1 + exp(s)) - y * s
        if s >= 0.0:
            loss = s + math.log1p(math.exp(-s)) - y * s
        else:
            loss = math.log1p(math.exp(s)) - y * s
        total += loss
    return total / float(len(logits))


def _solve_linear_system(matrix: list[list[float]], rhs: list[float]) -> list[float]:
    """Solve ``A x = b`` via Gaussian elimination with partial pivoting (pure Python, deterministic)."""
    n = len(rhs)
    a = [row[:] + [rhs[i]] for i, row in enumerate(matrix)]
    for col in range(n):
        pivot_row = max(range(col, n), key=lambda r: abs(a[r][col]))
        if abs(a[pivot_row][col]) < 1e-12:
            a[pivot_row][col] = 1e-12
        if pivot_row != col:
            a[col], a[pivot_row] = a[pivot_row], a[col]
        piv = a[col][col]
        for r in range(col + 1, n):
            factor = a[r][col] / piv
            if factor == 0.0:
                continue
            for c in range(col, n + 1):
                a[r][c] -= factor * a[col][c]
    sol = [0.0] * n
    for r in range(n - 1, -1, -1):
        acc = a[r][n]
        for c in range(r + 1, n):
            acc -= a[r][c] * sol[c]
        sol[r] = acc / a[r][r]
    return sol


# ---------------------------------------------------------------------------
# Labeled Training Examples & Mandatory Leakage Quarantine
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class LabeledPairExample:
    """One labeled entity-pair example for Stage 3 training & calibration."""

    pair_id: str
    entity_kind: str
    left_system: str
    left_identifier: str
    right_system: str
    right_identifier: str
    features: tuple[float, ...]
    label: int  # 1 = match, 0 = non_match
    method_version: str = "audit:blind@v1"
    actor: str = "blind-audit"
    reviewer: str = ""
    source_tag: str = ""
    left_entity_id: str | None = None
    right_entity_id: str | None = None
    is_corpfam_pair: bool = False
    retracted: bool = False

    @property
    def system_pair_family(self) -> str:
        a, b = sorted((self.left_system, self.right_system))
        return f"{a}~{b}"


@dataclass(frozen=True, slots=True)
class ChallengeQuarantineIndex:
    """All challenge pairs and entity keys loaded from ``evaluation/challenge.jsonl``."""

    item_count: int
    entity_keys: frozenset[tuple[str, str, str]]
    pair_keys: frozenset[tuple[str, str, str, str, str]]


@dataclass(frozen=True, slots=True)
class QuarantineReport:
    """Audit counts of training examples quarantined before GroupKFold splitting."""

    input_count: int
    admitted_count: int
    dropped_challenge_entity: int
    dropped_corpfam: int
    dropped_seed_fixture: int
    dropped_circular_audit: int
    dropped_retracted: int


def default_challenge_jsonl_path() -> Path:
    """Locate the repository's canonical ``evaluation/challenge.jsonl`` file."""
    return Path(__file__).resolve().parents[3] / "evaluation" / "challenge.jsonl"


def load_challenge_quarantine(
    challenge_path: Path | None = None,
) -> ChallengeQuarantineIndex:
    """Load all items and connected endpoint keys from ``evaluation/challenge.jsonl``."""
    path = (
        default_challenge_jsonl_path()
        if challenge_path is None
        else Path(challenge_path)
    )
    entities: set[tuple[str, str, str]] = set()
    pairs: set[tuple[str, str, str, str, str]] = set()
    count = 0
    if not path.is_file():
        raise FileNotFoundError(f"Challenge benchmark file not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            text = line.strip()
            if not text:
                continue
            row = json.loads(text)
            count += 1
            kind = str(row["entity_kind"])
            ls = str(row["left"]["system"])
            li = str(row["left"]["id"])
            rs = str(row["right"]["system"])
            ri = str(row["right"]["id"])
            entities.add((kind, ls, li))
            entities.add((kind, rs, ri))
            a, b = sorted(((ls, li), (rs, ri)))
            pairs.add((kind, a[0], a[1], b[0], b[1]))
    return ChallengeQuarantineIndex(
        item_count=count,
        entity_keys=frozenset(entities),
        pair_keys=frozenset(pairs),
    )


def _entity_node_keys(
    ex: LabeledPairExample,
) -> tuple[tuple[str, str, str], tuple[str, str, str]]:
    l_key = (ex.entity_kind, ex.left_system, ex.left_identifier)
    r_key = (ex.entity_kind, ex.right_system, ex.right_identifier)
    return l_key, r_key


def quarantine_training_examples(
    examples: Sequence[LabeledPairExample],
    *,
    challenge_path: Path | None = None,
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
) -> tuple[tuple[LabeledPairExample, ...], QuarantineReport]:
    """Filter out all prohibited training/calibration records fail-closed.

    Enforces mandatory exclusion of:
    1. ALL items and connected entity components touching ``evaluation/challenge.jsonl``,
    2. ALL CorpFam parent-subsidiary pairs,
    3. ALL ``seed-fixture@*`` records,
    4. ALL circular single-model audits (e.g. ``blind-neon-review-v2``),
    5. ALL retracted judgements.
    """
    challenge = load_challenge_quarantine(challenge_path)

    # First identify connected entity components over all examples so any example
    # transitively connected to a challenge entity is ALSO quarantined!
    parent_uf: dict[str, str] = {}

    def _find(x: str) -> str:
        while parent_uf.get(x, x) != x:
            parent_uf[x] = parent_uf.get(parent_uf[x], parent_uf[x])
            x = parent_uf[x]
        return x

    def _union(a: str, b: str) -> None:
        ra, rb = _find(a), _find(b)
        if ra != rb:
            if ra < rb:
                parent_uf[rb] = ra
            else:
                parent_uf[ra] = rb

    def _node_tokens(ex: LabeledPairExample) -> list[str]:
        toks = [
            f"{ex.entity_kind}:{ex.left_system}:{ex.left_identifier}",
            f"{ex.entity_kind}:{ex.right_system}:{ex.right_identifier}",
        ]
        if ex.left_entity_id:
            toks.append(f"eid:{ex.left_entity_id}")
        if ex.right_entity_id:
            toks.append(f"eid:{ex.right_entity_id}")
        return toks

    for ex in examples:
        toks = _node_tokens(ex)
        for t in toks:
            parent_uf.setdefault(t, t)
        for t in toks[1:]:
            _union(toks[0], t)

    challenge_roots: set[str] = set()
    for kind, sys_name, ident in challenge.entity_keys:
        key = f"{kind}:{sys_name}:{ident}"
        if key in parent_uf:
            challenge_roots.add(_find(key))

    admitted: list[LabeledPairExample] = []
    dropped_challenge = 0
    dropped_corpfam = 0
    dropped_fixture = 0
    dropped_circular = 0
    dropped_retracted = 0

    for ex in examples:
        if ex.retracted:
            dropped_retracted += 1
            continue
        mv_low = (ex.method_version or "").strip().lower()
        if mv_low.startswith("seed-fixture@"):
            dropped_fixture += 1
            continue
        meta_blob = " ".join(
            (
                mv_low,
                (ex.actor or "").lower(),
                (ex.reviewer or "").lower(),
                (ex.source_tag or "").lower(),
            )
        )
        if any(marker in meta_blob for marker in CIRCULAR_AUDIT_MARKERS):
            dropped_circular += 1
            continue
        if ex.is_corpfam_pair or "corpfam" in meta_blob:
            dropped_corpfam += 1
            continue
        # Check parent-subsidiary table pairs too.
        l_ref = f"{ex.left_system}:{ex.left_identifier}"
        r_ref = f"{ex.right_system}:{ex.right_identifier}"
        p_key = (l_ref, r_ref) if l_ref <= r_ref else (r_ref, l_ref)
        eid_key = (
            tuple(sorted((ex.left_entity_id, ex.right_entity_id)))
            if (ex.left_entity_id and ex.right_entity_id)
            else None
        )
        if p_key in parent_subsidiary_pairs or (
            eid_key is not None and eid_key in parent_subsidiary_pairs
        ):
            dropped_corpfam += 1
            continue
        l_key, r_key = _entity_node_keys(ex)
        a_side, b_side = sorted(
            (
                (ex.left_system, ex.left_identifier),
                (ex.right_system, ex.right_identifier),
            )
        )
        canon_pair = (ex.entity_kind, a_side[0], a_side[1], b_side[0], b_side[1])
        toks = _node_tokens(ex)
        if (
            canon_pair in challenge.pair_keys
            or l_key in challenge.entity_keys
            or r_key in challenge.entity_keys
            or any(_find(t) in challenge_roots for t in toks)
        ):
            dropped_challenge += 1
            continue
        admitted.append(ex)

    report = QuarantineReport(
        input_count=len(examples),
        admitted_count=len(admitted),
        dropped_challenge_entity=dropped_challenge,
        dropped_corpfam=dropped_corpfam,
        dropped_seed_fixture=dropped_fixture,
        dropped_circular_audit=dropped_circular,
        dropped_retracted=dropped_retracted,
    )
    return tuple(admitted), report


# ---------------------------------------------------------------------------
# Stratified GroupKFold (k = 5) by Connected Entity Component
# ---------------------------------------------------------------------------


def stratified_group_kfold(
    examples: Sequence[LabeledPairExample],
    *,
    n_splits: int = 5,
) -> list[int]:
    """Assign each example to a fold ``0 .. n_splits - 1`` grouped by connected entity component.

    Guarantees ZERO entities appear in more than one fold while balancing
    ``(entity_kind, system_pair_family, label)`` strata across folds.
    """
    n = len(examples)
    if n_splits < 2:
        raise ValueError(f"n_splits must be >= 2, got {n_splits}")
    if n < n_splits:
        raise ValueError(f"Need at least n_splits={n_splits} examples, got {n}")

    parent: dict[str, str] = {}

    def _find(x: str) -> str:
        while parent.get(x, x) != x:
            parent[x] = parent.get(parent[x], parent[x])
            x = parent[x]
        return x

    def _union(a: str, b: str) -> None:
        ra, rb = _find(a), _find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    ex_anchor_node: list[str] = []
    for ex in examples:
        nodes = [
            f"{ex.entity_kind}:{ex.left_system}:{ex.left_identifier}",
            f"{ex.entity_kind}:{ex.right_system}:{ex.right_identifier}",
        ]
        if ex.left_entity_id:
            nodes.append(f"eid:{ex.left_entity_id}")
        if ex.right_entity_id:
            nodes.append(f"eid:{ex.right_entity_id}")
        for node in nodes:
            parent.setdefault(node, node)
        for node in nodes[1:]:
            _union(nodes[0], node)
        ex_anchor_node.append(nodes[0])

    groups: dict[str, list[int]] = defaultdict(list)
    for idx, node in enumerate(ex_anchor_node):
        groups[_find(node)].append(idx)

    if len(groups) < n_splits:
        raise ValueError(
            f"Only {len(groups)} disconnected entity component(s) available for n_splits={n_splits} GroupKFold"
        )

    # Total stratum & label targets per fold (precomputed once: O(N + G*k) instead of O(N*G*k)).
    total_strata: Counter[tuple[str, str, int]] = Counter(
        (ex.entity_kind, ex.system_pair_family, ex.label) for ex in examples
    )
    target_per_fold = {k: v / float(n_splits) for k, v in total_strata.items()}
    total_labels: Counter[int] = Counter(ex.label for ex in examples)
    target_label_per_fold = {
        lbl: cnt / float(n_splits) for lbl, cnt in total_labels.items()
    }

    fold_counts: list[Counter[tuple[str, str, int]]] = [
        Counter() for _ in range(n_splits)
    ]
    fold_label_counts: list[Counter[int]] = [Counter() for _ in range(n_splits)]
    fold_sizes: list[int] = [0] * n_splits

    # Greedy assignment: largest components first, deterministic tie-breaking on root ID.
    ordered_groups = sorted(groups.items(), key=lambda kv: (-len(kv[1]), kv[0]))
    assignments = [-1] * n

    for _root, idxs in ordered_groups:
        g_strata = Counter(
            (examples[i].entity_kind, examples[i].system_pair_family, examples[i].label)
            for i in idxs
        )
        g_labels = Counter(examples[i].label for i in idxs)

        def _fold_cost(f: int) -> tuple[float, int, int]:
            # Minimize L2 deviation from ideal stratum balance + overall fold size.
            cost = 0.0
            for sk, cnt in g_strata.items():
                after = fold_counts[f][sk] + cnt
                before = fold_counts[f][sk]
                tgt = target_per_fold[sk]
                cost += (after - tgt) ** 2 - (before - tgt) ** 2
            # Also lightly penalize label imbalance.
            for lbl, cnt in g_labels.items():
                lbl_tgt = target_label_per_fold[lbl]
                cost += 0.25 * (
                    (fold_label_counts[f][lbl] + cnt - lbl_tgt) ** 2
                    - (fold_label_counts[f][lbl] - lbl_tgt) ** 2
                )
            return (round(cost, 10), fold_sizes[f], f)

        best_fold = min(range(n_splits), key=_fold_cost)
        for i in idxs:
            assignments[i] = best_fold
        fold_counts[best_fold].update(g_strata)
        fold_label_counts[best_fold].update(g_labels)
        fold_sizes[best_fold] += len(idxs)

    return assignments


# ---------------------------------------------------------------------------
# Interpretable Local Decision Model (L2 Logistic + Depth-2 Additive Stumps)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class L2LogisticModel:
    """Deterministic L2-regularized Logistic Regression with feature standardization."""

    feature_names: tuple[str, ...]
    means: tuple[float, ...]
    stds: tuple[float, ...]
    weights: tuple[float, ...]
    bias: float
    l2_reg: float

    def predict_logit(self, features: Sequence[float]) -> float:
        z = self.bias
        for x, mu, sd, w in zip(
            features, self.means, self.stds, self.weights, strict=True
        ):
            z += w * ((x - mu) / sd)
        return z

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_names": list(self.feature_names),
            "means": [round(v, 10) for v in self.means],
            "stds": [round(v, 10) for v in self.stds],
            "weights": {
                name: round(w, 10)
                for name, w in zip(self.feature_names, self.weights, strict=True)
            },
            "bias": round(self.bias, 10),
            "l2_reg": self.l2_reg,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> L2LogisticModel:
        fnames = tuple(str(x) for x in payload["feature_names"])
        w_map = payload["weights"]
        return cls(
            feature_names=fnames,
            means=tuple(float(v) for v in payload["means"]),
            stds=tuple(float(v) for v in payload["stds"]),
            weights=tuple(float(w_map[name]) for name in fnames),
            bias=float(payload["bias"]),
            l2_reg=float(payload["l2_reg"]),
        )


def fit_l2_logistic(
    x_rows: Sequence[Sequence[float]],
    y_rows: Sequence[int],
    *,
    feature_names: tuple[str, ...] = FEATURE_NAMES,
    l2_reg: float = 1.0,
    max_iter: int = 30,
) -> L2LogisticModel:
    """Fit L2-regularized logistic regression via damped Newton-Raphson (IRLS)."""
    n = len(x_rows)
    if n == 0:
        raise ValueError("Cannot fit L2LogisticModel on empty training set")
    d = len(feature_names)
    means = [sum(row[j] for row in x_rows) / float(n) for j in range(d)]
    stds = []
    for j in range(d):
        var = sum((row[j] - means[j]) ** 2 for row in x_rows) / float(n)
        sd = math.sqrt(var)
        stds.append(sd if sd > 1e-8 else 1.0)

    z_rows = [
        [(row[j] - means[j]) / stds[j] for j in range(d)] + [1.0] for row in x_rows
    ]
    # Initialize bias at empirical log-odds.
    pos_rate = min(max(sum(y_rows) / float(n), 1e-4), 1.0 - 1e-4)
    theta = [0.0] * d + [math.log(pos_rate / (1.0 - pos_rate))]

    def _objective(params: Sequence[float]) -> float:
        nll = 0.0
        for row, y in zip(z_rows, y_rows, strict=True):
            s = sum(p * v for p, v in zip(params, row, strict=True))
            if s >= 0.0:
                nll += s + math.log1p(math.exp(-s)) - y * s
            else:
                nll += math.log1p(math.exp(s)) - y * s
        reg = 0.5 * l2_reg * sum(params[j] * params[j] for j in range(d))
        return nll / float(n) + reg / float(n)

    cur_obj = _objective(theta)
    dim = d + 1
    for _ in range(max_iter):
        grad = [0.0] * dim
        hess = [[0.0] * dim for _ in range(dim)]
        for row, y in zip(z_rows, y_rows, strict=True):
            s = sum(p * v for p, v in zip(theta, row, strict=True))
            p_hat = _sigmoid(s)
            diff = p_hat - float(y)
            w_i = max(p_hat * (1.0 - p_hat), 1e-6)
            for j in range(dim):
                rj = row[j]
                grad[j] += diff * rj
                hj = hess[j]
                wrj = w_i * rj
                for k in range(j, dim):
                    hj[k] += wrj * row[k]
        # Mirror upper triangle & apply L2 penalty (weights only, not bias; tiny jitter on bias).
        for j in range(dim):
            for k in range(j):
                hess[j][k] = hess[k][j]
            if j < d:
                grad[j] += l2_reg * theta[j]
                hess[j][j] += l2_reg
            else:
                hess[j][j] += 1e-6

        step = _solve_linear_system(hess, grad)
        if max(abs(v) for v in step) < 1e-8:
            break
        # Backtracking line search ensuring monotonic decrease.
        alpha = 1.0
        improved = False
        for _ in range(12):
            cand = [theta[j] - alpha * step[j] for j in range(dim)]
            cand_obj = _objective(cand)
            if cand_obj <= cur_obj + 1e-12:
                theta = cand
                cur_obj = cand_obj
                improved = True
                break
            alpha *= 0.5
        if not improved:
            break

    return L2LogisticModel(
        feature_names=feature_names,
        means=tuple(means),
        stds=tuple(stds),
        weights=tuple(theta[:d]),
        bias=float(theta[d]),
        l2_reg=float(l2_reg),
    )


@dataclass(frozen=True, slots=True)
class Depth2Tree:
    """One deterministic depth-2 regression tree for additive gradient boosting."""

    root_feature: int
    root_threshold: float
    left_feature: int | None
    left_threshold: float
    left_left_val: float
    left_right_val: float
    right_feature: int | None
    right_threshold: float
    right_left_val: float
    right_right_val: float
    gain: float

    def predict(self, features: Sequence[float]) -> float:
        if features[self.root_feature] <= self.root_threshold:
            if self.left_feature is None:
                return self.left_left_val
            return (
                self.left_left_val
                if features[self.left_feature] <= self.left_threshold
                else self.left_right_val
            )
        if self.right_feature is None:
            return self.right_left_val
        return (
            self.right_left_val
            if features[self.right_feature] <= self.right_threshold
            else self.right_right_val
        )

    def to_dict(self, feature_names: Sequence[str]) -> dict[str, Any]:
        return {
            "root_feature": feature_names[self.root_feature],
            "root_threshold": round(self.root_threshold, 8),
            "left_feature": feature_names[self.left_feature]
            if self.left_feature is not None
            else None,
            "left_threshold": round(self.left_threshold, 8),
            "left_left_val": round(self.left_left_val, 8),
            "left_right_val": round(self.left_right_val, 8),
            "right_feature": feature_names[self.right_feature]
            if self.right_feature is not None
            else None,
            "right_threshold": round(self.right_threshold, 8),
            "right_left_val": round(self.right_left_val, 8),
            "right_right_val": round(self.right_right_val, 8),
            "gain": round(self.gain, 8),
        }

    @classmethod
    def from_dict(
        cls, payload: Mapping[str, Any], feature_index: Mapping[str, int]
    ) -> Depth2Tree:
        lf = payload["left_feature"]
        rf = payload["right_feature"]
        return cls(
            root_feature=feature_index[str(payload["root_feature"])],
            root_threshold=float(payload["root_threshold"]),
            left_feature=feature_index[str(lf)] if lf is not None else None,
            left_threshold=float(payload["left_threshold"]),
            left_left_val=float(payload["left_left_val"]),
            left_right_val=float(payload["left_right_val"]),
            right_feature=feature_index[str(rf)] if rf is not None else None,
            right_threshold=float(payload["right_threshold"]),
            right_left_val=float(payload["right_left_val"]),
            right_right_val=float(payload["right_right_val"]),
            gain=float(payload["gain"]),
        )


def _best_split(
    idxs: Sequence[int],
    x_rows: Sequence[Sequence[float]],
    grads: Sequence[float],
    hess: Sequence[float],
    *,
    reg_lambda: float,
    min_child_hess: float,
    max_candidates: int = 12,
) -> tuple[int | None, float, float, list[int], list[int]]:
    """Find best gain split (XGBoost-style exact second-order gain) over a node's indices."""
    g_tot = sum(grads[i] for i in idxs)
    h_tot = sum(hess[i] for i in idxs)
    if len(idxs) < 4 or h_tot < 2.0 * min_child_hess:
        return None, 0.0, 0.0, list(idxs), []
    parent_score = (g_tot * g_tot) / (h_tot + reg_lambda)
    d = len(x_rows[0])

    best_feat: int | None = None
    best_thr = 0.0
    best_gain = 1e-6

    for f in range(d):
        vals = sorted({x_rows[i][f] for i in idxs})
        if len(vals) < 2:
            continue
        if len(vals) - 1 <= max_candidates:
            thresholds = [0.5 * (vals[k] + vals[k + 1]) for k in range(len(vals) - 1)]
        else:
            step = (len(vals) - 1) / float(max_candidates)
            thresholds = [
                0.5
                * (vals[int(k * step)] + vals[min(len(vals) - 1, int(k * step) + 1)])
                for k in range(max_candidates)
            ]
        for thr in thresholds:
            gl = hl = 0.0
            n_l = 0
            for i in idxs:
                if x_rows[i][f] <= thr:
                    gl += grads[i]
                    hl += hess[i]
                    n_l += 1
            n_r = len(idxs) - n_l
            hr = h_tot - hl
            if n_l < 2 or n_r < 2 or hl < min_child_hess or hr < min_child_hess:
                continue
            gr = g_tot - gl
            gain = 0.5 * (
                (gl * gl) / (hl + reg_lambda)
                + (gr * gr) / (hr + reg_lambda)
                - parent_score
            )
            if gain > best_gain:
                best_gain = gain
                best_feat = f
                best_thr = thr

    if best_feat is None:
        return None, 0.0, 0.0, list(idxs), []
    left_idxs = [i for i in idxs if x_rows[i][best_feat] <= best_thr]
    right_idxs = [i for i in idxs if x_rows[i][best_feat] > best_thr]
    return best_feat, best_thr, best_gain, left_idxs, right_idxs


def _leaf_weight(
    idxs: Sequence[int],
    grads: Sequence[float],
    hess: Sequence[float],
    reg_lambda: float,
) -> float:
    if not idxs:
        return 0.0
    g = sum(grads[i] for i in idxs)
    h = sum(hess[i] for i in idxs)
    val = -g / (h + reg_lambda)
    return max(-3.0, min(3.0, val))


def fit_additive_depth2_stumps(
    x_rows: Sequence[Sequence[float]],
    y_rows: Sequence[int],
    base_logits: Sequence[float],
    *,
    n_trees: int = 16,
    learning_rate: float = 0.15,
    reg_lambda: float = 3.0,
    min_child_hess: float = 1.0,
) -> tuple[Depth2Tree, ...]:
    """Fit deterministic depth-2 additive boosted stumps on residual log-loss."""
    n = len(x_rows)
    if n < 8 or n_trees <= 0:
        return ()
    cur_logits = list(base_logits)
    all_idxs = list(range(n))
    trees: list[Depth2Tree] = []

    for _ in range(n_trees):
        grads = []
        hess = []
        for z, y in zip(cur_logits, y_rows, strict=True):
            p = _sigmoid(z)
            grads.append(p - float(y))
            hess.append(max(p * (1.0 - p), 1e-6))

        rf, rthr, rgain, l_idxs, r_idxs = _best_split(
            all_idxs,
            x_rows,
            grads,
            hess,
            reg_lambda=reg_lambda,
            min_child_hess=min_child_hess,
        )
        if rf is None:
            break

        lf, lthr, lgain, ll_idxs, lr_idxs = _best_split(
            l_idxs,
            x_rows,
            grads,
            hess,
            reg_lambda=reg_lambda,
            min_child_hess=min_child_hess,
        )
        if lf is None:
            ll_val = lr_val = learning_rate * _leaf_weight(
                l_idxs, grads, hess, reg_lambda
            )
        else:
            ll_val = learning_rate * _leaf_weight(ll_idxs, grads, hess, reg_lambda)
            lr_val = learning_rate * _leaf_weight(lr_idxs, grads, hess, reg_lambda)

        rf2, rthr2, rgain2, rl_idxs, rr_idxs = _best_split(
            r_idxs,
            x_rows,
            grads,
            hess,
            reg_lambda=reg_lambda,
            min_child_hess=min_child_hess,
        )
        if rf2 is None:
            rl_val = rr_val = learning_rate * _leaf_weight(
                r_idxs, grads, hess, reg_lambda
            )
        else:
            rl_val = learning_rate * _leaf_weight(rl_idxs, grads, hess, reg_lambda)
            rr_val = learning_rate * _leaf_weight(rr_idxs, grads, hess, reg_lambda)

        tree = Depth2Tree(
            root_feature=rf,
            root_threshold=rthr,
            left_feature=lf,
            left_threshold=lthr,
            left_left_val=ll_val,
            left_right_val=lr_val,
            right_feature=rf2,
            right_threshold=rthr2,
            right_left_val=rl_val,
            right_right_val=rr_val,
            gain=rgain + lgain + rgain2,
        )
        trees.append(tree)
        for i in range(n):
            cur_logits[i] += tree.predict(x_rows[i])

    return tuple(trees)


@dataclass(frozen=True, slots=True)
class InterpretableDecisionModel:
    """Combined L2 Logistic + depth-2 additive gradient-boosted stumps + Temperature Scaling."""

    feature_names: tuple[str, ...]
    logistic: L2LogisticModel
    boosted_trees: tuple[Depth2Tree, ...]
    temperature: float
    model_version: str = "er-cascade-decision@v1"

    def predict_logit(self, features: Sequence[float]) -> float:
        z = self.logistic.predict_logit(features)
        for tree in self.boosted_trees:
            z += tree.predict(features)
        return z

    def predict_proba(self, features: Sequence[float]) -> float:
        return _sigmoid(self.predict_logit(features) / self.temperature)

    def to_dict(self) -> dict[str, Any]:
        tree_gain_by_feature: Counter[str] = Counter()
        for tree in self.boosted_trees:
            tree_gain_by_feature[self.feature_names[tree.root_feature]] += tree.gain
        return {
            "model_version": self.model_version,
            "feature_names": list(self.feature_names),
            "temperature": round(self.temperature, 10),
            "logistic": self.logistic.to_dict(),
            "boosted_trees": [
                t.to_dict(self.feature_names) for t in self.boosted_trees
            ],
            "tree_gain_by_feature": {
                k: round(v, 8) for k, v in sorted(tree_gain_by_feature.items())
            },
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> InterpretableDecisionModel:
        fnames = tuple(str(x) for x in payload["feature_names"])
        fidx = {name: i for i, name in enumerate(fnames)}
        return cls(
            feature_names=fnames,
            logistic=L2LogisticModel.from_dict(payload["logistic"]),
            boosted_trees=tuple(
                Depth2Tree.from_dict(t, fidx) for t in payload["boosted_trees"]
            ),
            temperature=float(payload["temperature"]),
            model_version=str(payload.get("model_version") or "er-cascade-decision@v1"),
        )


# ---------------------------------------------------------------------------
# Temperature Scaling (arXiv:2509.19557v2) & 15-Bin Adaptive ECE
# ---------------------------------------------------------------------------


def fit_temperature_scaling(
    oof_logits: Sequence[float],
    labels: Sequence[int],
    *,
    t_min: float = TEMP_MIN,
    t_max: float = TEMP_MAX,
) -> float:
    """Find optimal scalar temperature ``T in [t_min, t_max]`` minimizing binary NLL.

    Uses log-space grid scan + golden-section search to 1e-9 precision.
    """
    if len(oof_logits) != len(labels) or not oof_logits:
        raise ValueError("oof_logits and labels must be non-empty and equal length")
    lo_log = math.log(t_min)
    hi_log = math.log(t_max)
    # Coarse 120-point scan in log-space to bracket the global minimum tightly.
    n_grid = 120
    grid = [lo_log + (hi_log - lo_log) * (i / float(n_grid)) for i in range(n_grid + 1)]
    losses = [_binary_nll(oof_logits, labels, math.exp(g)) for g in grid]
    best_idx = min(range(len(losses)), key=lambda i: losses[i])
    a = grid[max(0, best_idx - 1)]
    b = grid[min(n_grid, best_idx + 1)]

    # Golden-section refinement on [a, b].
    phi = (math.sqrt(5.0) - 1.0) / 2.0
    c = b - phi * (b - a)
    d = a + phi * (b - a)
    fc = _binary_nll(oof_logits, labels, math.exp(c))
    fd = _binary_nll(oof_logits, labels, math.exp(d))
    for _ in range(60):
        if abs(b - a) < 1e-9:
            break
        if fc < fd:
            b, d, fd = d, c, fc
            c = b - phi * (b - a)
            fc = _binary_nll(oof_logits, labels, math.exp(c))
        else:
            a, c, fc = c, d, fd
            d = a + phi * (b - a)
            fd = _binary_nll(oof_logits, labels, math.exp(d))
    best_t = math.exp(0.5 * (a + b))
    return min(t_max, max(t_min, best_t))


@dataclass(frozen=True, slots=True)
class CalibrationBin:
    """One equal-mass adaptive ECE calibration bin."""

    bin_index: int
    count: int
    mean_prob: float
    empirical_acc: float
    abs_gap: float


@dataclass(frozen=True, slots=True)
class CalibrationMetrics:
    """Held-out calibration diagnostics (15-bin adaptive ECE, NLL, Brier)."""

    n_samples: int
    n_bins: int
    ece: float
    nll_uncalibrated: float
    nll_calibrated: float
    brier_calibrated: float
    bins: tuple[CalibrationBin, ...]


def compute_adaptive_ece(
    probs: Sequence[float],
    labels: Sequence[int],
    *,
    n_bins: int = DEFAULT_ECE_BINS,
) -> tuple[float, tuple[CalibrationBin, ...]]:
    """Compute equal-mass (quantile) adaptive Expected Calibration Error across ``n_bins`` bins."""
    n = len(probs)
    if n == 0 or len(labels) != n:
        raise ValueError("probs and labels must be non-empty and equal length")
    effective_bins = max(1, min(n_bins, n))
    order = sorted(range(n), key=lambda i: (probs[i], i))
    bins: list[CalibrationBin] = []
    ece = 0.0
    for b in range(effective_bins):
        start = (b * n) // effective_bins
        end = ((b + 1) * n) // effective_bins
        if end <= start:
            continue
        slice_idxs = order[start:end]
        cnt = len(slice_idxs)
        mean_p = sum(probs[i] for i in slice_idxs) / float(cnt)
        emp_acc = sum(labels[i] for i in slice_idxs) / float(cnt)
        gap = abs(emp_acc - mean_p)
        ece += (cnt / float(n)) * gap
        bins.append(
            CalibrationBin(
                bin_index=b,
                count=cnt,
                mean_prob=mean_p,
                empirical_acc=emp_acc,
                abs_gap=gap,
            )
        )
    return ece, tuple(bins)


# ---------------------------------------------------------------------------
# Stage 3 Training, Calibration & Digest-Pinned Artifact Verification
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Stage3Config:
    """Configuration for Stage 3 interpretable decision model & temperature scaling."""

    n_splits: int = 5
    l2_reg: float = 1.0
    n_boosted_trees: int = 16
    learning_rate: float = 0.15
    tree_reg_lambda: float = 3.0
    max_ece: float = DEFAULT_MAX_ECE
    n_ece_bins: int = DEFAULT_ECE_BINS
    strict_gate: bool = True


@dataclass(frozen=True, slots=True)
class CalibrationArtifact:
    """Serialized, digest-pinned Stage 3 model + held-out calibration metrics."""

    model: InterpretableDecisionModel
    metrics: CalibrationMetrics
    quarantine_report: QuarantineReport
    fold_assignments: tuple[int, ...]
    oof_logits: tuple[float, ...]
    oof_calibrated_probs: tuple[float, ...]
    oof_labels: tuple[int, ...]
    max_ece_threshold: float
    gate_passed: bool
    artifact_sha256: str

    def canonical_payload(self) -> dict[str, Any]:
        return {
            "schema": "er_cascade_calibration.v1",
            "model": self.model.to_dict(),
            "metrics": {
                "n_samples": self.metrics.n_samples,
                "n_bins": self.metrics.n_bins,
                "ece": round(self.metrics.ece, 10),
                "nll_uncalibrated": round(self.metrics.nll_uncalibrated, 10),
                "nll_calibrated": round(self.metrics.nll_calibrated, 10),
                "brier_calibrated": round(self.metrics.brier_calibrated, 10),
            },
            "quarantine_report": {
                "input_count": self.quarantine_report.input_count,
                "admitted_count": self.quarantine_report.admitted_count,
                "dropped_challenge_entity": self.quarantine_report.dropped_challenge_entity,
                "dropped_corpfam": self.quarantine_report.dropped_corpfam,
                "dropped_seed_fixture": self.quarantine_report.dropped_seed_fixture,
                "dropped_circular_audit": self.quarantine_report.dropped_circular_audit,
                "dropped_retracted": self.quarantine_report.dropped_retracted,
            },
            "max_ece_threshold": self.max_ece_threshold,
            "gate_passed": self.gate_passed,
        }

    def recompute_sha256(self) -> str:
        raw = json.dumps(
            self.canonical_payload(),
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        return sha256(raw).hexdigest()


def verify_calibration_artifact(
    artifact: CalibrationArtifact, *, max_ece: float = DEFAULT_MAX_ECE
) -> None:
    """Verify integrity digest, finite metrics/temperature, and hard ``ECE <= 0.03`` gate."""
    if (
        isinstance(max_ece, bool)
        or not isinstance(max_ece, (int, float))
        or not math.isfinite(float(max_ece))
        or float(max_ece) < 0.0
    ):
        raise CalibrationGateError(
            ece=artifact.metrics.ece,
            threshold=DEFAULT_MAX_ECE,
            message=f"Invalid max_ece threshold: {max_ece!r}",
        )
    if (
        isinstance(artifact.metrics.n_samples, bool)
        or not isinstance(artifact.metrics.n_samples, int)
        or artifact.metrics.n_samples <= 0
    ):
        raise CalibrationGateError(
            ece=artifact.metrics.ece,
            threshold=max_ece,
            message=f"Stage 3 calibration artifact has invalid n_samples={artifact.metrics.n_samples!r}",
        )
    if (
        isinstance(artifact.metrics.ece, bool)
        or not isinstance(artifact.metrics.ece, (int, float))
        or not math.isfinite(float(artifact.metrics.ece))
        or float(artifact.metrics.ece) < 0.0
    ):
        raise CalibrationGateError(
            ece=float("nan"),
            threshold=max_ece,
            message=f"Stage 3 calibration artifact has non-finite or negative ECE={artifact.metrics.ece!r}",
        )
    if (
        isinstance(artifact.model.temperature, bool)
        or not isinstance(artifact.model.temperature, (int, float))
        or not math.isfinite(float(artifact.model.temperature))
        or not (TEMP_MIN <= float(artifact.model.temperature) <= TEMP_MAX)
    ):
        raise CalibrationGateError(
            ece=artifact.metrics.ece,
            threshold=max_ece,
            message=(
                f"Stage 3 calibration artifact temperature={artifact.model.temperature!r} "
                f"outside valid finite range [{TEMP_MIN}, {TEMP_MAX}]"
            ),
        )
    for mname, mval in (
        ("nll_uncalibrated", artifact.metrics.nll_uncalibrated),
        ("nll_calibrated", artifact.metrics.nll_calibrated),
        ("brier_calibrated", artifact.metrics.brier_calibrated),
    ):
        if (
            isinstance(mval, bool)
            or not isinstance(mval, (int, float))
            or not math.isfinite(float(mval))
        ):
            raise CalibrationGateError(
                ece=artifact.metrics.ece,
                threshold=max_ece,
                message=f"Stage 3 calibration artifact has non-finite {mname}={mval!r}",
            )
    try:
        expected_sha = artifact.recompute_sha256()
    except ValueError as exc:
        raise CalibrationGateError(
            ece=artifact.metrics.ece,
            threshold=max_ece,
            message=f"Stage 3 calibration artifact contains non-finite JSON values: {exc}",
        ) from exc
    if artifact.artifact_sha256 != expected_sha:
        raise CalibrationGateError(
            ece=artifact.metrics.ece,
            threshold=max_ece,
            message=(
                f"Stage 3 calibration artifact SHA-256 mismatch "
                f"(recorded={artifact.artifact_sha256[:12]}, recomputed={expected_sha[:12]})"
            ),
        )
    if not artifact.gate_passed or float(artifact.metrics.ece) > float(max_ece):
        raise CalibrationGateError(
            ece=float(artifact.metrics.ece), threshold=float(max_ece)
        )


def train_and_calibrate_stage3(
    examples: Sequence[LabeledPairExample],
    *,
    challenge_path: Path | None = None,
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    config: Stage3Config | None = None,
) -> CalibrationArtifact:
    """Run leakage quarantine, 5-fold GroupKFold, temperature scaling, and ``ECE <= 0.03`` gate."""
    cfg = Stage3Config() if config is None else config

    admitted, q_report = quarantine_training_examples(
        examples,
        challenge_path=challenge_path,
        parent_subsidiary_pairs=parent_subsidiary_pairs,
    )
    if len(admitted) < cfg.n_splits:
        raise ValueError(
            f"Only {len(admitted)} quarantined training example(s) remain; need >= {cfg.n_splits}"
        )

    folds = stratified_group_kfold(admitted, n_splits=cfg.n_splits)
    x_all = [list(ex.features) for ex in admitted]
    y_all = [int(ex.label) for ex in admitted]

    # Collect strictly out-of-fold raw logits (zero entity leakage across folds).
    oof_logits = [0.0] * len(admitted)
    for val_fold in range(cfg.n_splits):
        tr_idxs = [i for i, f in enumerate(folds) if f != val_fold]
        va_idxs = [i for i, f in enumerate(folds) if f == val_fold]
        x_tr = [x_all[i] for i in tr_idxs]
        y_tr = [y_all[i] for i in tr_idxs]

        lr_fold = fit_l2_logistic(
            x_tr, y_tr, feature_names=FEATURE_NAMES, l2_reg=cfg.l2_reg
        )
        tr_base = [lr_fold.predict_logit(row) for row in x_tr]
        trees_fold = fit_additive_depth2_stumps(
            x_tr,
            y_tr,
            tr_base,
            n_trees=cfg.n_boosted_trees,
            learning_rate=cfg.learning_rate,
            reg_lambda=cfg.tree_reg_lambda,
        )
        for i in va_idxs:
            z = lr_fold.predict_logit(x_all[i])
            for tree in trees_fold:
                z += tree.predict(x_all[i])
            oof_logits[i] = z

    # Cross-fitted temperature scaling for genuinely held-out OOF ECE evaluation:
    # fold f's temperature is fit strictly on the other (k - 1) folds' OOF logits.
    oof_cal_probs = [0.0] * len(admitted)
    for val_fold in range(cfg.n_splits):
        cal_idxs = [i for i, f in enumerate(folds) if f != val_fold]
        va_idxs = [i for i, f in enumerate(folds) if f == val_fold]
        t_fold = fit_temperature_scaling(
            [oof_logits[i] for i in cal_idxs],
            [y_all[i] for i in cal_idxs],
        )
        for i in va_idxs:
            oof_cal_probs[i] = _sigmoid(oof_logits[i] / t_fold)

    # Fit final scalar temperature on all out-of-fold logits & fit final model on all admitted pairs.
    final_temp = fit_temperature_scaling(oof_logits, y_all)
    final_lr = fit_l2_logistic(
        x_all, y_all, feature_names=FEATURE_NAMES, l2_reg=cfg.l2_reg
    )
    final_base = [final_lr.predict_logit(row) for row in x_all]
    final_trees = fit_additive_depth2_stumps(
        x_all,
        y_all,
        final_base,
        n_trees=cfg.n_boosted_trees,
        learning_rate=cfg.learning_rate,
        reg_lambda=cfg.tree_reg_lambda,
    )
    model = InterpretableDecisionModel(
        feature_names=FEATURE_NAMES,
        logistic=final_lr,
        boosted_trees=final_trees,
        temperature=final_temp,
    )

    ece, bins = compute_adaptive_ece(oof_cal_probs, y_all, n_bins=cfg.n_ece_bins)
    nll_raw = _binary_nll(oof_logits, y_all, temperature=1.0)
    nll_cal = -sum(
        y * math.log(max(p, 1e-15)) + (1 - y) * math.log(max(1.0 - p, 1e-15))
        for p, y in zip(oof_cal_probs, y_all, strict=True)
    ) / float(len(y_all))
    brier_cal = sum(
        (p - float(y)) ** 2 for p, y in zip(oof_cal_probs, y_all, strict=True)
    ) / float(len(y_all))

    metrics = CalibrationMetrics(
        n_samples=len(y_all),
        n_bins=len(bins),
        ece=ece,
        nll_uncalibrated=nll_raw,
        nll_calibrated=nll_cal,
        brier_calibrated=brier_cal,
        bins=bins,
    )
    gate_passed = math.isfinite(ece) and 0.0 <= ece <= cfg.max_ece

    placeholder = CalibrationArtifact(
        model=model,
        metrics=metrics,
        quarantine_report=q_report,
        fold_assignments=tuple(folds),
        oof_logits=tuple(oof_logits),
        oof_calibrated_probs=tuple(oof_cal_probs),
        oof_labels=tuple(y_all),
        max_ece_threshold=cfg.max_ece,
        gate_passed=gate_passed,
        artifact_sha256="",
    )
    digest = placeholder.recompute_sha256()
    artifact = CalibrationArtifact(
        model=placeholder.model,
        metrics=placeholder.metrics,
        quarantine_report=placeholder.quarantine_report,
        fold_assignments=placeholder.fold_assignments,
        oof_logits=placeholder.oof_logits,
        oof_calibrated_probs=placeholder.oof_calibrated_probs,
        oof_labels=placeholder.oof_labels,
        max_ece_threshold=placeholder.max_ece_threshold,
        gate_passed=placeholder.gate_passed,
        artifact_sha256=digest,
    )
    if cfg.strict_gate and not gate_passed:
        raise CalibrationGateError(ece=ece, threshold=cfg.max_ece)
    return artifact


__all__ = [
    "CIRCULAR_AUDIT_MARKERS",
    "DEFAULT_ECE_BINS",
    "DEFAULT_MAX_ECE",
    "TEMP_MAX",
    "TEMP_MIN",
    "CalibrationArtifact",
    "CalibrationBin",
    "CalibrationGateError",
    "CalibrationMetrics",
    "ChallengeQuarantineIndex",
    "Depth2Tree",
    "InterpretableDecisionModel",
    "L2LogisticModel",
    "LabeledPairExample",
    "QuarantineReport",
    "Stage3Config",
    "compute_adaptive_ece",
    "default_challenge_jsonl_path",
    "fit_additive_depth2_stumps",
    "fit_l2_logistic",
    "fit_temperature_scaling",
    "load_challenge_quarantine",
    "quarantine_training_examples",
    "stratified_group_kfold",
    "train_and_calibrate_stage3",
    "verify_calibration_artifact",
]
