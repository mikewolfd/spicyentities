"""The people-precision release gate (ss-scgs; ss-i77f; owner ruling 2026-12-05, OWNER-BATCH "Bound gate: WIRE").

The build refuses a release whose people merge-bearing precision has a one-sided 95% lower bound below 0.99, the
only constant here. The bound is recomputed on every build from the pinned estimate artifact (`est-v3`,
EST/estimate-v3.json) plus pinned post-estimate audit evidence (`wit-audit-20` for the 3,370 ratified witness links;
`voteview-r2-diff` for the 1-row Voteview R2 addition), checked against the actual release's active positive
merge-bearing person judgements (ss-i77f / blind review F4):
- Each label input `est-v3` names must be the pinned bytes (`est-labels-*`), and `est-v3`'s own reported bound must
  recompute identically, or the gate refuses.
- Every active positive merge-bearing person judgement stratum in the release (excluding constructed `seed-fixture@*`
  and individual `owner:adjudication` E4 human verdicts; `owner:rule-ratification@...` is NOT exempted) MUST be
  covered by the estimate + pinned audit supplements and MUST NOT exceed its audited frame `N_h`, or the gate refuses.
- The pooled stratified lower bound is computed over the release's actual stratum counts using the established method
  (EST/estimate_v3.py `weighted`): pooled stratified point over strata with labels (W_h = N_h/N), design (Kish)
  effective size n_eff = 1/sum W_h^2 (1 - n_h/N_h)/n_h over non-census strata, capped at sum n_h, and the
  Clopper-Pearson bound beta.ppf(0.05, x, n_eff - x + 1) at x = point * n_eff. The Monte Carlo per-stratum Jeffreys
  cross-check is report-only (owner ruling 2026-12-05): never the gate.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from typing import Any

from spicyentities.bundles import Pins, load_pins

THRESHOLD = 0.99  # owner ruling 2026-12-05: people merge-bearing one-sided 95% lower bound >= 99%
ALPHA = 0.05  # one-sided 95% (owner B5)
GATE_CLASS = "people_merge_bearing"
GATE_SCENARIO = "primary"  # the estimate's primary scenario: owner adjudications counted by their verdicts
ESTIMATE_PIN = "est-v3"
WITNESS_AUDIT_PIN = "wit-audit-20"
VOTEVIEW_R2_DIFF_PIN = "voteview-r2-diff"
WITNESS_STRATUM = "person:ct_witness_appearance~lda_lobbyist@spicy-regs-person-identity-review@1"
VOTEVIEW_R2_STRATUM = "person:bioguide~icpsr@voteview@2026-12-06"
# Individual E4 human adjudications (Heffernan, Bartlett) are per-pair owner verdicts, not automated/rule strata.
# Rule ratifications (`owner:rule-ratification@...`) are NOT exempted: they cover bulk rule output and must be audited.
OWNER_ADJUDICATION_ACTOR = "owner:adjudication"
# Systems that attach only as biographical/reference attributes on a bioguide legislator under the estimated
# attribute methods (`people_attribute`, pooled N_h = 57,762 in est-v1/est-v3). Fail-closed: any other person
# system pair or method is treated as merge-bearing and refused unless covered by the precision estimate.
ATTRIBUTE_ONLY_PERSON_SYSTEMS: frozenset[str] = frozenset({
    "ballotpedia", "cspan", "google_entity_id", "govtrack", "house_history",
    "lis", "maplight", "opensecrets", "pictorial", "thomas", "votesmart", "wikipedia",
})
ESTIMATED_ATTRIBUTE_METHODS: frozenset[str] = frozenset({
    "upstream-crosswalk@feb08e19f01fbdb257645874b700e6f5ed24ccec",
    "wikidata@2026-12-04",
})
# The estimate's label inputs (its `inputs` block) -> the pins that must carry those exact bytes.
LABEL_PINS: Mapping[tuple[str, ...], str] = {
    ("labels_A",): "est-labels-a", ("labels_B",): "est-labels-b",
    ("b2_topup", "labels_A"): "est-b2-labels-a", ("b2_topup", "labels_B"): "est-b2-labels-b",
}
DESCRIPTION = (f"People merge-bearing precision: the pooled stratified one-sided {1 - ALPHA:.0%} Clopper-Pearson "
               f"lower bound (design effective size), recomputed from the pinned estimate, labels and post-estimate "
               f"audit evidence over every active merge-bearing person stratum in the release, must be at least "
               f"{THRESHOLD}. The Monte Carlo cross-check is report-only (owner ruling 2026-12-05).")


def _betacf(a: float, b: float, x: float) -> float:
    """Continued fraction of the regularized incomplete beta (modified Lentz)."""
    tiny, eps = 1e-300, 3e-16
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c, d = 1.0, 1.0 - qab * x / qap
    d = 1.0 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 10_000):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d, c = 1.0 + aa * d, 1.0 + aa / c
        d, c = 1.0 / (d if abs(d) > tiny else tiny), (c if abs(c) > tiny else tiny)
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d, c = 1.0 + aa * d, 1.0 + aa / c
        d, c = 1.0 / (d if abs(d) > tiny else tiny), (c if abs(c) > tiny else tiny)
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            return h
    raise ArithmeticError(f"incomplete beta did not converge for a={a}, b={b}, x={x}")


def beta_cdf(x: float, a: float, b: float) -> float:
    """The regularized incomplete beta I_x(a, b): the Beta(a, b) distribution function."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    front = math.exp(math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x))
    if x < (a + 1.0) / (a + b + 2.0):
        return front * _betacf(a, b, x) / a
    return 1.0 - front * _betacf(b, a, 1.0 - x) / b


def beta_ppf(q: float, a: float, b: float) -> float:
    """The Beta(a, b) quantile at q, by bisection on the distribution function (monotone; 200 halvings)."""
    lo, hi = 0.0, 1.0
    for _ in range(200):
        mid = (lo + hi) / 2
        if beta_cdf(mid, a, b) < q:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def pooled_lower(strata: Sequence[Mapping[str, Any]]) -> dict[str, float]:
    """The estimate's pooled stratified point, design effective size and one-sided lower bound over strata rows
    (N_h, census, n, successes); strata with no labels are dropped (EST/estimate_v3.py `weighted`)."""
    used = [s for s in strata if s["n"] > 0 and s["N_h"] > 0]
    if not used:
        raise ValueError("Precision gate: no labeled non-empty strata to bound")
    total = sum(s["N_h"] for s in used)
    weights = [s["N_h"] / total for s in used]
    point = sum(w * s["successes"] / s["n"] for w, s in zip(weights, used, strict=True))
    kish = sum(w * w * (1 - s["n"] / s["N_h"]) / s["n"] for w, s in zip(weights, used, strict=True)
               if not (s["census"] or s["n"] >= s["N_h"]))
    n = sum(s["n"] for s in used)
    if kish == 0:
        return {"point": point, "n": n, "n_eff": float("nan"), "one_sided_lower": point}
    n_eff = min(1 / kish, n)
    x = point * n_eff
    return {"point": point, "n": n, "n_eff": n_eff,
            "one_sided_lower": 0.0 if x <= 0 else beta_ppf(ALPHA, x, n_eff - x + 1)}


def _is_estimated_person_attribute(left: str, right: str, method: str) -> bool:
    if method not in ESTIMATED_ATTRIBUTE_METHODS:
        return False
    if left == "bioguide" and right in ATTRIBUTE_ONLY_PERSON_SYSTEMS:
        return True
    return right == "bioguide" and left in ATTRIBUTE_ONLY_PERSON_SYSTEMS


def person_merge_bearing_counts(judgements: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    """Count active (unretracted) positive merge-bearing person judgements by stratum key
    `person:<left>~<right>@<method_version>`.

    Excludes constructed `seed-fixture@*` rows, individual E4 human adjudications (`actor == 'owner:adjudication'`),
    and the estimated `people_attribute` systems. Everything else — including `owner:rule-ratification@...` witness
    links and any new person system pair or method — is counted and must be covered by the precision gate."""
    counts: Counter[str] = Counter()
    for row in judgements:
        if row.get("entity_kind") != "person" or row.get("judgement") != "positive" or row.get("retracted_at") is not None:
            continue
        method = row["method_version"]
        if method.startswith("seed-fixture@") or row.get("actor") == OWNER_ADJUDICATION_ACTOR:
            continue
        left, right = sorted((row["left_source_system"], row["right_source_system"]))
        if _is_estimated_person_attribute(left, right, method):
            continue
        counts[f"person:{left}~{right}@{method}"] += 1
    return dict(sorted(counts.items()))


@dataclass(frozen=True, slots=True)
class PostEstimateAuditEntry:
    """One digest-pinned post-estimate audit stratum folded into the people precision gate."""

    stratum: str
    evidence_pin: str
    N_h: int
    n: int
    successes: int
    census: bool = False
    optional: bool = False
    expected_sha256: str | None = None
    validator: Callable[[bytes], None] | None = None

    def __post_init__(self) -> None:
        if self.N_h < 1:
            raise ValueError(f"PostEstimateAuditEntry({self.stratum!r}): N_h must be >= 1, got {self.N_h}")
        if self.n < 1 or self.n > self.N_h:
            raise ValueError(f"PostEstimateAuditEntry({self.stratum!r}): n={self.n} must be in [1, {self.N_h}]")
        if self.successes < 0 or self.successes > self.n:
            raise ValueError(
                f"PostEstimateAuditEntry({self.stratum!r}): successes={self.successes} must be in [0, {self.n}]"
            )


@dataclass(frozen=True, slots=True)
class ProposedStratum:
    """A candidate new stratum to simulate or size against the pooled Clopper-Pearson lower bound."""

    stratum_id: str
    N_h: int
    expected_errors: int = 0
    n_h: int | None = None
    census: bool = False

    def __post_init__(self) -> None:
        if self.N_h < 1:
            raise ValueError(f"ProposedStratum({self.stratum_id!r}): N_h must be >= 1, got {self.N_h}")
        if self.expected_errors < 0:
            raise ValueError(
                f"ProposedStratum({self.stratum_id!r}): expected_errors must be >= 0, got {self.expected_errors}"
            )
        if self.n_h is not None and (self.n_h < 1 or self.n_h > self.N_h):
            raise ValueError(
                f"ProposedStratum({self.stratum_id!r}): n_h={self.n_h} must be in [1, {self.N_h}]"
            )


def _validate_witness_audit_20(raw: bytes) -> None:
    audit_text = raw.decode("utf-8")
    if ("person-identity-review/1" not in audit_text
            or "**3,370**" not in audit_text
            or "**20 / 20 SAME. Zero different, zero unsure.**" not in audit_text):
        raise ValueError(f"Precision gate: pinned {WITNESS_AUDIT_PIN} does not record the 20/20 SAME audit of 3,370 "
                         "person-identity-review/1 pairs")


def _validate_voteview_r2_diff(raw: bytes) -> None:
    diff = json.loads(raw)
    new_icpsrs = diff.get("new_distinct_icpsr", 0) - diff.get("old_distinct_icpsr", 0)
    tedford = any(r.get("bioguide_id") == "T000493" and r.get("icpsr") == "22573" for r in diff.get("added", ()))
    if (diff.get("identity_field_changes_count") != 0 or diff.get("bioguide_icpsr_remaps") != {}
            or diff.get("removed_count") != 0 or new_icpsrs != 1 or not tedford):
        raise ValueError(f"Precision gate: pinned {VOTEVIEW_R2_DIFF_PIN} does not match the 1-row Voteview R2 "
                         "identity delta (T000493 <-> 22573, zero remaps or identity changes)")


def make_json_audit_validator(
    *,
    stratum: str,
    N_h: int,
    n: int,
    successes: int,
    census: bool = False,
) -> Callable[[bytes], None]:
    """Return a byte validator for structured JSON blind-audit artifacts (Waves 2/3/4)."""

    def _validate(raw: bytes) -> None:
        try:
            payload = json.loads(raw)
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"Precision gate: audit artifact for {stratum!r} is not valid JSON") from exc
        if not isinstance(payload, Mapping):
            raise ValueError(f"Precision gate: audit artifact for {stratum!r} must be a JSON object")
        expected = {"stratum": stratum, "N_h": N_h, "n": n, "successes": successes, "census": census}
        actual = {
            "stratum": payload.get("stratum"),
            "N_h": payload.get("N_h"),
            "n": payload.get("n"),
            "successes": payload.get("successes"),
            "census": bool(payload.get("census", False)),
        }
        if actual != expected:
            raise ValueError(
                f"Precision gate: pinned JSON audit for {stratum!r} disagrees with registry "
                f"(expected {expected}, got {actual})"
            )
        if "errors" in payload and payload["errors"] != n - successes:
            raise ValueError(
                f"Precision gate: pinned JSON audit for {stratum!r} has inconsistent errors={payload['errors']} "
                f"vs n - successes={n - successes}"
            )

    return _validate


# Explicit, digest-pinned registry of post-estimate audit strata folded on top of `est-v3`.
# Wave 2/3/4 blind audits register new PostEstimateAuditEntry rows here (with expected_sha256 + validator).
POST_ESTIMATE_AUDIT_REGISTRY: tuple[PostEstimateAuditEntry, ...] = (
    PostEstimateAuditEntry(
        stratum=WITNESS_STRATUM,
        evidence_pin=WITNESS_AUDIT_PIN,
        N_h=3370,
        n=20,
        successes=20,
        census=False,
        optional=False,
        validator=_validate_witness_audit_20,
    ),
    PostEstimateAuditEntry(
        stratum=VOTEVIEW_R2_STRATUM,
        evidence_pin=VOTEVIEW_R2_DIFF_PIN,
        N_h=1,
        n=1,
        successes=1,
        census=True,
        optional=True,
        validator=_validate_voteview_r2_diff,
    ),
)


def _post_estimate_strata(
    pins: Pins,
    *,
    registry: Sequence[PostEstimateAuditEntry] = POST_ESTIMATE_AUDIT_REGISTRY,
) -> dict[str, dict[str, Any]]:
    """Audited people merge-bearing strata landed after `est-v3`, each backed by its digest-pinned evidence file."""
    out: dict[str, dict[str, Any]] = {}
    for entry in registry:
        if entry.stratum in out:
            raise ValueError(f"Precision gate: duplicate post-estimate audit registry stratum {entry.stratum!r}")
        if entry.optional and entry.evidence_pin not in pins:
            continue
        raw = pins.bytes(entry.evidence_pin)
        if entry.expected_sha256 is not None:
            pin_sha = pins[entry.evidence_pin].sha256
            raw_sha = sha256(raw).hexdigest()
            if pin_sha != entry.expected_sha256 or raw_sha != entry.expected_sha256:
                raise ValueError(
                    f"Precision gate: digest mismatch for post-estimate audit pin {entry.evidence_pin!r} "
                    f"(expected {entry.expected_sha256[:12]}, pin {pin_sha[:12]}, bytes {raw_sha[:12]})"
                )
        if entry.validator is not None:
            entry.validator(raw)
        out[entry.stratum] = {
            "N_h": entry.N_h,
            "census": entry.census,
            "n": entry.n,
            "successes": entry.successes,
            "evidence_pin": entry.evidence_pin,
        }
    return out


def _coerce_proposed(item: ProposedStratum | Mapping[str, Any] | tuple[Any, ...]) -> ProposedStratum:
    if isinstance(item, ProposedStratum):
        return item
    if isinstance(item, tuple):
        if len(item) == 3:
            stratum_id, n_frame, expected_errors = item
            return ProposedStratum(str(stratum_id), int(n_frame), int(expected_errors))
        if len(item) == 4:
            stratum_id, n_frame, expected_errors, n_sample = item
            return ProposedStratum(str(stratum_id), int(n_frame), int(expected_errors),
                                   None if n_sample is None else int(n_sample))
        raise ValueError(f"Expected 3- or 4-tuple for proposed stratum, got length {len(item)}")
    if isinstance(item, Mapping):
        stratum_id = str(item.get("stratum_id", item.get("stratum", "proposed")))
        n_frame = int(item["N_h"])
        raw_n = item.get("n_h", item.get("n"))
        n_sample = None if raw_n is None else int(raw_n)
        census = bool(item.get("census", False))
        if "expected_errors" in item:
            expected_errors = int(item["expected_errors"])
        elif "successes" in item and n_sample is not None:
            expected_errors = n_sample - int(item["successes"])
        else:
            expected_errors = 0
        return ProposedStratum(stratum_id, n_frame, expected_errors, n_sample, census)
    raise TypeError(f"Unsupported proposed stratum spec: {type(item).__name__}")


def _normalize_baseline_stratum(row: Mapping[str, Any]) -> dict[str, Any]:
    n_frame = int(row["N_h"])
    n_sample = int(row["n"])
    if "successes" in row:
        successes = int(row["successes"])
    elif "expected_errors" in row:
        successes = n_sample - int(row["expected_errors"])
    else:
        raise KeyError("Baseline stratum must carry 'successes' or 'expected_errors'")
    return {"N_h": n_frame, "census": bool(row.get("census", False)), "n": n_sample, "successes": successes}


def simulate_pooled_lower(
    baseline_strata: Sequence[Mapping[str, Any]],
    proposed_strata: Sequence[ProposedStratum | Mapping[str, Any] | tuple[Any, ...]] = (),
    *,
    threshold: float = THRESHOLD,
) -> dict[str, Any]:
    """Evaluate `pooled_lower()` over baseline strata plus concrete proposed strata.

    Each proposed stratum may be a `ProposedStratum`, a dict (`N_h`, `n_h`/`n`, `expected_errors`/`successes`),
    or a 4-tuple `(stratum_id, N_h, expected_errors, n_h)`.
    """
    combined = [_normalize_baseline_stratum(s) for s in baseline_strata]
    for raw in proposed_strata:
        spec = _coerce_proposed(raw)
        n_sample = spec.N_h if spec.census and spec.n_h is None else spec.n_h
        if n_sample is None:
            raise ValueError(f"Proposed stratum {spec.stratum_id!r} must specify n_h (or census=True) to simulate")
        if spec.expected_errors > n_sample:
            raise ValueError(
                f"Proposed stratum {spec.stratum_id!r} has expected_errors={spec.expected_errors} > n_h={n_sample}"
            )
        combined.append({
            "N_h": spec.N_h,
            "census": spec.census or n_sample >= spec.N_h,
            "n": n_sample,
            "successes": n_sample - spec.expected_errors,
        })
    got = pooled_lower(combined)
    return {
        **got,
        "threshold": threshold,
        "clears_threshold": got["one_sided_lower"] >= threshold,
        "strata": len(combined),
        "total_N": sum(s["N_h"] for s in combined),
    }


def _allocate_budget(
    specs: Sequence[ProposedStratum],
    lows: Sequence[int],
    highs: Sequence[int],
    total_budget: int,
) -> list[int]:
    """Kish-optimal proportional allocation (`n_h ∝ N_h`) of `total_budget` within `[lows, highs]`."""
    alloc = list(lows)
    remaining = total_budget - sum(alloc)
    if remaining <= 0:
        return alloc
    while remaining > 0:
        free = [i for i in range(len(specs)) if alloc[i] < highs[i]]
        if not free:
            break
        weight_sum = sum(specs[i].N_h for i in free)
        raw_shares = [(i, remaining * specs[i].N_h / weight_sum) for i in free]
        floors = {i: min(highs[i] - alloc[i], int(math.floor(share))) for i, share in raw_shares}
        added = sum(floors.values())
        for i, delta in floors.items():
            alloc[i] += delta
        remaining -= added
        if remaining == 0:
            break
        # Distribute integer rounding remainders deterministically by largest fractional part, then larger N_h.
        still_free = [
            (share - math.floor(share), specs[i].N_h, -i, i)
            for i, share in raw_shares
            if alloc[i] < highs[i]
        ]
        if not still_free:
            break
        still_free.sort(reverse=True)
        for _, _, _, idx in still_free[:remaining]:
            alloc[idx] += 1
            remaining -= 1
    return alloc


def plan_stratum_sample_size(
    baseline_strata: Sequence[Mapping[str, Any]],
    proposed: (
        ProposedStratum
        | Mapping[str, Any]
        | tuple[Any, ...]
        | Sequence[ProposedStratum | Mapping[str, Any] | tuple[Any, ...]]
    ),
    *,
    target_lower: float = THRESHOLD,
    min_n: int = 1,
    max_n: int | None = None,
) -> dict[str, Any]:
    """Compute the minimum blind-audit sample size `n_h` for proposed new strata to clear `target_lower`.

    Accepts a single proposed stratum (`ProposedStratum`, dict, or `(stratum_id, N_h, expected_errors)` tuple)
    or a sequence of proposed strata. Single-stratum planning finds the exact minimum integer `n_h` via binary
    search; multi-stratum planning allocates total budget proportionally to `N_h` (Kish-optimal for minimizing
    `sum W_h^2 / n_h`) and binary-searches the minimum total incremental sample size.
    """
    if not (0.0 < target_lower < 1.0):
        raise ValueError(f"target_lower must be in (0, 1), got {target_lower}")
    if min_n < 1:
        raise ValueError(f"min_n must be >= 1, got {min_n}")

    single_input = (
        isinstance(proposed, (ProposedStratum, Mapping))
        or (isinstance(proposed, tuple) and len(proposed) in (3, 4) and isinstance(proposed[0], str))
    )
    items = [_coerce_proposed(proposed)] if single_input else [_coerce_proposed(x) for x in proposed]
    if not items:
        raise ValueError("plan_stratum_sample_size requires at least one proposed stratum")

    base = [_normalize_baseline_stratum(s) for s in baseline_strata]
    fixed: list[ProposedStratum] = []
    unsized: list[ProposedStratum] = []
    for spec in items:
        if spec.n_h is not None or spec.census:
            fixed.append(spec)
        else:
            unsized.append(spec)

    fixed_rows = []
    for spec in fixed:
        n_val = spec.N_h if spec.n_h is None else spec.n_h
        if spec.expected_errors > n_val:
            raise ValueError(f"Fixed stratum {spec.stratum_id!r} has expected_errors={spec.expected_errors} > n_h={n_val}")
        fixed_rows.append({
            "N_h": spec.N_h,
            "census": spec.census or n_val >= spec.N_h,
            "n": n_val,
            "successes": n_val - spec.expected_errors,
        })

    if not unsized:
        sim = pooled_lower([*base, *fixed_rows])
        per = [
            {
                "stratum_id": spec.stratum_id,
                "N_h": spec.N_h,
                "n_h": spec.N_h if spec.n_h is None else spec.n_h,
                "expected_errors": spec.expected_errors,
                "successes": (spec.N_h if spec.n_h is None else spec.n_h) - spec.expected_errors,
                "census": spec.census or (spec.n_h is not None and spec.n_h >= spec.N_h),
            }
            for spec in fixed
        ]
        return {
            "feasible": sim["one_sided_lower"] >= target_lower,
            "target_lower": target_lower,
            "required_n": 0,
            "n_h": per[0]["n_h"] if len(per) == 1 else 0,
            "per_stratum": per,
            **sim,
            "total_N": sum(s["N_h"] for s in (*base, *fixed_rows)),
            "strata": len(base) + len(fixed_rows),
        }

    lows: list[int] = []
    highs: list[int] = []
    for spec in unsized:
        lo_i = max(min_n, spec.expected_errors + 1 if spec.expected_errors > 0 else 1)
        hi_i = spec.N_h if max_n is None else min(spec.N_h, max_n)
        if lo_i > hi_i:
            lo_i = hi_i
        lows.append(lo_i)
        highs.append(hi_i)

    def _eval_budget(budget: int) -> tuple[list[int], dict[str, float]]:
        alloc = _allocate_budget(unsized, lows, highs, budget)
        rows = [*base, *fixed_rows]
        for spec, n_val in zip(unsized, alloc, strict=True):
            successes = max(0, n_val - spec.expected_errors)
            rows.append({
                "N_h": spec.N_h,
                "census": n_val >= spec.N_h,
                "n": n_val,
                "successes": successes,
            })
        return alloc, pooled_lower(rows)

    lo_budget = sum(lows)
    hi_budget = sum(highs)
    hi_alloc, hi_res = _eval_budget(hi_budget)

    def _build_per_stratum(alloc: Sequence[int]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for spec in fixed:
            n_val = spec.N_h if spec.n_h is None else spec.n_h
            out.append({
                "stratum_id": spec.stratum_id,
                "N_h": spec.N_h,
                "n_h": n_val,
                "expected_errors": spec.expected_errors,
                "successes": n_val - spec.expected_errors,
                "census": spec.census or n_val >= spec.N_h,
            })
        for spec, n_val in zip(unsized, alloc, strict=True):
            out.append({
                "stratum_id": spec.stratum_id,
                "N_h": spec.N_h,
                "n_h": n_val,
                "expected_errors": spec.expected_errors,
                "successes": max(0, n_val - spec.expected_errors),
                "census": n_val >= spec.N_h,
            })
        return out

    total_n_frame = sum(s["N_h"] for s in base) + sum(spec.N_h for spec in items)
    if hi_res["one_sided_lower"] < target_lower:
        return {
            "feasible": False,
            "target_lower": target_lower,
            "required_n": None,
            "n_h": None,
            "per_stratum": _build_per_stratum(hi_alloc),
            **hi_res,
            "total_N": total_n_frame,
            "strata": len(base) + len(items),
        }

    left, right = lo_budget, hi_budget
    best_alloc, best_res = hi_alloc, hi_res
    while left <= right:
        mid = (left + right) // 2
        alloc, res = _eval_budget(mid)
        if res["one_sided_lower"] >= target_lower:
            best_alloc, best_res = alloc, res
            right = mid - 1
        else:
            left = mid + 1

    required_n = sum(best_alloc)
    return {
        "feasible": True,
        "target_lower": target_lower,
        "required_n": required_n,
        "n_h": best_alloc[0] if len(unsized) == 1 and not fixed else required_n,
        "per_stratum": _build_per_stratum(best_alloc),
        **best_res,
        "total_N": total_n_frame,
        "strata": len(base) + len(items),
    }


def precision_gate(
    pins: Pins | None = None,
    *,
    judgements: Sequence[Mapping[str, Any]] | None = None,
    post_estimate_registry: Sequence[PostEstimateAuditEntry] | None = None,
) -> dict[str, Any]:
    """Recompute the gate from the pins and (when supplied) the release's actual `linked/entity-judgements` rows.

    Refuses (`ValueError`) when:
    - a label input `est-v3` names is not the pinned bytes, or `est-v3`'s own reported bound fails to recompute;
    - a pinned post-estimate audit artifact (`wit-audit-20`, `voteview-r2-diff`, or any registered audit entry)
      fails digest or content verification;
    - the release contains any active merge-bearing person judgement stratum absent from the covered estimate;
    - any stratum in the release grew beyond its audited frame `N_h`;
    - the pooled one-sided 95% Clopper-Pearson lower bound is below `THRESHOLD` (0.99)."""
    pins = load_pins() if pins is None else pins
    estimate = json.loads(pins.bytes(ESTIMATE_PIN))
    for path, pin in LABEL_PINS.items():
        node: Any = estimate["inputs"]
        for key in path:
            node = node[key]
        if node["sha256"] != pins[pin].sha256:
            raise ValueError(f"Precision gate: the estimate's {'.'.join(path)} ({node['sha256'][:12]}) is not the "
                             f"pinned {pin} ({pins[pin].sha256[:12]})")
    base_strata = {s["stratum"]: {"N_h": s["N_h"], "census": s["census"], **s[GATE_SCENARIO]}
                   for s in estimate["binomial_inputs"]["per_stratum"] if s["class"] == GATE_CLASS}
    base_got = pooled_lower(list(base_strata.values()))
    reported = estimate["binomial_inputs"]["per_class"][GATE_CLASS][GATE_SCENARIO]["one_sided_lower"]
    if not math.isclose(base_got["one_sided_lower"], reported, abs_tol=1e-9):
        raise ValueError(f"Precision gate: recomputed bound {base_got['one_sided_lower']:.9f} differs from the "
                         f"estimate's reported {reported:.9f}")
    registry = POST_ESTIMATE_AUDIT_REGISTRY if post_estimate_registry is None else post_estimate_registry
    post = _post_estimate_strata(pins, registry=registry)
    if overlap := sorted(set(base_strata) & set(post)):
        raise ValueError(f"Precision gate: post-estimate strata overlap est-v3: {overlap}")
    covered = {**base_strata, **post}

    release_counts: dict[str, int] | None = None
    if judgements is not None:
        release_counts = person_merge_bearing_counts(judgements)
        if not release_counts:
            raise ValueError("Precision gate: release contains no people merge-bearing judgements")
        if uncovered := sorted(set(release_counts) - set(covered)):
            detail = ", ".join(f"{name} ({release_counts[name]} rows)" for name in uncovered)
            raise ValueError(f"Precision gate: release contains uncovered people merge-bearing strata not in the "
                             f"precision estimate: {detail}; re-estimate before releasing")
        if drifted := [(name, count, covered[name]["N_h"]) for name, count in sorted(release_counts.items())
                       if count > covered[name]["N_h"]]:
            detail = ", ".join(f"{name} (release {count} > audited N_h {frame_n})"
                               for name, count, frame_n in drifted)
            raise ValueError(f"Precision gate: release strata grew beyond the audited frame: {detail}; "
                             f"re-estimate before releasing")
        evaluated = [{**covered[name], "N_h": count} for name, count in sorted(release_counts.items())]
    else:
        evaluated = list(covered.values())

    got = pooled_lower(evaluated)
    result = {
        "class": GATE_CLASS, "scenario": GATE_SCENARIO, "threshold": THRESHOLD, **got,
        "strata": len(evaluated),
        "base_one_sided_lower": reported,
        "covered_strata": {name: {"N_h": s["N_h"], "n": s["n"], "successes": s["successes"], "census": s["census"]}
                           for name, s in sorted(covered.items())},
        "release_checked": release_counts is not None,
        **({"release_strata": release_counts, "release_rows": sum(release_counts.values())}
           if release_counts is not None else {}),
        "estimate_sha256": pins[ESTIMATE_PIN].sha256,
        "audit_pins": {pin: pins[pin].sha256 for pin in sorted({s["evidence_pin"] for s in post.values()})},
        "description": DESCRIPTION,
    }
    if got["one_sided_lower"] < THRESHOLD:
        raise ValueError(f"Precision gate: people merge-bearing one-sided 95% lower bound "
                         f"{got['one_sided_lower']:.4%} is below {THRESHOLD:.0%}; the release is refused")
    return result
