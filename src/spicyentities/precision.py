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
from collections.abc import Mapping, Sequence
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


def _post_estimate_strata(pins: Pins) -> dict[str, dict[str, Any]]:
    """Audited people merge-bearing strata landed after `est-v3`, each backed by its digest-pinned evidence file."""
    out: dict[str, dict[str, Any]] = {}
    audit_text = pins.bytes(WITNESS_AUDIT_PIN).decode("utf-8")
    if ("person-identity-review/1" not in audit_text
            or "**3,370**" not in audit_text
            or "**20 / 20 SAME. Zero different, zero unsure.**" not in audit_text):
        raise ValueError(f"Precision gate: pinned {WITNESS_AUDIT_PIN} does not record the 20/20 SAME audit of 3,370 "
                         "person-identity-review/1 pairs")
    out[WITNESS_STRATUM] = {"N_h": 3370, "census": False, "n": 20, "successes": 20, "evidence_pin": WITNESS_AUDIT_PIN}
    if VOTEVIEW_R2_DIFF_PIN in pins:
        diff = json.loads(pins.bytes(VOTEVIEW_R2_DIFF_PIN))
        new_icpsrs = diff.get("new_distinct_icpsr", 0) - diff.get("old_distinct_icpsr", 0)
        tedford = any(r.get("bioguide_id") == "T000493" and r.get("icpsr") == "22573" for r in diff.get("added", ()))
        if (diff.get("identity_field_changes_count") != 0 or diff.get("bioguide_icpsr_remaps") != {}
                or diff.get("removed_count") != 0 or new_icpsrs != 1 or not tedford):
            raise ValueError(f"Precision gate: pinned {VOTEVIEW_R2_DIFF_PIN} does not match the 1-row Voteview R2 "
                             "identity delta (T000493 <-> 22573, zero remaps or identity changes)")
        out[VOTEVIEW_R2_STRATUM] = {"N_h": 1, "census": True, "n": 1, "successes": 1,
                                    "evidence_pin": VOTEVIEW_R2_DIFF_PIN}
    return out


def precision_gate(
    pins: Pins | None = None,
    *,
    judgements: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Recompute the gate from the pins and (when supplied) the release's actual `linked/entity-judgements` rows.

    Refuses (`ValueError`) when:
    - a label input `est-v3` names is not the pinned bytes, or `est-v3`'s own reported bound fails to recompute;
    - a pinned post-estimate audit artifact (`wit-audit-20`, `voteview-r2-diff`) fails verification;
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
    post = _post_estimate_strata(pins)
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
