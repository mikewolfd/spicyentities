"""The people-precision release gate (ss-scgs; owner ruling 2026-12-05, OWNER-BATCH "Bound gate: WIRE").

The build refuses a release whose people merge-bearing precision has a one-sided 95% lower bound below 0.99, the
only constant here. The bound is recomputed on every build from the pinned estimate artifact (`est-v3`,
EST/estimate-v3.json), whose per-stratum counts derive from the pinned label and adjudication files: each label
input the estimate names must be the pinned bytes (`est-labels-*`), or the gate refuses. The method is the
established one (EST/estimate_v3.py `weighted`): pooled stratified point over strata with labels (W_h = N_h/N),
the design (Kish) effective size n_eff = 1/sum W_h^2 (1 - n_h/N_h)/n_h over non-census strata, capped at sum n_h,
and the Clopper-Pearson bound beta.ppf(0.05, x, n_eff - x + 1) at x = point * n_eff. The recomputed bound must
equal the estimate's own reported bound. The Monte Carlo per-stratum Jeffreys cross-check the estimate reports
beside it is report-only (owner ruling 2026-12-05): never the gate.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from typing import Any

from spicyentities.bundles import Pins, load_pins

THRESHOLD = 0.99  # owner ruling 2026-12-05: people merge-bearing one-sided 95% lower bound >= 99%
ALPHA = 0.05  # one-sided 95% (owner B5)
GATE_CLASS = "people_merge_bearing"
GATE_SCENARIO = "primary"  # the estimate's primary scenario: owner adjudications counted by their verdicts
ESTIMATE_PIN = "est-v3"
# The estimate's label inputs (its `inputs` block) -> the pins that must carry those exact bytes.
LABEL_PINS: Mapping[tuple[str, ...], str] = {
    ("labels_A",): "est-labels-a", ("labels_B",): "est-labels-b",
    ("b2_topup", "labels_A"): "est-b2-labels-a", ("b2_topup", "labels_B"): "est-b2-labels-b",
}
DESCRIPTION = (f"People merge-bearing precision: the pooled stratified one-sided {1 - ALPHA:.0%} Clopper-Pearson "
               f"lower bound (design effective size), recomputed from the pinned estimate and labels, must be at least "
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
    used = [s for s in strata if s["n"] > 0]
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


def precision_gate(pins: Pins | None = None) -> dict[str, Any]:
    """Recompute the gate from the pins; refuse (ValueError) when the bound is below THRESHOLD, when a label input
    the estimate names is not the pinned bytes, or when the recomputation disagrees with the estimate's own bound."""
    pins = load_pins() if pins is None else pins
    estimate = json.loads(pins.bytes(ESTIMATE_PIN))
    for path, pin in LABEL_PINS.items():
        node: Any = estimate["inputs"]
        for key in path:
            node = node[key]
        if node["sha256"] != pins[pin].sha256:
            raise ValueError(f"Precision gate: the estimate's {'.'.join(path)} ({node['sha256'][:12]}) is not the "
                             f"pinned {pin} ({pins[pin].sha256[:12]})")
    strata = [{"N_h": s["N_h"], "census": s["census"], **s[GATE_SCENARIO]}
              for s in estimate["binomial_inputs"]["per_stratum"] if s["class"] == GATE_CLASS]
    got = pooled_lower(strata)
    reported = estimate["binomial_inputs"]["per_class"][GATE_CLASS][GATE_SCENARIO]["one_sided_lower"]
    if not math.isclose(got["one_sided_lower"], reported, abs_tol=1e-9):
        raise ValueError(f"Precision gate: recomputed bound {got['one_sided_lower']:.9f} differs from the estimate's "
                         f"reported {reported:.9f}")
    result = {"class": GATE_CLASS, "scenario": GATE_SCENARIO, "threshold": THRESHOLD, **got,
              "strata": len(strata), "estimate_sha256": pins[ESTIMATE_PIN].sha256, "description": DESCRIPTION}
    if got["one_sided_lower"] < THRESHOLD:
        raise ValueError(f"Precision gate: people merge-bearing one-sided 95% lower bound "
                         f"{got['one_sided_lower']:.4%} is below {THRESHOLD:.0%}; the release is refused")
    return result
