"""EST precision estimation, B2 top-up sampling, and blind evidence sheet helpers.

Ports the core statistical estimation logic from `EST/estimate_v3.py` (exact Clopper-Pearson
confidence intervals, Kish design effective sample size, stratified estimation with finite
population correction, and owner-adjudication overlay semantics), the deterministic rank-key
top-up sampler from `EST/topup-b2/draw_b2.py`, and blind evidence formatting from
`EST/topup-b2/build_sheets.py` — using pure Python stdlib math (no `scipy` or `numpy` required).
"""

from __future__ import annotations

import argparse
import collections
import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from spicyentities.acquisitions.manifest import atomic_write_json, sha256_bytes, sha256_file

DECIDED = frozenset({"same", "different"})
SCENARIOS: tuple[str, ...] = (
    "primary",
    "single_arm",
    "disagreement_correct",
    "disagreement_wrong",
    "plan_bound_lower",
    "plan_bound_upper",
)
VOTEVIEW_PARTY_NAMES: Mapping[int, str] = {100: "Democrat", 200: "Republican", 328: "Independent"}
CP_REFERENCE: tuple[tuple[int, int, str, float], ...] = (
    (0, 10, "upper", 0.3085),
    (1, 10, "lower", 0.0025),
    (1, 10, "upper", 0.4450),
    (5, 10, "lower", 0.1871),
    (5, 10, "upper", 0.8129),
    (10, 10, "lower", 0.6915),
    (0, 20, "upper", 0.1684),
    (0, 40, "upper", 0.0881),
)


def _betacf(a: float, b: float, x: float) -> float:
    """Continued fraction evaluation (modified Lentz algorithm) for regularized incomplete beta."""
    max_iter = 200
    eps = 3.0e-14
    fpmin = 1.0e-300
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, max_iter + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def regularized_incomplete_beta(x: float, a: float, b: float) -> float:
    """Regularized incomplete beta function I_x(a, b) for 0 <= x <= 1, a > 0, b > 0."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    log_bt = (
        math.lgamma(a + b)
        - math.lgamma(a)
        - math.lgamma(b)
        + a * math.log(x)
        + b * math.log(1.0 - x)
    )
    bt = math.exp(log_bt)
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _betacf(a, b, x) / a
    return 1.0 - bt * _betacf(b, a, 1.0 - x) / b


def beta_ppf(q: float, a: float, b: float, *, tol: float = 1e-12) -> float:
    """Inverse CDF (quantile) of Beta(a, b) via monotone bisection over regularized incomplete beta."""
    if q <= 0.0:
        return 0.0
    if q >= 1.0:
        return 1.0
    lo, hi = 0.0, 1.0
    for _ in range(100):
        mid = 0.5 * (lo + hi)
        if regularized_incomplete_beta(mid, a, b) < q:
            lo = mid
        else:
            hi = mid
        if hi - lo <= tol:
            break
    return 0.5 * (lo + hi)


def clopper_pearson(k: int, n: int, *, alpha: float = 0.05) -> dict[str, float] | None:
    """Exact two-sided (1-alpha) Clopper-Pearson interval and one-sided lower bound."""
    if n == 0:
        return None
    lo = 0.0 if k == 0 else beta_ppf(alpha / 2.0, float(k), float(n - k + 1))
    hi = 1.0 if k == n else beta_ppf(1.0 - alpha / 2.0, float(k + 1), float(n - k))
    lo1 = 0.0 if k == 0 else beta_ppf(alpha, float(k), float(n - k + 1))
    return {"lower": lo, "upper": hi, "one_sided_lower": lo1}


def clopper_pearson_frac(x: float, n: float, q: float) -> float:
    """Clopper-Pearson quantile `q` for non-integer effective successes `x` out of `n`."""
    if q < 0.5:
        return 0.0 if x <= 0.0 else beta_ppf(q, x, n - x + 1.0)
    return 1.0 if x >= n else beta_ppf(q, x + 1.0, n - x)


def resolve_verdict(arm_a: str, arm_b: str, scenario: str) -> bool | None:
    """Resolve two blind arm verdicts (`same`, `different`, `cannot_determine`) under `scenario`."""
    both = arm_a in DECIDED and arm_b in DECIDED
    if both and arm_a == arm_b:
        return arm_a == "same"
    if both:
        return {
            "disagreement_correct": True,
            "disagreement_wrong": False,
            "plan_bound_lower": False,
            "plan_bound_upper": True,
        }.get(scenario)
    one = arm_a if arm_a in DECIDED else arm_b if arm_b in DECIDED else None
    if one is not None and scenario in ("single_arm", "plan_bound_lower", "plan_bound_upper"):
        return one == "same"
    if scenario == "plan_bound_lower":
        return False
    if scenario == "plan_bound_upper":
        return True
    return None


def resolve_item_verdict(
    item_id: str,
    arm_a: str,
    arm_b: str,
    scenario: str,
    overlay: Mapping[str, Mapping[str, Any]] | None = None,
) -> bool | None:
    """Apply owner adjudication overlay when present; otherwise delegate to `resolve_verdict`."""
    if overlay and item_id in overlay:
        return overlay[item_id]["verdict"] == "same"
    return resolve_verdict(arm_a, arm_b, scenario)


def stratified_estimate(
    rows: Sequence[Mapping[str, Any]],
    *,
    n_key: str = "n",
    k_key: str = "k",
    alpha: float = 0.05,
) -> dict[str, Any]:
    """Stratified precision estimate with finite-population correction and Kish effective sample size."""
    used = [r for r in rows if r[n_key] > 0]
    dropped = [{"stratum": r["stratum"], "n_frame": r["N"]} for r in rows if r[n_key] == 0]
    if not used:
        return {
            "N": 0, "n": 0, "strata_used": 0, "strata_dropped_n0": dropped,
            "point": None, "se": None, "n_eff": None, "lower": None, "upper": None, "one_sided_lower": None,
        }
    total_n_frame = sum(r["N"] for r in used)
    weights = [r["N"] / total_n_frame for r in used]
    p_h = [r[k_key] / r[n_key] for r in used]
    point = sum(w * q for w, q in zip(weights, p_h, strict=True))
    var = 0.0
    unit = 0.0
    for w, q, r in zip(weights, p_h, used, strict=True):
        n = r[n_key]
        f = n / r["N"]
        if r.get("census") or n >= r["N"]:
            continue
        var += w * w * (1.0 - f) * q * (1.0 - q) / max(n - 1, 1)
        unit += w * w * (1.0 - f) / max(n - 1, 1)

    n_tot = sum(r[n_key] for r in used)
    out: dict[str, Any] = {
        "N": total_n_frame,
        "n": n_tot,
        "strata_used": len(used),
        "strata_dropped_n0": dropped,
        "point": point,
        "se": math.sqrt(var),
    }
    if unit == 0.0:
        out.update(n_eff=None, lower=point, upper=point, one_sided_lower=point)
        return out

    kish_denom = sum(
        w * w * (1.0 - r[n_key] / r["N"]) / r[n_key]
        for w, r in zip(weights, used, strict=True)
        if not (r.get("census") or r[n_key] >= r["N"])
    )
    n_eff = min(1.0 / kish_denom, float(n_tot))
    out.update(
        n_eff=n_eff,
        lower=clopper_pearson_frac(point * n_eff, n_eff, alpha / 2.0),
        upper=clopper_pearson_frac(point * n_eff, n_eff, 1.0 - alpha / 2.0),
        one_sided_lower=clopper_pearson_frac(point * n_eff, n_eff, alpha),
    )
    return out


def rank_judgement_key(seed: str, judgement_id: str) -> str:
    """Engine-independent top-up ranking hash `sha256(f'{seed}:{judgement_id}')`."""
    return sha256_bytes(f"{seed}:{judgement_id}".encode("utf-8"))


def stratum_name(row: Mapping[str, Any]) -> str:
    """Canonical stratum label `<entity_kind>:<left>~<right>@<method_version>`."""
    left, right = sorted((row["left_source_system"], row["right_source_system"]))
    return f"{row['entity_kind']}:{left}~{right}@{row['method_version']}"


def draw_topup_sample(
    judgements_parquet: Path,
    v1_sample_path: Path,
    *,
    seed: str,
    sample_id: str,
    strata_two_arm_now: Mapping[str, int],
    target_two_arm: int = 85,
    reserve: int = 40,
    release_lock_sha256: str | None = None,
) -> dict[str, Any]:
    """Deterministically draw fresh top-up pairs and an ordered reserve excluding prior sample items."""
    v1 = json.loads(v1_sample_path.read_text(encoding="utf-8"))
    prior_ids = {it["judgement_id"] for it in v1["items"]}
    prior_pairs = {
        frozenset([(it["left"]["system"], it["left"]["id"]), (it["right"]["system"], it["right"]["id"])])
        for it in v1["items"]
    }
    cols = [
        "judgement_id", "entity_kind", "left_source_system", "left_source_identifier",
        "right_source_system", "right_source_identifier", "judgement", "method_version", "retracted_at",
    ]
    rows = pq.read_table(judgements_parquet, columns=cols).to_pylist()
    frame = [
        r for r in rows
        if r["retracted_at"] is None
        and r["judgement"] == "positive"
        and not str(r["method_version"]).startswith("seed-fixture@")
        and stratum_name(r) in strata_two_arm_now
    ]

    strata_out = []
    items = []
    for name, two_arm_now in strata_two_arm_now.items():
        pop = sorted((r for r in frame if stratum_name(r) == name), key=lambda r: r["judgement_id"])
        prior = [
            r for r in pop
            if r["judgement_id"] in prior_ids
            or frozenset([
                (r["left_source_system"], r["left_source_identifier"]),
                (r["right_source_system"], r["right_source_identifier"]),
            ]) in prior_pairs
        ]
        prior_set = {r["judgement_id"] for r in prior}
        eligible = sorted(
            (r for r in pop if r["judgement_id"] not in prior_set),
            key=lambda r: (rank_judgement_key(seed, r["judgement_id"]), r["judgement_id"]),
        )
        m = max(0, target_two_arm - two_arm_now)
        if m > len(eligible):
            raise ValueError(f"Stratum {name}: requested {m} new items but only {len(eligible)} eligible")
        actual_reserve = min(reserve, len(eligible) - m)
        strata_out.append({
            "stratum": name,
            "N_h": len(pop),
            "prior_sampled_v1": len(prior),
            "two_arm_now": two_arm_now,
            "target_two_arm": target_two_arm,
            "new_drawn": m,
            "eligible": len(eligible),
            "n_h_after_topup": len(prior) + m,
            "inclusion_probability_after_topup": (len(prior) + m) / len(pop) if pop else 0.0,
            "reserve": [
                {"rank": m + i + 1, "judgement_id": r["judgement_id"], "rank_key": rank_judgement_key(seed, r["judgement_id"])}
                for i, r in enumerate(eligible[m : m + actual_reserve])
            ],
        })
        for idx, r in enumerate(eligible[:m], 1):
            items.append({
                "sample_item_id": f"{sample_id}:{r['judgement_id']}",
                "stratum": name,
                "rank": idx,
                "rank_key": rank_judgement_key(seed, r["judgement_id"]),
                "judgement_id": r["judgement_id"],
                "entity_kind": r["entity_kind"],
                "left": {"system": r["left_source_system"], "id": r["left_source_identifier"]},
                "right": {"system": r["right_source_system"], "id": r["right_source_identifier"]},
            })

    return {
        "sample_id": sample_id,
        "kind": "estimation-topup",
        "tops_up": v1["sample_id"],
        "seed": seed,
        "frame": {
            "release_lock_sha256": release_lock_sha256,
            "table": "linked/entity-judgements",
            "table_sha256": sha256_file(judgements_parquet),
            "v1_sample_sha256": sha256_file(v1_sample_path),
        },
        "strata": strata_out,
        "items": items,
    }


def compact_ranges(nums: Sequence[int]) -> str:
    """Format integers as compact sorted ranges (e.g. `[115, 116, 117, 119]` -> `'115-117,119'`)."""
    out: list[list[int]] = []
    for n in sorted(set(nums)):
        if out and n == out[-1][1] + 1:
            out[-1][1] = n
        else:
            out.append([n, n])
    return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in out)


def format_voteview_blind_side(icpsr: str, rows: Sequence[Mapping[str, str]]) -> dict[str, str]:
    """Format Voteview rows for a blind labeling sheet, strictly omitting `bioguide_id`."""
    src = "Voteview HSall_members.csv (bioguide_id column stripped)"
    if not rows:
        return {"right_source": src, "right_record_status": "not found"}
    serv: dict[tuple[str, str], list[int]] = collections.defaultdict(list)
    parties: dict[str, list[int]] = collections.defaultdict(list)
    for r in rows:
        chamber = r.get("chamber", "")
        place = r.get("state_abbrev", "") + (
            f"-{int(float(r['district_code']))}" if chamber == "House" and r.get("district_code") else ""
        )
        serv[(chamber, place)].append(int(r["congress"]))
        code = int(float(r["party_code"]))
        parties[VOTEVIEW_PARTY_NAMES.get(code, f"party_code {code}")].append(int(r["congress"]))

    def clean_year(v: str) -> str:
        return v[:-2] if v.endswith(".0") else v

    return {
        "right_source": src,
        "right_record_status": "found",
        "right_name": " | ".join(dict.fromkeys(r["bioname"] for r in rows if r.get("bioname"))),
        "right_description": "",
        "right_birth": " | ".join(dict.fromkeys(clean_year(r["born"]) for r in rows if r.get("born"))),
        "right_death": " | ".join(dict.fromkeys(clean_year(r["died"]) for r in rows if r.get("died"))),
        "right_service": "; ".join(f"{c} {p} congress {compact_ranges(v)}" for (c, p), v in sorted(serv.items())),
        "right_party": "; ".join(f"{p} congress {compact_ranges(v)}" for p, v in sorted(parties.items())),
        "right_other_identifiers": "",
    }


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for EST Clopper-Pearson checks and top-up sample draws."""
    parser = argparse.ArgumentParser(description="EST precision estimation and B2 top-up sampling tools.")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("verify-cp", help="Verify pure-Python Clopper-Pearson quantiles against reference values")

    dt_p = sub.add_parser("draw-topup", help="Draw a deterministic top-up estimation sample")
    dt_p.add_argument("--judgements-parquet", type=Path, required=True)
    dt_p.add_argument("--v1-sample", type=Path, required=True)
    dt_p.add_argument("--seed", required=True)
    dt_p.add_argument("--sample-id", required=True)
    dt_p.add_argument("--stratum", action="append", required=True, help="Stratum spec as <stratum_name>=<two_arm_now>")
    dt_p.add_argument("--target-two-arm", type=int, default=85)
    dt_p.add_argument("--reserve", type=int, default=40)
    dt_p.add_argument("--output-json", type=Path, required=True)

    args = parser.parse_args(argv)
    if args.command == "verify-cp":
        checks = []
        all_ok = True
        for k, n, field, expected in CP_REFERENCE:
            computed = clopper_pearson(k, n)
            assert computed is not None
            ok = abs(computed[field] - expected) <= 5e-5
            all_ok = all_ok and ok
            checks.append({"k": k, "n": n, "field": field, "expected": expected, "computed": round(computed[field], 6), "ok": ok})
        print(json.dumps({"all_pass": all_ok, "checks": checks}, indent=2))
        return 0 if all_ok else 1

    strata_map: dict[str, int] = {}
    for spec in args.stratum:
        name, count_s = spec.rsplit("=", 1)
        strata_map[name] = int(count_s)
    drawn = draw_topup_sample(
        args.judgements_parquet,
        args.v1_sample,
        seed=args.seed,
        sample_id=args.sample_id,
        strata_two_arm_now=strata_map,
        target_two_arm=args.target_two_arm,
        reserve=args.reserve,
    )
    atomic_write_json(args.output_json, drawn, indent=1, sort_keys=True)
    print(json.dumps({"sample_id": drawn["sample_id"], "items": len(drawn["items"])}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
