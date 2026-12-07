"""The people-precision release gate (precision.py, ss-scgs, ss-i77f)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from spicyentities._seed_data import _judgement, _seed_judgements
from spicyentities.bundles import load_pins
from spicyentities.landing import landed
from spicyentities.precision import (
    ESTIMATE_PIN,
    THRESHOLD,
    VOTEVIEW_R2_DIFF_PIN,
    VOTEVIEW_R2_STRATUM,
    WITNESS_AUDIT_PIN,
    WITNESS_STRATUM,
    person_merge_bearing_counts,
    pooled_lower,
    precision_gate,
)
from spicyentities.witnesses import landed_witnesses

from _artifacts import require_ledger_shards, require_phase2_bundles


def _release_judgements() -> list[dict]:
    """Build the release's linked/entity-judgements rows for people (seed fixtures + landing + witnesses)."""
    pins = load_pins()
    landing = landed(pins=pins)
    witnesses = landed_witnesses(pins)
    return _seed_judgements() + [
        _judgement(j["kind"], j["left"], j["right"], j["judgement"], j["grade"], created_at=j["created_at"],
                   retracted_at=j.get("retracted_at"), actor=j["actor"], method=j["method"],
                   rationale=j["rationale"], audience=j["audience"])
        for j in (*landing.judgements, *witnesses.judgements)
    ]


def test_the_precision_gate_recomputes_the_pinned_bound_and_refuses_below_99() -> None:
    require_phase2_bundles(ESTIMATE_PIN, WITNESS_AUDIT_PIN, VOTEVIEW_R2_DIFF_PIN, "est-labels-a", "est-labels-b")
    result = precision_gate()
    assert result["base_one_sided_lower"] == pytest.approx(0.9919561245342268, abs=1e-12)
    assert result["n"] == 454
    assert result["n_eff"] == pytest.approx(383.00766342374203, abs=1e-12)
    assert result["one_sided_lower"] == pytest.approx(0.9922089103270595, abs=1e-12)
    assert result["one_sided_lower"] >= THRESHOLD and "report-only" in result["description"]
    assert result["covered_strata"][WITNESS_STRATUM] == {"N_h": 3370, "n": 20, "successes": 20, "census": False}
    assert result["covered_strata"][VOTEVIEW_R2_STRATUM] == {"N_h": 1, "n": 1, "successes": 1, "census": True}
    # The witness stratum alone added to est-v3 (N=40,366, n=453) clears 0.99 honestly.
    estimate = json.loads(load_pins().bytes(ESTIMATE_PIN))
    strata = [{"N_h": s["N_h"], "census": s["census"], **s["primary"]}
              for s in estimate["binomial_inputs"]["per_stratum"] if s["class"] == "people_merge_bearing"]
    with_witness = pooled_lower([*strata, {"N_h": 3370, "census": False, "n": 20, "successes": 20}])
    assert with_witness["n"] == 453 and with_witness["n_eff"] == pytest.approx(382.9886869128548, abs=1e-12)
    assert with_witness["one_sided_lower"] == pytest.approx(0.9922085257981546, abs=1e-12)
    # The same method with one error in the biggest stratum falls below 0.99: the gate's arithmetic refuses it.
    biggest = max(strata, key=lambda s: s["N_h"])
    biggest["successes"] -= 1
    assert pooled_lower(strata)["one_sided_lower"] < THRESHOLD


def test_the_precision_gate_checks_actual_release_strata_including_witnesses_and_voteview_r2() -> None:
    """ss-i77f (blind review F4): the gate reads the actual release's active positive merge-bearing person
    judgements, covers all 3,370 ratified witness links and Voteview R2's Tedford row, exempts individual
    owner:adjudication E4 verdicts, and recomputes the lower bound over actual release counts."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    judgements = _release_judgements()
    result = precision_gate(pins, judgements=judgements)
    assert result["release_checked"] is True
    assert result["strata"] == 12
    assert result["release_strata"][WITNESS_STRATUM] == 3370
    assert result["release_strata"][VOTEVIEW_R2_STRATUM] == 1
    assert result["release_rows"] == 40_365  # 36,994 est-v3 active + 3,370 witnesses + 1 Voteview R2 Tedford
    assert result["n"] == 454 and result["one_sided_lower"] >= THRESHOLD
    # Individual owner:adjudication verdicts (Heffernan, Bartlett) are not gated strata; rule ratifications ARE.
    counts = person_merge_bearing_counts(judgements)
    assert not any("owner-adjudication@" in s for s in counts)
    assert counts[WITNESS_STRATUM] == 3370


def test_the_precision_gate_refuses_uncovered_merge_bearing_strata() -> None:
    """ss-i77f: planting any uncovered merge-bearing person stratum — an unestimated system pair, a rogue method on
    an attribute pair, or an unaudited owner:rule-ratification rule — causes precision_gate to refuse."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    base = _release_judgements()
    at = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)

    # 1. Unestimated merge-bearing system pair / method (100 synthetic rows).
    unestimated = [*base, *(
        _judgement("person", ("bioguide", f"Z{i:06d}"), ("sec_person", f"{i:010d}"), "positive", "E5",
                   created_at=at, actor="reconciler:synthetic", method="unestimated-matcher@1")
        for i in range(100)
    )]
    with pytest.raises(ValueError, match=r"person:bioguide~sec_person@unestimated-matcher@1 \(100 rows\)"):
        precision_gate(pins, judgements=unestimated)

    # 2. Rogue method on an attribute pair (fail-closed: attribute exclusion only covers estimated attribute methods).
    rogue_attr = [*base, _judgement("person", ("ballotpedia", "Test Person"), ("bioguide", "Z000001"), "positive",
                                    "E5", created_at=at, actor="reconciler:rogue", method="rogue-matcher@1")]
    with pytest.raises(ValueError, match=r"person:ballotpedia~bioguide@rogue-matcher@1 \(1 rows\)"):
        precision_gate(pins, judgements=rogue_attr)

    # 3. Unaudited rule ratification (owner:rule-ratification@... is NOT exempted like individual owner:adjudication).
    unaudited_rule = [*base, _judgement("person", ("ct_witness_appearance", "0" * 16), ("lda_lobbyist", "9999999"),
                                        "positive", "E5", created_at=at, actor="owner:rule-ratification@2026-12-07",
                                        method="spicy-regs-person-identity-review@2")]
    with pytest.raises(ValueError, match=r"person:ct_witness_appearance~lda_lobbyist@spicy-regs-person-identity-review@2 \(1 rows\)"):
        precision_gate(pins, judgements=unaudited_rule)


def test_the_precision_gate_refuses_stratum_count_drift_beyond_audited_frame() -> None:
    """ss-i77f: if a covered stratum grows past its audited frame N_h (e.g. witness links 3,370 -> 3,371 or Voteview R2
    1 -> 2) without re-estimation, precision_gate refuses."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    base = _release_judgements()
    at = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)

    extra_witness = [*base, _judgement("person", ("ct_witness_appearance", "f" * 16), ("lda_lobbyist", "9999999"),
                                       "positive", "E5", created_at=at, actor="owner:rule-ratification@2026-12-05",
                                       method="spicy-regs-person-identity-review@1")]
    with pytest.raises(ValueError, match=r"grew beyond the audited frame:.*release 3371 > audited N_h 3370"):
        precision_gate(pins, judgements=extra_witness)

    extra_voteview = [*base, _judgement("person", ("bioguide", "Z000001"), ("icpsr", "99999"), "positive", "E4",
                                        created_at=at, actor="reconciler:ss-kssi", method="voteview@2026-12-06")]
    with pytest.raises(ValueError, match=r"grew beyond the audited frame:.*release 2 > audited N_h 1"):
        precision_gate(pins, judgements=extra_voteview)


def test_the_precision_gate_refuses_labels_or_audit_pins_that_disagree() -> None:
    require_phase2_bundles(ESTIMATE_PIN, WITNESS_AUDIT_PIN, VOTEVIEW_R2_DIFF_PIN, "est-labels-a", "est-labels-b")
    pins = load_pins()

    class Swapped:
        def __init__(self, overrides: dict[str, bytes]) -> None:
            self.overrides = overrides

        def __contains__(self, name: str) -> bool:
            return name in pins

        def __getitem__(self, name: str):  # noqa: ANN204
            return pins[name]

        def bytes(self, name: str) -> bytes:
            return self.overrides.get(name, pins.bytes(name))

    estimate = json.loads(pins.bytes(ESTIMATE_PIN))
    estimate["inputs"]["labels_A"]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="is not the pinned est-labels-a"):
        precision_gate(Swapped({ESTIMATE_PIN: json.dumps(estimate).encode()}))  # type: ignore[arg-type]

    with pytest.raises(ValueError, match=f"pinned {WITNESS_AUDIT_PIN} does not record"):
        precision_gate(Swapped({WITNESS_AUDIT_PIN: b"tampered audit"}))  # type: ignore[arg-type]

    diff = json.loads(pins.bytes(VOTEVIEW_R2_DIFF_PIN))
    diff["identity_field_changes_count"] = 1
    with pytest.raises(ValueError, match=f"pinned {VOTEVIEW_R2_DIFF_PIN} does not match"):
        precision_gate(Swapped({VOTEVIEW_R2_DIFF_PIN: json.dumps(diff).encode()}))  # type: ignore[arg-type]
