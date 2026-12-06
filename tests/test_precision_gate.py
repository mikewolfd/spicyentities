"""The people-precision release gate (precision.py, ss-scgs)."""

from __future__ import annotations

import json

import pytest

from spicyentities.bundles import load_pins
from spicyentities.precision import ESTIMATE_PIN, THRESHOLD, pooled_lower, precision_gate


def test_the_precision_gate_recomputes_the_pinned_bound_and_refuses_below_99() -> None:
    result = precision_gate()
    assert result["n"] == 433 and result["one_sided_lower"] == pytest.approx(0.9919561245342268, abs=1e-12)
    assert result["one_sided_lower"] >= THRESHOLD and "report-only" in result["description"]
    # The same method with one error in the biggest stratum falls below 0.99: the gate's arithmetic refuses it.
    estimate = json.loads(load_pins().bytes(ESTIMATE_PIN))
    strata = [{"N_h": s["N_h"], "census": s["census"], **s["primary"]}
              for s in estimate["binomial_inputs"]["per_stratum"] if s["class"] == "people_merge_bearing"]
    biggest = max(strata, key=lambda s: s["N_h"])
    biggest["successes"] -= 1
    assert pooled_lower(strata)["one_sided_lower"] < THRESHOLD


def test_the_precision_gate_refuses_labels_the_pins_do_not_carry(monkeypatch: pytest.MonkeyPatch) -> None:
    pins = load_pins()
    estimate = json.loads(pins.bytes(ESTIMATE_PIN))
    estimate["inputs"]["labels_A"]["sha256"] = "0" * 64

    class Swapped:
        def __getitem__(self, name: str):  # noqa: ANN204
            return pins[name]

        def bytes(self, name: str) -> bytes:
            return json.dumps(estimate).encode() if name == ESTIMATE_PIN else pins.bytes(name)

    with pytest.raises(ValueError, match="is not the pinned est-labels-a"):
        precision_gate(Swapped())  # type: ignore[arg-type]
