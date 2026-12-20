"""Check the ss-kykh decision boundary independently of candidate generation."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from _artifacts import require_phase2_bundles
from spicyentities.acquisitions import lda_lobbyists as lda
from spicyentities.acquisitions.lda_review import read_review, verify_landing
from spicyentities.bundles import load_pins
from tests.test_lda_continuity import PAIR
from tests.test_lda_lobbyists import _alias_fixture


@pytest.mark.parametrize("case", ["unrelated_firm", "one_shot_negative"])
def test_alias_needs_the_right_client_and_no_prior_negative(tmp_path, case):
    rows = PAIR
    negatives = []
    if case == "unrelated_firm":
        rows = [PAIR[0], (*PAIR[1][:-2], "West Land", "Green Future"), (*PAIR[1][:-1], "Unrelated Client")]
    else:
        negatives = [(("lda_lobbyist", "901"), ("lda_lobbyist", "900"))]
    result = lda.build_lda_lobbyists_bundle(
        _alias_fixture(tmp_path, rows), tmp_path / "out", verify_pins=False, known_negatives=iter(negatives)
    )
    assert result["counts"]["dedupe_alias_judgements"] == 0
    assert result["counts"]["canonical_clusters"] == 2


def test_exact_review_covers_mixed_groups_and_all_scism_identifiers():
    require_phase2_bundles(*lda.LDA_PIN_KEYS.values(), "lda-audit-alias")
    pins = load_pins()
    bundle = lda.load_lda_lobbyists_bundle(pins)
    review = read_review(pins.bytes("lda-audit-alias"))
    receipt = json.loads(pins.bytes("lda-lobbyists-receipts"))
    verify_landing(bundle, receipt, review)
    by_id = dict(zip(bundle.memberships["source_identifier"].to_pylist(),
                     bundle.memberships["anchor_identifier"].to_pylist(), strict=True))
    assert by_id["115117"] == by_id["154057"] != by_id["152372"]
    assert {by_id[k] for k in ("2360", "51914", "61053", "62323", "71211", "145518", "152371")} == {"61053"}
    assert len(review["held"]) == 37
    for field, changed in (
        ("previous_public_person_ids", [*receipt["previous_public_person_ids"], "person:1111111111111111"]),
        ("previous_public_sha256", "0" * 64),
        ("alias_review_sha256", "0" * 64),
        ("alias_decided_at", "2001-01-01T00:00:00Z"),
    ):
        with pytest.raises(ValueError, match="publication rights or decision time"):
            verify_landing(bundle, {**receipt, field: changed}, review)
    with pytest.raises(ValueError, match="unresolved pairs"):
        verify_landing(replace(bundle, held_candidates=bundle.held_candidates.slice(0, 0)), receipt, review)
    altered = bundle.dedupe_alias.to_pylist()
    altered[0]["left_source_identifier"] = "9999999"
    with pytest.raises(ValueError, match="reviewed pair identities"):
        verify_landing(replace(bundle, dedupe_alias=type(bundle.dedupe_alias).from_pylist(altered)), receipt, review)
