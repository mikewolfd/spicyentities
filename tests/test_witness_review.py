"""Record-level witness reviews cannot transfer unreviewed identifiers or combine protected people."""

from dataclasses import replace
from datetime import date
import json

import pyarrow as pa
import pytest

from spicyentities.acquisitions.witness_org_and_final_consolidation import (
    WitnessOrgConsolidationBundle,
    _reviewed_redirects,
    build_witness_org_consolidation_landing,
)
from spicyentities.bundles import load_pins


def review_inputs():
    pins = load_pins()
    reviews = _reviewed_redirects(pins)
    empty = pa.table({})
    bundle = WitnessOrgConsolidationBundle(
        empty, empty, empty, {"merge_links": ""}, {"merge_links": ""}, frozenset(), reviews,
    )
    index = {}
    for review in reviews:
        for side in ("left", "right"):
            key = review[side + "_source_system"], review[side + "_source_identifier"]
            index[key] = {
                "anchor": key, "status": "active", "audience": "publishable",
                "primary_role": "legislator" if key[0] == "bioguide" else "hearing_witness",
                "identifiers": [key] if side == "left" else [(key[0], wk) for wk in review["members"]],
            }
    return bundle, index


def land(bundle, index, quarantine=frozenset()):
    return build_witness_org_consolidation_landing(
        bundle, existing_target_index=index, quarantined_identifiers=set(quarantine), as_of=date(2026, 11, 22),
    )


def test_redirects_are_one_hop_and_cover_only_reviewed_appearances():
    bundle, index = review_inputs()
    result = land(bundle, index)
    assert len(result.redirect_specs) == len(result.merge_judgements) == 4
    assert all(not spec["identifiers"] and spec["row"]["status"] == "merged" for spec in result.redirect_specs)
    targets = {row["source_identifier"]: row["target_anchor"] for row in result.redirect_attachments}
    ct = ("ct_witness_appearance", "000362d2e375d028")
    assert targets == {
        "85d2f5eb42591395": ("ct_witness_appearance", "38b3b5ce39a462dd"),
        "05bd8b9aafdaa2bd": ("bioguide", "H001073"), "7568767a6d979f33": ct,
        "28de0afe8d884cd2": ct, "34f2fcef6b975f62": ct,
    }
    pins = load_pins()
    for j in result.merge_judgements:
        assert pins[j["source"]].sha256 == j["source_sha256"]
        assert j["method"] == "witness-record-review@v1"
        assert j["grade"] == "E4"


def test_review_refuses_an_extra_identifier_quarantine_or_duplicate():
    bundle, index = review_inputs()
    key = ("ct_witness_appearance", "28de0afe8d884cd2")
    with pytest.raises(ValueError, match="quarantined"):
        land(bundle, index, {("ct_witness_appearance", "34f2fcef6b975f62")})
    with pytest.raises(ValueError, match="Duplicate or chained"):
        land(replace(bundle, reviews=bundle.reviews * 2), index)
    index[key]["identifiers"].append(("bioguide", "K000395"))
    with pytest.raises(ValueError, match="ownership changed"):
        land(bundle, index)


@pytest.mark.ddk_integration
def test_separate_release_destination_preserves_the_prior_history(tmp_path):
    from spicyentities.build import build_seed_release
    from spicyentities.ddk_backend import DdkSeedCatalogBackend

    backend = DdkSeedCatalogBackend()
    first = tmp_path / "first"
    second = tmp_path / "second"
    old = build_seed_release(first, backend=backend, fixture_only=True, first_release=True)
    with pytest.raises(ValueError, match="requires a fresh destination"):
        build_seed_release(second, backend=backend, fixture_only=True, previous_output=first, first_release=True)
    new = build_seed_release(second, backend=backend, fixture_only=True, previous_output=first)
    assert first.resolve() == old.catalog_dir
    assert second.resolve() == new.catalog_dir
    manifest = json.loads((new.data_dir / "seed-manifest.json").read_bytes())
    assert manifest["priorJudgements"]["acceptedLockSha256"] == old.lock_sha256
    assert not manifest["priorJudgements"]["firstRelease"]
