"""The datamap's shared resources match the installed refspec package; pinned inputs refuse changed bytes."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from refspec.spicyentities.definitions import DEFINITIONS_DIR

from spicyentities.agencies import AGENCY_VIEW_DIR, AGENCY_VIEW_PIN_PATH, load_agency_view, seed_agencies
from spicyentities.build import CATALOG_USED_DEFINITIONS, civic_vocabulary_bytes
from spicyentities.paths import DATAMAP_ROOT


def test_definitions_are_byte_identical_to_the_installed_refspec_package() -> None:
    local = DATAMAP_ROOT / "definitions"
    assert sorted(path.stem for path in local.glob("*.json")) == sorted(CATALOG_USED_DEFINITIONS)
    for stem in CATALOG_USED_DEFINITIONS:
        assert (local / f"{stem}.json").read_bytes() == (DEFINITIONS_DIR / f"{stem}.json").read_bytes(), stem


def test_every_used_definition_is_registered_and_referenced() -> None:
    project = json.loads((DATAMAP_ROOT / "project.ddk.json").read_bytes())
    registered = {name for name, artifact in project["artifacts"].items() if artifact["kind"] == "definition"}
    assert registered == set(CATALOG_USED_DEFINITIONS)
    referenced = {
        Path(match).stem
        for contract in DATAMAP_ROOT.glob("*/*.odcs.json")
        for match in _definition_urls(json.loads(contract.read_bytes()))
    }
    assert referenced == set(CATALOG_USED_DEFINITIONS)


def _definition_urls(contract: dict) -> list[str]:
    return [
        auth["url"]
        for table in contract["schema"]
        for prop in table["properties"]
        for auth in prop.get("authoritativeDefinitions", ())
        if auth.get("type") == "definition"
    ]


def test_civic_vocabulary_is_the_installed_refspec_copy() -> None:
    assert (DATAMAP_ROOT / "vocab/civic.ttl").read_bytes() == civic_vocabulary_bytes()


def test_agency_view_pin_loads_the_seven_seed_agencies() -> None:
    view = load_agency_view()
    assert len(view.rows) == 472
    # RefSpec tools/build_agency_registry_view.py VIEW_MANIFEST_SHA256 (REF-081).
    assert view.manifest_sha256 == "sha256:af8fefebc786f04c33ac4b19229e64be74cbb35f8331297790013e4be700b823"
    agencies = {row["short_name"]: row for row in seed_agencies(view)}
    assert sorted(agencies) == ["ACF", "ATF", "DOJ", "DOT", "EPA", "FAA", "HHS"]
    assert (agencies["ACF"]["id"], agencies["ACF"]["parent_id"]) == (49, agencies["HHS"]["id"])
    assert (agencies["ATF"]["id"], agencies["ATF"]["parent_id"]) == (19, agencies["DOJ"]["id"])
    assert (agencies["FAA"]["id"], agencies["FAA"]["parent_id"]) == (159, agencies["DOT"]["id"])
    assert agencies["EPA"]["parent_id"] is None


@pytest.mark.parametrize("member", ["view-manifest.json", "tables/agency-registry-organizations.parquet"])
def test_agency_view_refuses_changed_bytes(tmp_path: Path, member: str) -> None:
    copy = tmp_path / "view"
    shutil.copytree(AGENCY_VIEW_DIR, copy)
    target = copy / member
    body = bytearray(target.read_bytes())
    body[-2] ^= 0x01
    target.write_bytes(bytes(body))
    with pytest.raises(ValueError, match="pinned sha256"):
        load_agency_view(copy)


def test_agency_view_refuses_a_pin_that_disagrees_with_the_manifest(tmp_path: Path) -> None:
    pin = json.loads(AGENCY_VIEW_PIN_PATH.read_bytes())
    pin["members"][0]["rowCount"] = 471
    pin_path = tmp_path / "pin.json"
    pin_path.write_text(json.dumps(pin), encoding="utf-8")
    with pytest.raises(ValueError, match="disagrees with the pin"):
        load_agency_view(pin_path=pin_path)


def test_seed_agencies_refuses_a_parent_outside_the_selection() -> None:
    with pytest.raises(ValueError, match="outside the seed selection"):
        seed_agencies(load_agency_view(), (19,))
