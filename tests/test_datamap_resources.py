"""The datamap's shared resources match the installed refspec package; pinned inputs refuse changed bytes."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from refspec.spicyentities.definitions import DEFINITIONS_DIR

from spicyentities.agencies import AGENCY_VIEW_DIR, AGENCY_VIEW_PIN_PATH, load_agency_view, seed_agencies
from spicyentities.build import CATALOG_USED_DEFINITIONS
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


def test_no_vocabulary_is_emitted_without_a_consumer() -> None:
    # RefSpec's civic.ttl was copied here but nothing in the datamap referenced it.
    assert not (DATAMAP_ROOT / "vocab").exists()


def test_agency_view_pin_loads_the_seed_agencies_with_codes_and_the_hcfa_rename() -> None:
    view = load_agency_view()
    assert len(view.rows) == 472
    assert len(view.events) == 15
    # RefSpec tools/build_agency_registry_view.py VIEW_MANIFEST_SHA256 (REF-081).
    assert view.manifest_sha256 == "sha256:af8fefebc786f04c33ac4b19229e64be74cbb35f8331297790013e4be700b823"
    agencies = {row["short_name"]: row for row in seed_agencies(view)}
    assert sorted(agencies) == ["ACF", "ATF", "CMS", "DOJ", "DOT", "EPA", "FAA", "HCFA", "HHS"]
    assert {name: row["regulations_gov_code"] for name, row in agencies.items()} == {
        **{name: name for name in agencies}, "HCFA": None,
    }
    hcfa = agencies["HCFA"]
    assert (hcfa["successor_id"], hcfa["succession_date"]) == (agencies["CMS"]["id"], "2001-06-29")
    assert hcfa["succession_event_id"] == f"{view.view_id}#event:fr559"
    assert all(row["successor_id"] is None for name, row in agencies.items() if name != "HCFA")
    assert (agencies["ACF"]["id"], agencies["ACF"]["parent_id"]) == (49, agencies["HHS"]["id"])
    assert (agencies["ATF"]["id"], agencies["ATF"]["parent_id"]) == (19, agencies["DOJ"]["id"])
    assert (agencies["FAA"]["id"], agencies["FAA"]["parent_id"]) == (159, agencies["DOT"]["id"])
    assert agencies["EPA"]["parent_id"] is None


@pytest.mark.parametrize("member", [
    "view-manifest.json", "tables/agency-registry-organizations.parquet", "tables/agency-registry-events.parquet",
])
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
    organizations, = (member for member in pin["members"] if member["path"].endswith("organizations.parquet"))
    organizations["rowCount"] = 471
    pin_path = tmp_path / "pin.json"
    pin_path.write_text(json.dumps(pin), encoding="utf-8")
    with pytest.raises(ValueError, match="disagrees with the pin"):
        load_agency_view(pin_path=pin_path)


def test_seed_agencies_refuses_a_parent_outside_the_selection() -> None:
    with pytest.raises(ValueError, match="outside the seed selection"):
        seed_agencies(load_agency_view(), (19,))


def test_seed_agencies_refuses_an_agency_with_several_successors() -> None:
    # The ICC (543) was succeeded by the Surface Transportation Board (481) and DOT (492).
    with pytest.raises(ValueError, match="543 has 2 current successors"):
        seed_agencies(load_agency_view(), (481, 492, 543))


def test_seed_agencies_refuses_a_successor_outside_the_selection() -> None:
    with pytest.raises(ValueError, match="successor 45 outside the seed selection"):
        seed_agencies(load_agency_view(), (221, 559))
