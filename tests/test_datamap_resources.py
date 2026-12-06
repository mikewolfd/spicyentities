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


def test_agency_view_pin_loads_every_agency_with_codes_and_the_hcfa_rename() -> None:
    view = load_agency_view()
    assert len(view.rows) == 473
    assert len(view.events) == 33
    # RefSpec tools/build_agency_registry_view.py VIEW_MANIFEST_SHA256 (REF-083, View 1.6).
    assert view.manifest_sha256 == "sha256:82fc41f5fec7527d7c8a2e60909f69fd7030d049643623035c184268f300e40e"
    every = seed_agencies(view)
    assert len(every) == 473
    by_id = {row["id"]: row for row in every}
    agencies = {by_id[fr]["short_name"]: by_id[fr] for fr in (19, 45, 49, 145, 159, 221, 268, 492, 559)}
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
    # Successions follow the events: 13 renames, the ICC split, MedPAC's merger, ACDA's transfer to State.
    assert sum(row["successor_id"] is not None for row in every) == 13
    assert (by_id[543]["fate"]["kind"], by_id[543]["fate"]["results"]) == ("split", [481, 492])
    assert {by_id[fr]["fate"]["kind"] for fr in (407, 440)} == {"merged"}
    assert (by_id[31]["fate"]["kind"], by_id[31]["fate"]["results"]) == ("transfer", [476])
    # SO 3451's merger of BOEM and BSEE into MMA is held: both stay open (REF-083; G2 transition rule pending).
    for fr in (575, 576):
        assert by_id[fr]["fate"] is None and by_id[fr]["successor_id"] is None
        assert by_id[fr]["held_event"]["results"] == [627]
    # Batch 3 bridges: OA on FR 2, MMA on FR 627; an agency with two regulations.gov codes holds neither.
    assert (by_id[2]["regulations_gov_code"], by_id[627]["regulations_gov_code"]) == ("OA", "MMA")
    assert by_id[78]["regulations_gov_codes"] == ["CDFI", "CDFIF"] and by_id[78]["regulations_gov_code"] is None


def test_agency_fiscal_codes_are_namespaced_and_cgac_never_an_identifier() -> None:
    from spicyentities.agencies import agency_records

    view = load_agency_view()
    records = agency_records(view, seed_agencies(view))
    assert len(records["fiscal"]) == 2161
    assert all(row["value"].startswith(f"urn:ref:{row['namespace']}:") for row in records["fiscal"])
    assert {row["namespace"] for row in records["fiscal"] if row["kind"] == "attribute"} == {"cgac", "frec"}
    # Only FPDS codes of bridged Federal Hierarchy records become entity identifiers.
    # E3 section 14: the dual regulations.gov codes are claims too (regulations_gov_agency is multiple).
    assert {claim["source_system"] for claim in records["claims"]} == {
        "federal_hierarchy_org", "ecfr_agency", "opm_subelement", "fpds_agency", "lcnaf", "federal_register_agency",
        "regulations_gov_agency"}
    assert sorted(c["source_identifier"] for c in records["claims"] if c["source_system"] == "regulations_gov_agency") == [
        "ACHP", "CDFI", "CDFIF", "CNCS", "CORP", "FPPO", "HPAC", "OFPP"]
    assert sum(claim["source_system"] == "lcnaf" for claim in records["claims"]) == 79


def test_agency_fiscal_codes_refuse_a_bare_code() -> None:
    from dataclasses import replace

    from spicyentities.agencies import FISCAL_CODES_MEMBER, agency_records

    view = load_agency_view()
    body, rows = view.members[FISCAL_CODES_MEMBER]
    bare = ({**rows[0], "value": rows[0]["value"].rsplit(":", 1)[1]}, *rows[1:])
    planted = replace(view, members={**view.members, FISCAL_CODES_MEMBER: (body, bare)})
    with pytest.raises(ValueError, match="not a namespaced"):
        agency_records(planted, seed_agencies(planted))


@pytest.mark.parametrize("member", [
    "view-manifest.json", "tables/agency-registry-organizations.parquet", "tables/agency-registry-events.parquet",
    "tables/agency-registry-fiscal-codes.parquet",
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


def test_seed_agencies_refuses_a_split_successor_outside_the_selection() -> None:
    # The ICC (543) was split between the Surface Transportation Board (481) and DOT (492).
    with pytest.raises(ValueError, match="543 names successor 492 outside the seed selection"):
        seed_agencies(load_agency_view(), (481, 543))


def test_seed_agencies_refuses_a_successor_outside_the_selection() -> None:
    with pytest.raises(ValueError, match="successor 45 outside the seed selection"):
        seed_agencies(load_agency_view(), (221, 559))


def test_every_agency_carries_its_numeric_fr_id_on_its_issued_entity() -> None:
    """R1: a consumer holding FR 12 joins through linked/entity-identifiers; IDs stay anchored on the slug."""
    from spicyentities._seed_data import _entity_specs
    from spicyentities.ledger import load_ledger

    agencies = seed_agencies(load_agency_view())
    specs = {spec["anchor"]: spec for spec in _entity_specs(agencies, "YLQMY5SGNE55", "3M COMPANY")
             if spec["anchor"][0] == "federal_agencies"}
    held = {(value, vt is None) for spec in specs.values()
            for system, value, _, _, vt in spec["identifiers"] if system == "federal_register_agency"}
    assert len(held) == 473 and {value for value, _ in held} == {str(row["id"]) for row in agencies}
    usda, = (spec for spec in specs.values() if ("federal_register_agency", "12", False, None, None)
             in spec["identifiers"])
    assert usda["anchor"] == ("federal_agencies", "agriculture-department")
    assert load_ledger().id_for("organization", *usda["anchor"])  # the issued ID, never re-issued


def test_receiving_functions_does_not_start_an_agency() -> None:
    """R7: only a rename (successor_id) starts an agency; State, DOT and FDIC keep no derived start. (USGS keeps
    1996-10-01: the view gives NBS -> USGS as a whole-agency succession, which the seed models as a rename.)"""
    from spicyentities._seed_data import _agency_rows

    agencies = seed_agencies(load_agency_view())
    rows = {row["fr_numeric_id"]: row for row in _agency_rows(agencies, "0" * 64)}
    for recipient in (476, 492, 164):  # State (ACDA, USIA), DOT (ICC), FDIC (RTC)
        assert rows[recipient]["start_date"] is None
    renamed_into = {row["successor_id"] for row in agencies if row["successor_id"] is not None}
    assert {fr for fr, row in rows.items() if row["start_date"] is not None} == renamed_into
