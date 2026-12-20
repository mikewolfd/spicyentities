"""The datamap's shared resources match the installed refspec package; pinned inputs refuse changed bytes."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from refspec.spicyentities.definitions import DEFINITIONS_DIR

from spicyentities.agencies import (
    AGENCY_HISTORY_PATH,
    AGENCY_VIEW_DIR,
    AGENCY_VIEW_PIN_PATH,
    load_agency_history,
    load_agency_view,
    seed_agencies,
)
from spicyentities.build import CATALOG_USED_DEFINITIONS
from spicyentities.bundles import Pins
from spicyentities.paths import DATAMAP_ROOT

from _artifacts import require_ledger_shards, require_phase2_bundles

_EMPTY_PINS = Pins({}, ("test", ""))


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
    assert len(view.events) == 39
    # RefSpec tools/build_agency_registry_view.py VIEW_MANIFEST_SHA256 (REF-089, View 1.9).
    assert view.manifest_sha256 == "sha256:33eff691dd5ca0157d68484c7d06f8d65761ece54114bd8b3d7e06d8d422559c"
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
    # Successions follow the events: 10 renames (13 less the three absorptions), the ICC split, MedPAC's merger,
    # ACDA's transfer to State.
    assert sum(row["successor_id"] is not None for row in every) == 10
    assert (by_id[543]["fate"]["kind"], by_id[543]["fate"]["results"]) == ("split", [481, 492])
    assert {by_id[fr]["fate"]["kind"] for fr in (407, 440)} == {"merged"}
    assert (by_id[31]["fate"]["kind"], by_id[31]["fate"]["results"]) == ("transfer", [476])
    # REF-084 (G2, OWNER-BATCH C3-C5): OTS splits four ways; NCLIS and TDPOB carry functions_taken, so they are
    # transfers into bodies that already existed, never renames.
    assert (by_id[489]["fate"]["kind"], by_id[489]["fate"]["results"], by_id[489]["fate"]["date"]) == (
        "split", [80, 164, 188, 573], "2011-10-19")
    assert (by_id[320]["fate"]["kind"], by_id[320]["fate"]["results"], by_id[320]["fate"]["date"]) == (
        "transfer", [591], "2010-12-22")
    assert (by_id[488]["fate"]["kind"], by_id[488]["fate"]["results"], by_id[488]["fate"]["date"]) == (
        "transfer", [497], "1998-10-28")
    # G2-Q1: the three whole-agency events the view seals without functions are absorptions, not renames.
    assert {fr: (by_id[fr]["fate"]["kind"], by_id[fr]["fate"]["results"], by_id[fr]["successor_id"])
            for fr in (306, 557, 175)} == {306: ("transfer", [212], None), 557: ("transfer", [91], None),
                                           175: ("transfer", [174], None)}
    # Owner D: SO 3451's merger of BOEM and BSEE into MMA is applied open: both stay current, with a dated merge.
    for fr in (575, 576):
        assert by_id[fr]["fate"] is None and by_id[fr]["successor_id"] is None
        assert (by_id[fr]["open_succession"]["kind"], by_id[fr]["open_succession"]["results"]) == (
            "succeeded-open", [627])
    assert sum(row["open_succession"] is not None for row in every) == 2
    # C1/C2: the pinned history's termination facts retire three agencies with no successor.
    assert {fr: (by_id[fr]["fate"]["kind"], by_id[fr]["fate"]["results"], by_id[fr]["fate"]["date"])
            for fr in (400, 496, 484)} == {400: ("terminated", [], "2004-10-01"), 496: ("terminated", [], "1996-10-11"),
                                           484: ("terminated", [], "2007-08-09")}
    assert by_id[400]["fate"]["evidence"] == (
        "https://www.govinfo.gov/content/pkg/STATUTE-118/pdf/STATUTE-118-Pg1137.pdf"
        "#sha256:b2b09293ccb08fcb9b38f45c571d5f6dff5813334c6de504d06157cf973c69a2")
    assert sum(row["fate"] is not None and row["fate"]["kind"] == "terminated" for row in every) == 3
    # Held and dropped C1 rows and the Fiscal Commission (B4) are untouched.
    for fr in (348, 582, 252, 341, 391, 50, 549, 70, 317):
        assert by_id[fr]["fate"] is None and by_id[fr]["successor_id"] is None, fr
    # Batch 3 bridges: OA on FR 2, MMA on FR 627; an agency with two regulations.gov codes holds neither.
    assert (by_id[2]["regulations_gov_code"], by_id[627]["regulations_gov_code"]) == ("OA", "MMA")
    assert by_id[78]["regulations_gov_codes"] == ["CDFI", "CDFIF"] and by_id[78]["regulations_gov_code"] is None


def test_agency_fiscal_codes_are_namespaced_and_cgac_never_an_identifier() -> None:
    from spicyentities.agencies import agency_records

    view = load_agency_view()
    records = agency_records(view, seed_agencies(view), _EMPTY_PINS)
    assert len(records["fiscal"]) == 2161
    assert all(row["value"].startswith(f"urn:ref:{row['namespace']}:") for row in records["fiscal"])
    assert {row["namespace"] for row in records["fiscal"] if row["kind"] == "attribute"} == {"cgac", "frec"}
    # Only FPDS codes of bridged Federal Hierarchy records become entity identifiers.
    # E3 section 14: the dual regulations.gov codes are claims too (regulations_gov_agency is multiple).
    assert {claim["source_system"] for claim in records["claims"]} == {
        "federal_hierarchy_org", "ecfr_agency", "opm_subelement", "fpds_agency", "lcnaf", "federal_register_agency",
        "regulations_gov_agency"}
    assert sorted(c["source_identifier"] for c in records["claims"] if c["source_system"] == "regulations_gov_agency") == [
        "ACHP", "CDFI", "CDFIF", "CISA", "CNCS", "CORP", "FPPO", "HPAC", "OFPP"]
    assert sum(claim["source_system"] == "lcnaf" for claim in records["claims"]) == 79


def test_hierarchy_component_cannot_claim_the_parent_code_or_an_fr_bridge() -> None:
    from dataclasses import replace

    from spicyentities.agencies import COMPONENTS_MEMBER, fh_bridged_agencies

    view = load_agency_view()
    body, (component,) = view.members[COMPONENTS_MEMBER]
    for change in ({"regulations_gov_code": "DHS"}, {"resource_iri": next(iter(fh_bridged_agencies(view)))}):
        planted = replace(view, members={**view.members, COMPONENTS_MEMBER: (body, ({**component, **change},))})
        with pytest.raises(ValueError, match="Conflicting component"):
            seed_agencies(planted)


def test_agency_fiscal_codes_refuse_a_bare_code() -> None:
    from dataclasses import replace

    from spicyentities.agencies import FISCAL_CODES_MEMBER, agency_records

    view = load_agency_view()
    body, rows = view.members[FISCAL_CODES_MEMBER]
    bare = ({**rows[0], "value": rows[0]["value"].rsplit(":", 1)[1]}, *rows[1:])
    planted = replace(view, members={**view.members, FISCAL_CODES_MEMBER: (body, bare)})
    with pytest.raises(ValueError, match="not a namespaced"):
        agency_records(planted, seed_agencies(planted), _EMPTY_PINS)


@pytest.mark.parametrize("member", [
    "view-manifest.json", "tables/agency-registry-organizations.parquet", "tables/agency-registry-events.parquet",
    "tables/agency-registry-fiscal-codes.parquet", "tables/agency-registry-current-successors.parquet",
    "tables/agency-registry-components.parquet",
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


def test_agency_history_refuses_changed_bytes(tmp_path: Path) -> None:
    copy = tmp_path / AGENCY_HISTORY_PATH.name
    copy.write_bytes(AGENCY_HISTORY_PATH.read_bytes().replace(b"2004-10-01", b"2004-10-02"))
    with pytest.raises(ValueError, match="pinned sha256"):
        load_agency_history(copy)


def test_a_termination_fact_never_overrides_a_succession_event() -> None:
    view = load_agency_view()
    fact, = (fact for fact in load_agency_history() if fact["agency"] == 400)
    with pytest.raises(ValueError, match="489 has a termination fact and a succession event"):
        seed_agencies(view, history=(*load_agency_history(), {**fact, "agency": 489}))
    with pytest.raises(ValueError, match="names a recipient"):
        seed_agencies(view, history=({**fact, "recipient": 591},))


def test_a_view_that_changes_judged_rows_refuses_until_its_judgements_are_redated() -> None:
    from dataclasses import replace

    from spicyentities.agencies import BRIDGES_MEMBER, JUDGEMENT_METHOD, ORGANIZATIONS_MEMBER, agency_records

    previous = AGENCY_VIEW_DIR.parent / "agency-registry-view-1.8"
    old = load_agency_view(previous, previous.parent / f"{previous.name}.pin.json")
    original = agency_records(old, seed_agencies(old), _EMPTY_PINS)["judgements"]
    view = load_agency_view()
    records = agency_records(view, seed_agencies(view), _EMPTY_PINS)
    kept = [row for row in records["judgements"] if row["method"] == JUDGEMENT_METHOD]
    assert len(kept) == len(original) == 596
    assert all(row in kept for row in original)
    new = [row for row in records["judgements"] if row["method"] == "agency-registry-view@1.9"]
    assert len(new) == len(records["judgements"]) - len(kept) == 29
    for row in new:
        assert row["grade"] == "E4" and row["right"][0] == "federal_hierarchy_org"
        assert row["created_at"].date().isoformat() == "2026-12-20"
        assert view.view_id + "#" in row["rationale"]
    codes = {c["source_identifier"]: c["holder_identifier"] for c in records["claims"]
             if c["source_system"] == "fpds_agency"}
    assert len(codes) == 42
    assert codes["0500"] == "government-accountability-office"
    assert codes["7000"] == "homeland-security-department"
    assert "7061" not in codes  # CISA remains a separate component.

    body, rows = view.members[BRIDGES_MEMBER]
    prior, added = rows[0], next(r for r in rows if r["candidate_id"] == "same:fr20:fh:300000042")
    for target in (prior, added):
        altered = tuple({**r, "reasoning": "changed"} if r is target else r for r in rows)
        for tamper in (altered, tuple(r for r in rows if r is not target), (*rows, target)):
            planted = replace(view, members={**view.members, BRIDGES_MEMBER: (body, tamper)})
            with pytest.raises(ValueError, match="changes judged rows"):
                agency_records(planted, seed_agencies(planted), _EMPTY_PINS)
    body, rows = view.members[ORGANIZATIONS_MEMBER]
    renamed = tuple({**row, "slug": "renamed-" + row["slug"]} if row["fr_id"] == 12 else row for row in rows)
    planted = replace(view, members={**view.members, ORGANIZATIONS_MEMBER: (body, renamed)})
    with pytest.raises(ValueError, match="changes judged rows"):
        agency_records(planted, seed_agencies(planted), _EMPTY_PINS)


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
    require_phase2_bundles()
    require_ledger_shards()
    from spicyentities._seed_data import _entity_specs
    from spicyentities.bundles import load_pins
    from spicyentities.ledger import load_ledger

    agencies = seed_agencies(load_agency_view())
    specs = {spec["anchor"]: spec for spec in _entity_specs(agencies, "YLQMY5SGNE55", "3M COMPANY", None, load_pins())
             if spec["anchor"][0] == "federal_agencies"}
    held = {(value, vt is None) for spec in specs.values()
            for system, value, _, _, vt in spec["identifiers"] if system == "federal_register_agency"}
    assert len(held) == 473 and {value for value, _ in held} == {str(row["id"]) for row in agencies}
    usda, = (spec for spec in specs.values() if ("federal_register_agency", "12", False, None, None)
             in spec["identifiers"])
    assert usda["anchor"] == ("federal_agencies", "agriculture-department")
    assert load_ledger().id_for("organization", *usda["anchor"])  # the issued ID, never re-issued


def test_receiving_functions_does_not_start_an_agency() -> None:
    """R7: only a rename (successor_id) starts an agency; a body that receives another's functions keeps no derived
    start. G2-Q1: USGS, CNCS and FHFA absorbed NBS, ACTION and FHFB, so they no longer start on 1996-10-01,
    1994-04-04 and 2009-07-30 (FHFA existed from 2008-07-30); 10 renames remain."""
    from spicyentities._seed_data import _agency_rows

    agencies = seed_agencies(load_agency_view())
    rows = {row["fr_numeric_id"]: row for row in _agency_rows(agencies, "0" * 64)}
    # State (ACDA, USIA), DOT (ICC), FDIC (RTC, OTS), Treasury (TDPOB), IMLS (NCLIS), OCC, FRS and CFPB (OTS),
    # USGS (NBS), CNCS (ACTION), FHFA (FHFB).
    for recipient in (476, 492, 164, 497, 591, 80, 188, 573, 212, 91, 174):
        assert rows[recipient]["start_date"] is None, recipient
    renamed_into = {row["successor_id"] for row in agencies if row["successor_id"] is not None}
    assert {fr for fr, row in rows.items() if row["start_date"] is not None} == renamed_into
    assert len(renamed_into) == 10
    # The ended agencies are INACTIVE with their dated end; BOEM and BSEE stay open while FR issues them (owner D).
    assert {fr: (rows[fr]["status"], str(rows[fr]["end_date"])) for fr in (489, 320, 488, 400, 496, 484, 306)} == {
        489: ("INACTIVE", "2011-10-19"), 320: ("INACTIVE", "2010-12-22"), 488: ("INACTIVE", "1998-10-28"),
        400: ("INACTIVE", "2004-10-01"), 496: ("INACTIVE", "1996-10-11"), 484: ("INACTIVE", "2007-08-09"),
        306: ("INACTIVE", "1996-10-01")}
    assert all((rows[fr]["status"], rows[fr]["end_date"]) == (None, None) for fr in (575, 576))
