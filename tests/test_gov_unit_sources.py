"""Check the offline government source packet independently of any issued identifiers."""

from collections import Counter
from dataclasses import replace
from datetime import UTC, date
import json
import os
from pathlib import Path

import pytest

from spicyentities.acquisitions.gov_units import (
    COUNTY, COURT, PIN, STATE, _court_parents, _read, _utc, load_units, make_packet,
)
from spicyentities.bundles import Pins, load_pins


def test_wrong_generation_refused_before_opening_any_source():
    with pytest.raises(ValueError, match="Unreviewed"):
        make_packet({"courts": {"bytes": 0, "sha256": "sha256:" + "0" * 64}}, Path("absent"))


def test_court_needs_authority_beyond_the_reported_state():
    resolve = _court_parents([{"State_Abbr": k, "state_full": v}
                              for k, v in (("VA", "Virginia"), ("WV", "West Virginia"), ("OH", "Ohio"))])
    row = dict(name="Hamilton Circuit Court", reported_state="OH", parent_name=None)
    with pytest.raises(ValueError, match="jurisdiction"):
        resolve("hamilton", row)
    assert resolve("hamilton", {**row, "parent_name": "Ohio Circuit Courts"}) == "OH"
    with pytest.raises(ValueError, match="jurisdiction"):
        resolve("hamilton", {**row, "parent_name": "Virginia Circuit Court"})
    assert resolve("wv", dict(name="Court of West Virginia", reported_state=None, parent_name=None)) == "WV"


@pytest.fixture(scope="module")
def pins():
    p = load_pins()
    if not p[PIN].path.is_file():
        pytest.skip("Requires the external GOV-UNITS packet")
    return p


def test_packet_and_sealed_view_refuse_changes(pins, tmp_path):
    body = pins.bytes(PIN)
    changed = tmp_path / "changed.json"
    changed.write_bytes(body[:-1] + b" ")
    with pytest.raises(ValueError, match="differs"):
        load_units(Pins({PIN: replace(pins[PIN], path=changed)}, ("test", "tamper")))
    packet = json.loads(body)
    packet["succession"]["events"][0]["results"].append("51009")
    with pytest.raises(ValueError, match="Unsealed"):
        _read(packet, pins[PIN].sha256, _utc(pins[PIN].fetched_at))


def test_identity_boundaries_and_non_successors(pins):
    evidence = load_units(pins)
    units = {r["anchor"]: r for r in evidence.units}
    codes = {(r["source_system"], r["source_identifier"]): r for r in evidence.codes}
    assert len(units) == len(evidence.units) == 3430
    assert len(codes) == len(evidence.codes) == 3432
    assert Counter(r["unit_kind"] for r in evidence.units) == {
        "state": 50, "district": 1, "territory": 5, "county": 3240, "planning_region": 9,
        "state_court": 118, "territorial_court": 7,
    }
    for row in evidence.units + evidence.codes + evidence.events:
        assert row["source_sha256"] == pins[PIN].sha256
        assert json.loads(row["evidence_locator"])["sha256"].startswith("sha256:")
        assert row["recorded_at"].tzinfo == UTC
        assert row["anchor"] in units
    for old, new, day in (("02270", "02158", "2015-07-01"), ("46113", "46102", "2015-05-01")):
        earlier, later = codes[COUNTY, old], codes[COUNTY, new]
        assert earlier["anchor"] == later["anchor"] == (COUNTY, old)
        assert later["valid_from"] == date.fromisoformat(day)
        assert (later["valid_from"] - earlier["valid_through"]).days == 1
        assert units[COUNTY, old]["valid_through"] is None
    assert units[COUNTY, "51515"]["valid_through"] == date(2013, 6, 30)
    assert units[COUNTY, "51019"]["valid_from"] is None
    assert units[COUNTY, "02130"]["valid_from"] is None
    assert units[COUNTY, "08014"]["valid_from"] == date(2001, 11, 15)
    assert units[COUNTY, "02201"]["valid_through"] == date(2008, 5, 18)
    assert units[COUNTY, "09001"]["valid_through"] == date(2021, 12, 31)
    assert units[COUNTY, "09120"]["valid_from"] == date(2022, 1, 1)
    assert Counter(r["event_kind"] for r in evidence.events) == {
        "rename": 2, "merge": 2, "split": 9, "planningRegion": 19,
    }
    for row in evidence.events:
        assert row["successor"] in units
        assert (row["successor"] == row["anchor"]) == (row["event_kind"] == "rename")
        assert units[row["anchor"]]["parent"] == units[row["successor"]]["parent"]
    assert {(r["effective_on"], r["successor"][1]) for r in evidence.events
            if r["anchor"] == (COUNTY, "02201")} == {
        (date(2008, 5, 19), "02130"), (date(2008, 5, 19), "02198"), (date(2008, 6, 1), "02275"),
    }


def test_original_court_ids_missing_dates_and_holds(pins):
    evidence = load_units(pins)
    units = {r["anchor"]: r for r in evidence.units}
    for key, parent in (("ohcircthamilton", "39"), ("ohctcomplathens", "39"),
                        ("pactcompldelawa", "42"), ("pactcomplwashin", "42"), ("virginislands", "78")):
        assert units[COURT, key]["parent"] == (STATE, parent)
    assert units[COURT, "ohctcomplathens"]["valid_from"] is None
    assert units[COURT, "ohctcomplathens"]["valid_through"] is None
    assert units[COURT, "kyctapphigh"]["valid_through"] == date(1975, 12, 31)
    assert units[COURT, "kyctapp"]["valid_from"] == date(1976, 1, 1)
    assert Counter(r["reason"] for r in evidence.holds) == {
        "outside_court_dates": 18, "attorney_general_reports": 4, "tribal": 4,
    }
    for hold in evidence.holds:
        assert ((COURT, hold["court_id"]) in units) == (hold["reason"] == "outside_court_dates")


def test_retained_original_replay(pins):
    source = os.environ.get("SPICYENTITIES_GOV_UNIT_INPUTS")
    if not source:
        pytest.skip("Set SPICYENTITIES_GOV_UNIT_INPUTS for independent packet replay")
    inputs = Path(source)
    assert make_packet(json.loads(inputs.read_bytes()), inputs.parent / "raw") == pins.bytes(PIN)
