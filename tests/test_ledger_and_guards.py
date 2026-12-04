"""The ID ledger issues opaque IDs once; the guards read multiplicity from RefSpec's definitions."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from spicyentities._seed_data import seed_claims
from spicyentities.agencies import load_agency_view, seed_agencies
from spicyentities.build import seed_entity_anchors
from spicyentities.guards import (
    NON_MERGE_KEY_SYSTEMS,
    SYSTEM_DEFINITIONS,
    anchor_recovery_systems,
    definition_multiplicity,
    once_per_entity_systems,
)
from spicyentities.ledger import ID_PATTERN, LEDGER_PATH, EntityClaim, head_path_for, issue, load_ledger


def _copy_ledger(tmp_path: Path) -> Path:
    path = tmp_path / "ids.jsonl"
    shutil.copy(LEDGER_PATH, path)
    shutil.copy(head_path_for(LEDGER_PATH), head_path_for(path))
    return path


def _seed_claims(agencies=None):
    return seed_claims(agencies or seed_agencies(load_agency_view()), "YLQMY5SGNE55", "3M COMPANY")


def test_committed_ledger_issues_every_seed_anchor_an_opaque_id() -> None:
    ledger = load_ledger()
    assert seed_entity_anchors() == []
    anchors = [(claim.kind, *claim.anchor) for claim in _seed_claims()]
    ids = [ledger.id_for(*anchor) for anchor in anchors]
    assert len(set(ids)) == len(ids) == len(ledger.by_anchor)
    assert all(ID_PATTERN.fullmatch(entity_id) for entity_id in ids)
    # Opaque: no ID carries any part of a name or identifier it was issued for.
    for (_, _, identifier), entity_id in zip(anchors, ids, strict=True):
        assert identifier.lower() not in entity_id


def test_issue_appends_once_and_the_chain_refuses_edits(tmp_path: Path) -> None:
    path = _copy_ledger(tmp_path)
    before = path.read_bytes()
    existing = next(iter(load_ledger(path).by_anchor))
    assert issue([existing], path) == []
    assert path.read_bytes() == before
    new, = issue([("person", "bioguide", "X999993")], path, now=datetime(2026, 12, 4, tzinfo=UTC))
    assert path.read_bytes().startswith(before)
    assert load_ledger(path).id_for("person", "bioguide", "X999993") == new

    lines = path.read_bytes().splitlines(keepends=True)
    record = json.loads(lines[0])
    record["entity_id"] = "org:" + "0" * 16
    path.write_bytes((json.dumps(record, sort_keys=True) + "\n").encode() + b"".join(lines[1:]))
    with pytest.raises(ValueError, match="chain broken at line 2"):
        load_ledger(path)
    path.write_bytes(b"".join(lines[:3] + lines[4:]))
    with pytest.raises(ValueError, match="chain broken at line 4"):
        load_ledger(path)


def test_shortened_ledger_is_refused_against_its_pinned_head(tmp_path: Path) -> None:
    path = _copy_ledger(tmp_path)
    lines = path.read_bytes().splitlines(keepends=True)
    path.write_bytes(b"".join(lines[:-1]))
    with pytest.raises(ValueError, match=f"pinned head is line {len(lines)} "):
        load_ledger(path)
    with pytest.raises(ValueError, match="pinned head"):
        issue([("person", "bioguide", "X999993")], path)


def test_a_later_rename_keeps_the_issued_entity_id(tmp_path: Path) -> None:
    """Simulate CMS renamed after the seed: the new slug resolves to CMS's issued ID, nothing is minted."""
    ledger = load_ledger()
    agencies = seed_agencies(load_agency_view())
    cms_id = ledger.id_for("organization", "federal_agencies", "centers-for-medicare-medicaid-services")
    cms = next(row for row in agencies if row["short_name"] == "CMS")
    renamed = {**cms, "id": 9045, "slug": "medicare-and-medicaid-administration",
               "name": "Medicare and Medicaid Administration", "short_name": "MMA", "regulations_gov_code": "MMA"}
    cms.update(successor_id=9045, succession_event_id="test#event:cms-rename", succession_date="2030-01-01")
    claims = _seed_claims([*agencies, renamed])
    resolved, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    assert missing == []
    assert resolved[("federal_agencies", "medicare-and-medicaid-administration")] == cms_id
    assert ("federal_agencies", "centers-for-medicare-medicaid-services") not in resolved
    path = _copy_ledger(tmp_path)
    assert issue([(claim.kind, *claim.anchor) for claim in missing], path) == []


def test_missing_anchor_points_at_issuance() -> None:
    with pytest.raises(KeyError, match="issue-seed"):
        load_ledger().id_for("person", "bioguide", "X000000")


def test_once_per_entity_systems_follow_the_refspec_multiplicity() -> None:
    assert once_per_entity_systems() == (
        "bioguide", "bonica_rid", "cspan", "fdic_cert", "fec_committee", "fjc", "google_entity_id", "govtrack",
        "ipeds_unitid", "lei", "lis", "maplight", "nppes", "opeid", "opensecrets", "pictorial",
        "regulations_gov_agency", "ror", "sam", "sec", "thomas", "votesmart", "wikidata", "wikidata_org",
    )
    # lda_registrant is multiple since RefSpec 10b0cf84 (ss-cx8b: upstream collisions); page titles,
    # re-issued bioguides, ICPSR codes and fund series never merge.
    multiple = ("ballotpedia", "bioguide_previous", "ein", "fec_candidate", "house_history", "icpsr", "lda_client",
                "lda_registrant", "sec_series", "wikipedia")
    assert {system: definition_multiplicity(SYSTEM_DEFINITIONS[system]) for system in multiple} == dict.fromkeys(
        multiple, "multiple")
    assert NON_MERGE_KEY_SYSTEMS == ("ein",)
    assert "never a merge key" in json.dumps(json.loads(
        (Path(__file__).parents[1] / "datamap/definitions/ein.json").read_bytes()))


def test_a_shared_ein_never_recovers_another_entitys_id() -> None:
    """A new SEC registrant carrying the sponsor's EIN, with the sponsor absent: it needs a new ID."""
    claim = EntityClaim("organization", ("sec", "9999999977"), (("sec", "9999999977"), ("ein", "999999902")))
    resolved, missing = load_ledger().resolve([claim], recovery_systems=anchor_recovery_systems())
    assert (resolved, missing) == ({}, [claim])
    assert "ein" not in anchor_recovery_systems() and "fec_candidate" not in anchor_recovery_systems()


def test_interrupted_issuance_recovers_one_line_and_refuses_two(tmp_path: Path, caplog) -> None:
    path = _copy_ledger(tmp_path)
    head = head_path_for(path)
    pinned = head.read_bytes()
    n = json.loads(pinned)["seq"]
    issue([("person", "bioguide", "X999993")], path)
    head.write_bytes(pinned)  # crash window: the line is synced, the pin was not replaced
    with caplog.at_level("WARNING"):
        assert load_ledger(path).id_for("person", "bioguide", "X999993")
    assert f"repaired head pin from line {n} to {n + 1}" in caplog.text
    assert json.loads(head.read_bytes())["seq"] == n + 1
    head.write_bytes(pinned)
    issue([("person", "bioguide", "X999994")], path)  # issuance repairs, then appends
    assert json.loads(head.read_bytes())["seq"] == n + 2
    head.write_bytes(pinned)  # now stale by two
    with pytest.raises(ValueError, match=f"pinned head is line {n} "):
        load_ledger(path)
    with pytest.raises(ValueError, match=f"pinned head is line {n} "):
        issue([("person", "bioguide", "X999995")], path)
