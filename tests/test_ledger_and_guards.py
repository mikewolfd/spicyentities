"""The ID ledger issues opaque IDs once; the guards read multiplicity from RefSpec's definitions."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from spicyentities.build import seed_entity_anchors
from spicyentities.guards import NON_MERGE_KEY_SYSTEMS, SYSTEM_DEFINITIONS, definition_multiplicity, once_per_entity_systems
from spicyentities.ledger import ID_PATTERN, LEDGER_PATH, issue, load_ledger


def test_committed_ledger_issues_every_seed_anchor_an_opaque_id() -> None:
    ledger = load_ledger()
    anchors = seed_entity_anchors()
    ids = [ledger.id_for(*anchor) for anchor in anchors]
    assert len(set(ids)) == len(ids) == len(ledger.by_anchor)
    assert all(ID_PATTERN.fullmatch(entity_id) for entity_id in ids)
    # Opaque: no ID carries any part of a name or identifier it was issued for.
    for (_, _, identifier), entity_id in zip(anchors, ids, strict=True):
        assert identifier.lower() not in entity_id


def test_issue_appends_once_and_the_chain_refuses_edits(tmp_path: Path) -> None:
    path = tmp_path / "ids.jsonl"
    shutil.copy(LEDGER_PATH, path)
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


def test_missing_anchor_points_at_issuance() -> None:
    with pytest.raises(KeyError, match="issue-seed"):
        load_ledger().id_for("person", "bioguide", "X000000")


def test_once_per_entity_systems_follow_the_refspec_multiplicity() -> None:
    assert once_per_entity_systems() == (
        "bioguide", "fec_committee", "fjc", "lda_registrant", "nppes", "regulations_gov_agency", "sam", "sec",
    )
    assert {system: definition_multiplicity(SYSTEM_DEFINITIONS[system])
            for system in ("ein", "fec_candidate", "lda_client")} == dict.fromkeys(("ein", "fec_candidate", "lda_client"), "multiple")
    assert NON_MERGE_KEY_SYSTEMS == ("ein",)
    assert "never a merge key" in json.dumps(json.loads(
        (Path(__file__).parents[1] / "datamap/definitions/ein.json").read_bytes()))
