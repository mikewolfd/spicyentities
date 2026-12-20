"""The original conflict and the cut edge are different pieces of evidence."""

from datetime import date
import gzip
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from spicyentities.acquisitions.witness_public_mint import _trigger_evidence
from spicyentities.paths import REPO_ROOT
import importlib.util

spec = importlib.util.spec_from_file_location(
    "reassess", REPO_ROOT / "evaluation/reassess_witnesses.py"
)
review = importlib.util.module_from_spec(spec)
spec.loader.exec_module(review)


def test_actual_hearing_date_and_ambiguity_are_distinct_from_inferred_dates(tmp_path):
    raw = b"<mods><heldDate>2002-04-11</heldDate></mods>"
    digest = sha256(raw).hexdigest()
    item = dict(
        meeting_date=None,
        source="mods",
        digest=digest,
        congress=107,
        package_id=None,
        occasion=None,
    )
    assert review.dates(item, tmp_path) == ("2001", "inferred_congress_start")
    d = tmp_path / digest[:2]
    d.mkdir()
    path = d / (digest + ".gz")
    path.write_bytes(gzip.compress(raw))
    assert review.dates(item, tmp_path) == ("2002-04-11", "mods.heldDate")
    assert review.dates(item | dict(meeting_date=date(2002, 4, 12)), tmp_path) == (
        None,
        "conflicting_or_multiple_days",
    )
    path.write_bytes(gzip.compress(b"<other/>"))
    with pytest.raises(ValueError, match="digest"):
        review.dates(item, tmp_path)


def test_cut_endpoints_cannot_substitute_for_the_walker_trigger():
    a, b = "089fbbf7fa39c775", "2237c1f3207197fc"
    trigger = _trigger_evidence(
        a,
        b,
        {
            a: SimpleNamespace(hearing_date=None, year_basis="package_congress"),
            b: SimpleNamespace(
                hearing_date=date(2024, 12, 11), year_basis="meeting_date"
            ),
        },
    )
    assert trigger["trigger_left_hearing_date"] is None
    assert review.trigger_keys(trigger) == (a, b)
    legacy = {
        "reason": "CUT_TRANSITIVE_CONFLICT:gap",
        "detail": f"cut weakest bridge/edge preventing transitive merge of {a} and {b} (gap)",
    }
    assert review.trigger_keys(legacy) == (a, b)
    with pytest.raises(ValueError, match="Incomplete"):
        _trigger_evidence(a, None, {})
    with pytest.raises(ValueError, match="Unparseable"):
        review.trigger_keys(dict(legacy, detail="missing", queue_id="held"))


def test_changed_year_does_not_clear_a_hold_or_reassign_protected_material(tmp_path):
    rule = "CUT_TRANSITIVE_CONFLICT:transitive_cannot_link:temporal_career_gap_conflict"
    assert review.disposition(["Walker"] * 4, rule, True) == "protected_history"
    assert (
        review.disposition(["Walker"] * 4, rule, False)
        == "needs_corroborated_career_history"
    )
    assert (
        review.disposition(["A", "A", "A", "B"], rule, True)
        == "conflicting_identifiers"
    )
    assert (
        review.disposition(["A"] * 4, "generational_suffix_conflict", False)
        == "independent_conflict"
    )
    assert (
        review.disposition(["A"] * 4, "middle_name_conflict", False)
        == "independent_conflict"
    )
    path = tmp_path / "decisions"
    path.write_text(json.dumps(dict(owner="Fauci", decision="clear")))
    with pytest.raises(ValueError, match="unapproved"):
        review.retention_decisions(path)
