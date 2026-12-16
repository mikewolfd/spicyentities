"""The private comparison may veto a link. It cannot authorize one."""

import pytest

from spicyentities import comment_filer_rules as rules


def candidate(**changes):
    return {
        "spelling": "River County Housing Assn Inc",
        "label": "River County Housing Association, Incorporated",
        "registered": True, "uei": "registration", "org_kind": "sam_registrant",
        "status": "active", "audience": "publishable", "alternate": False,
        "locality": "same_zip", "profit": "Non-Profit Organization", **changes,
    }


@pytest.mark.parametrize("changes,expected", [
    ({}, "match"),
    ({"alternate": True}, "match"),
    ({"label": "River County Housing Association LLC"}, "review"),
    ({"other_numbers": True}, "review"),
    ({"other_id": True}, "review"),
    ({"registered": False}, "review"),
    ({"locality": "different_state"}, "review"),
    ({"org_kind": "fec_noncommittee_filer"}, "review"),
    ({"audience": "internal_evidence_only"}, "review"),
    ({"label": "River County", "structure": "U.S. Government Entity"}, "separate"),
    ({"label": "River County Housing", "street_match": True}, "review"),
    ({"label": "River County Housing", "concurrent_filings": True, "street_match": True}, "separate"),
    ({"label": "River County Housing", "concurrent_filings": True, "trade_match": True}, "review"),
    ({"label": "River County Housing", "alternate": True, "concurrent_filings": True}, "review"),
    ({"spelling": "River County Housing Foundation", "label": "River County Housing"}, "separate"),
    ({"spelling": "River County Housing Foundation", "label": "River County Housing FOUN"}, "review"),
    ({"spelling": "River County Volunteer Fire Department", "label": "River County Volunteer Fire",
      "street_match": True, "structure": "U.S. Government Entity"}, "review"),
])
def test_require_independent_identity_evidence(changes, expected):
    assert rules.assess(candidate(**changes))[0] == expected


def test_unresolved_competitors_veto_reuse_and_resolved_incumbents_keep_their_owner():
    pairs = {("a", "x"): dict(assessment="match", basis="local_registered_name", candidate="x"),
             ("b", "x"): dict(assessment="review", basis="similar_or_short_name", candidate="x")}
    assert [kind for _, kind, *_ in rules.resolve(pairs)] == ["held", "held"]
    pairs["b", "x"]["owner"] = "different"
    assert next(rules.resolve(pairs)) == ("a", "reuse", "x", "local_registered_name")
    pairs["a", "y"] = dict(assessment="review", basis="another_number", candidate="y")
    assert next(rules.resolve(pairs))[1] == "held"


def test_approved_candidate_cannot_disappear():
    with pytest.raises(ValueError, match="changed"):
        rules.verify({}, {"decisions": [dict(ein="1", existing=None, comparisons=[{}])]})
