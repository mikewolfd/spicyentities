"""The landing's negative judgements: P2's hand-verified wrong-person DIME pairs (plan D6)."""

from __future__ import annotations

import re
from datetime import UTC, datetime

from spicyentities.guards import METHOD_VERSION_PATTERN
from spicyentities.landing import (
    GRADE_P2,
    INTERNAL,
    NEGATIVE_ACTOR,
    P2_NEGATIVE_METHOD,
    Assertion,
    _Lander,
    landed,
)


def test_the_19_wrong_person_dime_pairs_land_as_internal_negatives() -> None:
    landing = landed()
    negatives = [j for j in landing.judgements if j["judgement"] == "negative" and j["actor"] != "owner:adjudication"]
    assert len(negatives) == 19
    # Beside them, the owner's one Category A negative (R14: UAB Medicine's ROR vs the School of Medicine item).
    owner, = (j for j in landing.judgements if j["judgement"] == "negative" and j["actor"] == "owner:adjudication")
    assert (owner["left"], owner["right"], owner["audience"]) == (
        ("ror", "https://ror.org/036554539"), ("wikidata_org", "Q7895038"), INTERNAL)
    assert {(j["actor"], j["method"], j["grade"], j["audience"]) for j in negatives} == {
        (NEGATIVE_ACTOR, P2_NEGATIVE_METHOD, GRADE_P2, INTERNAL)}
    assert re.fullmatch(METHOD_VERSION_PATTERN, P2_NEGATIVE_METHOD)
    assert all(j["left"][0] == "bonica_rid" and j["right"][0] == "icpsr" for j in negatives)
    assert all("flag_voteview_vs_dime_icpsr.csv line" in j["rationale"] for j in negatives)
    # Each names Voteview's own holder of the ICPSR, which the landing indexed on a legislator.
    owners = {(system, value) for spec in landing.specs for system, value, *_ in spec["identifiers"]}
    assert all(j["right"] in owners for j in negatives)
    # Harris (cand143446) vs Biden's 14101, Jesse vs Henry Jackson, both Humphreys and Grant + Hukill (999).
    pairs = {(j["left"][1], j["right"][1]) for j in negatives}
    assert {("cand143446", "14101"), ("cand1610", "4851"), ("cand390", "14516"), ("cand181497", "4728"),
            ("cand138495", "999"), ("cand138602", "999")} <= pairs
    # Never a positive on the same pair.
    positives = {(j["left"], j["right"]) for j in landing.judgements if j["judgement"] == "positive"}
    assert not positives & {(j["left"], j["right"]) for j in negatives}


def test_a_re_asserted_negative_pair_goes_to_the_queue() -> None:
    lander = _Lander()
    rid, icpsr = ("bonica_rid", "cand1610"), ("icpsr", "4851")
    at = datetime(2026, 12, 4, tzinfo=UTC)
    lander.negative("person", rid, icpsr, GRADE_P2, P2_NEGATIVE_METHOD, at, "verified different")
    lander.assert_pair(Assertion("person", icpsr, rid, GRADE_P2, "dime-v5@5.0", at, "DIME v5 again", "record 1",
                                 "p2-judgements"))
    lander.settle_judgements(lambda anchor: INTERNAL)
    assert [j["judgement"] for j in lander.landing.judgements] == ["negative"]
    queued, = lander.landing.queue
    assert (queued["category"], queued["proposed"]) == ("contradicts-negative", "positive")
