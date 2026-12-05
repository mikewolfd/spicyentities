"""The landing's negative judgements (P2's hand-verified wrong-person DIME pairs, plan D6), owner rulings and
the insider issuance decision."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path

import pytest

from spicyentities.guards import METHOD_VERSION_PATTERN
from spicyentities.landing import (
    GRADE_P2,
    INTERNAL,
    NEGATIVE_ACTOR,
    P2_NEGATIVE_METHOD,
    Assertion,
    _Lander,
    _repository_ledger,
    landed,
    person_issuance,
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
    lander = _Lander(frozenset())
    rid, icpsr = ("bonica_rid", "cand1610"), ("icpsr", "4851")
    at = datetime(2026, 12, 4, tzinfo=UTC)
    lander.negative("person", rid, icpsr, GRADE_P2, P2_NEGATIVE_METHOD, at, "verified different")
    lander.assert_pair(Assertion("person", icpsr, rid, GRADE_P2, "dime-v5@5.0", at, "DIME v5 again", "record 1",
                                 "p2-judgements"))
    lander.settle_judgements(lambda anchor: INTERNAL)
    assert [j["judgement"] for j in lander.landing.judgements] == ["negative"]
    queued, = lander.landing.queue
    assert (queued["category"], queued["proposed"]) == ("contradicts-negative", "positive")


def test_only_the_superseded_rows_are_retracted_at_the_owner_ruling() -> None:
    """F3: the five rows retracted at the ruling are exactly the bundle judgements OWNER_SUPERSEDED names."""
    from spicyentities.guards import judgement_id
    from spicyentities.landing import OWNER_AT, OWNER_SUPERSEDED

    retracted = {judgement_id(j["kind"], j["left"], j["right"], j["created_at"]): j
                 for j in landed().judgements if j.get("retracted_at")}
    assert set(retracted) == set(OWNER_SUPERSEDED.values())
    assert all(j["retracted_at"] == OWNER_AT >= j["created_at"] for j in retracted.values())


def test_a_later_assertion_of_an_owner_pair_goes_to_review_never_retracted() -> None:
    """F3: a later bundle assertion of the UAB pair contradicts the owner's negative and goes to review
    (contradicts-negative); a later one of an owner-positive pair waits beside the owner's row. Neither is
    retracted on the ruling's date, which would date a retraction before its row."""
    lander = _Lander(frozenset())
    lander.owner_negatives()
    later = datetime(2027, 1, 15, tzinfo=UTC)
    uab = (("ror", "https://ror.org/036554539"), ("wikidata_org", "Q7895038"))
    caribbean = (("ipeds_unitid", "241377"), ("wikidata_org", "Q5039438"))
    for left, right in (uab, caribbean):
        lander.assert_pair(Assertion("organization", right, left, "E3", "upstream-crosswalk@wikidata-sparql-20270115",
                                     later, "Wikidata again", "later record", "p5-judgements"))
    lander.settle_judgements(lambda anchor: INTERNAL)
    assert [(j["judgement"], j.get("retracted_at")) for j in lander.landing.judgements] == [("negative", None)]
    assert {(q["right_source_identifier"], q["category"]) for q in lander.landing.queue} == {
        ("Q7895038", "contradicts-negative"), ("Q5039438", "owner-adjudicated-pair")}
    assert lander.superseded_settled == set()


@pytest.mark.parametrize("name", ["Acme S.A.", "Prosus N.V.", "Acme S.A. de C.V.", "Next Alt S.a.r.l.",
                                  "Bpifrance Investissement S.A.S.", "Delta & Co.", "Gamma L.L.C."])
def test_an_unseen_dotted_suffix_owner_is_reviewed_not_minted(name: str) -> None:
    """F1: a dotted corporate suffix at the end of the name (or before a space) is an organization marker; an
    owner the ledger never issued is held, one it issued is kept pending review (append-only)."""
    assert person_issuance(name, org_holds_cik=False, issued=False) == (["organization marker in the name"], False)
    assert person_issuance(name, org_holds_cik=False, issued=True) == (["organization marker in the name"], True)


@pytest.mark.parametrize("name", ["", "   "])
def test_an_unseen_blank_name_owner_is_reviewed_not_minted(name: str) -> None:
    assert person_issuance(name, org_holds_cik=False, issued=False) == (["blank name"], False)


def test_a_person_shaped_owner_mints() -> None:
    for name in ("Jane Q. Doe", "Sam Agnew", "Coco Example"):
        assert person_issuance(name, org_holds_cik=False, issued=False) == ([], True)
    assert person_issuance("Jane Q. Doe", org_holds_cik=True, issued=False) == (
        ["a landed sec organization holds the CIK"], False)


def test_the_landing_decides_issuance_against_the_callers_ledger(tmp_path: Path) -> None:
    """F2: seed_entity_anchors resolves against the ledger it is given, and the landing's issuance decisions read
    that same ledger. With an empty ledger no doubted insider was ever issued, so none is minted or missing; the
    repository ledger keeps them (already issued, pending review)."""
    from spicyentities.build import seed_entity_anchors

    held = {q["left_source_identifier"] for q in landed().queue if q["category"] == "sec-person-review"}
    assert held and {("person", "sec_person", cik) for cik in held} <= set(_repository_ledger().by_anchor)
    missing = seed_entity_anchors(tmp_path / "ledger" / "entity-ids.jsonl")
    assert missing  # every seed anchor is new to an empty ledger ...
    assert not {anchor for anchor in missing if anchor[1] == "sec_person" and anchor[2] in held}  # ... but these


def test_the_owner_memo_is_an_adjudication_file_that_decides_its_datasets() -> None:
    """F5: est-a-reverify is the owner's adjudication file, with no publisher URL (it once named Bartlett's FEC
    page), and it reaches the sources of the judgement, organization and lifecycle versions it decides."""
    from spicyentities.build import DECIDING_INPUTS
    from spicyentities.bundles import OWNER_FILES, load_pins
    from spicyentities.landing import OWNER_EVIDENCE

    assert load_pins()[OWNER_EVIDENCE].source_url is None
    assert OWNER_FILES == {OWNER_EVIDENCE: "owner_adjudication_file"}
    for alias in ("linked/entity-judgements", "linked/organizations", "linked/entity-lifecycle-events"):
        assert OWNER_EVIDENCE in DECIDING_INPUTS[alias], alias
