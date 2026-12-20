"""The landing's negative judgements (P2's hand-verified wrong-person DIME pairs, plan D6), owner rulings and
the insider issuance decision."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path

import pytest

from spicyentities.bundles import load_pins
from spicyentities.guards import METHOD_VERSION_PATTERN
from spicyentities.landing import (
    GRADE_P2,
    INTERNAL,
    NEGATIVE_ACTOR,
    P2_NEGATIVE_METHOD,
    PUBLIC,
    Assertion,
    _Lander,
    _repository_ledger,
    capture_detail,
    landed,
    person_issuance,
)

from _artifacts import require_ledger_shards, require_phase2_bundles


def test_the_19_wrong_person_dime_pairs_land_as_internal_negatives() -> None:
    require_phase2_bundles()
    require_ledger_shards()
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
    lander = _Lander(frozenset(), load_pins())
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
    """F3/ss-8pyl: the six rows retracted at the rulings (R14's five, ss-scgs's Heffernan) correspond exactly to the
    six logical pairs in OWNER_VERDICTS, with no brittle hand-pinned OWNER_SUPERSEDED SHA-256 boilerplate."""
    from spicyentities import landing as landing_mod
    from spicyentities.guards import judgement_id
    from spicyentities.landing import OWNER_AT, OWNER_VERDICTS

    assert not hasattr(landing_mod, "OWNER_SUPERSEDED")
    assert not hasattr(landing_mod, "Capture")
    assert not hasattr(landing_mod, "Superseded")
    require_phase2_bundles()
    require_ledger_shards()
    retracted = [j for j in landed().judgements if j.get("retracted_at")]
    retracted_pairs = {(j["kind"], *sorted((j["left"], j["right"]))) for j in retracted}
    expected_pairs = {(kind, *sorted((left, right))) for kind, left, right, *_ in OWNER_VERDICTS}
    assert retracted_pairs == expected_pairs
    assert {judgement_id(j["kind"], j["left"], j["right"], j["created_at"]) for j in retracted} == {
        "jdg-f845d4539da64e8e", "jdg-08fa598e66ed38ef", "jdg-429a6fa420676c4d",
        "jdg-626480b6e621f6fa", "jdg-f0e63fe10847593f", "jdg-0e66f5ca4852d226",
    }
    assert all(j["retracted_at"] == OWNER_AT >= j["created_at"] for j in retracted)


# G1: the five superseded rows as the live catalog recorded them (seed-v21, linked/entity-judgements): pair, grade,
# method, created_at, rationale and audience. Each is rebuilt from its own bundle assertion (and, for 251242, the
# Scorecard corroboration its rationale cites).
_P1771, _P6782 = "upstream-crosswalk@wikidata-sparql-20261204-P1771", "upstream-crosswalk@wikidata-sparql-20261204-P6782"
_RECORDED = (
    ("organization", ("ipeds_unitid", "241377"), ("wikidata_org", "Q5039438"), "E3", _P1771,
     datetime(2026, 12, 4, 19, 33, 32, 747443, tzinfo=UTC),
     "wikidata record Q5039438 asserts wikidata_org Q5039438 = ipeds_unitid 241377 (" + _P1771 + ").", PUBLIC),
    ("person", ("bonica_rid", "cand181237"), ("icpsr", "14100"), "E4", "dime-v4@4.0", datetime(2026, 12, 4, tzinfo=UTC),
     "DIME v4 recipients_all carries ICPSR2=14100 on bonica.rid cand181237 (bartlett, dewey follett, cycles "
     "1980-2016, 6 rows; first at record 1463)", PUBLIC),
    ("organization", ("ipeds_unitid", "251242"), ("opeid", "02608500"), "E2", "upstream-crosswalk@ipeds-hd2002-2024",
     datetime(2026, 12, 4, 19, 31, 44, tzinfo=UTC), "ipeds pairs OPEID 02608500 with UnitID 251242 (years=2002-2002).",
     PUBLIC),
    ("organization", ("ipeds_unitid", "157465"), ("wikidata_org", "Q5243247"), "E3", _P1771,
     datetime(2026, 12, 4, 19, 33, 32, 747443, tzinfo=UTC),
     "wikidata record Q5243247 asserts wikidata_org Q5243247 = ipeds_unitid 157465 (" + _P1771 + ").", PUBLIC),
    ("organization", ("ror", "https://ror.org/036554539"), ("wikidata_org", "Q7895038"), "E3", _P6782,
     datetime(2026, 12, 4, 19, 33, 35, 395213, tzinfo=UTC),
     "wikidata record Q7895038 asserts wikidata_org Q7895038 = ror https://ror.org/036554539 (" + _P6782 + ").",
     INTERNAL),
    # ss-scgs: Heffernan, the congress-legislators row the owner's SAME supersedes (Voteview corroborates it).
    ("person", ("bioguide", "H000443"), ("icpsr", "4279"), "E4",
     "upstream-crosswalk@feb08e19f01fbdb257645874b700e6f5ed24ccec", datetime(2026, 12, 4, 19, 29, 53, tzinfo=UTC),
     "unitedstates/congress-legislators@feb08e19f01f legislators-historical.yaml:296445 lists icpsr=4279 under id for "
     "bioguide H000443", PUBLIC),
)
_SCORECARD = "upstream-crosswalk@scorecard-11022026-CW"
# I5: each recorded row's source locator as the real intake reads it (by the pair's right side).
_LOCATORS = {"Q5039438": "item=Q5039438 P1771", "14100": "record 1463", "02608500": "hd2002.csv:line 5455",
             "Q5243247": "item=Q5243247 P1771", "Q7895038": "item=Q7895038 P6782",
             "4279": "legislators-historical.yaml:296445"}
_VOTEVIEW = "voteview@2026-11-30"
_ALSO = {"jdg-429a6fa420676c4d": f" Also asserted by {_SCORECARD}.", "jdg-0e66f5ca4852d226": f" Also asserted by {_VOTEVIEW}."}


def _owner_lander() -> tuple[_Lander, list[Assertion]]:
    """A lander whose index holds each owner-positive pair on one entity, and the recorded assertions."""
    from spicyentities.landing import OWNER_VERDICTS

    lander = _Lander(frozenset(), load_pins())
    lander.owner_negatives()
    for kind, left, right, verdict, *_ in OWNER_VERDICTS:
        if verdict == "positive":
            lander.index.add_entity({"kind": kind, "anchor": left, "row": {"audience": PUBLIC}, "labels": [],
                                     "identifiers": [(*left, True, None, None), (*right, False, None, None)]})
    historical = [Assertion(kind, right, left, grade, method, at, rationale, _LOCATORS[right[1]], "p5-judgements")
                  for kind, left, right, grade, method, at, rationale, _ in _RECORDED]
    historical.append(_scorecard_capture())
    historical.append(Assertion("person", ("icpsr", "4279"), ("bioguide", "H000443"), "E4", _VOTEVIEW,
                                datetime(2026, 12, 4, tzinfo=UTC),
                                "Voteview HSall_members.csv pairs icpsr 4279 with bioguide H000443 (HEFFERNAN, James "
                                "Joseph, congresses 77-82, 6 rows; first at record 27721)", "record 27721",
                                "p2-judgements"))
    return lander, historical


def _scorecard_capture(**changes: object) -> Assertion:
    """The 251242 Scorecard corroboration as the real intake reads it (Crosswalk row 20506), with `changes`."""
    fields = {"created_at": datetime(2026, 12, 4, 22, 35, 17, tzinfo=UTC), "locator": "Crosswalk row 20506",
              "rationale": "scorecard_cw pairs OPEID 02608500 with UnitID 251242 (cw_years=2000,2001,2002;"
                           "match_source=1;addmatch=False).", **changes}
    return Assertion("organization", ("opeid", "02608500"), ("ipeds_unitid", "251242"), "E2", _SCORECARD,
                     fields["created_at"], fields["rationale"], fields["locator"], "p5-judgements")


@pytest.mark.parametrize("later_first", [False, True])
@pytest.mark.parametrize("grade", ["E1", "E5"])  # stronger and weaker than every recorded row
@pytest.mark.parametrize("same_method", [False, True])
def test_a_later_assertion_of_an_owner_pair_goes_to_review_and_leaves_history_unchanged(
        later_first: bool, grade: str, same_method: bool) -> None:
    """G1 (closes ss-96tv): historical and later assertions of each owner pair, together, in both orders and both
    strength orders, through the production completeness check. The five recorded rows come back byte for byte
    (retracted at the ruling), and each later assertion is exactly one review row: contradicts-negative against
    the owner negative, owner-adjudicated-pair beside an owner positive. None is dropped, merged or retracted."""
    from spicyentities.guards import judgement_id
    from spicyentities.landing import OWNER_AT

    lander, historical = _owner_lander()
    later = [Assertion(kind, left, right, grade, method if same_method else "upstream-crosswalk@later-20270115",
                       datetime(2027, 1, 15, tzinfo=UTC), "asserted again", f"later {left[1]}", "p5-judgements")
             for kind, left, right, _, method, *_ in _RECORDED]
    for a in (*later, *historical) if later_first else (*historical, *later):
        lander.assert_pair(a)
    lander.settle_judgements(lambda anchor: PUBLIC)
    lander.superseded_rows_asserted()  # the check land() runs: passes
    rows = {judgement_id(j["kind"], j["left"], j["right"], j["created_at"]): j
            for j in lander.landing.judgements if j["actor"] == "reconciler:ss-kssi"}
    assert {jid: (j["grade"], j["method"], j["created_at"], j["rationale"], j["audience"], j["retracted_at"])
            for jid, j in rows.items()} == {
        judgement_id(kind, left, right, at): (g, m, at, rationale + _ALSO.get(judgement_id(kind, left, right, at), ""),
                                              audience, OWNER_AT)
        for kind, left, right, g, m, at, rationale, audience in _RECORDED}
    assert sorted((q["right_source_identifier"], q["category"], q["evidence_grade"]) for q in lander.landing.queue) == \
        sorted([("14100", "owner-adjudicated-pair", grade), ("Q5039438", "owner-adjudicated-pair", grade),
                ("02608500", "owner-adjudicated-pair", grade), ("Q5243247", "owner-adjudicated-pair", grade),
                ("Q7895038", "contradicts-negative", grade), ("4279", "owner-adjudicated-pair", grade)])


@pytest.mark.parametrize("later_first", [False, True])
@pytest.mark.parametrize("original_present", [True, False])
def test_a_later_capture_by_a_corroborating_method_is_reviewed_not_merged(
        later_first: bool, original_present: bool) -> None:
    """H1/ss-8pyl: a post-ruling Scorecard capture (created_at > OWNER_AT) goes to review as owner-adjudicated-pair
    in either order without displacing the pre-ruling IPEDS row. Dropping the secondary pre-ruling Scorecard
    corroboration no longer breaks landing (no hand-pinned corroboration SHA-256 table)."""
    lander, historical = _owner_lander()
    if not original_present:
        historical = [a for a in historical if a.method != _SCORECARD]
    later = _scorecard_capture(created_at=datetime(2027, 2, 1, tzinfo=UTC), locator="Crosswalk row 20999")
    for a in (later, *historical) if later_first else (*historical, later):
        lander.assert_pair(a)
    assert [(q["category"], q["method_version"], q["locator"]) for q in lander.landing.queue] == [
        ("owner-adjudicated-pair", _SCORECARD, "Crosswalk row 20999")]
    lander.superseded_rows_asserted()


@pytest.mark.parametrize("later_first", [False, True])
def test_two_later_captures_with_one_locator_are_two_review_rows(later_first: bool) -> None:
    """I3: two later Scorecard captures of the 251242 pair by one method and locator, differing only in rationale,
    are two owner-adjudicated-pair rows in either order (neither is dropped, input order decides nothing); an
    identical repeat of one adds no row."""
    lander, historical = _owner_lander()
    at, where = datetime(2027, 2, 1, tzinfo=UTC), "Crosswalk row 20999"
    first = _scorecard_capture(created_at=at, locator=where, rationale="scorecard_cw pairs them (cw_years=2026).")
    second = _scorecard_capture(created_at=at, locator=where, rationale="scorecard_cw pairs them (cw_years=2027).")
    later = [first, second, first]
    for a in (*later, *historical) if later_first else (*historical, *later):
        lander.assert_pair(a)
    rows = [(q["category"], q["locator"], q["detail"]) for q in lander.landing.queue]
    assert sorted(rows) == sorted([("owner-adjudicated-pair", where, capture_detail(first)),
                                   ("owner-adjudicated-pair", where, capture_detail(second))])
    assert len({q["queue_id"] for q in lander.landing.queue}) == 2
    lander.superseded_rows_asserted()


@pytest.mark.parametrize("change", ["locator", "rationale"])
def test_a_refreshed_pre_ruling_capture_lands_without_hand_pinned_sha_tables(change: str) -> None:
    """ss-8pyl: refreshing locator or rationale wording on a pre-ruling capture (created_at <= OWNER_AT) of an
    owner-ruled pair lands cleanly without requiring hand-edited SHA-256 constants, and emits the exact intended
    retracted prior row + owner adjudication."""
    from spicyentities.landing import OWNER_AT

    lander, historical = _owner_lander()
    refreshed = []
    for a in historical:
        if a.pair == ("organization", ("ipeds_unitid", "251242"), ("opeid", "02608500")) and a.method != _SCORECARD:
            refreshed.append(Assertion(
                a.kind, a.left, a.right, a.grade, a.method, a.created_at,
                "ipeds refreshed wording for 251242/02608500." if change == "rationale" else a.rationale,
                "hd2002.csv:line 9999" if change == "locator" else a.locator,
                a.source,
            ))
        else:
            refreshed.append(a)
    for a in refreshed:
        lander.assert_pair(a)
    lander.settle_judgements(lambda anchor: PUBLIC)
    lander.superseded_rows_asserted()
    assert lander.landing.queue == []
    pair_rows = [j for j in lander.landing.judgements
                 if (j["kind"], j["left"], j["right"]) == ("organization", ("ipeds_unitid", "251242"), ("opeid", "02608500"))]
    assert len(pair_rows) == 2
    retracted, = (j for j in pair_rows if j.get("retracted_at") is not None)
    owner_row, = (j for j in pair_rows if j.get("retracted_at") is None)
    assert retracted["retracted_at"] == OWNER_AT and owner_row["actor"] == "owner:adjudication"
    assert _SCORECARD in retracted["rationale"]


def test_an_owner_ruled_pair_missing_all_pre_ruling_assertions_refuses() -> None:
    """ss-8pyl: if all pre-ruling assertions for an owner-ruled pair vanish (even if a post-ruling capture exists),
    superseded_rows_asserted() still refuses so retracted history cannot silently disappear."""
    lander, historical = _owner_lander()
    target_pair = ("organization", ("ipeds_unitid", "251242"), ("opeid", "02608500"))
    for a in historical:
        if a.pair != target_pair:
            lander.assert_pair(a)
    # Even a post-ruling assertion does not satisfy the pre-ruling superseded history requirement.
    lander.assert_pair(_scorecard_capture(created_at=datetime(2027, 2, 1, tzinfo=UTC), locator="Crosswalk row 20999"))
    with pytest.raises(ValueError, match="251242"):
        lander.superseded_rows_asserted()


@pytest.mark.parametrize("grade", ["E1", "E4", "E5"])  # stronger, equal, and weaker than the recorded E4 row
@pytest.mark.parametrize("same_method", [False, True])
@pytest.mark.parametrize("had_baseline_corroboration", [False, True])
def test_a_later_corroboration_of_a_non_owner_pair_never_mutates_or_displaces_the_recorded_row(
        grade: str, same_method: bool, had_baseline_corroboration: bool) -> None:
    """ss-96tv: once a non-owner pair's judgement is frozen (already landed in a prior wave/release), a later
    corroborating assertion of weaker, equal, or stronger grade — same method or another — leaves the recorded
    judgement row byte-identical (so guard:judgement-history-preserved passes) and records appended corroboration
    evidence in `landing.corroborations` and `source/bundle-identifier-claims`."""
    from spicyentities.guards import judgement_id

    lander = _Lander(frozenset(), load_pins())
    bio, icpsr = ("bioguide", "A000360"), ("icpsr", "40304")
    lander.index.add_entity({"kind": "person", "anchor": bio, "row": {"audience": PUBLIC}, "labels": [],
                             "identifiers": [(*bio, True, None, None), (*icpsr, False, None, None)]})
    at0 = datetime(2026, 12, 4, 19, 29, 53, tzinfo=UTC)
    first = Assertion("person", bio, icpsr, "E4", "upstream-crosswalk@p1", at0,
                      "congress-legislators lists icpsr=40304 for A000360", "legislators-current.yaml:1",
                      "p1-judgements")
    lander.assert_pair(first)
    if had_baseline_corroboration:
        lander.assert_pair(Assertion("person", bio, icpsr, "E4", "voteview@2026-11-30",
                                     datetime(2026, 12, 4, tzinfo=UTC), "Voteview pairs 40304 with A000360",
                                     "record 100", "p2-judgements"))
    lander.freeze_assertions()

    later_method = first.method if same_method else "voteview@2026-12-06"
    later = Assertion("person", icpsr, bio, grade, later_method, datetime(2026, 12, 6, 11, 39, 52, tzinfo=UTC),
                      "Voteview R2 confirms icpsr 40304 for bioguide A000360", "record 51036", "p2-judgements")
    lander.assert_pair(later)
    lander.assert_pair(later)  # identical repeat is idempotent
    lander.settle_judgements(lambda anchor: PUBLIC)

    expected_rationale = first.rationale + (" Also asserted by voteview@2026-11-30." if had_baseline_corroboration else "")
    row, = lander.landing.judgements
    assert (judgement_id(row["kind"], row["left"], row["right"], row["created_at"]),
            row["grade"], row["method"], row["created_at"], row["rationale"], row["audience"]) == (
        judgement_id("person", bio, icpsr, at0), "E4", "upstream-crosswalk@p1", at0, expected_rationale, PUBLIC)
    assert lander.landing.queue == []
    corrob, = lander.landing.corroborations
    assert (corrob["recorded_judgement_id"], corrob["recorded_method_version"],
            corrob["evidence_grade"], corrob["method_version"], corrob["locator"]) == (
        judgement_id("person", bio, icpsr, at0), "upstream-crosswalk@p1", grade, later_method, "record 51036")
    claim, = lander.landing.claims
    assert (claim["source_system"], claim["source_identifier"], claim["holder_system"], claim["holder_identifier"],
            claim["claim_source"], claim["upstream_status"], claim["locator"]) == (
        "icpsr", "40304", "bioguide", "A000360", later_method, "corroborates recorded judgement", "record 51036")


def test_distinct_later_corroborations_record_without_mutating_and_negatives_still_queue() -> None:
    """ss-96tv: two distinct later captures on one frozen non-owner pair both record in corroborations without
    mutating the judgement; a later positive against a negated pair still queues as contradicts-negative."""
    lander = _Lander(frozenset(), load_pins())
    bio, icpsr = ("bioguide", "A000360"), ("icpsr", "40304")
    lander.index.add_entity({"kind": "person", "anchor": bio, "row": {"audience": PUBLIC}, "labels": [],
                             "identifiers": [(*bio, True, None, None), (*icpsr, False, None, None)]})
    at0 = datetime(2026, 12, 4, tzinfo=UTC)
    first = Assertion("person", bio, icpsr, "E4", "voteview@2026-11-30", at0, "baseline", "record 1", "p2-judgements")
    lander.assert_pair(first)
    lander.freeze_assertions()
    c1 = Assertion("person", bio, icpsr, "E2", "voteview@2026-12-06", datetime(2026, 12, 6, tzinfo=UTC),
                   "Senate seat row", "record 51036", "p2-judgements")
    c2 = Assertion("person", bio, icpsr, "E1", "other@2027-01-01", datetime(2027, 1, 1, tzinfo=UTC),
                   "Independent corroboration", "row 9", "p2-judgements")
    lander.assert_pair(c1)
    lander.assert_pair(c2)
    # Negated pair: later positive must still queue as contradicts-negative, never record as corroboration.
    rid, neg_icpsr = ("bonica_rid", "cand1610"), ("icpsr", "4851")
    lander.negative("person", rid, neg_icpsr, GRADE_P2, P2_NEGATIVE_METHOD, at0, "verified different")
    lander.frozen.add(("person", *sorted((rid, neg_icpsr))))
    lander.assert_pair(Assertion("person", rid, neg_icpsr, "E1", "dime-v5@5.0", datetime(2027, 1, 1, tzinfo=UTC),
                                 "reasserted", "record 7", "p2-judgements"))
    lander.settle_judgements(lambda anchor: PUBLIC)
    pos = [j for j in lander.landing.judgements if j["judgement"] == "positive"]
    assert len(pos) == 1 and (pos[0]["grade"], pos[0]["method"], pos[0]["rationale"]) == (
        "E4", "voteview@2026-11-30", "baseline")
    assert sorted(c["method_version"] for c in lander.landing.corroborations) == ["other@2027-01-01", "voteview@2026-12-06"]
    assert [(q["category"], q["method_version"]) for q in lander.landing.queue] == [("contradicts-negative", "dime-v5@5.0")]


def test_seed_v28_corroborated_rows_and_owner_superseded_rows_stay_byte_identical() -> None:
    """ss-96tv: the baseline Phase 2 corroborated rows (42,067 'Also asserted by ...' rows, including 12,297 active +
    1 retracted Heffernan bioguide~icpsr rows) remain intact after freezing."""
    require_phase2_bundles()
    require_ledger_shards()
    landing = landed()
    also = [j for j in landing.judgements if "Also asserted by" in (j.get("rationale") or "")]
    assert len(also) == 42_067
    vv_also = [j for j in also if j["left"][0] == "bioguide" and j["right"][0] == "icpsr"
               and j["rationale"].endswith(" Also asserted by voteview@2026-11-30.")]
    assert len(vv_also) == 12_298  # 12,297 active + 1 retracted Heffernan
    vv_only = [j for j in landing.judgements if j["method"] == "voteview@2026-11-30"]
    assert len(vv_only) == 360 and all("Also asserted by" not in j["rationale"] for j in vv_only)


def test_voteview_r2_lands_tedford_and_corroborates_hern_without_mutating_prior_judgements() -> None:
    """ss-djo9: VOTEVIEW-R2 (voteview@2026-12-06, b474f38d...) lands additively beside P2:
    - Mark Tedford (T000493, already in P1 and the ledger) gains icpsr 22573 + 1 new voteview@2026-12-06 judgement.
    - Kevin Hern's 119th Senate row corroborates H001082 ~ 21760 without mutating his P1+P2 judgement.
    - All 360 prior voteview@2026-11-30 judgements, 12,298 P1+Voteview judgements and Heffernan stay byte-identical."""
    from spicyentities.landing import VOTEVIEW_R2_METHOD

    require_phase2_bundles()
    require_ledger_shards()
    landing = landed()
    ted_spec, = (s for s in landing.specs if s["anchor"] == ("bioguide", "T000493"))
    assert any(sys == "icpsr" and val == "22573" for sys, val, *_ in ted_spec["identifiers"])
    r2_judgements = [j for j in landing.judgements if j["method"] == VOTEVIEW_R2_METHOD]
    assert len(r2_judgements) == 1
    ted_j, = r2_judgements
    assert (ted_j["kind"], ted_j["left"], ted_j["right"], ted_j["judgement"], ted_j["grade"], ted_j["audience"]) == (
        "person", ("bioguide", "T000493"), ("icpsr", "22573"), "positive", GRADE_P2, PUBLIC)
    assert "record 50838" in ted_j["rationale"]
    # Kevin Hern's 119th Senate row records as a non-mutating corroboration; his recorded P1+P2 judgement is untouched.
    hern_j, = (j for j in landing.judgements if j["left"] == ("bioguide", "H001082") and j["right"] == ("icpsr", "21760"))
    assert hern_j["method"] == "upstream-crosswalk@feb08e19f01fbdb257645874b700e6f5ed24ccec"
    assert hern_j["rationale"].endswith(" Also asserted by voteview@2026-11-30.")
    hern_corrobs = [c for c in landing.corroborations if c["method_version"] == VOTEVIEW_R2_METHOD]
    assert len(hern_corrobs) == 1
    assert (hern_corrobs[0]["left_source_identifier"], hern_corrobs[0]["right_source_identifier"],
            hern_corrobs[0]["locator"]) == ("H001082", "21760", "record 51036")
    # Corroboration also lands as an L1 claim with the VOTEVIEW-R2 CSV digest.
    r2_claims = [c for c in landing.claims if c["claim_source"] == VOTEVIEW_R2_METHOD]
    assert sorted((c["holder_identifier"], c["source_identifier"], c["upstream_status"]) for c in r2_claims) == [
        ("H001082", "21760", "corroborates recorded judgement"),
        ("T000493", "22573", None),
    ]
    # Heffernan's upstream-data-error note stands and no owner-adjudicated-pair queue row is spawned for unchanged rows.
    assert not any(q["category"] == "owner-adjudicated-pair" for q in landing.queue)


def test_voteview_r2_refuses_a_dropped_p2_pair() -> None:
    """ss-djo9: if a Voteview re-acquisition drops any prior P2 (bioguide, icpsr) pair, landing refuses loudly."""
    require_phase2_bundles("voteview-r2-members")
    from spicyentities.bundles import load_pins

    pins = load_pins()
    lander = _Lander(frozenset(), pins)
    lander._p2_voteview_counts[("Z999999", "999999")] = 1
    with pytest.raises(ValueError, match="VOTEVIEW-R2 dropped 1 P2"):
        lander.voteview_r2()


@pytest.mark.parametrize("name", ["Acme S.A.", "Prosus N.V.", "Acme S.A. de C.V.", "Next Alt S.a.r.l.",
                                  "Bpifrance Investissement S.A.S.", "Delta & Co.", "Gamma L.L.C.",
                                  "Acme S.A.B. de C.V.", "TotalEnergies Gestion USA SARL"])
def test_an_unseen_dotted_suffix_owner_is_reviewed_not_minted(name: str) -> None:
    """F1/G2: a dotted corporate suffix is an organization marker whether it ends the name, precedes a space
    (F1) or continues as an acronym (G2: "S.A.B. de C.V.", matched by the earlier `\\b` closure); an owner the
    ledger never issued is held, one it issued is kept pending review (append-only)."""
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
    require_phase2_bundles()
    require_ledger_shards()
    from spicyentities.build import seed_entity_anchors

    held = {q["left_source_identifier"] for q in landed().queue if q["category"] == "sec-person-review"}
    assert held and {("person", "sec_person", cik) for cik in held} <= set(_repository_ledger().by_anchor)
    missing = seed_entity_anchors(tmp_path / "ledger" / "entity-ids.jsonl")
    assert missing  # every seed anchor is new to an empty ledger ...
    assert not {anchor for anchor in missing if anchor[1] == "sec_person" and anchor[2] in held}  # ... but these
    # G6/H5: the landing cache holds the latest verified head only (here the empty ledger's), never one per head.
    from spicyentities.landing import _LANDING

    assert _LANDING.key[0] == str(tmp_path / "ledger" / "entity-ids.jsonl")


def test_the_owner_memo_is_an_adjudication_file_that_decides_its_datasets() -> None:
    """F5: est-a-reverify is the owner's adjudication file, with no publisher URL (it once named Bartlett's FEC
    page), and it reaches the sources of the judgement, organization and lifecycle versions it decides."""
    from spicyentities.build import DECIDING_INPUTS
    from spicyentities.bundles import OWNER_FILES, load_pins
    from spicyentities.landing import OWNER_EVIDENCE

    assert load_pins()[OWNER_EVIDENCE].source_url is None
    assert OWNER_FILES[OWNER_EVIDENCE] == "owner_adjudication_file"
    # ss-scgs: the Heffernan ruling's memo is an adjudication file too; the gate's inputs are estimation artifacts.
    assert OWNER_FILES["est-estimate-md"] == "owner_adjudication_file" and load_pins()["est-estimate-md"].source_url is None
    assert OWNER_FILES["lda-audit-alias"] == "identity_review"
    assert "lda-audit-alias" in DECIDING_INPUTS["linked/entity-judgements"]
    assert {name for name, kind in OWNER_FILES.items() if kind == "estimation_artifact"} == {
        "est-v3", "est-labels-a", "est-labels-b", "est-b2-labels-a", "est-b2-labels-b"}
    for alias in ("linked/entity-judgements", "linked/organizations", "linked/entity-lifecycle-events"):
        assert OWNER_EVIDENCE in DECIDING_INPUTS[alias], alias


def test_the_one_slot_cache_is_atomic_under_concurrent_heads() -> None:
    """H5: callers with different keys racing on one slot each get their own value, at most one computation is in
    flight (never two landings alive), and the slot ends holding exactly one key."""
    import threading
    import time

    from spicyentities.bundles import OneSlot

    slot, live, peak, guard = OneSlot(), [0], [0], threading.Lock()

    def compute(key: int) -> int:
        with guard:
            live[0] += 1
            peak[0] = max(peak[0], live[0])
        time.sleep(0.01)
        with guard:
            live[0] -= 1
        return key * 10

    got: dict[int, int] = {}
    threads = [threading.Thread(target=lambda k=k: got.__setitem__(k, slot.get(k % 2, lambda: compute(k % 2))))
               for k in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert got == {k: (k % 2) * 10 for k in range(8)} and peak[0] == 1 and slot.key in (0, 1)


def test_the_registrant_cache_holds_one_slot_of_the_current_pins_only() -> None:
    """I4/ss-xkvv: the registrant cache is aligned to 1 slot (matching _LANDING and @pinned_once; ledger issuance
    only affects sec_person/sec, never BULK_SYSTEMS), and Slots drops every prior-scope value on a re-pin."""
    from spicyentities.bundles import Slots
    from spicyentities.landing_registrants import _REGISTRANTS

    assert isinstance(_REGISTRANTS, Slots) and _REGISTRANTS._size == 1
    slots, computed = Slots(2), []

    def get(reserved: str, pins: str) -> str:
        return slots.get((reserved, pins), lambda: computed.append((reserved, pins)) or f"{reserved}@{pins}", scope=pins)

    for reserved in ("repo", "test", "repo", "test"):  # alternating ledgers: computed once each
        get(reserved, "A")
    assert computed == [("repo", "A"), ("test", "A")] and set(slots.keys) == {("repo", "A"), ("test", "A")}
    get("repo", "B")  # a re-pin: generation A is released
    assert slots.keys == (("repo", "B"),)
    get("test", "B"), get("third", "B")  # a third reserved set evicts the least recently used
    assert slots.keys == (("test", "B"), ("third", "B"))
