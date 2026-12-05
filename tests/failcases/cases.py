"""Seed failure cases: (case id, guards that must refuse it, mutation of the seed rows)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from spicyentities._seed_data import _judgement
from spicyentities.ledger import Ledger

Rows = dict[str, list[dict[str, Any]]]
Mutation = Callable[[Rows, Ledger], None]
CASES: list[tuple[str, tuple[str, ...], Mutation]] = []
# IDs minted by a bad pipeline in these fixtures; never issued by the ledger.
ROGUE_ORG = "org:00000000000000f1"
ROGUE_PERSON = "person:00000000000000f2"


def case(case_id: str, *guards: str) -> Callable[[Mutation], Mutation]:
    def register(mutation: Mutation) -> Mutation:
        CASES.append((case_id, guards, mutation))
        return mutation
    return register


def _at(*ymd: int) -> datetime:
    return datetime(*ymd, tzinfo=UTC)


def _row(rows: Rows, alias: str, **match: Any) -> dict[str, Any]:
    row, = (row for row in rows[alias] if all(row[key] == value for key, value in match.items()))
    return row


@case("same-name-people-merged-across-a-negative", "guard:merge-across-negative-judgement")
def same_name_people(rows: Rows, ledger: Ledger) -> None:
    # A reviewer recorded that the legislator and the clinician named Avery Example differ;
    # a matcher then links the clinician's NPI to the legislator's FEC candidacy.
    rows["linked/entity-judgements"] += [
        _judgement("person", ("bioguide", "X999991"), ("nppes", "1999999927"), "negative", "E4",
                   created_at=_at(2026, 11, 25), actor="reviewer:seed"),
        _judgement("person", ("fec_candidate", "H8CA99991"), ("nppes", "1999999927"), "positive", "E5",
                   created_at=_at(2026, 11, 26), actor="matcher:same-name", method="name-exact@0"),
    ]


@case("dime-wrong-person-rid-landed-on-the-icpsr-holder", "guard:merge-across-negative-judgement")
def dime_wrong_person(rows: Rows, ledger: Ledger) -> None:
    # A later source re-asserts DIME's wrong ICPSR: Jesse Jackson's rid lands on Henry Jackson, whom
    # Voteview's ICPSR 4851 names. The landed P2 negative (rid cand1610 vs icpsr 4851) must refuse it.
    rows["linked/entity-identifiers"].append({
        "entity_kind": "person", "source_system": "bonica_rid", "source_identifier": "cand1610",
        "person_id": ledger.id_for("person", "bioguide", "J000013"), "org_id": None, "is_primary": False,
        "valid_from": None, "valid_through": None,
    })


@case("sponsor-and-pac-merged-on-a-shared-ein", "guard:non-merge-key-positive")
def ein_merge(rows: Rows, ledger: Ledger) -> None:
    # The EIN-overlap matcher proposes the PAC and its sponsor are one organization, on another day.
    rows["linked/entity-judgements"].append(
        _judgement("organization", ("ein", "999999902"), ("fec_committee", "C99999993"), "positive", "E5",
                   created_at=_at(2026, 11, 26), actor="matcher:ein-overlap", method="ein-overlap@1"))
    for row in rows["linked/entity-judgements"]:
        if row["judgement"] == "negative" and row["right_source_identifier"] == "C99999993":
            row["retracted_at"] = _at(2026, 11, 26)


@case("company-with-two-ueis", "guard:merge-gives-two-once-per-entity-values")
def two_ueis(rows: Rows, ledger: Ledger) -> None:
    three_m = ledger.id_for("organization", "sam", "YLQMY5SGNE55")
    rows["linked/entity-identifiers"].append({
        "entity_kind": "organization", "source_system": "sam", "source_identifier": "ZZQMY5SGNE99",
        "person_id": None, "org_id": three_m, "is_primary": False, "valid_from": None, "valid_through": None,
    })


@case("parent-cycle", "guard:parent-cycle")
def parent_cycle(rows: Rows, ledger: Ledger) -> None:
    dot = ledger.id_for("organization", "federal_agencies", "transportation-department")
    faa = ledger.id_for("organization", "federal_agencies", "federal-aviation-administration")
    _row(rows, "linked/organizations", org_id=dot)["parent_org_id"] = faa


@case("renamed-agency-minted-as-a-new-entity", "guard:agency-succession-same-entity")
def renamed_agency(rows: Rows, ledger: Ledger) -> None:
    # A pipeline keyed on the publisher slug mints HCFA as its own organization.
    rows["linked/organizations"].append({
        "org_id": ROGUE_ORG, "canonical_name": "Health Care Finance Administration", "org_kind": "federal_agency",
        "parent_org_id": ledger.id_for("organization", "federal_agencies", "health-and-human-services-department"),
        "connected_sponsor_org_id": None, "state": None, "country": "US", "status": "active", "audience": "internal_evidence_only",
    })
    rows["linked/entity-labels"].append({
        "entity_id": ROGUE_ORG, "label_kind": "canonical", "label": "Health Care Finance Administration",
        "entity_kind": "organization", "valid_from": None, "valid_through": None,
    })
    slug = _row(rows, "linked/entity-identifiers", source_system="federal_agencies",
                source_identifier="health-care-finance-administration")
    slug.update(org_id=ROGUE_ORG, is_primary=True, valid_through=None)


@case("judgement-outside-the-closed-list", "guard:closed-list:entity_judgements.judgement")
def bad_judgement(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-judgements"][0]["judgement"] = "probable"


@case("evidence-grade-as-a-score", "guard:closed-list:entity_judgements.evidence_grade")
def float_grade(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-judgements"][0]["evidence_grade"] = "0.97"


@case("method-without-version", "guard:method-version-shape")
def bare_method(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-judgements"][0]["method_version"] = "name-exact"


@case("retracted-before-created", "guard:date-order")
def retracted_early(rows: Rows, ledger: Ledger) -> None:
    row = rows["linked/entity-judgements"][0]
    row["retracted_at"] = datetime(2020, 1, 1, tzinfo=UTC)


@case("two-current-judgements-for-one-pair", "guard:one-current-judgement-per-pair")
def two_current(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-judgements"].append(
        _judgement("person", ("fec_candidate", "H8CA99991"), ("bioguide", "X999991"), "unsure", "E5",
                   created_at=_at(2026, 11, 30), actor="matcher:same-name", method="name-exact@0"))


@case("redirect-chain-of-two-hops", "guard:redirect-one-hop")
def two_hops(rows: Rows, ledger: Ledger) -> None:
    duplicate = ledger.id_for("person", "fec_candidate", "S8NY99992")
    rows["linked/people"].append({
        "person_id": ROGUE_PERSON, "canonical_name": "Morgan E. Example", "normalized_name": "morgan e example",
        "birth_year": None, "primary_role": "candidate", "status": "duplicate", "audience": "internal_evidence_only",
    })
    rows["linked/entity-labels"].append({
        "entity_id": ROGUE_PERSON, "label_kind": "canonical", "label": "Morgan E. Example",
        "entity_kind": "person", "valid_from": None, "valid_through": None,
    })
    rows["linked/entity-redirects"].append({
        "superseded_id": ROGUE_PERSON, "entity_kind": "person", "current_id": duplicate,
        "reason": "duplicate", "since": datetime(2026, 11, 30).date(),
    })


@case("identifier-in-the-wrong-id-column", "guard:entity-kind-id-column")
def wrong_column(rows: Rows, ledger: Ledger) -> None:
    row = _row(rows, "linked/entity-identifiers", source_system="bioguide", source_identifier="X999991")
    row["org_id"] = ledger.id_for("organization", "fec_committee", "C99999991")


@case("one-system-keys-both-kinds", "guard:system-single-kind")
def system_both_kinds(rows: Rows, ledger: Ledger) -> None:
    # An org's SAM UEI lands on a person row too: the same (system, identifier)
    # now names two entities of different kinds, and a consumer joining on the
    # identifier with a source_system filter would match both.
    template = _row(rows, "linked/entity-identifiers", source_system="sam")
    rows["linked/entity-identifiers"].append({
        **template,
        "entity_kind": "person",
        "person_id": ledger.id_for("person", "bioguide", "X999991"),
        "org_id": None,
        "is_primary": False,
    })


@case("identifier-names-a-missing-person", "guard:identity-targets-resolve")
def missing_target(rows: Rows, ledger: Ledger) -> None:
    _row(rows, "linked/entity-identifiers", source_system="fjc", source_identifier="999999992")["person_id"] = ROGUE_PERSON


@case("negative-naming-two-unindexed-identifiers", "guard:identity-targets-resolve")
def dangling_negative(rows: Rows, ledger: Ledger) -> None:
    # A negative may wait for one side to land, never for both: this one names nothing the index holds.
    rows["linked/entity-judgements"].append(
        _judgement("person", ("bonica_rid", "cand999999901"), ("icpsr", "999999901"), "negative", "E4",
                   created_at=_at(2026, 12, 4), actor="reviewer:seed"))


@case("identifier-owned-twice", "guard:primary-key:entity_identifiers")
def owned_twice(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-identifiers"].append({
        **_row(rows, "linked/entity-identifiers", source_system="ein", source_identifier="999999902"),
        "org_id": ledger.id_for("organization", "fec_committee", "C99999993"), "is_primary": False,
    })


@case("duplicate-without-its-redirect", "guard:status-redirect-agreement")
def lost_redirect(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-redirects"].clear()


@case("identifier-names-a-superseded-entity", "guard:index-names-current-entities")
def superseded_target(rows: Rows, ledger: Ledger) -> None:
    row = _row(rows, "linked/entity-identifiers", source_system="fec_candidate", source_identifier="S8NY99992")
    row["person_id"] = ledger.id_for("person", "fec_candidate", "S8NY99992")


@case("canonical-name-without-its-label", "guard:canonical-label-agrees")
def label_drift(rows: Rows, ledger: Ledger) -> None:
    avery = ledger.id_for("person", "bioguide", "X999991")
    _row(rows, "linked/people", person_id=avery)["canonical_name"] = "Rep. Avery Example"


@case("judgement-pair-stored-backwards", "guard:judgement-pair-order")
def backwards(rows: Rows, ledger: Ledger) -> None:
    row = rows["linked/entity-judgements"][0]
    for field in ("source_system", "source_identifier"):
        row[f"left_{field}"], row[f"right_{field}"] = row[f"right_{field}"], row[f"left_{field}"]


@case("publishable-judgement-naming-a-private-clinician", "guard:judgement-audience-within-participants")
def private_participant(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-judgements"].append(
        _judgement("person", ("nppes", "1999999919"), ("nppes", "1999999927"), "unsure", "E5",
                   created_at=_at(2026, 11, 26), actor="matcher:same-surname", method="name-exact@0",
                   audience="publishable"))


@case("match-disagrees-with-the-index", "guard:match-agrees-with-index")
def match_disagrees(rows: Rows, ledger: Ledger) -> None:
    _row(rows, "linked/entity-matches", match_id="m-bio-X999991")["entity_id"] = ledger.id_for("person", "fjc", "999999992")


RETIRED_ON = datetime(2026, 11, 1).date()


def _end_date(rows: Rows, column: str, entity_id: str) -> None:
    """Retirement end-dates an entity's identifiers; it never deletes them."""
    for row in rows["linked/entity-identifiers"]:
        if row[column] == entity_id:
            row["valid_through"] = RETIRED_ON


def retire_epa_as_split(rows: Rows, ledger: Ledger, successors: tuple[str, ...]) -> str:
    """EPA split into the given agencies (by slug): status, split events, identifiers end-dated."""
    epa = ledger.id_for("organization", "federal_agencies", "environmental-protection-agency")
    _row(rows, "linked/organizations", org_id=epa)["status"] = "split"
    _end_date(rows, "org_id", epa)
    for slug in successors:
        successor = ledger.id_for("organization", "federal_agencies", slug)
        rows["linked/entity-lifecycle-events"].append({
            "event_id": f"{epa}/split/{RETIRED_ON}/{successor}", "entity_id": epa, "entity_kind": "organization",
            "event_kind": "split", "effective_on": RETIRED_ON, "related_entity_id": successor,
            "evidence": "failcase: constructed split",
        })
    return epa


def withdraw_quinn(rows: Rows, ledger: Ledger, *, with_event: bool = True, retire_identifiers: bool = True,
                   retire_matches: bool = True) -> str:
    """Quinn withdrawn: status, identifiers end-dated (kept indexed), matches to Quinn removed, an event."""
    quinn = ledger.id_for("person", "fjc", "999999992")
    _row(rows, "linked/people", person_id=quinn)["status"] = "withdrawn"
    if retire_identifiers:
        _end_date(rows, "person_id", quinn)
    if retire_matches:
        rows["linked/entity-matches"][:] = [row for row in rows["linked/entity-matches"] if row["entity_id"] != quinn]
    if with_event:
        rows["linked/entity-lifecycle-events"].append({
            "event_id": f"{quinn}/withdrawn/{RETIRED_ON}", "entity_id": quinn, "entity_kind": "person",
            "event_kind": "withdrawn", "effective_on": RETIRED_ON, "related_entity_id": None,
            "evidence": "failcase: issued in error",
        })
    return quinn


@case("split-with-one-successor", "guard:split-successors")
def one_successor(rows: Rows, ledger: Ledger) -> None:
    retire_epa_as_split(rows, ledger, ("transportation-department",))


@case("withdrawn-entity-still-indexed-without-its-event", "guard:retired-status-has-event", "guard:index-names-current-entities")
def withdrawn_indexed(rows: Rows, ledger: Ledger) -> None:
    withdraw_quinn(rows, ledger, with_event=False, retire_identifiers=False)


@case("match-names-a-withdrawn-entity", "guard:match-agrees-with-index")
def match_to_withdrawn(rows: Rows, ledger: Ledger) -> None:
    # The identifier is end-dated with the withdrawal, but the match to Quinn stays behind.
    withdraw_quinn(rows, ledger, retire_matches=False)


@case("match-key-absent-from-the-index", "guard:match-agrees-with-index")
def unindexed_match(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-matches"].append({
        "match_id": "m-npi-1999999935", "entity_id": ledger.id_for("person", "nppes", "1999999919"),
        "entity_kind": "person", "source_system": "nppes", "source_key": "1999999935",
        "match_method": "exact_authority_key", "confidence": 1.0, "override_id": None,
    })


@case("publishable-judgement-naming-a-person-made-private", "guard:judgement-audience-within-participants")
def made_private(rows: Rows, ledger: Ledger) -> None:
    # A privacy correction on the person without retracting the public judgement naming them. The fixture
    # people are internal (they test guards, not publication), so the stale public judgement is the mutation.
    assert _row(rows, "linked/people", person_id=ledger.id_for("person", "bioguide", "X999991"))["audience"] == (
        "internal_evidence_only")
    row, = (row for row in rows["linked/entity-judgements"] if row["left_source_identifier"] == "X999991")
    row["audience"] = "publishable"
