"""Seed failure cases: (case id, guards that must refuse it, mutation of the seed rows)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any

from spicyentities._seed_data import SEED_SPONSOR_MENTION, _edge, _judgement
from spicyentities.guards import WITNESS_REVISION_HOLDS, relationship_id, relationship_key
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
        "valid_from": None, "valid_through": None, "audience": "publishable",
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
        "audience": "publishable",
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
        "state": None, "country": "US", "status": "active", "audience": "internal_evidence_only",
    })
    rows["linked/entity-labels"].append({
        "entity_id": ROGUE_ORG, "label_kind": "canonical", "label": "Health Care Finance Administration", "tenure": 0,
        "entity_kind": "organization", "valid_from": None, "valid_through": None,
    })
    slug = _row(rows, "linked/entity-identifiers", source_system="federal_agencies",
                source_identifier="health-care-finance-administration")
    slug.update(org_id=ROGUE_ORG, is_primary=True, valid_through=None)


@case("judgement-outside-the-closed-list", "guard:closed-list:entity_judgements")
def bad_judgement(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-judgements"][0]["judgement"] = "probable"


@case("person-primary-role-outside-the-closed-list", "guard:closed-list:people")
def bad_person_primary_role(rows: Rows, ledger: Ledger) -> None:
    rows["linked/people"][0]["primary_role"] = "unknown_civic_role"


@case("evidence-grade-as-a-score", "guard:closed-list:entity_judgements")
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
        "entity_id": ROGUE_PERSON, "label_kind": "canonical", "label": "Morgan E. Example", "tenure": 0,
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
        "judgement_id": None, "evidence_grade": "E1", "method_version": "anchor:direct@v1",
    })


@case("publishable-judgement-naming-a-person-made-private", "guard:judgement-audience-within-participants")
def made_private(rows: Rows, ledger: Ledger) -> None:
    # A privacy correction on the person without retracting the public judgement naming them. The fixture
    # people are internal (they test guards, not publication), so the stale public judgement is the mutation.
    assert _row(rows, "linked/people", person_id=ledger.id_for("person", "bioguide", "X999991"))["audience"] == (
        "internal_evidence_only")
    row, = (row for row in rows["linked/entity-judgements"] if row["left_source_identifier"] == "X999991")
    row["audience"] = "publishable"


# --- Standing relationships (plans/relationships.md RL0b) -------------------------------------------

def _seed_edge(rows: Rows, rtype: str) -> dict[str, Any]:
    edge, = (row for row in rows["linked/entity-relationships"]
             if row["asserted_by"] == "seed:constructed" and row["relationship_type"] == rtype
             and row["subject_identifier"] in ("H8CA99991", "C99999993", "999999901"))
    return edge


def _add_edge(rows: Rows, edge: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    edge.pop("source")
    row = {**edge, "source_sha256": rows["linked/entity-relationships"][0]["source_sha256"], **overrides}
    rows["linked/entity-relationships"].append(row)
    return row


@case("judge-given-a-lobbying-edge", "guard:relationship-signature")
def judge_lobbying(rows: Rows, ledger: Ledger) -> None:
    # Daniel Anderl Act: a judge carries official-position edges only; no type admits an fjc subject yet.
    _add_edge(rows, _edge("lobbied_for", ("fjc", "999999991"), ("lda_client", "999999903"), datetime(2020, 1, 1).date(),
                          "fec_committee", "lda-clients-ref#{}"))


@case("edge-without-an-evidence-locator", "guard:relationship-evidence")
def missing_locator(rows: Rows, ledger: Ledger) -> None:
    _seed_edge(rows, "principal_campaign_committee")["evidence_locator"] = ""


@case("edge-key-not-canonical", "guard:relationship-evidence")
def bad_key(rows: Rows, ledger: Ledger) -> None:
    # A pipeline keys the edge on the committee's entity ID instead of its FEC ID.
    edge = _seed_edge(rows, "principal_campaign_committee")
    edge["relationship_key"] = edge["relationship_key"].replace("C99999991", ledger.id_for("organization", "fec_committee", "C99999991"))


@case("edge-ends-before-it-starts", "guard:relationship-dates")
def inverted_dates(rows: Rows, ledger: Ledger) -> None:
    edge = _seed_edge(rows, "principal_campaign_committee")
    edge["valid_through"] = datetime(2020, 12, 31).date()


@case("public-edge-naming-a-private-person", "guard:relationship-audience")
def edge_wider_than_endpoint(rows: Rows, ledger: Ledger) -> None:
    # Avery is internal (a constructed fixture): an edge naming Avery may not be publishable.
    _seed_edge(rows, "principal_campaign_committee")["audience"] = "publishable"


@case("individual-contribution-asserted-as-an-edge", "guard:no-contributor-edges")
def contributor_edge(rows: Rows, ledger: Ledger) -> None:
    # The statutory wall (52 U.S.C. 30111(a)(4)): an itemized individual receipt becomes "donor -> committee".
    edge = _edge("connected_organization", ("fec_committee", "C99999991"), SEED_SPONSOR_MENTION,
                 datetime(2024, 1, 1).date(), "fec_committee", "x")
    _add_edge(rows, edge, asserted_by="fec:committee-master", relationship_id="rel-00000000000000c1",
              evidence_locator="spicy-regs:fec_receipts@sha256:" + "0" * 64 + '#{"sub_id":"4123"}')


@case("financial-disclosure-asserted-as-an-edge", "guard:no-financial-disclosure-edges")
def disclosure_edge(rows: Rows, ledger: Ledger) -> None:
    # 5 U.S.C. 13107: a periodic transaction report never asserts a holding or outside position.
    edge = _edge("connected_organization", ("fec_committee", "C99999991"), SEED_SPONSOR_MENTION,
                 datetime(2024, 1, 1).date(), "fec_committee", "x")
    _add_edge(rows, edge, asserted_by="fec:committee-master", relationship_id="rel-00000000000000d1",
              evidence_locator="spicy-regs:house_financial_disclosures@sha256:" + "0" * 64 + '#{"doc_id":"1"}')


@case("committee-edge-landing-on-itself", "guard:relationship-self-loop")
def self_loop(rows: Rows, ledger: Ledger) -> None:
    # Example Manufacturing Company holds both LDA IDs; only a self-filer marked in_house may loop.
    _add_edge(rows, _edge("lobbies_for", ("lda_registrant", "999999902"), ("lda_client", "999999904"),
                          datetime(2020, 1, 1).date(), "fec_committee", "lda-clients-ref#{}"))


@case("mention-resolved-to-two-organizations", "guard:relationship-mention-resolves-once")
def mention_twice(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-judgements"].append(
        _judgement("organization", ("lda_registrant", "999999902"), SEED_SPONSOR_MENTION, "positive", "E5",
                   created_at=_at(2026, 12, 6), actor="matcher:name-exact", method="name-exact@0"))


@case("org-mention-resolved-to-a-person", "guard:identity-targets-resolve")
def mention_wrong_kind(rows: Rows, ledger: Ledger) -> None:
    # G5: a positive judgement declared `person` pairs the sponsor's org_mention with an indexed person. Its one
    # current resolution (the seed's own is retracted), so the merge guard (mentions excluded) and resolves-once
    # (one target) both pass; projected, the organization endpoint would carry a person: ID.
    for row in rows["linked/entity-judgements"]:
        if SEED_SPONSOR_MENTION[1] in (row["left_source_identifier"], row["right_source_identifier"]):
            row["retracted_at"] = _at(2026, 12, 6)
    rows["linked/entity-judgements"].append(
        _judgement("person", ("bioguide", "X999991"), SEED_SPONSOR_MENTION, "positive", "E5",
                   created_at=_at(2026, 12, 6), actor="matcher:name-exact", method="name-exact@0"))


@case("mention-without-its-record", "guard:relationship-mentions-recorded")
def unrecorded_mention(rows: Rows, ledger: Ledger) -> None:
    rows["source/relationship-mentions"].clear()


@case("endpoint-system-unregistered", "guard:relationship-endpoint-registered")
def unregistered(rows: Rows, ledger: Ledger) -> None:
    edge = _seed_edge(rows, "principal_campaign_committee")
    edge["subject_kind"] = "organization"  # an FEC candidate ID keys people, never organizations


@case("one-episode-asserted-twice", "guard:primary-key:entity_relationships")
def duplicate_episode(rows: Rows, ledger: Ledger) -> None:
    edge = _seed_edge(rows, "principal_campaign_committee")
    rows["linked/entity-relationships"].append({**edge, "relationship_id": "rel-00000000000000e1"})


@case("asserter-outside-the-closed-list", "guard:closed-list:entity_relationships")
def unknown_asserter(rows: Rows, ledger: Ledger) -> None:
    _seed_edge(rows, "lobbies_for")["asserted_by"] = "scraper:opensecrets"


# Government bodies (GB3/GB4): one owner per committee code, one CourtListener id per court, CGAC never indexed.
@case("committee-code-owned-twice", "guard:primary-key:entity_identifiers")
def committee_code_twice(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-identifiers"].append({
        **_row(rows, "linked/entity-identifiers", source_system="house_committee", source_identifier="hsbu00"),
        "org_id": ledger.id_for("organization", "house_committee", "hsag00"), "is_primary": False,
    })


@case("court-with-two-courtlistener-ids", "guard:merge-gives-two-once-per-entity-values")
def court_two_ids(rows: Rows, ledger: Ledger) -> None:
    rows["linked/entity-identifiers"].append({
        "entity_kind": "organization", "source_system": "courtlistener_court", "source_identifier": "akdx",
        "person_id": None, "org_id": ledger.id_for("organization", "courtlistener_court", "akd"),
        "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable",
    })


@case("cgac-indexed-as-a-merge-key", "guard:closed-list:entity_identifiers")
def cgac_identifier(rows: Rows, ledger: Ledger) -> None:
    # REF-083: CGAC sits on up to 67 Federal Hierarchy records; it is an attribute, never an identifier.
    rows["linked/entity-identifiers"].append({
        "entity_kind": "organization", "source_system": "cgac", "source_identifier": "075",
        "person_id": None, "org_id": ledger.id_for("organization", "federal_agencies", "health-and-human-services-department"),
        "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable",
    })


@case("insider-edge-citing-a-spicy-regs-table", "guard:relationship-evidence")
def insider_wrong_namespace(rows: Rows, ledger: Ledger) -> None:
    # R11, isolated: a valid insider episode (key, id and signature canonical; sec-dera locator), then ONLY its
    # locator's namespace changed to spicy-regs. The id hashes key, asserter and start, so it stays canonical.
    key = relationship_key("sec_person", "0009999991", "director_of", "sec", "0009999992")
    valid = {
        "relationship_id": relationship_id(key, "sec:forms345", "2026-01-01"), "relationship_key": key,
        "relationship_type": "director_of", "subject_kind": "person", "subject_system": "sec_person",
        "subject_identifier": "0009999991", "object_kind": "organization", "object_system": "sec",
        "object_identifier": "0009999992", "valid_from": date(2026, 1, 1), "valid_through": date(2026, 6, 30),
        "validity_basis": "observed_span", "first_observed_on": date(2026, 1, 5), "last_observed_on": date(2026, 7, 2),
        "observation_count": 2, "role_detail": None, "asserted_by": "sec:forms345", "method_version": "rl4-standing@1",
        "evidence_locator": "sec-dera:insider_transactions_form345@sha256:" + "0" * 64 + '#{"owner_cik":"0009999991"}',
        "assertion_basis": "publisher_stated", "audience": "internal_evidence_only", "source_sha256": "0" * 64,
    }
    rows["linked/entity-relationships"].append({
        **valid, "evidence_locator": valid["evidence_locator"].replace("sec-dera:", "spicy-regs:", 1)})


# --- Fix round (blind-review dispositions I4, I8) -----------------------------------------------------

@case("public-edge-between-two-public-entities", "guard:relationship-audience-rule")
def all_public_edge(rows: Rows, ledger: Ledger) -> None:
    # Both ends publishable (two publishable SEC issuers): guard:relationship-audience passes,
    # but insider_other_role_of is excluded from RELATIONSHIP_AUDIENCE_RULES (ss-abet), so the edge must stay internal.
    _add_edge(rows, _edge("insider_other_role_of", ("sec", "0000999901"), ("sec", "0000999902"),
                          datetime(2025, 1, 1).date(), "sec", "sec-issuers-ref#{}", role_detail="Special Advisor"),
              audience="publishable")


@case("malformed-lobbyist-id-on-an-edge", "guard:relationship-endpoint-registered")
def malformed_lobbyist(rows: Rows, ledger: Ledger) -> None:
    # lda_lobbyist is governed by RefSpec lda-lobbyist-id; the release boundary checks its grammar on edges.
    _add_edge(rows, _edge("lobbyist_at", ("lda_lobbyist", "L-0042"), ("lda_registrant", "999999901"),
                          datetime(2020, 1, 1).date(), "fec_committee", "lda-filings#{}"))


@case("malformed-local-identifier-in-the-index", "guard:identifier-grammar")
def malformed_local_identifier(rows: Rows, ledger: Ledger) -> None:
    # An eCFR agency slug (local grammar) written with spaces and capitals after the landing's checks.
    rows["linked/entity-identifiers"].append({
        "entity_kind": "organization", "source_system": "ecfr_agency", "source_identifier": "Agriculture Department",
        "person_id": None, "org_id": ledger.id_for("organization", "sam", "YLQMY5SGNE55"), "is_primary": False,
        "valid_from": None, "valid_through": None, "audience": "publishable",
    })


@case("edge-id-not-its-digest", "guard:relationship-evidence")
def id_not_digest(rows: Rows, ledger: Ledger) -> None:
    # Well formed (rel- and 16 hex) but not the digest of its key, asserter and valid_from.
    _seed_edge(rows, "principal_campaign_committee")["relationship_id"] = "rel-0123456789abcdef"


@case("usaspending-edge-citing-a-contribution-table", "guard:no-contributor-edges")
def usaspending_contribution_locator(rows: Rows, ledger: Ledger) -> None:
    # RL5: the statutory wall reads the locator's table in any publisher namespace, usaspending included.
    key = relationship_key("sam", "ZZZZZZZZZZZ1", "ultimate_parent", "sam", "ZZZZZZZZZZZ2")
    rows["linked/entity-relationships"].append({
        "relationship_id": relationship_id(key, "usaspending:recipient-profile", "2026-12-05"), "relationship_key": key,
        "relationship_type": "ultimate_parent", "subject_kind": "organization", "subject_system": "sam",
        "subject_identifier": "ZZZZZZZZZZZ1", "object_kind": "organization", "object_system": "sam",
        "object_identifier": "ZZZZZZZZZZZ2", "valid_from": date(2026, 12, 5), "valid_through": date(2026, 12, 5),
        "validity_basis": "snapshot", "first_observed_on": None, "last_observed_on": None, "observation_count": 1,
        "role_detail": None, "asserted_by": "usaspending:recipient-profile", "method_version": "rl5-usaspending-parent@1",
        "evidence_locator": "usaspending:fec_receipts@sha256:" + "0" * 64 + '#{"line":1}',
        "assertion_basis": "publisher_stated", "audience": "internal_evidence_only", "source_sha256": "0" * 64,
    })


@case("seed-edge-citing-a-contribution-table", "guard:no-contributor-edges")
def seed_contribution_locator(rows: Rows, ledger: Ledger) -> None:
    # I2: the statutory wall reads the dataset of a seed-form locator (seed:<dataset>#<key>) too; only the locator of
    # a valid constructed edge changes, in the canonical seed grammar, so the evidence guard still passes.
    _seed_edge(rows, "principal_campaign_committee")["evidence_locator"] = 'seed:fec_receipts#{"line":1}'


@case("seed-edge-citing-a-disclosure-table", "guard:no-financial-disclosure-edges")
def seed_disclosure_locator(rows: Rows, ledger: Ledger) -> None:
    # ss-zu29: the disclosure wall alone (the locator is canonical, so relationship-evidence passes it) refuses a
    # constructed edge citing an OGE 278 filing.
    _seed_edge(rows, "principal_campaign_committee")["evidence_locator"] = 'seed:oge_278#{"doc_id":"1"}'


@case("seed-edge-with-a-non-canonical-locator", "guard:relationship-evidence")
def seed_noncanonical_locator(rows: Rows, ledger: Ledger) -> None:
    # ss-zu29: a dataset spelled as a file (seed:fec_receipts.csv#1) extracts to no table the statutory patterns know,
    # so the anchored seed grammar refuses it before the walls are asked.
    _seed_edge(rows, "principal_campaign_committee")["evidence_locator"] = "seed:fec_receipts.csv#1"


# Witness bridge S1 (plans/witness-s1.md T6): each witness guard refuses its mutation of the imported rows.
def _witness_event(rows: Rows) -> dict[str, Any]:
    return rows["source/identity-review-events"][0]


@case("witness-positive-recorded-by-a-model", "guard:witness-positive-owner-only")
def witness_positive_by_model(rows: Rows, ledger: Ledger) -> None:
    # Stage A's agent (or spicy-regs' model audit) records a positive on an imported pair: only the owner may.
    event = _witness_event(rows)
    rows["linked/entity-judgements"].append(
        _judgement("person", ("ct_witness_appearance", event["witness_key"]),
                   ("lda_lobbyist", event["external_native_id"].split(":", 1)[1]), "positive", "E4",
                   created_at=_at(2026, 12, 6), actor="agent:witness-stage-a", method="witness-stage-a@1"))


@case("quarantined-witness-pair-merged-under-the-ratification", "guard:witness-positive-is-ratified")
def quarantined_pair_merged(rows: Rows, ledger: Ledger) -> None:
    # The ratification covers the accepted pairs only: a held quarantined pair landed by the owner's ratification actor
    # (the actor passes guard:witness-positive-owner-only) still never merges witnesses (owner ruling 3, 2026-12-06).
    held = next(row for row in rows["linked/review-queue"]
                if row["category"] == "identity-review-quarantine" and row["disposition"] == "held")
    rows["linked/entity-judgements"].append(
        _judgement("person", (held["left_source_system"], held["left_source_identifier"]),
                   (held["right_source_system"], held["right_source_identifier"]), "positive", "E4",
                   created_at=_at(2026, 12, 5, 12), actor="owner:rule-ratification@2026-12-05",
                   method="spicy-regs-person-identity-review@1"))


@case("witness-v2-positive-on-held-quarantine", "guard:witness-positive-is-ratified")
def witness_v2_positive_on_held_quarantine(rows: Rows, ledger: Ledger) -> None:
    # Wave 2 witness v2 recovery only admits pairs closed under owner-witness-v2-ratified-minted: a v2 E5 positive
    # judgement planted on a still-held quarantine row must refuse even with owner actor and E5 grade.
    held = next(row for row in rows["linked/review-queue"]
                if row["category"] == "identity-review-quarantine" and row["disposition"] == "held")
    rows["linked/entity-judgements"].append(
        _judgement("person", (held["left_source_system"], held["left_source_identifier"]),
                   (held["right_source_system"], held["right_source_identifier"]), "positive", "E5",
                   created_at=_at(2026, 12, 8, 12), actor="owner:rule-ratification@2026-12-08",
                   method="spicy-regs-person-identity-review@2"))


@case("forged-official-witness-bioguide-link", "guard:witness-positive-owner-only", "guard:witness-positive-is-ratified")
def forged_official_witness_bioguide_link(rows: Rows, ledger: Ledger) -> None:
    # Wave 3C only exempts the exact audited ct-official-witnesses@v1 actor/method/grade triples: a forged
    # ct_witness_appearance ~ bioguide positive outside that allowlist must still fail both witness guards.
    event = _witness_event(rows)
    rows["linked/entity-judgements"].append(
        _judgement("person", ("bioguide", "X999991"), ("ct_witness_appearance", event["witness_key"]),
                   "positive", "E2", created_at=_at(2026, 12, 8, 13),
                   actor="agent:forged-official-witness", method="forged-official-witness@1"))


@case("unratified-lobbyist-witness-dressed-as-3c", "guard:witness-positive-owner-only", "guard:witness-positive-is-ratified")
def unratified_lobbyist_witness_dressed_as_3c(rows: Rows, ledger: Ledger) -> None:
    # Stream 3C's allowlist covers strictly bioguide, fjc, and senate_nomination: an unratified
    # ct_witness_appearance ~ lda_lobbyist pair dressed with the 3C actor and method must still fail both guards.
    held = next(row for row in rows["linked/review-queue"]
                if row["category"] == "identity-review-quarantine" and row["disposition"] == "held")
    rows["linked/entity-judgements"].append(
        _judgement("person", (held["left_source_system"], held["left_source_identifier"]),
                   (held["right_source_system"], held["right_source_identifier"]), "positive", "E2",
                   created_at=_at(2026, 12, 8, 13), actor="ct-official-witnesses@v1",
                   method="ct-official-witness-bioguide@v1"))


@case("quarantined-witness-dressed-as-3c-official", "guard:witness-positive-is-ratified")
def quarantined_witness_dressed_as_3c_official(rows: Rows, ledger: Ledger) -> None:
    # Wave 3 blind-review P2 defense-in-depth: even an internal_evidence_only Stream 3C official-witness positive
    # (which passes witness-positive-owner-only and witness-publication-ratified-only) must refuse when its
    # ct_witness_appearance touches an unratified quarantine row in review_queue.
    held = next(row for row in rows["linked/review-queue"]
                if row["category"] == "identity-review-quarantine" and row["disposition"] == "held")
    wk = held["left_source_identifier"] if held["left_source_system"] == "ct_witness_appearance" else held["right_source_identifier"]
    rows["linked/entity-judgements"].append(
        _judgement("person", ("bioguide", "X999991"), ("ct_witness_appearance", wk), "positive", "E2",
                   created_at=_at(2026, 12, 8, 14), actor="ct-official-witnesses@v1",
                   method="ct-official-witness-bioguide@v1", audience="internal_evidence_only"))


def _add_wpm_witness(
    rows: Rows,
    person_id: str,
    primary_wk: str,
    *,
    audience: str = "publishable",
    secondary_wk: str | None = None,
    with_admission: bool = True,
    admission_ruling: str = "owner-witness-publication@2026-12-08-v3",
    admission_audience: str = "internal_evidence_only",
) -> None:
    sha = rows["source/ct-witness-appearances"][0]["source_sha256"]
    rows["linked/people"].append({
        "person_id": person_id, "canonical_name": "Jordan Witness Example",
        "normalized_name": "jordan witness example", "birth_year": None,
        "primary_role": "hearing_witness", "status": "active", "audience": audience,
    })
    rows["linked/entity-labels"].append({
        "entity_id": person_id, "label_kind": "canonical", "label": "Jordan Witness Example", "tenure": 0,
        "entity_kind": "person", "valid_from": None, "valid_through": None,
    })
    rows["linked/entity-identifiers"].append({
        "entity_kind": "person", "source_system": "ct_witness_appearance", "source_identifier": primary_wk,
        "person_id": person_id, "org_id": None, "is_primary": True,
        "valid_from": date(2021, 1, 1), "valid_through": None, "audience": audience,
    })
    if secondary_wk is not None:
        rows["linked/entity-identifiers"].append({
            "entity_kind": "person", "source_system": "ct_witness_appearance", "source_identifier": secondary_wk,
            "person_id": person_id, "org_id": None, "is_primary": False,
            "valid_from": date(2022, 1, 1), "valid_through": None, "audience": audience,
        })
    if with_admission:
        rows["source/witness-public-mint-admissions"].append({
            "anchor_witness_key": primary_wk,
            "admission_tier": "tier_2c_public_official",
            "admission_basis": "ct_org_kind:federal_agency",
            "appearance_count": 2 if secondary_wk else 1,
            "distinct_hearing_count": 2 if secondary_wk else 1,
            "ct_org_kind": "federal_agency",
            "primary_role": "hearing_witness",
            "method_version": "witness-public-mint@v1",
            "actor": "witness-public-mint@v1",
            "ruling": admission_ruling,
            "audience": admission_audience,
            "locator": f"ct-release-679a3112/witnesses.parquet#witness_key={primary_wk}",
            "source_sha256": sha,
        })


@case("witness-mint-forged-unpinned-admission", "guard:witness-publication-ratified-only")
def witness_mint_forged_unpinned_admission(rows: Rows, ledger: Ledger) -> None:
    # Wave 2B: minting a publishable hearing_witness with a single ct_witness_appearance WITHOUT a backing row
    # in source/witness-public-mint-admissions must fail guard:witness-publication-ratified-only.
    _add_wpm_witness(rows, ROGUE_PERSON, "aa11bb22cc33dd44", audience="publishable", with_admission=False)


@case("witness-mint-quarantined-in-admissions", "guard:witness-publication-ratified-only")
def witness_mint_quarantined_in_admissions(rows: Rows, ledger: Ledger) -> None:
    # Wave 2B: placing an open quarantined witness_key into source/witness-public-mint-admissions must fail
    # guard:witness-publication-ratified-only (bad_admissions).
    held = next(row for row in rows["linked/review-queue"]
                if row["category"] == "identity-review-quarantine" and row["disposition"] == "held")
    wk = held["left_source_identifier"] if held["left_source_system"] == "ct_witness_appearance" else held["right_source_identifier"]
    sha = rows["source/ct-witness-appearances"][0]["source_sha256"]
    rows["source/witness-public-mint-admissions"].append({
        "anchor_witness_key": wk,
        "admission_tier": "tier_2c_public_official",
        "admission_basis": "ct_org_kind:federal_agency",
        "appearance_count": 1,
        "distinct_hearing_count": 1,
        "ct_org_kind": "federal_agency",
        "primary_role": "hearing_witness",
        "method_version": "witness-public-mint@v1",
        "actor": "witness-public-mint@v1",
        "ruling": "owner-witness-publication@2026-12-08-v3",
        "audience": "internal_evidence_only",
        "locator": f"ct-release-679a3112/witnesses.parquet#witness_key={wk}",
        "source_sha256": sha,
    })


@case("witness-mint-unbacked-secondary-appearance", "guard:witness-publication-ratified-only")
def witness_mint_unbacked_secondary_appearance(rows: Rows, ledger: Ledger) -> None:
    # Wave 2B: attaching a secondary (is_primary=False) ct_witness_appearance onto an admitted publishable
    # hearing_witness without a backing publishable positive intra-witness judgement must fail.
    _add_wpm_witness(
        rows, ROGUE_PERSON, "aa11bb22cc33dd44",
        audience="publishable", secondary_wk="aa11bb22cc33dd55", with_admission=True,
    )


@case("witness-mint-forged-intra-merge-outside-v3", "guard:witness-positive-owner-only", "guard:witness-positive-is-ratified")
def witness_mint_forged_intra_merge_outside_v3(rows: Rows, ledger: Ledger) -> None:
    # Wave 2B: an intra-witness (ct_witness_appearance ~ ct_witness_appearance) positive judgement by
    # witness-public-mint@v1 whose admission carries a non-v3 ruling (owner-witness-publication@2026-12-08)
    # must fail both guard:witness-positive-owner-only and guard:witness-positive-is-ratified.
    wk1, wk2 = "aa11bb22cc33dd66", "aa11bb22cc33dd77"
    _add_wpm_witness(
        rows, ROGUE_PERSON, wk1,
        audience="internal_evidence_only", secondary_wk=wk2, with_admission=True,
        admission_ruling="owner-witness-publication@2026-12-08",
    )
    rows["linked/entity-judgements"].append(
        _judgement("person", ("ct_witness_appearance", wk1), ("ct_witness_appearance", wk2),
                   "positive", "E4", created_at=_at(2026, 12, 8, 18),
                   actor="witness-public-mint@v1", method="witness-public-mint-official-dedupe@v1",
                   audience="internal_evidence_only"))


@case("fec-candidate-malformed-id-with-pii", "guard:identifier-grammar")
def fec_candidate_malformed_id_with_pii(rows: Rows, ledger: Ledger) -> None:
    # Wave 4A-1: an FEC candidate identifier carrying embedded PII / non-grammar text fails guard:identifier-grammar.
    rows["linked/entity-identifiers"].append({
        "entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "H8CA99991-5551234",
        "person_id": ledger.id_for("person", "bioguide", "X999991"), "org_id": None,
        "is_primary": False, "valid_from": None, "valid_through": None, "audience": "internal_evidence_only",
    })


@case("fec-candidate-person-mention-contributor-edge", "guard:no-contributor-edges")
def fec_candidate_person_mention_contributor_edge(rows: Rows, ledger: Ledger) -> None:
    # Wave 4A-1 / 52 U.S.C. 30111(a)(4): an FEC edge naming a private donor via person_mention is refused fail-closed.
    donor = ("person_mention", "fec-donor:" + "0" * 16)
    edge = _edge("principal_campaign_committee", ("fec_candidate", "H8CA99991"), donor,
                 date(2024, 1, 1), "fec_candidate", "x")
    _add_edge(rows, edge, asserted_by="fec:candidate-master",
              evidence_locator="spicy-regs:fec_candidate_history@sha256:" + "0" * 64 + '#{"candidate_id":"H8CA99991"}')


# The owner's publication rule (owner-witness-publication@2026-12-06) publishes ratified links only; the boundary holds.
@case("witness-source-event-published", "guard:witness-publication-ratified-only")
def witness_published(rows: Rows, ledger: Ledger) -> None:
    # The imported spicy-regs event carries the hearing record's names and quotes: it stays source-only.
    _witness_event(rows)["audience"] = "publishable"


@case("quarantined-witness-pair-published", "guard:witness-positive-is-ratified", "guard:witness-publication-ratified-only")
def quarantined_pair_published(rows: Rows, ledger: Ledger) -> None:
    # An unratified pair dressed as a ratified link: owner actor, E5, publishable. It is neither ratified nor published.
    held = next(row for row in rows["linked/review-queue"]
                if row["category"] == "identity-review-quarantine" and row["disposition"] == "held")
    rows["linked/entity-judgements"].append(
        _judgement("person", (held["left_source_system"], held["left_source_identifier"]),
                   (held["right_source_system"], held["right_source_identifier"]), "positive", "E5",
                   created_at=_at(2026, 12, 6, 12), actor="owner:rule-ratification@2026-12-05",
                   method="spicy-regs-person-identity-review@1", audience="publishable"))


@case("unratified-witness-person-published", "guard:witness-publication-ratified-only")
def touched_person_published(rows: Rows, ledger: Ledger) -> None:
    # A minted witness a quarantined pair touches stays internal with its positives; publishing the person alone
    # (its judgements stay internal, so guard:judgement-audience-within-participants has nothing to say) refuses.
    person = next(row for row in rows["linked/people"]
                  if row["primary_role"] == "hearing_witness" and row["status"] == "active"
                  and row["audience"] == "internal_evidence_only")
    person["audience"] = "publishable"


def _publish_held_witness_with_quarantine_rewrite(rows: Rows, *, disposition: str, ruling: str | None) -> None:
    """Rewrite every held quarantine row touching an internal active witness and publish the witness + its E5 positives."""
    person = next(row for row in rows["linked/people"]
                  if row["primary_role"] == "hearing_witness" and row["status"] == "active"
                  and row["audience"] == "internal_evidence_only")
    pid = person["person_id"]
    person_nodes = {
        (row["source_system"], row["source_identifier"])
        for row in rows["linked/entity-identifiers"]
        if row["entity_kind"] == "person" and row["person_id"] == pid
    }
    touched_q = [
        q for q in rows["linked/review-queue"]
        if q["category"] == "identity-review-quarantine" and q["disposition"] == "held"
        and ((q["left_source_system"], q["left_source_identifier"]) in person_nodes
             or (q["right_source_system"], q["right_source_identifier"]) in person_nodes)
    ]
    assert touched_q, f"expected held quarantine rows touching internal witness {pid}"
    for q in touched_q:
        q["disposition"] = disposition
        q["ruling"] = ruling
    person["audience"] = "publishable"
    for j in rows["linked/entity-judgements"]:
        if (j["retracted_at"] is None and j["judgement"] == "positive" and j["evidence_grade"] == "E5"
                and ((j["left_source_system"], j["left_source_identifier"]) in person_nodes
                     or (j["right_source_system"], j["right_source_identifier"]) in person_nodes)):
            j["audience"] = "publishable"


@case("witness-open-quarantine-published", "guard:witness-publication-ratified-only")
def open_quarantine_published(rows: Rows, ledger: Ledger) -> None:
    # Fail-closed quarantine allowlist: flipping a held quarantine row to disposition='open'
    # (even carrying the ratified ruling name) must NEVER allow its touched witness or E5 positives to publish.
    _publish_held_witness_with_quarantine_rewrite(rows, disposition="open", ruling="owner-witness-v2-ratified-minted")


@case("witness-non-ratified-closed-quarantine-published", "guard:witness-publication-ratified-only")
def non_ratified_closed_quarantine_published(rows: Rows, ledger: Ledger) -> None:
    # Fail-closed quarantine allowlist: closing a quarantine row under a non-ratification ruling
    # (e.g. e3-s15-no-information) must NEVER allow its touched witness or E5 positives to publish.
    _publish_held_witness_with_quarantine_rewrite(rows, disposition="closed", ruling="e3-s15-no-information")


@case("identity-review-event-dropped", "guard:identity-review-import-complete")
def witness_event_dropped(rows: Rows, ledger: Ledger) -> None:
    del rows["source/identity-review-events"][0]


@case("ct-person-key-in-a-witness-column", "guard:no-person-key-as-witness-key")
def person_key_as_witness_key(rows: Rows, ledger: Ledger) -> None:
    # The two keys share CT's 16-hex shape (REF-085): a pipeline that reads person_key for witness_key passes grammar.
    event = _witness_event(rows)
    appearance = _row(rows, "source/ct-witness-appearances", witness_key=event["witness_key_current"])
    event["witness_key_current"] = appearance["person_key"]


def _agency(ledger: Ledger, slug: str) -> str:
    return ledger.id_for("organization", "federal_agencies", slug)


def _step(rows: Rows, entity_id: str, kind: str, related: str, evidence: str, on: date = RETIRED_ON) -> None:
    rows["linked/entity-lifecycle-events"].append({
        "event_id": f"{entity_id}/{kind}/{on}/{related}", "entity_id": entity_id, "entity_kind": "organization",
        "event_kind": kind, "effective_on": on, "related_entity_id": related, "evidence": evidence,
    })


@case("merge-on-a-current-agency-outside-the-open-successions", "guard:open-succession-listed")
def unlisted_open_merge(rows: Rows, ledger: Ledger) -> None:
    # A pipeline dates EPA's merger into DOT but forgets the redirect and the retirement: EPA stays active.
    _step(rows, _agency(ledger, "environmental-protection-agency"), "merged",
          _agency(ledger, "transportation-department"), "failcase: constructed merge")


@case("transfer-recorded-both-ways-cycles-the-walk", "guard:succession-walk-terminates")
def walk_cycle(rows: Rows, ledger: Ledger) -> None:
    # NCLIS's functions went to IMLS (2010-12-22); a reversed copy of the event sends IMLS back to NCLIS.
    _step(rows, _agency(ledger, "institute-of-museum-and-library-services"), "deactivated",
          _agency(ledger, "national-commission-on-libraries-and-information-science"), "failcase: reversed transfer")


@case("overlapping-end-dated-once-per-entity-values", "guard:merge-gives-two-once-per-entity-values")
def overlapping_end_dated_once_per_entity(rows: Rows, ledger: Ledger) -> None:
    # Wave 2A: two overlapping historical (end-dated) once_per_entity identifiers on one entity must refuse.
    three_m = ledger.id_for("organization", "sam", "YLQMY5SGNE55")
    for lei, vf, vt in (("5493001KJTIIGC8Y1R12", date(2010, 1, 1), date(2015, 12, 31)),
                        ("5493001KJTIIGC8Y1R13", date(2014, 1, 1), date(2018, 12, 31))):
        rows["linked/entity-identifiers"].append({
            "entity_kind": "organization", "source_system": "lei", "source_identifier": lei,
            "person_id": None, "org_id": three_m, "is_primary": False,
            "valid_from": vf, "valid_through": vt, "audience": "publishable",
        })


@case("publishable-identifier-on-internal-entity", "guard:identifier-audience")
def publishable_id_on_internal_entity(rows: Rows, ledger: Ledger) -> None:
    # Wave 2A: a publishable identifier cannot sit on an internal_evidence_only entity.
    _row(rows, "linked/entity-identifiers", source_system="bioguide", source_identifier="X999991")["audience"] = "publishable"


@case("publishable-witness-revision-hold-identifier", "guard:identifier-audience")
def publishable_witness_revision_hold_id(rows: Rows, ledger: Ledger) -> None:
    # Wave 2A: a WITNESS_REVISION_HOLDS ct_witness_appearance key can never carry audience = 'publishable'.
    rows["linked/entity-identifiers"].append({
        "entity_kind": "person", "source_system": "ct_witness_appearance", "source_identifier": WITNESS_REVISION_HOLDS[0],
        "person_id": ledger.id_for("person", "bioguide", "C001054"), "org_id": None, "is_primary": False,
        "valid_from": date(2020, 1, 1), "valid_through": None, "audience": "publishable",
    })
