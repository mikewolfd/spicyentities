"""Compact synthetic fixture generator for zero-artifacts builds and fast guard failcases.

Provides a complete, schema-valid, guard-passing SpicyEntities dataset using only
in-repo vendored fixtures (RefSpec Agency Registry View 1.7, the pinned 3M SAM
record, constructed seed records) plus compact synthetic stand-ins for Phase 2
entities (legislators, committees, federal courts, witnesses, review queue, and
identifier attributes). Zero dependency on `../artifacts/` Phase 2 bundles or
the 991K-row production ID ledger.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from functools import lru_cache
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
from refspec.registry.uei_cage_identifiers import SAM_ENTITY_3M_PUBLIC_PIN, parse_sam_entity_public_response

from spicyentities._seed_data import (
    SEED_ACTOR,
    SEED_METHOD,
    SEED_SPONSOR_MENTION,
    _agency_rows,
    _agency_spec,
    _judgement,
    _org,
    _person,
    _seed_judgements,
    seed_relationships,
)
from spicyentities.agencies import AgencyView, agency_records, load_agency_view, seed_agencies
from spicyentities.bundles import Pins
from spicyentities.guards import TIME_SCOPED_SYSTEMS, anchor_recovery_systems, relationship_id, relationship_key
from spicyentities.ledger import GENESIS, PREFIXES, Anchor, EntityClaim, Ledger, head_path_for
from spicyentities.names import NAME_RULE
from spicyentities.paths import FIXTURES_DIR
from spicyentities.relationships import apply_relationship_audience_policy
from spicyentities.rulings import SETTLED_RECORDS, rule_queue
from spicyentities.witnesses import (
    CT_RELEASE,
    DIGEST_FIELDS,
    IMPORT_CATEGORY,
    INTERNAL,
    LOBBYIST,
    METHOD as WITNESS_METHOD,
    MINTED_RULING,
    QUARANTINE_CATEGORY,
    RULE as WITNESS_RULE,
    SOURCE_ARTIFACT_DIGEST,
    SYSTEM as WITNESS_SYSTEM,
    canonical as witness_canonical,
    digest as witness_digest,
    mint as mint_witnesses,
)

FIXTURE_SOURCE_SYSTEM = "fixture_synthetic"
FIXTURE_ACTOR = "reconciler:fixture"
FIXTURE_WITNESS_EXPECTED: Mapping[str, int] = {"events": 2, "quarantined": 1}
# Transitive closure (parents + successions) of the agencies exercised by guard failcases and every
# agency lifecycle pattern: active departments/sub-agencies, rename (HCFA->CMS), merge (PPRC/ProPAC->MedPAC),
# split (ICC->STB/DOT, BOEMRE->BOEM/BSEE), open succession + 2-hop walk (BOEM/BSEE->MMA), transfer
# (NCLIS->IMLS), termination (Panama Canal Commission), and dual regulations.gov codes (ACHP).
FIXTURE_AGENCY_IDS: tuple[int, ...] = (
    19, 45, 49, 145, 159, 221, 225, 253, 268, 284, 320, 342,
    400, 407, 440, 481, 492, 543, 559, 568, 575, 576, 591, 627,
)

_EMPTY_PINS = Pins({}, ("fixture-only", ""))


def _sha16(*parts: object) -> str:
    return sha256("|".join("" if p is None else str(p) for p in parts).encode("utf-8")).hexdigest()[:16]


def _fixture_entity_id(kind: str, system: str, identifier: str) -> str:
    digest = sha256(f"spicyentities:fixture-ledger:v1:{kind}:{system}:{identifier}".encode("utf-8")).hexdigest()[:16]
    return f"{PREFIXES[kind]}:{digest}"


def fixture_source_bytes() -> bytes:
    """Deterministic retained bytes representing the compact synthetic fixture source."""
    payload = {
        "kind": "spicyentities-compact-fixture",
        "version": 1,
        "witnessExpected": dict(FIXTURE_WITNESS_EXPECTED),
    }
    return (json.dumps(payload, sort_keys=True, indent=2) + "\n").encode("utf-8")


@lru_cache(maxsize=1)
def cached_agency_view() -> AgencyView:
    """Read and verify the vendored RefSpec Agency Registry View once per process."""
    return load_agency_view()


@lru_cache(maxsize=1)
def _cached_default_agencies() -> tuple[dict[str, Any], ...]:
    return tuple(seed_agencies(cached_agency_view(), FIXTURE_AGENCY_IDS))


def _agencies_fingerprint(agencies: Sequence[Mapping[str, Any]]) -> tuple[tuple[int, str, int | None], ...]:
    return tuple((row["id"], row["slug"], row["successor_id"]) for row in agencies)


def _filter_fiscal_to_agencies(gov: dict[str, Any], agencies: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    slugs = {row["slug"] for row in agencies}
    gov["fiscal"] = [row for row in gov["fiscal"] if row["agency_id"] in slugs]
    return gov


@lru_cache(maxsize=2)
def _cached_agency_records(fingerprint: tuple[tuple[int, str, int | None], ...]) -> dict[str, Any]:
    view = cached_agency_view()
    # Recompute from the canonical fixture agencies when the default fingerprint matches; callers passing
    # mutated agencies (e.g. simulated CMS rename) bypass this helper and compute directly.
    if fingerprint == _agencies_fingerprint(_cached_default_agencies()):
        default_agencies = [dict(row) for row in _cached_default_agencies()]
        return _filter_fiscal_to_agencies(agency_records(view, default_agencies, _EMPTY_PINS), default_agencies)
    raise KeyError("Non-default agencies must not hit the default cache")


def _agency_records_for(agencies: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    fp = _agencies_fingerprint(agencies)
    if fp == _agencies_fingerprint(_cached_default_agencies()):
        return copy.deepcopy(_cached_agency_records(fp))
    agency_list = [dict(row) for row in agencies]
    return _filter_fiscal_to_agencies(agency_records(cached_agency_view(), agency_list, _EMPTY_PINS), agency_list)


def _claim(
    system: str,
    identifier: str,
    entity_kind: str,
    fixture_sha: str,
    *,
    raw_value: str | None = None,
    holder_system: str | None = None,
    holder_identifier: str | None = None,
    locator: str | None = None,
) -> dict[str, Any]:
    raw = identifier if raw_value is None else raw_value
    loc = locator or f"fixture:{system}:{identifier}"
    return {
        "claim_id": f"clm-{_sha16(FIXTURE_SOURCE_SYSTEM, loc, system, raw, holder_system, holder_identifier)}",
        "source_system": system,
        "source_identifier": identifier,
        "raw_value": raw,
        "entity_kind": entity_kind,
        "holder_system": holder_system,
        "holder_identifier": holder_identifier,
        "claim_source": SEED_METHOD,
        "upstream_status": None,
        "valid_from": None,
        "valid_through": None,
        "locator": loc,
        "source_sha256": fixture_sha,
    }


def _synthetic_witness_data(fixture_sha: str) -> dict[str, Any]:
    """Build compact hash-chained witness events, CT appearances/meetings, minted people, judgements, and queue rows."""
    event_specs = (
        (
            "a100000000000001",
            "b200000000000001",
            "99000001",
            "Jordan Fixture Witness",
            "Example Policy Institute",
            900001,
            "house",
            "house_xml",
        ),
        (
            "a100000000000002",
            "b200000000000002",
            "99000002",
            "Taylor Fixture Witness",
            "Example Civic Coalition",
            900002,
            "senate",
            "senate_page",
        ),
    )
    quarantined_key = "a100000000000003"
    quarantined_person_key = "b200000000000003"
    quarantined_lobbyist = "99000002"  # Touches Taylor Fixture Witness -> keeps Taylor internal

    events: list[dict[str, Any]] = []
    appearances: list[dict[str, Any]] = []
    meetings_by_id: dict[int, dict[str, Any]] = {}
    queue: list[dict[str, Any]] = []
    decided: dict[str, str] = {}
    status: dict[str, tuple[str, str | None]] = {}

    previous_event_id: str | None = None
    for ordinal, (wkey, pkey, lob_id, name, org, meeting_id, chamber, ct_source) in enumerate(event_specs):
        ext_id = f"{LOBBYIST}:{lob_id}"
        body_sha = "sha256:" + sha256(f"fixture-hearing-body:{wkey}".encode("utf-8")).hexdigest()
        page_or_offset = f"p.{ordinal + 1}"
        quoted_span = f"{name}, {org}"
        candidate = {
            "candidate_id": f"lda_witness:{wkey}:{ext_id}",
            "stated_name": name,
            "stated_org": org,
            "body_sha256": body_sha,
            "page_or_offset": page_or_offset,
            "quoted_span": quoted_span,
            "external_native_id": ext_id,
            "rule_version": WITNESS_RULE,
            "subject_kind": WITNESS_SYSTEM,
            "release_id": CT_RELEASE,
            "source_generation_digest": SOURCE_ARTIFACT_DIGEST,
        }
        cand_digest = witness_digest({field: candidate[field] for field in DIGEST_FIELDS})
        scope = {
            "relationship": "same_person",
            "role": "witness_appearance_lobbyist",
            "valid_from": None,
            "valid_to": None,
            "validity_basis": "LDA None-None filing period (compact fixture)",
        }
        evidence = [{"kind": "fixture", "locator": page_or_offset}]
        event_body = {
            "previous_event_id": previous_event_id,
            "policy_version": WITNESS_RULE,
            "rule": WITNESS_RULE,
            "decision": "accepted",
            "candidate_digest": cand_digest,
            "witness_key": wkey,
            "external_native_id": ext_id,
            "candidate": candidate,
            "reviewer": "blind-neon-review-v2",
            "decided_at": "2026-11-28T00:00:00Z",
            "reason": "Compact fixture ratified witness match.",
            "evidence": evidence,
            "scope": scope,
        }
        event_id = witness_digest(event_body)
        full_event = {**event_body, "event_id": event_id}
        previous_event_id = event_id

        events.append({
            "event_ordinal": ordinal,
            "event_id": event_id,
            "previous_event_id": event_body["previous_event_id"],
            "policy_version": WITNESS_RULE,
            "rule": WITNESS_RULE,
            "decision": "accepted",
            "candidate_id": candidate["candidate_id"],
            "candidate_digest": cand_digest,
            "witness_key": wkey,
            "external_native_id": ext_id,
            "relation": scope["relationship"],
            "role": scope["role"],
            "stated_name": name,
            "stated_org": org,
            "body_sha256": body_sha,
            "page_or_offset": page_or_offset,
            "quoted_span": quoted_span,
            "release_id": CT_RELEASE,
            "source_generation_digest": SOURCE_ARTIFACT_DIGEST,
            "reviewer": event_body["reviewer"],
            "decided_at": event_body["decided_at"],
            "reason": event_body["reason"],
            "valid_from": None,
            "valid_to": None,
            "validity_basis": scope["validity_basis"],
            "evidence_json": witness_canonical(evidence).decode("utf-8"),
            "scope_json": witness_canonical(scope).decode("utf-8"),
            "event_json": witness_canonical(full_event).decode("utf-8"),
            "source_artifact_digest": SOURCE_ARTIFACT_DIGEST,
            "ct_release_pinned": CT_RELEASE,
            "witness_key_status": "live",
            "witness_key_current": wkey,
            "audience": INTERNAL,
            "source_sha256": fixture_sha,
        })
        status[wkey] = ("live", wkey)
        appearances.append({
            "witness_key": wkey,
            "person_key": pkey,
            "occasion": f"meeting:{meeting_id}",
            "source": ct_source,
            "event_id": meeting_id,
            "audience": INTERNAL,
            "source_sha256": fixture_sha,
        })
        meetings_by_id[meeting_id] = {
            "event_id": meeting_id,
            "chamber": chamber,
            "source_sha256": fixture_sha,
        }
        locator = f"spicy-regs:person_identity_decisions#{event_id}"
        left, right = sorted(((WITNESS_SYSTEM, wkey), (LOBBYIST, lob_id)))
        qid = f"rq-{_sha16(IMPORT_CATEGORY, 'person', *left, *right, WITNESS_METHOD, locator)}"
        queue.append({
            "queue_id": qid,
            "category": IMPORT_CATEGORY,
            "reason": "spicy-regs accepted identity_review decision (compact fixture)",
            "entity_kind": "person",
            "left_source_system": left[0],
            "left_source_identifier": left[1],
            "right_source_system": right[0],
            "right_source_identifier": right[1],
            "proposed": "positive",
            "evidence_grade": None,
            "method_version": WITNESS_METHOD,
            "locator": locator,
            "detail": f"live {wkey}",
            "source_sha256": fixture_sha,
        })
        decided[qid] = MINTED_RULING

    appearances.append({
        "witness_key": quarantined_key,
        "person_key": quarantined_person_key,
        "occasion": "meeting:900001",
        "source": "house_xml",
        "event_id": 900001,
        "audience": INTERNAL,
        "source_sha256": fixture_sha,
    })
    q_locator = f"fixture:witness-quarantine#lda_witness:{quarantined_key}:{LOBBYIST}:{quarantined_lobbyist}"
    q_left, q_right = sorted(((WITNESS_SYSTEM, quarantined_key), (LOBBYIST, quarantined_lobbyist)))
    q_id = f"rq-{_sha16(QUARANTINE_CATEGORY, 'person', *q_left, *q_right, WITNESS_METHOD, q_locator)}"
    queue.append({
        "queue_id": q_id,
        "category": QUARANTINE_CATEGORY,
        "reason": "pair quarantined by spicy-regs person-identity-review/1 (compact fixture)",
        "entity_kind": "person",
        "left_source_system": q_left[0],
        "left_source_identifier": q_left[1],
        "right_source_system": q_right[0],
        "right_source_identifier": q_right[1],
        "proposed": "positive",
        "evidence_grade": None,
        "method_version": WITNESS_METHOD,
        "locator": q_locator,
        "detail": "quarantine_reasons=['gap_over_5_years']",
        "source_sha256": fixture_sha,
    })
    decided[q_id] = "owner-witness-quarantine-held"

    withheld = frozenset({(WITNESS_SYSTEM, quarantined_key), (LOBBYIST, quarantined_lobbyist)})
    specs, judgements, claims, flags = mint_witnesses(events, status, fixture_sha, withheld=withheld)
    assert not flags
    return {
        "events": events,
        "appearances": appearances,
        "meetings": sorted(meetings_by_id.values(), key=lambda row: row["event_id"]),
        "queue": queue,
        "decided": decided,
        "specs": specs,
        "judgements": judgements,
        "claims": claims,
    }


def _synthetic_phase2_standins(fixture_sha: str) -> dict[str, Any]:
    """Compact synthetic stand-ins covering Phase 2 entity classes and guard failcase anchors."""
    specs = [
        # P1/P2 legislator stand-in (supports dime_wrong_person negative merge guard test)
        _person(
            ("bioguide", "J000013"),
            "Henry M. Jackson",
            "henry m jackson",
            "legislator",
            birth_year=1912,
            identifiers=[("bioguide", "J000013"), ("icpsr", "4851")],
            audience="publishable",
        ),
        # Public legislator + FEC candidacy stand-in (exercises publishable institutional relationship)
        _person(
            ("bioguide", "C001054"),
            "Jerry Carl",
            "jerry carl",
            "legislator",
            birth_year=1958,
            identifiers=[("bioguide", "C001054"), ("fec_candidate", "H0AL01055")],
            audience="publishable",
        ),
        # Public FEC committee stand-in (exercises publishable institutional relationship)
        _org(
            ("fec_committee", "C00697789"),
            "JERRY CARL FOR CONGRESS",
            "pac",
            identifiers=[("fec_committee", "C00697789")],
            state="AL",
            audience="publishable",
        ),
        # Publishable SEC issuer stand-ins (supports all_public_edge guard:relationship-audience-rule test)
        _org(
            ("sec", "0000999901"),
            "Example Public Holdings Inc.",
            "public_company",
            identifiers=[("sec", "0000999901")],
            state="DE",
            audience="publishable",
        ),
        _org(
            ("sec", "0000999902"),
            "Example Public Issuer Corp.",
            "public_company",
            identifiers=[("sec", "0000999902")],
            state="DE",
            audience="publishable",
        ),
        # Congressional committees stand-ins (supports committee_code_twice PK guard test)
        _org(
            ("house_committee", "hsbu00"),
            "House Committee on the Budget",
            "congressional_committee",
            identifiers=[("house_committee", "hsbu00")],
            audience="publishable",
        ),
        _org(
            ("house_committee", "hsag00"),
            "House Committee on Agriculture",
            "congressional_committee",
            identifiers=[("house_committee", "hsag00")],
            audience="publishable",
        ),
        # Federal court stand-in (supports court_two_ids once-per-entity guard test)
        _org(
            ("courtlistener_court", "akd"),
            "District Court, D. Alaska",
            "federal_court",
            identifiers=[("courtlistener_court", "akd")],
            state="AK",
            audience="publishable",
        ),
        # Higher-education stand-in (exercises ipeds_unitid + linked/identifier-attributes)
        _org(
            ("ipeds_unitid", "999901"),
            "Example State University",
            "higher_education",
            identifiers=[("ipeds_unitid", "999901")],
            state="VA",
            audience="publishable",
        ),
    ]
    claims = [
        _claim("bioguide", "J000013", "person", fixture_sha),
        _claim("icpsr", "4851", "person", fixture_sha, holder_system="bioguide", holder_identifier="J000013"),
        _claim("bioguide", "C001054", "person", fixture_sha),
        _claim("fec_candidate", "H0AL01055", "person", fixture_sha, holder_system="bioguide", holder_identifier="C001054"),
        _claim("fec_committee", "C00697789", "organization", fixture_sha),
        _claim("sec", "0000999901", "organization", fixture_sha),
        _claim("sec", "0000999902", "organization", fixture_sha),
        _claim("house_committee", "hsbu00", "organization", fixture_sha),
        _claim("house_committee", "hsag00", "organization", fixture_sha),
        _claim("courtlistener_court", "akd", "organization", fixture_sha),
        _claim("ipeds_unitid", "999901", "organization", fixture_sha),
    ]
    at = datetime(2026, 12, 4, tzinfo=UTC)
    judgements = [
        {
            "kind": "person",
            "left": ("bioguide", "J000013"),
            "right": ("icpsr", "4851"),
            "judgement": "positive",
            "grade": "E4",
            "created_at": at,
            "actor": FIXTURE_ACTOR,
            "method": SEED_METHOD,
            "rationale": "Compact fixture Voteview link for Henry M. Jackson.",
            "audience": "publishable",
        },
        {
            "kind": "person",
            "left": ("bonica_rid", "cand1610"),
            "right": ("icpsr", "4851"),
            "judgement": "negative",
            "grade": "E4",
            "created_at": at,
            "actor": FIXTURE_ACTOR,
            "method": SEED_METHOD,
            "rationale": "Compact fixture P2 negative: DIME rid cand1610 (Jesse Jackson) is not Voteview icpsr 4851.",
            "audience": "internal_evidence_only",
        },
        {
            "kind": "person",
            "left": ("bioguide", "C001054"),
            "right": ("fec_candidate", "H0AL01055"),
            "judgement": "positive",
            "grade": "E4",
            "created_at": at,
            "actor": FIXTURE_ACTOR,
            "method": SEED_METHOD,
            "rationale": "Compact fixture legislator FEC candidacy link.",
            "audience": "publishable",
        },
    ]
    attributes = [
        {
            "entity_kind": "organization",
            "source_system": "ipeds_unitid",
            "source_identifier": "999901",
            "attribute": "opeid_participation",
            "value": "00999900",
            "valid_from": None,
            "valid_through": None,
            "method_version": SEED_METHOD,
            "locator": "fixture:ipeds:999901",
            "ruling": "e3-s6-shared-attribute",
            "source_sha256": fixture_sha,
        },
    ]
    ein_attributes = [
        {
            "ein": "999999902",
            "org_name": "EXAMPLE MEDICAL ASSOCIATION",
            "form8871_filings": 2,
            "distinct_names": 2,
            "names": "EXAMPLE MEDICAL ASSOCIATION | EXAMPLE MEDICAL ASSOCIATION PAC",
            "shared_ein_multiple_names": True,
            "locator": "fixture:irs527:999999902",
            "source_sha256": fixture_sha,
        },
    ]
    pcc_key = relationship_key("fec_candidate", "H0AL01055", "principal_campaign_committee", "fec_committee", "C00697789")
    relationships = [
        {
            "relationship_id": relationship_id(pcc_key, "fec:candidate-master", "2020-01-01"),
            "relationship_key": pcc_key,
            "relationship_type": "principal_campaign_committee",
            "subject_kind": "person",
            "subject_system": "fec_candidate",
            "subject_identifier": "H0AL01055",
            "object_kind": "organization",
            "object_system": "fec_committee",
            "object_identifier": "C00697789",
            "valid_from": date(2020, 1, 1),
            "valid_through": date(2024, 12, 31),
            "validity_basis": "cycle",
            "first_observed_on": None,
            "last_observed_on": None,
            "observation_count": 1,
            "role_detail": None,
            "asserted_by": "fec:candidate-master",
            "method_version": "rl1-fec@1",
            "evidence_locator": f'spicy-regs:fec_candidate_history@sha256:{fixture_sha}#{{"candidate_id":"H0AL01055"}}',
            "assertion_basis": "publisher_stated",
            "audience": "internal_evidence_only",
            "source_sha256": fixture_sha,
        },
    ]
    return {
        "specs": specs,
        "claims": claims,
        "judgements": judgements,
        "attributes": attributes,
        "ein_attributes": ein_attributes,
        "relationships": relationships,
    }


def _constructed_and_agency_specs(
    agencies: Sequence[Mapping[str, Any]],
    uei: str,
    legal_business_name: str,
) -> list[dict[str, Any]]:
    by_fr = {row["id"]: dict(row) for row in agencies}
    predecessors: dict[int, list[Mapping[str, Any]]] = {}
    for row in by_fr.values():
        if row["successor_id"] is not None:
            predecessors.setdefault(row["successor_id"], []).append(row)
            if by_fr[row["successor_id"]].setdefault("_renamed_on", row["succession_date"]) != row["succession_date"]:
                raise ValueError(f"Agency {row['successor_id']} takes renames on two dates")
    specs = [_agency_spec(row, by_fr, predecessors) for row in by_fr.values() if row["successor_id"] is None]
    morgan = ("bioguide", "X999992")
    specs += [
        _person(("bioguide", "X999991"), "Avery Example", "avery example", "legislator", birth_year=1940,
                identifiers=[("bioguide", "X999991"), ("fec_candidate", "H8CA99991")]),
        _person(morgan, "Morgan E. Example", "morgan e example", "legislator", birth_year=1950,
                identifiers=[morgan, ("fec_candidate", "S8NY99992")]),
        {**_person(("fec_candidate", "S8NY99992"), "Morgan E. Example", "morgan e example", "candidate",
                   birth_year=None, identifiers=[], status="duplicate"),
         "redirect": (morgan, "duplicate", date(2026, 11, 15)),
         "events": [("duplicate", date(2026, 11, 15), morgan, "seed judgement bioguide:X999992 = fec_candidate:S8NY99992")]},
        _person(("fjc", "999999991"), "Rowan E. Example Jr.", "rowan ellis example jr", "judge", birth_year=1955,
                identifiers=[("fjc", "999999991")]),
        _person(("fjc", "999999992"), "Quinn Lee Example", "quinn lee example", "judge", birth_year=1970,
                identifiers=[("fjc", "999999992")]),
        _person(("nppes", "1999999919"), "Sage T. Example", "sage taylor example", "clinician", birth_year=1969,
                identifiers=[("nppes", "1999999919")]),
        _person(("nppes", "1999999927"), "Avery Example", "avery example", "clinician", birth_year=1982,
                identifiers=[("nppes", "1999999927")]),
        _org(("sam", uei), legal_business_name, "sam_registrant", identifiers=[("sam", uei)], country=None,
             audience="publishable"),
        _org(("sec", "9999999901"), "Example Manufacturing Company", "public_company", state="MN",
             identifiers=[("sec", "9999999901"), ("ein", "999999901"), ("lda_registrant", "999999902"),
                          ("lda_client", "999999904")]),
        _org(("ein", "999999902"), "Example Medical Association", "nonprofit", state="IL",
             identifiers=[("ein", "999999902"), ("lda_registrant", "999999901"), ("lda_client", "999999903")]),
        _org(("fec_committee", "C99999993"), "EXAMPLE MEDICAL ASSOCIATION POLITICAL ACTION COMMITTEE", "pac",
             identifiers=[("fec_committee", "C99999993")]),
        _org(("fec_committee", "C99999991"), "Avery Example for Congress", "pac", state="CA",
             identifiers=[("fec_committee", "C99999991")]),
        _org(("fec_committee", "C99999992"), "Friends of Morgan Example", "pac", state="NY",
             identifiers=[("fec_committee", "C99999992")]),
    ]
    return specs


def _fixture_anchors_for(agencies: Sequence[Mapping[str, Any]], uei: str, legal_business_name: str) -> list[Anchor]:
    fixture_sha = sha256(fixture_source_bytes()).hexdigest()
    specs = _constructed_and_agency_specs(agencies, uei, legal_business_name)
    specs += _synthetic_phase2_standins(fixture_sha)["specs"]
    specs += _synthetic_witness_data(fixture_sha)["specs"]
    return [(spec["kind"], *spec["anchor"]) for spec in specs]


@lru_cache(maxsize=1)
def build_fixture_ledger() -> Ledger:
    """Deterministic in-memory Ledger covering every anchor in the compact synthetic fixture.

    Zero dependency on `ledger/` or `../artifacts/spicyentities-ledger/`.
    """
    raw = (FIXTURES_DIR / "sam-entity-3m-public.json").read_bytes()
    sam = parse_sam_entity_public_response(raw, pin=SAM_ENTITY_3M_PUBLIC_PIN)
    uei, = sam.ueis
    anchors = _fixture_anchors_for(_cached_default_agencies(), uei.identifier.value, uei.legal_business_name)
    by_anchor: dict[Anchor, str] = {}
    prev = GENESIS
    for seq, (kind, system, identifier) in enumerate(anchors, 1):
        entity_id = _fixture_entity_id(kind, system, identifier)
        by_anchor[(kind, system, identifier)] = entity_id
        line = (json.dumps({
            "seq": seq,
            "entity_id": entity_id,
            "entity_kind": kind,
            "anchor": {"source_system": system, "source_identifier": identifier},
            "issued_at": "2026-11-22T00:00:00Z",
            "prev_sha256": prev,
        }, sort_keys=True) + "\n").encode("utf-8")
        prev = sha256(line).hexdigest()
    return Ledger(Path("<fixture-ledger>"), by_anchor, prev)


def write_fixture_ledger(dest: Path) -> Path:
    """Write the compact fixture ledger as a hash-chained JSONL + head.json under `dest` (no shards)."""
    dest.mkdir(parents=True, exist_ok=True)
    tail = dest / "entity-ids.jsonl"
    ledger = build_fixture_ledger()
    prev = GENESIS
    lines: list[bytes] = []
    for seq, ((kind, system, identifier), entity_id) in enumerate(ledger.by_anchor.items(), 1):
        line = (json.dumps({
            "seq": seq,
            "entity_id": entity_id,
            "entity_kind": kind,
            "anchor": {"source_system": system, "source_identifier": identifier},
            "issued_at": "2026-11-22T00:00:00Z",
            "prev_sha256": prev,
        }, sort_keys=True) + "\n").encode("utf-8")
        prev = sha256(line).hexdigest()
        lines.append(line)
    tail.write_bytes(b"".join(lines))
    head_path_for(tail).write_bytes(
        (json.dumps({"seq": len(lines), "sha256": prev}, sort_keys=True) + "\n").encode("utf-8")
    )
    return tail


def fixture_seed_rows(
    sha_by_system: Mapping[str, str],
    agencies: Sequence[Mapping[str, Any]],
    sam_row: dict[str, Any],
    ledger: Ledger,
    *,
    as_of: str = "2026-11-22",
) -> dict[str, list[dict[str, Any]]]:
    """Assemble all compact-fixture dataset rows (zero Phase 2 `../artifacts/` bundle reads)."""
    fixture_sha = sha_by_system[FIXTURE_SOURCE_SYSTEM]
    agency_rows = _agency_rows(agencies, sha_by_system["federal_agencies"])
    gov = _agency_records_for(agencies)
    standins = _synthetic_phase2_standins(fixture_sha)
    witnesses = _synthetic_witness_data(fixture_sha)

    specs = _constructed_and_agency_specs(agencies, sam_row["uei"], sam_row["legal_business_name"])
    specs += standins["specs"]
    specs += witnesses["specs"]

    claims = [
        EntityClaim(
            spec["kind"],
            spec["anchor"],
            tuple(
                (system, value)
                for system, value, _, _, valid_through in spec["identifiers"]
                if valid_through is None or system not in TIME_SCOPED_SYSTEMS
            ),
        )
        for spec in specs
    ]
    ids, missing = ledger.resolve(claims, recovery_systems=anchor_recovery_systems())
    if missing:
        raise KeyError(f"No fixture entity ID issued for {[claim.anchor for claim in missing]}")

    people: list[dict[str, Any]] = []
    organizations: list[dict[str, Any]] = []
    identifiers: list[dict[str, Any]] = []
    labels: list[dict[str, Any]] = []
    redirects: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []

    for spec in specs:
        entity_id, kind = ids[spec["anchor"]], spec["kind"]
        if kind == "person":
            people.append({"person_id": entity_id, **spec["row"]})
        else:
            organizations.append({
                "org_id": entity_id,
                **spec["row"],
                "parent_org_id": ids[spec["parent"]] if spec.get("parent") else None,
            })
        for system, value, primary, valid_from, valid_through in spec["identifiers"]:
            identifiers.append({
                "entity_kind": kind,
                "source_system": system,
                "source_identifier": value,
                "person_id": entity_id if kind == "person" else None,
                "org_id": entity_id if kind == "organization" else None,
                "is_primary": primary,
                "valid_from": valid_from,
                "valid_through": valid_through,
            })
        tenure: dict[tuple[str, str], int] = {}
        for label_kind, label, valid_from, valid_through in sorted(
            spec["labels"], key=lambda lab: (lab[0], lab[1], lab[2] is not None, lab[2] or date.min)
        ):
            ordinal = tenure[(label_kind, label)] = tenure.get((label_kind, label), -1) + 1
            labels.append({
                "entity_id": entity_id,
                "label_kind": label_kind,
                "label": label,
                "tenure": ordinal,
                "entity_kind": kind,
                "valid_from": valid_from,
                "valid_through": valid_through,
            })
        if (redirect := spec.get("redirect")) is not None:
            target, reason, since = redirect
            redirects.append({
                "superseded_id": entity_id,
                "entity_kind": kind,
                "current_id": ids[target],
                "reason": reason,
                "since": since,
            })
        for event_kind, effective_on, related, evidence in spec.get("events", ()):
            related_id = ids[related] if related else None
            event_id = "/".join(filter(None, (entity_id, event_kind, effective_on.isoformat(), related_id)))
            events.append({
                "event_id": event_id,
                "entity_id": entity_id,
                "entity_kind": kind,
                "event_kind": event_kind,
                "effective_on": effective_on,
                "related_entity_id": related_id,
                "evidence": evidence,
            })

    def pid(system: str, value: str) -> str:
        return ids[(system, value)]

    avery, morgan = pid("bioguide", "X999991"), pid("bioguide", "X999992")
    sage = pid("nppes", "1999999919")
    match_targets = {
        ("irs_eo", "999999902"): ("organization", pid("ein", "999999902")),
        ("bioguide", "X999991"): ("person", avery),
        ("fec_candidate", "H8CA99991"): ("person", avery),
        ("bioguide", "X999992"): ("person", morgan),
        ("fec_candidate", "S8NY99992"): ("person", morgan),
        ("fjc", "999999991"): ("person", pid("fjc", "999999991")),
        ("fjc", "999999992"): ("person", pid("fjc", "999999992")),
        ("nppes", "1999999919"): ("person", sage),
        ("sam", sam_row["uei"]): ("organization", pid("sam", sam_row["uei"])),
        ("sec", "9999999901"): ("organization", pid("sec", "9999999901")),
        ("fec_committee", "C99999993"): ("organization", pid("fec_committee", "C99999993")),
    }
    match_prefix = {
        "irs_eo": "irs",
        "bioguide": "bio",
        "fec_candidate": "fec",
        "fjc": "fjc",
        "nppes": "npi",
        "sam": "sam",
        "sec": "sec",
        "fec_committee": "fec",
    }

    review_queue = sorted(
        rule_queue(
            [*gov["queue"], *witnesses["queue"], *(dict(row) for row, _ in SETTLED_RECORDS)],
            {
                **gov["decided"],
                **witnesses["decided"],
                **{row["queue_id"]: ruling for row, ruling in SETTLED_RECORDS},
            },
        ),
        key=lambda row: row["queue_id"],
    )

    all_judgements = _seed_judgements() + [
        _judgement(
            j["kind"],
            j["left"],
            j["right"],
            j["judgement"],
            j["grade"],
            created_at=j["created_at"],
            retracted_at=j.get("retracted_at"),
            actor=j["actor"],
            method=j["method"],
            rationale=j["rationale"],
            audience=j["audience"],
        )
        for j in (*gov["judgements"], *standins["judgements"], *witnesses["judgements"])
    ]
    raw_relationships = [
        {**{k: v for k, v in edge.items() if k != "source"}, "source_sha256": sha_by_system[edge["source"]]}
        for edge in seed_relationships()
    ] + standins["relationships"]
    edge_schema = pa.schema([
        ("relationship_id", pa.string()),
        ("relationship_key", pa.string()),
        ("relationship_type", pa.string()),
        ("subject_kind", pa.string()),
        ("subject_system", pa.string()),
        ("subject_identifier", pa.string()),
        ("object_kind", pa.string()),
        ("object_system", pa.string()),
        ("object_identifier", pa.string()),
        ("valid_from", pa.date32()),
        ("valid_through", pa.date32()),
        ("validity_basis", pa.string()),
        ("first_observed_on", pa.date32()),
        ("last_observed_on", pa.date32()),
        ("observation_count", pa.int64()),
        ("role_detail", pa.string()),
        ("asserted_by", pa.string()),
        ("method_version", pa.string()),
        ("evidence_locator", pa.string()),
        ("assertion_basis", pa.string()),
        ("audience", pa.string()),
        ("source_sha256", pa.string()),
    ])
    relationships = apply_relationship_audience_policy(
        pa.Table.from_pylist(raw_relationships, schema=edge_schema),
        people=pa.Table.from_pylist(
            [{"person_id": r["person_id"], "audience": r["audience"]} for r in people],
            schema=pa.schema([("person_id", pa.string()), ("audience", pa.string())]),
        ),
        organizations=pa.Table.from_pylist(
            [{"org_id": r["org_id"], "audience": r["audience"]} for r in organizations],
            schema=pa.schema([("org_id", pa.string()), ("audience", pa.string())]),
        ),
        identifiers=pa.Table.from_pylist(
            [
                {
                    "source_system": r["source_system"],
                    "source_identifier": r["source_identifier"],
                    "person_id": r["person_id"],
                    "org_id": r["org_id"],
                    "valid_from": r["valid_from"],
                    "valid_through": r["valid_through"],
                }
                for r in identifiers
            ],
            schema=pa.schema([
                ("source_system", pa.string()),
                ("source_identifier", pa.string()),
                ("person_id", pa.string()),
                ("org_id", pa.string()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
            ]),
        ),
        judgements=pa.Table.from_pylist(
            [
                {
                    "retracted_at": r["retracted_at"],
                    "judgement": r["judgement"],
                    "left_source_system": r["left_source_system"],
                    "left_source_identifier": r["left_source_identifier"],
                    "right_source_system": r["right_source_system"],
                    "right_source_identifier": r["right_source_identifier"],
                }
                for r in all_judgements
            ],
            schema=pa.schema([
                ("retracted_at", pa.timestamp("us", tz="UTC")),
                ("judgement", pa.string()),
                ("left_source_system", pa.string()),
                ("left_source_identifier", pa.string()),
                ("right_source_system", pa.string()),
                ("right_source_identifier", pa.string()),
            ]),
        ),
        redirects=pa.Table.from_pylist(
            [{"superseded_id": r["superseded_id"], "current_id": r["current_id"]} for r in redirects],
            schema=pa.schema([("superseded_id", pa.string()), ("current_id", pa.string())]),
        ),
        as_of=as_of,
    ).to_pylist()

    return {
        "source/federal-agencies": agency_rows,
        "source/sam-entities-ref": [dict(sam_row)],
        "linked/people": people,
        "linked/organizations": organizations,
        "linked/entity-relationships": relationships,
        "source/relationship-mentions": [{
            "mention_system": SEED_SPONSOR_MENTION[0],
            "mention_identifier": SEED_SPONSOR_MENTION[1],
            "mention_family": "fec-connected-org",
            "mention_text": "EXAMPLE MEDICAL ASSOCIATION",
            "normalized_text": "example medical association",
            "rule_version": NAME_RULE,
            "edge_count": 1,
            "locator": 'seed:fec-committees-ref#{"committee_id":"C99999993"}',
            "source_sha256": sha_by_system["fec_committee"],
        }],
        "linked/entity-identifiers": identifiers,
        "linked/entity-judgements": all_judgements,
        "linked/entity-redirects": redirects,
        "linked/entity-labels": labels,
        "linked/entity-lifecycle-events": events,
        "linked/entity-overrides": [],
        "linked/review-queue": review_queue,
        "source/identity-review-events": witnesses["events"],
        "source/ct-witness-appearances": witnesses["appearances"],
        "source/ct-meetings": witnesses["meetings"],
        "linked/identifier-attributes": standins["attributes"],
        "source/bundle-identifier-claims": [*gov["claims"], *standins["claims"], *witnesses["claims"]],
        "source/agency-fiscal-codes": gov["fiscal"],
        "source/irs527-ein-attributes": standins["ein_attributes"],
        "linked/entity-matches": [
            {
                "match_id": f"m-{match_prefix[system]}-{key}",
                "entity_id": entity_id,
                "entity_kind": kind,
                "source_system": system,
                "source_key": key,
                "match_method": "exact_authority_key",
                "confidence": 1.0,
                "override_id": None,
            }
            for (system, key), (kind, entity_id) in match_targets.items()
        ],
    }
