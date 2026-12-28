"""Regression tests for public federal records publication policy (ss-abet).

Verifies:
1. Public federal organization registries (SAM.gov, SEC EDGAR issuers, FEC committees,
   FDIC institutions, federal agencies, congressional committees, courts, accredited schools)
   carry ``audience="publishable"`` by default.
2. Public institutional relationships between two publishable entities carry
   ``audience="publishable"`` when named in ``guards.RELATIONSHIP_AUDIENCE_RULES``.
3. Private individuals (``sec_person``, quarantine-touched / unratified witnesses, clinicians),
   provisional sub-units, constructed fixtures, edges touching any ``internal_evidence_only``
   or unresolved endpoint, unlisted edge types, statutorily restricted sources
   (52 U.S.C. 30111(a)(4) / 5 U.S.C. 13107), and negative judgements stay
   ``internal_evidence_only``.
"""

from __future__ import annotations

from collections import Counter
from datetime import UTC, date, datetime
from hashlib import sha256

import duckdb
import pyarrow as pa
import pytest
from _artifacts import require_ledger_shards, require_phase2_bundles

from spicyentities import discovery
from spicyentities._seed_data import _seed_rows_by_dataset
from spicyentities.agencies import load_agency_view, seed_agencies
from spicyentities.build import SEED_OBSERVED_AT
from spicyentities.bundles import load_pins
from spicyentities.guards import (
    RELATIONSHIP_AUDIENCE_RULES,
    RELATIONSHIP_TYPES,
    entity_resolution_guards,
    relationship_guards,
    relationship_id,
    relationship_key,
)
from spicyentities.landing_registrants import ANCHORED
from spicyentities.ledger import load_ledger
from spicyentities.relationships import (
    apply_relationship_audience_policy,
    require_allowed,
)
from spicyentities.rulings import (
    AUDIENCE_RULINGS,
    PUBLIC_FEDERAL_CANDIDATES,
    PUBLIC_FEDERAL_RECORDS,
    SEC_SECTION16_OFFICERS_DIRECTORS,
    WITNESS_PUBLICATION_V3,
)


def _guard_sql(name: str, as_of: str = "2026-11-22", object_table: str = "projected_relationships") -> str:
    rule = next(r for r in relationship_guards() if r["name"] == name)
    return rule["query"].replace("${object}", object_table).replace("(SELECT MAX(as_of) FROM projected_relationships)", f"DATE '{as_of}'")


def _edge_row(
    rtype: str,
    subj_kind: str,
    subj_sys: str,
    subj_id: str,
    obj_kind: str,
    obj_sys: str,
    obj_id: str,
    *,
    asserted_by: str = "usaspending:recipient-profile",
    locator: str | None = None,
    audience: str = "internal_evidence_only",
    valid_from: date = date(2025, 1, 1),
) -> dict[str, object]:
    key = relationship_key(subj_sys, subj_id, rtype, obj_sys, obj_id)
    rid = relationship_id(key, asserted_by, valid_from.isoformat())
    if locator is None:
        if asserted_by == "seed:constructed":
            locator = f"seed:fixture#{subj_id}"
        else:
            locator = f"usaspending:recipient_profile@sha256:{'a' * 64}#{subj_id}"
    return {
        "relationship_id": rid,
        "relationship_key": key,
        "relationship_type": rtype,
        "subject_kind": subj_kind,
        "subject_system": subj_sys,
        "subject_identifier": subj_id,
        "object_kind": obj_kind,
        "object_system": obj_sys,
        "object_identifier": obj_id,
        "role_detail": None,
        "valid_from": valid_from,
        "valid_through": None,
        "validity_basis": "observed",
        "assertion_basis": "publisher_stated",
        "asserted_by": asserted_by,
        "method_version": "test@1",
        "audience": audience,
        "first_observed_on": valid_from,
        "last_observed_on": valid_from,
        "observation_count": 1,
        "evidence_locator": locator,
        "source_sha256": "a" * 64,
    }


def _edges_arrow(rows: list[dict[str, object]]) -> pa.Table:
    schema = pa.schema([
        ("relationship_id", pa.string()),
        ("relationship_key", pa.string()),
        ("relationship_type", pa.string()),
        ("subject_kind", pa.string()),
        ("subject_system", pa.string()),
        ("subject_identifier", pa.string()),
        ("object_kind", pa.string()),
        ("object_system", pa.string()),
        ("object_identifier", pa.string()),
        ("role_detail", pa.string()),
        ("valid_from", pa.date32()),
        ("valid_through", pa.date32()),
        ("validity_basis", pa.string()),
        ("assertion_basis", pa.string()),
        ("asserted_by", pa.string()),
        ("method_version", pa.string()),
        ("audience", pa.string()),
        ("first_observed_on", pa.date32()),
        ("last_observed_on", pa.date32()),
        ("observation_count", pa.int64()),
        ("evidence_locator", pa.string()),
        ("source_sha256", pa.string()),
    ])
    return pa.Table.from_pylist(rows, schema=schema)


def _synthetic_graph() -> dict[str, pa.Table]:
    people = pa.table({
        "person_id": pa.array([
            "person:1111111111111111",  # public legislator
            "person:2222222222222222",  # private SEC reporting owner
            "person:3333333333333333",  # private/quarantined witness or clinician
        ], pa.string()),
        "audience": pa.array([
            "publishable",
            "internal_evidence_only",
            "internal_evidence_only",
        ], pa.string()),
    })
    organizations = pa.table({
        "org_id": pa.array([
            "org:1111111111111111",  # public SAM child
            "org:2222222222222222",  # public SAM parent (target of redirect)
            "org:3333333333333333",  # public congressional committee
            "org:4444444444444444",  # public FEC committee
            "org:5555555555555555",  # public SEC issuer A
            "org:6666666666666666",  # public SEC issuer B (institutional holder)
            "org:7777777777777777",  # internal provisional / fixture org
            "org:8888888888888888",  # superseded org redirecting to org:2222222222222222
        ], pa.string()),
        "audience": pa.array([
            "publishable",
            "publishable",
            "publishable",
            "publishable",
            "publishable",
            "publishable",
            "internal_evidence_only",
            "internal_evidence_only",
        ], pa.string()),
    })
    identifiers = pa.table({
        "entity_kind": pa.array([
            "person", "person", "person", "person",
            "organization", "organization", "organization", "organization",
            "organization", "organization", "organization", "organization",
            "organization", "organization", "organization", "organization",
        ], pa.string()),
        "source_system": pa.array([
            "bioguide", "fec_candidate", "sec_person", "bioguide",
            "sam", "sam", "sam", "sam",
            "house_committee", "fec_committee", "sec", "sec",
            "sam", "sam", "sam", "sam",
        ], pa.string()),
        "source_identifier": pa.array([
            "A000001", "H0AL01055", "0001000001", "Z000001",
            "SAMCHILD0001", "SAMPRNT00002", "SAMREDIR0008", "SAMEXPRD0009",
            "hsbu00", "C00697789", "0000000005", "0000000006",
            "SAMINTRN0007", "SAMMIXED0010", "SAMMIXED0010", "SAMHELDID011",
        ], pa.string()),
        "person_id": pa.array([
            "person:1111111111111111", "person:1111111111111111",
            "person:2222222222222222", "person:3333333333333333",
            None, None, None, None, None, None, None, None, None, None, None, None,
        ], pa.string()),
        "org_id": pa.array([
            None, None, None, None,
            "org:1111111111111111", "org:2222222222222222", "org:8888888888888888", "org:1111111111111111",
            "org:3333333333333333", "org:4444444444444444", "org:5555555555555555", "org:6666666666666666",
            "org:7777777777777777", "org:1111111111111111", "org:7777777777777777", "org:1111111111111111",
        ], pa.string()),
        "valid_from": pa.array([None] * 16, pa.date32()),
        "valid_through": pa.array([
            None, None, None, None,
            None, None, None, date(2020, 12, 31),
            None, None, None, None,
            None, None, None, None,
        ], pa.date32()),
        "audience": pa.array([
            "publishable", "publishable", "internal_evidence_only", "internal_evidence_only",
            "publishable", "publishable", "publishable", "publishable",
            "publishable", "publishable", "publishable", "publishable",
            "internal_evidence_only", "publishable", "internal_evidence_only", "internal_evidence_only",
        ], pa.string()),
    })
    m_committee = "house-committee-code:" + sha256(b"hsbu00").hexdigest()[:16]
    m_public_org = "fec-connected-org:" + sha256(b"public parent").hexdigest()[:16]
    m_self_pac = "fec-connected-org:" + sha256(b"self pac").hexdigest()[:16]
    m_internal_org = "fec-connected-org:" + sha256(b"internal org").hexdigest()[:16]
    m_retracted = "fec-connected-org:" + sha256(b"retracted org").hexdigest()[:16]
    m_negative = "fec-connected-org:" + sha256(b"negative org").hexdigest()[:16]
    judgements = pa.table({
        "entity_kind": pa.array(["organization"] * 6, pa.string()),
        "left_source_system": pa.array([
            "house_committee", "sam", "fec_committee", "sam", "sam", "sam",
        ], pa.string()),
        "left_source_identifier": pa.array([
            "hsbu00", "SAMPRNT00002", "C00697789", "SAMINTRN0007", "SAMPRNT00002", "SAMPRNT00002",
        ], pa.string()),
        "right_source_system": pa.array(["org_mention"] * 6, pa.string()),
        "right_source_identifier": pa.array([
            m_committee, m_public_org, m_self_pac, m_internal_org, m_retracted, m_negative,
        ], pa.string()),
        "judgement": pa.array([
            "positive", "positive", "positive", "positive", "positive", "negative",
        ], pa.string()),
        "retracted_at": pa.array([
            None, None, None, None, datetime(2026, 11, 1, tzinfo=UTC), None,
        ], pa.timestamp("us", tz="UTC")),
    })
    redirects = pa.table({
        "superseded_id": pa.array(["org:8888888888888888"], pa.string()),
        "current_id": pa.array(["org:2222222222222222"], pa.string()),
    })
    return {
        "people": people,
        "organizations": organizations,
        "identifiers": identifiers,
        "judgements": judgements,
        "redirects": redirects,
        "mentions": {
            "committee": m_committee,
            "public_org": m_public_org,
            "self_pac": m_self_pac,
            "internal_org": m_internal_org,
            "retracted": m_retracted,
            "negative": m_negative,
            "unresolved": "fec-connected-org:" + sha256(b"no judgement").hexdigest()[:16],
        },
    }


def test_audience_policy_constants_and_discovery_classification() -> None:
    from spicyentities import ddk_sidecar, publish_public

    assert PUBLIC_FEDERAL_RECORDS in AUDIENCE_RULINGS
    assert PUBLIC_FEDERAL_CANDIDATES in AUDIENCE_RULINGS
    assert SEC_SECTION16_OFFICERS_DIRECTORS in AUDIENCE_RULINGS
    assert WITNESS_PUBLICATION_V3 in AUDIENCE_RULINGS
    assert {"witness_public_mint_admissions", "witness-public-mint-admissions"} <= publish_public.FORBIDDEN_INTERNAL_TABLES
    assert {"witness_public_mint_admissions", "witness-public-mint-admissions"} <= ddk_sidecar.FORBIDDEN_SIDECAR_NAMES
    assert ANCHORED["sam"] == ("sam_registrant", "publishable")
    assert ANCHORED["fec_committee"] == ("political_committee", "publishable")
    internal_only_types = {
        "insider_other_role_of",
        "former_insider_role_of",
    }
    expected_types = {
        "committee_member",
        "judge_of",
        "appointed_by",
        "principal_campaign_committee",
        "authorized_committee",
        "joint_fundraising_participant",
        "leadership_pac_sponsor",
        "linked_candidate_committee",
        "connected_organization",
        "lobbies_for",
        "lobbyist_at",
        "lobbied_for",
        "affiliated_organization",
        "foreign_entity_interest",
        "ultimate_parent",
        "director_of",
        "officer_of",
        "ten_percent_owner_of",
        "appointed_to",
        "former_official_of",
        "testified_representing",
        # Wave 2B
        "nonprofit_officer_or_director_of",
        "political_org_director_of",
        # Wave 2C
        "fara_represents_principal",
        "fara_agent_at",
        "ofac_related_to",
        "excluded_by_agency",
        "oira_meeting_with",
        "affiliated_committee",
        "leases_facility_from",
        "ror_parent_of",
        "ror_successor_of",
        # Wave 2D
        "listed_affiliation_at_hearing",
        "employed_by",
        "fiduciary_of",
        "affiliated_exempt_org",
        "controlled_by_exempt_org",
        "related_taxable_org",
        # Wave 3A
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "cms_managing_control_of",
        "cms_chow_successor_of",
        "cms_ma_parent_of",
        # Wave 3B
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "gleif_fund_managed_by",
        "gleif_subfund_of",
        "pudl_ex21_subsidiary_of",
        # Wave 3C
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
        "sec_13f_manager_of",
        "sec_ncen_adviser_of",
        "fiscally_sponsored_by",
        # Wave 3D
        "state_legislator_in",
        "state_chamber_of",
        "epa_tri_parent_of",
        # Wave 4A
        "state_corporate_manager_of",
        "state_charter_merged_into",
        # Wave C Dark-R2 institutional predicates
        "granted_to",
        "lobbied_agency",
        "lobbyist_conviction_recorded",
        "commented_on_agency",
        "represented_commenter",
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
        "supports_candidate",
        "opposes_candidate",
        "electioneering_about_candidate",
        "fec_enforcement_respondent",
        "lobbyist_connected_pac",
        "paid_vendor",
        "educated_at",
        "panel_colleague_of",
        "litigated_in_court",
        "law_firm_appeared_in_court",
        "filed_at_fcc",
        "represented_before_fcc",
        "protested_procurement_at",
        "election_vendor_paid_by",
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_lobbied_bill",
        "lobbied_bill_sponsored_by",
        "state_official_dual_employment",
        "sponsored_official_travel",
        "canada_lobbies_for",
        "canada_lobbyist_at",
        "canada_lobbied_institution",
        # Wave v73 predicates (102/102 parity with schema_contract.v1.json)
        "audited_by",
        "bank_holding_subsidiary_of",
        "broadcast_licensee_of",
        "enforcement_action_against",
        "faca_committee_member_of",
        "fed_reserve_director_of",
        "nuclear_licensee_of",
        "plan_service_provider_for",
        "telecom_holding_subsidiary_of",
        "union_persuader_for",
        "university_president_of",
        "utility_interlock_director_of",
    }
    assert set(RELATIONSHIP_AUDIENCE_RULES) == expected_types
    assert set(RELATIONSHIP_AUDIENCE_RULES) <= set(RELATIONSHIP_TYPES)
    assert set(RELATIONSHIP_TYPES) - set(RELATIONSHIP_AUDIENCE_RULES) == internal_only_types
    assert "insider_other_role_of" not in RELATIONSHIP_AUDIENCE_RULES
    assert "former_insider_role_of" not in RELATIONSHIP_AUDIENCE_RULES
    assert all(ruling == PUBLIC_FEDERAL_RECORDS for ruling in RELATIONSHIP_AUDIENCE_RULES.values())
    assert {"linked/entity-relationships", "answers/projected-relationships"} <= discovery._MIXED_AUDIENCE_DATASETS
    assert {
        "source/identity-review-events",
        "source/ct-witness-appearances",
        "source/witness-public-mint-admissions",
        "linked/review-queue",
    } <= discovery._INTERNAL_ONLY_DATASETS


@pytest.mark.parametrize("uei", ["F3JKMDGK3M67", "QUWHSAZBGA39", "NNTCLJCLSFA9"])
def test_disputed_hearing_registration_preserves_other_links(uei: str) -> None:
    graph = _synthetic_graph()
    ids = graph["identifiers"].to_pylist()
    for row in ids:
        if row["source_identifier"] == "SAMPRNT00002":
            row["source_identifier"] = uei
        if row["source_identifier"] == "A000001":
            row["source_system"] = "ct_witness_appearance"
    graph["identifiers"] = pa.Table.from_pylist(ids, schema=graph["identifiers"].schema)
    edges = _edges_arrow([
        _edge_row("testified_representing", "person", "ct_witness_appearance", "A000001",
                  "organization", "sam", target, asserted_by="congressional-tech:witness-appearances")
        for target in (uei, "SAMCHILD0001")
    ] + [_edge_row("ultimate_parent", "organization", "sam", "SAMCHILD0001", "organization", "sam", uei)])
    graph.pop("mentions")
    result = apply_relationship_audience_policy(edges, **graph)
    assert result["audience"].to_pylist() == ["internal_evidence_only", "publishable", "publishable"]
    assert result.drop(["audience"]).equals(edges.drop(["audience"]))


def test_apply_relationship_audience_policy_promotes_only_eligible_public_edges() -> None:
    graph = _synthetic_graph()
    m = graph["mentions"]
    rows = [
        # --- Eligible public institutional edges (MUST become publishable) ---
        _edge_row("ultimate_parent", "organization", "sam", "SAMCHILD0001", "organization", "sam", "SAMPRNT00002"),
        _edge_row("principal_campaign_committee", "person", "fec_candidate", "H0AL01055",
                  "organization", "fec_committee", "C00697789", asserted_by="fec:candidate-master"),
        _edge_row("committee_member", "person", "bioguide", "A000001",
                  "organization", "org_mention", m["committee"], asserted_by="congress:committee-assignments"),
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["public_org"], asserted_by="fec:committee-master"),
        _edge_row("ultimate_parent", "organization", "sam", "SAMCHILD0001", "organization", "sam", "SAMREDIR0008"),
        _edge_row("director_of", "organization", "sec", "0000000006", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("officer_of", "organization", "sec", "0000000006", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("ten_percent_owner_of", "organization", "sec", "0000000006", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        # --- Must stay internal_evidence_only ---
        # Private SEC reporting-owner individuals
        _edge_row("director_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("officer_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("ten_percent_owner_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        # Internal person / provisional org / mixed-audience identifier / constructed fixture
        _edge_row("committee_member", "person", "bioguide", "Z000001",
                  "organization", "org_mention", m["committee"], asserted_by="congress:committee-assignments"),
        _edge_row("ultimate_parent", "organization", "sam", "SAMINTRN0007", "organization", "sam", "SAMPRNT00002"),
        _edge_row("ultimate_parent", "organization", "sam", "SAMMIXED0010", "organization", "sam", "SAMPRNT00002"),
        _edge_row("ultimate_parent", "organization", "sam", "SAMCHILD0001", "organization", "sam", "SAMPRNT00002",
                  asserted_by="seed:constructed"),
        # End-dated identifier past as_of, unresolved mention, internal mention, retracted or negative mention
        _edge_row("ultimate_parent", "organization", "sam", "SAMEXPRD0009", "organization", "sam", "SAMPRNT00002"),
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["unresolved"], asserted_by="fec:committee-master"),
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["internal_org"], asserted_by="fec:committee-master"),
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["retracted"], asserted_by="fec:committee-master"),
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["negative"], asserted_by="fec:committee-master"),
        # Connected-organization self-reference (E3 s2 rule B)
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["self_pac"], asserted_by="fec:committee-master"),
        # Predicates outside RELATIONSHIP_AUDIENCE_RULES even between two publishable SEC orgs
        _edge_row("insider_other_role_of", "organization", "sec", "0000000006", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("former_insider_role_of", "organization", "sec", "0000000006", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
    ]
    edges = _edges_arrow(rows)
    out = apply_relationship_audience_policy(
        edges,
        people=graph["people"],
        organizations=graph["organizations"],
        identifiers=graph["identifiers"],
        judgements=graph["judgements"],
        redirects=graph["redirects"],
    )
    assert out.schema == edges.schema
    assert out.column_names == edges.column_names
    assert out.num_rows == edges.num_rows
    assert out["relationship_id"].to_pylist() == edges["relationship_id"].to_pylist()

    expected = ["publishable"] * 8 + ["internal_evidence_only"] * (len(rows) - 8)
    assert out["audience"].to_pylist() == expected

    # Empty rules force every row back to internal_evidence_only.
    none_public = apply_relationship_audience_policy(
        out,
        people=graph["people"],
        organizations=graph["organizations"],
        identifiers=graph["identifiers"],
        judgements=graph["judgements"],
        redirects=graph["redirects"],
        audience_rules={},
    )
    assert set(none_public["audience"].to_pylist()) == {"internal_evidence_only"}


def test_apply_relationship_audience_policy_keeps_publishable_sec_person_10pct_owner_internal() -> None:
    """P1-3 regression: even when a sec_person is publishable (officer/director under
    SEC_SECTION16_OFFICERS_DIRECTORS), natural-person sec_person ten_percent_owner_of edges MUST
    remain internal_evidence_only while institutional sec -> sec ten_percent_owner_of stays publishable.
    """
    graph = _synthetic_graph()
    # Promote person:2222222222222222 (sec_person:0001000001) to publishable (as an officer/director).
    people_rows = [
        {**r, "audience": "publishable"} if r["person_id"] == "person:2222222222222222" else r
        for r in graph["people"].to_pylist()
    ]
    id_rows = [
        {**r, "audience": "publishable"}
        if r["source_system"] == "sec_person" and r["source_identifier"] == "0001000001"
        else r
        for r in graph["identifiers"].to_pylist()
    ]
    edges = _edges_arrow([
        _edge_row("director_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("officer_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("ten_percent_owner_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
        _edge_row("ten_percent_owner_of", "organization", "sec", "0000000006", "organization", "sec", "0000000005",
                  asserted_by="sec:forms345"),
    ])
    out = apply_relationship_audience_policy(
        edges,
        people=pa.Table.from_pylist(people_rows, schema=graph["people"].schema),
        organizations=graph["organizations"],
        identifiers=pa.Table.from_pylist(id_rows, schema=graph["identifiers"].schema),
        judgements=graph["judgements"],
        redirects=graph["redirects"],
    )
    assert out["audience"].to_pylist() == [
        "publishable",
        "publishable",
        "internal_evidence_only",
        "publishable",
    ]


def test_relationship_audience_and_statutory_guards_in_duckdb() -> None:
    graph = _synthetic_graph()
    m = graph["mentions"]
    con = duckdb.connect()
    con.register("people", graph["people"])
    con.register("organizations", graph["organizations"])
    con.register("entity_identifiers", graph["identifiers"])
    con.register("entity_judgements", graph["judgements"])
    con.register("entity_redirects", graph["redirects"])

    def eval_guard(name: str, edge_rows: list[dict[str, object]], proj_rows: list[dict[str, object]] | None = None) -> int:
        con.register("entity_relationships", _edges_arrow(edge_rows))
        proj_schema = pa.schema([
            ("relationship_key", pa.string()),
            ("as_of", pa.date32()),
            ("relationship_type", pa.string()),
            ("subject_entity_id", pa.string()),
            ("object_entity_id", pa.string()),
            ("audience", pa.string()),
        ])
        con.register("projected_relationships", pa.Table.from_pylist(proj_rows or [], schema=proj_schema))
        return con.execute(_guard_sql(name)).fetchone()[0]

    # Valid publishable direct, mention-resolved, and redirected edges pass both audience guards.
    valid_edges = [
        _edge_row("ultimate_parent", "organization", "sam", "SAMCHILD0001", "organization", "sam", "SAMPRNT00002",
                  audience="publishable"),
        _edge_row("committee_member", "person", "bioguide", "A000001", "organization", "org_mention", m["committee"],
                  asserted_by="congress:committee-assignments", audience="publishable"),
        _edge_row("ultimate_parent", "organization", "sam", "SAMCHILD0001", "organization", "sam", "SAMREDIR0008",
                  audience="publishable"),
    ]
    valid_proj = [
        {"relationship_key": valid_edges[0]["relationship_key"], "as_of": date(2026, 11, 22),
         "relationship_type": "ultimate_parent", "subject_entity_id": "org:1111111111111111",
         "object_entity_id": "org:2222222222222222", "audience": "publishable"},
        {"relationship_key": valid_edges[1]["relationship_key"], "as_of": date(2026, 11, 22),
         "relationship_type": "committee_member", "subject_entity_id": "person:1111111111111111",
         "object_entity_id": "org:3333333333333333", "audience": "publishable"},
    ]
    assert eval_guard("guard:relationship-audience", valid_edges, valid_proj) == 0
    assert eval_guard("guard:relationship-audience-rule", valid_edges, valid_proj) == 0

    # Publishing an edge touching a private SEC reporting owner refuses.
    private_insider = [_edge_row(
        "director_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
        asserted_by="sec:forms345", audience="publishable",
    )]
    assert eval_guard("guard:relationship-audience", private_insider) == 1

    # Publishing an edge whose mention resolves to an internal org, is retracted, uses a mixed identifier,
    # or is keyed on an internal_evidence_only identifier (even on a publishable entity) refuses.
    for bad_edge in (
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["internal_org"], audience="publishable"),
        _edge_row("connected_organization", "organization", "fec_committee", "C00697789",
                  "organization", "org_mention", m["retracted"], audience="publishable"),
        _edge_row("ultimate_parent", "organization", "sam", "SAMMIXED0010",
                  "organization", "sam", "SAMPRNT00002", audience="publishable"),
        _edge_row("ultimate_parent", "organization", "sam", "SAMHELDID011",
                  "organization", "sam", "SAMPRNT00002", audience="publishable"),
    ):
        assert eval_guard("guard:relationship-audience", [bad_edge]) == 1

    # Publishing a predicate outside RELATIONSHIP_AUDIENCE_RULES between two publishable SEC orgs refuses.
    unlisted = [_edge_row(
        "insider_other_role_of", "organization", "sec", "0000000006", "organization", "sec", "0000000005",
        asserted_by="sec:forms345", audience="publishable",
    )]
    assert eval_guard("guard:relationship-audience", unlisted) == 0
    assert eval_guard("guard:relationship-audience-rule", unlisted) == 1

    # Statutory walls remain sealed: 52 U.S.C. 30111(a)(4) contributions and 5 U.S.C. 13107 disclosures.
    with pytest.raises(ValueError, match="Statutory wall"):
        require_allowed("fec_receipts")
    with pytest.raises(ValueError, match="Statutory wall"):
        require_allowed("house_disclosure")
    contrib_edge = [_edge_row(
        "principal_campaign_committee", "person", "fec_candidate", "H0AL01055",
        "organization", "fec_committee", "C00697789",
        asserted_by="fec:candidate-master",
        locator=f"spicy-regs:fec_receipts@sha256:{'b' * 64}#1",
    )]
    disclosure_edge = [_edge_row(
        "director_of", "person", "sec_person", "0001000001", "organization", "sec", "0000000005",
        asserted_by="sec:forms345",
        locator=f"spicy-regs:house_disclosure@sha256:{'c' * 64}#1",
    )]
    assert eval_guard("guard:no-contributor-edges", contrib_edge) == 1
    assert eval_guard("guard:no-financial-disclosure-edges", disclosure_edge) == 1


@pytest.mark.parametrize(
    ("judgement", "audience", "retracted", "expected_violations"),
    [
        ("positive", "publishable", False, 0),
        ("negative", "internal_evidence_only", False, 0),
        ("unsure", "internal_evidence_only", False, 0),
        ("negative", "publishable", True, 0),
        ("negative", "publishable", False, 1),
        ("unsure", "publishable", False, 1),
    ],
)
def test_judgement_audience_guard_refuses_non_positive_publishable_judgements(
    judgement: str,
    audience: str,
    retracted: bool,
    expected_violations: int,
) -> None:
    """W2: guard:judgement-audience-within-participants refuses non-positive current publishable judgements
    even when both named organizations are publishable."""
    rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:judgement-audience-within-participants")
    con = duckdb.connect()
    con.register(
        "people",
        pa.table({
            "person_id": pa.array([], pa.string()),
            "status": pa.array([], pa.string()),
            "canonical_name": pa.array([], pa.string()),
            "audience": pa.array([], pa.string()),
        }),
    )
    con.register(
        "organizations",
        pa.table({
            "org_id": pa.array(["org:1111111111111111", "org:2222222222222222"], pa.string()),
            "status": pa.array(["active", "active"], pa.string()),
            "canonical_name": pa.array(["Alpha Corp", "Beta Corp"], pa.string()),
            "audience": pa.array(["publishable", "publishable"], pa.string()),
        }),
    )
    con.register(
        "entity_identifiers",
        pa.table({
            "entity_kind": pa.array(["organization", "organization"], pa.string()),
            "source_system": pa.array(["sam", "sam"], pa.string()),
            "source_identifier": pa.array(["SAMCHILD0001", "SAMPRNT00002"], pa.string()),
            "person_id": pa.array([None, None], pa.string()),
            "org_id": pa.array(["org:1111111111111111", "org:2222222222222222"], pa.string()),
        }),
    )
    con.register(
        "entity_judgements",
        pa.table({
            "judgement_id": pa.array(["jdg-0000000000000001"], pa.string()),
            "entity_kind": pa.array(["organization"], pa.string()),
            "left_source_system": pa.array(["sam"], pa.string()),
            "left_source_identifier": pa.array(["SAMCHILD0001"], pa.string()),
            "right_source_system": pa.array(["sam"], pa.string()),
            "right_source_identifier": pa.array(["SAMPRNT00002"], pa.string()),
            "judgement": pa.array([judgement], pa.string()),
            "retracted_at": pa.array(
                [datetime(2026, 12, 6, 0, 0, tzinfo=UTC) if retracted else None],
                pa.timestamp("us", tz="UTC"),
            ),
            "audience": pa.array([audience], pa.string()),
        }),
    )
    assert int(con.execute(rule["query"]).fetchone()[0]) == expected_violations


@pytest.fixture(scope="module")
def assembled_release() -> dict[str, object]:
    require_phase2_bundles()
    require_ledger_shards()
    agencies = seed_agencies(load_agency_view())
    sha_by_system = {
        system: "0" * 64
        for system in ("federal_agencies", "sam", "irs_eo", "bioguide", "fec_candidate", "fjc", "nppes", "sec",
                       "fec_committee", "lda_registrant", "lda_client")
    }
    sam_row = {
        "uei": "YLQMY5SGNE55",
        "legal_business_name": "3M COMPANY",
        "cage_code": "76381",
        "ein": None,
        "registration_status": "active",
        "source_sha256": sha_by_system["sam"],
    }
    return _seed_rows_by_dataset(sha_by_system, agencies, sam_row, load_ledger(), load_pins())


def test_assembled_organizations_publish_public_federal_registries_and_hold_provisional_and_fixtures(
    assembled_release: dict[str, object],
) -> None:
    orgs = assembled_release["linked/organizations"]
    counts: Counter[tuple[str, str]] = Counter()
    for row in orgs:
        counts[(row["org_kind"], row["audience"])] += 1
    for kind, aud in zip(orgs.bulk["org_kind"].to_pylist(), orgs.bulk["audience"].to_pylist(), strict=True):
        counts[(kind, aud)] += 1

    public_org_kinds = {
        "irs_exempt_organization",
        "sec_registrant",
        "political_committee",
        "fec_noncommittee_filer",
        "fdic_insured_institution",
        "federal_agency",
        "congressional_committee",
        "court",
        "postsecondary_institution",
        "postsecondary_system",
        "education_organization",
        "healthcare_organization",
    }
    for kind in public_org_kinds:
        assert counts[(kind, "publishable")] > 0, f"expected publishable {kind} rows"
        assert counts[(kind, "internal_evidence_only")] == 0, f"unexpected internal_evidence_only {kind} rows"

    # The Tulsa registration uses the whole US Department of Energy as a DBA.
    # Keep precisely this reviewed record private. No pre-existing SAM record changes audience.
    held = [row for row in assembled_release["linked/entity-identifiers"]
            if row["source_system"] == "sam" and row["source_identifier"] == "NNJWQMDG1BE5"]
    assert len(held) == 1 and held[0]["is_primary"]
    assert counts[("sam_registrant", "internal_evidence_only")] == 1
    assert [row["org_id"] for row in orgs
            if row["org_kind"] == "sam_registrant" and row["audience"] == "internal_evidence_only"] == [held[0]["org_id"]]
    assert not any(row["entity_id"] == held[0]["org_id"] and row["label_kind"] == "dba"
                   for row in assembled_release["linked/entity-labels"])

    # Spot-check scale of the promoted public registries.
    assert counts[("sam_registrant", "publishable")] >= 790_000
    assert counts[("sec_registrant", "publishable")] >= 11_000
    assert sum(counts[(kind, "publishable")] for kind in ("political_committee", "fec_noncommittee_filer")) >= 90_000
    assert counts[("fdic_insured_institution", "publishable")] >= 3_000

    # Provisional school sub-units and constructed fixture orgs must remain internal_evidence_only.
    for internal_kind in ("school_unit_provisional", "nonprofit", "pac", "public_company"):
        assert counts[(internal_kind, "publishable")] == 0, f"{internal_kind} must stay internal_evidence_only"
        assert counts[(internal_kind, "internal_evidence_only")] > 0


def test_assembled_people_and_judgements_preserve_private_individual_boundaries(
    assembled_release: dict[str, object],
) -> None:
    people = assembled_release["linked/people"]
    by_role_aud = Counter((p["primary_role"], p["audience"]) for p in people)
    if getattr(people, "bulk", None) is not None and people.bulk.num_rows > 0:
        for role, aud in zip(
            people.bulk["primary_role"].to_pylist(),
            people.bulk["audience"].to_pylist(),
            strict=True,
        ):
            by_role_aud[(role, aud)] += 1
    # All SEC Form 3/4/5 reporting-owner individuals (including 7 /ST/ slash-persons) stay strictly internal_evidence_only.
    assert by_role_aud[("sec_insider", "publishable")] == 0
    assert by_role_aud[("sec_insider", "internal_evidence_only")] == 58_496
    # Private clinicians and constructed duplicate candidates stay strictly internal_evidence_only.
    assert by_role_aud[("clinician", "publishable")] == 0
    assert by_role_aud[("candidate", "publishable")] == 0
    # Wave 3B merged 23 witness-lobbyist entities into surviving bioguide/lda_lobbyist anchors (1,434 publishable),
    # Wave 2B minted 24,721 corroborated public-official & repeat/bio hearing witnesses, Wave 3 (seed-v36)
    # WITNESS-BIO-EXPANSION minted 509 additional corroborated hearing witnesses (18 bio HMAC repeat clusters +
    # 491 verified 3B-A disclosure witnesses), Wave 4 (seed-v37) WITNESS-ALL-PUBLIC-MINT minted 45,937
    # remaining clean human witnesses (565 Louvain/Leiden dedupe clusters + 45,372 single-hearing witnesses),
    # and Wave 5 (seed-v38) WITNESS-CLEANUP-RECOVERY consolidated 53 verified duplicate public-figure profiles
    # (49 hearing_witness + 4 lobbyist -> internal_evidence_only merged redirects) and recovered 847 additional
    # clean human witnesses (71 deduped clusters + 776 single-hearing), and Wave 6 (seed-v39)
    # WITNESS-FULL-CONSOLIDATION consolidated 8,379 verified duplicate active hearing_witness profiles across
    # 5,856 clusters into canonical legislator/official/witness profiles via strictly 1-hop entity-redirects and
    # recovered 112 additional clean human witnesses -> 65,132 publishable / 8,458 internal hearing_witness
    # (6 active held-touched + 1 Armitage + 23 3B + 49 Wave 5 + 8,379 Wave 6 merged redirects), and
    # 76,958 publishable / 4 internal lobbyist (4 Wave 5 merged redirects into executive_official anchors).
    # seed-v42 (PR #1, bundles/witness-review/witness.json) consolidated 4 reviewed duplicate witness records
    # (Douglas Holtz-Eakin x3 + Robert Klopp x1) into merged redirects: 64,492 publishable / 9,098 internal
    # (exact total 73,590 preserved).
    # Wave 2A (ss-3ejb): WITNESS_REVISION_HOLDS demotes 44 held-primary hearing_witness people pre-DocSpec
    # without deleting rows: 64,448 publishable / 9,142 internal (total 73,590 unchanged).
    assert by_role_aud[("hearing_witness", "publishable")] == 64_448
    assert by_role_aud[("hearing_witness", "internal_evidence_only")] == 9_142
    # Public officials (legislators, Article III judges, non-Article-III federal judges, Senate-nominated
    # executive officials) and registered Senate LDA lobbyists are publishable; constructed fixtures stay internal.
    assert by_role_aud[("legislator", "publishable")] == 13_063
    assert by_role_aud[("legislator", "internal_evidence_only")] == 2
    assert by_role_aud[("judge", "publishable")] == 3_772
    assert by_role_aud[("judge", "internal_evidence_only")] == 2
    assert by_role_aud[("non_article_iii_judge", "publishable")] == 1_555
    assert by_role_aud[("non_article_iii_judge", "internal_evidence_only")] == 0
    assert by_role_aud[("executive_official", "publishable")] == 6_196
    assert by_role_aud[("executive_official", "internal_evidence_only")] == 0
    assert by_role_aud[("lobbyist", "publishable")] == 76_958
    assert by_role_aud[("lobbyist", "internal_evidence_only")] == 4
    assert by_role_aud[("federal_candidate", "publishable")] == 49_078
    assert by_role_aud[("federal_candidate", "internal_evidence_only")] == 0

    # Every negative judgement stays internal_evidence_only.
    neg_audiences = {j["audience"] for j in assembled_release["linked/entity-judgements"] if j["judgement"] == "negative"}
    assert neg_audiences == {"internal_evidence_only"}


def test_assembled_relationships_publish_public_institutional_edges_and_pass_guards(
    assembled_release: dict[str, object],
) -> None:
    rels = assembled_release["linked/entity-relationships"]
    # Constructed fixture edges stay strictly internal_evidence_only.
    assert {row["audience"] for row in rels} == {"internal_evidence_only"}

    con = duckdb.connect()
    con.register("entity_relationships", rels.bulk)
    by_type = dict(con.execute("""
        SELECT relationship_type, COUNT(*)
        FROM entity_relationships
        WHERE audience = 'publishable'
        GROUP BY 1
    """).fetchall())

    # Public institutional relationships between two publishable entities are published.
    for expected_pub in (
        "committee_member",
        "principal_campaign_committee",
        "authorized_committee",
        "joint_fundraising_participant",
        "leadership_pac_sponsor",
        "linked_candidate_committee",
        "connected_organization",
        "ultimate_parent",
        "director_of",
        "ten_percent_owner_of",
        "appointed_to",
        "former_official_of",
        "testified_representing",
    ):
        assert by_type.get(expected_pub, 0) > 0, f"expected publishable {expected_pub} edges"
    assert sum(by_type.values()) > 65_000

    # Strict exclusions: zero private SEC individuals, zero unlisted types, zero constructed edges.
    assert con.execute("""
        SELECT COUNT(*) FROM entity_relationships
        WHERE audience = 'publishable'
          AND (subject_system = 'sec_person' OR object_system = 'sec_person')
    """).fetchone()[0] == 0
    assert con.execute("""
        SELECT COUNT(*) FROM entity_relationships
        WHERE audience = 'publishable'
          AND relationship_type IN ('insider_other_role_of', 'former_insider_role_of')
    """).fetchone()[0] == 0
    assert set(by_type) <= set(RELATIONSHIP_AUDIENCE_RULES)

    # Execute the actual ODCS SQL guards against the full assembled dataset in DuckDB.
    people_bulk = assembled_release["linked/people"]
    people_tbl = pa.table({
        "person_id": pa.array([p["person_id"] for p in people_bulk], pa.string()),
        "audience": pa.array([p["audience"] for p in people_bulk], pa.string()),
    })
    if getattr(people_bulk, "bulk", None) is not None and people_bulk.bulk.num_rows > 0:
        people_tbl = pa.concat_tables([
            people_tbl,
            people_bulk.bulk.select(["person_id", "audience"]).cast(people_tbl.schema),
        ])
    orgs_bulk = assembled_release["linked/organizations"]
    orgs_tbl = pa.concat_tables([
        pa.table({
            "org_id": pa.array([o["org_id"] for o in orgs_bulk], pa.string()),
            "audience": pa.array([o["audience"] for o in orgs_bulk], pa.string()),
        }),
        orgs_bulk.bulk.select(["org_id", "audience"]),
    ])
    ids_bulk = assembled_release["linked/entity-identifiers"]
    ids_tbl = pa.concat_tables([
        pa.table({
            "entity_kind": pa.array([i["entity_kind"] for i in ids_bulk], pa.string()),
            "source_system": pa.array([i["source_system"] for i in ids_bulk], pa.string()),
            "source_identifier": pa.array([i["source_identifier"] for i in ids_bulk], pa.string()),
            "person_id": pa.array([i["person_id"] for i in ids_bulk], pa.string()),
            "org_id": pa.array([i["org_id"] for i in ids_bulk], pa.string()),
            "valid_from": pa.array([i["valid_from"] for i in ids_bulk], pa.date32()),
            "valid_through": pa.array([i["valid_through"] for i in ids_bulk], pa.date32()),
            "audience": pa.array([i["audience"] for i in ids_bulk], pa.string()),
        }),
        ids_bulk.bulk.select(["entity_kind", "source_system", "source_identifier", "person_id", "org_id",
                              "valid_from", "valid_through", "audience"]),
    ])
    judgements_tbl = pa.table({
        "entity_kind": pa.array([j["entity_kind"] for j in assembled_release["linked/entity-judgements"]], pa.string()),
        "left_source_system": pa.array([j["left_source_system"] for j in assembled_release["linked/entity-judgements"]], pa.string()),
        "left_source_identifier": pa.array([j["left_source_identifier"] for j in assembled_release["linked/entity-judgements"]], pa.string()),
        "right_source_system": pa.array([j["right_source_system"] for j in assembled_release["linked/entity-judgements"]], pa.string()),
        "right_source_identifier": pa.array([j["right_source_identifier"] for j in assembled_release["linked/entity-judgements"]], pa.string()),
        "judgement": pa.array([j["judgement"] for j in assembled_release["linked/entity-judgements"]], pa.string()),
        "retracted_at": pa.array([j["retracted_at"] for j in assembled_release["linked/entity-judgements"]], pa.timestamp("us", tz="UTC")),
    })
    redirects_tbl = pa.table({
        "superseded_id": pa.array([r["superseded_id"] for r in assembled_release["linked/entity-redirects"]], pa.string()),
        "current_id": pa.array([r["current_id"] for r in assembled_release["linked/entity-redirects"]], pa.string()),
    })
    empty_proj = pa.table({
        "relationship_key": pa.array([], pa.string()),
        "as_of": pa.array([], pa.date32()),
        "relationship_type": pa.array([], pa.string()),
        "subject_entity_id": pa.array([], pa.string()),
        "object_entity_id": pa.array([], pa.string()),
        "audience": pa.array([], pa.string()),
    })
    con.register("people", people_tbl)
    con.register("organizations", orgs_tbl)
    con.register("entity_identifiers", ids_tbl)
    con.register("entity_judgements", judgements_tbl)
    con.register("entity_redirects", redirects_tbl)
    con.register("projected_relationships", empty_proj)

    as_of = SEED_OBSERVED_AT[:10]
    assert con.execute(_guard_sql("guard:relationship-audience", as_of=as_of)).fetchone()[0] == 0
    assert con.execute(_guard_sql("guard:relationship-audience-rule", as_of=as_of)).fetchone()[0] == 0
    assert con.execute(_guard_sql("guard:no-contributor-edges", as_of=as_of)).fetchone()[0] == 0
    assert con.execute(_guard_sql("guard:no-financial-disclosure-edges", as_of=as_of)).fetchone()[0] == 0


def test_changed_appearance_holds_the_link_regardless_of_employer_namespace() -> None:
    graph = _synthetic_graph()
    # Two source revisions, a nominee, reported no, an unheld meeting, two replayed negatives and a valid listing.
    keys = ["1ed341f9e80cea34", "cc08aa87d41f5530", "cef3918cca63ef34",
            "7c1b5a964483b3f0", "450aacf954c55c85", "0b2f7030a643fa32", "0ebf9279333a24d5", "c513fba146707cb3"]
    ids = graph["identifiers"].to_pylist()
    person = next(row for row in ids if row["source_identifier"] == "A000001")
    ids.extend(dict(person, source_system="ct_witness_appearance", source_identifier=key) for key in keys)
    graph["identifiers"] = pa.Table.from_pylist(ids, schema=graph["identifiers"].schema)
    graph.pop("mentions")
    edges = _edges_arrow([
        _edge_row("testified_representing", "person", "ct_witness_appearance", key,
                  "organization", "sam", "SAMCHILD0001", asserted_by="congressional-tech:witness-appearances")
        for key in keys
    ])
    result = apply_relationship_audience_policy(edges, **graph)
    assert result["audience"].to_pylist() == ["internal_evidence_only"] * (len(keys) - 1) + ["publishable"]
    assert result.drop(["audience"]).equals(edges.drop(["audience"]))
