"""Regression tests for RL4 SEC reporting-owner organization minting (ss-q1o3).

Verifies:
1. Unminted RL4 organization owners with valid 10-digit ``sec`` CIKs and non-blank names mint on
   their ``once_per_entity`` ``sec`` anchor and join cleanly to standing-role edges.
2. Verified institutional corporate filers (funds, LPs, LLCs, corporations, holding companies)
   publish as ``sec_registrant`` under ``rulings.PUBLIC_FEDERAL_RECORDS`` (ss-abet), while
   trust/GRAT reporting owners (``rulings.TRUST_MARKERS``) mint as ``sec_reporting_trust`` with
   ``internal_evidence_only`` audience (fail-closed privacy).
3. Already-landed SEC organizations (GLEIF, RL4 issuers, E3 s8 re-kinded orgs) are reused without
   duplication or re-minting.
4. Private natural-person reporting owners (``sec_person``) are NEVER minted as organizations or
   promoted to ``publishable``.
5. Already-settled E3 s2 ``connected-org-name-match`` targets survive cross-registry name
   collisions (SAM UEI vs SEC CIK) so ``guard:judgement-history-preserved`` and
   ``guard:settled-queue-rows-preserved`` remain intact across releases.
"""

from __future__ import annotations

from collections import Counter
from datetime import date
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

import spicyentities.landing as landing_mod
from spicyentities._seed_data import _seed_rows_by_dataset
from spicyentities.agencies import load_agency_view, seed_agencies
from spicyentities.bundles import BundleFile, Pins, load_pins
from spicyentities.guards import relationship_id, relationship_key
from spicyentities.landing import (
    INTERNAL,
    PUBLIC,
    SEED_FIXTURE_CIKS,
    TRUST_TITLE,
    _Lander,
    landed,
    rl4_org_owner_classification,
)
from spicyentities.ledger import load_ledger
from spicyentities.relationships import (
    RL4_ASSERTER,
    RL4_METHOD,
    SETTLED_MENTION_TARGETS,
    InsiderLanding,
    apply_relationship_audience_policy,
    landed_insiders,
    mention_proposals,
)

from _artifacts import require_ledger_shards, require_phase2_bundles


@pytest.mark.parametrize(
    ("name", "expected_kind", "expected_audience"),
    [
        ("Khosla Ventures VI, L.P.", "sec_registrant", PUBLIC),
        ("STARBOARD VALUE & OPPORTUNITY S LLC", "sec_registrant", PUBLIC),
        ("GMT CAPITAL CORP", "sec_registrant", PUBLIC),
        ("AMERICAN AIRLINES, INC.", "sec_registrant", PUBLIC),
        ("Abu Dhabi Pension Fund", "sec_registrant", PUBLIC),
        ("Grosvenor Capital Management Holdings, LLLP", "sec_registrant", PUBLIC),
        ("Nicholas & Melinda Gerber Living Trust", "sec_reporting_trust", INTERNAL),
        ("CHARLES F. DOLAN 2009 FAMILY TRUST FBO DEBORAH A. DOLAN-SWEENEY", "sec_reporting_trust", INTERNAL),
        ("2024 Grantor Retained Annuity Trust of Agnes C. Kim dtd. 8/5/2024", "sec_reporting_trust", INTERNAL),
        ("Chloe R. Seelbach, Trustee UAD 2/2/05 The Taplin Elizabeth Seelbach Trust", "sec_reporting_trust", INTERNAL),
        ("GRAT Holdings LLC", "sec_reporting_trust", INTERNAL),
        ("James F Heyneman Trust, James Scott & First Interstate Wealth Management Co-Trustees", "sec_reporting_trust", INTERNAL),
    ],
)
def test_rl4_org_owner_classification_separates_institutional_filers_from_trusts(
    name: str,
    expected_kind: str,
    expected_audience: str,
) -> None:
    assert rl4_org_owner_classification(name) == (expected_kind, expected_audience)


def _synthetic_pins(tmp_path: Path) -> Pins:
    dummy = tmp_path / "dummy.parquet"
    dummy.write_bytes(b"synthetic")
    digest = sha256(b"synthetic").hexdigest()
    pin = BundleFile(
        name="rl4-standing-edges",
        bundle="ACQ-RL4",
        path=dummy,
        sha256=digest,
        byte_size=len(b"synthetic"),
        source_url=None,
        fetched_at="2026-12-05T00:00:00Z",
    )
    issuer_pin = BundleFile(
        name="rl4-issuer-ciks",
        bundle="ACQ-RL4",
        path=dummy,
        sha256=digest,
        byte_size=len(b"synthetic"),
        source_url=None,
        fetched_at="2026-12-05T00:00:00Z",
    )
    return Pins({"rl4-standing-edges": pin, "rl4-issuer-ciks": issuer_pin}, ("synthetic", digest))


def _synthetic_edge(
    rtype: str,
    subj_kind: str,
    subj_sys: str,
    subj_id: str,
    obj_id: str,
) -> dict[str, object]:
    key = relationship_key(subj_sys, subj_id, rtype, "sec", obj_id)
    vf = date(2025, 10, 1)
    return {
        "relationship_id": relationship_id(key, RL4_ASSERTER, vf.isoformat()),
        "relationship_key": key,
        "relationship_type": rtype,
        "subject_kind": subj_kind,
        "subject_system": subj_sys,
        "subject_identifier": subj_id,
        "object_kind": "organization",
        "object_system": "sec",
        "object_identifier": obj_id,
        "valid_from": vf,
        "valid_through": date(2026, 9, 30),
        "validity_basis": "observed_span",
        "first_observed_on": vf,
        "last_observed_on": date(2026, 9, 30),
        "observation_count": 2,
        "role_detail": "Executive Chairman" if rtype == "officer_of" else None,
        "asserted_by": RL4_ASSERTER,
        "method_version": RL4_METHOD,
        "evidence_locator": f"sec-dera:insider_transactions_form345@sha256:{'a' * 64}#{subj_id}",
        "assertion_basis": "publisher_stated",
        "audience": INTERNAL,
        "source_sha256": "a" * 64,
    }


def _edges_table(rows: list[dict[str, object]]) -> pa.Table:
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
    return pa.Table.from_pylist(rows, schema=schema)


def test_synthetic_rl4_owner_orgs_mint_join_dedupe_and_keep_persons_and_trusts_internal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Synthetic end-to-end test of sec_insiders() + audience policy + projection (no external bundles)."""
    pins = _synthetic_pins(tmp_path)
    issuer_cik = "0001000001"
    corp_owner_cik = "0002000001"
    trust_owner_cik = "0002000002"
    person_owner_cik = "0003000001"
    bad_cik = "12345"
    blank_name_cik = "0002000003"

    edges = _edges_table([
        _synthetic_edge("ten_percent_owner_of", "organization", "sec", corp_owner_cik, issuer_cik),
        _synthetic_edge("director_of", "organization", "sec", corp_owner_cik, issuer_cik),
        _synthetic_edge("officer_of", "organization", "sec", corp_owner_cik, issuer_cik),
        _synthetic_edge("ten_percent_owner_of", "organization", "sec", trust_owner_cik, issuer_cik),
        _synthetic_edge("director_of", "person", "sec_person", person_owner_cik, issuer_cik),
    ])
    owners = pa.Table.from_pylist([
        {"cik": issuer_cik, "name": "ISSUER DUPLICATE NAME INC.", "kind": "organization", "edges": 1},
        {"cik": corp_owner_cik, "name": "Acme Capital Partners, L.P.", "kind": "organization", "edges": 3},
        {"cik": trust_owner_cik, "name": "Jane Doe 2024 Revocable Living Trust", "kind": "organization", "edges": 1},
        {"cik": person_owner_cik, "name": "John Q. Smith", "kind": "person", "edges": 1},
        {"cik": bad_cik, "name": "Bad Grammar Fund LLC", "kind": "organization", "edges": 1},
        {"cik": blank_name_cik, "name": "   ", "kind": "organization", "edges": 1},
    ])
    issuers = pa.Table.from_pylist([
        {"cik": issuer_cik, "issuer_name": "Existing Public Issuer Corp."},
    ])
    held = pa.Table.from_pylist([], schema=pa.schema([
        ("hold", pa.string()),
        ("subject_identifier", pa.string()),
        ("object_identifier", pa.string()),
        ("relationship_type", pa.string()),
        ("owner_name", pa.string()),
        ("issuer_name", pa.string()),
        ("role_details", pa.list_(pa.string())),
        ("first_seen", pa.date32()),
        ("last_seen", pa.date32()),
        ("other_bucket", pa.string()),
    ]))
    fake_insiders = InsiderLanding(
        edges=edges,
        owners=owners,
        issuers=issuers,
        held=held,
        sources=frozenset(),
        counts={"landed": edges.num_rows},
    )

    monkeypatch.setattr(landing_mod, "landed_insiders", lambda _pins: fake_insiders)
    monkeypatch.setattr(landing_mod, "S8_REKINDED", {})

    lander = _Lander(issued=(), pins=pins)
    lander.sec_insiders()

    # Existing SEC issuer is NOT duplicated or overwritten by the org-owner pass.
    sec_specs = [s for s in lander.landing.specs if s["kind"] == "organization" and s["anchor"][0] == "sec"]
    by_cik = {s["anchor"][1]: s for s in sec_specs}
    assert set(by_cik) == {issuer_cik, corp_owner_cik, trust_owner_cik}
    assert by_cik[issuer_cik]["row"]["canonical_name"] == "Existing Public Issuer Corp."
    assert by_cik[issuer_cik]["row"]["org_kind"] == "sec_registrant"
    assert by_cik[issuer_cik]["row"]["audience"] == PUBLIC

    # Institutional corporate reporting owner mints as publishable sec_registrant.
    assert by_cik[corp_owner_cik]["row"]["canonical_name"] == "Acme Capital Partners, L.P."
    assert by_cik[corp_owner_cik]["row"]["org_kind"] == "sec_registrant"
    assert by_cik[corp_owner_cik]["row"]["audience"] == PUBLIC

    # Trust reporting owner mints as internal_evidence_only sec_reporting_trust.
    assert by_cik[trust_owner_cik]["row"]["canonical_name"] == "Jane Doe 2024 Revocable Living Trust"
    assert by_cik[trust_owner_cik]["row"]["org_kind"] == "sec_reporting_trust"
    assert by_cik[trust_owner_cik]["row"]["audience"] == INTERNAL

    # Private natural person stays an internal sec_person, never minted as an org.
    person_specs = [s for s in lander.landing.specs if s["kind"] == "person"]
    assert len(person_specs) == 1
    assert person_specs[0]["anchor"] == ("sec_person", person_owner_cik)
    assert person_specs[0]["row"]["audience"] == INTERNAL
    assert person_owner_cik not in by_cik

    # Bad grammar and blank name org owners are queued, never minted.
    queue_by_id = {(q["category"], q["left_source_identifier"]): q for q in lander.landing.queue}
    assert ("grammar-misfit", bad_cik) in queue_by_id
    assert ("upstream-hold", blank_name_cik) in queue_by_id

    # L1 claims emitted for both newly minted org owners.
    sec_claims = {(c["source_system"], c["source_identifier"]) for c in lander.landing.claims}
    assert ("sec", corp_owner_cik) in sec_claims
    assert ("sec", trust_owner_cik) in sec_claims

    # Stats reconcile cleanly.
    stats = lander.landing.stats["sec-insiders"]
    assert stats["org owners already landed"] == 1
    assert stats["org owners minted"] == 2
    assert stats[f"org owners minted ({PUBLIC})"] == 1
    assert stats[f"org owners minted ({INTERNAL})"] == 1
    assert stats["org owners unmintable"] == 2

    # Relationship audience policy promotes ONLY the corporate org's standing roles to publishable;
    # the trust's edge and the sec_person's edge stay strictly internal_evidence_only.
    people_tbl = pa.table({
        "person_id": pa.array(["person:3333333333333333"], pa.string()),
        "audience": pa.array([person_specs[0]["row"]["audience"]], pa.string()),
    })
    org_id_map = {
        issuer_cik: "org:1111111111111111",
        corp_owner_cik: "org:2222222222222221",
        trust_owner_cik: "org:2222222222222222",
    }
    orgs_tbl = pa.table({
        "org_id": pa.array([org_id_map[c] for c in (issuer_cik, corp_owner_cik, trust_owner_cik)], pa.string()),
        "audience": pa.array([by_cik[c]["row"]["audience"] for c in (issuer_cik, corp_owner_cik, trust_owner_cik)], pa.string()),
    })
    ids_tbl = pa.table({
        "entity_kind": pa.array(["person", "organization", "organization", "organization"], pa.string()),
        "source_system": pa.array(["sec_person", "sec", "sec", "sec"], pa.string()),
        "source_identifier": pa.array([person_owner_cik, issuer_cik, corp_owner_cik, trust_owner_cik], pa.string()),
        "person_id": pa.array(["person:3333333333333333", None, None, None], pa.string()),
        "org_id": pa.array([None, org_id_map[issuer_cik], org_id_map[corp_owner_cik], org_id_map[trust_owner_cik]], pa.string()),
        "valid_from": pa.array([None] * 4, pa.date32()),
        "valid_through": pa.array([None] * 4, pa.date32()),
    })
    empty_judgements = pa.table({
        "left_source_system": pa.array([], pa.string()),
        "left_source_identifier": pa.array([], pa.string()),
        "right_source_system": pa.array([], pa.string()),
        "right_source_identifier": pa.array([], pa.string()),
        "judgement": pa.array([], pa.string()),
        "retracted_at": pa.array([], pa.timestamp("us", tz="UTC")),
    })
    graded = apply_relationship_audience_policy(
        edges,
        people=people_tbl,
        organizations=orgs_tbl,
        identifiers=ids_tbl,
        judgements=empty_judgements,
    )
    by_subj_type = {
        (row["subject_system"], row["subject_identifier"], row["relationship_type"]): row["audience"]
        for row in graded.to_pylist()
    }
    assert by_subj_type == {
        ("sec", corp_owner_cik, "ten_percent_owner_of"): PUBLIC,
        ("sec", corp_owner_cik, "director_of"): PUBLIC,
        ("sec", corp_owner_cik, "officer_of"): PUBLIC,
        ("sec", trust_owner_cik, "ten_percent_owner_of"): INTERNAL,
        ("sec_person", person_owner_cik, "director_of"): INTERNAL,
    }


def test_synthetic_rl4_org_owner_refuses_seed_fixture_cik(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pins = _synthetic_pins(tmp_path)
    fixture_cik = next(iter(SEED_FIXTURE_CIKS))
    fake_insiders = InsiderLanding(
        edges=_edges_table([]),
        owners=pa.Table.from_pylist([{"cik": fixture_cik, "name": "Example Corp LLC", "kind": "organization", "edges": 1}]),
        issuers=pa.Table.from_pylist([], schema=pa.schema([("cik", pa.string()), ("issuer_name", pa.string())])),
        held=pa.Table.from_pylist([], schema=pa.schema([
            ("hold", pa.string()), ("subject_identifier", pa.string()), ("object_identifier", pa.string()),
            ("relationship_type", pa.string()), ("owner_name", pa.string()), ("issuer_name", pa.string()),
            ("role_details", pa.list_(pa.string())), ("first_seen", pa.date32()), ("last_seen", pa.date32()),
            ("other_bucket", pa.string()),
        ])),
        sources=frozenset(),
        counts={},
    )
    monkeypatch.setattr(landing_mod, "landed_insiders", lambda _pins: fake_insiders)
    monkeypatch.setattr(landing_mod, "S8_REKINDED", {})

    lander = _Lander(issued=(), pins=pins)
    with pytest.raises(ValueError, match=f"constructed fixture CIK {fixture_cik}"):
        lander.sec_insiders()


def test_settled_connected_org_mention_targets_survive_cross_registry_name_collision() -> None:
    """Preserving SETTLED_MENTION_TARGETS keeps previously settled E3 s2 proposals byte-identical when
    RL4 mints a second org with the same normalized name in another registry, while unsettled duplicates drop."""
    aa_mention = "fec-connected-org:4c83dc5db5d2db26"
    ua_mention = "fec-connected-org:8a0e253f8ab50b9b"
    unsettled_mention = "fec-connected-org:" + sha256(b"duplicate unsettled llc").hexdigest()[:16]
    assert SETTLED_MENTION_TARGETS[aa_mention] == ("sam", "MSYJX48BX3G6")
    assert SETTLED_MENTION_TARGETS[ua_mention] == ("sam", "JD7QTHZX2CM7")

    mentions = pa.Table.from_pylist([
        {
            "mention_system": "org_mention",
            "mention_identifier": aa_mention,
            "mention_family": "fec-connected-org",
            "mention_text": "AMERICAN AIRLINES INC.",
            "normalized_text": "american airlines inc",
            "locator": "spicy-regs:fec_committee_history@sha256:" + "1" * 64 + "#aa",
            "source_sha256": "1" * 64,
        },
        {
            "mention_system": "org_mention",
            "mention_identifier": ua_mention,
            "mention_family": "fec-connected-org",
            "mention_text": "UNITED AIRLINES, INC.",
            "normalized_text": "united airlines inc",
            "locator": "spicy-regs:fec_committee_history@sha256:" + "1" * 64 + "#ua",
            "source_sha256": "1" * 64,
        },
        {
            "mention_system": "org_mention",
            "mention_identifier": unsettled_mention,
            "mention_family": "fec-connected-org",
            "mention_text": "DUPLICATE UNSETTLED LLC",
            "normalized_text": "duplicate unsettled llc",
            "locator": "spicy-regs:fec_committee_history@sha256:" + "1" * 64 + "#dup",
            "source_sha256": "1" * 64,
        },
    ])
    labels = pa.Table.from_pylist([
        {"entity_id": "org:sam_aa", "entity_kind": "organization", "label_kind": "canonical", "label": "AMERICAN AIRLINES, INC"},
        {"entity_id": "org:sec_aa", "entity_kind": "organization", "label_kind": "canonical", "label": "AMERICAN AIRLINES, INC."},
        {"entity_id": "org:sam_ua", "entity_kind": "organization", "label_kind": "canonical", "label": "UNITED AIRLINES, INC."},
        {"entity_id": "org:sec_ua", "entity_kind": "organization", "label_kind": "canonical", "label": "UNITED AIRLINES, INC."},
        {"entity_id": "org:dup_1", "entity_kind": "organization", "label_kind": "canonical", "label": "DUPLICATE UNSETTLED LLC"},
        {"entity_id": "org:dup_2", "entity_kind": "organization", "label_kind": "canonical", "label": "Duplicate Unsettled, LLC"},
    ])
    identifiers = pa.Table.from_pylist([
        {"entity_kind": "organization", "org_id": "org:sam_aa", "source_system": "sam", "source_identifier": "MSYJX48BX3G6", "is_primary": True},
        {"entity_kind": "organization", "org_id": "org:sec_aa", "source_system": "sec", "source_identifier": "0000004515", "is_primary": True},
        {"entity_kind": "organization", "org_id": "org:sam_ua", "source_system": "sam", "source_identifier": "JD7QTHZX2CM7", "is_primary": True},
        {"entity_kind": "organization", "org_id": "org:sec_ua", "source_system": "sec", "source_identifier": "0000319687", "is_primary": True},
        {"entity_kind": "organization", "org_id": "org:dup_1", "source_system": "sam", "source_identifier": "DUP000000001", "is_primary": True},
        {"entity_kind": "organization", "org_id": "org:dup_2", "source_system": "sec", "source_identifier": "0009990001", "is_primary": True},
    ])

    proposals = mention_proposals(mentions, labels, identifiers)
    assert len(proposals) == 2
    by_mention = {
        (p["left_source_identifier"] if p["left_source_system"] == "org_mention" else p["right_source_identifier"]): (
            (p["right_source_system"], p["right_source_identifier"])
            if p["left_source_system"] == "org_mention"
            else (p["left_source_system"], p["left_source_identifier"])
        )
        for p in proposals
    }
    assert by_mention == {
        aa_mention: ("sam", "MSYJX48BX3G6"),
        ua_mention: ("sam", "JD7QTHZX2CM7"),
    }


def test_real_rl4_org_owners_mint_counts_privacy_and_no_duplicates() -> None:
    """Real ACQ-RL4 bundle check: exact minted/reused counts, zero duplicates, strict privacy boundaries."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    ledger = load_ledger()
    insiders = landed_insiders(pins)
    land = landed(ledger, pins)

    stats = land.stats["sec-insiders"]
    assert stats["org owners already landed"] == 203
    assert stats["org owners minted"] == 3_788
    assert stats[f"org owners minted ({PUBLIC})"] == 3_587
    assert stats[f"org owners minted ({INTERNAL})"] == 201
    assert stats["org owners unmintable"] == 0

    # Every organization-kind RL4 owner now resolves to exactly one landed sec organization.
    sec_specs = [s for s in land.specs if s["kind"] == "organization" and any(i[0] == "sec" for i in s["identifiers"])]
    sec_ciks = [i[1] for s in sec_specs for i in s["identifiers"] if i[0] == "sec"]
    assert len(sec_ciks) == len(set(sec_ciks)), "duplicate sec CIK in landed organizations"

    org_owner_ciks = {r["cik"] for r in insiders.owners.to_pylist() if r["kind"] == "organization"}
    assert len(org_owner_ciks) == 3_991
    assert org_owner_ciks <= set(sec_ciks)

    # Privacy boundary: ZERO sec_person individuals (incl. 7 /ST/ slash-persons) are minted as orgs or made publishable.
    person_owner_ciks = {r["cik"] for r in insiders.owners.to_pylist() if r["kind"] == "person"}
    assert not (person_owner_ciks & set(sec_ciks) - {"0001268476"})  # 0001268476 is pre-existing GLEIF dual-CIK person
    sec_people = [s for s in land.specs if s["kind"] == "person" and s["anchor"][0] == "sec_person"]
    assert len(sec_people) == 58_496
    assert {s["row"]["audience"] for s in sec_people} == {INTERNAL}

    # Privacy boundary: all 201 trust/GRAT/family-vehicle reporting owners stay internal_evidence_only.
    trust_specs = [s for s in sec_specs if s["row"]["org_kind"] == "sec_reporting_trust"]
    assert len(trust_specs) == 201
    assert {s["row"]["audience"] for s in trust_specs} == {INTERNAL}
    assert all(rl4_org_owner_classification(s["row"]["canonical_name"]) == ("sec_reporting_trust", INTERNAL)
               for s in trust_specs)

    # Zero newly minted RL4 org owners matching TRUST_TITLE (or family/trust rules) are publishable
    # (exclude only pre-existing GLEIF mutual-fund trust 0000914036 that was already landed before RL4).
    pre_existing_gleif_trusts = frozenset({"0000914036"})
    issuer_ciks = set(insiders.issuers["cik"].to_pylist())
    spec_by_cik = {i[1]: s for s in sec_specs for i in s["identifiers"] if i[0] == "sec"}
    checked_trusts = 0
    for cik in org_owner_ciks - issuer_ciks - pre_existing_gleif_trusts:
        spec = spec_by_cik[cik]
        if rl4_org_owner_classification(spec["row"]["canonical_name"])[0] == "sec_reporting_trust":
            assert spec["row"]["org_kind"] == "sec_reporting_trust", f"{cik}: {spec['row']}"
            assert spec["row"]["audience"] == INTERNAL, f"{cik}: {spec['row']}"
            checked_trusts += 1
    assert checked_trusts == 201


def test_real_rl4_org_owners_project_public_institutional_edges_and_preserve_settled_mentions() -> None:
    """Real assembled release check: projected institutional SEC edges jump cleanly and settled mentions hold."""
    require_phase2_bundles()
    require_ledger_shards()
    pins = load_pins()
    ledger = load_ledger()
    agencies = seed_agencies(load_agency_view())
    sha_by_system = {
        s: "0" * 64
        for s in ("federal_agencies", "sam", "irs_eo", "bioguide", "fec_candidate", "fjc", "nppes", "sec",
                  "fec_committee", "lda_registrant", "lda_client")
    }
    sam_row = {
        "uei": "YLQMY5SGNE55",
        "legal_business_name": "3M COMPANY",
        "cage_code": "76381",
        "ein": None,
        "registration_status": "active",
        "source_sha256": "0" * 64,
    }
    rows = _seed_rows_by_dataset(sha_by_system, agencies, sam_row, ledger, pins)

    # All previously settled connected-org-name-match rows remain present and closed.
    queue_by_id = {q["queue_id"]: q for q in rows["linked/review-queue"]}
    for qid in ("rq-7864d5a5bb7e9360", "rq-63e9ddb903aa9b56", "rq-8e6bfe1b8f096a32"):
        assert qid in queue_by_id
        assert queue_by_id[qid]["disposition"] == "closed"
        assert queue_by_id[qid]["ruling"] == "e3-s2-a-landed"

    # Run answers/projected-relationships SQL in DuckDB.
    con = duckdb.connect()
    ppl = rows["linked/people"]
    orgs = rows["linked/organizations"]
    ids = rows["linked/entity-identifiers"]
    rels = rows["linked/entity-relationships"]
    con.register("people", pa.concat_tables([pa.Table.from_pylist(list(ppl), schema=ppl.bulk.schema), ppl.bulk]))
    con.register("organizations", pa.concat_tables([pa.Table.from_pylist(list(orgs), schema=orgs.bulk.schema), orgs.bulk]))
    con.register("entity_identifiers", pa.concat_tables([pa.Table.from_pylist(list(ids), schema=ids.bulk.schema), ids.bulk]))
    con.register("entity_relationships", pa.concat_tables([pa.Table.from_pylist(list(rels), schema=rels.bulk.schema), rels.bulk]))
    con.register("entity_judgements", pa.Table.from_pylist(rows["linked/entity-judgements"]))
    con.register("entity_redirects", pa.Table.from_pylist(rows["linked/entity-redirects"]))

    from spicyentities.paths import DATAMAP_ROOT

    ep_sql = (
        (DATAMAP_ROOT / "answers/sql/relationship_episodes.sql")
        .read_text()
        .replace("$as_of", "'2026-11-22'")
        .replace("$event_cutoff_date", "'2026-11-22'")
    )
    con.execute(f"CREATE TEMP TABLE relationship_episodes AS {ep_sql}")
    sql = (DATAMAP_ROOT / "answers/sql/projected_relationships.sql").read_text().replace("$as_of", "'2026-11-22'")
    con.execute(f"CREATE TEMP TABLE proj AS {sql}")
    by_type_aud = Counter(
        (rtype, aud)
        for rtype, aud, n in con.execute(
            "SELECT relationship_type, audience, COUNT(*) FROM proj GROUP BY 1, 2"
        ).fetchall()
        for _ in range(n)
    )

    # Institutional SEC standing-role edges project cleanly as publishable (Wave 2 adds 150 corporate orgs).
    assert by_type_aud[("ten_percent_owner_of", PUBLIC)] == 4_662
    assert by_type_aud[("director_of", PUBLIC)] == 1_093
    assert by_type_aud[("officer_of", PUBLIC)] == 29

    # Zero publishable edges touch any sec_person or sec_reporting_trust entity.
    assert con.execute("""
        SELECT COUNT(*)
        FROM proj AS p
        JOIN organizations AS o ON o.org_id = p.subject_entity_id
        WHERE p.audience = 'publishable' AND o.org_kind = 'sec_reporting_trust'
    """).fetchone()[0] == 0
    assert con.execute("""
        SELECT COUNT(*)
        FROM proj AS p
        JOIN entity_identifiers AS i ON i.person_id = p.subject_entity_id
        WHERE p.audience = 'publishable' AND i.source_system = 'sec_person'
    """).fetchone()[0] == 0
