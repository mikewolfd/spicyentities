"""Unit and end-to-end synthetic tests for Wave 3 WITNESS-BIO-EXPANSION (seed-v36)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.acquisitions.witness_bio_expansion import (
    ACTOR,
    AUDIT_PINNED_META,
    METHOD_3BA_CAREER_ORG,
    METHOD_CONTACT_HMAC,
    METHOD_DOMAIN_BAR_ORCID,
    METHOD_HMAC_REPEAT_DEDUPE,
    METHOD_MINT,
    TIER_3B_BIO_3BA_DISCLOSURE,
    TIER_3B_BIO_HMAC_REPEAT,
    assert_zero_bio_pii,
    audit_registry_entries,
    build_witness_bio_expansion_bundle,
    build_witness_bio_expansion_landing,
    is_non_generic_work_domain,
    is_specific_bar_admission,
    load_witness_bio_expansion_bundle,
    strict_person_name_compatible,
)
from spicyentities.acquisitions.witness_public_mint import clean_witness_name


def test_strict_person_name_compatible_guards() -> None:
    assert strict_person_name_compatible(clean_witness_name("Jane Doe"), clean_witness_name("Jane A. Doe"))
    assert strict_person_name_compatible(clean_witness_name("Robert Smith"), clean_witness_name("Bob Smith"))
    assert not strict_person_name_compatible(
        clean_witness_name("Robert Smith"), clean_witness_name("Bob Smith"), require_exact_given=True
    )
    # Suffix conflict
    assert not strict_person_name_compatible(clean_witness_name("John Smith Jr."), clean_witness_name("John Smith Sr."))
    # Middle initial conflict
    assert not strict_person_name_compatible(clean_witness_name("Jane A. Doe"), clean_witness_name("Jane B. Doe"))
    # First-initial + middle-name conflict (`J. Robert` vs `T. Robert`)
    assert not strict_person_name_compatible(clean_witness_name("J. Robert Smith"), clean_witness_name("T. Robert Smith"))
    # Initial-only given name rejected
    assert not strict_person_name_compatible(clean_witness_name("O.J. Oleka"), clean_witness_name("O.J. Oleka"))


def test_bar_admission_and_work_domain_filters() -> None:
    # Generic bar phrases must never be accepted regardless of low frequency
    assert is_specific_bar_admission("member of the bar", 1) == (False, False)
    assert is_specific_bar_admission("state bar association", 2) == (False, False)
    assert is_specific_bar_admission("state bar member", 1) == (False, False)
    # Bar number always specific (>= 5 digits or explicit cue + non-year 4 digits)
    assert is_specific_bar_admission("Bar No. 924686", 1) == (True, False)
    assert is_specific_bar_admission("CA Bar 123456", 50) == (True, False)
    assert is_specific_bar_admission("Bar No. 4821", 50) == (True, False)
    # 4-digit calendar years (19xx / 20xx) must NOT bypass the surname frequency cap (seed-v36 P2-2)
    assert is_specific_bar_admission("State Bar of California, 1998", 35) == (False, False)
    assert is_specific_bar_admission("Admitted to New York Bar 2012", 50) == (False, False)
    assert is_specific_bar_admission("Bar No. 2019", 50) == (False, False)
    assert is_specific_bar_admission("D.C. Bar (1995)", 8) == (False, True)
    # Low-frequency specific bar accepted
    assert is_specific_bar_admission("member of the maritime administrative bar", 2) == (True, False)
    # Medium-frequency jurisdiction bar requires extra corroboration
    assert is_specific_bar_admission("member of the d.c. bar", 8) == (False, True)
    # High-frequency bar rejected
    assert is_specific_bar_admission("state bar of california", 35) == (False, False)

    # Work domains
    assert is_non_generic_work_domain("harvard.edu")
    assert is_non_generic_work_domain("heritage.org")
    assert not is_non_generic_work_domain("gmail.com")
    assert not is_non_generic_work_domain("mail.house.gov")
    assert not is_non_generic_work_domain("senate.gov")
    assert not is_non_generic_work_domain("gao.gov")
    assert not is_non_generic_work_domain("navy.mil")


def test_assert_zero_bio_pii_catches_leaks_and_passes_clean_tables() -> None:
    hmac_val = "a" * 64
    clean_tbl = pa.table({
        "witness_key": ["0000000000000001"],
        "canonical_name": ["Jane A. Doe"],
        "evidence_token": ["shared_contact_hmac:email"],
        "source_sha256": ["b" * 64],
    })
    assert assert_zero_bio_pii({"clean": clean_tbl}, forbidden_hmacs={hmac_val}) == 0

    # Leaked raw HMAC in a non-SHA column must fail
    leaked_hmac_tbl = pa.table({"rationale": [f"matched {hmac_val}"]})
    with pytest.raises(ValueError, match="ZERO-PII violation"):
        assert_zero_bio_pii({"bad": leaked_hmac_tbl}, forbidden_hmacs={hmac_val})

    # Leaked email address must fail
    leaked_email_tbl = pa.table({"rationale": ["contact jane.doe@example.org"]})
    with pytest.raises(ValueError, match="ZERO-PII violation"):
        assert_zero_bio_pii({"bad": leaked_email_tbl})

    # Leaked phone number must fail
    leaked_phone_tbl = pa.table({"rationale": ["call 202-555-0199"]})
    with pytest.raises(ValueError, match="ZERO-PII violation"):
        assert_zero_bio_pii({"bad": leaked_phone_tbl})

    # Leaked HMAC in JSON blob must fail
    with pytest.raises(ValueError, match="ZERO-PII violation"):
        assert_zero_bio_pii({}, forbidden_hmacs={hmac_val}, json_blobs={"audit.json": f'{{"x": "{hmac_val}"}}'})


def test_synthetic_end_to_end_bio_expansion_build_and_landing(tmp_path: Path) -> None:
    """Synthetic end-to-end build covering Slice 3A-1/3A-2/3A-3 + Slice 3B-1/3B-2, quarantine wall,
    vanity-domain & FEC-committee exclusion, skip_nulls=False as_of clamping, and zero-PII enforcement."""
    # 1. Mini seed-v35 catalog tables
    tables_dir = tmp_path / "cat" / "data" / "tables"
    (tables_dir / "linked").mkdir(parents=True)
    (tables_dir / "source").mkdir(parents=True)

    pq.write_table(
        pa.table({
            "person_id": ["person:0000000000000001", "person:0000000000000002", "person:0000000000000003"],
            "canonical_name": ["Alice Alpha", "Bob Beta", "Carol Gamma"],
            "primary_role": ["hearing_witness", "lobbyist", "federal_candidate"],
            "status": ["active", "active", "active"],
            "audience": ["publishable", "publishable", "publishable"],
        }),
        tables_dir / "linked" / "people.parquet",
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["person", "person", "person", "organization"],
            "person_id": ["person:0000000000000001", "person:0000000000000002", "person:0000000000000003", None],
            "org_id": [None, None, None, "org:0000000000000001"],
            "source_system": ["ct_witness_appearance", "lda_lobbyist", "fec_candidate", "fec_committee"],
            "source_identifier": ["aaaa000000000001", "99001", "H0XX00001", "C00999999"],
            "is_primary": [True, True, True, True],
        }),
        tables_dir / "linked" / "entity-identifiers.parquet",
    )
    pq.write_table(
        pa.table({
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["GAMMA FOR CONGRESS COMMITTEE"],
        }),
        tables_dir / "linked" / "organizations.parquet",
    )
    pq.write_table(
        pa.table({
            "subject_system": ["lda_lobbyist", "fec_candidate"],
            "subject_identifier": ["99001", "H0XX00001"],
            "relationship_type": ["lobbyist_at", "principal_campaign_committee"],
            "object_system": ["org_mention", "fec_committee"],
            "object_identifier": ["m1", "C00999999"],
        }),
        tables_dir / "linked" / "entity-relationships.parquet",
    )
    pq.write_table(
        pa.table({
            "mention_system": ["org_mention"],
            "mention_identifier": ["m1"],
            "mention_text": ["Quantum Robotics Institute"],
        }),
        tables_dir / "source" / "relationship-mentions.parquet",
    )
    # Quarantine hold on qqqq000000000009 (must NEVER be minted or linked!)
    pq.write_table(
        pa.table({
            "category": ["identity-review-quarantine"],
            "disposition": ["held"],
            "ruling": ["owner-witness-quarantine-held"],
            "left_source_system": ["ct_witness_appearance"],
            "left_source_identifier": ["qqqq000000000009"],
            "right_source_system": ["lda_lobbyist"],
            "right_source_identifier": ["88888"],
        }),
        tables_dir / "linked" / "review-queue.parquet",
    )

    # 2. Mini CT raw release
    ct_dir = tmp_path / "ct_raw"
    ct_dir.mkdir()
    wk_rows = [
        # Existing v35 witness Alice Alpha
        ("aaaa000000000001", "Alice Alpha", "Civic Policy Lab", "Director", None, None, None, None, "pk1", 101, None, None, date(2022, 5, 1)),
        # 3A-1 unmatched Alice Alpha sharing email_hmac
        ("aaaa000000000002", "Alice A. Alpha", None, "Senior Fellow", None, None, None, None, "pk1", 102, None, None, date(2024, 6, 1)),
        # 3A-2 unmatched Bob Beta with work_email_domain matching Quantum Robotics Institute on lda_lobbyist:99001
        ("bbbb000000000001", "Bob Beta", "Quantum Robotics", "Counsel", None, None, None, None, "pk2", 103, None, None, date(2025, 1, 10)),
        # Vanity domain Carol Gamma -> must NOT match FEC campaign committee GAMMA FOR CONGRESS!
        ("cccc000000000001", "Carol Gamma", "Gamma Advisory", "Partner", None, None, None, None, "pk3", 104, None, None, date(2025, 2, 1)),
        # 3B-1 pair Dana Delta (unmatched <-> unmatched via phone_hmac; 2027 date tests as_of clamping!)
        ("dddd000000000001", "Dana Delta", "Solar Grid Corp", "VP", None, None, None, None, "pk4", 105, None, None, date(2024, 3, 1)),
        ("dddd000000000002", "Dana M. Delta", None, "VP", None, None, None, None, "pk4", 106, None, None, date(2027, 4, 1)),
        # 3B-2 verified 3B-A singleton Elena Epsilon
        ("eeee000000000001", "Elena Epsilon", "BioForge Labs", "CEO", None, None, None, None, "pk5", 107, None, None, date(2025, 5, 1)),
        # Quarantined 3B-A witness (must be EXCLUDED!)
        ("qqqq000000000009", "Quincy Quarantine", "Hold Org", "Chair", None, None, None, None, "pk9", 108, None, None, date(2024, 1, 1)),
    ]
    pq.write_table(
        pa.table({
            "witness_key": [r[0] for r in wk_rows],
            "name": [r[1] for r in wk_rows],
            "organization": [r[2] for r in wk_rows],
            "position": [r[3] for r in wk_rows],
            "witness_type": pa.array([r[4] for r in wk_rows], type=pa.string()),
            "bioguide_id": pa.array([r[5] for r in wk_rows], type=pa.string()),
            "matched_bioguide_id": pa.array([r[6] for r in wk_rows], type=pa.string()),
            "superseded_by": pa.array([r[7] for r in wk_rows], type=pa.string()),
            "person_key": [r[8] for r in wk_rows],
            "event_id": [r[9] for r in wk_rows],
            "package_id": pa.array([r[10] for r in wk_rows], type=pa.string()),
            "occasion": pa.array([r[11] for r in wk_rows], type=pa.string()),
            "last_listed_on": pa.array([r[12] for r in wk_rows], type=pa.date32()),
        }),
        ct_dir / "witnesses.parquet",
    )
    pq.write_table(
        pa.table({
            "person_key": [f"pk{i}" for i in (1, 2, 3, 4, 5, 9)],
            "name": ["Alice Alpha", "Bob Beta", "Carol Gamma", "Dana Delta", "Elena Epsilon", "Quincy Quarantine"],
            "first_seen_date": pa.array([date(2020, 1, 1)] * 6, type=pa.date32()),
            "last_seen_date": pa.array([date(2025, 1, 1)] * 6, type=pa.date32()),
        }),
        ct_dir / "people.parquet",
    )
    pq.write_table(
        pa.table({
            "event_id": [r[9] for r in wk_rows],
            "meeting_date": pa.array([r[12] for r in wk_rows], type=pa.date32()),
            "congress": pa.array([118] * len(wk_rows), type=pa.int16()),
        }),
        ct_dir / "meetings.parquet",
    )
    pq.write_table(
        pa.table({
            "witness_key": pa.array([], type=pa.string()),
            "org_id": pa.array([], type=pa.string()),
            "raw_text": pa.array([], type=pa.string()),
        }),
        ct_dir / "witness_organizations.parquet",
    )
    pq.write_table(
        pa.table({
            "org_id": pa.array([], type=pa.string()),
            "display_name": pa.array([], type=pa.string()),
            "kind": pa.array([], type=pa.string()),
        }),
        ct_dir / "organizations.parquet",
    )

    # 3. Signals & 3B-A inputs (with real 64-hex HMACs that MUST NOT leak!)
    sig_hmac_alice = "1" * 64
    sig_hmac_dana = "2" * 64
    signals_path = tmp_path / "internal_dedupe_signals.parquet"
    pq.write_table(
        pa.table({
            "witness_key": ["aaaa000000000001", "aaaa000000000002", "bbbb000000000001", "cccc000000000001", "dddd000000000001", "dddd000000000002"],
            "email_hmacs": [[sig_hmac_alice], [sig_hmac_alice], [], [], [], []],
            "phone_hmacs": [[], [], [], [], [sig_hmac_dana], [sig_hmac_dana]],
            "address_hmacs": [[], [], [], [], [], []],
            "work_email_domains": [[], [], ["quantumrobotics.org"], ["gamma.com"], [], []],
            "bar_admissions": [[], [], [], [], [], []],
            "orcids": [[], [], [], [], [], []],
            "work_city_states": [[], [], [], [], [], []],
            "career_years": pa.array([[], [], [], [], [], []], type=pa.list_(pa.int32())),
        }),
        signals_path,
    )
    wcc_path = tmp_path / "witness_career_claims.parquet"
    pq.write_table(
        pa.table({
            "witness_key": ["eeee000000000001", "qqqq000000000009"],
            "claim_type": ["employment", "employment"],
            "organization": ["BioForge Labs", "Hold Org"],
            "normalized_organization": ["BioForge Labs", "Hold Org"],
        }),
        wcc_path,
    )
    wgd_path = tmp_path / "witness_grant_disclosures.parquet"
    pq.write_table(
        pa.table({
            "witness_key": ["eeee000000000001"],
            "disclosure_type": ["federal_grant_contract"],
        }),
        wgd_path,
    )

    out_dir = tmp_path / "WITNESS-BIO-EXPANSION"
    bundle, receipts = build_witness_bio_expansion_bundle(
        catalog_dir=tmp_path / "cat",
        ct_raw_dir=ct_dir,
        signals_path=signals_path,
        career_claims_path=wcc_path,
        grant_disclosures_path=wgd_path,
        output_dir=out_dir,
        verify_ct_pins=False,
    )

    # Verify Slice 3A outputs
    assert bundle.contact_hmac_links.num_rows == 1
    assert bundle.contact_hmac_links["witness_key"].to_pylist() == ["aaaa000000000002"]
    assert bundle.contact_hmac_links["evidence_token"].to_pylist() == ["shared_contact_hmac:email"]

    assert bundle.domain_bar_orcid_links.num_rows == 1
    assert bundle.domain_bar_orcid_links["witness_key"].to_pylist() == ["bbbb000000000001"]
    assert bundle.domain_bar_orcid_links["target_system"].to_pylist() == ["lda_lobbyist"]
    # Carol Gamma vanity domain MUST NOT have linked to GAMMA FOR CONGRESS COMMITTEE!
    assert "cccc000000000001" not in set(bundle.domain_bar_orcid_links["witness_key"].to_pylist())

    # Verify Slice 3B outputs (Dana Delta cluster + Elena Epsilon singleton; Quincy Quarantine excluded!)
    assert bundle.mint_people.num_rows == 2
    tiers = dict(zip(bundle.mint_people["anchor_identifier"].to_pylist(), bundle.mint_people["admission_tier"].to_pylist()))
    assert tiers == {
        "dddd000000000001": TIER_3B_BIO_HMAC_REPEAT,
        "eeee000000000001": TIER_3B_BIO_3BA_DISCLOSURE,
    }
    assert bundle.hmac_repeat_dedupe_links.num_rows == 1
    assert bundle.mint_admissions.num_rows == 2
    assert set(bundle.mint_admissions["actor"].to_pylist()) == {ACTOR}
    assert set(bundle.mint_admissions["method_version"].to_pylist()) == {METHOD_MINT}
    assert "qqqq000000000009" not in set(bundle.mint_memberships["source_identifier"].to_pylist())

    # Reload via digest-verifying loader
    reloaded = load_witness_bio_expansion_bundle(out_dir, verify_receipts=True)
    assert reloaded is not None and reloaded.mint_people.num_rows == 2

    # Land with as_of clamping (`2026-11-22` clamps Dana Delta's `2027-04-01` appearance cleanly!)
    landing = build_witness_bio_expansion_landing(
        reloaded,
        existing_target_index={
            ("ct_witness_appearance", "aaaa000000000001"): {
                "anchor": ("ct_witness_appearance", "aaaa000000000001"),
                "status": "active",
                "primary_role": "hearing_witness",
                "audience": "publishable",
                "identifiers": [("ct_witness_appearance", "aaaa000000000001")],
            },
            ("lda_lobbyist", "99001"): {
                "anchor": ("lda_lobbyist", "99001"),
                "status": "active",
                "primary_role": "lobbyist",
                "audience": "publishable",
                "identifiers": [("lda_lobbyist", "99001")],
            },
        },
        reserved_witness_keys={"aaaa000000000001", "qqqq000000000009"},
        as_of=date(2026, 11, 22),
    )
    assert len(landing.link_identifiers) == 2
    assert len(landing.link_judgements) == 2
    assert landing.people_landing.entities.num_rows == 2
    assert landing.admissions.num_rows == 2
    assert len(landing.mint_judgements) == 1
    # Verify skip_nulls=False as_of clamping on 2027-04-01 secondary appearance
    vf_by_wk = dict(
        zip(
            landing.people_landing.identifiers["source_identifier"].to_pylist(),
            landing.people_landing.identifiers["valid_from"].to_pylist(),
        )
    )
    assert vf_by_wk["dddd000000000002"] == date(2026, 11, 22)
    assert vf_by_wk["dddd000000000001"] == date(2024, 3, 1)

    # Hard zero-PII check across EVERY generated file under out_dir
    for pfile in sorted(out_dir.rglob("*.parquet")):
        assert_zero_bio_pii({pfile.name: pq.read_table(pfile)}, forbidden_hmacs={sig_hmac_alice, sig_hmac_dana})
    assert_zero_bio_pii(
        {},
        forbidden_hmacs={sig_hmac_alice, sig_hmac_dana},
        json_blobs={"RECEIPTS.json": (out_dir / "RECEIPTS.json").read_text()},
    )
    assert receipts["zero_pii_verified"] is True


def test_audit_registry_entries_consistent() -> None:
    entries = audit_registry_entries(optional=True)
    assert len(entries) == len(AUDIT_PINNED_META) == 6
    assert sum(e.N_h for e in entries) == 110
    assert all(e.census and e.n == e.N_h == e.successes for e in entries)


def test_slice_3a_ct_to_ct_guard_requires_admitted_or_external_anchor() -> None:
    """seed-v36 blind-review P2-1: Slice 3A ct_witness_appearance ~ ct_witness_appearance bridges
    must fail witness guards if targeting an unadmitted witness-only person, while passing when
    targeting either a wpm_admitted_people hearing_witness or an externally-anchored person."""
    import duckdb
    from spicyentities.guards import witness_guards
    from spicyentities.rulings import WITNESS_PUBLICATION_V3

    rules = {r["name"]: r["query"] for r in witness_guards(0, 0)}

    def _run_guards(
        *,
        with_admission: bool,
        with_external_anchor: bool,
    ) -> dict[str, int]:
        con = duckdb.connect()
        con.register(
            "people",
            pa.table({
                "person_id": ["person:0000000000000001"],
                "primary_role": ["hearing_witness" if not with_external_anchor else "lobbyist"],
                "audience": ["publishable"],
            }),
        )
        id_rows = [
            ("person", "ct_witness_appearance", "aaaa000000000001", "person:0000000000000001", not with_external_anchor),
            ("person", "ct_witness_appearance", "aaaa000000000002", "person:0000000000000001", False),
        ]
        if with_external_anchor:
            id_rows.append(("person", "lda_lobbyist", "99001", "person:0000000000000001", True))
        con.register(
            "entity_identifiers",
            pa.table({
                "entity_kind": [r[0] for r in id_rows],
                "source_system": [r[1] for r in id_rows],
                "source_identifier": [r[2] for r in id_rows],
                "person_id": [r[3] for r in id_rows],
                "is_primary": [r[4] for r in id_rows],
                "audience": ["publishable"] * len(id_rows),
            }),
        )
        adm_rows = (
            [("aaaa000000000001", "internal_evidence_only", WITNESS_PUBLICATION_V3, "hearing_witness", "witness-public-mint@v1", "witness-public-mint@v1", "tier_2c_public_official")]
            if with_admission
            else []
        )
        con.register(
            "witness_public_mint_admissions",
            pa.table({
                "anchor_witness_key": pa.array([r[0] for r in adm_rows], type=pa.string()),
                "audience": pa.array([r[1] for r in adm_rows], type=pa.string()),
                "ruling": pa.array([r[2] for r in adm_rows], type=pa.string()),
                "primary_role": pa.array([r[3] for r in adm_rows], type=pa.string()),
                "method_version": pa.array([r[4] for r in adm_rows], type=pa.string()),
                "actor": pa.array([r[5] for r in adm_rows], type=pa.string()),
                "admission_tier": pa.array([r[6] for r in adm_rows], type=pa.string()),
            }),
        )
        con.register(
            "entity_judgements",
            pa.table({
                "judgement_id": ["jdg-0000000000000001"],
                "entity_kind": ["person"],
                "left_source_system": ["ct_witness_appearance"],
                "left_source_identifier": ["aaaa000000000001"],
                "right_source_system": ["ct_witness_appearance"],
                "right_source_identifier": ["aaaa000000000002"],
                "judgement": ["positive"],
                "evidence_grade": ["E4"],
                "method_version": [METHOD_CONTACT_HMAC],
                "actor": [ACTOR],
                "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "audience": ["publishable"],
            }),
        )
        con.register(
            "review_queue",
            pa.table({
                "category": pa.array([], type=pa.string()),
                "disposition": pa.array([], type=pa.string()),
                "ruling": pa.array([], type=pa.string()),
                "left_source_system": pa.array([], type=pa.string()),
                "left_source_identifier": pa.array([], type=pa.string()),
                "right_source_system": pa.array([], type=pa.string()),
                "right_source_identifier": pa.array([], type=pa.string()),
            }),
        )
        con.register(
            "identity_review_events",
            pa.table({
                "decision": pa.array([], type=pa.string()),
                "witness_key": pa.array([], type=pa.string()),
                "external_native_id": pa.array([], type=pa.string()),
                "audience": pa.array([], type=pa.string()),
            }),
        )
        con.register(
            "ct_witness_appearances",
            pa.table({"audience": pa.array([], type=pa.string())}),
        )
        con.register(
            "witness_appearance_decisions",
            pa.table({
                "audience": pa.array([], type=pa.string()),
                "witness_key": pa.array([], type=pa.string()),
                "lda_lobbyist_id": pa.array([], type=pa.string()),
            }),
        )
        out = {}
        for name in (
            "guard:witness-positive-owner-only",
            "guard:witness-positive-is-ratified",
            "guard:witness-publication-ratified-only",
        ):
            sql = rules[name].replace("${object}", "witness_appearance_decisions")
            out[name] = int(con.execute(sql).fetchone()[0])
        return out

    # Unadmitted witness-only person MUST fail all three guards!
    unadmitted = _run_guards(with_admission=False, with_external_anchor=False)
    assert unadmitted["guard:witness-positive-owner-only"] == 1
    assert unadmitted["guard:witness-positive-is-ratified"] == 1
    assert unadmitted["guard:witness-publication-ratified-only"] >= 1

    # Admitted hearing_witness person passes all three guards
    assert _run_guards(with_admission=True, with_external_anchor=False) == {
        "guard:witness-positive-owner-only": 0,
        "guard:witness-positive-is-ratified": 0,
        "guard:witness-publication-ratified-only": 0,
    }
    # Externally-anchored person (e.g. lda_lobbyist / bioguide) passes all three guards
    assert _run_guards(with_admission=False, with_external_anchor=True) == {
        "guard:witness-positive-owner-only": 0,
        "guard:witness-positive-is-ratified": 0,
        "guard:witness-publication-ratified-only": 0,
    }
