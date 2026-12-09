"""Unit and synthetic end-to-end tests for Wave 4 WITNESS-ALL-PUBLIC-MINT (seed-v37)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.acquisitions.witness_all_public_mint import (
    ACTOR,
    CATEGORY_AMBIGUOUS_TARGET,
    CATEGORY_DIRTY_EXCLUDED,
    METHOD_DEDUPE,
    METHOD_LINK_EXISTING,
    METHOD_MINT,
    TIER_4_DEDUPED_WITNESS,
    TIER_4_SINGLE_HEARING_WITNESS,
    build_witness_all_public_mint_bundle,
    build_witness_all_public_mint_landing,
    clean_witness_name_strict,
    load_witness_all_public_mint_bundle,
    normalize_city_state,
)
from spicyentities.acquisitions.witness_bio_expansion import assert_zero_bio_pii


def test_normalize_city_state_strict() -> None:
    assert normalize_city_state("Menlo Park, California") == "menlo park, ca"
    assert normalize_city_state("Washington, D.C.") == "washington, dc"
    assert normalize_city_state("Austin, TX") == "austin, tx"
    # Blank city or invalid state must return empty string!
    assert normalize_city_state(", IA") == ""
    assert normalize_city_state("IA") == ""
    assert normalize_city_state("A, TX") == ""
    assert normalize_city_state("London, UK") == ""


def test_clean_witness_name_strict_preserves_humans_and_rejects_orgs_and_shifts() -> None:
    # Genuine human names (including accents, nobiliary particles, trailing credentials, real surnames)
    valid_cases = [
        ("Stéphane Bancel", "CEO", "Moderna, Inc.", "Stéphane Bancel"),
        ("Christine Hà", "Owner and Chef", None, "Christine Hà"),
        ("Cristina Muñiz de la Peña", "Director", "Center for Child Health", "Cristina Muñiz de la Peña"),
        ("Allan Coukell, BScPharm", "SVP", "Civica", "Allan Coukell"),
        ("Ron Barber, Former Member of Congress (HR 250)", "President", "Memorial Foundation", "Ron Barber"),
        ("James Patrick Gelfand Mr.", "SVP", "ERIC", "James Patrick Gelfand"),
        ("Jerilyn Church", "CEO", "Tribal Health Board", "Jerilyn Church"),
        ("Roosevelt Council", "General Manager", "City of Atlanta", "Roosevelt Council"),
        ("Rebecca M. Blank", "Dean", "University of Michigan", "Rebecca M. Blank"),
        ("David G. Guest", "Director", "Earthjustice", "David G. Guest"),
        ("Mark Judge", "Patient Advocate", "Pittsburgh, PA", "Mark Judge"),
        ("Wally Bishop", "General Manager", "Water District", "Wally Bishop"),
        ("Tammy Ma", "Program Leader", "LLNL", "Tammy Ma"),
        ("Jessica Davis Ba", "Career Member", None, "Jessica Davis Ba"),
        ("J. Clay Sell", "CEO", "X-energy", "J. Clay Sell"),
        ("DJ Patil", "Advisor", "Venrock", "DJ Patil"),
        ("Jason Hartman", "Mr. Jason Hartman", "Kansas Forest Service", "Jason Hartman"),
        ("John S. Baker Jr.", "Dr. Dale E. Bennett Professor of Law", "LSU Law Center", "John S. Baker Jr"),
        ("James G. Elliott", "Silver Spring", "MD", "James G. Elliott"),
    ]
    for raw, pos, org, expected in valid_cases:
        cl = clean_witness_name_strict(raw, position=pos, organization=org)
        assert cl.quarantine_reason is None, f"Unexpectedly rejected {raw!r}: {cl.quarantine_reason}"
        assert cl.display_name == expected

    # Dirty / org-as-person / shifted-column / placeholder / initial-only names MUST be rejected!
    rejected_cases = [
        ("Federal Reserve System", "Alan Greenspan", "Chairman, Board of Governors"),
        ("Internal Revenue Serivce", "Hon. Charles O. Rossotti", "Commissioner"),
        ("Aetna U.S. Healthcare", "Sandra Harmon-Weiss", "M.D"),
        ("Republic of Uganda", "Hon. Amama Mbabazi", "Minister of State"),
        ("Zero to Three", "Hon. Constance Cohen", "Associate Juvenile Judge"),
        ("Give an Hour", "Bethesda", "MD, Barbara Van Dahlen Romberg"),
        ("Submitted by Mr. Markey", "The Power of Green", "New York Times"),
        ("Are Alternative Financial Products Serving Consumers?", None, None),
        ("Retired Akaka", "Daniel K.", None),
        ("Esq. O'Brien", "William CEO", None),
        ("Welcome Panel Millenbah", "Kelly", "Ph.D."),
        ("US Geological Survey", "US Department of Interior", None),
        ("CA Rafael", "Independent Journal", "March 9, 2007"),
        ("O.J. Oleka", "President", "AICCU"),
        ("J. Smith", "Director", "Acme"),
        ("TBA", None, None),
        ("To Be Announced", None, None),
        ("Former North Korean High-Ranking Government Official", "Identity Protected", None),
        ("Niesha M. Wolfe CPA Firm", "Niesha M. Wolfe", None),
        ("Uhl Uhl", "Mr. Arthur", "Law Firm"),
        ("Stroul Ms. Dana", "Co-Chair", "Syria Study Group"),
        ("Lonnie Dr. King", "Dean", "Michigan State University"),
        ("Maryland Baltimore", "Hon. Martin O'Malley", "Mayor"),
        ("New York", "Town of Mina", "Hon. Rebecca N. Brumagin"),
        ("Kathleen Kerr Supportkids.com", None, None),
        ("Examining Minnesota’s Transit Priorities", None, None),
        ("Bank Secrecy Act Enforcement", None, None),
        ("Export-Import Bank Reauthorization", None, None),
        ("PhD Shierholz", "Heidi President Economic Policy Institute", None),
        ("PH.D. Holtz-Eakin", "Douglas President American Action Forum", None),
        ("Richard Secretary-Treasurer AFL-CIO Trumka", None, None),
        ("John F. Kelly Secretary", "U.S. Department of Homeland Security Testimony", None),
        ("Hancock Hon. Mike", "President", "AASHTO"),
        ("U.S. Secret Service", "Robert Bond", "Deputy Special Agent in Charge"),
        ("Sierra Club", "The best selling car in America could get", None),
        ("Enforcement Activities", "'' September 2006", None),
        ("Bohemia Manor High School", "represented by Sarah Lucs-Haji and Charlotte Sanford-Crane", "Chesapeake City, MD"),
        ("Doctors Fauci", "Redfield", "Giroir, and Hahn"),
    ]
    for raw, pos, org in rejected_cases:
        cl = clean_witness_name_strict(raw, position=pos, organization=org)
        assert cl.quarantine_reason is not None, f"Failed to reject dirty witness {raw!r} -> {cl.display_name!r}"

    # Verify first-name frequency inversion catches double-surname splits & zero-keyword org-as-name rows
    common = frozenset({"alvin", "sarah", "teresa", "steven"})
    freq = {"alvin": 20, "sarah": 500, "teresa": 100, "steven": 400}
    for raw, pos, org in (
        ("Windy Boy", "Alvin", "Sr., Chairman, Chippewa Cree Tribe"),
        ("Rosen Wartell", "Sarah President Urban Institute", None),
        ("Heinz Family Philanthropies", "Teresa Heinz", None),
        ("Nature Conservancy", "Steven J. McCormick", None),
    ):
        cl = clean_witness_name_strict(raw, position=pos, organization=org, common_first_names=common, first_name_freq=freq)
        assert cl.quarantine_reason is not None, f"Failed to reject shifted row {raw!r}"


def test_synthetic_end_to_end_wapm_build_and_landing(tmp_path: Path) -> None:
    """Synthetic end-to-end test covering Pass 1, Pass 2 (Louvain/Leiden), Pass 3 singletons,
    quarantine + bd30b46eef994185 exclusion, skip_nulls=False clamping, and hard zero-PII enforcement."""
    tables_dir = tmp_path / "cat" / "data" / "tables"
    (tables_dir / "linked").mkdir(parents=True)
    (tables_dir / "source").mkdir(parents=True)

    pq.write_table(
        pa.table({
            "person_id": [
                "person:0000000000000001",
                "person:0000000000000002",
                "person:0000000000000003",
                "person:0000000000000004",
            ],
            "canonical_name": ["Alice Alpha", "Bob Beta", "Ambiguous Jones", "Ambiguous Jones"],
            "primary_role": ["hearing_witness", "lobbyist", "hearing_witness", "hearing_witness"],
            "status": ["active", "active", "active", "active"],
            "audience": ["publishable", "publishable", "publishable", "publishable"],
        }),
        tables_dir / "linked" / "people.parquet",
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["person", "person", "person", "person"],
            "person_id": [
                "person:0000000000000001",
                "person:0000000000000002",
                "person:0000000000000003",
                "person:0000000000000004",
            ],
            "org_id": pa.array([None, None, None, None], type=pa.string()),
            "source_system": ["ct_witness_appearance", "lda_lobbyist", "ct_witness_appearance", "ct_witness_appearance"],
            "source_identifier": ["aaaa000000000001", "99001", "cccc000000000001", "cccc000000000002"],
            "is_primary": [True, True, True, True],
        }),
        tables_dir / "linked" / "entity-identifiers.parquet",
    )
    pq.write_table(
        pa.table({"org_id": pa.array([], type=pa.string()), "canonical_name": pa.array([], type=pa.string())}),
        tables_dir / "linked" / "organizations.parquet",
    )
    pq.write_table(
        pa.table({
            "subject_system": ["lda_lobbyist"],
            "subject_identifier": ["99001"],
            "relationship_type": ["lobbyist_at"],
            "object_system": ["org_mention"],
            "object_identifier": ["m1"],
            "role_detail": pa.array([None], type=pa.string()),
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
    # Quarantine hold on qqqq000000000009 + WBE held ambiguous target bd30b46eef994185
    pq.write_table(
        pa.table({
            "category": ["identity-review-quarantine", "witness-bio-expansion-ambiguous-target"],
            "disposition": ["held", "held"],
            "ruling": ["owner-witness-quarantine-held", "witness-bio-expansion-ambiguous-target"],
            "left_source_system": ["ct_witness_appearance", "ct_witness_appearance"],
            "left_source_identifier": ["qqqq000000000009", "bd30b46eef994185"],
            "right_source_system": ["lda_lobbyist", None],
            "right_source_identifier": ["88888", None],
        }),
        tables_dir / "linked" / "review-queue.parquet",
    )

    ct_dir = tmp_path / "ct_raw"
    ct_dir.mkdir()
    wk_rows = [
        # Existing v36 witness Alice Alpha
        ("aaaa000000000001", "Alice Alpha", "Civic Policy Lab", "Director", None, None, None, None, "pk1", 101, None, None, date(2022, 5, 1)),
        # Pass 1 -> Alice Alpha via exact non-mega org
        ("aaaa000000000002", "Alice A. Alpha", "Civic Policy Lab", "Senior Fellow", None, None, None, None, "pk1", 102, None, None, date(2024, 6, 1)),
        # Pass 1 -> Bob Beta via LDA org
        ("bbbb000000000001", "Bob Beta", "Quantum Robotics Institute", "Partner", None, None, None, None, "pk2", 103, None, None, date(2025, 1, 10)),
        # Two existing Ambiguous Jones in v36 at same org -> Pass 1 must HOLD new appearance!
        ("cccc000000000001", "Ambiguous Jones", "Acme Photonics", "Engineer", None, None, None, None, "pk3a", 104, None, None, date(2020, 1, 1)),
        ("cccc000000000002", "Ambiguous Jones", "Acme Photonics", "Engineer", None, None, None, None, "pk3b", 105, None, None, date(2021, 1, 1)),
        ("cccc000000000003", "Ambiguous Jones", "Acme Photonics", "Engineer", None, None, None, None, "pk3c", 106, None, None, date(2022, 1, 1)),
        # Pass 2 dedupe cluster: Dana Delta via bio city_state + >=2 career_years (2027 date tests as_of clamp!)
        ("dddd000000000001", "Dana Delta", "Solar Grid Corp", "VP", None, None, None, None, "pk4", 107, None, None, date(2024, 3, 1)),
        ("dddd000000000002", "Dana M. Delta", "NextGen Storage", "VP", None, None, None, None, "pk4b", 108, None, None, date(2027, 4, 1)),
        # Pass 2 geo-only non-merge: two different John Smiths in San Francisco, California at different companies MUST NOT merge!
        ("eeee000000000001", "John Smith", "Bayview Bakery, San Francisco, California", "Owner", None, None, None, None, "pk5a", 109, None, None, date(2022, 1, 1)),
        ("eeee000000000002", "John Smith", "Golden Gate Welding, San Francisco, California", "Owner", None, None, None, None, "pk5b", 110, None, None, date(2023, 1, 1)),
        # Pass 3 clean singleton witness
        ("ffff000000000001", "Elena Epsilon", "BioForge Labs", "CEO", None, None, None, None, "pk6", 111, None, None, date(2025, 5, 1)),
        # Dirty org-as-person witness -> MUST be excluded into held_candidates!
        ("1111000000000001", "Federal Reserve System", "Board of Governors", "Alan Greenspan", None, None, None, None, "pk7", 112, None, None, date(2020, 1, 1)),
        # Open quarantine hold & held ambiguous target -> MUST be completely excluded!
        ("qqqq000000000009", "Quincy Quarantine", "Hold Org", "Chair", None, None, None, None, "pk9", 113, None, None, date(2024, 1, 1)),
        ("bd30b46eef994185", "Held Ambiguous", "Hold Org", "Chair", None, None, None, None, "pk10", 114, None, None, date(2024, 1, 1)),
    ]
    pq.write_table(
        pa.table({
            "witness_key": [r[0] for r in wk_rows],
            "name": [r[1] for r in wk_rows],
            "organization": [r[2] for r in wk_rows],
            "position": [r[3] for r in wk_rows],
            "on_behalf_of": pa.array([None] * len(wk_rows), type=pa.string()),
            "location": pa.array([None] * len(wk_rows), type=pa.string()),
            "witness_type": pa.array([r[4] for r in wk_rows], type=pa.string()),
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
            "person_key": [r[8] for r in wk_rows],
            "name": [r[1] for r in wk_rows],
            "first_seen_date": pa.array([date(2020, 1, 1)] * len(wk_rows), type=pa.date32()),
            "last_seen_date": pa.array([date(2025, 1, 1)] * len(wk_rows), type=pa.date32()),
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
            "field": pa.array([], type=pa.string()),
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

    # Bio signals with real 64-hex HMACs that MUST NEVER leak!
    secret_hmac = "9" * 64
    signals_path = tmp_path / "internal_dedupe_signals.parquet"
    pq.write_table(
        pa.table({
            "witness_key": ["dddd000000000001", "dddd000000000002"],
            "work_city_states": [["Boise, ID"], ["Boise, Idaho"]],
            "career_years": pa.array([[2012, 2016, 2020], [2012, 2016, 2024]], type=pa.list_(pa.int32())),
            "email_hmacs": [[secret_hmac], [secret_hmac]],
            "phone_hmacs": [[], []],
            "address_hmacs": [[], []],
        }),
        signals_path,
    )

    out_dir = tmp_path / "WITNESS-ALL-PUBLIC-MINT"
    bundle, receipts = build_witness_all_public_mint_bundle(
        catalog_dir=tmp_path / "cat",
        ct_raw_dir=ct_dir,
        signals_path=signals_path,
        output_dir=out_dir,
        verify_ct_pins=False,
    )

    # Pass 1: Alice Alpha (ct~ct) + Bob Beta (ct~lda_lobbyist); Ambiguous Jones held!
    assert bundle.existing_links.num_rows == 2
    p1_wks = set(bundle.existing_links["witness_key"].to_pylist())
    assert p1_wks == {"aaaa000000000002", "bbbb000000000001"}

    # Pass 2 & Pass 3: Dana Delta (cluster of 2) + 2 distinct John Smiths (NOT merged!) + Elena Epsilon = 4 minted people
    assert bundle.mint_people.num_rows == 4
    tiers = dict(zip(bundle.mint_people["anchor_identifier"].to_pylist(), bundle.mint_people["admission_tier"].to_pylist()))
    assert tiers == {
        "dddd000000000001": TIER_4_DEDUPED_WITNESS,
        "eeee000000000001": TIER_4_SINGLE_HEARING_WITNESS,
        "eeee000000000002": TIER_4_SINGLE_HEARING_WITNESS,
        "ffff000000000001": TIER_4_SINGLE_HEARING_WITNESS,
    }
    assert bundle.dedupe_links.num_rows == 1
    assert bundle.dedupe_links["method_version"].to_pylist() == [METHOD_DEDUPE]
    assert bundle.mint_admissions.num_rows == 4
    assert set(bundle.mint_admissions["actor"].to_pylist()) == {ACTOR}
    assert set(bundle.mint_admissions["method_version"].to_pylist()) == {METHOD_MINT}

    # Verify excluded & held records
    all_emitted_wks = p1_wks | set(bundle.mint_memberships["source_identifier"].to_pylist())
    assert "qqqq000000000009" not in all_emitted_wks
    assert "bd30b46eef994185" not in all_emitted_wks
    assert "1111000000000001" not in all_emitted_wks
    assert "cccc000000000003" not in all_emitted_wks
    held_cats = set(bundle.held_candidates["category"].to_pylist())
    assert {CATEGORY_DIRTY_EXCLUDED, CATEGORY_AMBIGUOUS_TARGET} <= held_cats

    # Reload via digest-verifying loader & test landing + skip_nulls=False as_of clamping
    reloaded = load_witness_all_public_mint_bundle(out_dir, verify_receipts=True)
    assert reloaded is not None and reloaded.mint_people.num_rows == 4
    landing = build_witness_all_public_mint_landing(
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
        reserved_witness_keys={"aaaa000000000001", "qqqq000000000009", "bd30b46eef994185"},
        as_of=date(2026, 11, 22),
    )
    assert len(landing.link_identifiers) == 2
    assert len(landing.link_judgements) == 2
    assert all(j["method"] == METHOD_LINK_EXISTING for j in landing.link_judgements)
    assert landing.people_landing.entities.num_rows == 4
    assert landing.admissions.num_rows == 4
    assert len(landing.mint_judgements) == 1
    vf_by_wk = dict(
        zip(
            landing.people_landing.identifiers["source_identifier"].to_pylist(),
            landing.people_landing.identifiers["valid_from"].to_pylist(),
        )
    )
    assert vf_by_wk["dddd000000000002"] == date(2026, 11, 22)
    assert vf_by_wk["dddd000000000001"] == date(2024, 3, 1)

    # Hard ZERO-PII check across EVERY output file + RECEIPTS.json!
    for pfile in sorted(out_dir.rglob("*.parquet")):
        assert_zero_bio_pii({pfile.name: pq.read_table(pfile)}, forbidden_hmacs={secret_hmac})
    assert_zero_bio_pii({}, forbidden_hmacs={secret_hmac}, json_blobs={"RECEIPTS.json": (out_dir / "RECEIPTS.json").read_text()})
    assert receipts["zero_pii_verified"] is True
