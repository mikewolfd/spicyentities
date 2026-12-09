"""Unit tests for Wave 6 WITNESS-FULL-CONSOLIDATION (seed-v39) matching, recovery, and safety invariants."""

from __future__ import annotations

import spicy_docs_persons as sdp

from spicyentities.acquisitions.witness_full_consolidation import (
    extract_ctx_signals,
    names_compatible_pn,
    recover_v39_dirty_witness_name,
)

_GIVENS = frozenset({
    "mark", "tracy", "john", "jason", "robert", "katherine", "jonathan", "darryl",
    "bill", "kay", "nguyen", "david", "brian", "tammy", "michael", "paul", "anthony",
    "joseph", "william", "richard", "christopher", "tim", "timothy", "stephen",
})


def test_recover_v39_dirty_witness_name_positive_patterns() -> None:
    # 1. HTML entity decoded
    r1 = recover_v39_dirty_witness_name("Tracy Beth H&oslash;eg", position="Physician", organization="", known_givens=_GIVENS)
    assert r1 is not None
    assert r1.canonical_name == "Tracy Beth Høeg"
    assert r1.recovery_rule == "html_entity_decoded"

    # 2. Nomination "to be ..." tail stripped cleanly (including "Nominated" prefix before "to be")
    r2 = recover_v39_dirty_witness_name(
        "Paul Nakasone to be Director of the National Security Agency",
        position="",
        organization="",
        known_givens=_GIVENS,
    )
    assert r2 is not None
    assert r2.canonical_name == "Paul Nakasone"
    assert r2.recovery_rule == "to_be_nomination"

    r2b = recover_v39_dirty_witness_name(
        "Michael Mulvaney Nominated to be Director of the Office of Management and Budget",
        position="",
        organization="",
        known_givens=_GIVENS,
    )
    assert r2b is not None
    assert r2b.canonical_name == "Michael Mulvaney"

    # 3. Semicolon accompanied-by tail stripped
    r3 = recover_v39_dirty_witness_name(
        "John Sopko; Accompanied by Jane Doe",
        position="Special Inspector General",
        organization="",
        known_givens=_GIVENS,
    )
    assert r3 is not None
    assert r3.canonical_name == "John Sopko"
    assert r3.recovery_rule == "semicolon_tail_stripped"

    # 4. Split "First M." in name + Surname in position
    r4 = recover_v39_dirty_witness_name("Mark A.", position="Morgan", organization="CBP", known_givens=_GIVENS)
    assert r4 is not None
    assert r4.canonical_name == "Mark A. Morgan"
    assert r4.recovery_rule == "split_mi_surname_in_pos"

    # 5. Embedded role spliced & trailing bare role stripped
    r5 = recover_v39_dirty_witness_name(
        "Jason Senior Fellow Delisle", position="", organization="", known_givens=_GIVENS
    )
    assert r5 is not None
    assert r5.canonical_name == "Jason Delisle"
    assert r5.recovery_rule == "embedded_role_spliced"

    r6 = recover_v39_dirty_witness_name("John F. Kelly Secretary", position="", organization="", known_givens=_GIVENS)
    assert r6 is not None
    assert r6.canonical_name == "John F. Kelly"
    assert r6.recovery_rule == "trailing_role_fullname"

    # 6. Clean 2-word inverted surname in name + given in position
    r7 = recover_v39_dirty_witness_name(
        "Windy Boy", position="Jonathan", organization="Chippewa Cree Tribe", known_givens=_GIVENS
    )
    assert r7 is not None
    assert r7.canonical_name == "Jonathan Windy Boy"
    assert r7.recovery_rule == "two_word_surname_inverted"

    # 7. Organization in name + human name in position
    r8 = recover_v39_dirty_witness_name("H&R Block", position="Mark A. Ernst", organization="", known_givens=_GIVENS)
    assert r8 is not None
    assert r8.canonical_name == "Mark A. Ernst"
    assert r8.recovery_rule == "org_in_name_human_in_pos"


def test_recover_v39_dirty_witness_name_rejects_non_humans_and_trailing_initials() -> None:
    # Rejects trailing single-letter middle initial as surname ("Brian M.")
    assert recover_v39_dirty_witness_name("Acme Corp", position="Brian M.", organization="", known_givens=_GIVENS) is None
    # Rejects Morgan Stanley firm name
    assert recover_v39_dirty_witness_name("Morgan Stanley Vice President", position="", organization="", known_givens=_GIVENS) is None
    # Rejects topic / organization non-human strings
    assert recover_v39_dirty_witness_name("Senate Resolution", position="Paul Policy", organization="", known_givens=_GIVENS) is None
    assert recover_v39_dirty_witness_name("Department of Defense", position="Written Statement", organization="", known_givens=_GIVENS) is None


def test_names_compatible_pn_prevents_collisions_and_inversions() -> None:
    # Nickname equivalence works
    assert names_compatible_pn(
        sdp.normalize_person_name("William H. Webster"),
        sdp.normalize_person_name("Bill Webster"),
    )
    # Conflicting middle initial rejected
    assert not names_compatible_pn(
        sdp.normalize_person_name("John A. Smith"),
        sdp.normalize_person_name("John B. Smith"),
    )
    # Conflicting generational suffix rejected (father vs son)
    assert not names_compatible_pn(
        sdp.normalize_person_name("James Williams Sr."),
        sdp.normalize_person_name("James Williams Jr."),
    )
    # Initial inversion (B.J. vs J.B.) rejected
    assert not names_compatible_pn(
        sdp.normalize_person_name("B.J. Penn"),
        sdp.normalize_person_name("J.B. Penn"),
    )


def test_extract_ctx_signals_recognizes_federal_agencies_and_orgs() -> None:
    dtoks, tags, core_orgs, compact_orgs = extract_ctx_signals(
        ["Special Inspector General for Afghanistan Reconstruction"],
        ["Brookings Institution"],
    )
    assert "sigar" in tags or "afghanistan" in dtoks
    assert "brookings institution" in core_orgs or "brookingsinstitution" in compact_orgs
