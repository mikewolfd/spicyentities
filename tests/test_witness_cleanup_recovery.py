"""Unit tests for Wave 5 WITNESS-CLEANUP-RECOVERY (`seed-v38`)."""

from __future__ import annotations

import pytest

from spicyentities.acquisitions.witness_cleanup_recovery import (
    _names_strictly_compatible,
    _pick_surviving_person,
    recover_dirty_witness_name,
)

KNOWN_GIVENS = frozenset({
    "susan", "madeleine", "brian", "mary", "john", "charles", "mark", "glenn", "judith",
    "howard", "jason", "nancy", "julie", "darryl", "kerry", "melinda", "fred", "joseph",
    "james", "bruce", "jerry", "norman", "reynaldo", "richard", "william", "barbara",
    "robert", "michael", "jane", "dan", "steven", "ronald", "andrew", "grace", "thomas",
    "karen", "melvin", "denise", "walter", "robin", "victor", "stacy", "terry", "trevor",
})


@pytest.mark.parametrize(
    ("raw_name", "pos", "org", "source", "reason", "expected_name", "expected_rule"),
    [
        # 1. GPO "Page " prefix (direct & inverted with generational suffix moved to end)
        (
            "Page Ms. Susan Rice",
            "Assistant Secretary for African Affairs",
            "United States Department of State",
            "mods",
            "dirty_document_or_org_heading",
            "Susan Rice",
            "page_prefix_direct",
        ),
        (
            "Page Lane",
            "Brian",
            "Director, U.S. Securities & Exchange Commission",
            "mods",
            "dirty_document_or_org_heading",
            "Brian Lane",
            "page_prefix_inverted",
        ),
        (
            "Page DeStefano",
            "Hon. John Jr.",
            "Mayor, New Haven, Conn.",
            "mods",
            "dirty_document_or_org_heading",
            "John DeStefano Jr",
            "page_prefix_inverted",
        ),
        # 2. GPO broken comma-before-quote & paired LaTeX double-backtick nicknames
        (
            "Walter L. ``Skip Sharp",
            "'' USA",
            "Department of Defense",
            "mods",
            "gpo_quote_title_in_position",
            "Walter L. Sharp",
            "gpo_broken_backtick_nick",
        ),
        (
            "Melvin Alan ``Mel'' Karmazin",
            "CEO",
            "Sirius Satellite Radio",
            "mods",
            "dirty_punctuation_or_multi_person",
            "Melvin Alan Karmazin",
            "gpo_paired_backtick_nick",
        ),
        # 3. Surname-first leading credentials (P.E., F.A.C.H.E., Ch.E., B.S.c.)
        (
            "P.E. Zimmerman",
            "Charles R.",
            "Vice President, Wal-Mart Stores, Inc.",
            "mods",
            "initial_only_given_name",
            "Charles R. Zimmerman",
            "leading_cred_swapped",
        ),
        (
            "B.S.c. Capper",
            "Judith ``Jude'' L.",
            "Assistant Professor of Dairy Science",
            "mods",
            "initial_only_given_name",
            "Judith L. Capper",
            "leading_cred_swapped",
        ),
        # 4. Shifted particle surnames (St. Cyr, Von Zuben) & bare surnames (Gerberding)
        (
            "St. Cyr",
            "Kerry",
            "Executive Director, Canadian Cattlemen's Association",
            "mods",
            "shifted_surname_only_given_in_position",
            "Kerry St. Cyr",
            "shifted_last_first",
        ),
        (
            "Gerberding",
            "Julie Louise",
            "Director, Centers for Disease Control and Prevention",
            "mods",
            "shifted_surname_only_given_in_position",
            "Julie Louise Gerberding",
            "shifted_last_first",
        ),
        # 5. Org: Human Name & Org | Human Name & Org | City | ST, Human Name, Title
        (
            "U.S. Department of Veterans Affairs: Hon. James P. Terry",
            "Chairman",
            "Board of Veterans' Appeals",
            "mods",
            "dirty_punctuation_or_multi_person",
            "James P. Terry",
            "org_colon_human",
        ),
        (
            "U.S. Court of Appeals for Veterans Claims",
            "Hon. Bruce E. Kasold",
            "Judge",
            "mods",
            "shifted_column_person_in_position",
            "Bruce E. Kasold",
            "org_in_name_human_in_pos",
        ),
        (
            "Give an Hour",
            "Bethesda",
            "MD, Barbara Van Dahlen Romberg, Ph.D., Founder",
            "mods",
            "shifted_surname_only_cred_org_given_pos",
            "Barbara Van Dahlen Romberg",
            "mods_org_city_state_human",
        ),
        # 6. Trailing role & Senate Banking spliced role
        (
            "Robert K. Stumberg Professor of Law and Director of Harrison Institute for Public Law",
            "Georgetown University Law Center",
            "",
            "mods",
            "multi_person_name",
            "Robert K. Stumberg",
            "trailing_role_stripped",
        ),
        (
            "Jane CEO Citigroup Fraser",
            "",
            "",
            "senate_page",
            "embedded_role_in_name",
            "Jane Fraser",
            "embedded_role_spliced",
        ),
        (
            "Dan United States Senator Alaska Sullivan",
            "",
            "",
            "senate_page",
            "embedded_role_in_name",
            "Dan Sullivan",
            "embedded_role_spliced",
        ),
        # 7. Legitimate two-initial human names, unblocked human first names, SGML residue
        (
            "O.J. Oleka",
            "Chief Executive Officer",
            "State Financial Officers Foundation",
            "congress_gov",
            "initial_only_given_name",
            "O.J. Oleka",
            "two_initial_given_human",
        ),
        (
            "Grace Shimizu",
            "Director",
            "Japanese Peruvian Oral History Project",
            "mods",
            "forbidden_leading_token",
            "Grace Shimizu",
            "human_first_unblocked",
        ),
        (
            "Karen Kerr<plus-minus>igan",
            "",
            "Small Business Survival Committee",
            "mods",
            "dirty_punctuation_or_multi_person",
            "Karen Kerrigan",
            "sgml_entity_stripped",
        ),
    ],
)
def test_recover_dirty_witness_name_valid_patterns(
    raw_name: str,
    pos: str,
    org: str,
    source: str,
    reason: str,
    expected_name: str,
    expected_rule: str,
) -> None:
    res = recover_dirty_witness_name(
        raw_name,
        position=pos,
        organization=org,
        source=source,
        prior_dirty_reason=reason,
        known_givens=KNOWN_GIVENS,
    )
    assert res is not None, f"expected recovery for {raw_name!r}"
    assert res.canonical_name == expected_name
    assert res.recovery_rule == expected_rule


@pytest.mark.parametrize(
    ("raw_name", "pos", "org", "source", "reason"),
    [
        ("Page Hearing held on June 8", "2000", "", "mods", "dirty_document_or_org_heading"),
        ("Integrated ECO -ECO<INF>2</INF> Installation Chart", "", "", "mods", "dirty_punctuation_or_multi_person"),
        ("Native American Treaty between the United States and the Dwamish", "Suquamish", "et al", "mods", "multi_person_name"),
        ("Harvard Health Policy Review article", "Internet address to", "", "mods", "dirty_document_or_org_heading"),
        ("U.S. Department of State", "", "", "mods", "initial_only_given_name"),
        ("Identity Protected", "Anonymous", "", "mods", "protected_or_anonymous_witness"),
    ],
)
def test_recover_dirty_witness_name_rejects_non_people(
    raw_name: str, pos: str, org: str, source: str, reason: str
) -> None:
    res = recover_dirty_witness_name(
        raw_name,
        position=pos,
        organization=org,
        source=source,
        prior_dirty_reason=reason,
        known_givens=KNOWN_GIVENS,
    )
    assert res is None


def test_names_strictly_compatible_handles_inversions_and_two_initials() -> None:
    assert _names_strictly_compatible("C. Fred Bergsten", "Fred C. Bergsten")
    assert _names_strictly_compatible("B.J. Penn", "B. J. Penn")
    assert _names_strictly_compatible("William Cherrier", "Bill Cherrier")
    assert not _names_strictly_compatible("B.J. Penn", "J.B. Penn")
    assert not _names_strictly_compatible("James Williams Jr.", "James Williams Sr.")


def test_pick_surviving_person_prefers_authoritative_anchor_then_id_count() -> None:
    people = {
        "person:1111111111111111": {"anchor": ("ct_witness_appearance", "wk1"), "identifiers": [("ct_witness_appearance", "wk1")] * 5},
        "person:2222222222222222": {"anchor": ("senate_nomination", "pn1"), "identifiers": [("senate_nomination", "pn1")]},
        "person:3333333333333333": {"anchor": ("lda_lobbyist", "123"), "identifiers": [("lda_lobbyist", "123")] * 10},
    }
    assert _pick_surviving_person(list(people), people) == "person:2222222222222222"
