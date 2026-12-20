"""A clean name is a candidate. Context and source fields still matter."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.acquisitions.witness_all_public_mint import clean_witness_name_strict
from spicyentities.acquisitions.witness_cleanup_recovery import recover_dirty_witness_name
from spicyentities.acquisitions.witness_public_mint import supported_employers


def _recover(name, position):
    clean = clean_witness_name_strict(name, position=position)
    assert clean.raw_name == name and clean.quarantine_reason == "initial_only_given_name"
    return recover_dirty_witness_name(
        name, position=position, organization=None, source="mods",
        prior_dirty_reason=clean.quarantine_reason, known_givens=frozenset({"charles"}),
    )


@pytest.mark.parametrize(("initials", "surname", "role"), [
    ("JD", "Foster", "Deputy Chief Economist"), ("DC", "Coston", "Vice President for Agriculture"),
])
def test_ambiguous_initials_require_a_role_in_every_spelling(initials, surname, role):
    a, b = initials
    for form in (f"{a}.{b}.", f"{a}. {b}.", f"{a} {b}", f"{a}{b}", f"{a}.{b}"):
        name = f"{form} {surname}"
        assert _recover(name, None) is None
        assert _recover(name, role).canonical_name == name


def test_credentials_and_articles_are_not_person_evidence():
    for form in ("P.E.", "P. E.", "P E", "PE"):
        assert _recover(f"{form} Zimmerman", "Charles R.").canonical_name == "Charles R. Zimmerman"
        assert _recover(f"{form} Zimmerman", "Director") is None
    for name in ("David A Clanton", "David A. Clanton"):
        assert clean_witness_name_strict(name).display_name == name
    for name in ("David a Clanton", "Pretty On Top", "Vien The Nguyen", "U.S. Treasury", "Name Withheld"):
        assert clean_witness_name_strict(name).quarantine_reason


def test_hearing_local_mirrors_do_not_become_global_person_exclusions(tmp_path: Path):
    def listing(key, hearing, speaker, employer=None, position=None, represented=None, superseded=None):
        return dict(witness_key=key, package_id=hearing, name=speaker, organization=employer,
                    position=position, on_behalf_of=represented, superseded_by=superseded)

    rows = [
        listing("1", "a", "Sebago Associates", "Peter R. Orszag", "Inc."),
        listing("2", "a", "Another String", "Peter R. Orszag"),
        listing("3", "b", "Old String", "Peter R. Orszag", superseded="2"),
        listing("4", "c", "Patrick Sweeney", "Western Organization", represented="Eric Barlow"),
        listing("5", "d", "Another Speaker", represented="Eric Barlow"),
        listing("6", "e", "Jane Doe", "Verizon Wireless"),
        listing("7", "f", "John Smith", "Verizon Wireless"),
        listing("8", "g", "Mary-Louise Kurey", "Project Reality"),
        listing("9", "g", "Project Reality", position="Mary-Louise Kurey"),
    ]
    p = tmp_path / "w.parquet"
    pq.write_table(pa.Table.from_pylist(rows), p)
    evidence = supported_employers(p)
    assert evidence.repeated == {"verizon wireless"}
    assert evidence.reversed_listings == {"9"}
    assert clean_witness_name_strict("Project Reality", ct_org_names_lower=evidence.exclusions("9", "Project Reality")).quarantine_reason
    assert not evidence.exclusions("8", "Mary-Louise Kurey").intersection({"project reality"})
    for name in ("Peter R. Orszag", "Eric Barlow"):
        assert clean_witness_name_strict(name, ct_org_names_lower=evidence.repeated).display_name == name
    assert clean_witness_name_strict("Eric Barlow", organization="Prepared statement of").quarantine_reason
    assert clean_witness_name_strict("Verizon Wireless", ct_org_names_lower=evidence.repeated).quarantine_reason


@pytest.mark.parametrize("name,organization", [
    ("J.D. Withheld", "Consulting"), ("J.D. Anonymous", None),
    ("J.D. Foster", "Prepared statement of"), ("J.D. Foster", "Name Withheld"),
])
def test_a_job_title_cannot_overrule_anonymous_or_document_fields(name, organization):
    assert recover_dirty_witness_name(
        name, position="Director", organization=organization, source="mods",
        prior_dirty_reason="initial_only_given_name", known_givens=frozenset(),
    ) is None


def test_employer_record_needs_human_speakers_and_a_local_reversal_stays_local(tmp_path):
    p = tmp_path / "witnesses.parquet"
    orgs = tmp_path / "organizations.parquet"
    rows = [
        ("a", "Consortium for Citizens with Disabilities", None, "Marty Ford"),
        ("b", "Arc of the United States", None, "Marty Ford"),
        ("c", "Co-Steel Raritan Steel Co.", "George Mischenko", None),
        ("d", "Marty Ford", "Director", None),
    ]
    pq.write_table(pa.Table.from_pylist([
        dict(witness_key=k, event_id=k, name=n, position=pos, organization=o) for k, n, pos, o in rows
    ]), p)
    pq.write_table(pa.table({"display_name": ["Marty Ford", "Co-Steel Raritan Steel Co"]}), orgs)
    evidence = supported_employers(p, orgs)
    assert not evidence.repeated and evidence.reversed_listings == {"c"}
    name = rows[2][1]
    assert clean_witness_name_strict(name, ct_org_names_lower=evidence.exclusions("c", name)).quarantine_reason
    assert _recover("T.S. Ellis III", "US District Judge").canonical_name == "T.S. Ellis III"


def test_middle_initial_does_not_override_confidentiality():
    for name, org in (("John A Anonymous", None), ("John A Doe", "Name Withheld")):
        clean = clean_witness_name_strict(name, position="Chief", organization=org)
        assert clean.quarantine_reason == "protected_or_anonymous_witness"
