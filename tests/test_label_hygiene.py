"""Unit, SQL-parity, and real seed-v42 tests for spicyentities.label_hygiene."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from spicyentities.label_hygiene import (
    audit_release_label_hygiene,
    install_label_hygiene_macros,
    is_dangling_preposition_label,
    is_federal_agency_collision_label,
    is_placeholder_person_name,
    is_poison_org_label,
    normalize_person_first_last,
    strip_person_suffixes,
)

REAL_SEED_V42 = (
    Path.home()
    / "Work"
    / "artifacts"
    / "spicyentities-public-v42-reviewed"
    / "public"
    / "releases"
    / "seed-v42-39c25a2dd540"
)


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("THE HOUSING AUTHORITY OF", True),
        ("NATIONAL COUNCIL OF", True),
        ("Department of", True),
        ("ADA, CITY OF", True),
        ("GIRL SCOUTS OF THE", True),
        ("Center for Biological Diversity", False),
        ("American Farm Bureau Federation", False),
        ("National Transportation Safety Board", False),
        ("", False),
        (None, False),
    ],
)
def test_dangling_preposition_detection(label: str | None, expected: bool) -> None:
    assert is_dangling_preposition_label(label) is expected


@pytest.mark.parametrize(
    ("label", "kind", "expected"),
    [
        ("American College", "alias", True),
        ("The American College", "matching_alias", True),
        ("AMERICAN COLLEGE", "former", True),
        ("American College of Financial Services", "canonical", False),
        ("American College of Obstetricians and Gynecologists", "canonical", False),
        ("THE HOUSING AUTHORITY OF", "canonical", True),
        ("NATIONAL COUNCIL OF", "canonical", True),
        ("Church", "alias", True),
        ("AB", "short", True),
        ("Natural Resources Defense Council", "canonical", False),
    ],
)
def test_poison_org_label_detection(label: str, kind: str, expected: bool) -> None:
    assert is_poison_org_label(label, label_kind=kind) is expected


@pytest.mark.parametrize(
    ("fn", "ln", "expected"),
    [
        ("Robert L.", "Sumwalt III", "robert sumwalt"),
        ("Robert A.", "Dare Jr.", "robert dare"),
        ("Sheryl H.", "Kunickis, Ph.D.", "sheryl kunickis"),
        ("Deborah A. P. Hersman", None, "deborah hersman"),
        ("John", "Doe", None),
        ("Jane", "Doe", None),
        ("Anonymous", "Anonymous", None),
        ("Mary", "Smith", "mary smith"),
        ("A", "B", None),
    ],
)
def test_person_suffix_stripping_and_placeholders(fn: str, ln: str | None, expected: str | None) -> None:
    assert normalize_person_first_last(fn, ln) == expected
    assert strip_person_suffixes("Robert Sumwalt III") == "robert sumwalt"
    assert is_placeholder_person_name("JOHN DOE") is True
    assert is_placeholder_person_name("Deborah Hersman") is False


def test_python_and_duckdb_sql_macros_agree_1_to_1() -> None:
    org_cases = [
        "THE HOUSING AUTHORITY OF",
        "NATIONAL COUNCIL OF",
        "American College",
        "The American College",
        "American College of Financial Services",
        "Center for Biological Diversity",
        "Church",
        "",
        None,
    ]
    person_cases = [
        ("Robert L.", "Sumwalt III"),
        ("John A.", "Cox Jr."),
        ("John", "Doe"),
        ("Wenonah", "Hauter"),
        ("Sheryl", "Kunickis PhD"),
        ("Anonymous", "Citizen"),
    ]
    with duckdb.connect(":memory:") as con:
        install_label_hygiene_macros(con)
        for label in org_cases:
            dangling, poison = con.execute(
                "SELECT se_is_dangling_org_label(?), se_is_poison_org_label(?)",
                [label, label],
            ).fetchone()
            assert dangling is is_dangling_preposition_label(label), label
            assert poison is is_poison_org_label(label, label_kind="canonical"), label

        for fn, ln in person_cases:
            fl = con.execute("SELECT se_clean_person_fl(?, ?)", [fn, ln]).fetchone()[0]
            assert fl == normalize_person_first_last(fn, ln), (fn, ln)


@pytest.mark.parametrize(
    ("label", "org_kind", "expected"),
    [
        ("DEPARTMENT OF THE INTERIOR", "other_organization", True),
        ("DEPARTMENT OF TRANSPORTATION", "state_local_government", True),
        ("FOREST SERVICE", "state_local_government", True),
        ("DEPARTMENT OF THE INTERIOR", "federal_agency", False),
        ("DEPARTMENT OF THE INTERIOR FEDERAL CREDIT UNION", "other_organization", False),
        ("Environmental Protection Agency", "federal_agency", False),
    ],
)
def test_federal_agency_collision_label_detection(label: str, org_kind: str, expected: bool) -> None:
    assert is_federal_agency_collision_label(label, org_kind=org_kind) is expected
    with duckdb.connect(":memory:") as con:
        install_label_hygiene_macros(con)
        sql_val = con.execute(
            "SELECT se_is_federal_agency_collision_label(?, ?)",
            [label, org_kind],
        ).fetchone()[0]
        assert sql_val is expected


@pytest.mark.skipif(not REAL_SEED_V42.is_dir(), reason="Local seed-v42 public release not present")
def test_audit_real_seed_v42_catches_known_poison_labels() -> None:
    summary = audit_release_label_hygiene(REAL_SEED_V42)
    assert summary["organizations"]["dangling_preposition_labels"] > 5000
    assert summary["organizations"]["poison_noncanonical_aliases"] > 0
    assert summary["organizations"]["federal_agency_dba_collisions"] >= 5
    assert summary["people"]["placeholder_people"] >= 2
