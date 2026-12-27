"""End dates for Senate-confirmed appointments, read from the nominations that filled the same office."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.acquisitions.nominations import (
    NOM_APPOINTED_METHOD,
    end_base_appointments,
    is_confirmed_nomination,
    parse_nomination_description,
)
from spicyentities.acquisitions.succession import (
    SUCCESSION_METHOD,
    AppointmentEnd,
    appointment_ends,
    judge_service_ends,
    office_of,
    parse_predecessor,
)
from spicyentities.connectors.ferc_561_fed_boards import FERC_FED_FVRA_METHOD_VERSION

CONFIRMED = "Confirmed by the Senate by Voice Vote."
RETURNED = "Returned to the President."


def _row(nid: str, description: str, received: date, acted: date, action: str = CONFIRMED,
         person: str | None = None, office: str = "agency") -> dict[str, Any]:
    parsed = parse_nomination_description(description)
    assert parsed is not None
    return {
        "nomination_id": nid, "received_date": received, "latest_action_date": acted,
        "is_confirmed": is_confirmed_nomination(action), "nominee_name_clean": parsed.nominee_name_clean,
        "role_text": parsed.role_text, "vice_predecessor_raw": parsed.vice_predecessor_raw,
        "cluster_anchor_nomination_id": person or nid,
        "office_object_system": "federal_agencies", "office_object_identifier": office,
    }


WRAY = _row(
    "115-pn-715",
    "Christopher A. Wray, of Georgia, to be Director of the Federal Bureau of Investigation for a term of ten years, "
    "vice James B. Comey, Jr.",
    date(2017, 6, 26), date(2017, 8, 1),
)
PATEL = "Kashyap Patel, of Nevada, to be Director of the Federal Bureau of Investigation for a term of ten years"


@pytest.mark.parametrize(
    ("raw", "last", "suffix", "circumstance"),
    [
        ("Christopher A. Wray, resigned", "wray", "", "resigned"),
        ("James B. Comey, Jr.", "comey", "jr", ""),
        ("Robert O. Blake, Jr., resigned", "blake", "jr", "resigned"),
        ("George Caram Steeh III, retired", "steeh", "iii", "retired"),
        ("Jane Doe, term expired", "doe", "", "term expired"),
        ("Jane Doe resigned", "doe", "", "resigned"),
        ("Jane Doe, to which position she was appointed during the last recess of the Senate", "doe", "",
         "to which position she was appointed during the last recess of the Senate"),
    ],
)
def test_predecessor_name_and_circumstance(raw: str, last: str, suffix: str, circumstance: str) -> None:
    parsed = parse_predecessor(raw)
    assert parsed is not None
    name, found = parsed
    assert (name.last, name.suffix, found) == (last, suffix, circumstance)


@pytest.mark.parametrize("raw", [None, "", " , ", "Doe, resigned"])
def test_an_unusable_predecessor_is_ignored(raw: str | None) -> None:
    assert parse_predecessor(raw) is None


def test_office_drops_the_term_and_concurrent_posts() -> None:
    assert office_of("Director of the Federal Bureau of Investigation for a term of ten years") == (
        "director of the federal bureau of investigation"
    )
    assert office_of("Ambassador to New Zealand, and to serve concurrently as Ambassador to Samoa") == (
        "ambassador to new zealand"
    )


@pytest.mark.parametrize(
    ("one", "other"),
    [
        ("an Assistant Administrator of the Environmental Protection Agency",
         "Assistant Administrator of the Environmental Protection Agency"),
        ("Chief of Protocol, and to have the rank of Ambassador during her tenure of service",
         "Chief of Protocol, and to have the rank of Ambassador during his tenure of service"),
    ],
)
def test_wording_that_does_not_name_a_different_office(one: str, other: str) -> None:
    assert office_of(one) == office_of(other)


def test_an_article_marks_an_office_several_people_hold() -> None:
    assert appointment_ends([
        _row("109-pn-1", "Ann Able, of Ohio, to be Deputy Administrator of the Agency.", date(2005, 1, 5), date(2005, 6, 1)),
        _row("111-pn-1", "Bo Baker, of Ohio, to be a Deputy Administrator of the Agency.", date(2009, 1, 7), date(2009, 6, 1)),
    ]) == {}


def test_a_departed_predecessor_ends_when_the_nomination_arrives_even_if_it_fails() -> None:
    later = _row("119-pn-12-1", PATEL + ", vice Christopher A. Wray, resigned.",
                 date(2025, 1, 20), date(2025, 2, 20), RETURNED)
    assert appointment_ends([WRAY, later]) == {
        "115-pn-715": AppointmentEnd(date(2025, 1, 20), "named-departed", "119-pn-12-1")
    }


def test_a_predecessor_who_may_be_holding_over_ends_only_with_a_confirmed_successor() -> None:
    text = PATEL + ", vice Christopher A. Wray, term expired."
    failed = _row("119-pn-1", text, date(2025, 1, 20), date(2025, 2, 20), RETURNED)
    confirmed = _row("119-pn-2", text, date(2025, 3, 1), date(2025, 4, 1))
    assert appointment_ends([WRAY, failed]) == {}
    assert appointment_ends([WRAY, failed, confirmed]) == {
        "115-pn-715": AppointmentEnd(date(2025, 4, 1), "named-replaced", "119-pn-2")
    }


def test_the_next_holder_ends_an_office_for_one_but_not_a_seat_on_a_board() -> None:
    assert appointment_ends([WRAY, _row("119-pn-2", PATEL + ".", date(2025, 3, 1), date(2025, 4, 1))]) == {
        "115-pn-715": AppointmentEnd(date(2025, 4, 1), "next-holder", "119-pn-2")
    }
    seat = "to be a Member of the National Labor Relations Board for the term of five years."
    assert appointment_ends([
        _row("113-pn-1", f"Ann Able, of Ohio, {seat}", date(2013, 1, 3), date(2013, 6, 1)),
        _row("115-pn-2", f"Bo Baker, of Ohio, {seat}", date(2017, 1, 3), date(2017, 6, 1)),
    ]) == {}


def test_reappointment_does_not_end_an_appointment() -> None:
    again = _row("119-pn-3", "Christopher Wray, of Georgia, to be Director of the Federal Bureau of Investigation. "
                 "(Reappointment)", date(2027, 6, 1), date(2027, 8, 1), person="115-pn-715")
    assert appointment_ends([WRAY, again]) == {}


def test_a_member_who_moved_seats_keeps_the_new_term() -> None:
    seat = "to be a Member of the National Labor Relations Board for the term of five years"
    rows = [
        _row("113-pn-1", f"Ann Able, of Ohio, {seat}.", date(2013, 1, 3), date(2013, 6, 1), person="p"),
        _row("115-pn-1", f"Ann Able, of Ohio, {seat}, vice Cy Cole, resigned.", date(2018, 1, 3), date(2018, 6, 1),
             person="p"),
        _row("115-pn-9", f"Bo Baker, of Ohio, {seat}, vice Ann Able, term expired.",
             date(2018, 9, 1), date(2018, 12, 1)),
    ]
    assert set(appointment_ends(rows)) == {"113-pn-1"}


def test_different_offices_people_and_agencies_never_match() -> None:
    deputy = _row("119-pn-4", "Dan Bongino, of Florida, to be Deputy Director of the Federal Bureau of Investigation, "
                  "vice Christopher A. Wray, resigned.", date(2025, 3, 1), date(2025, 4, 1))
    namesake = _row("119-pn-5", "Kashyap Patel, of Nevada, to be a Director of Something, vice Charles Wray, resigned.",
                    date(2025, 3, 1), date(2025, 4, 1))
    elsewhere = _row("119-pn-6", PATEL + ", vice Christopher A. Wray, resigned.",
                     date(2025, 3, 1), date(2025, 4, 1), office="another-agency")
    assert appointment_ends([WRAY, deputy, namesake, elsewhere]) == {}


def test_two_holders_of_one_name_are_left_open() -> None:
    seat = "to be a Member of the National Labor Relations Board"
    assert appointment_ends([
        _row("108-pn-1", f"John Smith, of Ohio, {seat}.", date(2003, 1, 7), date(2003, 6, 1)),
        _row("110-pn-1", f"John Smith, of Iowa, {seat}.", date(2007, 1, 7), date(2007, 6, 1)),
        _row("112-pn-1", f"Bo Baker, of Ohio, {seat}, vice John Smith, resigned.", date(2011, 1, 7), date(2011, 6, 1)),
    ]) == {}


@pytest.mark.parametrize(("how", "ended"), [("retired", False), ("deceased", True), ("elevated", True)])
def test_a_retired_judge_may_still_serve(how: str, ended: bool) -> None:
    seat = "to be United States District Judge for the Eastern District of Michigan"
    rows = [
        _row("108-pn-1", f"Nancy G. Edmunds, of Michigan, {seat}.", date(2003, 1, 7), date(2003, 6, 1)),
        _row("113-pn-1201", f"Judith Ellen Levy, of Michigan, {seat}, vice Nancy G. Edmunds, {how}.",
             date(2014, 1, 6), date(2014, 3, 12)),
    ]
    assert bool(appointment_ends(rows)) is ended


def test_judges_follow_their_service_record() -> None:
    confirmed = date(2010, 3, 1)
    services = [
        ("1", "ca9", date(2010, 3, 5), date(2020, 1, 2)),
        ("1", "scotus", date(2021, 3, 5), None),
        ("2", "txsd", date(2010, 4, 1), None),
        ("3", "kyed", date(2010, 4, 1), date(2015, 1, 1)),
        ("3", "kywd", date(2010, 4, 1), date(2019, 1, 1)),
        ("4", "nysd", date(1990, 4, 1), date(2005, 1, 1)),
    ]
    assert judge_service_ends([(f"111-pn-{n}", str(n), confirmed) for n in (1, 2, 3, 4)], services) == {
        "111-pn-1": AppointmentEnd(date(2020, 1, 2), "fjc-service", "1:2010-03-05"),
        "111-pn-2": None,
        "111-pn-3": AppointmentEnd(date(2019, 1, 1), "fjc-service", "3:2010-04-01"),
    }


def _bundle(*nominations: dict[str, Any]) -> SimpleNamespace:
    empty = pa.array([], pa.string())
    return SimpleNamespace(
        parsed_nominations=pa.Table.from_pylist(list(nominations)),
        nom_fjc_links=pa.table({"nomination_id": empty, "target_identifier": empty}),
        appointed_to_edges=pa.table({"subject_identifier": empty}),
    )


def _edge(nid: str, start: date, locator: str, method: str = NOM_APPOINTED_METHOD, **changes: Any) -> dict[str, Any]:
    return {
        "relationship_type": "appointed_to", "subject_identifier": nid, "object_system": "federal_agencies",
        "object_identifier": "agency", "valid_from": start, "valid_through": None, "method_version": method,
        "evidence_locator": locator, "asserted_by": "congress:nominations", **changes,
    }


EDGE_SCHEMA = pa.schema([
    (name, pa.date32() if name.startswith("valid_") else pa.string()) for name in _edge("n", date(2020, 1, 1), "l")
])


def test_a_base_snapshot_gets_the_ends_it_was_built_without(tmp_path: Path) -> None:
    patel = _row("119-pn-1", PATEL + ", vice Christopher A. Wray, resigned", date(2025, 1, 20), date(2025, 2, 20))
    gao = FERC_FED_FVRA_METHOD_VERSION
    rows = [
        _edge("115-pn-715", date(2017, 8, 1), "n#1"),
        _edge("119-pn-1", date(2025, 2, 20), "n#2"),
        # GAO repeats Wray's appointment, dated from his nomination.
        _edge("115-pn-715", date(2017, 6, 26), "g#1", gao),
        # Too long before the confirmation, another agency, and acting service are not that appointment.
        _edge("115-pn-715", date(2015, 1, 1), "g#2", gao),
        _edge("115-pn-715", date(2017, 6, 26), "g#3", gao, object_identifier="other"),
        _edge("115-pn-715", date(2017, 6, 26), "g#4", gao, asserted_by="opm:plum-book"),
    ]
    path = tmp_path / "entity-relationships.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=EDGE_SCHEMA), path, row_group_size=2)
    bundle = _bundle(WRAY, patel)
    assert end_base_appointments(path, bundle) == {"named-departed": 1, "none": 1, "gao:named-departed": 1, "gao:none": 2}
    ended = {"valid_through": date(2025, 1, 20), "method_version": SUCCESSION_METHOD}
    after = pq.read_table(path)
    assert after.schema.equals(EDGE_SCHEMA)
    assert after.to_pylist() == [
        {**rows[0], **ended, "evidence_locator": "n#1;ended-by=named-departed:119-pn-1"}, rows[1],
        {**rows[2], **ended, "evidence_locator": "g#1;ended-by=named-departed:119-pn-1"}, *rows[3:],
    ]
    assert end_base_appointments(path, bundle) == {"none": 1, "gao:none": 2}
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


def test_a_gao_record_that_fits_two_appointments_stays_open(tmp_path: Path) -> None:
    second = {**WRAY, "nomination_id": "115-pn-900", "latest_action_date": date(2017, 12, 1)}
    path = tmp_path / "entity-relationships.parquet"
    row = _edge("115-pn-715", date(2017, 6, 26), "g#1", FERC_FED_FVRA_METHOD_VERSION)
    pq.write_table(pa.Table.from_pylist([row], schema=EDGE_SCHEMA), path)
    patel = _row("119-pn-1", PATEL + ", vice Christopher A. Wray, resigned", date(2025, 1, 20), date(2025, 2, 20))
    assert end_base_appointments(path, _bundle(WRAY, second, patel)) == {"gao:none": 1}
