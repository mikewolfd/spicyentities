"""Date the end of Senate-confirmed appointments from the nominations that filled the same office.

A nomination record dates a confirmation and never a departure. A later nomination to the same office
does bound the departure: it often names the predecessor and how they left ("vice Christopher A. Wray,
resigned"). Every end date here is therefore the day by which the appointee had left, not the day they
left, and each one names the nomination that shows it.

Three rules supply an end, and the earliest one wins:

- ``named-departed``: a nomination says the predecessor has already left (resigned, died, was removed).
  The end is the day the Senate received that nomination, whether or not it was confirmed.
- ``named-replaced``: a nomination names the predecessor without saying they have left ("term expired",
  "resigning"). Such officials often stay until replaced, so only a confirmed successor ends the
  appointment, on the confirmation date.
- ``next-holder``: an office with one holder at a time went to someone else. The end is that confirmation.

Judges are different. A judge who "retired" has usually taken senior status and still serves, so only a
judge said to have died, resigned, been elevated or been removed is ended here. Article III judges follow
their Federal Judicial Center service record instead whenever one matches (``judge_service_ends``).

Nothing here reads files or the network.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import spicy_docs_persons as sdp

SUCCESSION_METHOD = "nominations-succession@1"

NAMED_DEPARTED = "named-departed"
NAMED_REPLACED = "named-replaced"
NEXT_HOLDER = "next-holder"
JUDICIAL_SERVICE = "fjc-service"

# A judge is commissioned days to a few months after confirmation, and never before it.
COMMISSION_WINDOW = timedelta(days=365)
# On a board, the expired term a nomination refers to is not one the member was confirmed to this recently.
RECENT_TERM = timedelta(days=365)

_LEFT = r"resigned|retired|deceased|died|elevated|removed|terminated|dismissed"
_JUDGE_LEFT = r"resigned|deceased|died|elevated|removed|terminated"
_LEFT_RE = re.compile(rf"\b(?:{_LEFT})\b", re.IGNORECASE)
_JUDGE_LEFT_RE = re.compile(rf"\b(?:{_JUDGE_LEFT})\b", re.IGNORECASE)
# What may follow the predecessor's name, with or without a comma before it.
_CIRCUMSTANCE_RE = re.compile(
    rf"(?:,|\s)\s*(?:{_LEFT}|resigning|retiring|retirement|terms?\b|to\s+which|position|who\b|upon\b|appointed"
    r"|transferred|reassigned|promoted|recess|under\b|whose\b|\().*$",
    re.IGNORECASE,
)
_JUDGE_RE = re.compile(r"\b(?:judge|chief justice|associate justice)\b(?! advocate)")
# Offices several people hold at once. Their other holders say nothing about when one of them left.
_SHARED_OFFICE_RE = re.compile(
    r"^(?:assistant|associate|deputy assistant|alternate|commissioners?$)\b"
    r"|\b(?:members?|judges?|justices?|representatives?|trustees?|governors?)\b"
    r"|\bcommissioner of the .*\bcommission\b|\bcommissioner$|\bdirectors? of the .*\bboard\b"
    r"|\bforeign service\b|\bcareer ambassador\b|\bfor the (?:personal )?rank of\b"
)
_TERM_RE = re.compile(r"\s+for\s+(?:(?:a|the)\s+)?(?:remainder\s+of\s+the\s+|unexpired\s+)?(?:term|period)\b.*$", re.IGNORECASE)
_CONCURRENT_RE = re.compile(r",?\s+(?:and\s+)?to\s+serve\s+concurrently\b.*$", re.IGNORECASE)
# A rank held with an office is not part of its name, and its wording varies ("during his/her tenure").
_RANK_RE = re.compile(r",?\s+(?:and\s+to\s+have\s+|with\s+)(?:the\s+)?(?:personal\s+)?rank\s+of\b.*$", re.IGNORECASE)
_ARTICLE_RE = re.compile(r"^(?:an?|the) ")
_NOTE_RE = re.compile(r"\s*\((?:new\s+position|reappointment|recess\s+appointment)\)\s*$", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class AppointmentEnd:
    """The day by which one appointment had ended, and the record that shows it."""

    ended_by: date
    rule: str
    evidence: str


@dataclass(frozen=True, slots=True)
class _Appointment:
    nomination_id: str
    confirmed_on: date
    person: str
    name: sdp.NormalizedPersonName


def office_of(role_text: str) -> str:
    """The office alone, folded for comparison: no article, term, rank, concurrent post or bracketed note."""
    text = _NOTE_RE.sub("", " ".join((role_text or "").split()))
    for extra in (_CONCURRENT_RE, _TERM_RE, _RANK_RE, _NOTE_RE):
        text = extra.sub("", text)
    return _ARTICLE_RE.sub("", " ".join(re.findall(r"[a-z0-9]+", text.casefold())))


def parse_predecessor(raw: str | None) -> tuple[sdp.NormalizedPersonName, str] | None:
    """Split "Jane Doe, Jr., term expired" into her normalized name and "term expired"."""
    text = " ".join((raw or "").split()).strip(" .,;")
    if not text:
        return None
    match = _CIRCUMSTANCE_RE.search(text)
    circumstance = match.group(0).strip(" ,") if match else ""
    name = sdp.normalize_person_name(text[: match.start()] if match else text)
    return (name, circumstance) if name.first and name.last else None


def _same_person(left: sdp.NormalizedPersonName, right: sdp.NormalizedPersonName) -> bool:
    if left.last != right.last or sdp.suffixes_conflict(left.suffix, right.suffix):
        return False
    if sdp.middle_names_conflict(left.middle, right.middle):
        return False
    a, b = left.effective_given, right.effective_given
    return (bool(a and b) and sdp.given_names_compatible(a, b)) or (
        min(len(left.first), len(right.first)) == 1 and left.first[:1] == right.first[:1]
    )


def appointment_ends(nominations: Iterable[Mapping[str, Any]]) -> dict[str, AppointmentEnd]:
    """Map each confirmed nomination that a later nomination shows to have ended to that end."""
    by_office: dict[tuple[str, str, str], list[Mapping[str, Any]]] = defaultdict(list)
    for row in nominations:
        office = office_of(row["role_text"])
        if office:
            by_office[row["office_object_system"], row["office_object_identifier"], office].append(row)

    ends: dict[str, AppointmentEnd] = {}

    def end(appointment: _Appointment, ended_by: date, rule: str, evidence: str) -> None:
        known = ends.get(appointment.nomination_id)
        found = AppointmentEnd(ended_by, rule, evidence)
        if ended_by > appointment.confirmed_on and (
            known is None or (ended_by, rule, evidence) < (known.ended_by, known.rule, known.evidence)
        ):
            ends[appointment.nomination_id] = found

    for (_, _, office), rows in by_office.items():
        appointments = [
            _Appointment(
                r["nomination_id"], r["latest_action_date"], r["cluster_anchor_nomination_id"],
                sdp.normalize_person_name(r["nominee_name_clean"]),
            )
            for r in rows if r["is_confirmed"] and r["latest_action_date"] is not None
        ]
        if not appointments:
            continue
        judge = _JUDGE_RE.search(office) is not None
        # "to be a Deputy Administrator" says there are several; one such wording is enough.
        shared = judge or _SHARED_OFFICE_RE.search(office) is not None or any(
            re.match(r"\s*an?\s", r["role_text"], re.IGNORECASE) for r in rows
        )

        for row in rows:
            predecessor = parse_predecessor(row["vice_predecessor_raw"])
            received, evidence = row["received_date"], row["nomination_id"]
            if predecessor is None or received is None:
                continue
            name, circumstance = predecessor
            if (_JUDGE_LEFT_RE if judge else _LEFT_RE).search(circumstance):
                rule, ended_by = NAMED_DEPARTED, received
            elif not judge and row["is_confirmed"] and row["latest_action_date"] is not None:
                rule, ended_by = NAMED_REPLACED, row["latest_action_date"]
            else:
                continue
            held = sorted(
                (a for a in appointments if a.confirmed_on < received
                 and a.person != row["cluster_anchor_nomination_id"] and _same_person(a.name, name)),
                key=lambda a: (a.confirmed_on, a.nomination_id),
            )
            # Two people of one name held this office: the record does not say which one left.
            if len({a.person for a in held}) != 1:
                continue
            if shared and rule == NAMED_REPLACED and len(held) > 1 and received - held[-1].confirmed_on < RECENT_TERM:
                # The member moved to another seat; only the earlier term ran out.
                held.pop()
            for appointment in held:
                end(appointment, ended_by, rule, evidence)

        if shared:
            continue
        for appointment in appointments:
            for later in appointments:
                if (later.confirmed_on > appointment.confirmed_on and later.person != appointment.person
                        and not _same_person(later.name, appointment.name)):
                    end(appointment, later.confirmed_on, NEXT_HOLDER, later.nomination_id)
    return ends


def judge_service_ends(
    confirmations: Iterable[tuple[str, str, date]],
    services: Iterable[tuple[str, str, date, date | None]],
) -> dict[str, AppointmentEnd | None]:
    """Match (nomination, judge, confirmation date) to (judge, court, commission date, end) records.

    A matched judge who still serves maps to ``None``, which overrides any end read from a nomination.
    """
    by_judge: dict[str, list[tuple[date, str, date | None]]] = defaultdict(list)
    for judge, court, commissioned, ended in services:
        by_judge[judge].append((commissioned, court, ended))
    found: dict[str, AppointmentEnd | None] = {}
    for nomination, judge, confirmed_on in confirmations:
        service = [s for s in by_judge.get(judge, ()) if confirmed_on <= s[0] <= confirmed_on + COMMISSION_WINDOW]
        if not service:
            continue
        first = min(s[0] for s in service)
        # One commission can cover several courts; the appointment lasts while any of them does.
        ended = [s[2] for s in service if s[0] == first]
        if None in ended:
            found[nomination] = None
        else:
            found[nomination] = AppointmentEnd(max(ended), JUDICIAL_SERVICE, f"{judge}:{first.isoformat()}")
    return found
