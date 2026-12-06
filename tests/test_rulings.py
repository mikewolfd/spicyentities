"""E3 queue rulings (rulings.py, queue-pass/SHEETS.md)."""

from __future__ import annotations

import json

import pytest

from spicyentities.landing import gleif_flag_ruling
from spicyentities.rulings import RULINGS, lda_ruling, rule_queue


def _row(category: str, queue_id: str = "rq-0000000000000001", **extra: str) -> dict[str, str]:
    return {"queue_id": queue_id, "category": category, "method_version": "x@1", "detail": "", **extra}


def test_every_queue_row_carries_a_ruling_and_an_unruled_category_refuses() -> None:
    ruled = rule_queue([_row("mention-unnormalizable"), _row("gleif-flagged", "rq-0000000000000002")],
                       {"rq-0000000000000002": "e3-s1-lapsed-landed"})
    assert [(r["disposition"], r["ruling"]) for r in ruled] == [
        ("closed", "e3-s15-no-information"), ("closed", "e3-s1-lapsed-landed")]
    with pytest.raises(ValueError, match="has no E3 ruling"):
        rule_queue([_row("a-new-category")], {})
    # A landing ruling is never applied by category: gleif-flagged without the landing's decision refuses.
    with pytest.raises(ValueError, match="has no E3 ruling"):
        rule_queue([_row("gleif-flagged")], {})
    with pytest.raises(ValueError, match="does not hold"):
        rule_queue([], {"rq-0000000000000009": "e3-s1-lapsed-landed"})
    assert {r.disposition for r in RULINGS.values()} == {"closed", "held"}


def test_gleif_flag_rulings_follow_section_1() -> None:
    assert gleif_flag_ruling("LAPSED", "ACTIVE", {"lei_registration_lapsed"}) == "e3-s1-lapsed-landed"
    assert gleif_flag_ruling("LAPSED", "ACTIVE", set()) == "e3-s1-lapsed-landed"
    assert gleif_flag_ruling("RETIRED", "INACTIVE", {"cik_unpadded_in_source", "lei_registration_retired",
                                                     "entity_status_inactive"}) == "e3-s1-retired-landed"
    assert gleif_flag_ruling("ISSUED", "NULL", {"entity_status_null"}) == "e3-s1-issued-landed"
    assert gleif_flag_ruling("LAPSED", "INACTIVE", {"lei_registration_lapsed"}) is None  # a new shape: unruled


def test_lda_rows_split_only_on_a_later_filing_more_than_a_quarter_after_the_termination() -> None:
    def row(terminated: str, last: str, same: bool) -> dict[str, str]:
        filings = {"termination_filing": "t", "last_filing": "t" if same else "l"}
        return {"detail": f"terminated {terminated}; first period 2001-01-01; last period from {last}",
                "locator": "spicy-regs:lobbying_filings@sha256:00#" + json.dumps(filings)}
    assert lda_ruling(row("2009-01-01", "2026-07-01", False)) == "e3-s4-new-episode"
    assert lda_ruling(row("2009-01-01", "2009-04-01", False)) == "e3-s4-keep-stated-date"  # 90 days
    assert lda_ruling(row("2008-08-31", "2008-10-01", True)) == "e3-s4-keep-stated-date"
    assert lda_ruling(row("2008-08-31", "2010-01-01", True)) == "e3-s4-gap-held"


def test_settled_records_stay_closed_and_keep_their_shipped_ids() -> None:
    """GB7 retired the agency-succession-held path; its two closed rows stay as the settlement record (batch-1
    convention), each id still the queue id recipe of its own content (landing._Lander.queue), so a byte drifts loud."""
    from spicyentities.landing import _sha16
    from spicyentities.rulings import SETTLED_RECORDS

    ruled = rule_queue([row for row, _ in SETTLED_RECORDS], {row["queue_id"]: r for row, r in SETTLED_RECORDS})
    assert [(r["queue_id"], r["disposition"], r["ruling"]) for r in ruled] == [
        ("rq-8402da0404e8e970", "closed", "e3-s14-succession-walk"),
        ("rq-aad85cb357a1bef3", "closed", "e3-s14-succession-walk")]
    for row, _ in SETTLED_RECORDS:
        assert row["queue_id"] == "rq-" + _sha16(
            row["category"], row["entity_kind"], row["left_source_system"], row["left_source_identifier"],
            row["right_source_system"], row["right_source_identifier"], row["method_version"], row["locator"])
