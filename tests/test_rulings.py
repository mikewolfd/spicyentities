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
    """Closed rows stay as the settlement record (batch-1 convention): GB7's two retired agency-succession-held rows
    and LAND-3's eight dual-code rows, each id still the queue id recipe of its own content (landing._Lander.queue),
    so a byte drifts loud. The eight re-keyed copies batch 3 shipped are withdrawn, never carried (ss-7jtp)."""
    from spicyentities.landing import _sha16
    from spicyentities.rulings import SETTLED_RECORDS, WITHDRAWN_QUEUE_ROWS

    ruled = rule_queue([row for row, _ in SETTLED_RECORDS], {row["queue_id"]: r for row, r in SETTLED_RECORDS})
    assert sorted((r["queue_id"], r["disposition"], r["ruling"]) for r in ruled) == sorted([
        ("rq-8402da0404e8e970", "closed", "e3-s14-succession-walk"),
        ("rq-aad85cb357a1bef3", "closed", "e3-s14-succession-walk"),
        *((queue_id, "closed", "e3-s14-dual-code-landed") for queue_id in (
            "rq-075b90c5ac694016", "rq-eb01bd61fe1ab7dd", "rq-2958415d17ed54e4", "rq-fd1bfc43e759fd4a",
            "rq-5cb9f5f07ea3a5f3", "rq-29d3f7aac82be41f", "rq-c7a55f90a7d0692c", "rq-516b1214efb53d6a"))])
    for row, _ in SETTLED_RECORDS:
        assert row["queue_id"] == "rq-" + _sha16(
            row["category"], row["entity_kind"], row["left_source_system"], row["left_source_identifier"],
            row["right_source_system"], row["right_source_identifier"], row["method_version"], row["locator"])
    assert len(WITHDRAWN_QUEUE_ROWS) == 8 and not set(WITHDRAWN_QUEUE_ROWS) & {row["queue_id"] for row, _ in SETTLED_RECORDS}


def test_a_view_bump_never_re_emits_a_settled_dual_code_row() -> None:
    """ss-7jtp: The active view still gives the four agencies two codes each; both land as claims, and the landing emits no
    queue row for a settled pair (re-emitting would re-key it under the new view's citation)."""
    from spicyentities.agencies import agency_records, load_agency_view
    from spicyentities.build import seed_agencies
    from spicyentities.bundles import Pins
    from spicyentities.rulings import DUAL_CODE_CATEGORY

    empty_pins = Pins({}, ("test", ""))
    view = load_agency_view()
    records = agency_records(view, seed_agencies(view), empty_pins)
    assert not [row for row in records["queue"] if row["category"] == DUAL_CODE_CATEGORY]
    # CISA has a single current code. Its historical predecessor is not a second claim.
    codes = [c["source_identifier"] for c in records["claims"] if c["source_system"] == "regulations_gov_agency"]
    assert sorted(codes) == ["ACHP", "CDFI", "CDFIF", "CISA", "CNCS", "CORP", "FPPO", "HPAC", "OFPP"]
    # A dual code a later view adds is new work: it still gets its row.
    agencies = seed_agencies(view)
    oa = next(row for row in agencies if row["regulations_gov_codes"] == ["OA"])
    oa["regulations_gov_codes"] = ["OA", "OAX"]
    added = [row for row in agency_records(view, agencies, empty_pins)["queue"] if row["category"] == DUAL_CODE_CATEGORY]
    assert sorted(row["right_source_identifier"] for row in added) == ["OA", "OAX"]
