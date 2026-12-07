"""Semantic verdict immutability tests for guard:judgement-history-preserved and owner adjudication (ss-8pyl)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from spicyentities import landing as landing_mod
from spicyentities._seed_data import _judgement
from spicyentities.bundles import load_pins
from spicyentities.guards import (
    EVIDENCE_GRADES,
    EVIDENCE_GRADE_RANK,
    JUDGEMENT_COLUMNS,
    entity_resolution_guards,
    judgement_id,
)
from spicyentities.landing import (
    INTERNAL,
    OWNER_ACTOR,
    OWNER_AT,
    OWNER_METHOD,
    OWNER_VERDICTS,
    PUBLIC,
    Assertion,
    _Lander,
    landed,
)

from _artifacts import require_ledger_shards, require_phase2_bundles

JUDGEMENT_ARROW_SCHEMA = pa.schema([
    ("judgement_id", pa.string()),
    ("entity_kind", pa.string()),
    ("left_source_system", pa.string()),
    ("left_source_identifier", pa.string()),
    ("right_source_system", pa.string()),
    ("right_source_identifier", pa.string()),
    ("judgement", pa.string()),
    ("evidence_grade", pa.string()),
    ("method_version", pa.string()),
    ("actor", pa.string()),
    ("created_at", pa.timestamp("us", tz="UTC")),
    ("retracted_at", pa.timestamp("us", tz="UTC")),
    ("rationale", pa.string()),
    ("audience", pa.string()),
])


def _history_guard_sql() -> str:
    rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:judgement-history-preserved")
    return rule["query"]


def _violations(prior_rows: list[dict[str, Any]], current_rows: list[dict[str, Any]]) -> int:
    con = duckdb.connect()
    con.register("prior_entity_judgements", pa.Table.from_pylist(prior_rows, schema=JUDGEMENT_ARROW_SCHEMA))
    con.register("entity_judgements", pa.Table.from_pylist(current_rows, schema=JUDGEMENT_ARROW_SCHEMA))
    return int(con.execute(_history_guard_sql()).fetchone()[0])


def _sample_row(**overrides: Any) -> dict[str, Any]:
    row = _judgement(
        "organization",
        ("ipeds_unitid", "241377"),
        ("wikidata_org", "Q5039438"),
        "positive",
        "E3",
        created_at=datetime(2026, 12, 4, 19, 33, 32, tzinfo=UTC),
        actor="reconciler:ss-kssi",
        method="upstream-crosswalk@wikidata-sparql-20261204-P1771",
        rationale="Initial rationale citing P1771.",
        audience=INTERNAL,
    )
    row.update(overrides)
    return row


def test_evidence_grade_rank_orders_e1_strongest_to_e5_weakest() -> None:
    assert tuple(JUDGEMENT_ARROW_SCHEMA.names) == JUDGEMENT_COLUMNS
    assert EVIDENCE_GRADES == ("E1", "E2", "E3", "E4", "E5")
    assert [EVIDENCE_GRADE_RANK[g] for g in EVIDENCE_GRADES] == [1, 2, 3, 4, 5]


# --- Strict refusals ------------------------------------------------------------------


@pytest.mark.parametrize("retracted", [False, True])
def test_silent_deletion_of_prior_judgement_is_refused(retracted: bool) -> None:
    prior = _sample_row(retracted_at=datetime(2026, 12, 5, 12, 0, tzinfo=UTC) if retracted else None)
    assert _violations([prior], []) == 1


@pytest.mark.parametrize(("field", "mutated"), [
    ("entity_kind", "person"),
    ("left_source_system", "ror"),
    ("left_source_identifier", "999999"),
    ("right_source_system", "opeid"),
    ("right_source_identifier", "Q9999999"),
])
def test_pair_identity_mutation_is_refused(field: str, mutated: str) -> None:
    prior = _sample_row()
    current = {**prior, field: mutated}
    assert _violations([prior], [current]) == 1


@pytest.mark.parametrize(("before", "after"), [
    ("positive", "negative"),
    ("positive", "unsure"),
    ("negative", "positive"),
    ("negative", "unsure"),
    ("unsure", "positive"),
    ("unsure", "negative"),
])
def test_polarity_flip_on_existing_judgement_id_is_refused(before: str, after: str) -> None:
    prior = _sample_row(judgement=before)
    current = {**prior, "judgement": after}
    assert _violations([prior], [current]) == 1


@pytest.mark.parametrize(("before", "after"), [
    ("E1", "E2"),
    ("E1", "E5"),
    ("E2", "E3"),
    ("E3", "E4"),
    ("E4", "E5"),
    ("E3", None),
    ("E3", "0.97"),
])
def test_evidence_grade_downgrade_is_refused(before: str, after: str | None) -> None:
    prior = _sample_row(evidence_grade=before)
    current = {**prior, "evidence_grade": after}
    assert _violations([prior], [current]) == 1


@pytest.mark.parametrize("new_retracted_at", [
    None,
    datetime(2026, 12, 5, 11, 0, tzinfo=UTC),
    datetime(2026, 12, 6, 12, 0, tzinfo=UTC),
])
def test_unretracting_or_mutating_retracted_at_is_refused(new_retracted_at: datetime | None) -> None:
    prior = _sample_row(retracted_at=datetime(2026, 12, 5, 12, 0, tzinfo=UTC))
    current = {**prior, "retracted_at": new_retracted_at}
    assert _violations([prior], [current]) == 1


# --- Permitted semantic-preserving evolutions -----------------------------------------


def test_rationale_prose_and_corroboration_refresh_passes() -> None:
    prior = _sample_row(rationale="Initial wording.")
    current = {
        **prior,
        "rationale": "Refreshed wording with additional corroboration. Also asserted by voteview@2026-12-06.",
    }
    assert _violations([prior], [current]) == 0
    assert _violations([prior], [{**prior, "rationale": None}]) == 0


def test_capture_date_and_non_verdict_metadata_refresh_passes() -> None:
    prior = _sample_row()
    current = {
        **prior,
        "created_at": datetime(2026, 12, 7, 0, 0, tzinfo=UTC),
        "method_version": "upstream-crosswalk@wikidata-sparql-20261207-P1771",
        "actor": "reconciler:ss-refresh",
    }
    assert _violations([prior], [current]) == 0


@pytest.mark.parametrize(("before", "after"), [
    ("E5", "E5"),
    ("E5", "E4"),
    ("E4", "E3"),
    ("E4", "E1"),
    ("E3", "E2"),
    ("E2", "E1"),
    ("E1", "E1"),
])
def test_equal_or_upgraded_evidence_grade_passes(before: str, after: str) -> None:
    prior = _sample_row(evidence_grade=before)
    current = {**prior, "evidence_grade": after}
    assert _violations([prior], [current]) == 0


def test_retraction_and_append_reversal_passes() -> None:
    prior = _sample_row(judgement="positive", retracted_at=None)
    retracted_ts = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
    retracted_prior = {**prior, "retracted_at": retracted_ts}
    reversal = _judgement(
        "organization",
        ("ipeds_unitid", "241377"),
        ("wikidata_org", "Q5039438"),
        "negative",
        "E4",
        created_at=retracted_ts,
        actor="owner:adjudication",
        method="owner-adjudication@2026-12-07",
        rationale="Reversed via retract + append.",
        audience=INTERNAL,
    )
    assert reversal["judgement_id"] != prior["judgement_id"]
    assert _violations([prior], [retracted_prior, reversal]) == 0


@pytest.mark.parametrize(("before", "after"), [
    (INTERNAL, PUBLIC),
    (PUBLIC, INTERNAL),
    (PUBLIC, PUBLIC),
    (INTERNAL, INTERNAL),
])
def test_policy_driven_audience_changes_pass(before: str, after: str) -> None:
    prior = _sample_row(audience=before)
    current = {**prior, "audience": after}
    assert _violations([prior], [current]) == 0


def test_combined_routine_refresh_passes() -> None:
    prior = _sample_row(evidence_grade="E4", audience=INTERNAL, retracted_at=None)
    refreshed = {
        **prior,
        "evidence_grade": "E2",
        "method_version": "upstream-crosswalk@refreshed-20261207",
        "created_at": datetime(2026, 12, 7, 8, 0, tzinfo=UTC),
        "rationale": "Refreshed corroborating prose.",
        "audience": PUBLIC,
    }
    appended = _judgement(
        "organization",
        ("fdic_cert", "12345"),
        ("lei", "54930000000000000000"),
        "positive",
        "E2",
        created_at=datetime(2026, 12, 7, 8, 0, tzinfo=UTC),
        audience=PUBLIC,
    )
    assert _violations([prior], [refreshed, appended]) == 0


# --- Retirement of brittle OWNER_SUPERSEDED SHA-256 boilerplate -----------------------


def test_owner_superseded_sha256_boilerplate_is_retired_while_verdicts_stay_intact() -> None:
    """ss-8pyl: Capture / Superseded / OWNER_SUPERSEDED SHA-256 tables are gone from landing.py,
    yet every owner-adjudicated pair (5 positives + 1 negative + 6 retracted prior rows) still emits
    its exact intended judgements."""
    assert not hasattr(landing_mod, "OWNER_SUPERSEDED")
    assert not hasattr(landing_mod, "Capture")
    assert not hasattr(landing_mod, "Superseded")

    require_phase2_bundles()
    require_ledger_shards()
    result = landed()
    owner_pairs = {(kind, *sorted((left, right))): verdict for kind, left, right, verdict, *_ in OWNER_VERDICTS}
    assert len(owner_pairs) == 6

    by_pair: dict[tuple[str, tuple[str, str], tuple[str, str]], list[dict[str, Any]]] = {}
    for row in result.judgements:
        key = (row["kind"], *sorted((row["left"], row["right"])))
        if key in owner_pairs:
            by_pair.setdefault(key, []).append(row)

    assert set(by_pair) == set(owner_pairs)
    for key, verdict in owner_pairs.items():
        rows = by_pair[key]
        retracted = [r for r in rows if r.get("retracted_at") is not None]
        active = [r for r in rows if r.get("retracted_at") is None]
        assert len(retracted) == 1 and retracted[0]["retracted_at"] == OWNER_AT
        assert len(active) == 1
        assert active[0]["judgement"] == verdict
        assert active[0]["actor"] == OWNER_ACTOR
        assert active[0]["method"] == OWNER_METHOD
        assert active[0]["created_at"] == OWNER_AT
        if verdict == "negative":
            assert active[0]["audience"] == INTERNAL
        else:
            assert active[0]["audience"] == PUBLIC


def test_owner_negative_pair_still_blocks_and_queues_later_assertions_without_sha_pins() -> None:
    """Owner negative pair (UAB Medicine ROR vs School of Medicine Wikidata) emits the retracted prior positive
    and active owner negative, and queues any post-ruling re-assertion as contradicts-negative."""
    lander = _Lander(frozenset(), load_pins())
    lander.owner_negatives()
    ror = ("ror", "https://ror.org/036554539")
    qid = ("wikidata_org", "Q7895038")
    # Pre-ruling capture with completely refreshed wording/locator still lands as the retracted superseded row.
    lander.assert_pair(Assertion(
        "organization", qid, ror, "E3", "upstream-crosswalk@wikidata-refreshed",
        datetime(2026, 12, 4, 20, 0, tzinfo=UTC), "Refreshed pre-ruling wording.", "new-locator", "p5-judgements",
    ))
    # Post-ruling capture (> OWNER_AT) goes to review as contradicts-negative.
    lander.assert_pair(Assertion(
        "organization", qid, ror, "E1", "upstream-crosswalk@wikidata-20270101",
        datetime(2027, 1, 1, tzinfo=UTC), "Post-ruling reassertion.", "later-locator", "p5-judgements",
    ))
    lander.settle_judgements(lambda anchor: PUBLIC)
    assert len(lander.landing.judgements) == 2
    neg, = (j for j in lander.landing.judgements if j["judgement"] == "negative")
    sup, = (j for j in lander.landing.judgements if j["judgement"] == "positive")
    assert neg["actor"] == OWNER_ACTOR and neg["audience"] == INTERNAL and neg.get("retracted_at") is None
    assert sup["retracted_at"] == OWNER_AT and sup["audience"] == INTERNAL
    assert judgement_id(sup["kind"], sup["left"], sup["right"], sup["created_at"]).startswith("jdg-")
    queued, = lander.landing.queue
    assert (queued["category"], queued["proposed"], queued["locator"]) == (
        "contradicts-negative", "positive", "later-locator",
    )


@pytest.mark.parametrize("reverse_order", [False, True])
def test_intake_owned_strictly_before_owner_at_tiebreaks_deterministically_and_strips_self_corroboration(
    reverse_order: bool,
) -> None:
    """W4: assertions at exact OWNER_AT route to review (never colliding with the owner's judgement_id),
    pre-ruling assertions tie-break deterministically by (grade, method, created_at), and displacing a held
    row strips the winner's own method from corroborated_by."""
    lander = _Lander(frozenset(), load_pins())
    lander.owner_negatives()
    ror = ("ror", "https://ror.org/036554539")
    qid = ("wikidata_org", "Q7895038")
    t_early = datetime(2026, 12, 4, 10, 0, tzinfo=UTC)
    t_late = datetime(2026, 12, 4, 20, 0, tzinfo=UTC)

    # First method M1 at E3, then weaker M2 at E4 (added to M1.corroborated_by), then stronger M2 at E2
    # (displaces M1; must NOT retain M2 in its own corroborated_by), plus same-(E2, M2) earlier timestamp.
    assertions = [
        Assertion("organization", qid, ror, "E3", "method@m1", t_early, "m1 rationale", "loc-m1", "p5-judgements"),
        Assertion("organization", qid, ror, "E4", "method@m2", t_late, "m2 weak", "loc-m2-weak", "p5-judgements"),
        Assertion("organization", qid, ror, "E2", "method@m2", t_late, "m2 late", "loc-m2-late", "p5-judgements"),
        Assertion("organization", qid, ror, "E2", "method@m2", t_early, "m2 early", "loc-m2-early", "p5-judgements"),
        # Exact OWNER_AT timestamp must go to review, not displace/collide with OWNER_AT ruling.
        Assertion("organization", qid, ror, "E1", "method@at-owner", OWNER_AT, "exact owner_at", "loc-exact", "p5-judgements"),
    ]
    for a in (reversed(assertions) if reverse_order else assertions):
        lander.assert_pair(a)
    lander.settle_judgements(lambda anchor: PUBLIC)

    sup, = (j for j in lander.landing.judgements if j["judgement"] == "positive")
    assert (sup["grade"], sup["method"], sup["created_at"]) == ("E2", "method@m2", t_early)
    assert "method@m1" in sup["rationale"]
    assert "Also asserted by method@m2" not in sup["rationale"]
    assert "method@m2" not in sup["rationale"]

    queued, = lander.landing.queue
    assert (queued["category"], queued["method_version"], queued["locator"]) == (
        "contradicts-negative", "method@at-owner", "loc-exact",
    )
