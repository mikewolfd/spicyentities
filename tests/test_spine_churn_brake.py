"""Tests for the fail-closed spine churn brake in build and refresh release gates (ss-5flh)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import build, precision, publish_public, refresh, report
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.spine_brake import (
    DEFAULT_MAX_SPINE_CHURN_PCT,
    SPINE_CHURN_ENV_VAR,
    SPINE_CHURN_GUARD_NAME,
    SpineChurnError,
    _register_release_views,
    check_spine_churn,
    resolve_max_spine_churn_pct,
    spine_churn_guard_sql,
)

PEOPLE_SCHEMA = pa.schema([
    ("person_id", pa.string()),
    ("canonical_name", pa.string()),
    ("normalized_name", pa.string()),
    ("birth_year", pa.int64()),
    ("primary_role", pa.string()),
    ("status", pa.string()),
    ("audience", pa.string()),
])

ORGS_SCHEMA = pa.schema([
    ("org_id", pa.string()),
    ("canonical_name", pa.string()),
    ("org_kind", pa.string()),
    ("parent_org_id", pa.string()),
    ("state", pa.string()),
    ("country", pa.string()),
    ("status", pa.string()),
    ("audience", pa.string()),
])

RESOLUTION_SCHEMA = pa.schema([
    ("entity_id", pa.string()),
    ("entity_kind", pa.string()),
    ("status", pa.string()),
    ("resolution_status", pa.string()),
    ("current_entity_id", pa.string()),
    ("successor_entity_ids", pa.string()),
    ("current_successor_entity_ids", pa.string()),
    ("audience", pa.string()),
    ("as_of", pa.date32()),
])

REDIRECTS_SCHEMA = pa.schema([
    ("superseded_id", pa.string()),
    ("entity_kind", pa.string()),
    ("current_id", pa.string()),
    ("reason", pa.string()),
    ("since", pa.date32()),
])

EVENTS_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("entity_id", pa.string()),
    ("entity_kind", pa.string()),
    ("event_kind", pa.string()),
    ("effective_on", pa.date32()),
    ("related_entity_id", pa.string()),
    ("evidence", pa.string()),
])

JUDGEMENTS_SCHEMA = pa.schema([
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

IDENTIFIERS_SCHEMA = pa.schema([
    ("entity_kind", pa.string()),
    ("source_system", pa.string()),
    ("source_identifier", pa.string()),
    ("person_id", pa.string()),
    ("org_id", pa.string()),
    ("is_primary", pa.bool_()),
    ("valid_from", pa.date32()),
    ("valid_through", pa.date32()),
    ("audience", pa.string()),
])


def _pid(n: int) -> str:
    return f"person:{n:016x}"


def _oid(n: int) -> str:
    return f"org:{n:016x}"


def _base_dataset(num_people: int = 20, num_orgs: int = 80) -> dict[str, list[dict[str, Any]]]:
    """Construct a coherent 100-entity synthetic spine with identifiers and entity-resolution."""
    as_of = date(2026, 12, 6)
    people: list[dict[str, Any]] = []
    orgs: list[dict[str, Any]] = []
    resolution: list[dict[str, Any]] = []
    identifiers: list[dict[str, Any]] = []

    for i in range(1, num_people + 1):
        eid = _pid(i)
        people.append({
            "person_id": eid,
            "canonical_name": f"Person {i}",
            "normalized_name": f"person {i}",
            "birth_year": 1970,
            "primary_role": "legislator",
            "status": "active",
            "audience": "internal_evidence_only",
        })
        resolution.append({
            "entity_id": eid,
            "entity_kind": "person",
            "status": "active",
            "resolution_status": "current",
            "current_entity_id": eid,
            "successor_entity_ids": None,
            "current_successor_entity_ids": None,
            "audience": "internal_evidence_only",
            "as_of": as_of,
        })
        identifiers.append({
            "entity_kind": "person",
            "source_system": "bioguide",
            "source_identifier": f"P{i:06d}",
            "person_id": eid,
            "org_id": None,
            "is_primary": True,
            "valid_from": None,
            "valid_through": None,
            "audience": "internal_evidence_only",
        })

    for i in range(1, num_orgs + 1):
        eid = _oid(i)
        orgs.append({
            "org_id": eid,
            "canonical_name": f"Org {i} Inc.",
            "org_kind": "sec_registrant",
            "parent_org_id": None,
            "state": "DE",
            "country": "US",
            "status": "active",
            "audience": "internal_evidence_only",
        })
        resolution.append({
            "entity_id": eid,
            "entity_kind": "organization",
            "status": "active",
            "resolution_status": "current",
            "current_entity_id": eid,
            "successor_entity_ids": None,
            "current_successor_entity_ids": None,
            "audience": "internal_evidence_only",
            "as_of": as_of,
        })
        identifiers.append({
            "entity_kind": "organization",
            "source_system": "sec",
            "source_identifier": f"{i:010d}",
            "person_id": None,
            "org_id": eid,
            "is_primary": True,
            "valid_from": None,
            "valid_through": None,
            "audience": "internal_evidence_only",
        })

    return {
        "people": people,
        "organizations": orgs,
        "entity_resolution": resolution,
        "entity_redirects": [],
        "entity_lifecycle_events": [],
        "entity_judgements": [],
        "entity_identifiers": identifiers,
    }


def _write_release_dir(root: Path, data: dict[str, list[dict[str, Any]]]) -> Path:
    tables = root / "tables"
    (tables / "linked").mkdir(parents=True, exist_ok=True)
    (tables / "answers").mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(data["people"], schema=PEOPLE_SCHEMA), tables / "linked/people.parquet")
    pq.write_table(pa.Table.from_pylist(data["organizations"], schema=ORGS_SCHEMA), tables / "linked/organizations.parquet")
    pq.write_table(
        pa.Table.from_pylist(data["entity_resolution"], schema=RESOLUTION_SCHEMA),
        tables / "answers/entity-resolution.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(data["entity_redirects"], schema=REDIRECTS_SCHEMA),
        tables / "linked/entity-redirects.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(data["entity_lifecycle_events"], schema=EVENTS_SCHEMA),
        tables / "linked/entity-lifecycle-events.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(data["entity_judgements"], schema=JUDGEMENTS_SCHEMA),
        tables / "linked/entity-judgements.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(data["entity_identifiers"], schema=IDENTIFIERS_SCHEMA),
        tables / "linked/entity-identifiers.parquet",
    )
    return root


def _sql_guard_violations(prior_dir: Path, current_dir: Path, max_churn_pct: float = DEFAULT_MAX_SPINE_CHURN_PCT) -> int:
    con = duckdb.connect()
    try:
        _register_release_views(con, prior_dir / "tables", current_dir / "tables")
        return int(con.execute(spine_churn_guard_sql(max_churn_pct)).fetchone()[0])
    finally:
        con.close()


# --- Threshold resolution -------------------------------------------------------------


def test_resolve_max_spine_churn_pct_defaults_and_overrides() -> None:
    assert DEFAULT_MAX_SPINE_CHURN_PCT == 0.02
    assert resolve_max_spine_churn_pct(None, environ={}) == 0.02
    assert resolve_max_spine_churn_pct(0.05, environ={SPINE_CHURN_ENV_VAR: "0.01"}) == 0.05
    assert resolve_max_spine_churn_pct(None, environ={SPINE_CHURN_ENV_VAR: "0.075"}) == 0.075
    assert resolve_max_spine_churn_pct(0.0, environ={}) == 0.0
    for bad in (-0.01, 1.01, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="Invalid max_churn_pct"):
            resolve_max_spine_churn_pct(bad)
    with pytest.raises(ValueError, match=SPINE_CHURN_ENV_VAR):
        resolve_max_spine_churn_pct(None, environ={SPINE_CHURN_ENV_VAR: "bad"})


# --- Passing scenarios (0.0% churn and below-threshold caused churn) ------------------


def test_identical_spine_passes_with_zero_churn(tmp_path: Path) -> None:
    prior = _write_release_dir(tmp_path / "prior", _base_dataset())
    current = _write_release_dir(tmp_path / "current", _base_dataset())

    res = check_spine_churn(prior, current)
    assert res["guard"] == SPINE_CHURN_GUARD_NAME
    assert res["ok"] is True
    assert res["passed"] is True
    assert res["status"] == "passed"
    assert res["priorSpineCount"] == 100
    assert res["currentSpineCount"] == 100
    assert res["addedCount"] == 0
    assert res["unexplainedChurnCount"] == 0
    assert res["causedChurnCount"] == 0
    assert res["totalChurnPct"] == 0.0
    assert res["reasons"] == []
    assert _sql_guard_violations(prior, current) == 0


def test_additive_growth_and_audience_promotions_pass_with_zero_churn(tmp_path: Path) -> None:
    prior_data = _base_dataset(num_people=20, num_orgs=80)
    curr_data = _base_dataset(num_people=20, num_orgs=80)

    # Promote 50 existing entities to publishable and update display names (non-identity updates)
    for row in curr_data["organizations"][:50]:
        row["audience"] = "publishable"
        row["canonical_name"] = row["canonical_name"] + " (Updated)"
    for row in curr_data["entity_resolution"]:
        if row["entity_kind"] == "organization":
            row["audience"] = "publishable"

    # Add +50% new organizations (+50 new orgs -> 150 total entities)
    as_of = date(2026, 12, 7)
    for i in range(81, 131):
        eid = _oid(i)
        curr_data["organizations"].append({
            "org_id": eid,
            "canonical_name": f"New SEC Registrant {i}",
            "org_kind": "sec_registrant",
            "parent_org_id": None,
            "state": "DE",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        })
        curr_data["entity_resolution"].append({
            "entity_id": eid,
            "entity_kind": "organization",
            "status": "active",
            "resolution_status": "current",
            "current_entity_id": eid,
            "successor_entity_ids": None,
            "current_successor_entity_ids": None,
            "audience": "publishable",
            "as_of": as_of,
        })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)

    res = check_spine_churn(prior, current)
    assert res["passed"] is True
    assert res["priorSpineCount"] == 100
    assert res["currentSpineCount"] == 150
    assert res["addedCount"] == 50
    assert res["unexplainedChurnCount"] == 0
    assert res["causedChurnCount"] == 0
    assert res["totalChurnPct"] == 0.0
    assert res["spineShrinkageCount"] == 0
    assert _sql_guard_violations(prior, current) == 0


def test_caused_merge_with_redirect_and_lifecycle_event_below_threshold_passes(tmp_path: Path) -> None:
    prior_data = _base_dataset()
    curr_data = _base_dataset()

    superseded = _oid(2)
    target = _oid(1)
    for row in curr_data["organizations"]:
        if row["org_id"] == superseded:
            row["status"] = "merged"
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == superseded:
            row["status"] = "merged"
            row["resolution_status"] = "redirected"
            row["current_entity_id"] = target
    curr_data["entity_redirects"].append({
        "superseded_id": superseded,
        "entity_kind": "organization",
        "current_id": target,
        "reason": "merged",
        "since": date(2026, 12, 7),
    })
    curr_data["entity_lifecycle_events"].append({
        "event_id": f"{superseded}/merged/2026-12-07/{target}",
        "entity_id": superseded,
        "entity_kind": "organization",
        "event_kind": "merged",
        "effective_on": date(2026, 12, 7),
        "related_entity_id": target,
        "evidence": "audited corporate merger",
    })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)

    res = check_spine_churn(prior, current)
    assert res["passed"] is True
    assert res["unexplainedChurnCount"] == 0
    assert res["causedMergedCount"] == 1
    assert res["causedChurnCount"] == 1
    assert res["causedChurnPct"] == pytest.approx(0.01)
    assert _sql_guard_violations(prior, current) == 0


def test_caused_merge_with_redirect_and_positive_judgement_below_threshold_passes(tmp_path: Path) -> None:
    prior_data = _base_dataset()
    curr_data = _base_dataset()

    superseded = _pid(2)
    target = _pid(1)
    for row in curr_data["people"]:
        if row["person_id"] == superseded:
            row["status"] = "duplicate"
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == superseded:
            row["status"] = "duplicate"
            row["resolution_status"] = "redirected"
            row["current_entity_id"] = target
    curr_data["entity_redirects"].append({
        "superseded_id": superseded,
        "entity_kind": "person",
        "current_id": target,
        "reason": "duplicate",
        "since": date(2026, 12, 7),
    })
    # No lifecycle event here — cause is supplied solely by a current positive judgement linking their identifiers
    curr_data["entity_judgements"].append({
        "judgement_id": "jdg-0000000000000001",
        "entity_kind": "person",
        "left_source_system": "bioguide",
        "left_source_identifier": "P000001",
        "right_source_system": "bioguide",
        "right_source_identifier": "P000002",
        "judgement": "positive",
        "evidence_grade": "E3",
        "method_version": "owner-adjudication@2026-12-07",
        "actor": "owner:review",
        "created_at": datetime(2026, 12, 7, tzinfo=UTC),
        "retracted_at": None,
        "rationale": "Confirmed duplicate record.",
        "audience": "internal_evidence_only",
    })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)

    res = check_spine_churn(prior, current)
    assert res["passed"] is True
    assert res["unexplainedChurnCount"] == 0
    assert res["causedMergedCount"] == 1
    assert res["causedChurnPct"] == pytest.approx(0.01)
    assert _sql_guard_violations(prior, current) == 0


def test_caused_split_with_lifecycle_events_below_threshold_passes(tmp_path: Path) -> None:
    prior_data = _base_dataset()
    curr_data = _base_dataset()

    split_org = _oid(3)
    succ_a, succ_b = _oid(1), _oid(2)
    for row in curr_data["organizations"]:
        if row["org_id"] == split_org:
            row["status"] = "split"
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == split_org:
            row["status"] = "split"
            row["resolution_status"] = "split"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = f"{succ_a} {succ_b}"
            row["current_successor_entity_ids"] = f"{succ_a} {succ_b}"
    for succ in (succ_a, succ_b):
        curr_data["entity_lifecycle_events"].append({
            "event_id": f"{split_org}/split/2026-12-07/{succ}",
            "entity_id": split_org,
            "entity_kind": "organization",
            "event_kind": "split",
            "effective_on": date(2026, 12, 7),
            "related_entity_id": succ,
            "evidence": "statutory split",
        })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)

    res = check_spine_churn(prior, current)
    assert res["passed"] is True
    assert res["unexplainedChurnCount"] == 0
    assert res["causedSplitCount"] == 1
    assert res["causedChurnPct"] == pytest.approx(0.01)
    assert _sql_guard_violations(prior, current) == 0


# --- Fail-closed refusal scenarios ----------------------------------------------------


def test_unexplained_vanished_entity_id_is_refused(tmp_path: Path) -> None:
    prior_data = _base_dataset()
    curr_data = _base_dataset()

    dropped = _oid(10)
    curr_data["organizations"] = [r for r in curr_data["organizations"] if r["org_id"] != dropped]
    curr_data["entity_resolution"] = [r for r in curr_data["entity_resolution"] if r["entity_id"] != dropped]

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)

    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_info:
        check_spine_churn(prior, current)
    report_doc = exc_info.value.report
    assert report_doc["passed"] is False
    assert report_doc["unexplainedVanishedCount"] == 1
    assert dropped in report_doc["samples"]["unexplainedVanished"]
    assert _sql_guard_violations(prior, current) == 1

    # Even raising max_churn_pct to 1.0 never permits unexplained vanishing
    with pytest.raises(SpineChurnError, match="unexplained spine churn"):
        check_spine_churn(prior, current, max_churn_pct=1.0)


def test_unexplained_merge_without_redirect_or_cause_record_is_refused(tmp_path: Path) -> None:
    prior_data = _base_dataset()

    # Case 1: current_entity_id changes with NO entity_redirects row
    curr_no_redirect = _base_dataset()
    superseded = _oid(5)
    target = _oid(1)
    for row in curr_no_redirect["entity_resolution"]:
        if row["entity_id"] == superseded:
            row["status"] = "merged"
            row["resolution_status"] = "redirected"
            row["current_entity_id"] = target
    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current_1 = _write_release_dir(tmp_path / "current-no-redirect", curr_no_redirect)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc1:
        check_spine_churn(prior, current_1)
    assert exc1.value.report["unexplainedMergedCount"] == 1
    assert superseded in exc1.value.report["samples"]["unexplainedMerged"]
    assert _sql_guard_violations(prior, current_1) == 1

    # Case 2: entity_redirects exists, but NO lifecycle event and NO positive judgement
    curr_no_cause = _base_dataset()
    for row in curr_no_cause["entity_resolution"]:
        if row["entity_id"] == superseded:
            row["status"] = "merged"
            row["resolution_status"] = "redirected"
            row["current_entity_id"] = target
    curr_no_cause["entity_redirects"].append({
        "superseded_id": superseded,
        "entity_kind": "organization",
        "current_id": target,
        "reason": "merged",
        "since": date(2026, 12, 7),
    })
    # Add a retracted positive judgement to prove retracted judgements do NOT satisfy cause
    curr_no_cause["entity_judgements"].append({
        "judgement_id": "jdg-0000000000000002",
        "entity_kind": "organization",
        "left_source_system": "sec",
        "left_source_identifier": "0000000001",
        "right_source_system": "sec",
        "right_source_identifier": "0000000005",
        "judgement": "positive",
        "evidence_grade": "E4",
        "method_version": "matcher@1",
        "actor": "matcher:test",
        "created_at": datetime(2026, 12, 6, tzinfo=UTC),
        "retracted_at": datetime(2026, 12, 7, tzinfo=UTC),
        "rationale": "Retracted.",
        "audience": "internal_evidence_only",
    })
    current_2 = _write_release_dir(tmp_path / "current-no-cause", curr_no_cause)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc2:
        check_spine_churn(prior, current_2)
    assert exc2.value.report["unexplainedMergedCount"] == 1
    assert _sql_guard_violations(prior, current_2) == 1


def test_unexplained_split_without_lifecycle_event_is_refused(tmp_path: Path) -> None:
    prior_data = _base_dataset()
    curr_data = _base_dataset()

    target_org = _oid(7)
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == target_org:
            row["current_successor_entity_ids"] = f"{_oid(1)} {_oid(2)}"
    # Add an unrelated 'renamed' event — must NOT count as a split/transfer record
    curr_data["entity_lifecycle_events"].append({
        "event_id": f"{target_org}/renamed/2026-12-07",
        "entity_id": target_org,
        "entity_kind": "organization",
        "event_kind": "renamed",
        "effective_on": date(2026, 12, 7),
        "related_entity_id": None,
        "evidence": "rename only",
    })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)

    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_info:
        check_spine_churn(prior, current)
    assert exc_info.value.report["unexplainedSplitCount"] == 1
    assert target_org in exc_info.value.report["samples"]["unexplainedSplit"]
    assert _sql_guard_violations(prior, current) == 1


def test_mass_caused_churn_exceeding_threshold_is_refused_and_passes_when_overridden(tmp_path: Path) -> None:
    prior_data = _base_dataset(num_people=20, num_orgs=80)
    curr_data = _base_dataset(num_people=20, num_orgs=80)

    # 5 out of 100 entities (5.0% > 2.0% default) have fully caused merges
    target = _oid(1)
    for idx in range(2, 7):
        superseded = _oid(idx)
        for row in curr_data["organizations"]:
            if row["org_id"] == superseded:
                row["status"] = "merged"
        for row in curr_data["entity_resolution"]:
            if row["entity_id"] == superseded:
                row["status"] = "merged"
                row["resolution_status"] = "redirected"
                row["current_entity_id"] = target
        curr_data["entity_redirects"].append({
            "superseded_id": superseded,
            "entity_kind": "organization",
            "current_id": target,
            "reason": "merged",
            "since": date(2026, 12, 7),
        })
        curr_data["entity_lifecycle_events"].append({
            "event_id": f"{superseded}/merged/2026-12-07/{target}",
            "entity_id": superseded,
            "entity_kind": "organization",
            "event_kind": "merged",
            "effective_on": date(2026, 12, 7),
            "related_entity_id": target,
            "evidence": "audited bulk migration",
        })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)

    # Refused under default 2.0% threshold
    with pytest.raises(SpineChurnError, match="exceeds max_spine_churn_pct=2.00%") as exc_info:
        check_spine_churn(prior, current)
    assert exc_info.value.report["unexplainedChurnCount"] == 0
    assert exc_info.value.report["causedMergedCount"] == 5
    assert exc_info.value.report["causedChurnPct"] == pytest.approx(0.05)
    assert _sql_guard_violations(prior, current, max_churn_pct=0.02) == 5

    # Passes when explicitly overridden via parameter
    overridden = check_spine_churn(prior, current, max_churn_pct=0.06)
    assert overridden["passed"] is True
    assert overridden["causedMergedCount"] == 5
    assert overridden["maxSpineChurnPct"] == pytest.approx(0.06)
    assert _sql_guard_violations(prior, current, max_churn_pct=0.06) == 0

    # Passes when explicitly overridden via environment variable
    env_overridden = check_spine_churn(prior, current, environ={SPINE_CHURN_ENV_VAR: "0.05"})
    assert env_overridden["passed"] is True
    assert env_overridden["maxSpineChurnPct"] == pytest.approx(0.05)


# --- Refresh orchestrator fail-closed gate wiring -------------------------------------


def test_refresh_full_mode_enforces_spine_churn_brake_before_publish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from test_refresh import _make_synthetic_release, _populate_synthetic_external_artifacts, _stub_ddk_pass

    bundles_root, ledger_store, roster_root = _populate_synthetic_external_artifacts(tmp_path / "ext")
    monkeypatch.setattr("spicyentities.comment_follow.DEFAULT_PROFILE", tmp_path / "no-local-profile.json")
    monkeypatch.delenv("SPICYENTITIES_REFRESH_CONFIG", raising=False)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", str(bundles_root))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(ledger_store))
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", str(roster_root))
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    tail_ledger = write_fixture_ledger(tmp_path / "ledger")

    expected_items = len(report.load_challenge())
    monkeypatch.setattr(
        report,
        "check_challenge",
        lambda rel, *, lock=None, path=report.CHALLENGE_PATH: ({"items": expected_items, "violations": 0}, []),
    )
    monkeypatch.setattr(
        precision,
        "precision_gate",
        lambda *args, **kwargs: {"threshold": 0.99, "one_sided_lower": 0.996, "point": 0.999, "strata": 8, "release_rows": 100},
    )

    prior_rel = _make_synthetic_release(tmp_path / "prior-rel", fixture_only=False)
    curr_rel = _make_synthetic_release(tmp_path / "curr-rel", fixture_only=False)
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: curr_rel)

    # 1. Identical prior -> current passes and records spineChurnBrake metrics in refresh receipt
    ok_receipt = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-ok",
        publish=False,
        ledger_path=tail_ledger,
        prior_data_dir=prior_rel.data_dir,
    )
    assert ok_receipt["ok"] is True
    brake = ok_receipt["stages"]["verify"]["checks"]["spineChurnBrake"]
    assert brake["passed"] is True
    assert brake["unexplainedChurnCount"] == 0
    assert brake["totalChurnPct"] == 0.0

    # 2. Drop an entity from current organizations + entity-resolution -> aborts before publish!
    bad_rel = _make_synthetic_release(tmp_path / "bad-rel", fixture_only=False)
    orgs_path = bad_rel.data_dir / "tables/linked/organizations.parquet"
    res_path = bad_rel.data_dir / "tables/answers/entity-resolution.parquet"
    orgs_rows = [r for r in pq.read_table(orgs_path).to_pylist() if r["org_id"] != "org:0000000000000002"]
    res_rows = [r for r in pq.read_table(res_path).to_pylist() if r["entity_id"] != "org:0000000000000002"]
    pq.write_table(pa.Table.from_pylist(orgs_rows, schema=pq.read_schema(orgs_path)), orgs_path)
    pq.write_table(pa.Table.from_pylist(res_rows, schema=pq.read_schema(res_path)), res_path)
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: bad_rel)

    def _forbid_publish(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("publish must never be called when spine churn brake trips")

    monkeypatch.setattr(publish_public, "publish_catalog", _forbid_publish)
    monkeypatch.setattr(publish_public, "publish_export_to_r2", _forbid_publish)

    failed_receipt = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-fail",
        publish=True,
        ledger_path=tail_ledger,
        prior_data_dir=prior_rel.data_dir,
    )
    assert failed_receipt["ok"] is False
    assert failed_receipt["published"] is False
    assert failed_receipt["stages"]["verify"]["status"] == "failed"
    assert "SpineChurnError" in failed_receipt["stages"]["verify"]["error"]
    assert failed_receipt["stages"]["publish"]["status"] == "skipped"

    # 3. Failing spineChurnBrake recorded in release-summary.json aborts even without explicit prior_data_dir
    bad_summary_rel = _make_synthetic_release(
        tmp_path / "bad-summary-rel",
        fixture_only=False,
        summary_extra={"spineChurnBrake": {"passed": False, "unexplainedVanishedCount": 3}},
    )
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: bad_summary_rel)
    bad_summary_receipt = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-bad-summary",
        publish=True,
        ledger_path=tail_ledger,
    )
    assert bad_summary_receipt["ok"] is False
    assert bad_summary_receipt["stages"]["verify"]["status"] == "failed"
    assert "SpineChurnError" in bad_summary_receipt["stages"]["verify"]["error"]
    assert bad_summary_receipt["stages"]["publish"]["status"] == "skipped"


@pytest.mark.ddk_integration
def test_build_seed_release_spine_churn_brake_protects_accepted_selector(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json

    from spicyentities.ddk_backend import DdkSeedCatalogBackend
    from spicyentities.fixtures import build_fixture_ledger

    catalog = tmp_path / "catalog"
    backend = DdkSeedCatalogBackend()
    accepted = build.build_seed_release(catalog, backend=backend, first_release=True, fixture_only=True)
    summary_first = json.loads((accepted.data_dir / "release-summary.json").read_bytes())
    assert summary_first["spineChurnBrake"]["status"] == "skipped"

    # Clean rebuild against accepted release passes with 0.0% spine churn recorded in release-summary.json
    second = build.build_seed_release(catalog, backend=backend, overwrite=True, fixture_only=True)
    summary_second = json.loads((second.data_dir / "release-summary.json").read_bytes())
    assert summary_second["spineChurnBrake"]["passed"] is True
    assert summary_second["spineChurnBrake"]["totalChurnPct"] == 0.0

    # Mutate candidate to silently drop Quinn (without withdrawal event or redirect) -> SpineChurnError refuses!
    quinn = build_fixture_ledger().id_for("person", "fjc", "999999992")
    orig_seed_rows = build._seed_rows_by_dataset

    def drop_quinn(*args: Any, **kwargs: Any) -> dict[str, Any]:
        rows = orig_seed_rows(*args, **kwargs)
        rows["linked/people"] = [r for r in rows["linked/people"] if r["person_id"] != quinn]
        rows["linked/entity-identifiers"] = [r for r in rows["linked/entity-identifiers"] if r["person_id"] != quinn]
        rows["linked/entity-labels"] = [r for r in rows["linked/entity-labels"] if r["entity_id"] != quinn]
        rows["linked/entity-matches"] = [r for r in rows["linked/entity-matches"] if r["entity_id"] != quinn]
        return rows

    monkeypatch.setattr(build, "_seed_rows_by_dataset", drop_quinn)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_info:
        build.build_seed_release(catalog, backend=backend, overwrite=True, fixture_only=True)
    assert exc_info.value.report["unexplainedVanishedCount"] == 1
    assert quinn in exc_info.value.report["samples"]["unexplainedVanished"]
    # Accepted catalog selector remains untouched!
    assert catalog.resolve(strict=True) == second.catalog_dir


# --- Blind-review hardening regression tests (B3, W1, W3) -----------------------------


def test_intra_entity_judgement_spoof_and_null_related_merge_event_are_refused(tmp_path: Path) -> None:
    """B3 + W3: moving an identifier off a superseded entity cannot spoof a cross-entity judgement,
    and a merged lifecycle event with NULL related_entity_id cannot justify a merge."""
    prior_data = _base_dataset()
    superseded = _oid(5)
    target = _oid(1)
    # Prior: superseded owns BOTH sec:0000000005 and sec:9000000005.
    prior_data["entity_identifiers"].append({
        "entity_kind": "organization",
        "source_system": "sec",
        "source_identifier": "9000000005",
        "person_id": None,
        "org_id": superseded,
        "is_primary": False,
        "valid_from": None,
        "valid_through": None,
        "audience": "internal_evidence_only",
    })

    # Case 1: Intra-entity judgement (0000000005 ~ 9000000005) + moving 9000000005 to target in current
    curr_spoof = _base_dataset()
    curr_spoof["entity_identifiers"].append({
        "entity_kind": "organization",
        "source_system": "sec",
        "source_identifier": "9000000005",
        "person_id": None,
        "org_id": target,
        "is_primary": False,
        "valid_from": None,
        "valid_through": None,
        "audience": "internal_evidence_only",
    })
    for row in curr_spoof["organizations"]:
        if row["org_id"] == superseded:
            row["status"] = "merged"
    for row in curr_spoof["entity_resolution"]:
        if row["entity_id"] == superseded:
            row["status"] = "merged"
            row["resolution_status"] = "redirected"
            row["current_entity_id"] = target
    curr_spoof["entity_redirects"].append({
        "superseded_id": superseded,
        "entity_kind": "organization",
        "current_id": target,
        "reason": "merged",
        "since": date(2026, 12, 7),
    })
    curr_spoof["entity_judgements"].append({
        "judgement_id": "jdg-spoof-intra-entity",
        "entity_kind": "organization",
        "left_source_system": "sec",
        "left_source_identifier": "0000000005",
        "right_source_system": "sec",
        "right_source_identifier": "9000000005",
        "judgement": "positive",
        "evidence_grade": "E3",
        "method_version": "intra-entity@1",
        "actor": "matcher:test",
        "created_at": datetime(2026, 12, 6, tzinfo=UTC),
        "retracted_at": None,
        "rationale": "Intra-entity link originally on superseded.",
        "audience": "internal_evidence_only",
    })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current_spoof = _write_release_dir(tmp_path / "current-spoof", curr_spoof)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_spoof:
        check_spine_churn(prior, current_spoof)
    assert exc_spoof.value.report["unexplainedMergedCount"] == 1
    assert superseded in exc_spoof.value.report["samples"]["unexplainedMerged"]
    assert _sql_guard_violations(prior, current_spoof) == 1

    # Case 2: Redirect + merged lifecycle event with related_entity_id=None -> refused as unexplained_merged
    curr_null_rel = _base_dataset()
    for row in curr_null_rel["organizations"]:
        if row["org_id"] == superseded:
            row["status"] = "merged"
    for row in curr_null_rel["entity_resolution"]:
        if row["entity_id"] == superseded:
            row["status"] = "merged"
            row["resolution_status"] = "redirected"
            row["current_entity_id"] = target
    curr_null_rel["entity_redirects"].append({
        "superseded_id": superseded,
        "entity_kind": "organization",
        "current_id": target,
        "reason": "merged",
        "since": date(2026, 12, 7),
    })
    curr_null_rel["entity_lifecycle_events"].append({
        "event_id": f"{superseded}/merged/2026-12-07/null",
        "entity_id": superseded,
        "entity_kind": "organization",
        "event_kind": "merged",
        "effective_on": date(2026, 12, 7),
        "related_entity_id": None,
        "evidence": "missing target entity id",
    })
    current_null_rel = _write_release_dir(tmp_path / "current-null-rel", curr_null_rel)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_null_rel:
        check_spine_churn(prior, current_null_rel)
    assert exc_null_rel.value.report["unexplainedMergedCount"] == 1
    assert _sql_guard_violations(prior, current_null_rel) == 1


def test_silent_split_successor_wipe_is_refused_as_unexplained_split(tmp_path: Path) -> None:
    """B3: silently wiping successor_entity_ids/current_successor_entity_ids on a prior split entity trips the brake."""
    split_org = _oid(3)
    succ_a, succ_b = _oid(1), _oid(2)
    prior_data = _base_dataset()
    for row in prior_data["organizations"]:
        if row["org_id"] == split_org:
            row["status"] = "split"
    for row in prior_data["entity_resolution"]:
        if row["entity_id"] == split_org:
            row["status"] = "split"
            row["resolution_status"] = "split"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = f"{succ_a} {succ_b}"
            row["current_successor_entity_ids"] = f"{succ_a} {succ_b}"

    curr_data = _base_dataset()
    for row in curr_data["organizations"]:
        if row["org_id"] == split_org:
            row["status"] = "split"
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == split_org:
            row["status"] = "split"
            row["resolution_status"] = "split"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = None
            row["current_successor_entity_ids"] = None
    # Even if historical split events still sit in entity_lifecycle_events, wiping successors is unexplained!
    for succ in (succ_a, succ_b):
        curr_data["entity_lifecycle_events"].append({
            "event_id": f"{split_org}/split/2026-12-01/{succ}",
            "entity_id": split_org,
            "entity_kind": "organization",
            "event_kind": "split",
            "effective_on": date(2026, 12, 1),
            "related_entity_id": succ,
            "evidence": "historical split",
        })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_info:
        check_spine_churn(prior, current)
    assert exc_info.value.report["unexplainedSplitCount"] == 1
    assert split_org in exc_info.value.report["samples"]["unexplainedSplit"]
    assert _sql_guard_violations(prior, current) == 1


def test_silent_withdrawn_entity_resurrection_is_refused(tmp_path: Path) -> None:
    """B3: silently resurrecting a previously withdrawn (current_entity_id IS NULL) entity is unexplained churn."""
    withdrawn_org = _oid(4)
    prior_data = _base_dataset()
    for row in prior_data["organizations"]:
        if row["org_id"] == withdrawn_org:
            row["status"] = "withdrawn"
    for row in prior_data["entity_resolution"]:
        if row["entity_id"] == withdrawn_org:
            row["status"] = "withdrawn"
            row["resolution_status"] = "withdrawn"
            row["current_entity_id"] = None

    # Current silently turns the withdrawn org back into an active self-resolving entity.
    curr_data = _base_dataset()

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_info:
        check_spine_churn(prior, current)
    assert exc_info.value.report["unexplainedChurnCount"] == 1
    assert _sql_guard_violations(prior, current) == 1


def test_unbacked_extra_split_successor_token_is_refused(tmp_path: Path) -> None:
    """W3: every newly added successor token in a split must be explicitly backed by a split/transfer event."""
    split_org = _oid(3)
    succ_a, succ_b, unbacked_succ = _oid(1), _oid(2), _oid(9)
    prior_data = _base_dataset()
    curr_data = _base_dataset()
    for row in curr_data["organizations"]:
        if row["org_id"] == split_org:
            row["status"] = "split"
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == split_org:
            row["status"] = "split"
            row["resolution_status"] = "split"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = f"{succ_a} {succ_b} {unbacked_succ}"
            row["current_successor_entity_ids"] = f"{succ_a} {succ_b} {unbacked_succ}"
    # Only succ_a and succ_b have split events; unbacked_succ has NO lifecycle event!
    for succ in (succ_a, succ_b):
        curr_data["entity_lifecycle_events"].append({
            "event_id": f"{split_org}/split/2026-12-07/{succ}",
            "entity_id": split_org,
            "entity_kind": "organization",
            "event_kind": "split",
            "effective_on": date(2026, 12, 7),
            "related_entity_id": succ,
            "evidence": "statutory split",
        })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_info:
        check_spine_churn(prior, current)
    assert exc_info.value.report["unexplainedSplitCount"] == 1
    assert split_org in exc_info.value.report["samples"]["unexplainedSplit"]
    assert _sql_guard_violations(prior, current) == 1


def test_refresh_forwards_env_max_spine_churn_pct_into_stage2_build(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """W1: custom environ SPICYENTITIES_MAX_SPINE_CHURN_PCT reaches Stage 2 build_seed_release."""
    from test_refresh import _make_synthetic_release, _populate_synthetic_external_artifacts, _stub_ddk_pass

    bundles_root, ledger_store, roster_root = _populate_synthetic_external_artifacts(tmp_path / "ext")
    monkeypatch.setattr("spicyentities.comment_follow.DEFAULT_PROFILE", tmp_path / "no-local-profile.json")
    monkeypatch.delenv("SPICYENTITIES_REFRESH_CONFIG", raising=False)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", str(bundles_root))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(ledger_store))
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", str(roster_root))
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    tail_ledger = write_fixture_ledger(tmp_path / "ledger")

    expected_items = len(report.load_challenge())
    monkeypatch.setattr(
        report,
        "check_challenge",
        lambda rel, *, lock=None, path=report.CHALLENGE_PATH: ({"items": expected_items, "violations": 0}, []),
    )
    monkeypatch.setattr(
        precision,
        "precision_gate",
        lambda *args, **kwargs: {"threshold": 0.99, "one_sided_lower": 0.996, "point": 0.999, "strata": 8, "release_rows": 100},
    )

    prior_rel = _make_synthetic_release(tmp_path / "prior-rel", fixture_only=False)
    curr_rel = _make_synthetic_release(tmp_path / "curr-rel", fixture_only=False)
    seen_kwargs: list[dict[str, Any]] = []

    def _capture_build(*args: Any, **kwargs: Any) -> Any:
        seen_kwargs.append(dict(kwargs))
        return curr_rel

    monkeypatch.setattr(build, "build_seed_release", _capture_build)

    custom_env = {SPINE_CHURN_ENV_VAR: "0.075"}
    receipt = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-env",
        publish=False,
        ledger_path=tail_ledger,
        prior_data_dir=prior_rel.data_dir,
        environ=custom_env,
    )
    assert receipt["ok"] is True
    assert len(seen_kwargs) == 1
    assert seen_kwargs[0]["max_spine_churn_pct"] == pytest.approx(0.075)
    assert receipt["stages"]["verify"]["checks"]["spineChurnBrake"]["maxSpineChurnPct"] == pytest.approx(0.075)


def test_multi_hop_succession_walk_passes_as_caused_split(tmp_path: Path) -> None:
    """R2-B1: legitimate 2-hop succession walks (BOEMRE -> BOEM/BSEE -> MMA) pass as caused_split."""
    boemre, boem, bsee, mma = _oid(10), _oid(11), _oid(12), _oid(13)
    prior_data = _base_dataset(num_people=100, num_orgs=100)
    curr_data = _base_dataset(num_people=100, num_orgs=100)

    # Prior: BOEMRE already split into BOEM & BSEE (both active).
    for row in prior_data["organizations"]:
        if row["org_id"] == boemre:
            row["status"] = "split"
    for row in prior_data["entity_resolution"]:
        if row["entity_id"] == boemre:
            row["status"] = "split"
            row["resolution_status"] = "split"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = f"{boem} {bsee}"
            row["current_successor_entity_ids"] = f"{boem} {bsee}"
    for succ in (boem, bsee):
        ev = {
            "event_id": f"{boemre}/split/2011-10-01/{succ}",
            "entity_id": boemre,
            "entity_kind": "organization",
            "event_kind": "split",
            "effective_on": date(2011, 10, 1),
            "related_entity_id": succ,
            "evidence": "Secretarial Order 3299",
        }
        prior_data["entity_lifecycle_events"].append(dict(ev))
        curr_data["entity_lifecycle_events"].append(dict(ev))

    # Current: BOEM and BSEE both deactivate into MMA; BOEMRE's walked current_successor_entity_ids advances to MMA.
    for row in curr_data["organizations"]:
        if row["org_id"] == boemre:
            row["status"] = "split"
        elif row["org_id"] in (boem, bsee):
            row["status"] = "inactive"
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == boemre:
            row["status"] = "split"
            row["resolution_status"] = "split"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = f"{boem} {bsee}"
            row["current_successor_entity_ids"] = mma
        elif row["entity_id"] in (boem, bsee):
            row["status"] = "inactive"
            row["resolution_status"] = "succeeded"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = mma
            row["current_successor_entity_ids"] = mma
    for child in (boem, bsee):
        curr_data["entity_lifecycle_events"].append({
            "event_id": f"{child}/deactivated/2026-12-07/{mma}",
            "entity_id": child,
            "entity_kind": "organization",
            "event_kind": "deactivated",
            "effective_on": date(2026, 12, 7),
            "related_entity_id": mma,
            "evidence": "2-hop consolidation into MMA",
        })

    prior = _write_release_dir(tmp_path / "prior", prior_data)
    current = _write_release_dir(tmp_path / "current", curr_data)
    rep = check_spine_churn(prior, current, max_churn_pct=0.05)
    assert rep["passed"] is True
    assert rep["unexplainedChurnCount"] == 0
    assert rep["causedSplitCount"] == 3
    assert _sql_guard_violations(prior, current, max_churn_pct=0.05) == 0

    # Negative check: stuffing a 2-hop target directly into successor_entity_ids (skipping hop 1) MUST be refused.
    for row in curr_data["entity_resolution"]:
        if row["entity_id"] == boemre:
            row["successor_entity_ids"] = f"{boem} {bsee} {mma}"
    current_bad = _write_release_dir(tmp_path / "current-bad", curr_data)
    with pytest.raises(SpineChurnError, match="unexplained spine churn") as exc_info:
        check_spine_churn(prior, current_bad, max_churn_pct=1.0)
    assert exc_info.value.report["unexplainedSplitCount"] == 1
    assert boemre in exc_info.value.report["samples"]["unexplainedSplit"]
    assert _sql_guard_violations(prior, current_bad, max_churn_pct=1.0) == 1



