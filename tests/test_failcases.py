"""Every seed failure case is refused by its guard before a release is selected.

Set SPICYENTITIES_GATE_REJECTIONS_LOG to append each verbatim refusal to a log.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from spicyentities import build as seed_build
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from datetime import date, timedelta

import pyarrow.parquet as pq

from failcases.cases import CASES, retire_epa_as_split, withdraw_quinn
from spicyentities.build import SEED_PARAMETERS
from spicyentities.ledger import load_ledger


def _log(case_id: str, guards: tuple[str, ...], message: str) -> None:
    path = os.environ.get("SPICYENTITIES_GATE_REJECTIONS_LOG")
    if path:
        with Path(path).open("a", encoding="utf-8") as handle:
            handle.write(f"== {case_id}\nexpected: {', '.join(guards)}\nrefusal: {message}\n\n")


def _mutate(monkeypatch, mutation) -> None:
    seed_rows = seed_build._seed_rows_by_dataset

    def mutated(*args, **kwargs):
        rows = seed_rows(*args, **kwargs)
        mutation(rows, args[3])
        return rows

    monkeypatch.setattr(seed_build, "_seed_rows_by_dataset", mutated)


def _refusal(tmp_path, monkeypatch, mutation=None, project_path=None, *, catalog=None, overwrite=False) -> str:
    if mutation is not None:
        _mutate(monkeypatch, mutation)
    options = {"project_path": project_path} if project_path else {}
    catalog = catalog or tmp_path / "catalog"
    with pytest.raises(ValueError) as refused:
        build_seed_release(catalog, backend=DdkSeedCatalogBackend(), overwrite=overwrite, **options)
    if not overwrite:
        assert not catalog.exists()
    return str(refused.value)


def _copied_sql(tmp_path, name: str, old: str, new: str):
    project = write_catalog_declarations(tmp_path / "copied")
    sql = project.parent / "answers/sql" / name
    text = sql.read_text(encoding="utf-8")
    assert old in text
    sql.write_text(text.replace(old, new), encoding="utf-8")
    return project


@pytest.mark.ddk_integration
@pytest.mark.parametrize(("case_id", "guards", "mutation"), CASES, ids=[case[0] for case in CASES])
def test_seed_failure_case_is_refused_by_its_guard(tmp_path, monkeypatch, case_id, guards, mutation) -> None:
    message = _refusal(tmp_path, monkeypatch, mutation)
    _log(case_id, guards, message)
    for guard in guards:
        assert f"Quality counter {guard} for answers/entity-resolution failed" in message, message


@pytest.mark.ddk_integration
def test_crosswalk_projection_that_disagrees_with_the_index_is_refused(tmp_path, monkeypatch) -> None:
    project = _copied_sql(tmp_path, "person_crosswalk.sql",
                          "MIN(CASE WHEN source_system = 'bioguide' THEN source_identifier END) AS bioguide_id",
                          "CAST(NULL AS VARCHAR) AS bioguide_id")
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("crosswalk-column-disagrees-with-the-index", ("guard:crosswalk-agrees:bioguide_id",), message)
    assert "Quality counter guard:crosswalk-agrees:bioguide_id for answers/person-crosswalk failed" in message, message


@pytest.mark.ddk_integration
def test_rewriting_a_prior_release_judgement_is_refused(tmp_path, monkeypatch) -> None:
    catalog = tmp_path / "catalog"
    accepted = build_seed_release(catalog, backend=DdkSeedCatalogBackend())

    def regrade(rows, ledger):
        rows["linked/entity-judgements"][0]["evidence_grade"] = "E3"

    message = _refusal(tmp_path, monkeypatch, regrade, catalog=catalog, overwrite=True)
    _log("prior-release-judgement-regraded", ("guard:judgement-history-preserved",), message)
    assert "Quality counter guard:judgement-history-preserved for answers/entity-resolution failed" in message, message
    assert catalog.resolve(strict=True) == accepted.catalog_dir

    def drop(rows, ledger):
        del rows["linked/entity-judgements"][2]  # the retracted EIN-overlap positive

    monkeypatch.undo()
    message = _refusal(tmp_path, monkeypatch, drop, catalog=catalog, overwrite=True)
    _log("prior-release-judgement-deleted", ("guard:judgement-history-preserved",), message)
    assert "guard:judgement-history-preserved" in message, message

    def retract_and_append(rows, ledger):
        from datetime import UTC, datetime

        from spicyentities._seed_data import _judgement
        rows["linked/entity-judgements"][0]["retracted_at"] = datetime(2026, 11, 21, tzinfo=UTC)
        rows["linked/entity-judgements"].append(_judgement(
            "person", ("bioguide", "X999991"), ("fec_candidate", "H8CA99991"), "positive", "E3",
            created_at=datetime(2026, 11, 21, tzinfo=UTC), audience="publishable"))

    monkeypatch.undo()
    _mutate(monkeypatch, retract_and_append)
    retracted = build_seed_release(catalog, backend=DdkSeedCatalogBackend(), overwrite=True)
    rows = pq.read_table(retracted.data_dir / "tables/linked/entity-judgements.parquet").to_pylist()
    assert len(rows) == 5 and sum(row["retracted_at"] is None for row in rows) == 3


def _build_with(tmp_path, monkeypatch, mutation, project_path=None):
    _mutate(monkeypatch, mutation)
    options = {"project_path": project_path} if project_path else {}
    return build_seed_release(tmp_path / "catalog", backend=DdkSeedCatalogBackend(), **options)


@pytest.mark.ddk_integration
def test_split_and_withdrawn_entities_answer_with_no_current_entity(tmp_path, monkeypatch) -> None:
    ledger = load_ledger()
    successors = ("transportation-department", "justice-department")
    ids = {}

    def retire(rows, ledger):
        ids["epa"] = retire_epa_as_split(rows, ledger, successors)
        ids["quinn"] = withdraw_quinn(rows, ledger)

    release = _build_with(tmp_path, monkeypatch, retire)
    resolution = {row["entity_id"]: row for row in pq.read_table(
        release.data_dir / "tables/answers/entity-resolution.parquet").to_pylist()}
    split, withdrawn = resolution[ids["epa"]], resolution[ids["quinn"]]
    assert (split["resolution_status"], split["current_entity_id"]) == ("split", None)
    assert split["successor_entity_ids"] == " ".join(sorted(
        ledger.id_for("organization", "federal_agencies", slug) for slug in successors))
    assert (withdrawn["resolution_status"], withdrawn["current_entity_id"], withdrawn["successor_entity_ids"]) == (
        "withdrawn", None, None)


@pytest.mark.ddk_integration
def test_resolution_that_answers_a_retired_id_as_itself_is_refused(tmp_path, monkeypatch) -> None:
    project = _copied_sql(tmp_path, "entity_resolution.sql",
                          "    WHEN s.status IN ('merged', 'duplicate') THEN r.current_id\n",
                          "    WHEN s.status IN ('merged', 'duplicate') THEN r.current_id\n    ELSE s.entity_id\n")
    _mutate(monkeypatch, withdraw_quinn)
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("withdrawn-id-answers-as-itself", ("guard:resolution-answers",), message)
    assert "Quality counter guard:resolution-answers for answers/entity-resolution failed" in message, message


def _future_fec(rows, ledger) -> None:
    starts = date.fromisoformat(SEED_PARAMETERS["as_of"]) + timedelta(days=30)
    for row in rows["linked/entity-identifiers"]:
        if row["source_identifier"] == "H8CA99991":
            row["valid_from"] = starts


@pytest.mark.ddk_integration
def test_identifier_valid_from_next_month_is_not_current(tmp_path, monkeypatch) -> None:
    release = _build_with(tmp_path, monkeypatch, _future_fec)
    avery = load_ledger().id_for("person", "bioguide", "X999991")
    row, = (row for row in pq.read_table(release.data_dir / "tables/answers/person-crosswalk.parquet").to_pylist()
            if row["person_id"] == avery)
    assert (row["bioguide_id"], row["fec_candidate_id"], row["identifier_count"]) == ("X999991", None, 1)


@pytest.mark.ddk_integration
def test_crosswalk_ignoring_valid_from_is_refused(tmp_path, monkeypatch) -> None:
    project = _copied_sql(tmp_path, "person_crosswalk.sql",
                          "    AND (valid_from IS NULL OR valid_from <= CAST($as_of AS DATE))\n", "")
    _mutate(monkeypatch, _future_fec)
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("identifier-valid-next-month-projected-as-current", ("guard:crosswalk-agrees:fec_candidate_id",), message)
    assert "Quality counter guard:crosswalk-agrees:fec_candidate_id for answers/person-crosswalk failed" in message, message
