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
from failcases.cases import CASES


def _log(case_id: str, guards: tuple[str, ...], message: str) -> None:
    path = os.environ.get("SPICYENTITIES_GATE_REJECTIONS_LOG")
    if path:
        with Path(path).open("a", encoding="utf-8") as handle:
            handle.write(f"== {case_id}\nexpected: {', '.join(guards)}\nrefusal: {message}\n\n")


def _refusal(tmp_path, monkeypatch, mutation=None, project_path=None) -> str:
    if mutation is not None:
        seed_rows = seed_build._seed_rows_by_dataset

        def mutated(*args, **kwargs):
            rows = seed_rows(*args, **kwargs)
            mutation(rows, args[3])
            return rows

        monkeypatch.setattr(seed_build, "_seed_rows_by_dataset", mutated)
    options = {"project_path": project_path} if project_path else {}
    with pytest.raises(ValueError) as refused:
        build_seed_release(tmp_path / "catalog", backend=DdkSeedCatalogBackend(), **options)
    assert not (tmp_path / "catalog").exists()
    return str(refused.value)


@pytest.mark.ddk_integration
@pytest.mark.parametrize(("case_id", "guards", "mutation"), CASES, ids=[case[0] for case in CASES])
def test_seed_failure_case_is_refused_by_its_guard(tmp_path, monkeypatch, case_id, guards, mutation) -> None:
    message = _refusal(tmp_path, monkeypatch, mutation)
    _log(case_id, guards, message)
    for guard in guards:
        assert f"Quality counter {guard} for answers/entity-resolution failed" in message, message


@pytest.mark.ddk_integration
def test_crosswalk_projection_that_disagrees_with_the_index_is_refused(tmp_path, monkeypatch) -> None:
    project = write_catalog_declarations(tmp_path / "copied")
    sql = project.parent / "answers/sql/person_crosswalk.sql"
    text = sql.read_text(encoding="utf-8")
    broken = text.replace("MIN(CASE WHEN source_system = 'bioguide' THEN source_identifier END) AS bioguide_id",
                          "CAST(NULL AS VARCHAR) AS bioguide_id")
    assert broken != text
    sql.write_text(broken, encoding="utf-8")
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("crosswalk-column-disagrees-with-the-index", ("guard:crosswalk-agrees:bioguide_id",), message)
    assert "Quality counter guard:crosswalk-agrees:bioguide_id for answers/person-crosswalk failed" in message, message
