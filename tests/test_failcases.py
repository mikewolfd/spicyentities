"""Every seed failure case is refused by its guard before a release is selected.

Set SPICYENTITIES_GATE_REJECTIONS_LOG to append each verbatim refusal to a log.
"""

from __future__ import annotations

from datetime import date, timedelta
from functools import partial
import io
import json
import os
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicyentities import build as seed_build

from spicyentities.build import SEED_PARAMETERS, load_fixture_ledger, write_catalog_declarations
from spicyentities.build import build_seed_release as strict_build_seed_release
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.guards import relationship_episodes_guards, relationship_guards, witness_guards
from spicyentities.ledger import issue, load_ledger
from spicyentities.paths import CATALOG_PROJECT_PATH

from failcases.cases import CASES, retire_epa_as_split, withdraw_quinn

# Guards ride on the recipe output whose inputs they read; the relationship guards on the projection, the
# episode guards on relationship-episodes, and the witness guards on the witness answer.
GUARD_HOMES = {**{rule["name"]: "answers/projected-relationships" for rule in relationship_guards()},
               **{rule["name"]: "answers/relationship-episodes" for rule in relationship_episodes_guards()},
               **{rule["name"]: "answers/witness-appearance-decisions" for rule in witness_guards(0, 0)}}

# Guard failcases exercise every SQL guard in real DocSpec against the compact synthetic fixture catalog
# (zero Phase 2 artifacts / 991K-row ledger overhead); full 991K-row catalog verification lives in
# tests/test_full_catalog_build.py.
strict_fixture_build = partial(strict_build_seed_release, fixture_only=True)
build_seed_release = partial(strict_build_seed_release, first_release=True, fixture_only=True)


class _CachedDdkBackend(DdkSeedCatalogBackend):
    """Cache immutable project check/load results and DocSpecAdapter instances across failcases.

    Copied/mutated SQL projects under `tmp_path` always run uncached, and every DocSpec job and catalog
    build still executes live against real Parquet files and SQL guards (reusing `DocSpecAdapter` only
    avoids re-hashing the ~50MB DocSpec executable on every call).
    """

    def __init__(self) -> None:
        self._default_project = CATALOG_PROJECT_PATH.resolve()
        self._check_cache: dict[tuple[Path, tuple[Path, ...]], object] = {}
        self._load_cache: dict[tuple[Path, tuple[Path, ...]], object] = {}
        self._adapters: dict[tuple[str, tuple[tuple[str, int], ...], int], object] = {}

    def _adapter(self, docspec_bin: str, limits, *, evidence_dir: Path, timeout: int):
        from ddk.adapters.docspec import DocSpecAdapter

        key = (docspec_bin, tuple(sorted(dict(limits).items())), timeout)
        evidence_dir.mkdir(parents=True, exist_ok=True)
        adapter = self._adapters.get(key)
        if adapter is None:
            adapter = DocSpecAdapter(docspec_bin, dict(limits), evidence_dir=evidence_dir, timeout=timeout)
            self._adapters[key] = adapter
        else:
            adapter.evidence_dir = evidence_dir.resolve()
        return adapter

    def check_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]):
        key = (project_path.resolve(), permitted_roots)
        if key[0] == self._default_project:
            if key not in self._check_cache:
                self._check_cache[key] = super().check_project(project_path, permitted_roots=permitted_roots)
            return self._check_cache[key]
        return super().check_project(project_path, permitted_roots=permitted_roots)

    def load_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]):
        key = (project_path.resolve(), permitted_roots)
        if key[0] == self._default_project:
            if key not in self._load_cache:
                self._load_cache[key] = super().load_project(project_path, permitted_roots=permitted_roots)
            return self._load_cache[key]
        return super().load_project(project_path, permitted_roots=permitted_roots)

    def execute_job(
        self,
        docspec_bin: str,
        limits,
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec,
        input_digests,
        spec_path: Path,
    ):
        adapter = self._adapter(docspec_bin, limits, evidence_dir=evidence_dir, timeout=timeout)
        return adapter.execute(dict(job_spec), input_digests=dict(input_digests), spec_path=spec_path)

    def build_catalog(
        self,
        project_path: Path,
        *,
        metadata: Path,
        metadata_adapter: str,
        required_groups: tuple[str, ...],
        exports: tuple[str, ...],
        output: Path,
        current_selection: tuple[str, str],
        permitted_roots: tuple[Path, ...],
        docspec: str,
        docspec_limits,
        docspec_evidence_dir: Path,
    ):
        from ddk.catalog import build_catalog

        adapter = self._adapter(docspec, docspec_limits, evidence_dir=docspec_evidence_dir, timeout=120)
        return build_catalog(
            project_path,
            metadata=metadata,
            metadata_adapter=metadata_adapter,
            required_groups=required_groups,
            exports=exports,
            output=output,
            current_selection=current_selection,
            permitted_roots=permitted_roots,
            docspec=adapter,
            docspec_limits=dict(docspec_limits),
            docspec_evidence_dir=docspec_evidence_dir,
        )


_BACKEND = _CachedDdkBackend()


@pytest.fixture(scope="module")
def accepted_fixture_release(tmp_path_factory):
    """Unmodified accepted fixture catalog reused by read-only/refusing-overwrite history tests."""
    catalog = tmp_path_factory.mktemp("accepted-fixture") / "catalog"
    return catalog, build_seed_release(catalog, backend=_BACKEND)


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
        build_seed_release(catalog, backend=_BACKEND, overwrite=overwrite, **options)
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
        assert f"Quality counter {guard} for {GUARD_HOMES.get(guard, 'answers/entity-resolution')} failed" in message, message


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
    accepted = build_seed_release(catalog, backend=_BACKEND)

    def regrade(rows, ledger):
        # Downgrading evidence_grade (E4 -> E5) is refused under semantic verdict immutability (ss-8pyl).
        rows["linked/entity-judgements"][0]["evidence_grade"] = "E5"

    message = _refusal(tmp_path, monkeypatch, regrade, catalog=catalog, overwrite=True)
    _log("prior-release-judgement-regraded", ("guard:judgement-history-preserved",), message)
    assert "Quality counter guard:judgement-history-preserved for answers/entity-resolution failed" in message, message
    assert catalog.resolve(strict=True) == accepted.catalog_dir

    def flip_polarity(rows, ledger):
        rows["linked/entity-judgements"][0]["judgement"] = "unsure"

    monkeypatch.undo()
    message = _refusal(tmp_path, monkeypatch, flip_polarity, catalog=catalog, overwrite=True)
    _log("prior-release-judgement-polarity-flipped", ("guard:judgement-history-preserved",), message)
    assert "guard:judgement-history-preserved" in message, message

    def unretract(rows, ledger):
        rows["linked/entity-judgements"][2]["retracted_at"] = None  # the retracted EIN-overlap positive

    monkeypatch.undo()
    message = _refusal(tmp_path, monkeypatch, unretract, catalog=catalog, overwrite=True)
    _log("prior-release-judgement-unretracted", ("guard:judgement-history-preserved",), message)
    assert "guard:judgement-history-preserved" in message, message

    def drop(rows, ledger):
        del rows["linked/entity-judgements"][2]  # the retracted EIN-overlap positive

    monkeypatch.undo()
    message = _refusal(tmp_path, monkeypatch, drop, catalog=catalog, overwrite=True)
    _log("prior-release-judgement-deleted", ("guard:judgement-history-preserved",), message)
    assert "guard:judgement-history-preserved" in message, message

    def retract_and_append(rows, ledger):
        from datetime import UTC, datetime

        from spicyentities._seed_data import _judgement
        from spicyentities.guards import confidence_for_grade
        old_jid = rows["linked/entity-judgements"][0]["judgement_id"]
        rows["linked/entity-judgements"][0]["retracted_at"] = datetime(2026, 11, 21, tzinfo=UTC)
        replacement = _judgement(
            "person", ("bioguide", "X999991"), ("fec_candidate", "H8CA99991"), "positive", "E3",
            created_at=datetime(2026, 11, 21, tzinfo=UTC))
        rows["linked/entity-judgements"].append(replacement)
        for match in rows["linked/entity-matches"]:
            if match["judgement_id"] == old_jid:
                match.update(
                    judgement_id=replacement["judgement_id"],
                    evidence_grade=replacement["evidence_grade"],
                    method_version=replacement["method_version"],
                    confidence=confidence_for_grade(replacement["evidence_grade"]),
                )

    monkeypatch.undo()
    _mutate(monkeypatch, retract_and_append)
    retracted = build_seed_release(catalog, backend=_BACKEND, overwrite=True)
    rows = pq.read_table(retracted.data_dir / "tables/linked/entity-judgements.parquet").to_pylist()
    rows = [row for row in rows if not row["actor"].startswith(("reconciler:", "owner:"))]  # the constructed fixtures' judgements
    assert len(rows) == 6 and sum(row["retracted_at"] is None for row in rows) == 4


@pytest.mark.ddk_integration
def test_dropping_or_re_keying_a_settled_queue_row_is_refused(tmp_path, monkeypatch, accepted_fixture_release) -> None:
    """ss-7jtp: a closed queue row of the accepted release is the record of its settlement. A rebuild that drops it,
    or re-emits it under a new id (what a registry view bump did to the dual-code rows), refuses."""
    catalog, accepted = accepted_fixture_release
    manifest = json.loads((accepted.data_dir / "seed-manifest.json").read_bytes())
    assert manifest["priorReviewQueue"]["path"] == "prior/review-queue.empty.parquet"

    def re_key(rows, ledger):
        row = next(row for row in rows["linked/review-queue"] if row["queue_id"] == "rq-075b90c5ac694016")
        row["queue_id"] = "rq-07277d63543d2a57"  # the same settlement under a citation-derived new id

    message = _refusal(tmp_path, monkeypatch, re_key, catalog=catalog, overwrite=True)
    _log("settled-queue-row-re-keyed", ("guard:settled-queue-rows-preserved",), message)
    assert "Quality counter guard:settled-queue-rows-preserved for answers/entity-resolution failed" in message, message
    assert catalog.resolve(strict=True) == accepted.catalog_dir


def _build_with(tmp_path, monkeypatch, mutation, project_path=None):
    _mutate(monkeypatch, mutation)
    options = {"project_path": project_path} if project_path else {}
    return build_seed_release(tmp_path / "catalog", backend=_BACKEND, **options)


@pytest.mark.ddk_integration
def test_split_and_withdrawn_entities_answer_with_no_current_entity(tmp_path, monkeypatch) -> None:
    ledger = load_fixture_ledger()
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
                          "    WHEN s.status IN ('merged', 'duplicate', 'rekinded') THEN r.current_id\n",
                          "    WHEN s.status IN ('merged', 'duplicate', 'rekinded') THEN r.current_id\n    ELSE s.entity_id\n")
    _mutate(monkeypatch, withdraw_quinn)
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("withdrawn-id-answers-as-itself", ("guard:resolution-answers",), message)
    assert "Quality counter guard:resolution-answers for answers/entity-resolution failed" in message, message


@pytest.mark.ddk_integration
def test_redirected_internal_entity_elevated_to_publishable_is_refused(tmp_path, monkeypatch) -> None:
    """BLOCKER-2: reverting entity_resolution.sql to inherit redirect-target audience elevates an internal
    duplicate entity redirecting to a publishable person and must be refused by guard:redirected-audience-never-elevated."""
    project = _copied_sql(
        tmp_path,
        "entity_resolution.sql",
        "  CASE\n"
        "    WHEN s.audience = 'publishable' AND (r.superseded_id IS NULL OR r.current_audience = 'publishable')\n"
        "      THEN 'publishable'\n"
        "    ELSE 'internal_evidence_only'\n"
        "  END AS audience,\n",
        "  COALESCE(r.current_audience, s.audience) AS audience,\n",
    )

    def publish_morgan_target(rows, ledger) -> None:
        morgan = ledger.id_for("person", "bioguide", "X999992")
        for row in rows["linked/people"]:
            if row["person_id"] == morgan:
                row["audience"] = "publishable"

    message = _refusal(tmp_path, monkeypatch, publish_morgan_target, project_path=project)
    _log("redirected-internal-entity-elevated", ("guard:redirected-audience-never-elevated",), message)
    assert "Quality counter guard:redirected-audience-never-elevated for answers/entity-resolution failed" in message, message


@pytest.mark.ddk_integration
def test_succession_walk_cut_short_by_its_bound_is_refused(tmp_path, monkeypatch) -> None:
    # One hop reaches BOEM and BSEE from BOEMRE (568) but never MMA: the walk must refuse, not answer null.
    project = _copied_sql(tmp_path, "entity_resolution.sql", "  WHERE walk.hops < 8\n", "  WHERE walk.hops < 1\n")
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("succession-walk-cut-short-by-its-bound", ("guard:succession-walk-terminates",), message)
    assert "Quality counter guard:succession-walk-terminates for answers/entity-resolution failed" in message, message


def _future_transfer(rows, ledger) -> None:
    """EPA's functions pass to DOT a month after as_of: the walk must not follow a step not yet in effect."""
    epa = ledger.id_for("organization", "federal_agencies", "environmental-protection-agency")
    dot = ledger.id_for("organization", "federal_agencies", "transportation-department")
    on = date.fromisoformat(SEED_PARAMETERS["as_of"]) + timedelta(days=30)
    rows["linked/entity-lifecycle-events"].append({
        "event_id": f"{epa}/deactivated/{on}/{dot}", "entity_id": epa, "entity_kind": "organization",
        "event_kind": "deactivated", "effective_on": on, "related_entity_id": dot, "evidence": "failcase: future transfer"})


@pytest.mark.ddk_integration
def test_succession_walk_ignoring_as_of_is_refused(tmp_path, monkeypatch) -> None:
    project = _copied_sql(tmp_path, "entity_resolution.sql", "    AND effective_on <= CAST($as_of AS DATE)\n", "")
    _mutate(monkeypatch, _future_transfer)
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("succession-walk-follows-a-step-after-as-of", ("guard:succession-walk-terminates",), message)
    assert "Quality counter guard:succession-walk-terminates for answers/entity-resolution failed" in message, message


def _future_fec(rows, ledger) -> None:
    starts = date.fromisoformat(SEED_PARAMETERS["as_of"]) + timedelta(days=30)
    for row in rows["linked/entity-identifiers"]:
        if row["source_identifier"] == "H8CA99991":
            row["valid_from"] = starts
    # Matches name only identifiers current at as_of.
    rows["linked/entity-matches"][:] = [row for row in rows["linked/entity-matches"] if row["source_key"] != "H8CA99991"]


@pytest.mark.ddk_integration
def test_identifier_valid_from_next_month_is_not_current(tmp_path, monkeypatch) -> None:
    release = _build_with(tmp_path, monkeypatch, _future_fec)
    avery = load_fixture_ledger().id_for("person", "bioguide", "X999991")
    row, = (row for row in pq.read_table(release.data_dir / "tables/answers/person-crosswalk.parquet").to_pylist()
            if row["person_id"] == avery)
    assert (row["bioguide_id"], row["fec_candidate_id"], row["identifier_count"]) == ("X999991", None, 1)


@pytest.mark.ddk_integration
def test_crosswalk_ignoring_valid_from_is_refused(tmp_path, monkeypatch) -> None:
    project = _copied_sql(tmp_path, "person_crosswalk.sql",
                          "    AND (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))\n", "")
    _mutate(monkeypatch, _future_fec)
    message = _refusal(tmp_path, monkeypatch, project_path=project)
    _log("identifier-valid-next-month-projected-as-current", ("guard:crosswalk-agrees:fec_candidate_id",), message)
    assert "Quality counter guard:crosswalk-agrees:fec_candidate_id for answers/person-crosswalk failed" in message, message


@pytest.mark.ddk_integration
def test_first_release_needs_the_explicit_flag(tmp_path) -> None:
    with pytest.raises(ValueError, match="first_release=True"):
        strict_fixture_build(tmp_path / "catalog", backend=_BACKEND)
    release = build_seed_release(tmp_path / "catalog", backend=_BACKEND)
    manifest = json.loads((release.data_dir / "seed-manifest.json").read_bytes())
    assert manifest["priorJudgements"]["firstRelease"] is True
    assert manifest["priorJudgements"]["path"] == "prior/entity-judgements.first-release.parquet"
    receipt_path, = (release.data_dir / "evidence/job").glob("job-*/receipt.json")
    assert "entity-judgements.first-release.parquet" in receipt_path.read_text(encoding="utf-8")


def _accepted_judgements_file(release) -> Path:
    return release.data_dir / "tables/linked/entity-judgements.parquet"


@pytest.mark.ddk_integration
def test_missing_or_substituted_prior_judgements_refuse(monkeypatch, accepted_fixture_release) -> None:
    catalog, accepted = accepted_fixture_release
    accepted_file = _accepted_judgements_file(accepted)
    body = accepted_file.read_bytes()
    try:
        accepted_file.unlink()
        with pytest.raises(ValueError, match="judgements are missing") as refused:
            build_seed_release(catalog, backend=_BACKEND, overwrite=True)
        _log("accepted-judgements-file-deleted", ("prior judgements missing",), str(refused.value))

        # Other judgements, internally consistent but not the bytes the accepted lock pins.
        original = pq.read_table(io.BytesIO(body))
        pq.write_table(original.slice(0, original.num_rows - 1), accepted_file)
        with pytest.raises(ValueError, match="differ from the digest its lock pins") as refused:
            build_seed_release(catalog, backend=_BACKEND, overwrite=True)
        _log("accepted-judgements-file-substituted", ("prior judgements digest",), str(refused.value))
    finally:
        accepted_file.write_bytes(body)
    assert catalog.resolve(strict=True) == accepted.catalog_dir


@pytest.mark.ddk_integration
def test_privacy_correction_path_and_its_refusals(tmp_path, monkeypatch) -> None:
    from datetime import UTC, datetime

    from spicyentities._seed_data import _judgement
    catalog = tmp_path / "catalog"
    ledger = load_fixture_ledger()
    avery = ledger.id_for("person", "bioguide", "X999991")
    internal_pair = _judgement("person", ("fjc", "999999991"), ("fjc", "999999992"), "negative", "E4",
                               created_at=datetime(2026, 11, 16, tzinfo=UTC))

    def with_internal(rows, ledger):
        rows["linked/entity-judgements"].append(dict(internal_pair))
        # The dispute path needs an accepted PUBLIC person and judgement to correct; the fixtures default
        # to internal (ss-kssi R3), so the accepted release publishes Avery explicitly.
        for row in rows["linked/people"]:
            if row["person_id"] == avery:
                row["audience"] = "publishable"
        for row in rows["linked/entity-judgements"]:
            if "X999991" in (row["left_source_identifier"], row["right_source_identifier"]):
                row["audience"] = "publishable"

    _mutate(monkeypatch, with_internal)
    build_seed_release(catalog, backend=_BACKEND)
    monkeypatch.undo()

    def publish_internal(rows, ledger):
        rows["linked/entity-judgements"].append({**internal_pair, "audience": "publishable"})

    message = _refusal(tmp_path, monkeypatch, publish_internal, catalog=catalog, overwrite=True)
    _log("prior-judgement-audience-made-public", ("guard:judgement-audience-within-participants",), message)
    assert "guard:judgement-audience-within-participants" in message, message
    monkeypatch.undo()

    def correct(rows, ledger):
        with_internal(rows, ledger)
        for row in rows["linked/people"]:
            if row["person_id"] == avery:
                row["audience"] = "internal_evidence_only"
        retracted_ids: set[str] = set()
        for row in rows["linked/entity-judgements"]:
            if "X999991" in (row["left_source_identifier"], row["right_source_identifier"]):
                row.update(retracted_at=datetime(2026, 11, 21, tzinfo=UTC), audience="internal_evidence_only")
                retracted_ids.add(row["judgement_id"])
        rows["linked/entity-matches"][:] = [
            row for row in rows["linked/entity-matches"] if row["judgement_id"] not in retracted_ids
        ]

    _mutate(monkeypatch, correct)
    corrected = build_seed_release(catalog, backend=_BACKEND, overwrite=True)
    rows = pq.read_table(_accepted_judgements_file(corrected)).to_pylist()
    avery_row, = (row for row in rows if row["left_source_identifier"] == "X999991")
    assert (avery_row["audience"], avery_row["retracted_at"] is not None) == ("internal_evidence_only", True)


@pytest.mark.ddk_integration
def test_a_later_cms_rename_releases_green_with_the_same_entity(tmp_path, monkeypatch) -> None:
    ledger = load_fixture_ledger()
    cms_id = ledger.id_for("organization", "federal_agencies", "centers-for-medicare-medicaid-services")
    agencies_of = seed_build.seed_agencies

    def renamed(view, *args, **kwargs):
        agencies = agencies_of(view, *args, **kwargs)
        cms = next(row for row in agencies if row["short_name"] == "CMS")
        cms.update(successor_id=9045, succession_event_id="test#event:cms-rename", succession_date="2026-01-01")
        return [*agencies, {**cms, "id": 9045, "slug": "medicare-and-medicaid-administration",
                            "name": "Medicare and Medicaid Administration", "short_name": "MMADM",
                            # The view gives MMA to the Marine Minerals Administration (FR 627); the fiction takes
                            # an unused code and no bridged identifiers of its own.
                            "regulations_gov_code": "MMADM", "regulations_gov_codes": ["MMADM"], "extras": {},
                            "successor_id": None, "succession_event_id": None, "succession_date": None}]

    monkeypatch.setattr(seed_build, "seed_agencies", renamed)
    release = build_seed_release(tmp_path / "catalog", backend=_BACKEND)
    identifiers = pq.read_table(release.data_dir / "tables/linked/entity-identifiers.parquet").to_pylist()
    owners = {row["source_identifier"]: row["org_id"] for row in identifiers if row["entity_kind"] == "organization"}
    assert owners["medicare-and-medicaid-administration"] == owners["centers-for-medicare-medicaid-services"] == cms_id
    assert owners["health-care-finance-administration"] == owners["MMADM"] == owners["CMS"] == cms_id
    row, = (row for row in pq.read_table(release.data_dir / "tables/answers/organization-crosswalk.parquet").to_pylist()
            if row["org_id"] == cms_id)
    assert (row["agency_id"], row["agency_code"], row["canonical_name"]) == (
        "medicare-and-medicaid-administration", "MMADM", "Medicare and Medicaid Administration")


@pytest.mark.ddk_integration
def test_new_registrant_sharing_an_ein_gets_a_new_id(tmp_path, monkeypatch) -> None:
    ledger_copy = write_fixture_ledger(tmp_path / "ledger")
    registrant, = issue([("organization", "sec", "9999999977")], ledger_copy)
    sponsor = load_fixture_ledger().id_for("organization", "ein", "999999902")
    assert registrant != sponsor
    monkeypatch.setattr(seed_build, "load_fixture_ledger", lambda: load_ledger(ledger_copy))
    payloads = seed_build._seed_source_payloads

    def with_registrant():
        found = payloads()
        found["sec"][1].append({
            "cik": "9999999977", "company_name": "EXAMPLE MEDICAL HOLDINGS", "ticker": None, "sic_code": "8011",
            "ein": "999999902", "state_of_incorporation": "IL", "business_state": "IL", "country_code": "US",
        })
        return found

    def add(rows, ledger):
        rows["linked/organizations"].append({
            "org_id": registrant, "canonical_name": "EXAMPLE MEDICAL HOLDINGS", "org_kind": "public_company",
            "parent_org_id": None, "state": "IL", "country": "US",
            "status": "active", "audience": "internal_evidence_only"})
        rows["linked/entity-labels"].append({
            "entity_id": registrant, "label_kind": "canonical", "label": "EXAMPLE MEDICAL HOLDINGS", "tenure": 0,
            "entity_kind": "organization", "valid_from": None, "valid_through": None})
        rows["linked/entity-identifiers"].append({
            "entity_kind": "organization", "source_system": "sec", "source_identifier": "9999999977",
            "person_id": None, "org_id": registrant, "is_primary": True, "valid_from": None, "valid_through": None,
            "audience": "internal_evidence_only"})

    monkeypatch.setattr(seed_build, "_seed_source_payloads", with_registrant)
    release = _build_with(tmp_path, monkeypatch, add)
    identifiers = pq.read_table(release.data_dir / "tables/linked/entity-identifiers.parquet").to_pylist()
    assert {row["org_id"] for row in identifiers if (row["source_system"], row["source_identifier"]) == ("ein", "999999902")} == {sponsor}
