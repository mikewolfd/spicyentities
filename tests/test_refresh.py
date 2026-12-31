"""Unit, fail-closed, workflow-contract, and live smoke tests for `spicyentities.refresh`."""

from __future__ import annotations

import hashlib
import json
import sys
import types
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from moto import mock_aws

from spicyentities import build, bundles, irs_roster, ledger, precision, publish_public, refresh, report, sources
from spicyentities import comment_follow
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.paths import REPO_ROOT

WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "release-refresh.yml"


@pytest.fixture(autouse=True)
def isolate_local_profile(tmp_path, monkeypatch):
    """Synthetic refreshes must never open a developer's actual comment selection."""
    monkeypatch.setattr(comment_follow, "DEFAULT_PROFILE", tmp_path / "refresh.json")
    monkeypatch.delenv("SPICYENTITIES_REFRESH_CONFIG", raising=False)


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_pq(path: Path, table: pa.Table) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return _sha256_file(path)


def _make_synthetic_release(
    root: Path,
    *,
    release_id: str = "urn:spicyentities:release:seed-v30:feedface0001",
    fixture_only: bool = True,
    summary_extra: dict[str, Any] | None = None,
) -> build.SeedReleaseResult:
    """Create a minimal valid compiled catalog with both publishable and internal rows."""
    cat_dir = root / "catalog"
    data_dir = root / "data"
    cat_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    people = pa.table(
        {
            "person_id": ["person:0000000000000001", "person:9999999999999999"],
            "canonical_name": ["Pelosi, Nancy", "Private Witness"],
            "normalized_name": ["nancy pelosi", "private witness"],
            "birth_year": pa.array([1940, 1981], type=pa.int32()),
            "primary_role": ["legislator", "witness"],
            "status": ["active", "active"],
            "audience": ["publishable", "internal_evidence_only"],
        }
    )
    organizations = pa.table(
        {
            "org_id": ["org:0000000000000001", "org:0000000000000002", "org:9999999999999999"],
            "canonical_name": ["Alpha Corp", "Beta Sub LLC", "Private Trust"],
            "org_kind": ["corporation", "corporation", "corporation"],
            "parent_org_id": [None, "org:0000000000000001", None],
            "state": ["DE", "CA", "NV"],
            "country": ["US", "US", "US"],
            "status": ["active", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
        }
    )
    entity_resolution = pa.table(
        {
            "entity_id": [
                "person:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000002",
                "person:9999999999999999",
            ],
            "entity_kind": ["person", "organization", "organization", "person"],
            "status": ["active", "active", "active", "active"],
            "resolution_status": ["current", "current", "current", "current"],
            "current_entity_id": [
                "person:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000002",
                "person:9999999999999999",
            ],
            "successor_entity_ids": pa.array([None, None, None, None], type=pa.string()),
            "current_successor_entity_ids": pa.array([None, None, None, None], type=pa.string()),
            "audience": ["publishable", "publishable", "publishable", "internal_evidence_only"],
            "as_of": [date(2026, 12, 6)] * 4,
        }
    )
    person_crosswalk = pa.table(
        {
            "person_id": ["person:0000000000000001", "person:9999999999999999"],
            "canonical_name": ["Pelosi, Nancy", "Private Witness"],
            "status": ["active", "active"],
            "bioguide_id": ["P000197", None],
            "audience": ["publishable", "internal_evidence_only"],
        }
    )
    organization_crosswalk = pa.table(
        {
            "org_id": ["org:0000000000000001", "org:0000000000000002", "org:9999999999999999"],
            "canonical_name": ["Alpha Corp", "Beta Sub LLC", "Private Trust"],
            "org_kind": ["corporation", "corporation", "corporation"],
            "parent_org_id": [None, "org:0000000000000001", None],
            "status": ["active", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
        }
    )
    entity_identifiers = pa.table(
        {
            "entity_kind": ["person", "person", "person", "organization", "organization"],
            "source_system": ["bioguide", "wikidata", "ct_witness_appearance", "sec_cik", "lda_registrant"],
            "source_identifier": ["P000197", "Q170581", "ct:wit:priv", "0000123456", "R-200"],
            "person_id": ["person:0000000000000001", "person:0000000000000001", "person:9999999999999999", None, None],
            "org_id": [None, None, None, "org:0000000000000001", "org:0000000000000002"],
            "is_primary": [True, False, True, True, True],
            "valid_from": pa.array([None] * 5, type=pa.date32()),
            "valid_through": pa.array([None] * 5, type=pa.date32()),
        }
    )
    entity_labels = pa.table(
        {
            "entity_id": ["person:0000000000000001", "org:0000000000000001", "person:9999999999999999"],
            "label_kind": ["canonical", "canonical", "canonical"],
            "label": ["Pelosi, Nancy", "Alpha Corp", "Private Witness"],
            "tenure": ["", "", ""],
            "entity_kind": ["person", "organization", "person"],
            "valid_from": pa.array([None] * 3, type=pa.date32()),
            "valid_through": pa.array([None] * 3, type=pa.date32()),
        }
    )
    entity_lifecycle_events = pa.table(
        {
            "event_id": ["ev:1"],
            "entity_id": ["org:0000000000000001"],
            "entity_kind": ["organization"],
            "event_kind": ["created"],
            "effective_on": [date(2020, 1, 1)],
            "related_entity_id": pa.array([None], type=pa.string()),
            "evidence": ["seed:test#1"],
        }
    )
    entity_redirects = pa.table(
        {
            "superseded_id": pa.array([], type=pa.string()),
            "entity_kind": pa.array([], type=pa.string()),
            "current_id": pa.array([], type=pa.string()),
            "reason": pa.array([], type=pa.string()),
            "since": pa.array([], type=pa.date32()),
        }
    )
    now_ts = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
    ej_schema = pa.schema(
        [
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
        ]
    )
    entity_judgements = pa.Table.from_pylist(
        [
            {
                "judgement_id": "j:1",
                "entity_kind": "person",
                "left_source_system": "bioguide",
                "left_source_identifier": "P000197",
                "right_source_system": "wikidata",
                "right_source_identifier": "Q170581",
                "judgement": "positive",
                "evidence_grade": "E3",
                "method_version": "wikidata@2026-12-04",
                "actor": "pipeline",
                "created_at": now_ts,
                "retracted_at": None,
                "rationale": "matched",
                "audience": "publishable",
            },
            {
                "judgement_id": "j:2",
                "entity_kind": "person",
                "left_source_system": "bioguide",
                "left_source_identifier": "P000197",
                "right_source_system": "ct_witness_appearance",
                "right_source_identifier": "ct:wit:priv",
                "judgement": "negative",
                "evidence_grade": "E4",
                "method_version": "review@1",
                "actor": "owner:adjudication",
                "created_at": now_ts,
                "retracted_at": None,
                "rationale": "distinct",
                "audience": "internal_evidence_only",
            },
        ],
        schema=ej_schema,
    )
    projected_relationships = pa.table(
        {
            "relationship_key": ["rk:1", "rk:priv"],
            "as_of": [date(2026, 12, 6), date(2026, 12, 6)],
            "relationship_type": ["ultimate_parent", "employed_by"],
            "subject_kind": ["organization", "person"],
            "subject_system": ["lda_registrant", "ct_witness_appearance"],
            "subject_identifier": ["R-200", "ct:wit:priv"],
            "subject_entity_id": ["org:0000000000000002", "person:9999999999999999"],
            "object_kind": ["organization", "organization"],
            "object_system": ["sec_cik", "sec_cik"],
            "object_identifier": ["0000123456", "0000123456"],
            "object_entity_id": ["org:0000000000000001", "org:0000000000000001"],
            "role_detail": ["subsidiary", "staff"],
            "valid_from": [date(2022, 1, 1), date(2023, 1, 1)],
            "valid_through": pa.array([None, None], type=pa.date32()),
            "is_current": [True, True],
            "assumed_open": [True, True],
            "asserted_by": ["sec:ex21", "ct:witness_title"],
            "episode_count": [1, 1],
            "conflict": [False, False],
            "audience": ["publishable", "internal_evidence_only"],
        }
    )
    witness_appearance_decisions = pa.table(
        {
            "decision_event_id": pa.array(["wd:priv"], type=pa.string()),
            "as_of": [date(2026, 12, 6)],
            "decision": ["quarantined"],
            "rule": ["hold_v1"],
            "witness_key": ["ct:wit:priv"],
            "lda_lobbyist_id": pa.array([None], type=pa.string()),
            "audience": ["internal_evidence_only"],
        }
    )

    tables = [
        ("linked", "people.parquet", people),
        ("linked", "organizations.parquet", organizations),
        ("answers", "entity-resolution.parquet", entity_resolution),
        ("answers", "person-crosswalk.parquet", person_crosswalk),
        ("answers", "organization-crosswalk.parquet", organization_crosswalk),
        ("linked", "entity-identifiers.parquet", entity_identifiers),
        ("linked", "entity-labels.parquet", entity_labels),
        ("linked", "entity-lifecycle-events.parquet", entity_lifecycle_events),
        ("linked", "entity-redirects.parquet", entity_redirects),
        ("linked", "entity-judgements.parquet", entity_judgements),
        ("answers", "projected-relationships.parquet", projected_relationships),
        ("answers", "witness-appearance-decisions.parquet", witness_appearance_decisions),
    ]
    versions: list[dict[str, Any]] = []
    bindings: dict[str, str] = {}
    row_counts: dict[str, int] = {}
    for layer, fname, tbl in tables:
        dest = data_dir / "tables" / layer / fname
        digest = _write_pq(dest, tbl)
        alias = f"{layer}/{fname.removesuffix('.parquet')}"
        versions.append({"dataset": alias, "reference": {"value": {"sha256": digest}}})
        bindings[alias] = f"urn:spicyentities:version:{alias.replace('/', ':')}:{digest[:16]}"
        row_counts[alias] = tbl.num_rows

    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_path.write_text(json.dumps({"releases": [{"id": release_id}], "versions": versions}, indent=2), encoding="utf-8")
    ddk_sha = _sha256_file(ddk_path)

    lock_path = cat_dir / "catalog.lock.json"
    lock_path.write_text(
        json.dumps(
            {
                "schemaVersion": "1.0",
                "files": [],
                "extensions": {"urn:ddk:catalog:output-set": [{"path": "catalog.ddk.json", "sha256": ddk_sha}]},
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    lock_sha = _sha256_file(lock_path)

    summary_doc: dict[str, Any] = {
        "catalogId": build.CATALOG_URN,
        "releaseId": release_id,
        "lockSha256": lock_sha,
        **({"fixtureOnly": True} if fixture_only else {}),
        **(summary_extra or {}),
    }
    (data_dir / "release-summary.json").write_text(json.dumps(summary_doc, indent=2), encoding="utf-8")

    return build.SeedReleaseResult(
        catalog_dir=cat_dir,
        data_dir=data_dir,
        lock_sha256=lock_sha,
        catalog_sha256=ddk_sha,
        release_id=release_id,
        bindings=bindings,
        row_counts=row_counts,
        report={"decision": "passed"},
        catalog_selector=cat_dir,
        data_selector=data_dir,
    )


def _populate_synthetic_external_artifacts(root: Path) -> tuple[Path, Path, Path]:
    """Create stub files for every pinned Phase 2 bundle, sealed ledger shard, and IRS EO BMF table under `root`."""
    bundles_root = root / "bundles"
    pin_doc = json.loads(bundles.PIN_PATH.read_bytes())
    for entry in pin_doc["files"]:
        target = bundles_root / entry["path"]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"")

    ledger_store = root / "ledger-store"
    manifest = ledger.read_manifest(ledger.LEDGER_PATH)
    for shard in manifest.shards:
        target = ledger_store / "shards" / shard.file_name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"")

    roster_root = root / "irs-eo-bmf"
    roster_pin_doc = json.loads(irs_roster.PIN_PATH.read_bytes())
    for entry in roster_pin_doc["files"]:
        target = roster_root / entry["path"]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"")

    return bundles_root, ledger_store, roster_root


def _stub_ddk_pass(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
    return {
        "ok": True,
        "status": "passed",
        "decision": "passed",
        "checksTotal": 1,
        "failedChecks": [],
        "operationalErrors": [],
    }


# -- `check` subcommand tests --------------------------------------------------------------------


def test_check_zero_artifacts_mode_succeeds_with_structured_receipt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", "/nonexistent")
    report_path = tmp_path / "check-zero.json"

    rc = refresh.main(["check", "--json-report", str(report_path)])

    assert rc == 0
    assert report_path.is_file()
    receipt = json.loads(report_path.read_text(encoding="utf-8"))
    stdout_doc = json.loads(capsys.readouterr().out)
    assert receipt == stdout_doc
    assert receipt["command"] == "check"
    assert receipt["schemaVersion"] == refresh.SCHEMA_VERSION
    assert receipt["ok"] is True
    assert receipt["externalArtifactsAvailable"] is False
    assert receipt["checks"]["ddk"]["ok"] is True
    assert receipt["checks"]["retiredHosts"]["ok"] is True
    assert receipt["checks"]["retiredHosts"]["hits"] == []
    assert receipt["checks"]["acquisitionsAndPins"]["ok"] is True
    assert receipt["checks"]["acquisitionsAndPins"]["registeredSources"] >= 15
    assert len(receipt["checks"]["acquisitionsAndPins"]["fixturePins"]) >= 2
    assert receipt["checks"]["upstreamNetwork"]["status"] == "skipped"
    assert receipt["checks"]["externalArtifacts"]["ok"] is True
    assert receipt["checks"]["externalArtifacts"]["externalArtifactsAvailable"] is False
    assert receipt["checks"]["externalArtifacts"]["irsRoster"]["total"] == 2
    assert receipt["checks"]["externalArtifacts"]["irsRoster"]["present"] == 0
    assert receipt["checks"]["externalArtifacts"]["irsRoster"]["missing"] == 2


def test_check_local_artifacts_mode_succeeds_and_reports_available(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bundles_root, ledger_store, roster_root = _populate_synthetic_external_artifacts(tmp_path)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", str(bundles_root))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(ledger_store))
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", str(roster_root))
    report_path = tmp_path / "check-local.json"

    rc = refresh.main(["check", "--json-report", str(report_path)])

    assert rc == 0
    receipt = json.loads(report_path.read_text(encoding="utf-8"))
    assert json.loads(capsys.readouterr().out) == receipt
    assert receipt["ok"] is True
    assert receipt["externalArtifactsAvailable"] is True
    ext = receipt["checks"]["externalArtifacts"]
    assert ext["bundles"]["missing"] == 0
    assert ext["bundles"]["present"] == ext["bundles"]["total"]
    assert ext["ledgerShards"]["missing"] == 0
    assert ext["ledgerShards"]["present"] == ext["ledgerShards"]["total"]
    assert ext["irsRoster"]["missing"] == 0
    assert ext["irsRoster"]["present"] == ext["irsRoster"]["total"] == 2

    # Missing IRS EO BMF roster flips externalArtifactsAvailable to False even when bundles and shards are present.
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", "/nonexistent")
    missing_roster_ext = refresh.check_external_artifacts()
    assert missing_roster_ext["externalArtifactsAvailable"] is False
    assert missing_roster_ext["irsRoster"]["missing"] == 2


def test_check_network_warn_only_vs_strict_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)

    def flaky_503(method: str, url: str, headers: Any, data: Any) -> sources.Response:
        return sources.Response(status=503, headers={"content-type": "text/plain"}, body=b"Service Unavailable", url=url)

    warn_receipt = refresh.run_check(check_network=True, strict_network=False, fetch=flaky_503)
    assert warn_receipt["ok"] is True
    assert warn_receipt["checks"]["upstreamNetwork"]["status"] == "warn"
    assert warn_receipt["checks"]["upstreamNetwork"]["baselineMode"] == "reachability-only"
    assert warn_receipt["checks"]["upstreamNetwork"]["alerts"]
    assert warn_receipt["warnings"]

    strict_receipt = refresh.run_check(check_network=True, strict_network=True, fetch=flaky_503)
    assert strict_receipt["ok"] is False
    assert strict_receipt["checks"]["upstreamNetwork"]["status"] == "failed"

    def healthy_fetch(method: str, url: str, headers: Any, data: Any) -> sources.Response:
        if "sparql" in url:
            body = json.dumps({"results": {"bindings": [{"n": {"value": "13063"}}]}}).encode("utf-8")
            if data and b"DeprecatedRank" in data:
                body = json.dumps({"results": {"bindings": [{"n": {"value": "3"}}]}}).encode("utf-8")
            elif data and b"P12000" in data:
                body = json.dumps({"results": {"bindings": [{"n": {"value": "4029"}}]}}).encode("utf-8")
            elif data and b"P1839" in data:
                body = json.dumps({"results": {"bindings": [{"n": {"value": "1349"}}]}}).encode("utf-8")
            elif data and b"P6782" in data:
                body = json.dumps({"results": {"bindings": [{"n": {"value": "3226"}}]}}).encode("utf-8")
            elif data and b"P1771" in data:
                body = json.dumps({"results": {"bindings": [{"n": {"value": "3860"}}]}}).encode("utf-8")
            return sources.Response(status=200, headers={"content-type": "application/sparql-results+json"}, body=body, url=url)
        return sources.Response(status=200, headers={"content-type": "application/json"}, body=b"{}", url=url)

    ok_receipt = refresh.run_check(check_network=True, strict_network=True, fetch=healthy_fetch)
    assert ok_receipt["ok"] is True
    assert ok_receipt["checks"]["upstreamNetwork"]["status"] == "passed"
    assert ok_receipt["checks"]["upstreamNetwork"]["alerts"] == []


# -- `run` subcommand & fail-closed behavior tests -----------------------------------------------


def test_run_fixture_dry_run_with_real_public_audit_and_optional_sidecar(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    release = _make_synthetic_release(tmp_path / "built", fixture_only=True)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)

    sidecar_calls: list[dict[str, Any]] = []
    fake_sidecar = types.ModuleType("spicyentities.ddk_sidecar")

    def _fake_publish_sidecar(
        catalog_dir: Path,
        *,
        bucket: str,
        prefix: str,
        dry_run: bool = False,
        expected_lock_sha256: str | None = None,
    ) -> dict[str, Any]:
        sidecar_calls.append(
            {
                "catalog_dir": catalog_dir,
                "bucket": bucket,
                "prefix": prefix,
                "dry_run": dry_run,
                "expected_lock_sha256": expected_lock_sha256,
            }
        )
        return {"dryRun": dry_run, "prefix": prefix, "plannedKeys": [f"{prefix}/catalog.lock.json"]}

    fake_sidecar.publish_sidecar = _fake_publish_sidecar  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "spicyentities.ddk_sidecar", fake_sidecar)

    report_path = tmp_path / "run-dry.json"
    rc = refresh.main(
        ["run", "--mode", "fixture", "--skip-failcases", "--output", str(tmp_path / "out-cat"), "--json-report", str(report_path)]
    )

    assert rc == 0
    receipt = json.loads(report_path.read_text(encoding="utf-8"))
    assert json.loads(capsys.readouterr().out) == receipt
    assert receipt["ok"] is True
    assert receipt["dryRun"] is True
    assert receipt["published"] is False
    assert receipt["stages"]["preflight"]["status"] == "passed"
    assert receipt["stages"]["build"]["status"] == "passed"
    assert receipt["stages"]["verify"]["status"] == "passed"
    audit = receipt["stages"]["verify"]["checks"]["publicExportAudit"]
    assert audit["tablesExported"] == 12
    assert audit["publishablePeople"] == 1
    assert audit["publishableOrganizations"] == 2
    assert audit["publishableRelationships"] == 1
    assert audit["internalRowsDropped"] > 0
    pub = receipt["stages"]["publish"]
    assert pub["status"] == "dry-run"
    assert pub["published"] is False
    assert pub["publicRelease"]["plannedManifestKey"] is None
    assert pub["publicRelease"]["plannedManifestV2Key"] == "spicyentities/publication.v2.json"
    assert pub["publicRelease"]["resolver"]["releaseId"] == audit["releaseId"]
    assert pub["publicRelease"]["resolver"]["publicationSha256"] == audit["publicationSha256"]
    assert pub["publicRelease"]["resolver"]["publicationV2Sha256"] == audit["publicationV2Sha256"]
    assert pub["ddkSidecar"]["available"] is True
    assert pub["ddkSidecar"]["status"] == "dry-run"
    assert pub["ddkSidecar"]["prefix"] == "ddk-catalogs/spicyentities"
    assert len(sidecar_calls) == 1
    assert sidecar_calls[0]["dry_run"] is True


def test_run_fail_closed_on_preflight_failure_never_calls_build_or_publish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        refresh,
        "check_ddk_project",
        lambda **kwargs: {
            "ok": False,
            "status": "failed",
            "decision": "failed",
            "checksTotal": 1,
            "failedChecks": ["core.policies/planted"],
            "operationalErrors": [],
        },
    )

    def _forbid(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Downstream stage must never run after preflight failure")

    monkeypatch.setattr(build, "build_seed_release", _forbid)
    monkeypatch.setattr(publish_public, "publish_catalog", _forbid)
    monkeypatch.setattr(publish_public, "publish_export_to_r2", _forbid)

    report_path = tmp_path / "fail-preflight.json"
    rc = refresh.main(
        ["run", "--mode", "fixture", "--skip-failcases", "--publish", "--json-report", str(report_path)]
    )

    assert rc == 1
    receipt = json.loads(report_path.read_text(encoding="utf-8"))
    assert receipt["ok"] is False
    assert receipt["published"] is False
    assert receipt["stages"]["preflight"]["status"] == "failed"
    assert receipt["stages"]["build"]["status"] == "skipped"
    assert receipt["stages"]["verify"]["status"] == "skipped"
    assert receipt["stages"]["publish"]["status"] == "skipped"


def test_run_fail_closed_on_audit_failure_never_calls_publish(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = _make_synthetic_release(tmp_path / "built", fixture_only=True)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)

    def _fail_audit(*args: Any, **kwargs: Any) -> Any:
        raise publish_public.PrivacyAuditError("planted internal_evidence_only leak")

    def _forbid_publish(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("publish must never be called when privacy audit fails")

    monkeypatch.setattr(publish_public, "audit_export_dir", _fail_audit)
    monkeypatch.setattr(publish_public, "publish_catalog", _forbid_publish)
    monkeypatch.setattr(publish_public, "publish_export_to_r2", _forbid_publish)

    report_path = tmp_path / "fail-audit.json"
    rc = refresh.main(
        ["run", "--mode", "fixture", "--skip-failcases", "--publish", "--json-report", str(report_path)]
    )

    assert rc == 1
    receipt = json.loads(report_path.read_text(encoding="utf-8"))
    assert receipt["ok"] is False
    assert receipt["published"] is False
    assert receipt["stages"]["preflight"]["status"] == "passed"
    assert receipt["stages"]["build"]["status"] == "passed"
    assert receipt["stages"]["verify"]["status"] == "failed"
    assert "PrivacyAuditError" in receipt["stages"]["verify"]["error"]
    assert receipt["stages"]["publish"]["status"] == "skipped"


def test_run_refuses_publish_when_r2_env_missing_without_leaking_values(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    release = _make_synthetic_release(tmp_path / "built", fixture_only=True)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)

    secret_endpoint = "https://acct-super-secret-endpoint-999.r2.cloudflarestorage.com"
    secret_key_id = "R2KEY_SUPER_SECRET_VALUE_DO_NOT_LEAK"
    monkeypatch.setenv("R2_ENDPOINT", secret_endpoint)
    monkeypatch.setenv("R2_ACCESS_KEY_ID", secret_key_id)
    monkeypatch.delenv("R2_BUCKET_NAME", raising=False)
    monkeypatch.delenv("R2_SECRET_ACCESS_KEY", raising=False)

    def _forbid_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("make_r2_client must never be called when required R2_* vars are missing")

    monkeypatch.setattr(publish_public, "make_r2_client", _forbid_client)

    report_path = tmp_path / "missing-r2.json"
    rc = refresh.main(
        ["run", "--mode", "fixture", "--skip-failcases", "--publish", "--json-report", str(report_path)]
    )

    assert rc == 1
    captured = capsys.readouterr()
    report_text = report_path.read_text(encoding="utf-8")
    receipt = json.loads(report_text)
    assert receipt["ok"] is False
    assert receipt["published"] is False
    assert receipt["stages"]["publish"]["status"] == "failed"
    err = receipt["stages"]["publish"]["error"]
    assert "R2_BUCKET_NAME" in err
    assert "R2_SECRET_ACCESS_KEY" in err

    for blob in (captured.out, captured.err, report_text):
        assert secret_endpoint not in blob
        assert secret_key_id not in blob


@pytest.mark.parametrize("failure", ["sidecar", "manifest", "seal"])
@mock_aws
def test_failure_after_public_selection_retains_the_seal(tmp_path, monkeypatch, failure):
    release = _make_synthetic_release(tmp_path / "built", fixture_only=True)
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-public-test"
    s3.create_bucket(Bucket=bucket)
    monkeypatch.setattr(publish_public, "make_r2_client", lambda *args, **kwargs: s3)

    head_object = s3.head_object

    def readback(**kwargs):
        head = head_object(**kwargs)
        if kwargs["Key"] == "spicyentities/publication.v2.json":
            if failure == "manifest":
                head["ETag"] = '"' + "0" * 32 + '"'
            if failure == "seal":
                head["Metadata"]["resolver-seal-sha256"] = "0" * 64
        return head

    monkeypatch.setattr(s3, "head_object", readback)

    def fail(**kwargs):
        assert failure == "sidecar"
        raise ValueError("sidecar rejected")

    monkeypatch.setattr(refresh, "_try_publish_sidecar", fail)
    receipt = refresh.run_refresh(
        mode="fixture", output=tmp_path / "out", publish=True, skip_failcases=True,
        environ={"R2_ENDPOINT": "https://fake.invalid", "R2_BUCKET_NAME": bucket,
                 "R2_ACCESS_KEY_ID": "test", "R2_SECRET_ACCESS_KEY": "test"},
    )
    head = head_object(Bucket=bucket, Key="spicyentities/publication.v2.json")
    stage = receipt["stages"]["publish"]
    assert not receipt["ok"] and receipt["published"]
    assert stage["published"] and stage["status"] == "failed"
    if failure == "sidecar":
        assert "sidecar rejected" in stage["error"] and stage["ddkSidecar"]["status"] == "failed"
        assert stage["publicRelease"]["selectionVerified"]
    else:
        assert "readback" in stage["error"] and stage["ddkSidecar"]["status"] == "skipped"
        assert not stage["publicRelease"]["selectionVerified"]
    assert stage["publicRelease"]["resolver"]["sealSha256"] == head["Metadata"]["resolver-seal-sha256"]


def test_run_publish_succeeds_with_moto_r2_and_optional_sidecar(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = _make_synthetic_release(tmp_path / "built", fixture_only=True)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)

    secret_key = "AKIA_TEST_SECRET_KEY_VALUE"
    secret_access = "SUPER_SECRET_ACCESS_TOKEN_VALUE"
    env = {
        "R2_ENDPOINT": "https://fake.r2.example.invalid",
        "R2_BUCKET_NAME": "spicygov-public-test",
        "R2_ACCESS_KEY_ID": secret_key,
        "R2_SECRET_ACCESS_KEY": secret_access,
    }

    from spicyentities import ddk_sidecar

    # Keep the real origin preflight even when this test runs in isolation.
    sidecar_uploads: list[dict[str, Any]] = []

    def record_sidecar(*, storage, bucket, sidecar_prefix, publication_manifest, **kwargs):
        assert storage.client is s3
        assert publication_manifest.name == "publication.v2.json"
        sidecar_uploads.append({"bucket": bucket, "prefix": sidecar_prefix})
        return {"dryRun": False, "prefix": sidecar_prefix}

    monkeypatch.setattr(ddk_sidecar, "publish_sidecar", record_sidecar)

    exports = []
    original_export = publish_public.export_public_release

    def record_export(catalog, stage, **options):
        result = original_export(catalog, stage, **options)
        assert not (stage / "publication.v1.json").exists()
        exports.append(_sha256_file(stage / "publication.v2.json"))
        return result

    monkeypatch.setattr(publish_public, "export_public_release", record_export)
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="spicygov-public-test")
        monkeypatch.setattr(publish_public, "make_r2_client", lambda *args, **kwargs: s3)

        receipt = refresh.run_refresh(
            mode="fixture",
            output=tmp_path / "out-cat",
            publish=True,
            skip_failcases=True,
            environ=env,
        )

        assert receipt["ok"] is True
        assert len(exports) == 1
        pack = receipt["stages"]["publish"]["publicRelease"]["resolver"]
        assert pack["publicationSha256"] == exports[0]
        assert pack["publicationV2Sha256"] == exports[0]
        assert receipt["stages"]["verify"]["checks"]["publicExportAudit"]["publicationSha256"] == exports[0]
        assert receipt["stages"]["verify"]["checks"]["publicExportAudit"]["publicationV2Sha256"] == exports[0]
        assert receipt["published"] is True
        assert receipt["dryRun"] is False
        assert receipt["stages"]["publish"]["status"] == "published"
        assert receipt["stages"]["publish"]["ddkSidecar"]["status"] == "published"
        assert sidecar_uploads == [{"bucket": "spicygov-public-test", "prefix": "ddk-catalogs/spicyentities"}]

        objs = s3.list_objects_v2(Bucket="spicygov-public-test", Prefix="spicyentities/")
        keys = {item["Key"] for item in objs.get("Contents", ())}
        assert "spicyentities/publication.v2.json" in keys
        assert "spicyentities/publication.v1.json" not in keys
        assert any(k.endswith("/people.parquet") for k in keys)
        assert {f"{pack['prefix']}/{name}" for name in ("resolver.json", "resolver.sqlite3")} <= keys
        dm_keys = [k for k in keys if k.endswith("/search_entities/dataset.json")]
        assert len(dm_keys) == 1
        uploaded_dm = json.loads(s3.get_object(Bucket="spicygov-public-test", Key=dm_keys[0])["Body"].read())
        assert uploaded_dm["input"]["parquet"].startswith("r2://spicygov-public-test/spicyentities/releases/")
        assert uploaded_dm["fields"]["identifiers"] == "identifiers"

        # Verify explicit search_input_uri threads through refresh.run_refresh
        override_uri = "r2://spicygov-public-test/search-shards/spicy_entities/part-*.parquet"
        prior = s3.get_object(Bucket=env["R2_BUCKET_NAME"], Key="spicyentities/publication.v2.json")["Body"].read()
        conflict = refresh.run_refresh(
            mode="fixture", output=tmp_path / "out-conflict", publish=True, skip_failcases=True,
            environ=env, search_input_uri=override_uri,
        )
        assert not conflict["ok"] and not conflict["published"]
        assert "immutable" in conflict["stages"]["publish"]["error"]
        assert s3.get_object(Bucket=env["R2_BUCKET_NAME"], Key="spicyentities/publication.v2.json")["Body"].read() == prior
        assert json.loads(s3.get_object(Bucket=env["R2_BUCKET_NAME"], Key=dm_keys[0])["Body"].read()) == uploaded_dm

        # A different search source can be tested in a separate bucket.
        other_bucket = "spicygov-other-test"
        s3.create_bucket(Bucket=other_bucket)
        receipt_override = refresh.run_refresh(
            mode="fixture",
            output=tmp_path / "out-cat-override",
            publish=True,
            skip_failcases=True,
            environ={**env, "R2_BUCKET_NAME": other_bucket},
            search_input_uri=override_uri,
        )
        assert receipt_override["ok"] is True
        selection = s3.get_object(Bucket=other_bucket, Key="spicyentities/publication.v2.json")
        dataset = json.loads(selection["Body"].read())["searchEntities"]["datasetManifest"]
        key = f"spicyentities/{dataset['path']}"
        assert dataset["url"].endswith("/" + key)
        content = s3.get_object(Bucket=other_bucket, Key=key)["Body"].read()
        assert json.loads(content)["input"]["parquet"] == override_uri

        serialized = json.dumps(receipt)
        assert secret_key not in serialized
        assert secret_access not in serialized
        assert "https://fake.r2.example.invalid" not in serialized


@mock_aws
def test_refresh_checks_staged_and_uploaded_lookups_before_public_write(tmp_path, monkeypatch):
    from spicyentities import ddk_sidecar
    from tests.test_ddk_sidecar import _build_realistic_12_table_export, _people_key_index

    # The staged v2 files must actually pass DDK column and row checks.
    _, manifest = _build_realistic_12_table_export(tmp_path)
    catalog = tmp_path / "compiled-catalog"
    release = build.SeedReleaseResult(
        catalog_dir=catalog, data_dir=tmp_path / "compiled-data",
        lock_sha256=_sha256_file(catalog / "catalog.lock.json"),
        catalog_sha256=_sha256_file(catalog / "catalog.ddk.json"),
        release_id=json.loads((catalog / "catalog.lock.json").read_bytes())["releaseId"],
        bindings={}, row_counts={}, report={"decision": "passed"},
    )
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)
    client = boto3.client("s3", region_name="us-east-1")
    bucket = "test-lookup-guard"
    client.create_bucket(Bucket=bucket)
    monkeypatch.setattr(publish_public, "make_r2_client", lambda *args, **kwargs: client)
    monkeypatch.setattr(publish_public, "publish_export_to_r2", lambda *a, **kw: pytest.fail("early upload"))
    monkeypatch.setattr(ddk_sidecar.AnonymousPublicFetcher, "head_url",
                        lambda *args: pytest.fail("missing origin object should fail first"))

    entry = _people_key_index(manifest)
    key = f"ddk-catalogs/spicyentities/key-indexes/v1/{entry['sha256']}.parquet"
    client.put_object(Bucket=bucket, Key=key, Body=b"nine byte")

    def refused(label, *, publish=True, **changes):
        env = {key: "test" for key in refresh.REQUIRED_R2_ENV}
        env.update(R2_BUCKET_NAME=bucket, SPICYENTITIES_KEY_INDEXES_JSON=json.dumps([{**entry, **changes}]))
        result = refresh.run_refresh(
            mode="fixture", output=tmp_path / label, skip_failcases=True, publish=publish, environ=env,
        )
        assert not result["ok"] and not result["published"]
        return result["stages"]["publish"]["error"]

    assert "covers 999 rows" in refused("bad-count", rows=999)
    assert "covers 999 rows" in refused("dry-count", publish=False, rows=999)
    assert "invalid sha256" in refused("bad-digest", sha256="invalid")
    assert "missing" in refused("stale-digest", sha256="cd" * 32)
    assert "has 9 bytes at origin" in refused("bad-size", byteSize=10)
    assert [obj["Key"] for obj in client.list_objects_v2(Bucket=bucket)["Contents"]] == [key]


def test_run_full_mode_gates_fail_closed_and_pass_when_verified(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Missing external artifacts aborts full mode in preflight
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", "/nonexistent")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    no_ext = refresh.run_refresh(mode="full", publish=False)
    assert no_ext["ok"] is False
    assert no_ext["stages"]["preflight"]["status"] == "failed"
    assert no_ext["stages"]["build"]["status"] == "skipped"

    # 1b. Missing IRS EO BMF roster alone still fails fast in preflight before entering build
    bundles_root, ledger_store, roster_root = _populate_synthetic_external_artifacts(tmp_path / "ext")
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", str(bundles_root))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(ledger_store))
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", "/nonexistent")
    no_roster = refresh.run_refresh(mode="full", publish=False)
    assert no_roster["ok"] is False
    assert no_roster["stages"]["preflight"]["status"] == "failed"
    assert any("SPICYENTITIES_IRS_EO_BMF_ROOT" in err for err in no_roster["stages"]["preflight"]["errors"])
    assert no_roster["stages"]["build"]["status"] == "skipped"

    # 2. Populate all external artifacts + valid fixture ledger copy to exercise full-mode verify gates
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", str(roster_root))
    tail_ledger = write_fixture_ledger(tmp_path / "ledger")

    release = _make_synthetic_release(tmp_path / "full-built", fixture_only=False)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)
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

    ok_full = refresh.run_refresh(mode="full", output=tmp_path / "out-full", publish=False, ledger_path=tail_ledger)
    assert ok_full["ok"] is True
    assert ok_full["stages"]["verify"]["checks"]["challenge"]["items"] == expected_items
    assert ok_full["stages"]["verify"]["checks"]["precisionGate"]["oneSidedLower"] == 0.996
    assert ok_full["stages"]["verify"]["checks"]["ledgerIntegrity"]["pinBehind"] is False
    assert ok_full["stages"]["publish"]["status"] == "dry-run"

    # The full refresh also uses the sidecar publisher. A stale expected
    # release must stop it before it selects even the public manifest.
    with mock_aws(), monkeypatch.context() as local:
        client = boto3.client("s3", region_name="us-east-1")
        bucket = "test-refresh-prior"
        client.create_bucket(Bucket=bucket)
        pointer = "ddk-catalogs/spicyentities/current.json"
        client.put_object(Bucket=bucket, Key=pointer, Body=json.dumps({"release_id": "a" * 64}))
        local.setattr(publish_public, "make_r2_client", lambda *args, **kwargs: client)
        for key in refresh.REQUIRED_R2_ENV:
            local.setenv(key, "test")
        local.setenv("R2_BUCKET_NAME", bucket)
        local.setenv("SPICYENTITIES_EXPECT_PRIOR_RELEASE_ID", "b" * 64)
        refused = refresh.run_refresh(
            mode="full", output=tmp_path / "stale", publish=True, ledger_path=tail_ledger,
        )
        assert not refused["published"]
        assert "CAS precondition failed" in refused["stages"]["publish"]["error"]
        assert [r["Key"] for r in client.list_objects_v2(Bucket=bucket)["Contents"]] == [pointer]

    # Exercise the opt-in local comment bridge through the same full-mode gates.
    with monkeypatch.context() as local:
        path = tmp_path / "refresh.json"
        path.write_text("{}")
        settings = {"history": str(tmp_path / "history.json"), "history_sha256": "a" * 64,
                    "previous_output": tmp_path / "accepted", "state": tmp_path / "state"}
        local.setattr(comment_follow, "profile", lambda p: settings if p == path else None)
        captured = {}
        def fake_build(output, **kwargs):
            captured["output"] = output
            captured.update(kwargs)
            return release
        local.setattr(build, "build_seed_release", fake_build)
        local.setattr(comment_follow, "follow", lambda config, built, ledger: {
            "ok": config == settings and built is release and ledger == tail_ledger})
        connected = refresh.run_refresh(mode="full", ledger_path=tail_ledger, enable_comment_bridge=True)
        assert captured["output"].parent.parent == tmp_path.resolve() / "catalogs"
        assert captured["overwrite"] is False
        assert connected["ok"] and connected["stages"]["verify"]["checks"]["commentBridge"]["ok"]
        assert captured["history_manifest"] == Path(settings["history"])
        assert captured["history_sha256"] == settings["history_sha256"]
        assert captured["previous_output"] == settings["previous_output"]
        def fail(*args):
            raise ValueError("registration mismatch")
        local.setattr(comment_follow, "follow", fail)
        refused = refresh.run_refresh(
            mode="full",
            output=tmp_path / "refused",
            ledger_path=tail_ledger,
            publish=True,
            enable_comment_bridge=True,
        )
        assert not refused["ok"] and refused["stages"]["publish"]["status"] == "skipped"
        assert "registration mismatch" in refused["stages"]["verify"]["error"]
        local.setattr(comment_follow, "profile", fail)
        failed = refresh.run_refresh(mode="full", ledger_path=tail_ledger, enable_comment_bridge=True)
        assert failed["stages"]["preflight"]["status"] == "failed"
        assert failed["stages"]["build"]["status"] == "skipped"
        path.unlink()

    # 3. Challenge violation aborts before publish
    monkeypatch.setattr(
        report,
        "check_challenge",
        lambda rel, *, lock=None, path=report.CHALLENGE_PATH: (
            {"items": expected_items, "violations": 1},
            [{"item_id": "ch-1", "violation": "merged"}],
        ),
    )
    bad_challenge = refresh.run_refresh(mode="full", output=tmp_path / "out-full-2", publish=True, ledger_path=tail_ledger)
    assert bad_challenge["ok"] is False
    assert bad_challenge["stages"]["verify"]["status"] == "failed"
    assert bad_challenge["stages"]["publish"]["status"] == "skipped"

    # 4. Failing precisionGate in release-summary.json aborts before publish
    monkeypatch.setattr(
        report,
        "check_challenge",
        lambda rel, *, lock=None, path=report.CHALLENGE_PATH: ({"items": expected_items, "violations": 0}, []),
    )
    bad_pg_release = _make_synthetic_release(
        tmp_path / "full-bad-pg",
        fixture_only=False,
        summary_extra={"precisionGate": {"passed": False, "one_sided_lower": 0.91}},
    )
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: bad_pg_release)
    bad_pg = refresh.run_refresh(mode="full", output=tmp_path / "out-full-3", publish=True, ledger_path=tail_ledger)
    assert bad_pg["ok"] is False
    assert bad_pg["stages"]["verify"]["status"] == "failed"
    assert bad_pg["stages"]["publish"]["status"] == "skipped"


def test_sidecar_prefix_validator_refuses_unsafe_prefixes() -> None:
    assert refresh.validate_sidecar_r2_prefix("ddk-catalogs/spicyentities") == "ddk-catalogs/spicyentities"
    assert refresh.validate_sidecar_r2_prefix("/ddk-catalogs/spicyentities/v1/") == "ddk-catalogs/spicyentities/v1"
    for bad in ("", "/", ".", "generations", "spicyentities", "ddk-catalogs/spicy-regs", "ddk-catalogs/spicyentities/../x"):
        with pytest.raises(ValueError):
            refresh.validate_sidecar_r2_prefix(bad)


def test_markdown_summary_formats_check_and_run_receipts(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sample = {
        "command": "check",
        "seedVersion": "seed-v30",
        "checkedAt": "2026-12-07T12:00:00Z",
        "ok": True,
        "externalArtifactsAvailable": False,
        "docspecAvailable": True,
        "warnings": ["Upstream network alerts (warn-only): ipeds-hd"],
        "checks": {
            "ddk": {"ok": True, "status": "passed", "decision": "passed", "checksTotal": 90},
            "retiredHosts": {"ok": True, "status": "passed", "filesScanned": 64, "hits": []},
            "acquisitionsAndPins": {"ok": True, "status": "passed", "registeredSources": 16, "fixturePins": [{}, {}], "errors": []},
            "upstreamNetwork": {"ok": True, "status": "warn", "baselineMode": "reachability-only", "live": ["a"], "changed": [], "alerts": ["ipeds-hd"]},
            "externalArtifacts": {"ok": True, "status": "passed", "bundles": {"present": 0, "total": 80}, "ledgerShards": {"present": 0, "total": 10}},
        },
    }
    report_path = tmp_path / "summary-input.json"
    report_path.write_text(json.dumps(sample), encoding="utf-8")

    assert refresh.main(["summary", "--json-report", str(report_path)]) == 0
    md = capsys.readouterr().out
    assert "SpicyEntities Release Refresh (`check`): PASS" in md
    assert "| `ddk` | `passed` |" in md
    assert "### Warnings" in md
    assert "ipeds-hd" in md


# -- GitHub Actions workflow contract test -------------------------------------------------------


def test_release_refresh_workflow_yaml_contract() -> None:
    raw = WORKFLOW_PATH.read_text(encoding="utf-8")
    doc = yaml.safe_load(raw)
    assert isinstance(doc, dict)
    assert doc["name"] == "Release Refresh"
    assert doc["permissions"] == {"contents": "read"}

    concurrency = doc["concurrency"]
    assert concurrency["group"] == "release-refresh-${{ github.ref }}"
    assert concurrency["cancel-in-progress"] is False

    # PyYAML 1.1 parses unquoted `on:` as boolean True.
    triggers = doc["on"] if "on" in doc else doc[True]
    assert triggers["schedule"] == [{"cron": "17 9 * * 1"}]

    dispatch_inputs = triggers["workflow_dispatch"]["inputs"]
    assert dispatch_inputs["mode"]["type"] == "choice"
    assert dispatch_inputs["mode"]["options"] == ["dry-run", "sidecar-publish", "publish"]
    assert dispatch_inputs["mode"]["default"] == "dry-run"
    assert dispatch_inputs["check_network"]["type"] == "boolean"
    assert dispatch_inputs["check_network"]["default"] is True

    jobs = doc["jobs"]
    check_job = jobs["refresh-check"]
    assert check_job["runs-on"] == "ubuntu-latest"
    assert check_job["timeout-minutes"] == 20
    check_steps_text = "\n".join(str(step) for step in check_job["steps"])
    assert "actions/checkout@v4" in check_steps_text
    assert "astral-sh/setup-uv@v5" in check_steps_text
    assert "uv sync --frozen" in check_steps_text
    assert "spicyentities.refresh check" in check_steps_text
    assert "refresh-check.json" in check_steps_text
    assert "pytest -q" in check_steps_text
    assert "GITHUB_STEP_SUMMARY" in check_steps_text

    sidecar_job = jobs["publish-sidecar"]
    assert sidecar_job["needs"] == "refresh-check"
    assert sidecar_job["runs-on"] == "ubuntu-latest"
    assert sidecar_job["timeout-minutes"] == 20
    assert "workflow_dispatch" in sidecar_job["if"]
    assert "inputs.mode == 'sidecar-publish'" in sidecar_job["if"]
    sidecar_steps_text = "\n".join(str(step) for step in sidecar_job["steps"])
    for secret_name in refresh.REQUIRED_R2_ENV:
        assert secret_name in sidecar_steps_text
    assert "spicyentities.ddk_sidecar publish" in sidecar_steps_text
    assert "spicyentities.ddk_sidecar verify" in sidecar_steps_text
    assert dispatch_inputs["expected_prior_release_id"]["type"] == "string"
    assert dispatch_inputs["key_indexes_json"]["type"] == "string"
    publish = next(step for step in sidecar_job["steps"] if "ddk_sidecar publish" in step.get("run", ""))
    assert publish["env"]["EXPECTED_PRIOR_RELEASE_ID"] == "${{ inputs.expected_prior_release_id }}"
    assert publish["env"]["KEY_INDEXES_JSON"] == "${{ inputs.key_indexes_json }}"
    assert '--publication-url "${PUBLIC_BASE}/spicyentities/publication.v2.json"' in publish["run"]
    assert "publication.v1.json" not in publish["run"]
    assert '--expect-prior-release-id "$EXPECTED_PRIOR_RELEASE_ID"' in publish["run"]
    assert "--expect-prior-release-id auto" not in publish["run"]
    assert '--key-indexes "$RUNNER_TEMP/lookups.json"' in publish["run"]
    assert '"${KEY_INDEXES_JSON:-[]}"' in publish["run"]

    docspec_job = jobs["build-docspec"]
    assert docspec_job["needs"] == "refresh-check"
    assert docspec_job["runs-on"] == "ubuntu-latest"
    assert "workflow_dispatch" in docspec_job["if"]
    assert "inputs.mode == 'publish'" in docspec_job["if"]
    preflight_step = docspec_job["steps"][0]
    assert "Preflight" in preflight_step["name"]
    for secret_name in refresh.REQUIRED_R2_ENV:
        assert secret_name in preflight_step["env"]
        assert secret_name in preflight_step["run"]
    for artifact_var in ("SPICYENTITIES_BUNDLES_ROOT", "SPICYENTITIES_LEDGER_STORE", "SPICYENTITIES_IRS_EO_BMF_ROOT"):
        assert preflight_step["env"][artifact_var] == f"${{{{ vars.{artifact_var} }}}}"
        assert artifact_var in preflight_step["run"]
    rust_build_idx = next(i for i, s in enumerate(docspec_job["steps"]) if "Build and strip DocSpec" in s["name"])
    assert rust_build_idx > 0

    pub_job = jobs["publish-release"]
    assert pub_job["needs"] == ["refresh-check", "build-docspec"]
    caches = [step["with"] for job in (docspec_job, pub_job) for step in job["steps"]
              if step.get("uses", "").startswith("actions/cache/")]
    assert len(caches) == 3
    for cache in caches:
        assert cache["path"] == "${{ runner.temp }}/docspec-ci"
        assert cache["key"] == "docspec-linux-amd64-${{ env.DOCSPEC_RS_REV }}-v3"
    assert pub_job["runs-on"] == "ubuntu-latest"
    assert pub_job["timeout-minutes"] == 30
    assert "workflow_dispatch" in pub_job["if"]
    assert "inputs.mode == 'publish'" in pub_job["if"]
    pub_steps_text = "\n".join(str(step) for step in pub_job["steps"])
    for secret_name in refresh.REQUIRED_R2_ENV:
        assert secret_name in pub_steps_text
    assert "SPICYENTITIES_IRS_EO_BMF_ROOT" in pub_steps_text
    verify_step = next(step for step in pub_job["steps"] if "Verify required R2 secrets" in step["name"])
    assert verify_step["env"]["SPICYENTITIES_IRS_EO_BMF_ROOT"] == "${{ vars.SPICYENTITIES_IRS_EO_BMF_ROOT }}"
    assert "SPICYENTITIES_IRS_EO_BMF_ROOT" in verify_step["run"]
    run_step = next(step for step in pub_job["steps"] if "Build, verify, and publish release" in step["name"])
    assert run_step["env"]["SPICYENTITIES_IRS_EO_BMF_ROOT"] == "${{ vars.SPICYENTITIES_IRS_EO_BMF_ROOT }}"
    assert run_step["env"]["SPICYENTITIES_EXPECT_PRIOR_RELEASE_ID"] == "${{ inputs.expected_prior_release_id }}"
    assert run_step["env"]["SPICYENTITIES_KEY_INDEXES_JSON"] == "${{ inputs.key_indexes_json }}"
    assert "spicyentities.refresh run" in pub_steps_text
    assert "--publish" in pub_steps_text


# -- Live DocSpec fixture integration test -------------------------------------------------------


@pytest.mark.ddk_integration("SPICYENTITIES_DOCSPEC_BIN")
def test_live_fixture_refresh_run_with_docspec(tmp_path: Path) -> None:
    report_path = tmp_path / "live-fixture-receipt.json"
    out_dir = tmp_path / "fixture-cat"
    rc = refresh.main(
        [
            "run",
            "--mode",
            "fixture",
            "--output",
            str(out_dir),
            "--skip-failcases",
            "--json-report",
            str(report_path),
        ]
    )
    assert rc == 0
    receipt = json.loads(report_path.read_text(encoding="utf-8"))
    assert receipt["ok"] is True
    assert receipt["dryRun"] is True
    assert receipt["published"] is False
    assert receipt["stages"]["build"]["fixtureOnly"] is True
    export = receipt["stages"]["verify"]["checks"]["publicExportAudit"]
    expected = {t.name for t in publish_public.publication_tables(receipt["stages"]["build"]["releaseId"])}
    assert export["tablesExported"] == len(expected)
    assert set(export["privacyAudit"]["tablesAudited"]) == expected
    assert receipt["stages"]["publish"]["status"] == "dry-run"


def test_default_refresh_uses_stable_output_dir_and_prunes_generations_to_keep_three(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated default runs share one stable parent dir so build._prune_generations(keep=3) prevents disk leaks."""
    from tests.test_fixture_build import _FixtureStubBackend

    fake_repo = tmp_path / "repo"
    fake_repo.mkdir()
    monkeypatch.setattr(refresh, "REPO_ROOT", fake_repo)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", "/nonexistent")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(
        refresh,
        "_verify_public_export",
        lambda *a, **kw: {"ok": True, "status": "passed", "publicationSha256": "0" * 64},
    )
    monkeypatch.setattr(refresh, "_verify_spine_churn_brake", lambda *a, **kw: {"ok": True, "status": "passed"})
    monkeypatch.setattr(
        publish_public,
        "publish_export_to_r2",
        lambda *a, **kw: {"dryRun": True, "plannedManifestKey": "spicyentities/publication.v1.json"},
    )
    monkeypatch.setattr(
        refresh,
        "_try_publish_sidecar",
        lambda *a, **kw: {"available": False, "status": "skipped", "reason": "test"},
    )
    monkeypatch.setattr(build, "load_ledger", lambda *a, **kw: pytest.fail("fixture mode must not load prod ledger"))
    monkeypatch.setattr(build, "load_pins", lambda *a, **kw: pytest.fail("fixture mode must not load Phase 2 pins"))
    monkeypatch.setattr(build, "precision_gate", lambda *a, **kw: pytest.fail("fixture mode must not run precision gate"))

    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    project = build.write_catalog_declarations(tmp_path / "datamap")

    class _VersionedFixtureBackend(_FixtureStubBackend):
        def build_catalog(self, project_path: Path, *, metadata: Path, output: Path, **kwargs: Any) -> dict[str, Any]:
            res = super().build_catalog(project_path, metadata=metadata, output=output, **kwargs)
            meta = json.loads(metadata.read_bytes())
            cat = json.loads((output / "catalog.ddk.json").read_bytes())
            cat["versions"] = meta["versions"]
            (output / "catalog.ddk.json").write_text(json.dumps(cat), encoding="utf-8")
            return res

    backend = _VersionedFixtureBackend()

    real_build = build.build_seed_release

    def _build_with_test_project(output_dir: Path, **kwargs: Any) -> build.SeedReleaseResult:
        kwargs["project_path"] = project
        return real_build(output_dir, **kwargs)

    monkeypatch.setattr(build, "build_seed_release", _build_with_test_project)

    expected_selector = fake_repo.resolve() / ".local" / "refresh-runs" / "fixture" / "spicyentities-cat"
    gen_dirs_seen: list[str] = []
    for _ in range(5):
        receipt = refresh.run_refresh(
            mode="fixture",
            output=None,
            publish=False,
            skip_failcases=True,
            backend=backend,
            docspec=fake_docspec,
        )
        assert receipt["ok"] is True, receipt
        assert Path(receipt["stages"]["build"]["catalogSelector"]) == expected_selector
        gen_dirs_seen.append(Path(receipt["stages"]["build"]["catalogDir"]).parent.name)

    assert len(set(gen_dirs_seen)) == 5
    generations_root = expected_selector.with_name(f".{expected_selector.name}.generations")
    remaining = sorted(p.name for p in generations_root.iterdir() if p.is_dir() and not p.is_symlink())
    assert len(remaining) == build.GENERATIONS_KEPT == 3
    assert set(remaining) == set(gen_dirs_seen[-3:])
    assert (generations_root / "current").readlink() == Path(gen_dirs_seen[-1])
    # Only the single stable `fixture` run directory exists under `.local/refresh-runs/` (no uuid4() leakage).
    assert [p.name for p in (fake_repo / ".local" / "refresh-runs").iterdir()] == ["fixture"]


def test_local_mode_failed_follow_preserves_previous_catalog_selection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In `local` (comment_follow) mode, failed verify/follow must never overwrite or prune selection.json's catalog."""
    from tests.test_fixture_build import _FixtureStubBackend

    bundles_root, ledger_store, roster_root = _populate_synthetic_external_artifacts(tmp_path / "ext")
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", str(bundles_root))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(ledger_store))
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", str(roster_root))
    tail_ledger = write_fixture_ledger(tmp_path / "ledger")

    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    project = build.write_catalog_declarations(tmp_path / "datamap")

    class _VersionedFixtureBackend(_FixtureStubBackend):
        def build_catalog(self, project_path: Path, *, metadata: Path, output: Path, **kwargs: Any) -> dict[str, Any]:
            res = super().build_catalog(project_path, metadata=metadata, output=output, **kwargs)
            meta = json.loads(metadata.read_bytes())
            cat = json.loads((output / "catalog.ddk.json").read_bytes())
            cat["versions"] = meta["versions"]
            (output / "catalog.ddk.json").write_text(json.dumps(cat), encoding="utf-8")
            return res

    backend = _VersionedFixtureBackend()
    # Build a real prior accepted catalog generation that `state/selection.json` pins
    prior_cat = (tmp_path / "catalogs" / "accepted-prior" / "spicyentities-cat").resolve()
    with monkeypatch.context() as prep:
        prep.setattr(build, "load_ledger", lambda *a, **kw: pytest.fail("prep must not read prod ledger"))
        prep.setattr(build, "load_pins", lambda *a, **kw: pytest.fail("prep must not read prod pins"))
        prep.setattr(build, "precision_gate", lambda *a, **kw: None)
        prior_res = build.build_seed_release(
            prior_cat,
            backend=backend,
            docspec=fake_docspec,
            project_path=project,
            first_release=True,
            fixture_only=True,
        )

    # Wire real `state/selection.json`, `pins.json`, and `labels/manifest.json` for comment_follow.previous_catalog()
    state_dir = tmp_path / "state"
    run_dir = state_dir / "runs" / "run-live-1"
    (run_dir / "labels").mkdir(parents=True)
    labels_manifest = {
        "selected": "v67",
        "inputs": {
            "v67": {
                "catalog": str(prior_res.catalog_dir.resolve(strict=True)),
                "lock_sha256": prior_res.lock_sha256,
            }
        },
    }
    manifest_bytes = json.dumps(labels_manifest, sort_keys=True).encode("utf-8")
    (run_dir / "labels" / "manifest.json").write_bytes(manifest_bytes)
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    (run_dir / "pins.json").write_text(
        json.dumps({"id": "pins-1", "entities": {"manifest_sha256": manifest_sha}}),
        encoding="utf-8",
    )
    (state_dir / "selection.json").write_text(
        json.dumps({"run": "run-live-1", "pins": "pins-1"}),
        encoding="utf-8",
    )
    assert comment_follow.previous_catalog(state_dir) == prior_cat

    # Configure local profile and run 4 consecutive full refreshes whose verify/follow stage fails
    profile_path = tmp_path / "refresh.json"
    profile_path.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(comment_follow, "DEFAULT_PROFILE", profile_path)
    monkeypatch.setattr(
        comment_follow,
        "profile",
        lambda p: {
            "history": str(tmp_path / "history.json"),
            "history_sha256": "a" * 64,
            "previous_output": comment_follow.previous_catalog(state_dir),
            "state": str(state_dir),
        },
    )
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    expected_items = len(report.load_challenge())
    monkeypatch.setattr(
        report,
        "check_challenge",
        lambda rel, *, lock=None, path=report.CHALLENGE_PATH: ({"items": expected_items, "violations": 0}, []),
    )
    monkeypatch.setattr(
        refresh,
        "_verify_precision_gate",
        lambda *a, **kw: {"ok": True, "status": "passed", "oneSidedLower": 0.996},
    )
    monkeypatch.setattr(refresh, "_verify_spine_churn_brake", lambda *a, **kw: {"ok": True, "status": "passed"})
    monkeypatch.setattr(
        refresh,
        "_verify_public_export",
        lambda *a, **kw: {"ok": True, "status": "passed", "publicationSha256": "0" * 64},
    )
    monkeypatch.setattr(
        comment_follow,
        "follow",
        lambda *a, **kw: (_ for _ in ()).throw(ValueError("simulated comment_follow failure")),
    )

    real_build = build.build_seed_release
    seen_outputs: list[Path] = []

    def _build_local_attempt(output_dir: Path, **kwargs: Any) -> build.SeedReleaseResult:
        seen_outputs.append(output_dir)
        assert kwargs["overwrite"] is False
        assert kwargs["previous_output"] == prior_cat
        # Exercise real generation creation in the fresh per-run directory using compact fixture mode
        return real_build(
            output_dir,
            backend=backend,
            docspec=fake_docspec,
            project_path=project,
            overwrite=kwargs["overwrite"],
            first_release=True,
            fixture_only=True,
        )

    monkeypatch.setattr(build, "build_seed_release", _build_local_attempt)
    monkeypatch.setattr(build, "load_ledger", lambda *a, **kw: pytest.fail("must not read prod ledger"))
    monkeypatch.setattr(build, "load_pins", lambda *a, **kw: pytest.fail("must not read prod pins"))
    monkeypatch.setattr(build, "precision_gate", lambda *a, **kw: None)

    for _ in range(4):
        receipt = refresh.run_refresh(
            mode="full",
            output=None,
            ledger_path=tail_ledger,
            docspec=fake_docspec,
            enable_comment_bridge=True,
        )
        assert receipt["ok"] is False
        assert receipt["stages"]["build"]["status"] == "passed"
        assert receipt["stages"]["verify"]["status"] == "failed"
        assert "simulated comment_follow failure" in receipt["stages"]["verify"]["error"]
        # Live selection.json's previous_catalog() MUST remain intact after every failed attempt
        assert comment_follow.previous_catalog(state_dir) == prior_cat
        assert prior_cat.resolve(strict=True) == prior_res.catalog_dir.resolve(strict=True)

    assert len(set(seen_outputs)) == 4
    assert all(out != prior_cat and out.parent.parent == (tmp_path / "catalogs").resolve() for out in seen_outputs)


def test_default_refresh_and_check_ignore_local_profile_and_require_no_spicygov(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Default `check` and `run --mode full` completely ignore `.local/refresh.json` and stale env injections."""
    stale_docspec = tmp_path / "docspec-runtime" / "3733c0ee-stale" / "docspec"
    stale_docspec.parent.mkdir(parents=True)
    stale_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    stale_docspec.chmod(0o700)

    # Plant a realistic `.local/refresh.json` pointing to a stale DDK_DOCSPEC_BINARY and nonexistent spicygov checkout.
    local_profile = tmp_path / "refresh.json"
    local_profile.write_text(
        json.dumps(
            {
                "history": str(tmp_path / "missing-history.json"),
                "history_sha256": "a" * 64,
                "inputs": str(tmp_path / "missing-inputs.json"),
                "registrations": str(tmp_path / "missing-reg.json"),
                "registrations_sha256": "b" * 64,
                "python": str(tmp_path / "missing-python"),
                "spicygov": str(tmp_path / "nonexistent-spicygov-checkout"),
                "state": str(tmp_path / "missing-state"),
                "matcher": str(tmp_path / "missing-matcher"),
                "paths": {
                    "DDK_DOCSPEC_BINARY": str(stale_docspec),
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(comment_follow, "DEFAULT_PROFILE", local_profile)
    monkeypatch.setenv("SPICYENTITIES_REFRESH_CONFIG", str(local_profile))
    monkeypatch.delenv("DDK_DOCSPEC_BINARY", raising=False)
    monkeypatch.delenv("SPICYENTITIES_DOCSPEC_BIN", raising=False)

    def _forbid_comment_follow(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("comment_follow must not be invoked unless --comment-bridge is explicitly enabled")

    monkeypatch.setattr(comment_follow, "profile", _forbid_comment_follow)
    monkeypatch.setattr(comment_follow, "follow", _forbid_comment_follow)

    # 1. Default `main(["check"])` ignores `.local/refresh.json` and never injects stale DDK_DOCSPEC_BINARY.
    seen_env_in_check: list[str | None] = []
    orig_run_check = refresh.run_check

    def _spy_run_check(**kwargs: Any) -> dict[str, Any]:
        import os

        seen_env_in_check.append(os.environ.get("DDK_DOCSPEC_BINARY"))
        return orig_run_check(**kwargs)

    monkeypatch.setattr(refresh, "run_check", _spy_run_check)
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", "/nonexistent")

    rc = refresh.main(["check"])
    assert rc == 0
    check_doc = json.loads(capsys.readouterr().out)
    assert check_doc["ok"] is True
    assert "commentBridge" not in check_doc["checks"]
    assert seen_env_in_check == [None]

    # 2. Default `run_refresh(mode="full")` ignores `.local/refresh.json`, never injects history_manifest, and succeeds.
    bundles_root, ledger_store, roster_root = _populate_synthetic_external_artifacts(tmp_path / "ext")
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", str(bundles_root))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(ledger_store))
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", str(roster_root))
    tail_ledger = write_fixture_ledger(tmp_path / "ledger")

    release = _make_synthetic_release(tmp_path / "full-built", fixture_only=False)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    captured_kwargs: dict[str, Any] = {}

    def _spy_build(output: Path, **kwargs: Any) -> build.SeedReleaseResult:
        import os

        assert os.environ.get("DDK_DOCSPEC_BINARY") is None
        captured_kwargs.update(kwargs)
        return release

    monkeypatch.setattr(build, "build_seed_release", _spy_build)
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

    full_receipt = refresh.run_refresh(mode="full", output=tmp_path / "out-full", ledger_path=tail_ledger)
    assert full_receipt["ok"] is True
    assert "commentBridge" not in full_receipt["stages"]["verify"]["checks"]
    assert "history_manifest" not in captured_kwargs
    assert "history_sha256" not in captured_kwargs
    assert "previous_output" not in captured_kwargs


def test_explicit_comment_bridge_flag_enables_local_paths_and_fails_closed_when_missing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Passing `--comment-bridge` opts into local_paths + profile checks and fails closed if unconfigured."""
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", "/nonexistent")
    monkeypatch.delenv("DDK_DOCSPEC_BINARY", raising=False)

    # 1. Missing profile fails closed when `--comment-bridge` is explicitly passed.
    rc_missing = refresh.main(["check", "--comment-bridge"])
    assert rc_missing == 1
    doc_missing = json.loads(capsys.readouterr().out)
    assert doc_missing["ok"] is False
    assert doc_missing["checks"]["commentBridge"]["status"] == "failed"

    # 2. Valid profile with `--comment-bridge` injects local_paths() during check and cleans up on exit.
    local_docspec = tmp_path / "custom-docspec"
    local_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    local_profile = tmp_path / "refresh.json"
    local_profile.write_text(
        json.dumps({"paths": {"DDK_DOCSPEC_BINARY": str(local_docspec)}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(comment_follow, "DEFAULT_PROFILE", local_profile)
    monkeypatch.setattr(comment_follow, "profile", lambda p: {"ok": True})

    seen_docspec_env: list[str | None] = []
    orig_run_check = refresh.run_check

    def _spy_check(**kwargs: Any) -> dict[str, Any]:
        import os

        seen_docspec_env.append(os.environ.get("DDK_DOCSPEC_BINARY"))
        return orig_run_check(**kwargs)

    monkeypatch.setattr(refresh, "run_check", _spy_check)
    rc_ok = refresh.main(["check", "--comment-bridge"])
    assert rc_ok == 0
    doc_ok = json.loads(capsys.readouterr().out)
    assert doc_ok["ok"] is True
    assert doc_ok["checks"]["commentBridge"]["status"] == "passed"
    assert seen_docspec_env == [str(local_docspec.resolve())]


def test_explicit_history_manifest_opt_in_and_fail_closed_pairing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Organization history is strictly opt-in via explicit `--history-manifest` + `--history-sha256`."""
    bundles_root, ledger_store, roster_root = _populate_synthetic_external_artifacts(tmp_path / "ext")
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", str(bundles_root))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(ledger_store))
    monkeypatch.setenv("SPICYENTITIES_IRS_EO_BMF_ROOT", str(roster_root))
    tail_ledger = write_fixture_ledger(tmp_path / "ledger")
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")

    # Passing only --history-manifest without --history-sha256 fails closed in preflight.
    manifest_path = tmp_path / "history.json"
    manifest_path.write_text("{}", encoding="utf-8")
    sha = "c" * 64
    bad = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-bad",
        ledger_path=tail_ledger,
        history_manifest=manifest_path,
    )
    assert bad["ok"] is False
    assert bad["stages"]["preflight"]["status"] == "failed"
    assert bad["stages"]["build"]["status"] == "skipped"

    # Non-bool enable_comment_bridge raises TypeError fail-closed.
    with pytest.raises(TypeError, match="enable_comment_bridge must be a bool"):
        refresh.run_refresh(mode="full", enable_comment_bridge="true")  # type: ignore[arg-type]

    # enable_comment_bridge=True in fixture mode fails closed in preflight instead of silently doing nothing.
    fixture_bridge = refresh.run_refresh(mode="fixture", enable_comment_bridge=True)
    assert fixture_bridge["ok"] is False
    assert fixture_bridge["stages"]["preflight"]["status"] == "failed"
    assert any("--mode full" in err for err in fixture_bridge["stages"]["preflight"]["errors"])

    # Explicit history_manifest in fixture mode, invalid sha256, or missing file all fail closed in preflight.
    fixture_hist = refresh.run_refresh(
        mode="fixture",
        history_manifest=manifest_path,
        history_sha256=sha,
    )
    assert fixture_hist["ok"] is False
    assert fixture_hist["stages"]["preflight"]["status"] == "failed"

    bad_sha = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-bad-sha",
        ledger_path=tail_ledger,
        history_manifest=manifest_path,
        history_sha256="NOT-A-VALID-SHA256",
    )
    assert bad_sha["ok"] is False
    assert bad_sha["stages"]["preflight"]["status"] == "failed"

    missing_file = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-missing-hist",
        ledger_path=tail_ledger,
        history_manifest=tmp_path / "does-not-exist.json",
        history_sha256=sha,
    )
    assert missing_file["ok"] is False
    assert missing_file["stages"]["preflight"]["status"] == "failed"

    # Conflicting explicit history_manifest/history_sha256 with comment-bridge local profile fails closed.
    other_history = tmp_path / "other-history.json"
    other_history.write_text("{}", encoding="utf-8")
    profile_path = tmp_path / "refresh.json"
    profile_path.write_text("{}", encoding="utf-8")
    with monkeypatch.context() as mp:
        mp.setattr(comment_follow, "DEFAULT_PROFILE", profile_path)
        mp.setattr(
            comment_follow,
            "profile",
            lambda p: {
                "history": str(other_history),
                "history_sha256": "d" * 64,
                "previous_output": tmp_path / "accepted",
                "state": tmp_path / "state",
            },
        )
        conflict = refresh.run_refresh(
            mode="full",
            output=tmp_path / "out-conflict",
            ledger_path=tail_ledger,
            enable_comment_bridge=True,
            history_manifest=manifest_path,
            history_sha256=sha,
        )
        assert conflict["ok"] is False
        assert conflict["stages"]["preflight"]["status"] == "failed"
        assert any("conflicts" in err for err in conflict["stages"]["preflight"]["errors"])

    # Passing both valid args in full mode threads them explicitly to build_seed_release without enabling comment_follow.
    release = _make_synthetic_release(tmp_path / "built", fixture_only=False)
    captured: dict[str, Any] = {}

    def _spy_build(output: Path, **kwargs: Any) -> build.SeedReleaseResult:
        captured.update(kwargs)
        return release

    monkeypatch.setattr(build, "build_seed_release", _spy_build)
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
    ok = refresh.run_refresh(
        mode="full",
        output=tmp_path / "out-ok",
        ledger_path=tail_ledger,
        history_manifest=manifest_path,
        history_sha256=sha,
    )
    assert ok["ok"] is True
    assert captured["history_manifest"] == manifest_path
    assert captured["history_sha256"] == sha


def test_refresh_gc_subcommand_requires_dry_run_and_refuses_delete_flags(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """`refresh gc` runs strictly read-only dry-run and fails closed on missing `--dry-run` or delete flags."""
    artifacts = tmp_path / "artifacts"
    (artifacts / "comment-keep").mkdir(parents=True)
    (artifacts / "spicyentities-old-run").mkdir(parents=True)
    (artifacts / "spicyentities-old-run" / "temp.bin").write_bytes(b"12345")

    # Missing --dry-run fails closed with argparse error (exit 2).
    with pytest.raises(SystemExit) as exc_missing:
        refresh.main(["gc", "--artifacts-root", str(artifacts)])
    assert exc_missing.value.code == 2

    # Unsupported --delete flag fails closed with argparse error (exit 2).
    with pytest.raises(SystemExit) as exc_delete:
        refresh.main(["gc", "--dry-run", "--delete", "--artifacts-root", str(artifacts)])
    assert exc_delete.value.code == 2

    # Valid read-only dry-run emits structured JSON when `--json` is passed and deletes nothing.
    report_path = tmp_path / "gc.json"
    rc = refresh.main(
        ["gc", "--dry-run", "--artifacts-root", str(artifacts), "--json", "--json-report", str(report_path)]
    )
    assert rc == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc == json.loads(report_path.read_text(encoding="utf-8"))
    assert doc["dryRun"] is True
    assert doc["deleted"] == 0
    assert (artifacts / "spicyentities-old-run" / "temp.bin").is_file()
    assert (artifacts / "comment-keep").is_dir()


def test_run_refresh_explicit_emit_legacy_v1_opt_in(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Explicit emit_legacy_v1=True preserves dual v1+v2 dry-run planning for legacy callers."""
    release = _make_synthetic_release(tmp_path / "built", fixture_only=True)
    monkeypatch.setattr(refresh, "check_ddk_project", _stub_ddk_pass)
    monkeypatch.setattr(build, "resolve_docspec_binary", lambda explicit=None: "/mock/docspec")
    monkeypatch.setattr(build, "build_seed_release", lambda *args, **kwargs: release)

    receipt = refresh.run_refresh(
        mode="fixture",
        output=tmp_path / "out-legacy",
        publish=False,
        skip_failcases=True,
        emit_legacy_v1=True,
    )
    assert receipt["ok"] is True
    pub = receipt["stages"]["publish"]["publicRelease"]
    assert pub["plannedManifestKey"] == "spicyentities/publication.v1.json"
    assert pub["plannedManifestV2Key"] == "spicyentities/publication.v2.json"
    assert receipt["stages"]["verify"]["checks"]["publicExportAudit"]["hasLegacyV1"] is True

    # Non-bool emit_legacy_v1 fails closed up front in run_refresh().
    with pytest.raises(TypeError, match="emit_legacy_v1 must be a bool"):
        refresh.run_refresh(mode="fixture", emit_legacy_v1="false")  # type: ignore[arg-type]
