"""Tests for frozen L0/L1/L2/L3 + prior/* base snapshot contract (`base_snapshot.py`)."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import irs_roster
from spicyentities.base_snapshot import (
    BASE_SNAPSHOT_SCHEMA_VERSION,
    L1_HOLDER_INDEX_SCHEMA,
    MANIFEST_FILENAME,
    BaseSnapshotError,
    expected_base_table_aliases,
    freeze_base_snapshot,
    load_base_snapshot,
)
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    """Real DDK catalog builder using offline stub DocSpec jobs (zero external binary required)."""

    def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
        return {"queries": [], "rules": []}

    def execute_job(
        self,
        docspec_bin: str,
        limits: Any,
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: Any,
        input_digests: Any,
        spec_path: Path,
    ) -> dict[str, Any]:
        for out in job_spec["outputs"]:
            cols = out["settings"]["columns"]
            out_path = Path(out["path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path)
        return {"status": "succeeded", "queries": []}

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
        docspec_limits: Any,
        docspec_evidence_dir: Path,
    ) -> Any:
        return ddk_build_catalog(
            project_path,
            metadata=metadata,
            metadata_adapter=metadata_adapter,
            required_groups=(),
            exports=exports,
            output=output,
            current_selection=current_selection,
            permitted_roots=permitted_roots,
        )


@pytest.fixture(scope="module")
def built_fixture_release(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Build a real DDK-locked compact fixture catalog + fixture ledger once for this test module."""
    root = tmp_path_factory.mktemp("base_snapshot_fixture")
    project = write_catalog_declarations(root / "datamap")
    ledger_tail = write_fixture_ledger(root / "ledger")
    fake_docspec = root / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    res = build_seed_release(
        root / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    return {
        "root": root,
        "catalog_dir": res.catalog_dir,
        "data_dir": res.data_dir,
        "lock_sha256": res.lock_sha256,
        "catalog_sha256": res.catalog_sha256,
        "release_id": res.release_id,
        "ledger_tail": ledger_tail,
    }


def test_freeze_and_load_base_snapshot_roundtrip(
    built_fixture_release: dict[str, Any],
    tmp_path: Path,
) -> None:
    snap_dir = tmp_path / "base-snapshot-fixture"
    manifest = freeze_base_snapshot(
        catalog_dir=built_fixture_release["catalog_dir"],
        data_dir=built_fixture_release["data_dir"],
        output_dir=snap_dir,
        ledger_path=built_fixture_release["ledger_tail"],
    )

    assert manifest.schema_version == BASE_SNAPSHOT_SCHEMA_VERSION
    assert manifest.source_release_id == built_fixture_release["release_id"]
    assert manifest.lock_sha256 == built_fixture_release["lock_sha256"]
    assert manifest.catalog_sha256 == built_fixture_release["catalog_sha256"]
    assert manifest.ledger_head.seq > 0
    assert len(manifest.ledger_head.sha256) == 64

    # All 38 L0/L1/L2/L3 tables present (2 original + 19 source + 1 extracted + 16 linked); zero answers/*.
    expected_aliases = set(expected_base_table_aliases())
    assert len(expected_aliases) == 38
    assert set(manifest.tables.keys()) == expected_aliases
    assert not any(alias.startswith("answers/") for alias in manifest.tables)

    # Prior comparands carry exact accepted release lock + judgements version.
    assert manifest.prior_judgements.path == "prior/entity-judgements.parquet"
    assert manifest.prior_judgements.accepted_lock_sha256 == built_fixture_release["lock_sha256"]
    assert manifest.prior_judgements.accepted_version.startswith("urn:spicyentities:version:linked:entity-judgements:")
    assert manifest.prior_judgements.sha256 == manifest.tables["linked/entity-judgements"].sha256
    assert manifest.prior_review_queue.path == "prior/review-queue.parquet"
    assert manifest.prior_review_queue.sha256 == manifest.tables["linked/review-queue"].sha256

    # Verify manifest JSON layout matches contract keys verbatim.
    raw_doc = json.loads((snap_dir / MANIFEST_FILENAME).read_bytes())
    assert raw_doc["schemaVersion"] == BASE_SNAPSHOT_SCHEMA_VERSION
    assert raw_doc["l1HolderIndex"]["excludedAliases"] == [irs_roster.ALIAS]
    assert (snap_dir / "catalog/catalog.ddk.json").is_file()
    assert (snap_dir / "catalog/catalog.lock.json").is_file()
    assert (snap_dir / "provenance/seed-manifest.json").is_file()
    assert (snap_dir / "provenance/l1_holder_index.parquet").is_file()

    # Load and fail-closed verify with matching expected_lock_sha256.
    verified = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)
    assert verified.manifest == manifest
    assert set(verified.tables.keys()) == expected_aliases
    assert all(p.is_file() for p in verified.tables.values())
    assert verified.prior_judgements.is_file()
    assert verified.prior_review_queue.is_file()
    assert verified.l1_holder_index.is_file()


def test_l1_holder_index_excludes_irs_roster_alias(
    built_fixture_release: dict[str, Any],
    tmp_path: Path,
) -> None:
    snap_dir = tmp_path / "base-snapshot-holders"
    manifest = freeze_base_snapshot(
        catalog_dir=built_fixture_release["catalog_dir"],
        data_dir=built_fixture_release["data_dir"],
        output_dir=snap_dir,
        ledger_path=built_fixture_release["ledger_tail"],
    )
    verified = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    assert manifest.l1_holder_index.excluded_aliases == (irs_roster.ALIAS,)
    holder_tbl = pq.read_table(verified.l1_holder_index)
    assert holder_tbl.schema.names == L1_HOLDER_INDEX_SCHEMA.names
    assert holder_tbl.num_rows > 0

    systems = set(holder_tbl["source_system"].to_pylist())
    assert {"bioguide", "sam", "sec", "federal_agencies"} <= systems

    # The fixture's source/irs-exempt-organizations-ref holds constructed EIN 999999902
    # with its own irs_eo source_sha256; excluding irs_roster.ALIAS guarantees neither that
    # roster-only EIN nor its source_sha256 enters l1_holder_index.parquet.
    irs_tbl = pq.read_table(verified.tables[irs_roster.ALIAS])
    irs_shas = set(irs_tbl["source_sha256"].to_pylist())
    holder_shas = set(holder_tbl["source_sha256"].to_pylist())
    assert irs_shas
    assert irs_shas.isdisjoint(holder_shas)

    ein_holders = {
        ident
        for sys_name, ident in zip(
            holder_tbl["source_system"].to_pylist(),
            holder_tbl["source_identifier"].to_pylist(),
            strict=True,
        )
        if sys_name == "ein"
    }
    # sec-issuers-ref EIN 999999901 is present from sec-issuers-ref, while roster-only 999999902 is excluded.
    assert "999999901" in ein_holders
    assert "999999902" not in ein_holders


def test_load_base_snapshot_tamper_detection_fail_closed(
    built_fixture_release: dict[str, Any],
    tmp_path: Path,
) -> None:
    clean_snap = tmp_path / "clean-snap"
    freeze_base_snapshot(
        catalog_dir=built_fixture_release["catalog_dir"],
        data_dir=built_fixture_release["data_dir"],
        output_dir=clean_snap,
        ledger_path=built_fixture_release["ledger_tail"],
    )

    def _clone(name: str) -> Path:
        dst = tmp_path / name
        shutil.copytree(clean_snap, dst)
        return dst

    # 1. Mismatched expected_lock_sha256 refuses.
    with pytest.raises(BaseSnapshotError, match="expected_lock_sha256"):
        load_base_snapshot(clean_snap, expected_lock_sha256="0" * 64)

    # 2. Tampered L3 table bytes refuse.
    t_bytes = _clone("tamper-table-bytes")
    p = t_bytes / "tables/linked/people.parquet"
    p.write_bytes(p.read_bytes() + b"corrupt")
    with pytest.raises(BaseSnapshotError, match="linked/people"):
        load_base_snapshot(t_bytes)

    # 3. Tampered row count in manifest refuses even when file bytes match manifest sha256/bytes.
    t_rows = _clone("tamper-row-count")
    m_path = t_rows / MANIFEST_FILENAME
    doc = json.loads(m_path.read_bytes())
    doc["tables"]["linked/people"]["rows"] += 1
    m_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(BaseSnapshotError, match="row count mismatch"):
        load_base_snapshot(t_rows)

    # 4. Tampered prior/entity-judgements.parquet refuses.
    t_pj = _clone("tamper-prior-judgements")
    pj = t_pj / "prior/entity-judgements.parquet"
    pj.write_bytes(pj.read_bytes()[:-4] + b"XXXX")
    with pytest.raises(BaseSnapshotError, match="priorJudgements"):
        load_base_snapshot(t_pj)

    # 5. Tampered prior/review-queue.parquet refuses.
    t_pq = _clone("tamper-prior-queue")
    rq = t_pq / "prior/review-queue.parquet"
    rq.write_bytes(rq.read_bytes()[:-4] + b"XXXX")
    with pytest.raises(BaseSnapshotError, match="priorReviewQueue"):
        load_base_snapshot(t_pq)

    # 6. Tampered provenance/l1_holder_index.parquet refuses.
    t_holder = _clone("tamper-holder")
    hp = t_holder / "provenance/l1_holder_index.parquet"
    pq.write_table(L1_HOLDER_INDEX_SCHEMA.empty_table(), hp)
    with pytest.raises(BaseSnapshotError, match="l1HolderIndex"):
        load_base_snapshot(t_holder)

    # 7. Dropping irs_roster.ALIAS from l1HolderIndex.excludedAliases refuses.
    t_excl = _clone("tamper-excluded")
    m_path = t_excl / MANIFEST_FILENAME
    doc = json.loads(m_path.read_bytes())
    doc["l1HolderIndex"]["excludedAliases"] = []
    m_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(BaseSnapshotError, match="excludedAliases"):
        load_base_snapshot(t_excl)

    # 8. Tampered catalog/catalog.ddk.json refuses via DDK lock verifier.
    t_cat = _clone("tamper-catalog")
    cat_f = t_cat / "catalog/catalog.ddk.json"
    cat_f.write_bytes(cat_f.read_bytes() + b" ")
    with pytest.raises(BaseSnapshotError, match="catalog lock verification failed"):
        load_base_snapshot(t_cat)

    # 9. Missing table entry in manifest refuses.
    t_missing = _clone("tamper-missing-table")
    m_path = t_missing / MANIFEST_FILENAME
    doc = json.loads(m_path.read_bytes())
    del doc["tables"]["linked/people"]
    m_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(BaseSnapshotError, match="table set mismatch"):
        load_base_snapshot(t_missing)

    # 10. Path traversal in manifest refuses.
    t_trav = _clone("tamper-traversal")
    m_path = t_trav / MANIFEST_FILENAME
    doc = json.loads(m_path.read_bytes())
    doc["tables"]["linked/people"]["path"] = "../clean-snap/tables/linked/people.parquet"
    m_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(BaseSnapshotError, match="unsafe relative path"):
        load_base_snapshot(t_trav)

    # 11. Symlink planted inside snapshot refuses.
    t_sym = _clone("tamper-symlink")
    target = t_sym / "tables/linked/people.parquet"
    target.unlink()
    target.symlink_to(clean_snap / "tables/linked/people.parquet")
    with pytest.raises(BaseSnapshotError, match="symbolic link"):
        load_base_snapshot(t_sym)

    # 12. Unsupported schemaVersion refuses.
    t_ver = _clone("tamper-schema-version")
    m_path = t_ver / MANIFEST_FILENAME
    doc = json.loads(m_path.read_bytes())
    doc["schemaVersion"] = "spicyentities.base_snapshot.v999"
    m_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(BaseSnapshotError, match="schemaVersion"):
        load_base_snapshot(t_ver)


def test_freeze_refuses_tampered_data_dir_and_existing_output(
    built_fixture_release: dict[str, Any],
    tmp_path: Path,
) -> None:
    bad_data = tmp_path / "tampered-data"
    shutil.copytree(built_fixture_release["data_dir"], bad_data)
    people_p = bad_data / "tables/linked/people.parquet"
    empty_people = pq.read_schema(people_p).empty_table()
    pq.write_table(empty_people, people_p)

    out_fail = tmp_path / "should-not-exist"
    with pytest.raises(BaseSnapshotError, match="differs from catalog lock pin"):
        freeze_base_snapshot(
            catalog_dir=built_fixture_release["catalog_dir"],
            data_dir=bad_data,
            output_dir=out_fail,
            ledger_path=built_fixture_release["ledger_tail"],
        )
    assert not out_fail.exists()

    # Overwrite guard check.
    out_ok = tmp_path / "overwrite-check"
    freeze_base_snapshot(
        catalog_dir=built_fixture_release["catalog_dir"],
        data_dir=built_fixture_release["data_dir"],
        output_dir=out_ok,
        ledger_path=built_fixture_release["ledger_tail"],
    )
    with pytest.raises(FileExistsError):
        freeze_base_snapshot(
            catalog_dir=built_fixture_release["catalog_dir"],
            data_dir=built_fixture_release["data_dir"],
            output_dir=out_ok,
            ledger_path=built_fixture_release["ledger_tail"],
        )
    re_manifest = freeze_base_snapshot(
        catalog_dir=built_fixture_release["catalog_dir"],
        data_dir=built_fixture_release["data_dir"],
        output_dir=out_ok,
        ledger_path=built_fixture_release["ledger_tail"],
        overwrite=True,
    )
    assert re_manifest.lock_sha256 == built_fixture_release["lock_sha256"]
