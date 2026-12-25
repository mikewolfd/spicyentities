"""Unit tests for build staging hardlinking (EXDEV-safe), memory relief, and end-to-end retain-history gate."""

from __future__ import annotations

import errno
import hashlib
import json
import os
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import build, bundles
from spicyentities._seed_data import BulkRows
from spicyentities.history import assemble, catalog as history_catalog, runner as history_runner
from spicyentities import label_hygiene
from spicyentities.paths import REPO_ROOT
from tests.test_fixture_build import _FixtureStubBackend


def test_stage_pinned_source_hardlinks_read_only_and_refuses_tampered_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import shutil

    body = b"immutable-pinned-bytes" * 64
    digest = hashlib.sha256(body).hexdigest()

    # (a) Already-read-only (0o444) external file hardlinks zero-copy with zero os.chmod calls on the shared inode
    src_ro = tmp_path / "pinned-ro.parquet"
    src_ro.write_bytes(body)
    src_ro.chmod(0o444)
    ro_stat_before = src_ro.stat()
    assert (ro_stat_before.st_mode & 0o777) == 0o444

    gen_dir = tmp_path / "gen1" / "sources"
    gen_dir.mkdir(parents=True)
    dst_ro = gen_dir / f"demo-ro-{digest[:12]}.parquet"
    chmod_calls: list[tuple[Any, int]] = []
    real_chmod = os.chmod

    def _spy_chmod(path: Any, mode: int, *args: Any, **kwargs: Any) -> None:
        chmod_calls.append((path, mode))
        real_chmod(path, mode, *args, **kwargs)

    monkeypatch.setattr(os, "chmod", _spy_chmod)
    got_sha, got_size = build._stage_pinned_source(build._PinnedSourceFile(src_ro, digest, len(body)), dst_ro, label="demo-ro")
    assert (got_sha, got_size) == (digest, len(body))
    assert dst_ro.stat().st_ino == src_ro.stat().st_ino  # zero-copy hardlink on same filesystem
    assert (dst_ro.stat().st_mode & 0o777) == 0o444
    assert chmod_calls == []  # never call os.chmod on a shared hardlink inode
    ro_stat_after = src_ro.stat()
    assert (ro_stat_after.st_mode & 0o777) == 0o444
    assert ro_stat_after.st_mtime_ns == ro_stat_before.st_mtime_ns
    assert ro_stat_after.st_nlink == 2

    # (b) Writable (0o644) external file stages via independent verified copy; shared source mode & st_ctime_ns untouched
    src_rw = tmp_path / "pinned-rw.parquet"
    src_rw.write_bytes(body)
    src_rw.chmod(0o644)
    rw_stat_before = src_rw.stat()
    assert (rw_stat_before.st_mode & 0o777) == 0o644

    dst_rw = gen_dir / f"demo-rw-{digest[:12]}.parquet"
    got_sha_rw, got_size_rw = build._stage_pinned_source(
        build._PinnedSourceFile(src_rw, digest, len(body)), dst_rw, label="demo-rw"
    )
    assert (got_sha_rw, got_size_rw) == (digest, len(body))
    assert dst_rw.read_bytes() == body
    assert dst_rw.stat().st_ino != src_rw.stat().st_ino  # independent inode, never shared with writable pin
    assert (dst_rw.stat().st_mode & 0o777) == 0o444  # staged copy marked read-only
    rw_stat_after = src_rw.stat()
    assert (rw_stat_after.st_mode & 0o777) == 0o644
    assert rw_stat_after.st_nlink == 1
    assert rw_stat_after.st_mtime_ns == rw_stat_before.st_mtime_ns
    assert rw_stat_after.st_ctime_ns == rw_stat_before.st_ctime_ns

    # Pruning the generation directory leaves both shared pinned originals intact
    shutil.rmtree(tmp_path / "gen1")
    assert src_ro.exists() and src_ro.read_bytes() == body
    assert src_rw.exists() and src_rw.read_bytes() == body

    # Tampered file on disk refuses (both read-only hardlink path and writable copy path) and leaves no destination file
    for label_suffix, mode in (("ro", 0o444), ("rw", 0o644)):
        tampered = tmp_path / f"tampered-{label_suffix}.parquet"
        tampered.write_bytes(b"corrupted-bytes")
        tampered.chmod(mode)
        bad_pin = build._PinnedSourceFile(tampered, digest, len(body))
        bad_dst = tmp_path / f"bad-{label_suffix}.parquet"
        with pytest.raises(ValueError, match="differs from its pin"):
            build._stage_pinned_source(bad_pin, bad_dst, label=f"bad-{label_suffix}")
        assert not bad_dst.exists()

    # Missing file refuses cleanly
    missing_pin = build._PinnedSourceFile(tmp_path / "absent.parquet", digest, len(body))
    with pytest.raises(ValueError, match="is missing"):
        build._stage_pinned_source(missing_pin, tmp_path / "missing.parquet", label="missing")


@pytest.mark.parametrize(
    "err",
    [
        OSError(errno.EXDEV, "Invalid cross-device link"),
        PermissionError(errno.EPERM, "Operation not permitted"),
        FileExistsError(errno.EEXIST, "File exists"),
    ],
)
def test_stage_pinned_source_falls_back_to_atomic_copy_on_link_oserror(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, err: OSError,
) -> None:
    src = tmp_path / "pinned.bin"
    body = b"fallback-payload" * 128
    src.write_bytes(body)
    src.chmod(0o400)  # already read-only so os.link is attempted and triggers the OSError fallback
    before_ctime = src.stat().st_ctime_ns
    digest = hashlib.sha256(body).hexdigest()

    dst = tmp_path / "out" / "staged.bin"
    dst.parent.mkdir()
    if err.errno == errno.EEXIST:
        dst.write_bytes(b"stale")

    link_calls = 0

    def _fail_link(*_args: Any, **_kwargs: Any) -> None:
        nonlocal link_calls
        link_calls += 1
        raise err

    monkeypatch.setattr(os, "link", _fail_link)
    pinned = build._PinnedSourceFile(src, digest, len(body))
    got_sha, got_size = build._stage_pinned_source(pinned, dst, label="fallback")
    assert link_calls == 1
    assert (got_sha, got_size) == (digest, len(body))
    assert dst.read_bytes() == body
    assert dst.stat().st_ino != src.stat().st_ino  # copied, not linked
    assert (dst.stat().st_mode & 0o777) == 0o400  # preserved 0o400 read-scope without write bits
    assert src.stat().st_ctime_ns == before_ctime
    assert [p.name for p in dst.parent.iterdir()] == ["staged.bin"]  # zero .tmp residue


def test_stage_pinned_source_does_not_chmod_writable_repo_files(tmp_path: Path) -> None:
    repo_file = REPO_ROOT / "bundles" / "phase2.pin.json"
    before_stat = repo_file.stat()
    body = repo_file.read_bytes()
    pinned = build._PinnedSourceFile(repo_file, hashlib.sha256(body).hexdigest(), len(body))
    dst = tmp_path / "staged-pin.json"
    build._stage_pinned_source(pinned, dst, label="repo-pin")
    assert dst.read_bytes() == body
    assert dst.stat().st_ino != repo_file.stat().st_ino
    assert (dst.stat().st_mode & 0o222) == 0
    after_stat = repo_file.stat()
    assert (after_stat.st_mode & 0o777) == (before_stat.st_mode & 0o777)
    assert after_stat.st_ctime_ns == before_stat.st_ctime_ns


def test_materialize_seed_clears_bundle_cache_and_drops_bulk_before_docspec(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Right before invoking DocSpec jobs, bundles._BYTES is cleared and BulkRows.bulk buffers are dropped."""
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(build, "load_ledger", lambda *a, **kw: pytest.fail("must not read prod ledger"))
    monkeypatch.setattr(build, "load_pins", lambda *a, **kw: pytest.fail("must not read prod pins"))
    monkeypatch.setattr(build, "precision_gate", lambda *a, **kw: pytest.fail("must not run precision gate"))

    # Pre-populate bundles._BYTES to simulate cached bundle reads from landing
    slot = bundles.OneSlot()
    slot.get(("fake", "0" * 64, 4), lambda: b"1234")
    monkeypatch.setitem(bundles._BYTES, "test-huge-bundle", slot)
    assert len(bundles._BYTES) >= 1

    # Wrap fixture rows so one dataset carries a BulkRows Arrow table
    real_seed_rows = build._seed_rows_by_dataset
    injected_bulk_rows: list[BulkRows] = []

    def _seed_rows_with_bulk(*args: Any, **kwargs: Any) -> dict[str, Any]:
        rows = real_seed_rows(*args, **kwargs)
        extra_sha = args[0]["sam"]
        bulk_tbl = pa.table(
            {
                "ein": pa.array(["999999999"], type=pa.string()),
                "org_name": pa.array(["Bulk Test 527"], type=pa.string()),
                "form8871_filings": pa.array([1], type=pa.int64()),
                "distinct_names": pa.array([1], type=pa.int64()),
                "names": pa.array(["Bulk Test 527"], type=pa.string()),
                "shared_ein_multiple_names": pa.array([False], type=pa.bool_()),
                "locator": pa.array(["bulk#1"], type=pa.string()),
                "source_sha256": pa.array([extra_sha], type=pa.string()),
            }
        )
        wrapped = BulkRows(rows["source/irs527-ein-attributes"], bulk=bulk_tbl, sources=frozenset({extra_sha}))
        injected_bulk_rows.append(wrapped)
        rows["source/irs527-ein-attributes"] = wrapped
        return rows

    monkeypatch.setattr(build, "_seed_rows_by_dataset", _seed_rows_with_bulk)

    observed_at_docspec: list[dict[str, Any]] = []

    class _ObservingBackend(_FixtureStubBackend):
        def execute_job(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            observed_at_docspec.append(
                {
                    "bytes_cache_len": len(bundles._BYTES),
                    "bulk_is_none": all(r.bulk is None for r in injected_bulk_rows),
                }
            )
            return super().execute_job(*args, **kwargs)

    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    project = build.write_catalog_declarations(tmp_path / "datamap")

    res = build.build_seed_release(
        tmp_path / "cat",
        backend=_ObservingBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    assert len(injected_bulk_rows) == 1
    assert len(observed_at_docspec) == 5  # entities, episodes, projections, person-crosswalk, org-crosswalk
    for snap in observed_at_docspec:
        assert snap["bytes_cache_len"] == 0
        assert snap["bulk_is_none"] is True
    # Parquet output still received the bulk row before .bulk was dropped
    out_irs527 = pq.read_table(res.data_dir / "tables/source/irs527-ein-attributes.parquet")
    assert "999999999" in out_irs527["ein"].to_pylist()
    # And metadata.json still carries the bulk provenance
    meta = json.loads((res.data_dir / "metadata.json").read_bytes())
    irs527_ver = next(v for v in meta["versions"] if v["dataset"] == "source/irs527-ein-attributes")
    assert any(":source:sam:" in src for src in irs527_ver["sources"])


def test_build_seed_release_retain_history_lock_enforces_projected_org_identity_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end --retain-history-lock gate: allows additive column, refuses changed org ID."""
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    project = build.write_catalog_declarations(tmp_path / "datamap")

    class _VersionedStubBackend(_FixtureStubBackend):
        def build_catalog(self, project_path: Path, *, metadata: Path, output: Path, **kwargs: Any) -> dict[str, Any]:
            res = super().build_catalog(project_path, metadata=metadata, output=output, **kwargs)
            meta = json.loads(metadata.read_bytes())
            cat = json.loads((output / "catalog.ddk.json").read_bytes())
            cat["versions"] = meta["versions"]
            (output / "catalog.ddk.json").write_text(json.dumps(cat), encoding="utf-8")
            return res

    backend = _VersionedStubBackend()
    monkeypatch.setattr(build, "load_ledger", lambda *a, **kw: pytest.fail("must not read prod ledger"))
    monkeypatch.setattr(build, "load_pins", lambda *a, **kw: pytest.fail("must not read prod pins"))
    monkeypatch.setattr(build, "precision_gate", lambda *a, **kw: None)

    # 1. Build a baseline release with a pinned external organization-history manifest & table
    prev_out = tmp_path / "prev-cat"
    prev_res = build.build_seed_release(
        prev_out,
        backend=backend,
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    # Attach a realistic local_sources history manifest + matching table to the accepted release and re-seal its lock
    hist_manifest_body = history_runner.packed(
        {
            "format": history_runner.FORMAT,
            "coverage": "local_sources",
            "inputs_sha256": "e" * 64,
            "families": {k: {"fingerprint": "a" * 64, "sha256": "b" * 64} for k in history_runner.FAMILIES},
            "coverage_sha256": "c" * 64,
            "assembler_sha256": history_runner.digest(assemble.__file__),
            "label_hygiene_sha256": history_runner.digest(label_hygiene.__file__),
            "index": {"file": "index.parquet", "rows": 1, "sha256": "d" * 64},
        }
    )
    hist_sha = hashlib.sha256(hist_manifest_body).hexdigest()
    hist_src = prev_res.data_dir / "sources" / f"{history_catalog.SOURCE}-{hist_sha[:12]}.json"
    hist_src.write_bytes(hist_manifest_body)

    hist_pq = prev_res.data_dir / "tables/linked/organization-history.parquet"
    hist_schema = pq.read_schema(hist_pq)
    hist_tbl = pa.Table.from_pylist(
        [
            {
                "history_id": "h:1",
                "org_id": "org:0000000000000001",
                "family": "registry",
                "source_system": "spicyentities",
                "source_id": "org:0000000000000001",
                "kind": "name",
                "role": "canonical",
                "display_value": "Example Org",
                "basis": "catalog",
                "first_observed": date(2020, 1, 1),
                "last_observed": date(2025, 1, 1),
                "reports": 1,
                "source_sha256": hist_sha,
            }
        ],
        schema=hist_schema,
    )
    pq.write_table(hist_tbl, hist_pq)

    acq_pq = prev_res.data_dir / "tables/original/acquisitions.parquet"
    acq_rows = pq.read_table(acq_pq).to_pylist()
    for row in acq_rows:
        if row["publisher_system"] == history_catalog.SOURCE:
            row["sha256"] = hist_sha
    pq.write_table(pa.Table.from_pylist(acq_rows, schema=pq.read_schema(acq_pq)), acq_pq)

    # Update catalog.ddk.json version digests for the modified acquisitions & organization-history tables
    cat_doc = json.loads((prev_res.catalog_dir / "catalog.ddk.json").read_bytes())
    for ver in cat_doc["versions"]:
        if ver["dataset"] == "original/acquisitions":
            ver["reference"]["value"]["sha256"] = history_runner.digest(acq_pq)
        elif ver["dataset"] == history_catalog.ALIAS:
            ver["reference"]["value"]["sha256"] = history_runner.digest(hist_pq)
    (prev_res.catalog_dir / "catalog.ddk.json").write_text(json.dumps(cat_doc), encoding="utf-8")

    # 2. Allow carry-forward when fixture_only is bypassed on a controlled build with IDENTICAL org identities
    #    (even if an additive extra column existed on prior entity-identifiers.parquet).
    ei_pq = prev_res.data_dir / "tables/linked/entity-identifiers.parquet"
    ei_tbl = pq.read_table(ei_pq)
    ei_with_extra = ei_tbl.append_column("extra_audit_col", pa.repeat("publishable", ei_tbl.num_rows))
    pq.write_table(ei_with_extra, ei_pq)
    for ver in cat_doc["versions"]:
        if ver["dataset"] == "linked/entity-identifiers":
            ver["reference"]["value"]["sha256"] = history_runner.digest(ei_pq)
    (prev_res.catalog_dir / "catalog.ddk.json").write_text(json.dumps(cat_doc), encoding="utf-8")

    # Run _accepted_history + _materialize_seed with unchanged org rows -> PASSES despite extra prior column!
    prior_release = build._accepted_history(
        prev_out.with_name(f".{prev_out.name}.generations") / "current",
        backend,
        replacing=True,
        first_release=False,
        retain_history_lock=prev_res.lock_sha256,
    )
    assert prior_release.retained_history is not None
    inventory = backend.load_project(project, permitted_roots=(project.parent,))
    schemas_by_alias = {
        alias: (artifact.effective, backend.odcs_schema_to_pyarrow(artifact.effective, pa))
        for alias, artifact in sorted(inventory.artifacts.items())
        if artifact.kind == "dataset"
    }
    recipes, _ = build._seed_recipes(inventory, project.parent, schemas_by_alias)
    mat_ok = build._materialize_seed(
        tmp_path / "next-ok-data",
        schemas_by_alias,
        recipes,
        backend,
        str(fake_docspec),
        prior=prior_release,
        fixture_only=True,
    )
    assert mat_ok.row_counts[history_catalog.ALIAS] == 1

    # 3. Mutate an organization's org_id in the new build -> MUST REFUSE carry-forward!
    real_seed_rows = build._seed_rows_by_dataset

    def _mutated_org_rows(*args: Any, **kwargs: Any) -> dict[str, Any]:
        rows = real_seed_rows(*args, **kwargs)
        for row in rows["linked/organizations"]:
            if row["status"] == "active":
                row["status"] = "inactive"
                break
        return rows

    monkeypatch.setattr(build, "_seed_rows_by_dataset", _mutated_org_rows)
    with pytest.raises(ValueError, match="Organization identities changed"):
        build._materialize_seed(
            tmp_path / "next-refused-data",
            schemas_by_alias,
            recipes,
            backend,
            str(fake_docspec),
            prior=prior_release,
            fixture_only=True,
        )
