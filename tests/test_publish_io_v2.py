"""Targeted tests for Phase 2B (ss-01ri ETL I/O cut, ss-f48a v2 defaults/opt-out, Stream 2D hardening, 5-batch DocSpec, dossier contract wire)."""

from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
from typing import Any

import boto3
from moto import mock_aws
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import build, ddk_sidecar, dossier, publish_public as pp, refresh, resolver, resolver_pack, schema_contract
from tests.test_build_hygiene import _FixtureStubBackend
from tests.test_publish_public import _build_synthetic_catalog, _build_synthetic_v68_catalog, _sha256_file


# ---------------------------------------------------------------------------
# 1. ss-01ri: Persistent resolver_pack_dir cache + fail-closed invalidation
# ---------------------------------------------------------------------------


@mock_aws
def test_resolver_pack_dir_persists_across_dry_run_and_live_retry_with_zero_rebuilds(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """dry_run=True -> dry_run=False with --resolver-pack-dir performs 0 resolver rebuilds; changed pub SHA or tamper rebuilds fail-closed."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export_dir = tmp_path / "export"
    pp.export_public_release(cat_dir, export_dir, published_at="2026-12-25T00:00:00Z")
    cache_dir = tmp_path / "resolver-cache"

    build_calls: list[str] = []
    orig_build = resolver_pack.build

    def _spy_build(export: Path, target: Path, **kwargs: Any) -> dict[str, Any]:
        build_calls.append(str(kwargs.get("publication_sha256")))
        return orig_build(export, target, **kwargs)

    monkeypatch.setattr(resolver_pack, "build", _spy_build)

    # 1. First dry-run populates persistent cache outside TemporaryDirectory.
    assert not (export_dir / "publication.v1.json").exists()
    pub_sha_1 = _sha256_file(export_dir / "publication.v2.json")
    dry = pp.publish_export_to_r2(
        export_dir,
        client=None,
        bucket="spicygov-cache-test",
        dry_run=True,
        resolver_pack_dir=cache_dir,
    )
    assert len(build_calls) == 1
    assert build_calls[0] == pub_sha_1
    expected_entry = cache_dir / f"{pp._resolver_format_slug(resolver.FORMAT)}-{pub_sha_1[:16]}"
    assert (expected_entry / "pack" / resolver.DATABASE).is_file()
    assert (expected_entry / "pack" / resolver.SEAL).is_file()
    assert "zstPath" not in dry["resolver"]

    # 2. Live R2 publish reuses verified cached pack -> 0 resolver rebuilds, identical receipt["resolver"]!
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="spicygov-cache-test")
    live = pp.publish_export_to_r2(
        export_dir,
        client=s3,
        bucket="spicygov-cache-test",
        dry_run=False,
        resolver_pack_dir=cache_dir,
    )
    assert len(build_calls) == 1, f"Expected 0 resolver rebuilds on cached retry, got {len(build_calls)} total calls"
    assert live["resolver"] == dry["resolver"]
    assert live["selectionVerified"] is True

    # 3. CLI publish-export --resolver-pack-dir --dry-run also reuses cache with 0 rebuilds.
    rc = pp.main(
        [
            "publish-export",
            "--export-dir",
            str(export_dir),
            "--bucket",
            "spicygov-cache-test",
            "--resolver-pack-dir",
            str(cache_dir),
            "--dry-run",
        ]
    )
    assert rc == 0
    assert len(build_calls) == 1

    # 4. VALID CONTROL A: changed publicationSha256 MUST fail closed on cache key and rebuild!
    manifest_path = export_dir / "publication.v2.json"
    m_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    m_doc["publishedAt"] = "2026-12-25T01:02:03Z"
    manifest_path.write_text(json.dumps(m_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    pub_sha_2 = _sha256_file(manifest_path)
    assert pub_sha_2 != pub_sha_1

    dry_2 = pp.publish_export_to_r2(
        export_dir,
        client=None,
        bucket="spicygov-cache-test",
        dry_run=True,
        resolver_pack_dir=cache_dir,
    )
    assert len(build_calls) == 2, "Changed publicationSha256 must force resolver rebuild"
    assert build_calls[-1] == pub_sha_2
    assert dry_2["resolver"]["publicationSha256"] == pub_sha_2
    assert dry_2["resolver"]["sealSha256"] != dry["resolver"]["sealSha256"]

    # 5. VALID CONTROL B: tampered seal inside SAME cached entry dir MUST NOT be reused (rebuilds cleanly).
    entry_2 = cache_dir / f"{pp._resolver_format_slug(resolver.FORMAT)}-{pub_sha_2[:16]}"
    seal_file = entry_2 / "pack" / resolver.SEAL
    tampered_seal = json.loads(seal_file.read_text(encoding="utf-8"))
    tampered_seal["publicationSha256"] = "0" * 64
    seal_file.write_text(json.dumps(tampered_seal, sort_keys=True) + "\n", encoding="utf-8")

    dry_3 = pp.publish_export_to_r2(
        export_dir,
        client=None,
        bucket="spicygov-cache-test",
        dry_run=True,
        resolver_pack_dir=cache_dir,
    )
    assert len(build_calls) == 3, "Tampered cached resolver seal must fail closed and rebuild"
    assert dry_3["resolver"]["publicationSha256"] == pub_sha_2
    assert dry_3["resolver"]["sealSha256"] == dry_2["resolver"]["sealSha256"]

    # 6. VALID CONTROL C: symlink planted inside resolver_pack_dir fails closed with ValueError.
    sym_dir = tmp_path / "sym-cache"
    sym_dir.symlink_to(cache_dir)
    with pytest.raises(ValueError, match="symlink"):
        pp.publish_export_to_r2(
            export_dir,
            client=None,
            bucket="spicygov-cache-test",
            dry_run=True,
            resolver_pack_dir=sym_dir,
        )


# ---------------------------------------------------------------------------
# 2. ss-01ri: Single-pass streaming row-group shard writer + valid control
# ---------------------------------------------------------------------------


def test_streaming_shard_writer_single_pass_parity_and_oversized_rg_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Streaming shard writer achieves ~1.0x write amp, exact SHA-256/row parity, and fails closed on oversized single RG."""
    # Build a realistic 8,000-row table with high-entropy payload so it splits into ~6-10 shards at 64 KiB cap.
    rng_bytes = [hashlib.sha256(f"row-{i}".encode()).hexdigest() * 2 for i in range(8_000)]
    tbl = pa.table(
        {
            "org_kind": pa.array(["company"] * 8_000, type=pa.string()),
            "org_id": pa.array([f"org:{i:016x}" for i in range(8_000)], type=pa.string()),
            "canonical_name": pa.array([f"Acme Entity {i:05d} {rng_bytes[i][:24]}" for i in range(8_000)], type=pa.string()),
            "evidence_locator": pa.array([f"sec:edgar@{rng_bytes[i]}" for i in range(8_000)], type=pa.string()),
            "audience": pa.array(["publishable"] * 8_000, type=pa.string()),
        }
    )

    writer_opens = 0
    total_sink_bytes = 0
    orig_sink_cls = pp._HashingFileSink

    class _CountingSink(orig_sink_cls):  # type: ignore[misc]
        def __init__(self, fh: Any) -> None:
            nonlocal writer_opens
            super().__init__(fh)
            writer_opens += 1

        def write(self, data: Any) -> int:
            nonlocal total_sink_bytes
            n = super().write(data)
            total_sink_bytes += n
            return n

    monkeypatch.setattr(pp, "_HashingFileSink", _CountingSink)

    release_dir = tmp_path / "releases" / "seed-v73-test"
    release_dir.mkdir(parents=True)
    written_hashes: dict[Path, str] = {}
    max_shard_bytes = 64 * 1024

    res = pp._write_sharded_public_table(
        tbl,
        table_name="organizations",
        domain_col="org_kind",
        sort_keys=("org_id",),
        release_dir=release_dir,
        rel_prefix="releases/seed-v73-test",
        clean_base="https://data.spicygov.ai/spicyentities",
        max_shard_bytes=max_shard_bytes,
        written_hashes=written_hashes,
    )

    parts = res["parts"]
    assert len(parts) >= 5, f"Expected >= 5 shards at 64 KiB cap, got {len(parts)}"
    emitted_bytes = sum(p["bytes"] for p in parts)
    write_amp = total_sink_bytes / emitted_bytes
    # Old binary-split writer had ~3.5x-4.0x write amp; single-pass streaming writer must be ~1.0x!
    assert write_amp <= 1.15, f"Write amplification {write_amp:.2f}x exceeded single-pass ceiling (1.15x)"
    assert writer_opens <= len(parts) + 1, f"Opened {writer_opens} writers for {len(parts)} parts"

    # Verify EVERY shard satisfies cap, exact SHA-256 on disk, and sorted row parity.
    reloaded_parts: list[pa.Table] = []
    for p in parts:
        disk_path = tmp_path / p["path"]
        assert disk_path.is_file()
        raw = disk_path.read_bytes()
        assert p["bytes"] == len(raw)
        assert p["bytes"] <= max_shard_bytes
        assert p["sha256"] == hashlib.sha256(raw).hexdigest()
        assert written_hashes[disk_path.resolve()] == p["sha256"]
        reloaded_parts.append(pq.read_table(disk_path))

    combined = pa.concat_tables(reloaded_parts)
    expected_sorted = tbl.sort_by([("org_id", "ascending", "at_end")])
    assert combined.equals(expected_sorted)

    # MANDATORY VALID CONTROL 1: single oversized 1-row group exceeding max_shard_bytes MUST fail closed!
    incompressible_blob = os.urandom(48 * 1024).hex()  # ~96 KiB random hex string
    oversized_one_row = pa.table(
        {
            "org_kind": pa.array(["company"], type=pa.string()),
            "org_id": pa.array(["org:0000000000000001"], type=pa.string()),
            "payload": pa.array([incompressible_blob], type=pa.string()),
        }
    )
    with pytest.raises(ValueError, match="Single row group .* exceeds max_shard_bytes"):
        pp._write_sharded_public_table(
            oversized_one_row,
            table_name="organizations",
            domain_col="org_kind",
            sort_keys=("org_id",),
            release_dir=tmp_path / "fail-one-row",
            rel_prefix="releases/fail-one-row",
            clean_base="https://data.spicygov.ai/spicyentities",
            max_shard_bytes=32 * 1024,
            written_hashes={},
        )

    # MANDATORY VALID CONTROL 2: forced multi-row single row group exceeding max_shard_bytes MUST fail closed!
    with pytest.raises(ValueError, match="Single row group .* exceeds max_shard_bytes"):
        pp._write_sharded_public_table(
            tbl.slice(0, 1_500),
            table_name="organizations",
            domain_col="org_kind",
            sort_keys=("org_id",),
            release_dir=tmp_path / "fail-multi-rg",
            rel_prefix="releases/fail-multi-rg",
            clean_base="https://data.spicygov.ai/spicyentities",
            max_shard_bytes=24 * 1024,
            written_hashes={},
            min_row_group_rows=1_500,
            max_row_group_rows=1_500,
        )


# ---------------------------------------------------------------------------
# 3. ss-01ri: Single-pass (sha256, md5, multipart_etag) verification & upload
# ---------------------------------------------------------------------------


@mock_aws
def test_single_pass_verification_and_upload_hashing_parity_and_read_reduction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Single-pass hashing matches legacy ETags bit-for-bit, eliminates redundant pre-upload reads, and catches tamper."""
    # 1. Exact parity check for both single-PUT and multipart ETags.
    sample = tmp_path / "sample.bin"
    payload = os.urandom(250_000)
    sample.write_bytes(payload)
    expected_sha = hashlib.sha256(payload).hexdigest()

    single_fdig = pp.hash_file_single_pass(sample, multipart_threshold=500_000, part_size=65_536)
    with sample.open("rb") as fh:
        legacy_etag = pp._verified_upload_etag(fh, len(payload), expected_sha)
    assert single_fdig.sha256 == expected_sha
    assert single_fdig.md5 == legacy_etag
    assert single_fdig.etag == legacy_etag
    assert single_fdig.part_md5s == ()

    mp_fdig = pp.hash_file_single_pass(sample, multipart_threshold=100_000, part_size=65_536)
    with sample.open("rb") as fh:
        legacy_mp_etag, legacy_part_md5s = pp._verified_multipart_etags(fh, len(payload), expected_sha, 65_536)
    assert mp_fdig.sha256 == expected_sha
    assert mp_fdig.etag == legacy_mp_etag
    assert list(mp_fdig.part_md5s) == legacy_part_md5s
    assert len(mp_fdig.part_md5s) == 4

    # 2. Live publish_export_to_r2 reuses single-pass verifiedDigests -> ZERO calls to _verified_upload_etag!
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export_dir = tmp_path / "export"
    pp.export_public_release(cat_dir, export_dir, published_at="2026-12-25T00:00:00Z")

    legacy_hash_reads = 0
    orig_v_etag = pp._verified_upload_etag
    orig_v_mp = pp._verified_multipart_etags

    def _spy_etag(*args: Any, **kwargs: Any) -> str:
        nonlocal legacy_hash_reads
        legacy_hash_reads += 1
        return orig_v_etag(*args, **kwargs)

    def _spy_mp(*args: Any, **kwargs: Any) -> tuple[str, list[bytes]]:
        nonlocal legacy_hash_reads
        legacy_hash_reads += 1
        return orig_v_mp(*args, **kwargs)

    monkeypatch.setattr(pp, "_verified_upload_etag", _spy_etag)
    monkeypatch.setattr(pp, "_verified_multipart_etags", _spy_mp)

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="spicygov-single-pass")
    res = pp.publish_export_to_r2(export_dir, client=s3, bucket="spicygov-single-pass")
    assert res["selectionVerified"] is True
    assert legacy_hash_reads == 0, f"Expected 0 redundant pre-upload hash re-reads, got {legacy_hash_reads}"

    # 3. Valid control: tampering with a file after verify_export_dir invalidates stat identity and fails closed!
    verified = pp.verify_export_dir(export_dir)
    people_rel = verified["manifest"]["tables"]["people"]["path"]
    people_path = export_dir / people_rel
    orig_bytes = people_path.read_bytes()
    people_path.write_bytes(orig_bytes[:-1] + bytes([orig_bytes[-1] ^ 0xFF]))
    with pytest.raises(RuntimeError, match="Local release file changed after verification"):
        pp._upload_immutable_objects(
            s3,
            "spicygov-single-pass",
            verified["manifest"]["releaseId"],
            [
                (
                    "people",
                    f"spicyentities/{people_rel}",
                    people_path,
                    len(orig_bytes),
                    verified["manifest"]["tables"]["people"]["sha256"],
                    "application/vnd.apache.parquet",
                )
            ],
            verified_digests=verified["verifiedDigests"],
        )


# ---------------------------------------------------------------------------
# 4. Stream 2D Review Fixes (ac76cba3): emit_resolver_zst, strict bool, no zstPath leak, active CSR
# ---------------------------------------------------------------------------


@mock_aws
def test_emit_resolver_zst_uploads_zstd_without_leaking_zst_path_and_rejects_non_bool(
    tmp_path: Path,
) -> None:
    """emit_resolver_zst=True uploads application/zstd, strips local zstPath, records zstKey, and rejects non-bool."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export_dir = tmp_path / "export"
    pp.export_public_release(cat_dir, export_dir, published_at="2026-12-25T00:00:00Z")

    # Strict bool enforcement at entry of BOTH publish_export_to_r2 and publish_catalog.
    for bad_val in ("false", "true", 1, 0, None):
        with pytest.raises(ValueError, match="emit_resolver_zst must be a bool"):
            pp.publish_export_to_r2(
                export_dir,
                client=None,
                bucket="spicygov-zst",
                dry_run=True,
                emit_resolver_zst=bad_val,  # type: ignore[arg-type]
            )
        with pytest.raises(ValueError, match="emit_resolver_zst must be a bool"):
            pp.publish_catalog(
                cat_dir,
                client=None,
                bucket="spicygov-zst",
                dry_run=True,
                emit_resolver_zst=bad_val,  # type: ignore[arg-type]
            )

    # Live Moto R2 upload with emit_resolver_zst=True
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="spicygov-zst")
    cache_dir = tmp_path / "zst-cache"
    receipt = pp.publish_export_to_r2(
        export_dir,
        client=s3,
        bucket="spicygov-zst",
        dry_run=False,
        emit_resolver_zst=True,
        resolver_pack_dir=cache_dir,
    )
    assert receipt["selectionVerified"] is True
    res_pack = receipt["resolver"]
    assert "zstPath" not in res_pack, f"Ephemeral local zstPath leaked into receipt: {res_pack}"
    assert "zstKey" in res_pack and res_pack["zstKey"].endswith("/resolver.sqlite3.zst")
    assert res_pack["zstKey"] in receipt["uploaded"]

    head_zst = s3.head_object(Bucket="spicygov-zst", Key=res_pack["zstKey"])
    assert head_zst["ContentType"] == "application/zstd"
    assert head_zst["Metadata"]["sha256"] == res_pack["zstSha256"]
    assert head_zst["ContentLength"] == res_pack["zstBytes"]


def test_active_csr_rel_type_vocab_metadata_audit_and_constants(tmp_path: Path) -> None:
    """Active CSR audit checks b'spicyentities.rel_type_vocab' metadata; constants cover grants_payments & 14 v73 schemes."""
    assert pp.GRAPH_ACTIVE_ARTIFACT_FILENAMES == frozenset(
        {"graph_topology_active.parquet", "graph_nodes_active.parquet"}
    )
    assert pp.GRAPH_FAMILY_SHARD_FILENAMES["grants_payments"] == "graph_topology_grants_payments.parquet"
    v73_schemes = {
        "cage", "duns", "fed_rssd", "permid", "qcc", "nrc_docket", "faa_n_number",
        "fcc_facility_id", "pcaob_firm_id", "olms_file_num", "faca_committee_id",
        "ncua_charter", "ferc_cid", "dol_ebsa_ein_pn",
    }
    assert v73_schemes <= pp.PARQUET_NO_DICTIONARY_COLUMNS

    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    export_dir = tmp_path / "export"
    v1 = pp.export_public_release(
        cat_dir, export_dir, published_at="2026-12-25T00:00:00Z", emit_v2=True, emit_graph_artifacts=True
    )
    rel_dir = export_dir / v1["prefix"]

    # Export already emits valid CSR v2 graph_nodes_active.parquet + graph_topology_active.parquet.
    # Strip b"spicyentities.rel_type_vocab" from the real active topology -> audit must fail closed!
    act_topo_path = rel_dir / "graph_topology_active.parquet"
    assert (rel_dir / "graph_nodes_active.parquet").is_file()
    assert act_topo_path.is_file()
    real_act_topo = pq.read_table(act_topo_path)
    real_meta = dict(real_act_topo.schema.metadata or {})
    assert b"spicyentities.rel_type_vocab" in real_meta
    no_vocab_meta = {k: v for k, v in real_meta.items() if k != b"spicyentities.rel_type_vocab"}
    pq.write_table(real_act_topo.replace_schema_metadata(no_vocab_meta), act_topo_path, compression="zstd")

    with pytest.raises(pp.PrivacyAuditError, match="missing spicyentities\\.rel_type_vocab"):
        pp.audit_export_dir(rel_dir)

    # Restore valid b"spicyentities.rel_type_vocab" + v2 CSR metadata -> audit passes!
    pq.write_table(real_act_topo, act_topo_path, compression="zstd")
    assert pp.audit_export_dir(rel_dir)["passed"] is True


# ---------------------------------------------------------------------------
# 5. ss-f48a + ddk_sidecar Finding 3 (ac76cba3) + refresh v2 default
# ---------------------------------------------------------------------------


def test_ddk_sidecar_v2_default_rejects_null_sources_and_forged_part_source_id(tmp_path: Path) -> None:
    """ddk_sidecar defaults to publication.v2.json, rejects 'sources': null and forged parts[*].source_id, and validates active CSR."""
    assert ddk_sidecar.DEFAULT_PUBLICATION_URL.endswith("/spicyentities/publication.v2.json")

    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    export_dir = tmp_path / "export"
    pp.export_public_release(
        cat_dir,
        export_dir,
        published_at="2026-12-25T00:00:00Z",
        emit_v2=True,
        shard_max_bytes=1,
        emit_graph_artifacts=True,
    )
    v2_doc = json.loads((export_dir / "publication.v2.json").read_text(encoding="utf-8"))

    # Clean v2 validates cleanly.
    ddk_sidecar.validate_publication_manifest(v2_doc, public_dir=export_dir)

    # Finding 3A: explicit "sources": null MUST fail closed!
    bad_null_sources = copy.deepcopy(v2_doc)
    bad_null_sources["searchEntities"]["sources"] = None
    with pytest.raises(ddk_sidecar.SidecarError, match="searchEntities\\.sources"):
        ddk_sidecar.validate_publication_manifest(bad_null_sources, public_dir=export_dir)

    # Finding 3B: forged parts[*].partitionValues["source_id"] == forbidden internal table MUST fail closed!
    bad_forged_internal = copy.deepcopy(v2_doc)
    bad_forged_internal["searchEntities"]["parts"][0]["partitionValues"]["source_id"] = "review_queue"
    with pytest.raises(ddk_sidecar.SidecarError, match="disallowed searchEntities\\.parts"):
        ddk_sidecar.validate_publication_manifest(bad_forged_internal, public_dir=export_dir)

    # Finding 3C: parts[*].partitionValues["source_id"] outside declared Ring-1 subset sources/keyEncoding MUST fail closed!
    bad_subset_mismatch = copy.deepcopy(v2_doc)
    bad_subset_mismatch["searchEntities"]["sources"] = ["organizations", "people"]
    bad_subset_mismatch["searchEntities"]["keyEncoding"] = {"organizations": "raw", "people": "raw"}
    # Keep parts from full 5-source export which include entity_labels / entity_identifiers -> must fail!
    if any(p["partitionValues"].get("source_id") not in {"organizations", "people"} for p in bad_subset_mismatch["searchEntities"]["parts"]):
        with pytest.raises(ddk_sidecar.SidecarError, match="not in searchEntities\\.sources"):
            ddk_sidecar.validate_publication_manifest(bad_subset_mismatch, public_dir=export_dir)

    # Active CSR symlink refusal in ddk_sidecar
    rel_dir = export_dir / v2_doc["prefix"]
    real_topo = rel_dir / "graph_topology.parquet"
    sym_act_topo = rel_dir / "graph_topology_active.parquet"
    sym_act_topo.unlink(missing_ok=True)
    sym_act_topo.symlink_to(real_topo)
    bad_active_sym = copy.deepcopy(v2_doc)
    bad_active_sym["graphArtifacts"]["active"] = {
        "topology": {
            **v2_doc["graphArtifacts"]["topology"],
            "path": f"{v2_doc['prefix']}/graph_topology_active.parquet",
            "url": f"{v2_doc['baseUrl']}/{v2_doc['prefix']}/graph_topology_active.parquet",
        },
        "nodes": {
            **v2_doc["graphArtifacts"]["nodes"],
            "path": f"{v2_doc['prefix']}/graph_nodes_active.parquet",
            "url": f"{v2_doc['baseUrl']}/{v2_doc['prefix']}/graph_nodes_active.parquet",
        },
    }
    with pytest.raises(ddk_sidecar.SidecarError, match="symlink"):
        ddk_sidecar.validate_publication_manifest(bad_active_sym, public_dir=export_dir)


def test_refresh_try_publish_sidecar_prefers_v2_with_v1_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """refresh._try_publish_sidecar prefers publication.v2.json by default and falls back to publication.v1.json."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export_both = tmp_path / "export-both"
    pp.export_public_release(
        cat_dir, export_both, published_at="2026-12-25T00:00:00Z", emit_v2=True, emit_legacy_v1=True
    )

    loaded_paths: list[Path] = []
    orig_load = ddk_sidecar.load_publication_manifest

    def _spy_load(*args: Any, **kwargs: Any) -> Any:
        if kwargs.get("publication_manifest") is not None:
            loaded_paths.append(Path(kwargs["publication_manifest"]))
        return orig_load(*args, **kwargs)

    monkeypatch.setattr(ddk_sidecar, "load_publication_manifest", _spy_load)

    res_v2 = refresh._try_publish_sidecar(
        catalog_dir=cat_dir,
        data_dir=cat_dir,
        stage_dir=export_both,
        client=None,
        bucket="spicy-regs",
        prefix="ddk-catalogs/spicyentities",
        base_url="https://data.spicygov.ai/spicyentities",
        expected_lock_sha256="a" * 64,
        dry_run=True,
    )
    assert res_v2["status"] == "dry-run"
    assert loaded_paths[-1].name == "publication.v2.json"

    # Backward-compat fallback when only publication.v1.json exists:
    (export_both / "publication.v2.json").unlink()
    res_v1 = refresh._try_publish_sidecar(
        catalog_dir=cat_dir,
        data_dir=cat_dir,
        stage_dir=export_both,
        client=None,
        bucket="spicy-regs",
        prefix="ddk-catalogs/spicyentities",
        base_url="https://data.spicygov.ai/spicyentities",
        expected_lock_sha256="a" * 64,
        dry_run=True,
    )
    assert res_v1["status"] == "dry-run"
    assert loaded_paths[-1].name == "publication.v1.json"


def test_emit_legacy_v1_opt_out_omits_v1_monoliths_and_verifies_cleanly(tmp_path: Path) -> None:
    """--no-emit-legacy-v1 / emit_legacy_v1=False omits v1 monoliths & publication.v1.json while passing audit/verify/sidecar."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")

    with pytest.raises(ValueError, match="emit_legacy_v1 must be a bool"):
        pp.export_public_release(cat_dir, tmp_path / "bad-bool", emit_v2=True, emit_legacy_v1="false")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="requires emit_v2=True"):
        pp.export_public_release(cat_dir, tmp_path / "bad-no-v2", emit_v2=False, emit_legacy_v1=False)

    out_v2_only = tmp_path / "export-v2-only"
    rc = pp.main(
        [
            "export",
            "--catalog-dir",
            str(cat_dir),
            "--output-dir",
            str(out_v2_only),
            "--emit-v2",
            "--shard-max-bytes",
            "1",
            "--no-emit-legacy-v1",
        ]
    )
    assert rc == 0
    assert not (out_v2_only / "publication.v1.json").exists()
    assert (out_v2_only / "publication.v2.json").is_file()

    v2 = json.loads((out_v2_only / "publication.v2.json").read_text(encoding="utf-8"))
    rel_dir = out_v2_only / v2["prefix"]
    # Superseded sharded monoliths must be gone!
    assert not (rel_dir / "projected_relationships.parquet").exists()
    assert not (rel_dir / "organization_crosswalk.parquet").exists()
    # Unsharded monolithic search_entities/part-*.parquet must NOT exist (only sharded source_id=*/shard_bucket=*/part-*.parquet)!
    assert not list((rel_dir / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet"))
    assert list((rel_dir / pp.SEARCH_ENTITIES_DIR).rglob("part-*.parquet"))

    verified = pp.verify_export_dir(out_v2_only)
    assert verified["audit"]["passed"] is True
    assert verified["manifestV2"]["schemaVersion"] == pp.SCHEMA_VERSION_V2
    ddk_sidecar.validate_publication_manifest(v2, public_dir=out_v2_only)


# ---------------------------------------------------------------------------
# 6. build.py 5-Batch DocSpec plan & limits
# ---------------------------------------------------------------------------


def test_build_five_batch_docspec_plan_and_limits(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """build.py sets 24G RAM / 48G scratch / 128M metadata / 2400s timeout and executes exact 5 DocSpec batches."""
    assert build.SEED_JOB_LIMITS["memory_bytes"] == 24 << 30
    assert build.SEED_JOB_LIMITS["scratch_bytes"] == 48 << 30
    assert build.SEED_JOB_LIMITS["max_metadata_bytes"] == 128 << 20
    assert build.SEED_JOB_TIMEOUT == 2400

    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")
    monkeypatch.setattr(build, "load_ledger", lambda *a, **kw: pytest.fail("must not read prod ledger"))
    monkeypatch.setattr(build, "load_pins", lambda *a, **kw: pytest.fail("must not read prod pins"))
    monkeypatch.setattr(build, "precision_gate", lambda *a, **kw: pytest.fail("must not run precision gate"))

    observed_jobs: list[tuple[str, list[str], int]] = []

    class _CapturingBackend(_FixtureStubBackend):
        def execute_job(self, *args: Any, **kwargs: Any) -> Any:
            job_spec = kwargs["job_spec"]
            job_id = str(job_spec["id"]).rsplit(":", 1)[-1]
            outputs = [o["name"] for o in job_spec["outputs"]]
            footer_limits = {o["settings"]["footer_limit"] for o in job_spec["outputs"]}
            assert len(footer_limits) == 1
            observed_jobs.append((job_id, outputs, next(iter(footer_limits))))
            return super().execute_job(*args, **kwargs)

    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    project = build.write_catalog_declarations(tmp_path / "datamap")

    build.build_seed_release(
        tmp_path / "cat",
        backend=_CapturingBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )

    assert [j[0] for j in observed_jobs] == [
        "seed-materialize-entities",
        "seed-materialize-episodes",
        "seed-projections",
        "seed-crosswalk-people",
        "seed-crosswalk-orgs",
    ]
    assert observed_jobs[1][1] == ["relationship_episodes"]
    assert observed_jobs[2][1] == ["projected_relationships"]
    assert observed_jobs[3][1] == ["person_crosswalk"]
    assert observed_jobs[4][1] == ["organization_crosswalk"]
    assert all(j[2] == (1 << 20) for j in observed_jobs)


# ---------------------------------------------------------------------------
# 7. dossier.py schema_contract wiring & orientation invariants
# ---------------------------------------------------------------------------


def test_dossier_schema_contract_wire_holding_orientation_and_cms_exclusion() -> None:
    """dossier.py wires predicates and forbidden tables from schema_contract with strict orientation and CMS exclusion."""
    contract = schema_contract.load_schema_contract()
    assert dossier.FORBIDDEN_INTERNAL_TABLES == schema_contract.forbidden_internal_tables(contract)
    assert dossier._FORBIDDEN_INTERNAL_TABLES == dossier.FORBIDDEN_INTERNAL_TABLES

    # Holding-company renames strictly oriented child -> parent; retired *_parent_of NEVER present!
    assert "bank_holding_subsidiary_of" in dossier.CHILD_TO_PARENT_PREDICATES
    assert "telecom_holding_subsidiary_of" in dossier.CHILD_TO_PARENT_PREDICATES
    assert "bank_holding_parent_of" not in dossier.CHILD_TO_PARENT_PREDICATES
    assert "telecom_holding_parent_of" not in dossier.CHILD_TO_PARENT_PREDICATES
    assert "bank_holding_parent_of" not in dossier.OWNERSHIP_BUCKET_PREDICATES
    assert "telecom_holding_parent_of" not in dossier.OWNERSHIP_BUCKET_PREDICATES

    # parent_to_child predicates from schema_contract
    assert {"cms_direct_owner_of", "cms_indirect_owner_of", "sec_adv_direct_owner_of", "sec_adv_indirect_owner_of"} <= dossier.PARENT_TO_CHILD_PREDICATES

    # cms_managing_control_of strictly EXCLUDED from ownership tree/bucket, INCLUDED in leadership!
    assert "cms_managing_control_of" not in dossier.CHILD_TO_PARENT_PREDICATES
    assert "cms_managing_control_of" not in dossier.PARENT_TO_CHILD_PREDICATES
    assert "cms_managing_control_of" not in dossier.OWNERSHIP_TREE_PREDICATES
    assert "cms_managing_control_of" not in dossier.OWNERSHIP_BUCKET_PREDICATES
    assert "cms_managing_control_of" in dossier.LEADERSHIP_PREDICATES
    assert dossier.classify_relationship_bucket("cms_managing_control_of") == "leadership_and_roles"
    assert dossier.classify_power_diff_bucket("cms_managing_control_of") == "leadership"

    # faca_committee_member_of wired in LEADERSHIP_PREDICATES
    assert "faca_committee_member_of" in dossier.LEADERSHIP_PREDICATES
    assert dossier.classify_relationship_bucket("faca_committee_member_of") == "leadership_and_roles"
    assert dossier.classify_power_diff_bucket("bank_holding_subsidiary_of") == "ownership"
    assert dossier.classify_power_diff_bucket("telecom_holding_subsidiary_of") == "ownership"


def test_dossier_holding_subsidiary_orientation_and_cms_non_ownership_end_to_end(tmp_path: Path) -> None:
    """End-to-end dossier() traverses bank/telecom_holding_subsidiary_of child->parent while keeping cms_managing_control_of out of ownership."""
    from datetime import date as _date
    from tests.test_dossier_diff import _build_fixture_dataset, _export_v1_release, _make_rel_row

    ds = _build_fixture_dataset()
    new_orgs = [
        ("org:bank_sub", "First Regional Bank NA", "bank", "NY"),
        ("org:bank_holdco", "Global Bancorp Holdings", "company", "NY"),
        ("org:telco_sub", "Regional Fiber LLC", "company", "TX"),
        ("org:telco_holdco", "National Telecom Holdings Inc", "company", "TX"),
        ("org:cms_mgr", "Facility Operations Manager LLC", "company", "OH"),
    ]
    for oid, name, okind, st in new_orgs:
        ds["organizations"].append(
            {
                "org_id": oid,
                "canonical_name": name,
                "org_kind": okind,
                "parent_org_id": None,
                "state": st,
                "country": "US",
                "status": "active",
                "audience": "publishable",
            }
        )
        ds["entity_resolution"].append(
            {
                "entity_id": oid,
                "entity_kind": "organization",
                "status": "active",
                "resolution_status": "current",
                "current_entity_id": oid,
                "successor_entity_ids": None,
                "current_successor_entity_ids": None,
                "audience": "publishable",
                "as_of": _date(2026, 12, 1),
            }
        )
    ds["projected_relationships"].extend(
        [
            _make_rel_row(
                rkey="rk:bhc:sub->holdco",
                rtype="bank_holding_subsidiary_of",
                skind="organization",
                sid="org:bank_sub",
                okind="organization",
                oid="org:bank_holdco",
                asserted_by="ffiec",
            ),
            _make_rel_row(
                rkey="rk:telco:sub->holdco",
                rtype="telecom_holding_subsidiary_of",
                skind="organization",
                sid="org:telco_sub",
                okind="organization",
                oid="org:telco_holdco",
                asserted_by="fcc",
            ),
            _make_rel_row(
                rkey="rk:cms_mgmt:mgr->bank_sub",
                rtype="cms_managing_control_of",
                skind="organization",
                sid="org:cms_mgr",
                okind="organization",
                oid="org:bank_sub",
                asserted_by="cms",
            ),
        ]
    )
    pub_dir = _export_v1_release(tmp_path / "rel", ds)
    src = dossier.DossierSource(public_dir=pub_dir)
    bank_doc = dossier.dossier("org:bank_sub", source=src)
    assert [p["entity_id"] for p in bank_doc["ownership_tree"]["parents"]] == ["org:bank_holdco"]
    # cms_managing_control_of must NOT appear in ownership_tree parents or subsidiaries, and MUST appear in leadership_and_roles!
    assert "org:cms_mgr" not in {p["entity_id"] for p in bank_doc["ownership_tree"]["parents"]}
    assert "org:cms_mgr" not in {c["entity_id"] for c in bank_doc["ownership_tree"]["subsidiaries"]}
    assert any(
        r["relationship_type"] == "cms_managing_control_of"
        for r in bank_doc["leadership_and_roles"]
    )

    telco_doc = dossier.dossier("org:telco_sub", source=src)
    assert [p["entity_id"] for p in telco_doc["ownership_tree"]["parents"]] == ["org:telco_holdco"]
    holdco_doc = dossier.dossier("org:telco_holdco", source=src)
    assert [c["entity_id"] for c in holdco_doc["ownership_tree"]["subsidiaries"]] == ["org:telco_sub"]


def test_export_duckdb_streaming_filters_and_unsupported_resolver_format(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """export_public_release streams ID/judgement/witness joins via bounded DuckDB SQL; unsupported resolver format fails closed."""
    duckdb_opens: list[Path] = []
    orig_open = pp._open_bounded_export_duckdb

    def _spy_open(temp_dir: Path) -> Any:
        duckdb_opens.append(temp_dir)
        return orig_open(temp_dir)

    monkeypatch.setattr(pp, "_open_bounded_export_duckdb", _spy_open)

    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export_dir = tmp_path / "export"
    pp.export_public_release(cat_dir, export_dir, published_at="2026-12-25T00:00:00Z")
    assert len(duckdb_opens) >= 1
    # Temp scratch dir(s) must have been cleaned up and kept outside export_dir!
    for opened_tmp in duckdb_opens:
        assert not opened_tmp.exists()
        assert not opened_tmp.resolve().is_relative_to(export_dir.resolve())

    # Direct unit test of _filter_space_separated_ids_duckdb with non-null valid & orphan/internal successor tokens!
    v2_doc = json.loads((export_dir / "publication.v2.json").read_text(encoding="utf-8"))
    org_parts = [export_dir / p["path"] for p in v2_doc["tables"]["organizations"]["parts"]]
    orgs_tbl = pa.concat_tables([pq.read_table(p) for p in org_parts])
    valid_org = orgs_tbl["org_id"].to_pylist()[0]
    test_er = pa.table(
        {
            "entity_id": pa.array(["e0", "e1", "e2", "e3"], type=pa.string()),
            "successor_entity_ids": pa.array(
                [None, valid_org, f"{valid_org} org:nonexistent_internal", "   "],
                type=pa.string(),
            ),
        }
    )
    with pp.tempfile.TemporaryDirectory(prefix="test-duckdb-ss-") as dtmp:
        con = pp._open_bounded_export_duckdb(Path(dtmp))
        try:
            filtered = pp._filter_space_separated_ids_duckdb(
                con,
                test_er,
                "successor_entity_ids",
                [(p, "org_id") for p in org_parts],
            )
        finally:
            con.close()
    assert filtered["entity_id"].to_pylist() == ["e0", "e1", "e3"]

    # Unsupported resolver pack format MUST fail closed!
    orig_build = resolver_pack.build

    def _bad_fmt_build(export: Path, target: Path, *, publication_sha256: str) -> dict[str, Any]:
        res = orig_build(export, target, publication_sha256=publication_sha256)
        res["format"] = "spicyentities.resolver.v999"
        return res

    monkeypatch.setattr(resolver_pack, "build", _bad_fmt_build)
    with pytest.raises(ValueError, match="Unsupported resolver pack format"):
        pp.publish_export_to_r2(
            export_dir,
            client=None,
            bucket="spicygov-bad-fmt",
            dry_run=True,
        )


# ---------------------------------------------------------------------------
# 8. Round-2 Blind-Review Regression Tests (BLOCKERs 1-6, WARNINGs 1-4, NITs 1-3)
# ---------------------------------------------------------------------------


@mock_aws
def test_standalone_v2_publish_catalog_and_export_to_r2_e2e_moto(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BLOCKER 1 + WARNINGs 1-2: Standalone v2 (seed-v68+) publishes cleanly to Moto R2 with ContentMD5 & strict verification."""
    cat_dir, _ = _build_synthetic_v68_catalog(tmp_path / "compiled")

    # Upfront fail-closed when emit_legacy_v1=False + include_resolver_pack=True and builder lacks v2-only support!
    def _forbid_export(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("publish_catalog must fail fast before export_public_release")

    monkeypatch.setattr(resolver_pack, "SUPPORTS_V2_ONLY_EXPORT", False)
    monkeypatch.setattr(pp, "export_public_release", _forbid_export)
    with pytest.raises(ValueError, match="include_resolver_pack=False"):
        pp.publish_catalog(
            cat_dir,
            client=object(),
            bucket="spicygov-v2-only",
            dry_run=False,
            emit_v2=True,
            emit_legacy_v1=False,
            include_resolver_pack=True,
        )
    monkeypatch.undo()

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="spicygov-v2-only")

    put_calls: list[dict[str, Any]] = []
    orig_put = s3.put_object

    def _spy_put(**kwargs: Any) -> Any:
        put_calls.append(dict(kwargs))
        return orig_put(**kwargs)

    s3.put_object = _spy_put  # type: ignore[method-assign]

    stage_dir = tmp_path / "stage-v2-only"
    receipt = pp.publish_catalog(
        cat_dir,
        staging_dir=stage_dir,
        client=s3,
        bucket="spicygov-v2-only",
        dry_run=False,
        emit_v2=True,
        emit_legacy_v1=False,
        include_resolver_pack=False,
        shard_max_bytes=1,
    )
    assert receipt["dryRun"] is False
    assert receipt["selectionVerified"] is True
    assert receipt["selectionV2Verified"] is True
    assert receipt["manifestKey"] is None
    assert receipt["manifestV2Key"] == "spicyentities/publication.v2.json"
    assert receipt["resolver"] is None
    assert "spicyentities/publication.v2.json" in receipt["uploaded"]
    assert "spicyentities/publication.v1.json" not in receipt["uploaded"]

    # WARNING 1: Every immutable/mutable single-part upload carried ContentMD5!
    data_puts = [c for c in put_calls if c["Key"] != "spicyentities/publication.v2.json"]
    assert data_puts, "Expected immutable object uploads"
    assert all(isinstance(c.get("ContentMD5"), str) and len(c["ContentMD5"]) == 24 for c in data_puts)

    # Confirm S3 state: publication.v2.json exists with expected metadata, publication.v1.json absent!
    head_v2 = s3.head_object(Bucket="spicygov-v2-only", Key="spicyentities/publication.v2.json")
    assert "sha256" in head_v2["Metadata"]
    assert "release-id" in head_v2["Metadata"]
    assert "lock-sha256" in head_v2["Metadata"]
    assert "publication-v1-sha256" not in head_v2["Metadata"]
    assert "resolver-seal-sha256" not in head_v2["Metadata"]
    assert pp._head_object_or_none(s3, "spicygov-v2-only", "spicyentities/publication.v1.json") is None

    # Standalone v2 export_dir with include_resolver_pack=True fails closed when builder lacks v2-only support,
    # and succeeds end-to-end (with resolver-seal-sha256 + zst) when SUPPORTS_V2_ONLY_EXPORT is True!
    monkeypatch.setattr(resolver_pack, "SUPPORTS_V2_ONLY_EXPORT", False)
    with pytest.raises(ValueError, match="include_resolver_pack=False"):
        pp.publish_export_to_r2(
            stage_dir,
            client=s3,
            bucket="spicygov-v2-only",
            dry_run=False,
            include_resolver_pack=True,
        )
    monkeypatch.undo()

    v2_with_res = pp.publish_export_to_r2(
        stage_dir,
        client=s3,
        bucket="spicygov-v2-only",
        dry_run=False,
        include_resolver_pack=True,
        emit_resolver_zst=True,
    )
    assert v2_with_res["selectionV2Verified"] is True
    assert v2_with_res["resolver"] is not None
    assert "zstPath" not in v2_with_res["resolver"]
    assert v2_with_res["resolver"]["zstKey"].endswith("/resolver.sqlite3.zst")
    head_v2_res = s3.head_object(Bucket="spicygov-v2-only", Key="spicyentities/publication.v2.json")
    assert head_v2_res["Metadata"]["resolver-seal-sha256"] == v2_with_res["resolver"]["sealSha256"]
    assert "publication-v1-sha256" not in head_v2_res["Metadata"]

    # WARNING 2: ddk_sidecar.load_publication_manifest(public_dir=..., verify_local_export=True) verifies standalone v2!
    verify_calls = 0
    orig_verify = pp.verify_export_dir

    def _spy_verify(export_dir: Path) -> dict[str, Any]:
        nonlocal verify_calls
        verify_calls += 1
        return orig_verify(export_dir)

    monkeypatch.setattr(pp, "verify_export_dir", _spy_verify)
    loaded_v2 = ddk_sidecar.load_publication_manifest(
        public_dir=stage_dir,
        verify_local_export=True,
    )
    assert verify_calls == 1
    assert loaded_v2.schema_version == pp.SCHEMA_VERSION_V2

    # WARNING 2: deleting/tampering root coverage_ledger.json or omitting coverageLedger on standalone v2 seed-v68+ fails!
    root_cl = stage_dir / pp.COVERAGE_LEDGER_FILENAME
    orig_cl_bytes = root_cl.read_bytes()
    root_cl.unlink()
    with pytest.raises(FileNotFoundError, match="coverage_ledger\\.json"):
        pp.verify_export_dir(stage_dir)
    root_cl.write_bytes(orig_cl_bytes + b" ")
    with pytest.raises(ValueError, match="disagrees with release"):
        pp.verify_export_dir(stage_dir)
    root_cl.write_bytes(orig_cl_bytes)

    v2_path = stage_dir / "publication.v2.json"
    orig_v2_text = v2_path.read_text(encoding="utf-8")
    v2_no_cl = json.loads(orig_v2_text)
    v2_no_cl.pop("coverageLedger", None)
    v2_path.write_text(json.dumps(v2_no_cl, indent=2), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required coverageLedger"):
        pp.verify_export_dir(stage_dir)
    v2_path.write_text(orig_v2_text, encoding="utf-8")

    # WARNING 2: standalone v2 entity_identifiers missing 'audience' column fails verify_export_dir!
    v2_doc = json.loads(orig_v2_text)
    ei_part = v2_doc["tables"]["entity_identifiers"]["parts"][0]
    ei_path = stage_dir / ei_part["path"]
    ei_tbl = pq.read_table(ei_path)
    assert "audience" in ei_tbl.column_names
    no_aud_tbl = ei_tbl.drop(["audience"])
    pq.write_table(no_aud_tbl, ei_path, compression="zstd")
    ei_raw = ei_path.read_bytes()
    ei_part["bytes"] = len(ei_raw)
    ei_part["sha256"] = hashlib.sha256(ei_raw).hexdigest()
    v2_doc["tables"]["entity_identifiers"]["bytes"] = sum(
        p["bytes"] for p in v2_doc["tables"]["entity_identifiers"]["parts"]
    )
    v2_path.write_text(json.dumps(v2_doc, indent=2), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required 'audience' column"):
        pp.verify_export_dir(stage_dir)


def test_wide_42_column_table_streaming_sharding_and_multi_rg_peel(tmp_path: Path) -> None:
    """BLOCKER 2 + WARNING 3: 42-col wide table shards cleanly under tight 96 KiB cap with exact SHA-256/row parity."""
    num_rows = 80
    cols: dict[str, pa.Array] = {
        "org_kind": pa.array(["company"] * num_rows, type=pa.string()),
        "org_id": pa.array([f"org:{i:016x}" for i in range(num_rows)], type=pa.string()),
    }
    # Add 40 wide high-entropy string columns (120-char unique strings per cell -> 42 total columns).
    for c_idx in range(40):
        vals = [
            (hashlib.sha256(f"col{c_idx}-row{r_idx}".encode()).hexdigest() * 2)[:120]
            for r_idx in range(num_rows)
        ]
        cols[f"wide_col_{c_idx:02d}"] = pa.array(vals, type=pa.string())
    wide_tbl = pa.table(cols)
    assert len(wide_tbl.schema) == 42

    release_dir = tmp_path / "releases" / "wide-test"
    release_dir.mkdir(parents=True)
    written_hashes: dict[Path, str] = {}
    max_shard_bytes = 98_304  # 96 KiB tight cap!

    res = pp._write_sharded_public_table(
        wide_tbl,
        table_name="organization_crosswalk",
        domain_col="org_kind",
        sort_keys=("org_id",),
        release_dir=release_dir,
        rel_prefix="releases/wide-test",
        clean_base="https://data.spicygov.ai/spicyentities",
        max_shard_bytes=max_shard_bytes,
        written_hashes=written_hashes,
        max_row_group_rows=10,
    )

    parts = res["parts"]
    assert len(parts) >= 2, f"Expected multiple shards for 42-col wide table at 96 KiB, got {len(parts)}"
    reloaded: list[pa.Table] = []
    for p in parts:
        disk_path = tmp_path / p["path"]
        assert disk_path.is_file()
        raw = disk_path.read_bytes()
        assert p["bytes"] == len(raw)
        assert p["bytes"] <= max_shard_bytes, f"Shard {p['partId']} ({p['bytes']}B) exceeded cap {max_shard_bytes}"
        assert p["sha256"] == hashlib.sha256(raw).hexdigest()
        assert written_hashes[disk_path.resolve()] == p["sha256"]
        reloaded.append(pq.read_table(disk_path))

    assert pa.concat_tables(reloaded).equals(wide_tbl.sort_by([("org_id", "ascending", "at_end")]))
    # WARNING 3: Zero orphan .tmp files left behind anywhere in release_dir!
    assert not list(release_dir.rglob("*.tmp"))

    # Multi-RG peel stress: compressible prefix rows followed by sudden incompressible payload spike!
    spike_rows = 400
    payloads = [
        ("A" * 64) if i < 200 else hashlib.sha256(f"spike-{i}".encode()).hexdigest() * 8
        for i in range(spike_rows)
    ]
    spike_tbl = pa.table(
        {
            "org_kind": pa.array(["company"] * spike_rows, type=pa.string()),
            "org_id": pa.array([f"org:{i:016x}" for i in range(spike_rows)], type=pa.string()),
            "payload": pa.array(payloads, type=pa.string()),
        }
    )
    spike_dir = tmp_path / "releases" / "spike-test"
    spike_dir.mkdir(parents=True)
    spike_res = pp._write_sharded_public_table(
        spike_tbl,
        table_name="organizations",
        domain_col="org_kind",
        sort_keys=("org_id",),
        release_dir=spike_dir,
        rel_prefix="releases/spike-test",
        clean_base="https://data.spicygov.ai/spicyentities",
        max_shard_bytes=24 * 1024,
        written_hashes={},
        max_row_group_rows=20,
    )
    assert len(spike_res["parts"]) >= 2
    assert all(p["bytes"] <= 24 * 1024 for p in spike_res["parts"])
    spike_reloaded = pa.concat_tables([pq.read_table(tmp_path / p["path"]) for p in spike_res["parts"]])
    assert spike_reloaded.equals(spike_tbl.sort_by([("org_id", "ascending", "at_end")]))
    assert not list(spike_dir.rglob("*.tmp"))


def test_resolver_pack_dir_rejects_remote_uris_and_symlinked_ancestors_before_mkdir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BLOCKER 4 + WARNING 4: remote URIs and symlinked ancestor dirs refused before mkdir; corrupt challenge rebuilds."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export_dir = tmp_path / "export"
    pp.export_public_release(cat_dir, export_dir, published_at="2026-12-25T00:00:00Z")

    monkeypatch.chdir(tmp_path)
    for bad_uri in (
        "s3://bucket/cache",
        "https://example.com/cache",
        "md:mydb",
        "motherduck:mydb",
        "file:///tmp/cache",
        "",
        "   ",
    ):
        with pytest.raises(ValueError, match="local path|remote URI"):
            pp.publish_export_to_r2(
                export_dir,
                client=None,
                bucket="spicygov-uri-test",
                dry_run=True,
                resolver_pack_dir=bad_uri,  # type: ignore[arg-type]
            )
    assert not (tmp_path / "s3:").exists()
    assert not (tmp_path / "https:").exists()

    # Symlinked ancestor directory MUST be refused BEFORE mkdir creates any nested child!
    real_parent = tmp_path / "real-parent"
    real_parent.mkdir()
    sym_parent = tmp_path / "sym-parent"
    sym_parent.symlink_to(real_parent)
    nested_target = sym_parent / "nested" / "cache"
    with pytest.raises(ValueError, match="symlink"):
        pp.publish_export_to_r2(
            export_dir,
            client=None,
            bucket="spicygov-uri-test",
            dry_run=True,
            resolver_pack_dir=nested_target,
        )
    assert not (real_parent / "nested").exists(), "mkdir must NOT run before ancestor symlink check"

    # WARNING 4: corrupt cache_meta["challenge"] = None forces rebuild; regular file at entry_dir is cleaned up!
    cache_dir = tmp_path / "valid-cache"
    build_count = 0
    orig_build = resolver_pack.build

    def _counting_build(export: Path, target: Path, **kwargs: Any) -> dict[str, Any]:
        nonlocal build_count
        build_count += 1
        return orig_build(export, target, **kwargs)

    monkeypatch.setattr(resolver_pack, "build", _counting_build)

    pub_sha = _sha256_file(export_dir / "publication.v2.json")
    entry_dir = cache_dir / f"{pp._resolver_format_slug(resolver.FORMAT)}-{pub_sha[:16]}"
    cache_dir.mkdir()
    # Plant a regular file at entry_dir -> must be replaced cleanly with zero leftover .stale-* files!
    entry_dir.write_text("stale file", encoding="utf-8")

    dry1 = pp.publish_export_to_r2(
        export_dir,
        client=None,
        bucket="spicygov-uri-test",
        dry_run=True,
        resolver_pack_dir=cache_dir,
    )
    assert build_count == 1
    assert isinstance(dry1["resolver"]["challenge"], dict)
    assert not list(cache_dir.glob(".stale-*"))

    # Corrupt challenge to None -> MUST fail closed on cache read and rebuild!
    meta_file = entry_dir / pp._RESOLVER_CACHE_META_FILENAME
    meta_doc = json.loads(meta_file.read_text(encoding="utf-8"))
    meta_doc["challenge"] = None
    meta_file.write_text(json.dumps(meta_doc, indent=2), encoding="utf-8")

    dry2 = pp.publish_export_to_r2(
        export_dir,
        client=None,
        bucket="spicygov-uri-test",
        dry_run=True,
        resolver_pack_dir=cache_dir,
    )
    assert build_count == 2, "Corrupt cache_meta['challenge']=None must force rebuild"
    assert isinstance(dry2["resolver"]["challenge"], dict)


@mock_aws
def test_track1_resolver_pack_build_signature_interop_without_zst_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BLOCKER 5: Track 1 build(export, target, *, publication_sha256, emit_zst=False) works cleanly without zst_path."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export_dir = tmp_path / "export"
    pp.export_public_release(cat_dir, export_dir, published_at="2026-12-25T00:00:00Z")

    orig_build = resolver_pack.build
    calls: list[bool] = []

    def _track1_build(
        export: Path,
        target: Path,
        *,
        publication_sha256: str,
        emit_zst: bool = False,
    ) -> dict[str, Any]:
        calls.append(emit_zst)
        res = orig_build(export, target, publication_sha256=publication_sha256)
        if emit_zst:
            # Track 1 emits resolver.sqlite3.zst inside target, seals compressed metadata, and returns zstPath.
            zst_file = target / f"{resolver.DATABASE}.zst"
            zst_dig = pp._compress_resolver_zstd_fallback(target / resolver.DATABASE, zst_file)
            seal_file = target / resolver.SEAL
            seal_doc = json.loads(seal_file.read_text(encoding="utf-8"))
            seal_doc["compressed"] = {
                "codec": "zstd",
                "path": f"{resolver.DATABASE}.zst",
                "sha256": zst_dig.sha256,
                "bytes": zst_dig.size,
            }
            seal_file.write_text(json.dumps(seal_doc, sort_keys=True) + "\n", encoding="utf-8")
            new_seal_sha = resolver.digest(seal_file)
            res = {
                **res,
                "compressed": seal_doc["compressed"],
                "sealSha256": new_seal_sha,
                "zstPath": str(zst_file),
                "zstSha256": zst_dig.sha256,
                "zstBytes": zst_dig.size,
            }
        return res

    monkeypatch.setattr(resolver_pack, "build", _track1_build)

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="spicygov-track1")
    cache_dir = tmp_path / "track1-cache"

    receipt = pp.publish_export_to_r2(
        export_dir,
        client=s3,
        bucket="spicygov-track1",
        dry_run=False,
        emit_resolver_zst=True,
        resolver_pack_dir=cache_dir,
    )
    assert calls == [True]
    assert receipt["selectionVerified"] is True
    assert "zstPath" not in receipt["resolver"]
    assert receipt["resolver"]["zstKey"].endswith("/resolver.sqlite3.zst")
    assert receipt["resolver"]["zstKey"] in receipt["uploaded"]
    head_zst = s3.head_object(Bucket="spicygov-track1", Key=receipt["resolver"]["zstKey"])
    assert head_zst["ContentType"] == "application/zstd"
    assert head_zst["Metadata"]["sha256"] == receipt["resolver"]["zstSha256"]

    # Retry hits cache cleanly with 0 rebuilds (verifying pack_dir has only {seal, db} and zst moved cleanly)!
    dry_retry = pp.publish_export_to_r2(
        export_dir,
        client=None,
        bucket="spicygov-track1",
        dry_run=True,
        emit_resolver_zst=True,
        resolver_pack_dir=cache_dir,
    )
    assert calls == [True], f"Expected cached retry with 0 rebuilds, got calls={calls}"
    assert "zstPath" not in dry_retry["resolver"]
    assert dry_retry["resolver"]["zstKey"] == receipt["resolver"]["zstKey"]


def test_track2_export_csr_parquet_emit_active_csr_forwarded(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BLOCKER 6: _emit_publication_v2 forwards emit_active_csr=True whenever export_csr_parquet accepts it."""
    from spicyentities import entity_graph as eg

    orig_export_csr = eg.export_csr_parquet
    seen_emit_active: list[bool] = []

    def _track2_export_csr(
        export_root: Path,
        release_dir: Path,
        *,
        emit_family_shards: bool = False,
        max_family_shard_bytes: int = 64 * 1024 * 1024,
        emit_active_csr: bool = False,
    ) -> dict[str, Any]:
        seen_emit_active.append(emit_active_csr)
        return orig_export_csr(
            export_root,
            release_dir,
            emit_family_shards=emit_family_shards,
            max_family_shard_bytes=max_family_shard_bytes,
        )

    monkeypatch.setattr(eg, "export_csr_parquet", _track2_export_csr)

    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    export_dir = tmp_path / "export-track2"
    pp.export_public_release(
        cat_dir,
        export_dir,
        published_at="2026-12-25T00:00:00Z",
        emit_v2=True,
        emit_graph_artifacts=True,
    )
    assert seen_emit_active == [True]


def test_nits_duckdb_memory_limit_active_rel_type_bounds_and_refresh_symlink(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """NITs 1-3: DuckDB memory_limit/temp_dir validation, active rel_type_id bounds, and refresh symlink skip."""
    # NIT 1: invalid SPICYENTITIES_EXPORT_DUCKDB_MEMORY_LIMIT fails closed
    for bad_mem in ("invalid", "0GB", "-4GB", "4GB; SELECT 1", "   "):
        monkeypatch.setenv("SPICYENTITIES_EXPORT_DUCKDB_MEMORY_LIMIT", bad_mem)
        with pytest.raises(ValueError, match="SPICYENTITIES_EXPORT_DUCKDB_MEMORY_LIMIT"):
            pp._open_bounded_export_duckdb(tmp_path / "duckdb-tmp")
    monkeypatch.delenv("SPICYENTITIES_EXPORT_DUCKDB_MEMORY_LIMIT", raising=False)
    with pytest.raises(ValueError, match="local path|remote URI"):
        pp._open_bounded_export_duckdb("s3://bucket/tmp")  # type: ignore[arg-type]

    # NIT 2: out-of-range rel_type_id on graph_topology_active.parquet fails audit_export_dir!
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    export_dir = tmp_path / "export-nit2"
    v1 = pp.export_public_release(
        cat_dir, export_dir, published_at="2026-12-25T00:00:00Z", emit_v2=True, emit_graph_artifacts=True
    )
    rel_dir = export_dir / v1["prefix"]
    from spicyentities import entity_graph as eg

    nodes_active_schema = getattr(eg, "GRAPH_NODES_ACTIVE_SCHEMA", pp._FALLBACK_GRAPH_NODES_ACTIVE_SCHEMA)
    orgs_tbl = pa.concat_tables([pq.read_table(export_dir / p["path"]) for p in v1["tables"]["organizations"]["parts"]])
    e0, e1 = orgs_tbl["org_id"].to_pylist()[:2]
    act_nodes = pa.table(
        {
            "node_idx": pa.array([0, 1], type=pa.int32()),
            "entity_id": pa.array(sorted([e0, e1]), type=pa.string()),
            "entity_kind": pa.array([0, 0], type=pa.int8()),
            "out_offset": pa.array([0, 1], type=pa.int32()),
            "current_out_degree": pa.array([1, 0], type=pa.int32()),
            "out_degree": pa.array([1, 0], type=pa.int32()),
            "in_degree": pa.array([0, 1], type=pa.int32()),
            "link_degree": pa.array([1, 1], type=pa.int32()),
            "strict_degree": pa.array([1, 1], type=pa.int32()),
            "hub_class": pa.array(["none", "none"], type=pa.string()),
            "canonical_name": pa.array(["Org A", "Org B"], type=pa.string()),
        },
        schema=nodes_active_schema,
    )
    act_topo_oob = pa.table(
        {
            "edge_idx": pa.array([0], type=pa.int32()),
            "src_idx": pa.array([0], type=pa.int32()),
            "dst_idx": pa.array([1], type=pa.int32()),
            "rel_type_id": pa.array([5], type=pa.int16()),  # Out of bounds for 1-element vocab!
            "flags": pa.array([1 | 32 | 64], type=pa.uint8()),
            "valid_from": pa.array([None], type=pa.date32()),
            "valid_through": pa.array([None], type=pa.date32()),
            "episode_count": pa.array([1], type=pa.int32()),
        },
        schema=eg.GRAPH_TOPOLOGY_SCHEMA,
    ).replace_schema_metadata(
        {b"spicyentities.rel_type_vocab": json.dumps(["ultimate_parent"]).encode("utf-8")}
    )
    pq.write_table(act_nodes, rel_dir / "graph_nodes_active.parquet", compression="zstd")
    pq.write_table(act_topo_oob, rel_dir / "graph_topology_active.parquet", compression="zstd")
    with pytest.raises(pp.PrivacyAuditError, match="rel_type_id out of range"):
        pp.audit_export_dir(rel_dir)

    # NIT 3: symlinked publication.v2.json is skipped in refresh._try_publish_sidecar (falls back to real v1)!
    export_v1_v2 = tmp_path / "export-nit3"
    pp.export_public_release(
        cat_dir, export_v1_v2, published_at="2026-12-25T00:00:00Z", emit_v2=True, emit_legacy_v1=True
    )
    moved_v2 = tmp_path / "moved-v2.json"
    (export_v1_v2 / "publication.v2.json").rename(moved_v2)
    (export_v1_v2 / "publication.v2.json").symlink_to(moved_v2)
    loaded_manifests: list[Path] = []
    orig_load = ddk_sidecar.load_publication_manifest

    def _spy_load(*args: Any, **kwargs: Any) -> Any:
        if kwargs.get("publication_manifest") is not None:
            loaded_manifests.append(Path(kwargs["publication_manifest"]))
        return orig_load(*args, **kwargs)

    monkeypatch.setattr(ddk_sidecar, "load_publication_manifest", _spy_load)
    res_sidecar = refresh._try_publish_sidecar(
        catalog_dir=cat_dir,
        data_dir=cat_dir,
        stage_dir=export_v1_v2,
        client=None,
        bucket="spicy-regs",
        prefix="ddk-catalogs/spicyentities",
        base_url="https://data.spicygov.ai/spicyentities",
        expected_lock_sha256="a" * 64,
        dry_run=True,
    )
    assert res_sidecar["status"] == "dry-run"
    assert loaded_manifests[-1].name == "publication.v1.json"


@mock_aws
def test_v2_only_default_export_skips_v1_monoliths_verifies_and_measures_savings(tmp_path: Path) -> None:
    """ss-f48a: Default export is sharded v2-only (0 v1 monoliths, 0 v1 search_entities, node-less graph_nodes,
    v2-sealed resolver pack, and significant byte reduction vs dual v1+v2 baseline)."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)

    # 1. Default export_public_release() with NO legacy/v2 flags -> sharded v2-only!
    out_v2 = tmp_path / "export-v2-default"
    manifest_v2 = pp.export_public_release(
        cat_dir,
        out_v2,
        published_at="2026-12-26T00:00:00Z",
        emit_graph_artifacts=True,
        emit_derived_tables=True,
    )
    assert manifest_v2["schemaVersion"] == pp.SCHEMA_VERSION_V2
    assert not (out_v2 / "publication.v1.json").exists()
    assert (out_v2 / "publication.v2.json").is_file()

    rel_v2 = out_v2 / manifest_v2["prefix"]
    # Small tables under shard_max_bytes coalesce to 1 single Parquet part (eliminating tiny-file sprawl);
    # zero legacy publication.v1.json and zero monolithic search_entities/part-*.parquet!
    for tname in pp.SHARDED_TABLE_PARTITION_COLUMNS:
        if tname in manifest_v2["tables"] and manifest_v2["tables"][tname]["rows"] > 0:
            tentry = manifest_v2["tables"][tname]
            assert tentry["bytes"] <= pp.DEFAULT_V2_SHARD_MAX_BYTES
            assert tentry["partitionKeys"] == []
            assert len(tentry["parts"]) == 1
            assert (rel_v2 / pp.PUBLIC_TABLE_MAP[tname].output_filename).is_file()
    # Zero monolithic search_entities/part-*.parquet; only sharded source_id=*/shard_bucket=*/part-*.parquet!
    assert not list((rel_v2 / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet"))
    assert list((rel_v2 / pp.SEARCH_ENTITIES_DIR).rglob("part-*.parquet"))
    # Full graph_nodes.parquet omits redundant 'node' column!
    gn_tbl = pq.read_table(rel_v2 / "graph_nodes.parquet")
    assert "node" not in gn_tbl.column_names

    # verify_export_dir passes 100% with zero false failures expecting publication.v1.json!
    verified = pp.verify_export_dir(out_v2)
    assert verified["audit"]["passed"] is True
    assert verified["audit"]["searchEntitiesAudited"] is True
    v2_sha = verified["publicationV2Sha256"]
    assert verified["publicationSha256"] == v2_sha

    # Moto R2 publish with include_resolver_pack=True seals resolver.json to publication.v2.json SHA-256!
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-v2-default-f48a"
    s3.create_bucket(Bucket=bucket)
    receipt = pp.publish_export_to_r2(out_v2, client=s3, bucket=bucket, dry_run=False, include_resolver_pack=True)
    assert receipt["selectionVerified"] is True
    assert receipt["selectionV2Verified"] is True
    assert receipt["manifestKey"] is None
    assert receipt["manifestV2Key"] == "spicyentities/publication.v2.json"
    assert "spicyentities/publication.v1.json" not in receipt["uploaded"]
    assert receipt["resolver"]["publicationSha256"] == v2_sha
    assert receipt["resolver"]["publicationV2Sha256"] == v2_sha
    seal_key = f"{receipt['resolver']['prefix']}/{resolver.SEAL}"
    seal_doc = json.loads(s3.get_object(Bucket=bucket, Key=seal_key)["Body"].read())
    assert seal_doc["publicationSha256"] == v2_sha
    assert seal_doc["publicationV2Sha256"] == v2_sha

    # 2. Also verify seed-v68 16-table default v2-only export (with relationship_episodes & coverage_ledger)!
    v68_cat, v68_data = _build_synthetic_v68_catalog(tmp_path / "compiled-v68")
    out_v68_v2 = tmp_path / "export-v68-v2-default"
    man_v68_v2 = pp.export_public_release(
        v68_cat,
        out_v68_v2,
        data_dir=v68_data,
        published_at="2026-12-26T00:00:00Z",
    )
    assert not (out_v68_v2 / "publication.v1.json").exists()
    assert (out_v68_v2 / "publication.v2.json").is_file()
    for tname in pp.SHARDED_TABLE_PARTITION_COLUMNS:
        assert man_v68_v2["tables"][tname]["partitionKeys"] == []
        assert len(man_v68_v2["tables"][tname]["parts"]) == 1
    assert man_v68_v2["privacyAudit"]["searchEntitiesAudited"] is True
    assert pp.verify_export_dir(out_v68_v2)["audit"]["passed"] is True

    # 3. Compare total release bytes vs explicit dual v1+v2 baseline (emit_legacy_v1=True, emit_v2=True).
    out_dual = tmp_path / "export-dual-baseline"
    pp.export_public_release(
        v68_cat,
        out_dual,
        data_dir=v68_data,
        published_at="2026-12-26T00:00:00Z",
        emit_v2=True,
        emit_legacy_v1=True,
        shard_max_bytes=1,
    )
    assert (out_dual / "publication.v1.json").is_file()
    assert (out_dual / "publication.v2.json").is_file()

    def _dir_parquet_bytes(root: Path) -> int:
        return sum(p.stat().st_size for p in root.rglob("*.parquet"))

    v2_bytes = _dir_parquet_bytes(out_v68_v2)
    dual_bytes = _dir_parquet_bytes(out_dual)
    assert v2_bytes < dual_bytes
    saved_pct = (dual_bytes - v2_bytes) / dual_bytes * 100.0
    assert saved_pct >= 25.0, f"Expected substantial v2-only byte savings vs dual v1+v2, got {saved_pct:.1f}%"



