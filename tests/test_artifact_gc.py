"""Unit and fail-closed invariant tests for `spicyentities.artifact_gc`."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from spicyentities import artifact_gc


def _write_bytes(path: Path, data: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def _make_ledger(
    ledger_dir: Path,
    store_dir: Path,
    *,
    manifest_shards: dict[str, bytes],
    orphan_shards: dict[str, bytes] | None = None,
) -> Path:
    ledger_dir.mkdir(parents=True, exist_ok=True)
    shards_dir = store_dir / "shards"
    shards_dir.mkdir(parents=True, exist_ok=True)

    shard_entries: list[dict[str, Any]] = []
    first = 1
    for fname, payload in sorted(manifest_shards.items()):
        _write_bytes(shards_dir / fname, payload)
        sha = hashlib.sha256(payload).hexdigest()
        shard_entries.append(
            {
                "first": first,
                "last": first + 9,
                "bytes": len(payload),
                "sha256": sha,
                "headSha256": sha,
                "file": fname,
            }
        )
        first += 10

    for fname, payload in sorted((orphan_shards or {}).items()):
        _write_bytes(shards_dir / fname, payload)

    rel_store = Path("..") / store_dir.relative_to(ledger_dir.parent) if store_dir.is_relative_to(ledger_dir.parent) else store_dir
    (ledger_dir / "shards.json").write_text(
        json.dumps({"store": str(rel_store), "shardLines": 100000, "shards": shard_entries}, indent=2),
        encoding="utf-8",
    )
    (ledger_dir / "head.json").write_text(json.dumps({"lines": first - 1, "sha256": "a" * 64}), encoding="utf-8")
    (ledger_dir / "entity-ids.jsonl").write_text('{"id":"org:0000000000000001"}\n', encoding="utf-8")
    return ledger_dir


def test_plan_gc_protects_all_allowlisted_evidence_and_identifies_reclaimable_buckets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("SPICYENTITIES_LEDGER_STORE", raising=False)
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()

    # 1. Unconditional `comment-*` protection (several dirs + nested files).
    for name in ("comment-alpha-20261216", "comment-bridge-20261213", "comment-refresh-20261215"):
        _write_bytes(artifacts / name / "evidence.json", b'{"keep": true}')

    # 2. Active release directories (default v67, public67, v68, public68 + custom v69 + nested active dir).
    for rel_name in ("v67", "public67", "v68", "public68", "v69"):
        _write_bytes(artifacts / rel_name / "catalog.lock.json", b"active-lock")

    # Nested active release and current.json sidecar inside a spicyentities-* wrapper protect the wrapper too.
    nested_v67 = artifacts / "spicyentities-refresh-live" / "v67"
    _write_bytes(nested_v67 / "marker.txt", b"nested-v67")
    nested_side = artifacts / "spicyentities-sidecar-live" / "custom-sidecar" / "current.json"
    _write_bytes(nested_side, json.dumps({"schema_version": "ddk-remote-pointer-v1", "release_id": "abc"}).encode("utf-8"))

    # 3. `.generations/current` symlink resolving into another spicyentities-* dir protects its target.
    gen_target = artifacts / "spicyentities-linked-gen-target" / "gen-001"
    _write_bytes(gen_target / "catalog" / "catalog.lock.json", b"gen-lock")
    gen_dir = artifacts / "v68" / ".spicyentities-cat.generations"
    gen_dir.mkdir(parents=True)
    (gen_dir / "current").symlink_to(gen_target)

    # 4. `publication.v1.json` referencing a release prefix inside another spicyentities-* dir protects it.
    pub_target = artifacts / "spicyentities-published-release"
    _write_bytes(pub_target / "people.parquet", b"parquet-bytes")
    pub_dir = artifacts / "public68"
    (pub_dir / "publication.v1.json").write_text(
        json.dumps(
            {
                "releaseId": "urn:spicyentities:release:seed-v68:abc",
                "prefix": "../spicyentities-published-release",
            }
        ),
        encoding="utf-8",
    )

    # 5. `selection.json` pointing to a catalogDir inside a spicyentities-* dir protects it.
    sel_catalog = artifacts / "spicyentities-selected-by-spicygov" / "catalog"
    _write_bytes(sel_catalog / "catalog.lock.json", b"selected-lock")
    selection_json = tmp_path / "spicygov-selection.json"
    selection_json.write_text(json.dumps({"catalogDir": str(sel_catalog)}), encoding="utf-8")

    # 6. Shared runtime & pinned evidence (`docspec-runtime`, `irs-eo-bmf`, `spicyentities-irs-eo-bmf`,
    #    `phase2/` and `spicyentities-phase2-20261204/` except their `scratch/` subdirs).
    _write_bytes(artifacts / "docspec-runtime" / "docspec", b"binary")
    _write_bytes(artifacts / "irs-eo-bmf" / "irs_eo_bmf.parquet", b"bmf-1")
    _write_bytes(artifacts / "spicyentities-irs-eo-bmf" / "irs_eo_bmf.parquet", b"bmf-2")
    _write_bytes(artifacts / "phase2" / "acquisitions" / "P4.parquet", b"pinned-p4")
    _write_bytes(artifacts / "phase2" / "scratch" / "tmp1.bin", b"1234567890")
    _write_bytes(artifacts / "spicyentities-phase2-20261204" / "acquisitions" / "RL0.parquet", b"pinned-rl0")
    _write_bytes(artifacts / "spicyentities-phase2-20261204" / "scratch" / "tmp2.bin", b"abcdefgh")

    # 7. Ledger directory + shard store with 2 pinned shards and 1 orphan shard.
    ledger_store = artifacts / "spicyentities-ledger"
    ledger_dir = _make_ledger(
        tmp_path / "ledger",
        ledger_store,
        manifest_shards={
            "entity-ids.000000001-000000010.aaaa.jsonl": b"shard-one-bytes",
            "entity-ids.000000011-000000020.bbbb.jsonl": b"shard-two-bytes",
        },
        orphan_shards={
            "entity-ids.000000021-000000030.orphan.jsonl": b"orphan-shard-payload",
        },
    )

    # 8. Unpinned superseded `spicyentities-*` directories (reclaimable) + unrelated sibling dir (untouched).
    _write_bytes(artifacts / "spicyentities-old-experiment-1" / "dump.parquet", b"x" * 100)
    _write_bytes(artifacts / "spicyentities-old-experiment-2" / "notes.txt", b"y" * 50)
    _write_bytes(artifacts / "unrelated-other-project" / "data.bin", b"z" * 200)

    report = artifact_gc.plan_gc(
        artifacts,
        ledger_dir=ledger_dir,
        selection_jsons=(selection_json,),
        active_releases=("v69",),
        dry_run=True,
    )

    assert report["ok"] is True
    assert report["dryRun"] is True
    assert report["deleted"] == 0
    assert report["schemaVersion"] == artifact_gc.SCHEMA_VERSION

    reclaimable_paths = {Path(item["path"]) for item in report["reclaimable"]}
    protected_paths = {Path(item["path"]) for item in report["protected"]}

    expected_reclaimable = {
        (artifacts / "spicyentities-old-experiment-1").resolve(),
        (artifacts / "spicyentities-old-experiment-2").resolve(),
        (artifacts / "phase2" / "scratch").resolve(),
        (artifacts / "spicyentities-phase2-20261204" / "scratch").resolve(),
        (ledger_store / "shards" / "entity-ids.000000021-000000030.orphan.jsonl").resolve(),
    }
    assert reclaimable_paths == expected_reclaimable

    # Verify every protected artifact is in `protected` and NEVER in `reclaimable`.
    must_be_protected = {
        (artifacts / "comment-alpha-20261216").resolve(),
        (artifacts / "comment-bridge-20261213").resolve(),
        (artifacts / "comment-refresh-20261215").resolve(),
        (artifacts / "v67").resolve(),
        (artifacts / "public67").resolve(),
        (artifacts / "v68").resolve(),
        (artifacts / "public68").resolve(),
        (artifacts / "v69").resolve(),
        (artifacts / "spicyentities-refresh-live").resolve(),
        (artifacts / "spicyentities-sidecar-live").resolve(),
        (artifacts / "spicyentities-linked-gen-target").resolve(),
        (artifacts / "spicyentities-published-release").resolve(),
        (artifacts / "spicyentities-selected-by-spicygov").resolve(),
        (artifacts / "docspec-runtime").resolve(),
        (artifacts / "irs-eo-bmf").resolve(),
        (artifacts / "spicyentities-irs-eo-bmf").resolve(),
        (artifacts / "phase2").resolve(),
        (artifacts / "spicyentities-phase2-20261204").resolve(),
        (artifacts / "spicyentities-ledger").resolve(),
        (ledger_store / "shards" / "entity-ids.000000001-000000010.aaaa.jsonl").resolve(),
        (ledger_store / "shards" / "entity-ids.000000011-000000020.bbbb.jsonl").resolve(),
        (ledger_dir / "shards.json").resolve(),
        (ledger_dir / "head.json").resolve(),
        (ledger_dir / "entity-ids.jsonl").resolve(),
    }
    assert must_be_protected <= protected_paths
    assert reclaimable_paths.isdisjoint(must_be_protected)
    assert (artifacts / "unrelated-other-project").resolve() not in reclaimable_paths

    # Verify exact byte accounting per bucket and overall.
    assert report["buckets"]["unpinned_spicyentities_dir"]["count"] == 2
    assert report["buckets"]["unpinned_spicyentities_dir"]["bytes"] == 150
    assert report["buckets"]["phase2_scratch"]["count"] == 2
    assert report["buckets"]["phase2_scratch"]["bytes"] == 18
    assert report["buckets"]["orphan_ledger_shard"]["count"] == 1
    assert report["buckets"]["orphan_ledger_shard"]["bytes"] == len(b"orphan-shard-payload")
    assert report["totals"]["reclaimableBytes"] == 150 + 18 + len(b"orphan-shard-payload")
    assert report["totals"]["protectedCommentDirs"] == 3
    assert report["totals"]["protectedLedgerShards"] == 2
    assert "DRY-RUN ONLY" in report["humanSummary"]

    # Confirm zero files were deleted on disk.
    for path in expected_reclaimable:
        assert path.exists()


def test_selection_json_comment_follow_state_chain_protects_catalog(tmp_path: Path) -> None:
    """`selection.json` in comment-follow state schema protects the resolved catalog and its enclosing dir."""
    artifacts = tmp_path / "artifacts"
    target_cat = artifacts / "spicyentities-comment-pinned" / ".spicyentities-cat.generations" / "gen-live" / "catalog"
    _write_bytes(target_cat / "catalog.lock.json", b"live-lock")
    _write_bytes(
        target_cat.parent / "data" / "release-summary.json",
        json.dumps({"catalogDir": str(target_cat)}).encode("utf-8"),
    )
    state_dir = tmp_path / "state"
    labels_manifest = state_dir / "runs" / "run-1" / "labels" / "manifest.json"
    _write_bytes(
        labels_manifest,
        json.dumps({"selected": "v68", "inputs": {"v68": {"catalog": str(target_cat)}}}).encode("utf-8"),
    )
    selection_json = state_dir / "selection.json"
    _write_bytes(selection_json, json.dumps({"run": "run-1", "pins": "p1"}).encode("utf-8"))

    # Also add an unpinned sibling dir to confirm GC still distinguishes pinned vs unpinned.
    _write_bytes(artifacts / "spicyentities-superseded" / "old.txt", b"old")

    report = artifact_gc.plan_gc(artifacts, selection_jsons=(selection_json,), dry_run=True)
    reclaimable_paths = {Path(item["path"]) for item in report["reclaimable"]}
    assert reclaimable_paths == {(artifacts / "spicyentities-superseded").resolve()}
    assert (artifacts / "spicyentities-comment-pinned").resolve() not in reclaimable_paths


def test_fail_closed_refusals_and_non_dry_run(tmp_path: Path) -> None:
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()

    with pytest.raises(ValueError, match="strictly read-only"):
        artifact_gc.plan_gc(artifacts, dry_run=False)

    with pytest.raises(FileNotFoundError):
        artifact_gc.plan_gc(tmp_path / "does-not-exist", dry_run=True)

    with pytest.raises(FileNotFoundError):
        artifact_gc.plan_gc(artifacts, selection_jsons=(tmp_path / "missing-selection.json",), dry_run=True)

    bad_sel = _write_bytes(tmp_path / "bad-selection.json", b"{not valid json")
    with pytest.raises(ValueError, match="Failed to parse selection JSON"):
        artifact_gc.plan_gc(artifacts, selection_jsons=(bad_sel,), dry_run=True)

    empty_ledger = tmp_path / "empty-ledger"
    empty_ledger.mkdir()
    with pytest.raises(FileNotFoundError, match="shards.json"):
        artifact_gc.plan_gc(artifacts, ledger_dir=empty_ledger, dry_run=True)

    # CLI requires --dry-run and rejects unknown delete flags.
    with pytest.raises(SystemExit) as exc_no_dry:
        artifact_gc.main(["--artifacts-root", str(artifacts)])
    assert exc_no_dry.value.code == 2

    with pytest.raises(SystemExit) as exc_del:
        artifact_gc.main(["--dry-run", "--delete", "--artifacts-root", str(artifacts)])
    assert exc_del.value.code == 2


def test_hard_protection_invariant_gate_raises_on_any_violation(tmp_path: Path) -> None:
    """`_assert_protection_invariants` must fail closed before emitting any violating reclaimable entry."""
    artifacts = (tmp_path / "artifacts").resolve()
    artifacts.mkdir()
    live_target = artifacts / "spicyentities-live-target"
    live_target.mkdir()

    def _entry(path: Path, bucket: str = "unpinned_spicyentities_dir") -> artifact_gc.ReclaimableEntry:
        return artifact_gc.ReclaimableEntry(
            path=path,
            resolved_path=path,
            bucket=bucket,
            byte_size=10,
            reason="planted violation",
        )

    violations = [
        # 1. comment-* directory or descendant
        _entry(artifacts / "comment-bridge-20261213"),
        _entry(artifacts / "comment-bridge-20261213" / "sub"),
        # 2. active release directory
        _entry(artifacts / "v67"),
        _entry(artifacts / "public68"),
        # 3. live pointer target
        _entry(live_target),
        # 4. shared runtime & pinned evidence
        _entry(artifacts / "docspec-runtime"),
        _entry(artifacts / "irs-eo-bmf"),
        _entry(artifacts / "spicyentities-irs-eo-bmf"),
        _entry(artifacts / "spicyentities-ledger"),
        _entry(artifacts / "phase2", bucket="phase2_scratch"),
        _entry(artifacts / "phase2" / "acquisitions", bucket="phase2_scratch"),
        _entry(artifacts / "spicyentities-phase2-20261204" / "acquisitions", bucket="phase2_scratch"),
        # 5. ledger control files and pinned shards
        _entry(tmp_path / "ledger" / "shards.json", bucket="orphan_ledger_shard"),
        _entry(tmp_path / "ledger" / "head.json", bucket="orphan_ledger_shard"),
        _entry(tmp_path / "ledger" / "entity-ids.jsonl", bucket="orphan_ledger_shard"),
        _entry(artifacts / "spicyentities-ledger" / "shards" / "pinned-shard.jsonl", bucket="orphan_ledger_shard"),
        # 6. unsupported bucket name
        _entry(artifacts / "spicyentities-x", bucket="arbitrary_delete"),
    ]

    for bad in violations:
        with pytest.raises(artifact_gc.ProtectionInvariantError):
            artifact_gc._assert_protection_invariants(
                artifacts_root=artifacts,
                reclaimable=[bad],
                protected=[],
                active_release_names=frozenset(artifact_gc.DEFAULT_ACTIVE_RELEASES),
                live_pointer_targets={live_target: ("selection_pointer", "live")},
                manifest_shard_names=frozenset({"pinned-shard.jsonl"}),
                protected_ledger_dirs=frozenset({(tmp_path / "ledger").resolve()}),
            )

    # 7. Disjointness: reclaiming an ancestor of a protected path MUST raise ProtectionInvariantError.
    parent = artifacts / "spicyentities-container"
    child = parent / "protected-child"
    with pytest.raises(artifact_gc.ProtectionInvariantError, match="contains protected path"):
        artifact_gc._assert_protection_invariants(
            artifacts_root=artifacts,
            reclaimable=[_entry(parent)],
            protected=[
                artifact_gc.ProtectedEntry(
                    path=child,
                    resolved_path=child,
                    category="active_release",
                    reason="nested active release",
                )
            ],
            active_release_names=frozenset(artifact_gc.DEFAULT_ACTIVE_RELEASES),
            live_pointer_targets={},
            manifest_shard_names=frozenset(),
            protected_ledger_dirs=frozenset(),
        )


def test_flat_ledger_dir_protects_manifest_shards_and_reports_orphans(tmp_path: Path) -> None:
    """Ledger directories holding shards directly (without external store) also protect pinned shards and catch orphans."""
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    ledger_dir = tmp_path / "data" / "ledger"
    ledger_dir.mkdir(parents=True)
    pinned_name = "entity-ids.000000001-000000100.1111.jsonl"
    orphan_name = "entity-ids.000000101-000000200.9999.jsonl"
    _write_bytes(ledger_dir / pinned_name, b"pinned")
    _write_bytes(ledger_dir / orphan_name, b"orphan-12345")
    (ledger_dir / "shards.json").write_text(
        json.dumps({"shards": [{"file": pinned_name}]}),
        encoding="utf-8",
    )
    (ledger_dir / "head.json").write_text(json.dumps({"lines": 100}), encoding="utf-8")
    (ledger_dir / "entity-ids.jsonl").write_text("", encoding="utf-8")

    report = artifact_gc.plan_gc(artifacts, ledger_dir=ledger_dir, dry_run=True)
    reclaimable_paths = {Path(item["path"]) for item in report["reclaimable"]}
    protected_paths = {Path(item["path"]) for item in report["protected"]}

    assert reclaimable_paths == {(ledger_dir / orphan_name).resolve()}
    assert (ledger_dir / pinned_name).resolve() in protected_paths
    assert (ledger_dir / "shards.json").resolve() in protected_paths
    assert (ledger_dir / "head.json").resolve() in protected_paths
    assert (ledger_dir / "entity-ids.jsonl").resolve() in protected_paths
    assert report["totals"]["protectedLedgerShards"] == 1
    assert report["buckets"]["orphan_ledger_shard"]["bytes"] == len(b"orphan-12345")


def test_root_level_publication_manifest_protects_referenced_prefix_without_blocking_siblings(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A `publication.v1.json` directly in `artifacts_root` protects its target prefix while leaving superseded dirs reclaimable."""
    artifacts = tmp_path / "artifacts"
    _write_bytes(artifacts / "spicyentities-live-pub" / "people.parquet", b"live")
    _write_bytes(artifacts / "spicyentities-old-pub" / "people.parquet", b"stale")
    _write_bytes(
        artifacts / "publication.v1.json",
        json.dumps({"prefix": "spicyentities-live-pub", "releaseId": "urn:spicyentities:release:seed-v68:live"}).encode(
            "utf-8"
        ),
    )

    rc = artifact_gc.main(["--dry-run", "--artifacts-root", str(artifacts)])
    assert rc == 0
    summary = capsys.readouterr().out
    assert "DRY-RUN ONLY" in summary
    assert "spicyentities-old-pub" in summary
    assert "spicyentities-live-pub" not in summary

    rc_json = artifact_gc.main(["--dry-run", "--artifacts-root", str(artifacts), "--json"])
    assert rc_json == 0
    doc = json.loads(capsys.readouterr().out)
    reclaimable_paths = {Path(item["path"]) for item in doc["reclaimable"]}
    assert reclaimable_paths == {(artifacts / "spicyentities-old-pub").resolve()}
    assert (artifacts / "spicyentities-live-pub").resolve() in {Path(item["path"]) for item in doc["protected"]}
