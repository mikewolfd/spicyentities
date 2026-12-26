"""End-to-end tests for wiring `spicyentities.site_shards` into `publish_public` and `refresh`."""

from __future__ import annotations

import base64
import copy
import gzip
import hashlib
import json
import shutil
import subprocess
import threading
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from spicyentities import publish_public as pp
from spicyentities import refresh, site_shards
from tests.test_publish_public import _build_synthetic_catalog


class _ThreadSafeMockR2Client:
    """Minimal thread-safe S3/R2 mock enforcing ContentMD5, IfNoneMatch, pagination, and exact call ordering."""

    def __init__(self, *, fail_key: str | None = None) -> None:
        self._lock = threading.Lock()
        self.objects: dict[str, dict[str, Any]] = {}
        self.put_calls: list[tuple[int, str, dict[str, Any]]] = []
        self.head_calls: list[str] = []
        self.list_calls: int = 0
        self._seq = 0
        self._fail_key = fail_key

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        bucket = kwargs["Bucket"]
        key = kwargs["Key"]
        body_raw = kwargs["Body"]
        body = body_raw.read() if hasattr(body_raw, "read") else bytes(body_raw)
        md5_hex = hashlib.md5(body, usedforsecurity=False).hexdigest()
        expected_b64 = base64.b64encode(bytes.fromhex(md5_hex)).decode("ascii")
        if "ContentMD5" in kwargs and kwargs["ContentMD5"] != expected_b64:
            raise ClientError(
                {"Error": {"Code": "BadDigest", "Message": "MD5 mismatch"}, "ResponseMetadata": {"HTTPStatusCode": 400}},
                "PutObject",
            )
        if self._fail_key is not None and key == self._fail_key:
            raise ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "Simulated 403"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
                "PutObject",
            )
        recorded_kwargs = {k: v for k, v in kwargs.items() if k != "Body"}
        with self._lock:
            seq = self._next_seq()
            self.put_calls.append((seq, key, recorded_kwargs))
            full_key = f"{bucket}/{key}"
            existing = self.objects.get(full_key)
            if kwargs.get("IfNoneMatch") == "*" and existing is not None:
                raise ClientError(
                    {
                        "Error": {"Code": "PreconditionFailed", "Message": "Already exists"},
                        "ResponseMetadata": {"HTTPStatusCode": 412},
                    },
                    "PutObject",
                )
            if "IfMatch" in kwargs:
                want_etag = str(kwargs["IfMatch"]).strip('"')
                cur_etag = str(existing["ETag"]).strip('"') if existing is not None else ""
                if existing is None or cur_etag != want_etag:
                    raise ClientError(
                        {
                            "Error": {"Code": "PreconditionFailed", "Message": "ETag mismatch"},
                            "ResponseMetadata": {"HTTPStatusCode": 412},
                        },
                        "PutObject",
                    )
            entry: dict[str, Any] = {
                "Body": body,
                "ContentLength": len(body),
                "ETag": f'"{md5_hex}"',
                "ContentType": kwargs.get("ContentType"),
                "CacheControl": kwargs.get("CacheControl"),
                "Metadata": dict(kwargs.get("Metadata") or {}),
            }
            if "ContentEncoding" in kwargs and kwargs["ContentEncoding"] is not None:
                entry["ContentEncoding"] = kwargs["ContentEncoding"]
            self.objects[full_key] = entry
        return {"ETag": f'"{md5_hex}"'}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        bucket = kwargs["Bucket"]
        key = kwargs["Key"]
        with self._lock:
            self.head_calls.append(key)
            entry = self.objects.get(f"{bucket}/{key}")
            if entry is None:
                raise ClientError(
                    {"Error": {"Code": "404", "Message": "Not Found"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                    "HeadObject",
                )
            out = {k: v for k, v in entry.items() if k != "Body"}
            out["Metadata"] = dict(entry["Metadata"])
            return out

    def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
        bucket = kwargs["Bucket"]
        prefix = kwargs.get("Prefix", "")
        token = kwargs.get("ContinuationToken")
        page_size = 1000
        with self._lock:
            self.list_calls += 1
            bpref = f"{bucket}/"
            matching = sorted(
                (k.removeprefix(bpref), v)
                for k, v in self.objects.items()
                if k.startswith(bpref) and k.removeprefix(bpref).startswith(prefix)
            )
        start = int(token) if token is not None else 0
        chunk = matching[start : start + page_size]
        is_truncated = (start + page_size) < len(matching)
        resp: dict[str, Any] = {
            "Contents": [
                {"Key": k, "Size": v["ContentLength"], "ETag": v["ETag"]}
                for k, v in chunk
            ],
            "IsTruncated": is_truncated,
        }
        if is_truncated:
            resp["NextContinuationToken"] = str(start + page_size)
        return resp


def test_default_emit_site_shards_false_leaves_publication_v2_unchanged(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)

    # 1. Default export (emit_site_shards=False, emit_graph_artifacts=False)
    out_default = tmp_path / "export-default"
    manifest_default = pp.export_public_release(cat_dir, out_default, published_at="2026-12-26T00:00:00Z")
    assert "siteShards" not in manifest_default
    v2_default = json.loads((out_default / "publication.v2.json").read_text(encoding="utf-8"))
    assert "siteShards" not in v2_default
    assert not (out_default / v2_default["prefix"] / site_shards.SITE_SHARDS_DIRNAME).exists()
    ver_default = pp.verify_export_dir(out_default)
    assert ver_default["audit"]["siteShardsAudited"] is False

    # 2. Graph artifacts enabled, emit_site_shards still defaults to False
    out_graph = tmp_path / "export-graph"
    manifest_graph = pp.export_public_release(
        cat_dir,
        out_graph,
        published_at="2026-12-26T00:00:00Z",
        emit_graph_artifacts=True,
    )
    assert "graphArtifacts" in manifest_graph
    assert "siteShards" not in manifest_graph
    v2_graph = json.loads((out_graph / "publication.v2.json").read_text(encoding="utf-8"))
    assert "siteShards" not in v2_graph
    assert not (out_graph / v2_graph["prefix"] / site_shards.SITE_SHARDS_DIRNAME).exists()
    ver_graph = pp.verify_export_dir(out_graph)
    assert ver_graph["audit"]["siteShardsAudited"] is False


def test_emit_site_shards_fail_closed_prereqs_and_non_bool(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)

    # Non-bool emit_site_shards fails closed on export_public_release & publish_catalog
    for bad in ("true", "false", 1, 0, None):
        with pytest.raises(ValueError, match="emit_site_shards must be a bool"):
            pp.export_public_release(
                cat_dir,
                tmp_path / f"bad-exp-{bad!r}",
                emit_graph_artifacts=True,
                emit_site_shards=bad,  # type: ignore[arg-type]
            )
        with pytest.raises(ValueError, match="emit_site_shards must be a bool"):
            pp.publish_catalog(
                cat_dir,
                bucket="spicygov-test",
                dry_run=True,
                emit_graph_artifacts=True,
                emit_site_shards=bad,  # type: ignore[arg-type]
            )
        with pytest.raises(ValueError, match="emit_site_shards must be a bool"):
            pp._emit_publication_v2(
                v1_manifest={},
                out_root=tmp_path,
                release_dir=tmp_path,
                rel_prefix="releases/test",
                clean_base="https://data.spicygov.ai/spicyentities",
                shard_max_bytes=None,
                emit_graph_artifacts=True,
                emit_site_shards=bad,  # type: ignore[arg-type]
                written_hashes={},
            )

    # Missing emit_graph_artifacts fails closed
    with pytest.raises(ValueError, match="requires both emit_v2=True and emit_graph_artifacts=True"):
        pp.export_public_release(cat_dir, tmp_path / "no-graph", emit_site_shards=True)
    with pytest.raises(ValueError, match="requires both emit_v2=True and emit_graph_artifacts=True"):
        pp.publish_catalog(cat_dir, bucket="spicygov-test", dry_run=True, emit_site_shards=True)
    with pytest.raises(ValueError, match="emit_site_shards=True requires emit_graph_artifacts=True"):
        pp._emit_publication_v2(
            v1_manifest={},
            out_root=tmp_path,
            release_dir=tmp_path,
            rel_prefix="releases/test",
            clean_base="https://data.spicygov.ai/spicyentities",
            shard_max_bytes=None,
            emit_graph_artifacts=False,
            emit_site_shards=True,
            written_hashes={},
        )

    # Explicit emit_v2=False fails closed even when emit_graph_artifacts=True and emit_legacy_v1=True
    with pytest.raises(ValueError, match="requires both emit_v2=True and emit_graph_artifacts=True"):
        pp.export_public_release(
            cat_dir,
            tmp_path / "no-v2",
            emit_v2=False,
            emit_legacy_v1=True,
            emit_graph_artifacts=True,
            emit_site_shards=True,
        )
    with pytest.raises(ValueError, match="requires both emit_v2=True and emit_graph_artifacts=True"):
        pp.publish_catalog(
            cat_dir,
            bucket="spicygov-test",
            dry_run=True,
            emit_v2=False,
            emit_legacy_v1=True,
            emit_graph_artifacts=True,
            emit_site_shards=True,
        )

    # refresh.run_refresh passthrough also enforces strict bool and graph prereq fail-closed
    with pytest.raises(TypeError, match="emit_site_shards must be a bool"):
        refresh.run_refresh(mode="fixture", emit_graph_artifacts=True, emit_site_shards="true")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="emit_site_shards=True requires emit_graph_artifacts=True"):
        refresh.run_refresh(mode="fixture", emit_site_shards=True)


def test_export_with_site_shards_verify_tamper_and_deferred_commit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    export_dir = tmp_path / "export-ss"

    manifest = pp.export_public_release(
        cat_dir,
        export_dir,
        published_at="2026-12-26T00:00:00Z",
        emit_graph_artifacts=True,
        emit_derived_tables=True,
        emit_site_shards=True,
    )
    v2_path = export_dir / "publication.v2.json"
    assert v2_path.is_file()
    v2_text = v2_path.read_text(encoding="utf-8")
    v2_doc = json.loads(v2_text)
    assert v2_doc == manifest

    # Verify zero host/user absolute paths leak into publication.v2.json or site-shards/manifest.json
    user_root_marker = "/".join(("", "Users", ""))
    assert user_root_marker not in v2_text
    assert str(tmp_path) not in v2_text

    # Verify siteShards block shape and zero double-prefixing
    ss = v2_doc["siteShards"]
    rel_prefix = v2_doc["prefix"]
    expected_prefix = f"{rel_prefix}/{site_shards.SITE_SHARDS_DIRNAME}"
    expected_base_url = f"{pp.DEFAULT_BASE_URL}/{expected_prefix}"
    assert ss["audience"] == "publishable"
    assert ss["schemaVersion"] == site_shards.SITE_SHARDS_SCHEMA_VERSION
    assert ss["releaseId"] == v2_doc["releaseId"]
    assert ss["prefix"] == expected_prefix
    assert ss["baseUrl"] == expected_base_url
    assert ss["connectionsPrefix"] == site_shards.CONNECTIONS_PREFIX
    assert ss["namesPrefix"] == site_shards.NAMES_PREFIX
    assert ss["examplesPath"] == f"{site_shards.EXAMPLE_NAMES_FILE}.json.gz"
    assert ss["manifestPath"] == site_shards.MANIFEST_FILENAME
    assert ss["connectionBuckets"] == site_shards.ENTITY_CONNECTION_FILES
    assert ss["connectionShardCount"] == site_shards.ENTITY_CONNECTION_FILES
    assert ss["connectionsUrl"] == f"{expected_base_url}/{site_shards.CONNECTIONS_PREFIX}"
    assert ss["namesUrl"] == f"{expected_base_url}/{site_shards.NAMES_PREFIX}"
    assert ss["examplesUrl"] == f"{expected_base_url}/{site_shards.EXAMPLE_NAMES_FILE}.json.gz"
    assert ss["manifest"]["path"] == site_shards.MANIFEST_FILENAME
    assert ss["manifest"]["url"] == f"{expected_base_url}/{site_shards.MANIFEST_FILENAME}"
    assert ss["connectionsUrl"].count(expected_prefix) == 1
    assert ss["namesUrl"].count(expected_prefix) == 1
    assert ss["manifest"]["url"].count(expected_prefix) == 1

    # verify_export_dir() PASS
    verified = pp.verify_export_dir(export_dir)
    assert verified["audit"]["passed"] is True
    assert verified["audit"]["siteShardsAudited"] is True

    ss_dir = export_dir / expected_prefix
    ss_manifest_path = ss_dir / site_shards.MANIFEST_FILENAME
    orig_ss_manifest_bytes = ss_manifest_path.read_bytes()
    orig_v2_bytes = v2_path.read_bytes()
    assert user_root_marker.encode("utf-8") not in orig_ss_manifest_bytes

    # Tamper test 1: corrupt site-shards/manifest.json -> verify_export_dir() & audit_export_dir() FAIL
    tampered_doc = json.loads(orig_ss_manifest_bytes.decode("utf-8"))
    tampered_doc["entityCount"] = int(tampered_doc["entityCount"]) + 999
    ss_manifest_path.write_text(json.dumps(tampered_doc, sort_keys=True) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="siteShards.manifest digest/size mismatch"):
        pp.verify_export_dir(export_dir)

    # Tamper test 2: change audience != 'publishable' and re-pin in publication.v2.json -> STILL FAILS
    bad_aud_doc = json.loads(orig_ss_manifest_bytes.decode("utf-8"))
    bad_aud_doc["audience"] = "internal_evidence_only"
    bad_aud_bytes = (json.dumps(bad_aud_doc, sort_keys=True) + "\n").encode("utf-8")
    ss_manifest_path.write_bytes(bad_aud_bytes)
    re_pinned_v2 = copy.deepcopy(v2_doc)
    re_pinned_v2["siteShards"]["manifest"]["sha256"] = hashlib.sha256(bad_aud_bytes).hexdigest()
    re_pinned_v2["siteShards"]["manifest"]["bytes"] = len(bad_aud_bytes)
    v2_path.write_text(json.dumps(re_pinned_v2, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    with pytest.raises(pp.PrivacyAuditError, match="audience"):
        pp.verify_export_dir(export_dir)
    with pytest.raises(pp.PrivacyAuditError, match="site-shards audit failed"):
        pp.audit_export_dir(export_dir / rel_prefix)

    # Restore valid manifests
    ss_manifest_path.write_bytes(orig_ss_manifest_bytes)
    v2_path.write_bytes(orig_v2_bytes)
    assert pp.verify_export_dir(export_dir)["audit"]["siteShardsAudited"] is True

    # Tamper test 3: empty entity-names/examples.json.gz -> verify_export_dir() FAILS
    examples_path = ss_dir / f"{site_shards.EXAMPLE_NAMES_FILE}.json.gz"
    orig_examples = examples_path.read_bytes()
    examples_path.write_bytes(b"")
    with pytest.raises(ValueError, match="empty"):
        pp.verify_export_dir(export_dir)
    examples_path.write_bytes(orig_examples)

    # Tamper test 4: symlink on entity-connections/00/0000.json.gz -> verify_export_dir() FAILS
    shard0_path = ss_dir / site_shards.CONNECTIONS_PREFIX / "00" / "0000.json.gz"
    orig_shard0 = shard0_path.read_bytes()
    external_copy = tmp_path / "external_0000.json.gz"
    external_copy.write_bytes(orig_shard0)
    shard0_path.unlink()
    shard0_path.symlink_to(external_copy)
    with pytest.raises(ValueError, match="symlink"):
        pp.verify_export_dir(export_dir)
    shard0_path.unlink()
    shard0_path.write_bytes(orig_shard0)
    assert pp.verify_export_dir(export_dir)["audit"]["siteShardsAudited"] is True

    # Deferred commit guarantee: if final audit fails after site-shards emission, publication.v2.json never persists
    fail_out = tmp_path / "export-fail-audit"
    call_count = 0
    real_audit = pp._audit_export_dir_impl

    def _fail_on_final_audit(export_p: Path, **kw: Any) -> dict[str, Any]:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return real_audit(export_p, **kw)
        raise pp.PrivacyAuditError("simulated final audit failure after site-shards")

    monkeypatch.setattr(pp, "audit_export_dir", _fail_on_final_audit)
    with pytest.raises(pp.PrivacyAuditError, match="simulated final audit failure"):
        pp.export_public_release(
            cat_dir,
            fail_out,
            published_at="2026-12-26T00:00:00Z",
            emit_graph_artifacts=True,
            emit_site_shards=True,
        )
    assert not (fail_out / "publication.v2.json").exists()
    assert not (fail_out / "publication.v2.json.tmp").exists()


def test_cli_export_and_publish_emit_site_shards(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    out_dir = tmp_path / "cli-export"
    rc = pp.main(
        [
            "export",
            "--catalog-dir",
            str(cat_dir),
            "--output-dir",
            str(out_dir),
            "--emit-graph-artifacts",
            "--emit-site-shards",
        ]
    )
    assert rc == 0
    v2_doc = json.loads((out_dir / "publication.v2.json").read_text(encoding="utf-8"))
    assert "siteShards" in v2_doc
    assert pp.verify_export_dir(out_dir)["audit"]["siteShardsAudited"] is True

    # CLI publish --emit-graph-artifacts --emit-site-shards --dry-run succeeds cleanly
    stage_dir = tmp_path / "cli-pub-stage"
    rc_pub = pp.main(
        [
            "publish",
            "--catalog-dir",
            str(cat_dir),
            "--staging-dir",
            str(stage_dir),
            "--bucket",
            "spicygov-cli-test",
            "--emit-graph-artifacts",
            "--emit-site-shards",
            "--skip-resolver-pack",
            "--dry-run",
        ]
    )
    assert rc_pub == 0
    stage_v2 = json.loads((stage_dir / "publication.v2.json").read_text(encoding="utf-8"))
    assert "siteShards" in stage_v2
    assert stage_v2["siteShards"]["audience"] == "publishable"

    # CLI publish --emit-site-shards without --emit-graph-artifacts fails closed
    with pytest.raises(ValueError, match="requires both emit_v2=True and emit_graph_artifacts=True"):
        pp.main(
            [
                "publish",
                "--catalog-dir",
                str(cat_dir),
                "--bucket",
                "spicygov-cli-test",
                "--emit-site-shards",
                "--skip-resolver-pack",
                "--dry-run",
            ]
        )


def test_publish_export_to_r2_site_shards_headers_ordering_resume_and_isolation(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    export_dir = tmp_path / "export-r2"
    v2_doc = pp.export_public_release(
        cat_dir,
        export_dir,
        published_at="2026-12-26T00:00:00Z",
        emit_graph_artifacts=True,
        emit_derived_tables=True,
        emit_site_shards=True,
    )
    ss_prefix = v2_doc["siteShards"]["prefix"]
    ss_r2_prefix = f"spicyentities/{ss_prefix}/"
    ss_manifest_key = f"{ss_r2_prefix}{site_shards.MANIFEST_FILENAME}"
    v2_manifest_key = "spicyentities/publication.v2.json"
    expected_ss_total = v2_doc["siteShards"]["totalFiles"] + 1  # .json.gz shards + manifest.json

    # 1. Dry-run plans every site-shard key + manifest.json
    dry = pp.publish_export_to_r2(
        export_dir,
        client=None,
        bucket="spicygov-test",
        dry_run=True,
        include_resolver_pack=False,
    )
    assert dry["dryRun"] is True
    assert dry["plannedSiteShards"]["manifestKey"] == ss_manifest_key
    assert dry["plannedSiteShards"]["plannedFiles"] == expected_ss_total
    planned_ss_keys = [k for k in dry["plannedV2Keys"] if k.startswith(ss_r2_prefix)]
    assert len(planned_ss_keys) == expected_ss_total
    assert planned_ss_keys[-1] == ss_manifest_key

    # 2. Live mock R2 publish verifies exact headers (NO ContentEncoding) and strict upload order
    mock_r2 = _ThreadSafeMockR2Client()
    receipt = pp.publish_export_to_r2(
        export_dir,
        client=mock_r2,
        bucket="spicygov-test",
        dry_run=False,
        include_resolver_pack=False,
    )
    assert receipt["selectionVerified"] is True
    assert receipt["selectionV2Verified"] is True
    assert receipt["siteShards"]["manifestKey"] == ss_manifest_key
    assert receipt["siteShards"]["totalFiles"] == expected_ss_total
    assert receipt["siteShards"]["uploadedCount"] == expected_ss_total
    assert receipt["siteShards"]["skippedCount"] == 0

    calls_by_key = {k: (seq, kw) for seq, k, kw in mock_r2.put_calls}
    assert v2_manifest_key in calls_by_key
    assert ss_manifest_key in calls_by_key
    v2_seq = calls_by_key[v2_manifest_key][0]
    ss_manifest_seq, ss_manifest_kw = calls_by_key[ss_manifest_key]

    # (b) site-shards/manifest.json exact headers and NO ContentEncoding
    assert ss_manifest_kw["ContentType"] == "application/json; charset=utf-8"
    assert ss_manifest_kw["CacheControl"] == "public, max-age=31536000, immutable"
    assert "ContentEncoding" not in ss_manifest_kw
    assert all(k.lower().replace("-", "") != "contentencoding" for k in ss_manifest_kw)

    # (a) EVERY site-shards/**/*.json.gz uploaded with application/gzip, immutable CacheControl, NO ContentEncoding
    gz_calls = [(seq, k, kw) for seq, k, kw in mock_r2.put_calls if k.startswith(ss_r2_prefix) and k.endswith(".json.gz")]
    assert len(gz_calls) == v2_doc["siteShards"]["totalFiles"]
    max_gz_seq = 0
    for seq, key, kw in gz_calls:
        assert kw["ContentType"] == "application/gzip", f"Wrong ContentType for {key}: {kw}"
        assert kw["CacheControl"] == "public, max-age=31536000, immutable"
        assert "ContentEncoding" not in kw, f"Forbidden ContentEncoding on {key}: {kw}"
        assert all(hk.lower().replace("-", "") != "contentencoding" for hk in kw)
        assert kw["Metadata"]["audience"] == "publishable"
        if seq > max_gz_seq:
            max_gz_seq = seq

    # (c) Strict ordering: ALL .json.gz shards < site-shards/manifest.json < publication.v2.json
    assert max_gz_seq < ss_manifest_seq < v2_seq
    uploaded_list = receipt["uploaded"]
    v2_idx = uploaded_list.index(v2_manifest_key)
    ss_manifest_idx = uploaded_list.index(ss_manifest_key)
    assert ss_manifest_idx < v2_idx
    assert all(uploaded_list.index(k) < ss_manifest_idx for _, k, _ in gz_calls)

    # Confirm raw stored bytes on R2 for sentinel shards are valid gzip starting with 1f 8b
    examples_r2_key = f"{ss_r2_prefix}{site_shards.EXAMPLE_NAMES_FILE}.json.gz"
    stored_examples = mock_r2.objects[f"spicygov-test/{examples_r2_key}"]["Body"]
    assert stored_examples[:2] == b"\x1f\x8b"
    assert isinstance(json.loads(gzip.decompress(stored_examples).decode("utf-8"))["ids"], list)

    # 3. Idempotent re-publish skips ALL verified existing site-shards (0 new site-shard PUTs)
    puts_before_retry = len(mock_r2.put_calls)
    retry_receipt = pp.publish_export_to_r2(
        export_dir,
        client=mock_r2,
        bucket="spicygov-test",
        dry_run=False,
        include_resolver_pack=False,
    )
    assert retry_receipt["selectionV2Verified"] is True
    assert retry_receipt["siteShards"]["uploadedCount"] == 0
    assert retry_receipt["siteShards"]["skippedCount"] == expected_ss_total
    new_put_keys = [k for _, k, _ in mock_r2.put_calls[puts_before_retry:]]
    assert not any(k.startswith(ss_r2_prefix) for k in new_put_keys)

    # 4. Pre-existing object with forbidden ContentEncoding="gzip" fails closed BEFORE touching publication.v2.json
    mock_r2.objects[f"spicygov-test/{examples_r2_key}"]["ContentEncoding"] = "gzip"
    puts_before_conflict = len(mock_r2.put_calls)
    with pytest.raises(RuntimeError, match="Conflicting or unverifiable immutable site-shard"):
        pp.publish_export_to_r2(
            export_dir,
            client=mock_r2,
            bucket="spicygov-test",
            dry_run=False,
            include_resolver_pack=False,
        )
    assert v2_manifest_key not in [k for _, k, _ in mock_r2.put_calls[puts_before_conflict:]]

    # 5. Failure during site-shard upload aborts fail-closed and NEVER writes publication.v2.json
    failing_r2 = _ThreadSafeMockR2Client(fail_key=examples_r2_key)
    with pytest.raises(ClientError):
        pp.publish_export_to_r2(
            export_dir,
            client=failing_r2,
            bucket="spicygov-test",
            dry_run=False,
            include_resolver_pack=False,
        )
    assert f"spicygov-test/{v2_manifest_key}" not in failing_r2.objects
    assert f"spicygov-test/{ss_manifest_key}" not in failing_r2.objects


def test_emitted_publication_v2_wire_compatible_with_spicydash_node(tmp_path: Path) -> None:
    """Cross-check emitted publication.v2.json directly with spicydash parsePublicationV2 + entityShardsConfigFromManifest."""
    spicydash_wt = Path(__file__).resolve().parents[2] / "wt-spicydash-r2-shards"
    node_bin = shutil.which("node")
    if not spicydash_wt.is_dir() or not (spicydash_wt / "node_modules" / "tsx").exists() or node_bin is None:
        pytest.skip("Sibling wt-spicydash-r2-shards worktree (with tsx) or node runtime not available")

    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)
    export_dir = tmp_path / "export-wire"
    pp.export_public_release(
        cat_dir,
        export_dir,
        published_at="2026-12-26T00:00:00Z",
        emit_graph_artifacts=True,
        emit_derived_tables=True,
        emit_site_shards=True,
    )
    v2_path = export_dir / "publication.v2.json"
    v2_doc = json.loads(v2_path.read_text(encoding="utf-8"))

    js_probe = """
import fs from 'node:fs';
import { parsePublicationV2 } from './src/utils/entities/manifest.ts';
import {
  entityShardsConfigFromManifest,
  resolveEntityConnectionBucketTarget,
} from './src/utils/entities/shardConfig.ts';

const raw = JSON.parse(fs.readFileSync(process.argv[1], 'utf8'));
const manifestUrl = 'https://data.spicygov.ai/spicyentities/publication.v2.json';
const parsed = parsePublicationV2(raw, manifestUrl);
const cfg = entityShardsConfigFromManifest(parsed);
const target0 = cfg ? resolveEntityConnectionBucketTarget(cfg, 0) : null;
console.log(JSON.stringify({
  releaseId: parsed.releaseId,
  siteShards: parsed.siteShards,
  cfg,
  target0,
}));
"""
    proc = subprocess.run(
        [node_bin, "--import", "tsx", "--input-type=module", "-e", js_probe, str(v2_path)],
        cwd=spicydash_wt,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"spicydash Node wire check failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    wire = json.loads(proc.stdout)
    assert wire["releaseId"] == v2_doc["releaseId"]
    assert wire["siteShards"]["schemaVersion"] == "spicyentities.site_shards.v1"
    assert wire["siteShards"]["audience"] == "publishable"
    assert wire["siteShards"]["connectionsPrefix"] == "entity-connections"
    assert wire["siteShards"]["namesPrefix"] == "entity-names"
    assert wire["siteShards"]["manifestPath"] == "manifest.json"
    assert wire["cfg"]["mode"] == "remote"
    assert wire["cfg"]["baseUrl"] == v2_doc["siteShards"]["baseUrl"]
    assert wire["cfg"]["connectionBuckets"] == 8192
    assert wire["target0"] == {
        "kind": "remote",
        "url": f"{v2_doc['siteShards']['baseUrl']}/entity-connections/00/0000.json.gz",
    }
