"""Automated upstream refresh pre-flight checks and fail-closed release orchestrator.

Delegates every check, build, verification gate, and R2 upload to the existing
verified SpicyEntities modules (`ddk_backend`, `sources`, `acquisitions.registry`,
`agencies`, `bundles`, `irs_roster`, `ledger`, `build`, `report`, `precision`,
`publish_public`, and optional `ddk_sidecar`) with zero duplicated policy logic.

CLI usage:
    python -m spicyentities.refresh check [--check-network] [--strict-network] [--comment-bridge] [--json-report <path>]
    python -m spicyentities.refresh run   [--mode fixture|full] [--output <dir>] [--publish]
                                          [--skip-failcases] [--check-network] [--comment-bridge]
                                          [--history-manifest <path> --history-sha256 <sha256>]
                                          [--json-report <path>]
    python -m spicyentities.refresh gc    --dry-run [--artifacts-root <dir>] [--ledger-dir <dir>]
                                          [--selection-json <path>] [--active-release <name>]
                                          [--json] [--json-report <path>]
    python -m spicyentities.refresh summary --json-report <path>
"""

from __future__ import annotations

import argparse
import fcntl
import importlib
import inspect
import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.parse
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow.parquet as pq
from refspec.registry.uei_cage_identifiers import SAM_ENTITY_3M_PUBLIC_PIN, parse_sam_entity_public_response

from spicyentities import (agencies, artifact_gc, build, bundles, comment_follow, irs_roster, ledger, precision,
                           publish_public, report, sources, spine_brake)
from spicyentities.acquisitions.registry import REGISTRY as ACQUISITIONS_REGISTRY
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.paths import CATALOG_PROJECT_PATH, DATAMAP_ROOT, FIXTURES_DIR, REPO_ROOT

SCHEMA_VERSION = "spicyentities.refresh.v1"
REQUIRED_R2_ENV: tuple[str, ...] = (
    "R2_ENDPOINT",
    "R2_BUCKET_NAME",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
)
DEFAULT_SIDECAR_R2_PREFIX = "ddk-catalogs/spicyentities"
_SIDECAR_ENTRYPOINTS: tuple[str, ...] = (
    "publish_sidecar",
    "publish_ddk_sidecar",
    "publish_catalog",
    "publish",
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    staged = target.with_name(f".{target.name}.{uuid4().hex[:8]}.tmp")
    staged.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(staged, target)


def _canonical_non_symlink_parent(path: Path) -> Path:
    """Resolve `path.parent` (creating it if needed) without dereferencing `path` itself.

    On macOS `/tmp` and `/var` are system-root symlinks; resolving the parent
    keeps `build._resolve_without_symlinks` happy while preserving builder-owned
    generation selector symlinks at `path` itself when `--overwrite` is passed.
    """
    raw = Path(path)
    parent = raw.parent
    parent.mkdir(parents=True, exist_ok=True)
    return parent.resolve(strict=True) / raw.name


def _resolve_clean_output_dir(output: Path | None, *, mode: str) -> Path:
    if output is not None:
        return _canonical_non_symlink_parent(output)
    run_root = REPO_ROOT.resolve(strict=True) / ".local" / "refresh-runs" / mode
    run_root.mkdir(parents=True, exist_ok=True)
    return run_root / "spicyentities-cat"


def validate_sidecar_r2_prefix(prefix: str) -> str:
    """Enforce that DDK sidecar uploads stay strictly under `ddk-catalogs/spicyentities/`."""
    if not isinstance(prefix, str):
        raise ValueError("Sidecar R2 prefix must be a string")
    raw = prefix.strip()
    if not raw or raw in ("/", "."):
        raise ValueError("Refusing empty or root sidecar R2 prefix; must start with 'ddk-catalogs/spicyentities'")
    cleaned = raw.strip("/")
    segments = [seg for seg in cleaned.split("/") if seg]
    if len(segments) < 2 or ".." in segments or "." in segments:
        raise ValueError(f"Invalid sidecar R2 prefix {prefix!r}: path traversal or incomplete segments refused")
    if segments[0] != "ddk-catalogs" or segments[1] != "spicyentities":
        raise ValueError(
            f"Refusing sidecar R2 prefix {prefix!r}: DDK sidecar uploads MUST stay under 'ddk-catalogs/spicyentities/'"
        )
    return "/".join(segments)


def check_r2_env(environ: Mapping[str, str] | None = None) -> tuple[bool, list[str]]:
    """Verify all required R2 environment variables are set and non-empty (never returning values)."""
    env = os.environ if environ is None else environ
    missing = [name for name in REQUIRED_R2_ENV if not (env.get(name) or "").strip()]
    return (len(missing) == 0, missing)


# -- pre-flight checks ---------------------------------------------------------------------------


def check_ddk_project(
    *,
    project_path: Path = CATALOG_PROJECT_PATH,
    permit_root: Path = DATAMAP_ROOT,
    backend: build.SeedCatalogBackend | None = None,
) -> dict[str, Any]:
    """Run `ddk check datamap/project.ddk.json --permit-root datamap` via `SeedCatalogBackend`."""
    effective_backend = backend or DdkSeedCatalogBackend()
    try:
        report_doc = effective_backend.check_project(project_path, permitted_roots=(permit_root,))
    except Exception as exc:
        return {
            "ok": False,
            "status": "failed",
            "projectPath": str(project_path),
            "error": f"{type(exc).__name__}: {exc}",
        }
    decision = report_doc.get("decision")
    checks = list(report_doc.get("checks") or ())
    failures = [c.get("id") or str(c) for c in checks if isinstance(c, Mapping) and c.get("status") == "failed"]
    op_errors = list(report_doc.get("operationalErrors") or ())
    ok = decision == "passed" and not failures and not op_errors
    return {
        "ok": ok,
        "status": "passed" if ok else "failed",
        "decision": decision,
        "checksTotal": len(checks),
        "failedChecks": failures,
        "operationalErrors": op_errors,
    }


def check_retired_hosts(paths: Sequence[Path] | None = None) -> dict[str, Any]:
    """Run the retired-host guard (`sources.py refuse-retired src tests`)."""
    targets = tuple(paths) if paths is not None else (REPO_ROOT / "src", REPO_ROOT / "tests")
    try:
        registry = sources.load_registry()
        files = [
            p
            for path in targets
            for p in ([path] if path.is_file() else sorted(path.rglob("*")))
            if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"
        ]
        hits = sources.retired_hits(
            ((str(p), p.read_text(encoding="utf-8", errors="replace")) for p in files),
            registry,
        )
    except Exception as exc:
        return {"ok": False, "status": "failed", "error": f"{type(exc).__name__}: {exc}"}
    return {
        "ok": len(hits) == 0,
        "status": "passed" if not hits else "failed",
        "filesScanned": len(files),
        "hits": hits,
    }


def _verify_fixture_pin_file(pin_file: Path) -> dict[str, Any]:
    """Verify a `fixtures/*.pin.json` digest pin file against its target bytes on disk."""
    pin_doc = json.loads(pin_file.read_bytes())
    checked_files: list[str] = []

    def _check_entry(base_dir: Path, entry: Mapping[str, Any]) -> None:
        rel = entry["path"]
        target = base_dir / rel
        if not target.is_file():
            raise FileNotFoundError(f"Pinned fixture missing: {target}")
        raw = target.read_bytes()
        expected_sha = str(entry["sha256"])
        actual_sha = f"sha256:{sha256(raw).hexdigest()}" if expected_sha.startswith("sha256:") else sha256(raw).hexdigest()
        if actual_sha != expected_sha:
            raise ValueError(f"{target.name} SHA-256 {actual_sha} != pinned {expected_sha}")
        if "byteLength" in entry and len(raw) != int(entry["byteLength"]):
            raise ValueError(f"{target.name} byteLength {len(raw)} != pinned {entry['byteLength']}")
        checked_files.append(rel)

    if "manifest" in pin_doc and "members" in pin_doc:
        stem = pin_file.name.removesuffix(".pin.json")
        view_dir = pin_file.parent / stem
        _check_entry(view_dir, pin_doc["manifest"])
        for member in pin_doc["members"]:
            _check_entry(view_dir, member)
    elif "path" in pin_doc and "sha256" in pin_doc:
        _check_entry(pin_file.parent, pin_doc)
    else:
        raise ValueError(f"Unrecognized fixture pin schema in {pin_file.name}")

    return {"pinFile": pin_file.name, "filesVerified": len(checked_files)}


def check_acquisitions_and_pins(
    *,
    fixtures_dir: Path = FIXTURES_DIR,
    pin_path: Path | None = None,
) -> dict[str, Any]:
    """Verify `acquisitions.registry.REGISTRY` integrity, bundle pin manifest, and `fixtures/*.pin.json` digests."""
    errors: list[str] = []
    imported_modules: set[str] = set()
    pin_summaries: list[dict[str, Any]] = []

    # 1. Acquisitions registry + bundle pin manifest integrity
    try:
        pins = bundles.load_pins(pin_path)
        registry_health = sources.load_registry()
    except Exception as exc:
        return {"ok": False, "status": "failed", "errors": [f"Failed loading manifests: {type(exc).__name__}: {exc}"]}

    if not ACQUISITIONS_REGISTRY:
        errors.append("acquisitions.registry.REGISTRY is empty")

    if pin_path is None:
        missing_in_manifest = sorted(set(bundles.BUNDLE_FILES) - set(pins))
        extra_in_manifest = sorted(set(pins) - set(bundles.BUNDLE_FILES))
        if missing_in_manifest:
            errors.append(f"bundles/phase2.pin.json missing BUNDLE_FILES entries: {missing_in_manifest[:5]}")
        if extra_in_manifest:
            errors.append(f"bundles/phase2.pin.json has unlisted entries: {extra_in_manifest[:5]}")

    for key, spec in sorted(ACQUISITIONS_REGISTRY.items()):
        if spec.source_id != key:
            errors.append(f"Registry key {key!r} != spec.source_id {spec.source_id!r}")
        for bkey in spec.pinned_bundle_keys:
            if bkey not in bundles.BUNDLE_FILES:
                errors.append(f"Acquisition {key!r} references unknown BUNDLE_FILES key {bkey!r}")
            elif bkey not in pins:
                errors.append(f"Acquisition {key!r} references unpinned bundle key {bkey!r}")
        if spec.upstream_urls:
            retired = sources.retired_hits(((f"registry:{key}", url) for url in spec.upstream_urls), registry_health)
            errors.extend(retired)
        if spec.module not in imported_modules:
            try:
                importlib.import_module(spec.module)
                imported_modules.add(spec.module)
            except Exception as exc:
                errors.append(f"Failed importing acquisition module {spec.module!r}: {type(exc).__name__}: {exc}")

    # 2. Authoritative fixture verifiers (agency view 1.7, agency history, SAM public pin)
    try:
        view = agencies.load_agency_view()
        agency_view_id = view.view_id
    except Exception as exc:
        agency_view_id = None
        errors.append(f"Agency registry view verification failed: {type(exc).__name__}: {exc}")

    try:
        agencies.history_bytes()
    except Exception as exc:
        errors.append(f"Agency history fixture verification failed: {type(exc).__name__}: {exc}")

    try:
        sam_path = fixtures_dir / "sam-entity-3m-public.json"
        parse_sam_entity_public_response(sam_path.read_bytes(), pin=SAM_ENTITY_3M_PUBLIC_PIN)
    except Exception as exc:
        errors.append(f"SAM fixture pin verification failed: {type(exc).__name__}: {exc}")

    # 3. Verify every fixtures/*.pin.json file on disk
    pin_files = sorted(fixtures_dir.glob("*.pin.json"))
    if not pin_files:
        errors.append(f"No *.pin.json files found under {fixtures_dir}")
    for pfile in pin_files:
        try:
            pin_summaries.append(_verify_fixture_pin_file(pfile))
        except Exception as exc:
            errors.append(f"Fixture pin {pfile.name} failed: {type(exc).__name__}: {exc}")

    ok = len(errors) == 0
    return {
        "ok": ok,
        "status": "passed" if ok else "failed",
        "registeredSources": len(ACQUISITIONS_REGISTRY),
        "importedModules": len(imported_modules),
        "pinnedBundleCount": len(pins),
        "agencyViewId": agency_view_id,
        "fixturePins": pin_summaries,
        "errors": errors,
    }


def check_external_artifacts(
    *,
    pin_path: Path | None = None,
    ledger_path: Path = ledger.LEDGER_PATH,
    roster_pin_path: Path | None = None,
    docspec: Path | str | None = None,
) -> dict[str, Any]:
    """Inspect local Phase 2 bundles, sealed ledger shards, pinned IRS EO BMF roster, and DocSpec availability."""
    pins = bundles.load_pins(pin_path)
    missing_bundles = sorted(name for name, pinned in pins.items() if not pinned.path.is_file())
    present_bundles = len(pins) - len(missing_bundles)

    manifest = ledger.read_manifest(ledger_path)
    mpath = ledger.manifest_path_for(ledger_path)
    missing_shards = [
        shard.file_name for shard in manifest.shards if not manifest.shard_path(mpath, shard).is_file()
    ]
    present_shards = len(manifest.shards) - len(missing_shards)

    roster_error: str | None = None
    try:
        roster_files = irs_roster.pinned_files(roster_pin_path)
        missing_roster = sorted(name for name, pinned in roster_files.items() if not pinned.path.is_file())
        total_roster = len(roster_files)
        present_roster = total_roster - len(missing_roster)
    except Exception as exc:
        missing_roster = ["pin"]
        total_roster = 0
        present_roster = 0
        roster_error = f"{type(exc).__name__}: {exc}"

    docspec_resolved: str | None = None
    try:
        docspec_resolved = build.resolve_docspec_binary(docspec)
    except FileNotFoundError:
        docspec_resolved = None

    roster_available = roster_error is None and total_roster > 0 and len(missing_roster) == 0
    available = len(missing_bundles) == 0 and len(missing_shards) == 0 and roster_available
    return {
        "ok": True,
        "status": "passed",
        "externalArtifactsAvailable": available,
        "bundles": {
            "total": len(pins),
            "present": present_bundles,
            "missing": len(missing_bundles),
            "missingSample": missing_bundles[:5],
        },
        "ledgerShards": {
            "total": len(manifest.shards),
            "present": present_shards,
            "missing": len(missing_shards),
            "missingSample": missing_shards[:5],
        },
        "irsRoster": {
            "total": total_roster,
            "present": present_roster,
            "missing": len(missing_roster),
            "missingSample": missing_roster[:5],
            **({"error": roster_error} if roster_error else {}),
        },
        "docspecAvailable": docspec_resolved is not None,
    }


def _reachability_only_health(
    registry: Mapping[str, Any],
    *,
    fetch: sources.Fetch,
    now: datetime,
) -> dict[str, Any]:
    """Anonymous upstream reachability probe when local Phase 2 receipt baselines are unavailable."""
    results: list[dict[str, Any]] = []
    for source in registry["sources"]:
        probe = source["probe"]
        source_id = source["id"]
        if probe == "pinned-copies":
            results.append(
                {
                    "source": source_id,
                    "probe": probe,
                    "status": "skipped",
                    "alert": False,
                    "detail": "external Phase 2 bundles unavailable locally",
                    "observed": {},
                }
            )
            continue
        if probe == "sparql-count":
            try:
                res = sources.probe_sparql_counts(source, (), fetch, now)
                results.append(
                    {
                        "source": res.source,
                        "probe": res.probe,
                        "status": res.status,
                        "alert": res.status in sources.ALERTS,
                        "detail": res.detail,
                        "observed": res.observed,
                    }
                )
            except Exception as exc:
                results.append(
                    {
                        "source": source_id,
                        "probe": probe,
                        "status": "soft-dead",
                        "alert": True,
                        "detail": f"unexpected response: {type(exc).__name__}: {exc}",
                        "observed": {},
                    }
                )
            continue

        method = "HEAD" if probe == "http-file" else "GET"
        url = source["url"]
        headers: dict[str, str] = {}
        if probe == "git-commit":
            headers["Accept"] = "application/vnd.github+json"
        elif probe in ("zenodo-latest", "in-stack-lag"):
            headers["Accept"] = "application/json"
        elif probe == "gleif-count":
            headers["Accept"] = "application/vnd.api+json"
            url = f"{url}?page%5Bsize%5D=1"

        try:
            resp = fetch(method, url, headers, None)
            bad = sources._transport(source, resp)
            if bad is not None:
                status, detail = bad
            else:
                status, detail = "live", f"HTTP {resp.status} reachable (reachability-only mode)"
            observed = {
                "status": resp.status,
                "content_length": resp.headers.get("content-length"),
                "last_modified": resp.headers.get("last-modified"),
            }
        except Exception as exc:
            status, detail, observed = "unreachable", f"{type(exc).__name__}: {exc}", {}

        results.append(
            {
                "source": source_id,
                "probe": probe,
                "status": status,
                "alert": status in sources.ALERTS,
                "detail": detail,
                "observed": observed,
            }
        )

    alerts = sorted(r["source"] for r in results if r["alert"])
    return {
        "checked_at": now.isoformat(),
        "user_agent": sources.USER_AGENT,
        "results": results,
        "retired_hosts_in_receipts": [],
        "alerts": alerts,
    }


def check_upstream_network(
    *,
    enabled: bool = False,
    strict: bool = False,
    fetch: sources.Fetch = sources.http_fetch,
    pin_path: Path | None = None,
) -> dict[str, Any]:
    """Optional live upstream source health probe (warn-only by default; fail-closed with `strict=True`)."""
    if not enabled and not strict:
        return {
            "ok": True,
            "status": "skipped",
            "strict": False,
            "detail": "offline mode (--check-network not set)",
            "alerts": [],
            "changed": [],
        }

    now = datetime.now(UTC)
    try:
        registry = sources.load_registry()
        pins = bundles.load_pins(pin_path)
        receipt_pins = [
            pinned
            for name, pinned in pins.items()
            if name.endswith("receipts") or "-receipts-" in name
        ]
        have_all_receipts = bool(receipt_pins) and all(p.path.is_file() for p in receipt_pins)
        if have_all_receipts:
            baseline_mode = "full-receipts"
            health_report = sources.health(fetch=fetch, now=now, registry=registry)
        else:
            baseline_mode = "reachability-only"
            health_report = _reachability_only_health(registry, fetch=fetch, now=now)
    except Exception as exc:
        detail = f"Upstream network check error: {type(exc).__name__}: {exc}"
        return {
            "ok": not strict,
            "status": "failed" if strict else "warn",
            "strict": strict,
            "detail": detail,
            "alerts": ["network-check-error"],
            "changed": [],
        }

    alerts = list(health_report.get("alerts") or ())
    results = list(health_report.get("results") or ())
    changed = sorted(r["source"] for r in results if r.get("status") == "changed")
    live = sorted(r["source"] for r in results if r.get("status") == "live")

    if alerts:
        status = "failed" if strict else "warn"
        ok = not strict
    else:
        status = "passed"
        ok = True

    return {
        "ok": ok,
        "status": status,
        "strict": strict,
        "baselineMode": baseline_mode,
        "sourcesChecked": len(results),
        "live": live,
        "changed": changed,
        "alerts": alerts,
        "results": results,
    }


def run_check(
    *,
    check_network: bool = False,
    strict_network: bool = False,
    backend: build.SeedCatalogBackend | None = None,
    fetch: sources.Fetch = sources.http_fetch,
    project_path: Path = CATALOG_PROJECT_PATH,
    permit_root: Path = DATAMAP_ROOT,
    fixtures_dir: Path = FIXTURES_DIR,
    pin_path: Path | None = None,
    ledger_path: Path = ledger.LEDGER_PATH,
    docspec: Path | str | None = None,
) -> dict[str, Any]:
    """Run all pre-flight checks and return a structured JSON receipt."""
    ddk_res = check_ddk_project(project_path=project_path, permit_root=permit_root, backend=backend)
    retired_res = check_retired_hosts()
    acq_res = check_acquisitions_and_pins(fixtures_dir=fixtures_dir, pin_path=pin_path)
    ext_res = check_external_artifacts(pin_path=pin_path, ledger_path=ledger_path, docspec=docspec)
    net_res = check_upstream_network(
        enabled=check_network or strict_network,
        strict=strict_network,
        fetch=fetch,
        pin_path=pin_path,
    )

    checks = {
        "ddk": ddk_res,
        "retiredHosts": retired_res,
        "acquisitionsAndPins": acq_res,
        "upstreamNetwork": net_res,
        "externalArtifacts": ext_res,
    }
    warnings: list[str] = []
    if net_res.get("status") == "warn":
        warnings.append(
            f"Upstream network alerts (warn-only): {', '.join(net_res.get('alerts') or ('unknown',))}"
        )
    if net_res.get("changed"):
        warnings.append(
            f"Upstream sources changed since pin: {', '.join(net_res['changed'])}"
        )

    ok = all(bool(entry.get("ok")) for entry in checks.values())
    return {
        "command": "check",
        "schemaVersion": SCHEMA_VERSION,
        "checkedAt": _utc_now_iso(),
        "seedVersion": build.SEED_VERSION,
        "ok": ok,
        "externalArtifactsAvailable": bool(ext_res["externalArtifactsAvailable"]),
        "docspecAvailable": bool(ext_res["docspecAvailable"]),
        "warnings": warnings,
        "checks": checks,
    }


# -- verify & publish helpers --------------------------------------------------------------------


def _run_fixture_failcases(*, docspec_bin: str) -> dict[str, Any]:
    """Execute `tests/test_failcases.py --ddk-integration` against the resolved DocSpec binary."""
    env = dict(os.environ)
    env["SPICYENTITIES_DOCSPEC_BIN"] = docspec_bin
    env["DDK_DOCSPEC_BINARY"] = docspec_bin
    cmd = [sys.executable, "-m", "pytest", "-q", "tests/test_failcases.py", "--ddk-integration"]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, env=env, capture_output=True, text=True, check=False)
    tail_lines = [line for line in (proc.stdout + "\n" + proc.stderr).splitlines() if line.strip()][-10:]
    ok = proc.returncode == 0
    return {
        "ok": ok,
        "status": "passed" if ok else "failed",
        "returncode": proc.returncode,
        "summaryTail": tail_lines,
    }


def _verify_public_export(
    catalog_dir: Path,
    data_dir: Path,
    stage_dir: Path,
    *,
    base_url: str,
    expected_lock_sha256: str,
    r2_bucket: str | None = None,
    r2_prefix: str = publish_public.DEFAULT_R2_PREFIX,
    search_input_uri: str | None = None,
    emit_legacy_v1: bool = False,
    emit_graph_artifacts: bool = False,
    emit_derived_tables: bool = False,
    emit_site_shards: bool = False,
) -> dict[str, Any]:
    """Export publishable-only Parquet release into `stage_dir`, audit fail-closed, and verify digests."""
    if not isinstance(emit_legacy_v1, bool):
        raise TypeError(
            f"emit_legacy_v1 must be a bool, got {type(emit_legacy_v1).__name__}"
        )
    if not isinstance(emit_graph_artifacts, bool):
        raise TypeError(
            f"emit_graph_artifacts must be a bool, got {type(emit_graph_artifacts).__name__}"
        )
    if not isinstance(emit_derived_tables, bool):
        raise TypeError(
            f"emit_derived_tables must be a bool, got {type(emit_derived_tables).__name__}"
        )
    if not isinstance(emit_site_shards, bool):
        raise TypeError(
            f"emit_site_shards must be a bool, got {type(emit_site_shards).__name__}"
        )
    if emit_site_shards and not emit_graph_artifacts:
        raise ValueError("emit_site_shards=True requires emit_graph_artifacts=True")
    export_kwargs: dict[str, Any] = {
        "data_dir": data_dir,
        "base_url": base_url,
        "expected_lock_sha256": expected_lock_sha256,
        "search_input_uri": search_input_uri,
        "r2_bucket": r2_bucket,
        "r2_prefix": r2_prefix,
        "emit_legacy_v1": emit_legacy_v1,
    }
    if emit_graph_artifacts:
        export_kwargs["emit_graph_artifacts"] = True
    if emit_derived_tables:
        export_kwargs["emit_derived_tables"] = True
    if emit_site_shards:
        export_kwargs["emit_site_shards"] = True
    manifest = publish_public.export_public_release(
        catalog_dir,
        stage_dir,
        **export_kwargs,
    )
    verify_report = publish_public.verify_export_dir(stage_dir)
    audit_report = verify_report["audit"]
    has_v1 = (stage_dir / "publication.v1.json").is_file()
    return {
        "ok": True,
        "status": "passed",
        "releaseId": manifest["releaseId"],
        "lockSha256": manifest["lockSha256"],
        "prefix": manifest["prefix"],
        "tablesExported": len(manifest["tables"]),
        "privacyAudit": audit_report,
        "publicationSha256": verify_report["publicationSha256"],
        **(
            {"publicationV2Sha256": verify_report["publicationV2Sha256"]}
            if "publicationV2Sha256" in verify_report
            else {}
        ),
        "hasLegacyV1": has_v1,
        "internalRowsDropped": manifest["privacyAudit"]["internalRowsDropped"],
        "publishablePeople": audit_report["publishablePeople"],
        "publishableOrganizations": audit_report["publishableOrganizations"],
        "publishableRelationships": audit_report["publishableRelationships"],
    }


def _verify_ledger_integrity(ledger_path: Path = ledger.LEDGER_PATH) -> dict[str, Any]:
    """Read-only verification of ledger shards, hash chain, and zero unexpected unsealed corruption."""
    with ledger._locked(ledger_path, fcntl.LOCK_SH):
        state = ledger._verify(ledger_path)
    clean = (not state.pin_behind) and (state.tail_overlap == 0)
    if not clean:
        raise ValueError(
            f"Ledger has unexpected unsealed state (pin_behind={state.pin_behind}, tail_overlap={state.tail_overlap})"
        )
    return {
        "ok": True,
        "status": "passed",
        "issuedIds": len(state.ledger.by_anchor),
        "sealedShards": len(state.manifest.shards),
        "sealedLines": state.manifest.sealed,
        "totalLines": state.total_lines,
        "headSha256": state.ledger.head_sha256,
        "pinBehind": state.pin_behind,
        "tailOverlap": state.tail_overlap,
    }


def _verify_precision_gate(data_dir: Path, *, expected_lock_sha256: str, expected_release_id: str) -> dict[str, Any]:
    """Verify `release-summary.json` and recompute `precision_gate` against built `entity-judgements.parquet`."""
    summary_path = data_dir / "release-summary.json"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing release-summary.json under {data_dir}")
    summary = json.loads(summary_path.read_bytes())
    if summary.get("fixtureOnly"):
        raise ValueError("Full-mode verification refused a fixtureOnly release-summary.json")
    if summary.get("lockSha256") != expected_lock_sha256:
        raise ValueError(
            f"release-summary.json lockSha256 {summary.get('lockSha256')} != built {expected_lock_sha256}"
        )
    if summary.get("releaseId") != expected_release_id:
        raise ValueError(
            f"release-summary.json releaseId {summary.get('releaseId')} != built {expected_release_id}"
        )

    # Check any explicit precisionGate status carried in release-summary.json first (fail-closed)
    recorded_pg = summary.get("precisionGate")
    if recorded_pg is None:
        recorded_pg = summary.get("precision_gate")
    if recorded_pg is False:
        raise ValueError("release-summary.json records precisionGate=False")
    if isinstance(recorded_pg, Mapping):
        if recorded_pg.get("passed") is False:
            raise ValueError("release-summary.json records precisionGate.passed=False")
        lower = recorded_pg.get("one_sided_lower")
        if lower is not None and float(lower) < precision.THRESHOLD:
            raise ValueError(
                f"release-summary.json precisionGate lower bound {lower} < {precision.THRESHOLD}"
            )

    judgements_path = data_dir / "tables" / "linked" / "entity-judgements.parquet"
    if not judgements_path.is_file():
        raise FileNotFoundError(f"Missing linked/entity-judgements.parquet under {data_dir}")
    cols = [
        "entity_kind",
        "judgement",
        "retracted_at",
        "method_version",
        "actor",
        "left_source_system",
        "right_source_system",
    ]
    tbl = pq.read_table(judgements_path, columns=cols)
    pg_res = precision.precision_gate(judgements=tbl.to_pylist())
    return {
        "ok": True,
        "status": "passed",
        "threshold": pg_res["threshold"],
        "oneSidedLower": pg_res["one_sided_lower"],
        "point": pg_res["point"],
        "strata": pg_res["strata"],
        "releaseRows": pg_res.get("release_rows"),
        "releaseSummaryChecked": True,
    }


def _detect_prior_data_dir(catalog_output: Path) -> Path | None:
    """Resolve the currently selected prior generation's data directory before `--overwrite` replaces it."""
    generations = catalog_output.with_name(f".{catalog_output.name}.generations")
    selector = generations / "current"
    if not selector.is_symlink():
        return None
    try:
        prior_data = selector.resolve(strict=True) / "data"
    except OSError:
        return None
    if (prior_data / "tables" / "answers" / "entity-resolution.parquet").is_file():
        return prior_data
    return None


def _verify_spine_churn_brake(
    data_dir: Path,
    *,
    prior_data_dir: Path | None,
    max_churn_pct: float | None = None,
    environ: Mapping[str, str] | None = None,
    first_release: bool = False,
) -> dict[str, Any]:
    """Fail-closed spine churn brake verification against the prior accepted release (ss-5flh)."""
    summary_path = data_dir / "release-summary.json"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing release-summary.json under {data_dir}")
    summary = json.loads(summary_path.read_bytes())

    recorded = summary.get("spineChurnBrake")
    if recorded is False:
        raise spine_brake.SpineChurnError(
            "release-summary.json records spineChurnBrake=False",
            report={"ok": False, "passed": False, "status": "failed"},
        )
    if isinstance(recorded, Mapping) and (recorded.get("passed") is False or recorded.get("ok") is False):
        raise spine_brake.SpineChurnError(
            "release-summary.json records failing spineChurnBrake",
            report=dict(recorded),
        )

    effective_prior = prior_data_dir
    if effective_prior is None and isinstance(recorded, Mapping) and recorded.get("priorDataDir"):
        candidate = Path(str(recorded["priorDataDir"]))
        if (candidate / "tables" / "answers" / "entity-resolution.parquet").is_file() or (
            candidate / "answers" / "entity-resolution.parquet"
        ).is_file():
            effective_prior = candidate

    if effective_prior is None:
        return {
            "ok": True,
            "passed": True,
            "status": "skipped",
            "reason": "first_release" if first_release else "no_prior_release",
        }

    return spine_brake.check_spine_churn(
        effective_prior,
        data_dir,
        max_churn_pct=max_churn_pct,
        environ=environ,
    )


def _origin_base_url(url: str) -> str:
    """Extract `scheme://netloc` origin from a public URL (e.g. `https://data.spicygov.ai/spicyentities`)."""
    parsed = urllib.parse.urlsplit(url.strip())
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}"
    return url.rstrip("/")


def _try_publish_sidecar(
    *,
    catalog_dir: Path,
    data_dir: Path,
    stage_dir: Path | None = None,
    client: Any | None,
    bucket: str,
    prefix: str,
    base_url: str,
    expected_lock_sha256: str,
    dry_run: bool,
    expected_prior_release_id: str | None = None,
    key_indexes: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """If optional `spicyentities.ddk_sidecar` is importable, execute dry-run or live sidecar publish."""
    clean_prefix = validate_sidecar_r2_prefix(prefix)
    try:
        mod = importlib.import_module("spicyentities.ddk_sidecar")
    except ModuleNotFoundError as exc:
        if exc.name == "spicyentities.ddk_sidecar":
            return {
                "available": False,
                "status": "unavailable",
                "prefix": clean_prefix,
                "detail": "spicyentities.ddk_sidecar is not installed in this environment",
            }
        raise

    # Real zero-copy DDK sidecar module (`spicyentities.ddk_sidecar`) consumes the staged public export.
    # Prefer publication.v2.json by default (ss-f48a), falling back to legacy publication.v1.json.
    pub_manifest_path: Path | None = None
    if stage_dir is not None:
        v2_candidate = stage_dir / "publication.v2.json"
        v1_candidate = stage_dir / "publication.v1.json"
        if not v2_candidate.is_symlink() and v2_candidate.is_file():
            pub_manifest_path = v2_candidate
        elif not v1_candidate.is_symlink() and v1_candidate.is_file():
            pub_manifest_path = v1_candidate
    if (
        stage_dir is not None
        and pub_manifest_path is not None
        and callable(getattr(mod, "load_publication_manifest", None))
        and callable(getattr(mod, "build_sidecar_bundle", None))
        and hasattr(mod, "SidecarStorageAdapter")
    ):
        origin_url = _origin_base_url(base_url)
        if dry_run:
            publication = mod.load_publication_manifest(
                publication_manifest=pub_manifest_path,
                public_dir=stage_dir,
                public_base_url=origin_url,
            )
            with tempfile.TemporaryDirectory(prefix="spicyentities-refresh-sidecar-") as tmp_sidecar:
                sidecar = mod.build_sidecar_bundle(
                    publication,
                    output_dir=Path(tmp_sidecar) / "catalog",
                    bucket=bucket,
                    sidecar_prefix=clean_prefix,
                    key_indexes=key_indexes,
                    verify_schema_parity=bool(key_indexes),
                )
            return {
                "available": True,
                "status": "dry-run",
                "entrypoint": "build_sidecar_bundle",
                "prefix": clean_prefix,
                "result": {
                    "dry_run": True,
                    "release_id": sidecar.bundle.release_id,
                    "lock_sha256": sidecar.bundle.lock_sha256,
                    "catalog_sha256": sidecar.bundle.catalog_sha256,
                    "tables": len(publication.tables),
                    "iceberg_snapshots": len(sidecar.bundle.iceberg_snapshots),
                    "planned_avro_keys": [a.remote_key for a in sidecar.iceberg_avro_artifacts],
                },
            }
        storage = mod.SidecarStorageAdapter(client=client, bucket=bucket, sidecar_prefix=clean_prefix)
        result = mod.publish_sidecar(
            storage=storage,
            expected_prior_release_id=expected_prior_release_id,
            key_indexes=key_indexes,
            publication_manifest=pub_manifest_path,
            public_dir=stage_dir,
            public_base_url=origin_url,
            sidecar_prefix=clean_prefix,
            bucket=bucket,
        )
        return {
            "available": True,
            "status": "published",
            "entrypoint": "publish_sidecar",
            "prefix": clean_prefix,
            "result": result,
        }

    fn = next((getattr(mod, name, None) for name in _SIDECAR_ENTRYPOINTS if callable(getattr(mod, name, None))), None)
    if fn is None:
        raise AttributeError(
            f"spicyentities.ddk_sidecar exposes none of {', '.join(_SIDECAR_ENTRYPOINTS)}"
        )

    sig = inspect.signature(fn)
    params = sig.parameters
    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    candidate_kwargs: dict[str, Any] = {
        "catalog_dir": catalog_dir,
        "data_dir": data_dir,
        "client": client,
        "bucket": bucket,
        "prefix": clean_prefix,
        "base_url": base_url,
        "public_base_url": base_url,
        "expected_lock_sha256": expected_lock_sha256,
        "dry_run": dry_run,
    }
    call_kwargs = {
        k: v for k, v in candidate_kwargs.items() if k in params or has_var_kw
    }
    # If the callable takes a single positional catalog path named something else (e.g. `catalog`), bind cleanly.
    args: list[Any] = []
    if "catalog_dir" not in params and not has_var_kw:
        for pname, param in params.items():
            if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD):
                if pname not in call_kwargs:
                    args.append(catalog_dir)
                break

    result = fn(*args, **call_kwargs)
    return {
        "available": True,
        "status": "dry-run" if dry_run else "published",
        "entrypoint": fn.__name__,
        "prefix": clean_prefix,
        "result": result,
    }


# -- full pipeline orchestrator ------------------------------------------------------------------


def run_refresh(
    *,
    mode: str = "fixture",
    output: Path | None = None,
    publish: bool = False,
    skip_failcases: bool = False,
    check_network: bool = False,
    strict_network: bool = False,
    docspec: Path | str | None = None,
    overwrite: bool = False,
    first_release: bool = False,
    base_url: str | None = None,
    r2_prefix: str = publish_public.DEFAULT_R2_PREFIX,
    sidecar_prefix: str = DEFAULT_SIDECAR_R2_PREFIX,
    search_input_uri: str | None = None,
    backend: build.SeedCatalogBackend | None = None,
    fetch: sources.Fetch = sources.http_fetch,
    environ: Mapping[str, str] | None = None,
    ledger_path: Path = ledger.LEDGER_PATH,
    prior_data_dir: Path | None = None,
    max_spine_churn_pct: float | None = None,
    enable_comment_bridge: bool = False,
    history_manifest: Path | None = None,
    history_sha256: str | None = None,
    emit_legacy_v1: bool = False,
    emit_graph_artifacts: bool = False,
    emit_derived_tables: bool = False,
    emit_site_shards: bool = False,
) -> dict[str, Any]:
    """Execute the fail-closed refresh pipeline: preflight -> build -> verify -> publish."""
    if mode not in ("fixture", "full"):
        raise ValueError(f"Unsupported mode {mode!r}; expected 'fixture' or 'full'")
    if not isinstance(enable_comment_bridge, bool):
        raise TypeError(
            f"enable_comment_bridge must be a bool, got {type(enable_comment_bridge).__name__}"
        )
    if not isinstance(emit_legacy_v1, bool):
        raise TypeError(
            f"emit_legacy_v1 must be a bool, got {type(emit_legacy_v1).__name__}"
        )
    if not isinstance(emit_graph_artifacts, bool):
        raise TypeError(
            f"emit_graph_artifacts must be a bool, got {type(emit_graph_artifacts).__name__}"
        )
    if not isinstance(emit_derived_tables, bool):
        raise TypeError(
            f"emit_derived_tables must be a bool, got {type(emit_derived_tables).__name__}"
        )
    if not isinstance(emit_site_shards, bool):
        raise TypeError(
            f"emit_site_shards must be a bool, got {type(emit_site_shards).__name__}"
        )
    if emit_site_shards and not emit_graph_artifacts:
        raise ValueError("emit_site_shards=True requires emit_graph_artifacts=True")

    started_at = _utc_now_iso()
    env = os.environ if environ is None else environ
    effective_base_url = (
        base_url
        or (env.get("SPICYENTITIES_PUBLIC_URL") or "").strip()
        or publish_public.DEFAULT_BASE_URL
    )
    warnings: list[str] = []
    stages: dict[str, dict[str, Any]] = {
        "preflight": {"ok": False, "status": "skipped"},
        "build": {"ok": False, "status": "skipped"},
        "verify": {"ok": False, "status": "skipped"},
        "publish": {"ok": False, "status": "skipped"},
    }

    def _finish(*, ok: bool, published: bool, failed_stage: str | None = None) -> dict[str, Any]:
        if failed_stage is not None:
            for name in ("preflight", "build", "verify", "publish"):
                if stages[name]["status"] == "skipped":
                    stages[name]["reason"] = f"aborted after {failed_stage} failure"
        return {
            "command": "run",
            "schemaVersion": SCHEMA_VERSION,
            "seedVersion": build.SEED_VERSION,
            "mode": mode,
            "dryRun": not publish,
            "published": published,
            "ok": ok,
            "startedAt": started_at,
            "finishedAt": _utc_now_iso(),
            "warnings": warnings,
            "stages": stages,
        }

    # Stage 1: preflight
    preflight = run_check(
        check_network=check_network,
        strict_network=strict_network,
        backend=backend,
        fetch=fetch,
        ledger_path=ledger_path,
        docspec=docspec,
    )
    warnings.extend(preflight.get("warnings") or ())
    preflight_ok = bool(preflight["ok"])
    preflight_errors: list[str] = []
    if mode == "full" and not preflight["externalArtifactsAvailable"]:
        preflight_ok = False
        preflight_errors.append(
            "Full mode requires local Phase 2 bundles, sealed ledger shards, and the pinned IRS EO BMF roster "
            "(externalArtifactsAvailable=False); set SPICYENTITIES_BUNDLES_ROOT, "
            "SPICYENTITIES_LEDGER_STORE, and SPICYENTITIES_IRS_EO_BMF_ROOT or run --mode fixture"
        )
    explicit_history = history_manifest is not None or history_sha256 is not None
    if (history_manifest is None) != (history_sha256 is None):
        preflight_ok = False
        preflight_errors.append(
            "Both --history-manifest and --history-sha256 must be provided together"
        )
    elif explicit_history:
        if mode != "full":
            preflight_ok = False
            preflight_errors.append(
                f"Explicit organization history (--history-manifest/--history-sha256) requires --mode full, not mode={mode!r}"
            )
        if not isinstance(history_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", history_sha256):
            preflight_ok = False
            preflight_errors.append(
                f"Invalid --history-sha256 {history_sha256!r}; expected 64 lowercase hex characters"
            )
        if not Path(history_manifest).is_file():
            preflight_ok = False
            preflight_errors.append(
                f"History manifest file does not exist: {history_manifest}"
            )

    local = None
    if enable_comment_bridge:
        if mode != "full":
            preflight_ok = False
            preflight_errors.append(
                f"Comment bridge (--comment-bridge) is only supported in --mode full, not mode={mode!r}"
            )
        else:
            settings = comment_follow.configured(env)
            if settings is None:
                preflight_ok = False
                preflight_errors.append(
                    "Comment bridge enabled (--comment-bridge) but no local refresh config found "
                    "(set SPICYENTITIES_REFRESH_CONFIG or create .local/refresh.json)"
                )
            else:
                try:
                    local = comment_follow.profile(settings)
                except Exception as exc:
                    preflight_ok = False
                    preflight_errors.append(f"Local refresh settings: {exc}")

    if local and explicit_history and history_manifest is not None and history_sha256 is not None:
        local_history = Path(local["history"])
        local_sha = local["history_sha256"]
        explicit_path = Path(history_manifest)
        paths_differ = (
            explicit_path.resolve() != local_history.resolve()
            if explicit_path.exists() and local_history.exists()
            else explicit_path != local_history
        )
        if paths_differ or history_sha256 != local_sha:
            preflight_ok = False
            preflight_errors.append(
                "Explicit --history-manifest/--history-sha256 conflicts with comment-bridge local profile history pin"
            )
    stages["preflight"] = {
        "ok": preflight_ok,
        "status": "passed" if preflight_ok else "failed",
        "externalArtifactsAvailable": preflight["externalArtifactsAvailable"],
        "docspecAvailable": preflight["docspecAvailable"],
        "checks": preflight["checks"],
        **({"errors": preflight_errors} if preflight_errors else {}),
    }
    if not preflight_ok:
        return _finish(ok=False, published=False, failed_stage="preflight")

    # Stage 2: build
    effective_prior_data_dir: Path | None = Path(prior_data_dir) if prior_data_dir is not None else None
    try:
        docspec_bin = build.resolve_docspec_binary(docspec)
        managed_default = output is None and not local
        if local and output is None:
            # Keep each local comment-follow generation addressable for the reader and rollback,
            # so a failed verify/follow never overwrites or prunes the live selection.json catalog.
            output = Path(local["state"]).parent / "catalogs" / uuid4().hex / "spicyentities-cat"
        catalog_output = _resolve_clean_output_dir(output, mode=mode)
        effective_overwrite = overwrite or managed_default
        if effective_prior_data_dir is None and effective_overwrite:
            effective_prior_data_dir = _detect_prior_data_dir(catalog_output)
        effective_max_churn = spine_brake.resolve_max_spine_churn_pct(max_spine_churn_pct, environ=env)
        effective_backend = backend or DdkSeedCatalogBackend()
        build_kwargs: dict[str, Any] = {
            "backend": effective_backend,
            "docspec": docspec_bin,
            "overwrite": effective_overwrite,
            "first_release": first_release or (mode == "fixture"),
            "fixture_only": (mode == "fixture"),
            "max_spine_churn_pct": effective_max_churn,
        }
        if history_manifest is not None and history_sha256 is not None:
            build_kwargs.update(history_manifest=Path(history_manifest), history_sha256=history_sha256)
        elif local:
            build_kwargs.update(history_manifest=Path(local["history"]), history_sha256=local["history_sha256"])
        if local:
            if not first_release and not catalog_output.exists() and not catalog_output.is_symlink():
                previous = Path(local["previous_output"])
                build_kwargs["previous_output"] = previous
                if effective_prior_data_dir is None:
                    effective_prior_data_dir = _detect_prior_data_dir(previous)
        release = build.build_seed_release(catalog_output, **build_kwargs)
        stages["build"] = {
            "ok": True,
            "status": "passed",
            "mode": mode,
            "fixtureOnly": mode == "fixture",
            "docspecBin": docspec_bin,
            "catalogDir": str(release.catalog_dir),
            "dataDir": str(release.data_dir),
            "catalogSelector": str(release.catalog_selector) if release.catalog_selector else None,
            "dataSelector": str(release.data_selector) if release.data_selector else None,
            "releaseId": release.release_id,
            "lockSha256": release.lock_sha256,
            "catalogSha256": release.catalog_sha256,
            "datasets": len(release.bindings),
            "rowCounts": dict(sorted(release.row_counts.items())),
        }
    except Exception as exc:
        stages["build"] = {
            "ok": False,
            "status": "failed",
            "mode": mode,
            "error": f"{type(exc).__name__}: {exc}",
        }
        return _finish(ok=False, published=False, failed_stage="build")

    # Stage 3 & Stage 4 share a clean staging directory inside `.local/refresh-runs/` or system temp (resolved).
    stage_parent = Path(tempfile.gettempdir()).resolve()
    with tempfile.TemporaryDirectory(prefix="spicyentities-refresh-stage-", dir=stage_parent) as tmp_stage:
        stage_dir = Path(tmp_stage)

        # Stage 3: verify
        verify_checks: dict[str, Any] = {}
        try:
            if mode == "fixture":
                if skip_failcases:
                    verify_checks["failcases"] = {
                        "ok": True,
                        "status": "skipped",
                        "reason": "--skip-failcases",
                    }
                else:
                    fc_res = _run_fixture_failcases(docspec_bin=docspec_bin)
                    verify_checks["failcases"] = fc_res
                    if not fc_res["ok"]:
                        raise RuntimeError(
                            f"Compact fixture failcases failed (exit {fc_res['returncode']}): "
                            + " | ".join(fc_res.get("summaryTail") or ())
                        )
            else:
                expected_challenge_items = len(report.load_challenge())
                challenge_summary, challenge_violations = report.check_challenge(
                    release.data_dir,
                    lock=release.lock_sha256,
                )
                challenge_ok = (
                    len(challenge_violations) == 0
                    and challenge_summary.get("items") == expected_challenge_items
                )
                verify_checks["challenge"] = {
                    "ok": challenge_ok,
                    "status": "passed" if challenge_ok else "failed",
                    "items": challenge_summary.get("items"),
                    "expectedItems": expected_challenge_items,
                    "violations": len(challenge_violations),
                    "violationSample": challenge_violations[:10],
                }
                if not challenge_ok:
                    raise ValueError(
                        f"Challenge gate failed: {len(challenge_violations)} violation(s) "
                        f"across {challenge_summary.get('items')}/{expected_challenge_items} items"
                    )

                verify_checks["precisionGate"] = _verify_precision_gate(
                    release.data_dir,
                    expected_lock_sha256=release.lock_sha256,
                    expected_release_id=release.release_id,
                )
                verify_checks["spineChurnBrake"] = _verify_spine_churn_brake(
                    release.data_dir,
                    prior_data_dir=effective_prior_data_dir,
                    max_churn_pct=max_spine_churn_pct,
                    environ=env,
                    first_release=first_release,
                )
                verify_checks["ledgerIntegrity"] = _verify_ledger_integrity(ledger_path)

            if mode == "fixture" and effective_prior_data_dir is not None:
                verify_checks["spineChurnBrake"] = _verify_spine_churn_brake(
                    release.data_dir,
                    prior_data_dir=effective_prior_data_dir,
                    max_churn_pct=max_spine_churn_pct,
                    environ=env,
                    first_release=first_release,
                )

            verify_checks["publicExportAudit"] = _verify_public_export(
                release.catalog_dir,
                release.data_dir,
                stage_dir,
                base_url=effective_base_url,
                expected_lock_sha256=release.lock_sha256,
                r2_bucket=(env.get("R2_BUCKET_NAME") or "").strip() or None,
                r2_prefix=r2_prefix,
                search_input_uri=search_input_uri,
                emit_legacy_v1=emit_legacy_v1,
                emit_graph_artifacts=emit_graph_artifacts,
                emit_derived_tables=emit_derived_tables,
                emit_site_shards=emit_site_shards,
            )
            if enable_comment_bridge and local:
                verify_checks["commentBridge"] = comment_follow.follow(local, release, ledger_path)
            stages["verify"] = {
                "ok": True,
                "status": "passed",
                "checks": verify_checks,
            }
        except Exception as exc:
            stages["verify"] = {
                "ok": False,
                "status": "failed",
                "checks": verify_checks,
                "error": f"{type(exc).__name__}: {exc}",
            }
            return _finish(ok=False, published=False, failed_stage="verify")

        # Stage 4: publish (dry-run by default; live R2 upload only when --publish is explicitly set)
        public_res = None
        try:
            clean_r2_prefix = publish_public.validate_r2_prefix(r2_prefix)
            clean_sidecar_prefix = validate_sidecar_r2_prefix(sidecar_prefix)

            pub_audit = verify_checks["publicExportAudit"]
            has_v1_manifest = bool(pub_audit.get("hasLegacyV1", (stage_dir / "publication.v1.json").is_file()))
            expected_v1_sha = pub_audit["publicationSha256"] if has_v1_manifest else None
            expected_v2_sha = pub_audit.get("publicationV2Sha256")
            indexes = json.loads(env.get("SPICYENTITIES_KEY_INDEXES_JSON") or "[]")
            if not isinstance(indexes, list):
                raise ValueError("SPICYENTITIES_KEY_INDEXES_JSON must contain a JSON list")
            if not publish:
                dry_bucket = (env.get("R2_BUCKET_NAME") or "").strip() or "dry-run-bucket"
                sidecar_plan = _try_publish_sidecar(
                    catalog_dir=release.catalog_dir,
                    data_dir=release.data_dir,
                    stage_dir=stage_dir,
                    client=None,
                    bucket=dry_bucket,
                    prefix=clean_sidecar_prefix,
                    base_url=effective_base_url,
                    expected_lock_sha256=release.lock_sha256,
                    key_indexes=indexes,
                    dry_run=True,
                )
                public_plan = publish_public.publish_export_to_r2(
                    stage_dir,
                    client=None,
                    bucket=dry_bucket,
                    prefix=clean_r2_prefix,
                    expected_manifest_sha256=expected_v1_sha,
                    expected_manifest_v2_sha256=expected_v2_sha,
                    dry_run=True,
                )
                stages["publish"] = {
                    "ok": True,
                    "status": "dry-run",
                    "dryRun": True,
                    "published": False,
                    "publicRelease": public_plan,
                    "ddkSidecar": sidecar_plan,
                }
                return _finish(ok=True, published=False)

            r2_ok, missing_r2 = check_r2_env(env)
            if not r2_ok:
                raise EnvironmentError(
                    "Refusing --publish because required R2 environment variable(s) are missing: "
                    + ", ".join(missing_r2)
                )

            endpoint = env["R2_ENDPOINT"].strip()
            bucket = env["R2_BUCKET_NAME"].strip()
            client = publish_public.make_r2_client(
                endpoint,
                access_key_id=env["R2_ACCESS_KEY_ID"].strip(),
                secret_access_key=env["R2_SECRET_ACCESS_KEY"].strip(),
            )
            # The public selection precedes the sidecar write. Refuse a stale ID
            # or dropped lookup before moving either pointer, then recheck at cutover.
            prior = env.get("SPICYENTITIES_EXPECT_PRIOR_RELEASE_ID") or None
            from spicyentities import ddk_sidecar

            ddk_sidecar.check_sidecar_replacement(
                storage=ddk_sidecar.SidecarStorageAdapter(client, bucket=bucket, sidecar_prefix=clean_sidecar_prefix),
                bucket=bucket, sidecar_prefix=clean_sidecar_prefix,
                public_base_url=_origin_base_url(effective_base_url), staged_dir=stage_dir,
                expected_prior_release_id=prior, key_indexes=indexes,
            )
            public_res = publish_public.publish_export_to_r2(
                stage_dir,
                client=client,
                bucket=bucket,
                prefix=clean_r2_prefix,
                expected_manifest_sha256=expected_v1_sha,
                expected_manifest_v2_sha256=expected_v2_sha,
                dry_run=False,
            )
            sidecar_res = _try_publish_sidecar(
                catalog_dir=release.catalog_dir,
                data_dir=release.data_dir,
                stage_dir=stage_dir,
                client=client,
                bucket=bucket,
                prefix=clean_sidecar_prefix,
                base_url=effective_base_url,
                expected_lock_sha256=release.lock_sha256,
                dry_run=False,
                expected_prior_release_id=prior,
                key_indexes=indexes,
            )
            stages["publish"] = {
                "ok": True,
                "status": "published",
                "dryRun": False,
                "published": True,
                "publicRelease": public_res,
                "ddkSidecar": sidecar_res,
            }
            return _finish(ok=True, published=True)
        except Exception as exc:
            if isinstance(exc, publish_public.PublicationReadbackError):
                public_res = exc.receipt
            stages["publish"] = {
                "ok": False,
                "status": "failed",
                "dryRun": not publish,
                "published": public_res is not None,
                "error": f"{type(exc).__name__}: {exc}",
            }
            # The public pointer can already be live when the independent DDK update fails.
            if public_res is not None:
                stages["publish"]["publicRelease"] = public_res
                stages["publish"]["ddkSidecar"] = {
                    "status": "failed" if public_res["selectionVerified"] else "skipped",
                    "prefix": clean_sidecar_prefix,
                }
            return _finish(ok=False, published=public_res is not None, failed_stage="publish")


# -- Markdown summary formatter for CI job summaries ---------------------------------------------


def format_markdown_summary(receipt: Mapping[str, Any]) -> str:
    """Render a clean Markdown summary of a `check` or `run` receipt (zero secrets)."""
    cmd = receipt.get("command", "refresh")
    overall = "PASS" if receipt.get("ok") else "FAIL"
    lines = [
        f"## SpicyEntities Release Refresh (`{cmd}`): {overall}",
        "",
        f"- **Seed version:** `{receipt.get('seedVersion', 'unknown')}`",
    ]
    if cmd == "check":
        lines.append(f"- **Checked at:** `{receipt.get('checkedAt', '')}`")
        lines.append(f"- **External artifacts available:** `{receipt.get('externalArtifactsAvailable')}`")
        lines.append(f"- **DocSpec available:** `{receipt.get('docspecAvailable')}`")
        lines.extend(["", "| Check | Status | Detail |", "|---|---|---|"])
        for name, entry in (receipt.get("checks") or {}).items():
            status = entry.get("status", "unknown")
            if name == "ddk":
                detail = f"decision={entry.get('decision')}, checks={entry.get('checksTotal')}"
            elif name == "retiredHosts":
                detail = f"scanned={entry.get('filesScanned')}, hits={len(entry.get('hits') or ())}"
            elif name == "acquisitionsAndPins":
                detail = (
                    f"sources={entry.get('registeredSources')}, "
                    f"fixturePins={len(entry.get('fixturePins') or ())}, "
                    f"errors={len(entry.get('errors') or ())}"
                )
            elif name == "upstreamNetwork":
                if status == "skipped":
                    detail = str(entry.get("detail") or "skipped")
                else:
                    detail = (
                        f"mode={entry.get('baselineMode', 'unknown')}, "
                        f"live={len(entry.get('live') or ())}, "
                        f"changed={len(entry.get('changed') or ())}, "
                        f"alerts={len(entry.get('alerts') or ())}"
                    )
            elif name == "externalArtifacts":
                b = entry.get("bundles") or {}
                s = entry.get("ledgerShards") or {}
                r = entry.get("irsRoster") or {}
                detail = f"bundles={b.get('present')}/{b.get('total')}, shards={s.get('present')}/{s.get('total')}"
                if r:
                    detail += f", irsRoster={r.get('present')}/{r.get('total')}"
            else:
                detail = str(entry.get("error") or entry.get("detail") or "")
            lines.append(f"| `{name}` | `{status}` | {detail} |")
    else:
        lines.append(f"- **Mode:** `{receipt.get('mode')}` (`dryRun={receipt.get('dryRun')}`, `published={receipt.get('published')}`)")
        lines.append(f"- **Window:** `{receipt.get('startedAt', '')}` → `{receipt.get('finishedAt', '')}`")
        lines.extend(["", "| Stage | Status | Detail |", "|---|---|---|"])
        for name in ("preflight", "build", "verify", "publish"):
            entry = (receipt.get("stages") or {}).get(name) or {}
            status = entry.get("status", "unknown")
            detail = entry.get("error") or entry.get("reason") or ""
            if not detail and name == "preflight":
                detail = f"externalArtifacts={entry.get('externalArtifactsAvailable')}, docspec={entry.get('docspecAvailable')}"
            elif not detail and name == "build" and entry.get("releaseId"):
                detail = f"`{entry['releaseId']}` (`lock={str(entry.get('lockSha256', ''))[:12]}`)"
            elif not detail and name == "verify":
                vchecks = entry.get("checks") or {}
                exp = vchecks.get("publicExportAudit") or {}
                if exp:
                    detail = (
                        f"tables={exp.get('tablesExported')}, "
                        f"people={exp.get('publishablePeople')}, "
                        f"orgs={exp.get('publishableOrganizations')}, "
                        f"dropped={exp.get('internalRowsDropped')}"
                    )
                if bridge := vchecks.get("commentBridge"):
                    comments = bridge["comments"]
                    detail += (f", registrations checked={bridge['registrations']['verified']}, "
                               f"dated periods={bridge['periods']['periods']}, "
                               f"comment links={comments['verification']['links_from_dockets']}, "
                               f"comment selection={comments['state']}")
            elif not detail and name == "publish":
                pub = entry.get("publicRelease") or {}
                detail = f"prefix=`{pub.get('prefix', '')}`"
            lines.append(f"| `{name}` | `{status}` | {detail} |")

    warnings = list(receipt.get("warnings") or ())
    if warnings:
        lines.extend(["", "### Warnings", ""])
        lines.extend(f"- {w}" for w in warnings)

    return "\n".join(lines) + "\n"


# -- CLI entrypoint ------------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.refresh",
        description="Automated upstream refresh pre-flight checks and fail-closed release pipeline.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    chk = sub.add_parser("check", help="Run pre-flight checks and emit a structured JSON receipt")
    chk.add_argument(
        "--check-network",
        action="store_true",
        default=False,
        help="Probe live upstream endpoints (warn-only unless --strict-network is also set)",
    )
    chk.add_argument(
        "--strict-network",
        action="store_true",
        default=False,
        help="Fail check if any live upstream probe alerts (implies --check-network)",
    )
    chk.add_argument("--docspec", type=Path, help="Optional explicit path to the DocSpec binary")
    chk.add_argument(
        "--comment-bridge",
        action="store_true",
        default=False,
        help="Opt-in to local SpicyGov comment bridge paths and profile checks from .local/refresh.json",
    )
    chk.add_argument("--json-report", type=Path, help="Optional path to write the structured JSON receipt")

    run = sub.add_parser("run", help="Run fail-closed refresh pipeline (dry-run by default; --publish uploads to R2)")
    run.add_argument("--mode", choices=("fixture", "full"), default="fixture", help="Build & verification mode")
    run.add_argument("--output", type=Path, help="Output catalog directory (defaults under .local/refresh-runs/)")
    run.add_argument(
        "--publish",
        action="store_true",
        default=False,
        help="Upload verified release to R2 (dry-run by default when omitted)",
    )
    run.add_argument(
        "--skip-failcases",
        action="store_true",
        default=False,
        help="Skip tests/test_failcases.py --ddk-integration during fixture verification",
    )
    run.add_argument(
        "--check-network",
        action="store_true",
        default=False,
        help="Include live upstream source health probes in preflight (warn-only by default)",
    )
    run.add_argument(
        "--strict-network",
        action="store_true",
        default=False,
        help="Fail preflight if any live upstream probe alerts (implies --check-network)",
    )
    run.add_argument("--docspec", type=Path, help="Optional explicit path to the DocSpec binary")
    run.add_argument("--overwrite", action="store_true", default=False, help="Replace an existing builder-owned output")
    run.add_argument(
        "--first-release",
        action="store_true",
        default=False,
        help="Bootstrap judgement history when replacing no prior release in full mode",
    )
    run.add_argument(
        "--prior-data-dir",
        type=Path,
        default=None,
        help="Optional prior release data directory for the spine churn brake (auto-detected on --overwrite)",
    )
    run.add_argument(
        "--max-spine-churn-pct",
        type=float,
        default=None,
        help="Override maximum allowed caused spine churn ratio in [0.0, 1.0] (default 0.02 or SPICYENTITIES_MAX_SPINE_CHURN_PCT)",
    )
    run.add_argument("--base-url", help="Public base URL for publication.v2.json (and legacy publication.v1.json)")
    run.add_argument("--r2-prefix", default=publish_public.DEFAULT_R2_PREFIX, help="Public R2 prefix (must be 'spicyentities')")
    run.add_argument(
        "--sidecar-prefix",
        default=DEFAULT_SIDECAR_R2_PREFIX,
        help="DDK sidecar R2 prefix (under ddk-catalogs/spicyentities/)",
    )
    run.add_argument(
        "--search-input-uri",
        default=None,
        help="Optional explicit input.parquet URI for search_entities/dataset.json",
    )
    run.add_argument(
        "--comment-bridge",
        action="store_true",
        default=False,
        help="Opt-in to local SpicyGov comment bridge (.local/refresh.json paths, profile, and follow handoff)",
    )
    run.add_argument(
        "--history-manifest",
        type=Path,
        default=None,
        help="Optional explicit private organization history manifest (requires --history-sha256)",
    )
    run.add_argument(
        "--history-sha256",
        default=None,
        help="Required SHA-256 digest when --history-manifest is supplied",
    )
    run.add_argument(
        "--emit-legacy-v1",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Opt in to legacy publication.v1.json and unsharded monolith Parquets (default False for v2-only)",
    )
    run.add_argument(
        "--emit-graph-artifacts",
        action="store_true",
        default=False,
        help="Also emit CSR graph_topology.parquet, graph_nodes.parquet, and familyShards in publication.v2.json",
    )
    run.add_argument(
        "--emit-derived-tables",
        action="store_true",
        default=False,
        help="Also emit isolated derived_ultimate_controllers.parquet (alpha-ICON) in publication.v2.json",
    )
    run.add_argument(
        "--emit-site-shards",
        action="store_true",
        default=False,
        help="Also emit R2 entity site-shards (entity-connections/, entity-names/, manifest.json) in publication.v2.json (requires --emit-graph-artifacts)",
    )
    run.add_argument("--json-report", type=Path, help="Optional path to write the structured JSON receipt")

    gc_parser = sub.add_parser("gc", help="Read-only pointer-aware dry-run local artifact GC planner")
    artifact_gc.add_gc_arguments(gc_parser)

    summ = sub.add_parser("summary", help="Format a refresh JSON receipt as a Markdown summary")
    summ.add_argument("--json-report", type=Path, required=True, help="Path to a refresh JSON receipt")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "summary":
        receipt = json.loads(args.json_report.read_text(encoding="utf-8"))
        print(format_markdown_summary(receipt), end="")
        return 0

    if args.command == "gc":
        if not args.dry_run:
            parser.error("gc is strictly read-only and requires --dry-run (no delete mode is supported)")
        gc_report = artifact_gc.plan_gc(
            args.artifacts_root,
            ledger_dir=args.ledger_dir,
            selection_jsons=args.selection_json,
            active_releases=args.active_release,
            dry_run=True,
        )
        if args.json_report is not None:
            _write_json_atomic(args.json_report, gc_report)
        if args.json_output:
            print(json.dumps(gc_report, indent=2, sort_keys=True))
        else:
            print(gc_report["humanSummary"], end="")
        return 0

    if getattr(args, "comment_bridge", False) and (
        args.command == "check" or getattr(args, "mode", None) == "full"
    ):
        with comment_follow.local_paths():
            return _execute(args)
    return _execute(args)


def _execute(args: argparse.Namespace) -> int:
    if args.command == "check":
        receipt = run_check(
            check_network=args.check_network,
            strict_network=args.strict_network,
            docspec=args.docspec,
        )
        if getattr(args, "comment_bridge", False):
            settings = comment_follow.configured(os.environ)
            if settings is None:
                receipt["ok"] = False
                check = {
                    "ok": False,
                    "status": "failed",
                    "error": "Comment bridge requested (--comment-bridge) but no local refresh config found",
                }
            else:
                try:
                    comment_follow.profile(settings)
                    check = {"ok": True, "status": "passed", "detail": "Local comment bridge configured"}
                except Exception as exc:
                    receipt["ok"] = False
                    check = {"ok": False, "status": "failed", "error": str(exc)}
            receipt["checks"]["commentBridge"] = check
    else:
        receipt = run_refresh(
            mode=args.mode,
            output=args.output,
            publish=args.publish,
            skip_failcases=args.skip_failcases,
            check_network=args.check_network,
            strict_network=args.strict_network,
            docspec=args.docspec,
            overwrite=args.overwrite,
            first_release=args.first_release,
            base_url=args.base_url,
            r2_prefix=args.r2_prefix,
            sidecar_prefix=args.sidecar_prefix,
            search_input_uri=args.search_input_uri,
            prior_data_dir=args.prior_data_dir,
            max_spine_churn_pct=args.max_spine_churn_pct,
            enable_comment_bridge=args.comment_bridge,
            history_manifest=args.history_manifest,
            history_sha256=args.history_sha256,
            emit_legacy_v1=args.emit_legacy_v1,
            emit_graph_artifacts=args.emit_graph_artifacts,
            emit_derived_tables=args.emit_derived_tables,
            emit_site_shards=args.emit_site_shards,
        )

    if args.json_report is not None:
        _write_json_atomic(args.json_report, receipt)
    print(json.dumps(receipt, indent=2, sort_keys=True))
    return 0 if receipt["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
