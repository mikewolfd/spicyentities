"""Operator configuration for the generic DDK viewer; no application web server."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from hashlib import sha256
import json
import os
from pathlib import Path
from typing import Any

from spicyentities.build import CATALOG_URN, DEFAULT_DOCSPEC_LIMITS, _write_json, resolve_docspec_binary
from spicyentities.paths import REPO_ROOT

VIEWER_THEME_PATH: Path = REPO_ROOT / "viewer" / "theme.json"
VIEWER_DOCSPEC_LIMITS: dict[str, int] = {
    **DEFAULT_DOCSPEC_LIMITS,
    "memory_bytes": 1 << 30,
    "scratch_bytes": 1 << 30,
}


def configure_viewer(
    catalog_dir: Path | str,
    data_dir: Path | str | None,
    output: Path | str,
    *,
    docspec: Path | str | None = None,
    evidence: Path | str | None = None,
    python: Path | str | None = None,
    ddk_source: Path | str | None = None,
    catalog_id: str = "spicyentities",
    expected_lock_sha256: str | None = None,
) -> dict[str, Any]:
    """Validate a built SpicyEntities catalog release and emit a DDK viewer owner config."""
    from ddk.catalog_delivery import load_catalog_artifacts

    catalog = Path(catalog_dir).resolve(strict=True)
    data = (catalog.parent / "data" if data_dir is None else Path(data_dir)).resolve(strict=True)

    lock_path = (catalog / "catalog.lock.json").resolve(strict=True)
    lock_sha256 = sha256(lock_path.read_bytes()).hexdigest()
    if expected_lock_sha256 is not None and lock_sha256 != expected_lock_sha256:
        raise ValueError("Catalog lock SHA-256 differs from expected pin")

    summary_path = data / "release-summary.json"
    if summary_path.is_file():
        summary = json.loads(summary_path.read_bytes())
        if summary.get("catalogId") != CATALOG_URN:
            raise ValueError(f"Release summary catalogId must be {CATALOG_URN}")
        if summary.get("lockSha256") != lock_sha256:
            raise ValueError("Release summary lockSha256 differs from catalog.lock.json")
        gen_catalog = summary.get("generationCatalogDir")
        gen_data = summary.get("generationDataDir")
        if gen_catalog and Path(gen_catalog).resolve(strict=True) != catalog:
            raise ValueError("Release summary catalog directory differs from catalog_dir")
        if gen_data and Path(gen_data).resolve(strict=True) != data:
            raise ValueError("Release summary data directory differs from data_dir")

    captured = load_catalog_artifacts(catalog, expected_lock_sha256=lock_sha256, audience="local")
    if captured.catalog.get("id") != CATALOG_URN:
        raise ValueError(f"Catalog id must be {CATALOG_URN}")

    manifest_path = (data / "seed-manifest.json").resolve(strict=True)
    manifest_bytes = manifest_path.read_bytes()
    manifest_sha = sha256(manifest_bytes).hexdigest()
    manifest_uri = manifest_path.as_uri()
    pinned_records = [
        entry["record"].get("sha256")
        for section in ("sources", "versions", "representations", "releases", "selections", "runs")
        for entry in captured.catalog.get(section, ())
        if isinstance(entry.get("record"), dict) and entry["record"].get("uri") == manifest_uri
    ]
    if not pinned_records or set(pinned_records) != {manifest_sha}:
        raise ValueError("Seed manifest differs from pinned catalog provenance")

    manifest = json.loads(manifest_bytes)
    binary = Path(resolve_docspec_binary(docspec)).resolve(strict=True)
    docspec_sha256 = sha256(binary.read_bytes()).hexdigest()

    output_path = Path(output)
    default_evidence = output_path.with_name(f"{output_path.stem}-evidence")
    evidence_path = (default_evidence if evidence is None else Path(evidence)).resolve()
    evidence_path.mkdir(parents=True, exist_ok=True)
    receipts_dir = evidence_path / "native-receipts"
    receipts_dir.mkdir(parents=True, exist_ok=True)

    roots = sorted({str(catalog), str(data), str(evidence_path)})
    local_sql: dict[str, Any] = {"evidenceDirectory": str(evidence_path)}
    if python is not None:
        local_sql["python"] = os.path.abspath(python)
    if ddk_source is not None:
        local_sql["pythonPath"] = [str(Path(ddk_source).resolve(strict=True))]

    scope = str(manifest.get("scope") or "Civic entity identities, crosswalks, standing relationships, and evidence.")
    entry: dict[str, Any] = {
        "id": catalog_id,
        "navigationLabel": "SpicyEntities",
        "navigationDescription": scope,
        "directory": str(catalog),
        "lockSha256": lock_sha256,
        "docspecBinary": str(binary),
        "docspecSha256": docspec_sha256,
        "docspecLimits": dict(VIEWER_DOCSPEC_LIMITS),
        "permittedRoots": roots,
        "retainReceiptsDir": str(receipts_dir),
        "description": (
            "Civic people, organizations, cross-registry identifiers, match judgements, "
            "lifecycle events, standing relationships, and review evidence. Local builds include "
            "both publishable and internal_evidence_only rows."
        ),
        "localSql": local_sql,
    }

    _write_json(output_path, [entry])
    return {
        "status": "passed",
        "owner_config": str(output_path.resolve()),
        "catalog_lock_sha256": lock_sha256,
        "docspec_sha256": docspec_sha256,
        "theme": str(VIEWER_THEME_PATH),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, required=True, help="Compiled SpicyEntities catalog directory")
    parser.add_argument("--data-dir", type=Path, help="Companion data directory (defaults to sibling data/)")
    parser.add_argument("--output", type=Path, required=True, help="Output path for viewer owners JSON config")
    parser.add_argument("--docspec", type=Path, help="Explicit path to DocSpec runtime executable")
    parser.add_argument(
        "--evidence",
        type=Path,
        help="Directory for retained native query receipts (defaults to sibling <output-stem>-evidence/)",
    )
    parser.add_argument("--python", type=Path, help="Optional Python executable for localSql compatibility")
    parser.add_argument("--ddk-source", type=Path, help="Optional DDK source checkout for localSql compatibility")
    parser.add_argument("--catalog-id", default="spicyentities", help="Viewer application ID (default: spicyentities)")
    parser.add_argument("--lock-sha256", help="Optional expected catalog.lock.json SHA-256 pin")
    args = parser.parse_args(argv)

    result = configure_viewer(
        args.catalog,
        args.data_dir,
        args.output,
        docspec=args.docspec,
        evidence=args.evidence,
        python=args.python,
        ddk_source=args.ddk_source,
        catalog_id=args.catalog_id,
        expected_lock_sha256=args.lock_sha256,
    )
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
