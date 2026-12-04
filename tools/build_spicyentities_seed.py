#!/usr/bin/env python3
"""Developer CLI and DDK backend adapter for building the illustrative `urn:spicyentities:catalog` release.

Bridges `refspec.spicyentities.build` to an optional local Data Design Kit (`ddk`)
installation and `docspec` runtime without coupling RefSpec's core package to `ddk`.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from refspec.spicyentities.build import build_seed_release, write_catalog_declarations


class DdkSeedCatalogBackend:
    """`SeedCatalogBackend` implementation backed by `data-design-kit` (`ddk`)."""

    def check_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]) -> Mapping[str, Any]:
        from ddk.core import check_project

        return check_project(project_path, permitted_roots=permitted_roots)

    def load_project(self, project_path: Path, *, permitted_roots: tuple[Path, ...]) -> Any:
        from ddk.core import load_project

        return load_project(project_path, permitted_roots=permitted_roots)

    def odcs_schema_to_pyarrow(self, schema: Mapping[str, Any], pa_module: Any) -> Any:
        from ddk.docspec_recipe_gate import odcs_schema_to_pyarrow

        return odcs_schema_to_pyarrow(schema, pa_module)

    def compile_quality_counters(self, schema: Mapping[str, Any], table_name: str) -> Mapping[str, Any]:
        from ddk.odcs_sql_counters import compile_odcs_quality_counters

        return compile_odcs_quality_counters(dict(schema), table_name)

    def execute_job(
        self,
        docspec_bin: str,
        limits: Mapping[str, int],
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: Mapping[str, Any],
        input_digests: Mapping[str, str],
        spec_path: Path,
    ) -> Mapping[str, Any]:
        from ddk.adapters.docspec import DocSpecAdapter

        adapter = DocSpecAdapter(docspec_bin, dict(limits), evidence_dir=evidence_dir, timeout=timeout)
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
        docspec_limits: Mapping[str, int],
        docspec_evidence_dir: Path,
    ) -> Mapping[str, Any]:
        from ddk.catalog import build_catalog

        return build_catalog(
            project_path,
            metadata=metadata,
            metadata_adapter=metadata_adapter,
            required_groups=required_groups,
            exports=exports,
            output=output,
            current_selection=current_selection,
            permitted_roots=permitted_roots,
            docspec=docspec,
            docspec_limits=dict(docspec_limits),
            docspec_evidence_dir=docspec_evidence_dir,
        )

    def export_frozen_catalog_release(
        self,
        catalog_dir: Path,
        *,
        expected_lock_sha256: str,
        audience: str,
    ) -> Any:
        from ddk.catalog_delivery import export_frozen_catalog_release

        return export_frozen_catalog_release(
            catalog_dir,
            expected_lock_sha256=expected_lock_sha256,
            audience=audience,
        )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-declarations", action="store_true", help="Regenerate packaged SpicyEntities declarations")
    parser.add_argument("--output", type=Path, help="Output directory for compiled peer catalog artifact")
    parser.add_argument(
        "--data-dir", type=Path,
        help="Create or update a symlink to the retained generation's data directory beside the catalog",
    )
    parser.add_argument("--docspec", type=Path, help="Explicit path to docspec runtime binary")
    parser.add_argument("--overwrite", action="store_true", help="Replace a builder-owned release after staging and validation")
    args = parser.parse_args(argv)

    if args.write_declarations:
        proj = write_catalog_declarations()
        print(f"Wrote declarations to {proj}")

    if args.output is not None:
        res = build_seed_release(
            args.output,
            backend=DdkSeedCatalogBackend(),
            data_dir=args.data_dir,
            docspec=args.docspec,
            overwrite=args.overwrite,
        )
        print(
            json.dumps(
                {
                    "catalogDir": str(res.catalog_dir),
                    "dataDir": str(res.data_dir),
                    "catalogSelector": str(res.catalog_selector),
                    "dataSelector": str(res.data_selector),
                    "lockSha256": res.lock_sha256,
                    "catalogSha256": res.catalog_sha256,
                    "releaseId": res.release_id,
                    "datasets": len(res.bindings),
                },
                indent=2,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
