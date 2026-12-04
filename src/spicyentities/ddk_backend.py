"""`SeedCatalogBackend` backed by Data Design Kit (`ddk`) and the DocSpec runtime."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any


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
