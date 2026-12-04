"""Repository locations. The catalog is built from a source checkout, not an installed wheel."""

from __future__ import annotations

from pathlib import Path

REPO_ROOT: Path = Path(__file__).resolve().parents[2]
DATAMAP_ROOT: Path = REPO_ROOT / "datamap"
CATALOG_PROJECT_PATH: Path = DATAMAP_ROOT / "project.ddk.json"
FIXTURES_DIR: Path = REPO_ROOT / "fixtures"
