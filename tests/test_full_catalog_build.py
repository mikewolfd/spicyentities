"""Dedicated full-catalog (991K-row) end-to-end build and guard verification test.

Guard failcases in ``tests/test_failcases.py`` execute against the compact
synthetic fixture catalog (``fixture_only=True``) so the full SQL guard refusal
suite runs in under 2 minutes without external Phase 2 artifacts. This module
retains an explicit end-to-end verification of the full catalog build (all
Phase 2 bundles, full sharded ID ledger, every SQL guard in DocSpec, and the
people-precision release gate) whenever external artifacts are present.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from spicyentities.build import build_seed_release
from spicyentities.bundles import load_pins
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.ledger import LEDGER_PATH, manifest_path_for, read_manifest
from spicyentities.witnesses import EXPECTED as WITNESS_EXPECTED


def _missing_external_artifacts() -> list[str]:
    missing: list[str] = []
    pins = load_pins()
    for name, pinned in pins.items():
        if not pinned.path.is_file():
            missing.append(f"bundle:{name} ({pinned.path})")
            break
    manifest = read_manifest(LEDGER_PATH)
    mpath = manifest_path_for(LEDGER_PATH)
    for shard in manifest.shards:
        spath = manifest.shard_path(mpath, shard)
        if not spath.is_file():
            missing.append(f"ledger-shard:{shard.file_name} ({spath})")
            break
    return missing


@pytest.mark.ddk_integration("SPICYENTITIES_DOCSPEC_BIN")
def test_full_catalog_build_passes_all_guards(tmp_path: Path) -> None:
    """Build the full 991K-row catalog end-to-end and verify all SQL guards and precision gate pass."""
    missing = _missing_external_artifacts()
    if missing:
        pytest.skip(f"Full catalog build requires external artifacts (missing {', '.join(missing)})")

    release = build_seed_release(
        tmp_path / "catalog",
        backend=DdkSeedCatalogBackend(),
        first_release=True,
        fixture_only=False,
    )
    assert release.report["decision"] == "passed"
    assert len(release.bindings) == 38
    total_entities = release.row_counts["linked/people"] + release.row_counts["linked/organizations"]
    assert total_entities > 900_000
    assert release.row_counts["answers/entity-resolution"] == total_entities
    assert release.row_counts["answers/witness-appearance-decisions"] == WITNESS_EXPECTED["events"]
    assert release.row_counts["answers/projected-relationships"] > 0

    manifest = json.loads((release.data_dir / "seed-manifest.json").read_bytes())
    assert not manifest.get("fixtureOnly")
    summary = json.loads((release.data_dir / "release-summary.json").read_bytes())
    assert not summary.get("fixtureOnly")
