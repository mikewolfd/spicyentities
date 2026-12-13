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

import duckdb
import pytest

from spicyentities._seed_data import _seed_source_payloads
from spicyentities.build import build_seed_release
from spicyentities.bundles import load_pins
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.irs_roster import ALIAS as ROSTER_ALIAS
from spicyentities.irs_roster import load_roster, verify_release
from spicyentities.ledger import LEDGER_PATH, manifest_path_for, read_manifest
from spicyentities.witnesses import EXPECTED as WITNESS_EXPECTED
from tests._artifacts import missing_irs_roster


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
    if (roster := missing_irs_roster()) is not None:
        missing.append(f"irs-roster ({roster})")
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
    assert len(release.bindings) == 39
    total_entities = release.row_counts["linked/people"] + release.row_counts["linked/organizations"]
    assert total_entities > 900_000
    assert release.row_counts["answers/entity-resolution"] == total_entities
    assert release.row_counts["answers/witness-appearance-decisions"] == WITNESS_EXPECTED["events"]
    assert release.row_counts["answers/projected-relationships"] > 0

    manifest = json.loads((release.data_dir / "seed-manifest.json").read_bytes())
    assert not manifest.get("fixtureOnly")
    # ss-c56x: the roster table is the complete pinned snapshot plus the constructed example, never the example alone.
    roster = load_roster()
    checked = verify_release(release.data_dir)
    assert checked["snapshotRecords"] == roster.pin["snapshotRecordCount"] == release.row_counts[ROSTER_ALIAS] - 1
    assert checked["regions"] == {name: entry["records"] for name, entry in roster.pin["regions"].items()}
    # The roster issues nothing: every EIN identifier still rests on a bundle claim or a constructed example,
    # so a roster row that shares an EIN or a name with an entity adds no identifier, label or merge.
    tables = release.data_dir / "tables"
    examples = sorted(row["ein"] for system in ("irs_eo", "sec") for row in _seed_source_payloads()[system][1])
    with duckdb.connect() as con:
        roster_only, owned, unowned = con.execute(
            "SELECT (SELECT count(*) FROM read_parquet(?) i WHERE i.source_system = 'ein' AND NOT EXISTS ("
            "          SELECT 1 FROM read_parquet(?) c WHERE c.source_system = 'ein' AND c.source_identifier = i.source_identifier)"
            "        AND NOT list_contains(?, i.source_identifier)),"
            "       (SELECT count(*) FROM read_parquet(?) r JOIN read_parquet(?) i ON i.source_system = 'ein' "
            "          AND i.source_identifier = r.ein WHERE r.snapshot_date IS NOT NULL),"
            "       (SELECT count(*) FROM read_parquet(?) r WHERE r.snapshot_date IS NOT NULL AND NOT EXISTS ("
            "          SELECT 1 FROM read_parquet(?) i WHERE i.source_system = 'ein' AND i.source_identifier = r.ein))",
            [str(tables / "linked/entity-identifiers.parquet"), str(tables / "source/bundle-identifier-claims.parquet"),
             examples, str(tables / f"{ROSTER_ALIAS}.parquet"), str(tables / "linked/entity-identifiers.parquet"),
             str(tables / f"{ROSTER_ALIAS}.parquet"), str(tables / "linked/entity-identifiers.parquet")],
        ).fetchone()
    assert roster_only == 0
    # A supported lookup exists (a roster EIN an organization already holds) and most roster EINs stay unresolved.
    assert owned > 0 and unowned > owned
    summary = json.loads((release.data_dir / "release-summary.json").read_bytes())
    assert not summary.get("fixtureOnly")
