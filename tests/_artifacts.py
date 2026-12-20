"""Helpers for gating tests that inspect local Phase 2 bundles or the sharded production ledger."""

from __future__ import annotations

import pytest

from spicyentities.bundles import load_pins
from spicyentities.irs_roster import pinned_files
from spicyentities.ledger import LEDGER_PATH, manifest_path_for, read_manifest


def missing_phase2_bundles(*names: str) -> list[str]:
    """Return pinned Phase 2 bundle names whose files are absent on disk."""
    pins = load_pins()
    targets = names or tuple(pins)
    return [name for name in targets if name in pins and not pins[name].path.is_file()]


def missing_ledger_shards() -> list[str]:
    """Return sealed ledger shard filenames absent from the configured ledger store."""
    manifest = read_manifest(LEDGER_PATH)
    mpath = manifest_path_for(LEDGER_PATH)
    return [shard.file_name for shard in manifest.shards if not manifest.shard_path(mpath, shard).is_file()]


def require_phase2_bundles(*names: str) -> None:
    """Skip the current test if any required local Phase 2 bundle file is absent."""
    missing = missing_phase2_bundles(*names)
    if missing:
        sample = ", ".join(missing[:3]) + (f" (+{len(missing) - 3} more)" if len(missing) > 3 else "")
        pytest.skip(f"requires local Phase 2 artifacts bundle(s): {sample}")


def require_ledger_shards() -> None:
    """Skip the current test if the local sharded production entity ID ledger is absent."""
    missing = missing_ledger_shards()
    if missing:
        pytest.skip(f"requires local sharded entity ID ledger ({len(missing)} shard(s) absent)")


def missing_irs_roster() -> str | None:
    """Return missing pinned IRS EO BMF roster paths (never swallow corrupt-roster load errors)."""
    files = pinned_files()
    missing = [f"{name} ({pinned.path})" for name, pinned in files.items() if not pinned.path.is_file()]
    return ", ".join(missing) if missing else None


def missing_external_artifacts() -> list[str]:
    """Return missing external production artifacts (Phase 2 bundles, sealed ledger shards, IRS EO BMF roster)."""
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


def require_external_artifacts(context: str = "Full catalog build") -> None:
    """Skip the current test or fixture when any external production artifact is absent."""
    missing = missing_external_artifacts()
    if missing:
        pytest.skip(f"{context} requires external artifacts (missing {', '.join(missing)})")


def empty_unit_tables(con) -> None:
    """Bind the government inputs for consumers testing only the other two identity kinds."""
    con.execute('''
        CREATE TABLE government_units(gov_unit_id VARCHAR, valid_from DATE, valid_through DATE, audience VARCHAR);
        CREATE TABLE government_unit_events(gov_unit_id VARCHAR, successor_id VARCHAR, event_kind VARCHAR, effective_on DATE)
    ''')
