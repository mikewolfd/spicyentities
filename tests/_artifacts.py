"""Helpers for gating tests that inspect local Phase 2 bundles or the sharded production ledger."""

from __future__ import annotations

import pytest

from spicyentities.bundles import load_pins
from spicyentities.irs_roster import RosterError, load_roster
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
    """Why the pinned IRS EO BMF roster cannot be read, or None when it loads complete."""
    try:
        load_roster()
    except RosterError as exc:
        return str(exc)
    return None
