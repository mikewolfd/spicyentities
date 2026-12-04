"""Federal agencies from RefSpec's Agency Registry View 1.5 (REF-081), vendored by digest pin.

The vendored copy holds the view manifest and the one member the seed reads,
`tables/agency-registry-organizations.parquet` (all 472 Federal Register
agencies). `fixtures/agency-registry-view-1.5.pin.json` records each file's
sha256, byte length and row count; loading refuses any bytes that differ from
the pin or from the manifest's own member record. The manifest's sha256 equals
RefSpec's `VIEW_MANIFEST_SHA256`, so the copy is the REF-081 view, rebuilt from
RefSpec's pinned rosters rather than copied from another consumer.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from typing import Any

from spicyentities.paths import FIXTURES_DIR

AGENCY_VIEW_DIR = FIXTURES_DIR / "agency-registry-view-1.5"
AGENCY_VIEW_PIN_PATH = FIXTURES_DIR / "agency-registry-view-1.5.pin.json"
ORGANIZATIONS_MEMBER = "tables/agency-registry-organizations.parquet"
FR_AGENCY_IRI_PREFIX = "urn:ref:federal-register-agency:"

# The illustrative seed keeps the seven Federal Register agencies of the earlier
# roster extract: two parent/child pairs (DOJ/ATF, HHS/ACF, DOT/FAA) and EPA.
SEED_FR_AGENCY_IDS: tuple[int, ...] = (19, 49, 145, 159, 221, 268, 492)


@dataclass(frozen=True, slots=True)
class AgencyView:
    """The pinned organizations member and the rows the seed selects from it."""

    view_id: str
    manifest_sha256: str
    organizations_bytes: bytes
    organizations_sha256: str
    rows: tuple[dict[str, Any], ...]


def _verified(path: Path, record: dict[str, Any]) -> bytes:
    body = path.read_bytes()
    digest = f"sha256:{sha256(body).hexdigest()}"
    if digest != record["sha256"] or len(body) != record["byteLength"]:
        raise ValueError(f"{path.name} differs from its pinned sha256 or byte length")
    return body


def load_agency_view(view_dir: Path = AGENCY_VIEW_DIR, pin_path: Path = AGENCY_VIEW_PIN_PATH) -> AgencyView:
    """Read the pinned organizations table, refusing bytes that differ from the pin or manifest."""
    import pyarrow.parquet as pq

    pin = json.loads(pin_path.read_bytes())
    manifest_bytes = _verified(view_dir / pin["manifest"]["path"], pin["manifest"])
    manifest = json.loads(manifest_bytes)
    if manifest.get("viewId") != pin["viewId"] or manifest.get("schemaVersion") != pin["schemaVersion"]:
        raise ValueError("Agency registry view manifest names a different view")
    pinned, = (member for member in pin["members"] if member["path"] == ORGANIZATIONS_MEMBER)
    listed, = (member for member in manifest["members"] if member["path"] == ORGANIZATIONS_MEMBER)
    if any(listed[key] != pinned[key] for key in ("sha256", "byteLength", "rowCount")):
        raise ValueError("Agency registry view manifest disagrees with the pin for the organizations table")
    body = _verified(view_dir / ORGANIZATIONS_MEMBER, pinned)
    table = pq.read_table(BytesIO(body))
    if table.num_rows != pinned["rowCount"]:
        raise ValueError("Agency registry organizations row count differs from the pin")
    return AgencyView(
        view_id=pin["viewId"],
        manifest_sha256=f"sha256:{sha256(manifest_bytes).hexdigest()}",
        organizations_bytes=body,
        organizations_sha256=sha256(body).hexdigest(),
        rows=tuple(table.to_pylist()),
    )


def seed_agencies(view: AgencyView, fr_ids: tuple[int, ...] = SEED_FR_AGENCY_IDS) -> list[dict[str, Any]]:
    """Return the selected agencies with their parent resolved to a Federal Register id."""
    by_id = {row["fr_id"]: row for row in view.rows}
    missing = sorted(set(fr_ids) - by_id.keys())
    if missing:
        raise ValueError(f"Agency registry view lacks Federal Register agencies {missing}")
    selected: list[dict[str, Any]] = []
    for fr_id in sorted(fr_ids):
        row = by_id[fr_id]
        parent = row["parent"]
        if parent is not None and not parent.startswith(FR_AGENCY_IRI_PREFIX):
            raise ValueError(f"Agency {fr_id} has a non-Federal Register parent {parent!r}")
        parent_id = int(parent.removeprefix(FR_AGENCY_IRI_PREFIX)) if parent is not None else None
        if parent_id is not None and parent_id not in fr_ids:
            raise ValueError(f"Agency {fr_id} names parent {parent_id} outside the seed selection")
        selected.append({
            "id": fr_id,
            "name": row["name"],
            "short_name": row["short_name"],
            "parent_id": parent_id,
            "slug": row["slug"],
        })
    return selected
