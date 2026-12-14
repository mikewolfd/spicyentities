"""A tiny synthetic IRS EO BMF snapshot in the shape spicy-regs' `irs-eo-bmf` generation publishes."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities.irs_roster import EXPECTED_REGIONS, SELECTION_FORMAT

SNAPSHOT = date(2026, 12, 8)
# (ein, name, region, state, ruling_month, group_exemption_number, affiliation_code)
RECORDS = [
    ("010000001", "FIRST COLLEGE", "eo1", "ME", "196712", "0000", "3"),
    ("010000002", "LOCAL LODGE ORDER", "eo1", "NY", "194010", "0188", "9"),
    ("020000001", "LOCAL LODGE ORDER", "eo2", "OH", "194010", "0188", "9"),
    ("030000001", "UNOWNED CENTER INC", "eo3", "AZ", "000000", "0000", "3"),
    ("040000001", "OVERSEAS FUND", "eo4", None, "200401", "0000", "3"),
]


def region_url(region: str) -> str:
    return f"https://www.irs.gov/pub/irs-soi/{region}.csv"


def write_generation(
    directory: Path,
    records: list[tuple] = RECORDS,
    *,
    inventory_regions=EXPECTED_REGIONS,
    declared: int | None = None,
    determination: str | None = None,
    directory_sha256: str = "sha256:" + "d" * 64,
    region_sha256s: dict[str, str] | None = None,
    logical_id: str = "urn:test:generation",
    write_artifact: bool = True,
) -> dict[str, Any]:
    """Write the two tables (and optional artifact.json) under `directory` and return the selection."""
    directory.mkdir(parents=True, exist_ok=True)
    lines: dict[str, int] = {}
    rows = []
    for ein, name, region, state, ruling, group, affiliation in records:
        lines[region] = lines.get(region, 1) + 1
        rows.append({
            "ein": ein, "name": name, "subsection_code": "03", "ruling_month": ruling, "city": "ANYTOWN",
            "state": state, "zip_code": "00000-0000", "ntee_code": None, "exempt_status_code": "01",
            "group_exemption_number": group, "affiliation_code": affiliation, "snapshot_date": SNAPSHOT,
            "source_region": region, "source_row_number": lines[region], "source_url": region_url(region),
        })
    organizations = directory / "irs_eo_bmf.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=pa.schema([
        *((name, pa.string()) for name in ("ein", "name", "subsection_code", "ruling_month", "city", "state",
                                             "zip_code", "ntee_code", "exempt_status_code", "group_exemption_number",
                                             "affiliation_code")),
        ("snapshot_date", pa.date32()), ("source_region", pa.string()), ("source_row_number", pa.int64()),
        ("source_url", pa.string())])), organizations)
    counted = {region: sum(1 for row in rows if row["source_region"] == region) for region in inventory_regions}
    declared = len(rows) if declared is None else declared
    if determination is None:
        determination = "Declared and observed record counts agree." if declared == len(rows) else ""
    regions = {
        region: {
            "source_url": region_url(region),
            "source_sha256": (region_sha256s or {}).get(region, "sha256:" + sha256(region.encode()).hexdigest()),
            "byte_size": 100,
            "records": counted[region],
            "observed_at": "2026-12-13T09:08:37+00:00",
        }
        for region in inventory_regions
    }
    region_files = directory / "irs_eo_bmf_region_files.parquet"
    pq.write_table(pa.Table.from_pylist([
        {
            "snapshot_date": SNAPSHOT,
            "source_region": region,
            "source_url": entry["source_url"],
            "source_sha256": entry["source_sha256"],
            "records": entry["records"],
            "directory_sha256": directory_sha256,
            "declared_record_count": declared,
            "snapshot_record_count": len(rows),
            "record_count_determination": determination,
        }
        for region, entry in regions.items()
    ], schema=pa.schema([
        ("snapshot_date", pa.date32()),
        ("source_region", pa.string()),
        ("source_url", pa.string()),
        ("source_sha256", pa.string()),
        ("records", pa.int64()),
        ("directory_sha256", pa.string()),
        ("declared_record_count", pa.int64()),
        ("snapshot_record_count", pa.int64()),
        ("record_count_determination", pa.string()),
    ])), region_files)
    artifact_body = (json.dumps({"logicalId": logical_id}, sort_keys=True) + "\n").encode("utf-8")
    artifact_sha = sha256(artifact_body).hexdigest()
    if write_artifact:
        (directory / "artifact.json").write_bytes(artifact_body)
    return {
        "format": SELECTION_FORMAT,
        "family": "irs-eo-bmf",
        "snapshot_date": SNAPSHOT.isoformat(),
        "declared_record_count": declared,
        "snapshot_record_count": len(rows),
        "record_count_determination": determination,
        "directory_sha256": directory_sha256,
        "generation": {"directory": str(directory), "artifact_sha256": artifact_sha, "logical_id": logical_id},
        "tables": {path.stem: {"file": path.name, "sha256": sha256(path.read_bytes()).hexdigest(),
                               "bytes": path.stat().st_size} for path in (organizations, region_files)},
        "regions": regions,
    }
