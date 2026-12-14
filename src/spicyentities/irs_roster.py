"""The digest-pinned IRS exempt organization roster (EO BMF) the production build reads.

`bundles/irs-eo-bmf.pin.json` names one complete spicy-regs `irs-eo-bmf` snapshot: the organization table and
its regional inventory by path, byte size and SHA-256, with the snapshot date, the expected regional files and
their record counts. The files live outside the repository under the folder the pin names
(`SPICYENTITIES_IRS_EO_BMF_ROOT` overrides it). Loading rechecks the bytes and then the content: every expected
region present with its pinned count, one snapshot date, unique nine-digit EINs. A missing pin, file or region
refuses, so a production build never falls back to the one-row example. Roster rows are source records only:
they issue no entity ID and an EIN alone never merges organizations (AGENTS.md, identity contract).

`python -m spicyentities.irs_roster pin --selection <spicy-regs selection.json>` writes the pin after the same
checks pass and leaves the previous pin in place when they fail; `verify` rechecks the current pin;
`verify-release <data-dir>` checks a compiled release's roster table against the originals it retained.
"""

from __future__ import annotations

import argparse
import io
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities._seed_data import BulkRows
from spicyentities.bundles import BundleFile
from spicyentities.paths import REPO_ROOT

PIN_PATH = REPO_ROOT / "bundles/irs-eo-bmf.pin.json"
DEFAULT_ROOT = "../artifacts/spicyentities-irs-eo-bmf"
ROOT_ENV = "SPICYENTITIES_IRS_EO_BMF_ROOT"
ALIAS = "source/irs-exempt-organizations-ref"
ORGANIZATIONS = "irs-eo-bmf"
REGION_FILES = "irs-eo-bmf-region-files"
PROVENANCE = "retained_irs_eo_bmf_snapshot"
#: The complete expected regional file list. Another list is a different inventory and refuses.
EXPECTED_REGIONS = ("eo1", "eo2", "eo3", "eo4")
SELECTION_FORMAT = "irs-eo-bmf-selection-v1"
#: Reviewed cases where the IRS directory page's hand-entered record count differs from the four regional files,
#: keyed by the exact page digest and bound to the four regional file digests and totals (matching spicy-regs'
#: `REVIEWED_RECORD_COUNTS`). Any other difference refuses.
REVIEWED_RECORD_COUNTS: dict[str, dict[str, Any]] = {
    "sha256:3d7cfebe572ebdd879077232621f1aef9c869fc35b859edb73ec50d2b8616af2": {
        "declared": 1_980_059,
        "observed": 1_990_059,
        "regions": {
            "eo1": "sha256:940690f5a66f4620e835ba71be0f4fc2c56ad19f549d6b4e22c1767cfe526162",
            "eo2": "sha256:d97e07b3c8ffb152b21a0e496a84865b4751c4e82c26b3fb80394b13a087d62e",
            "eo3": "sha256:04968a21fd88623ced3150fd3c438c36beb8b5b3d35b5936c2404bd22395df15",
            "eo4": "sha256:3da1655ccc347cdaa8b81b773a474d7588aeec573df680f9d7409a2bfcdfa007",
        },
        "determination": (
            "Publisher count typo (ss-c56x review, 2026-12-13): the page states 1,980,059; the four regional files "
            "and the 53 per-state files each hold the same 1,990,059 distinct EINs, and the three prior monthly "
            "counts rose from 1,964,958 to 1,984,891. The declared value is retained beside the observed one."
        ),
    },
}
_SELECTED_TABLES = {ORGANIZATIONS: "irs_eo_bmf", REGION_FILES: "irs_eo_bmf_region_files"}
_COLUMNS = ("ein", "name", "subsection_code", "ruling_month", "city", "state", "zip_code", "ntee_code",
            "exempt_status_code", "group_exemption_number", "affiliation_code", "snapshot_date", "source_region",
            "source_row_number", "source_url")


class RosterError(ValueError):
    """The pinned roster is missing, changed, incomplete or example-only."""


@dataclass(frozen=True, slots=True)
class Roster:
    """One verified snapshot: its pin facts, original bytes and the rows of `source/irs-exempt-organizations-ref`."""

    pin: Mapping[str, Any]
    files: Mapping[str, BundleFile]
    originals: Mapping[str, bytes]
    table: Any  # pyarrow.Table in the dataset's column names, without source_sha256

    @property
    def scope(self) -> str:
        regions = ", ".join(f"{name} {entry['records']:,}" for name, entry in self.pin["regions"].items())
        return (f"Complete IRS EO BMF snapshot posted {self.pin['snapshotDate']}: {self.pin['snapshotRecordCount']:,} "
                f"organizations across regional files {regions}; the directory page declares "
                f"{self.pin['declaredRecordCount']:,}. bundles/irs-eo-bmf.pin.json pins its bytes and inventory.")

    def rows(self, examples: Sequence[Mapping[str, Any]], source_sha256: str) -> BulkRows:
        """The dataset's rows: the constructed examples the seed entities cite, then every roster record.

        A roster EIN equal to an example's would make the example row answer for a real organization, so it refuses.
        """
        import pyarrow as pa
        import pyarrow.compute as pc

        taken = pc.is_in(self.table["ein"], value_set=pa.array([row["ein"] for row in examples], pa.string()))
        if pc.any(taken).as_py():
            raise RosterError("A constructed example EIN is a real roster EIN; rename the example before building")
        bulk = self.table.append_column("source_sha256", pa.repeat(source_sha256, self.table.num_rows))
        return BulkRows(examples, bulk=bulk, sources=frozenset({source_sha256}))


def _root(pin: Mapping[str, Any], root: Path | None = None) -> Path:
    return Path(root or os.environ.get(ROOT_ENV) or (REPO_ROOT / pin["root"])).resolve()


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RosterError(message)


def _is_hex_sha256(value: Any, *, prefix: str = "") -> bool:
    if not isinstance(value, str) or not value.startswith(prefix):
        return False
    digest = value[len(prefix):]
    return len(digest) == 64 and all(ch in "0123456789abcdef" for ch in digest)


def _is_reviewed_count_mismatch(
    directory_sha256: str,
    declared: int,
    observed: int,
    region_sha256s: Mapping[str, str],
    determination: str,
) -> bool:
    reviewed = REVIEWED_RECORD_COUNTS.get(directory_sha256)
    if not reviewed:
        return False
    expected_regions = reviewed.get("regions")
    if expected_regions is None or dict(region_sha256s) != dict(expected_regions):
        return False
    return (
        (reviewed["declared"], reviewed["observed"]) == (declared, observed)
        and determination == reviewed["determination"]
    )


def _load_pin(path: Path | None = None) -> Mapping[str, Any]:
    try:
        return json.loads((path or PIN_PATH).read_bytes())
    except OSError as exc:
        raise RosterError(
            "No pinned IRS EO BMF roster: a production build needs bundles/irs-eo-bmf.pin.json and refuses an "
            "example-only import. Use --fixture-only for the constructed example."
        ) from exc


def pinned_files(
    path: Path | None = None,
    *,
    root: Path | None = None,
    pin: Mapping[str, Any] | None = None,
) -> dict[str, BundleFile]:
    """Return the pinned IRS EO BMF table descriptors resolved under `SPICYENTITIES_IRS_EO_BMF_ROOT` or `pin['root']`."""
    resolved_pin = _load_pin(path) if pin is None else pin
    base = _root(resolved_pin, root)
    files = {entry["name"]: BundleFile(entry["name"], "IRS-EO-BMF", base / entry["path"], entry["sha256"],
                                       entry["bytes"], entry["sourceUrl"], entry["fetchedAt"])
             for entry in resolved_pin["files"]}
    _require(set(files) == {ORGANIZATIONS, REGION_FILES}, "The roster pin must name the organization and region tables")
    return files


def load_roster(path: Path | None = None, *, root: Path | None = None, pin: Mapping[str, Any] | None = None) -> Roster:
    """Read the pinned snapshot, refusing unless its bytes match the pin and its content is one complete roster."""
    import duckdb
    import pyarrow.parquet as pq

    if pin is None:
        pin = _load_pin(path)
    base = _root(pin, root)
    files = pinned_files(root=base, pin=pin)
    generation = pin.get("generation")
    _require(
        isinstance(generation, Mapping)
        and _is_hex_sha256(generation.get("artifactSha256"))
        and isinstance(generation.get("logicalId"), str)
        and bool(generation["logicalId"].strip()),
        "IRS EO BMF pin lacks valid generation metadata (artifactSha256 and logicalId)",
    )
    artifact_path = base / "artifact.json"
    if not artifact_path.exists():
        raise RosterError(
            "IRS EO BMF generation artifact.json is missing; cannot verify pinned artifactSha256 and logicalId"
        )
    try:
        artifact_bytes = artifact_path.read_bytes()
        artifact_doc = json.loads(artifact_bytes)
    except (OSError, ValueError) as exc:
        raise RosterError(f"IRS EO BMF generation artifact.json cannot be read: {exc}") from exc
    _require(
        sha256(artifact_bytes).hexdigest() == generation["artifactSha256"]
        and (artifact_doc.get("logicalId") or artifact_doc.get("logical_id")) == generation["logicalId"],
        "IRS EO BMF generation artifact.json differs from its pinned artifactSha256 or logicalId",
    )
    directory_sha256 = pin.get("directorySha256")
    determination = pin.get("recordCountDetermination")
    _require(_is_hex_sha256(directory_sha256, prefix="sha256:"), "IRS EO BMF pin lacks a valid directorySha256")
    _require(isinstance(determination, str), "IRS EO BMF pin lacks a recordCountDetermination")
    try:
        originals = {name: pinned.read_bytes() for name, pinned in files.items()}
    except ValueError as exc:
        raise RosterError(str(exc)) from exc
    pinned_regions = pin.get("regions") or {}
    _require(tuple(pinned_regions) == EXPECTED_REGIONS,
             f"Incomplete IRS EO BMF snapshot: pinned regions {sorted(pinned_regions)}; expected {list(EXPECTED_REGIONS)}")

    organizations = pq.read_table(io.BytesIO(originals[ORGANIZATIONS]), columns=list(_COLUMNS))  # noqa: F841 (DuckDB reads it)
    region_files = pq.read_table(io.BytesIO(originals[REGION_FILES]))  # noqa: F841
    _require(
        {"directory_sha256", "record_count_determination"} <= set(region_files.column_names),
        "IRS EO BMF region inventory lacks directory_sha256 or record_count_determination",
    )
    with duckdb.connect() as con:
        inventory = con.execute(
            "SELECT source_region, records, source_sha256, CAST(snapshot_date AS VARCHAR), snapshot_record_count, "
            "declared_record_count, directory_sha256, record_count_determination FROM region_files ORDER BY 1").fetchall()
        counted = dict(con.execute("SELECT source_region, count(*) FROM organizations GROUP BY 1").fetchall())
        total, distinct, malformed, dates, snapshot = con.execute(
            "SELECT count(*), count(DISTINCT ein), "
            "count(*) FILTER (WHERE NOT regexp_full_match(coalesce(ein, ''), '[0-9]{9}') OR trim(coalesce(name, '')) = '' "
            "                 OR subsection_code IS NULL OR exempt_status_code IS NULL), "
            "count(DISTINCT snapshot_date), CAST(min(snapshot_date) AS VARCHAR) FROM organizations").fetchone()
        table = con.execute(
            "SELECT ein, name AS organization_name, subsection_code, "
            "NULLIF(TRY_CAST(substr(ruling_month, 1, 4) AS BIGINT), 0) AS ruling_year, city, state, zip_code, ntee_code, "
            "exempt_status_code AS exempt_status, NULLIF(group_exemption_number, '0000') AS group_exemption_number, "
            "affiliation_code, snapshot_date, "
            "source_url || '#L' || CAST(source_row_number AS VARCHAR) AS source_locator "
            "FROM organizations ORDER BY ein").to_arrow_table()
    _require([row[0] for row in inventory] == list(EXPECTED_REGIONS),
             f"Incomplete IRS EO BMF snapshot: inventory lists {[row[0] for row in inventory]}")
    for name, records, digest, *_ in inventory:
        _require(records > 0 and counted.get(name) == records,
                 f"Incomplete IRS EO BMF snapshot: {name} holds {counted.get(name, 0)} of {records} inventoried records")
        _require((pinned_regions[name]["records"], pinned_regions[name]["sourceSha256"]) == (records, digest),
                 f"IRS EO BMF region {name} differs from its pinned count or file digest")
    _require(set(counted) == set(EXPECTED_REGIONS), f"IRS EO BMF rows cite unexpected regions {sorted(counted)}")
    _require(total == distinct and malformed == 0, "IRS EO BMF snapshot repeats an EIN or holds a malformed record")
    _require(dates == 1 and snapshot == pin["snapshotDate"] and all(row[3] == snapshot for row in inventory),
             "IRS EO BMF snapshot does not carry exactly its pinned snapshot date")
    _require(total == pin["snapshotRecordCount"] == sum(row[1] for row in inventory)
             and all(row[4] == total and row[5] == pin["declaredRecordCount"] for row in inventory),
             "IRS EO BMF record total differs from its pinned and inventoried counts")
    _require(all(row[6] == directory_sha256 and row[7] == determination for row in inventory),
             "IRS EO BMF inventory directory_sha256 or record_count_determination differs from the pin")
    region_sha256s = {row[0]: row[2] for row in inventory}
    _require(
        total == pin["declaredRecordCount"]
        or _is_reviewed_count_mismatch(
            directory_sha256, pin["declaredRecordCount"], total, region_sha256s, determination
        ),
        "IRS EO BMF record total differs from the declared count without a reviewed allowlisted exception",
    )
    return Roster(pin, files, originals, table)


def write_pin(selection: Mapping[str, Any], path: Path = PIN_PATH, *, root: str = DEFAULT_ROOT) -> Path:
    """Pin the snapshot a spicy-regs `irs-eo-bmf` selection names, after loading it through the same checks."""
    _require(selection.get("format") == SELECTION_FORMAT, "Unsupported IRS EO BMF selection")
    regions = selection["regions"]
    pin = {
        "root": root,
        "ticket": "ss-c56x",
        "family": selection["family"],
        "snapshotDate": selection["snapshot_date"],
        "declaredRecordCount": selection["declared_record_count"],
        "snapshotRecordCount": selection["snapshot_record_count"],
        "recordCountDetermination": selection["record_count_determination"],
        "directorySha256": selection["directory_sha256"],
        "generation": {"artifactSha256": selection["generation"]["artifact_sha256"],
                       "logicalId": selection["generation"]["logical_id"]},
        "regions": {name: {"sourceUrl": regions[name]["source_url"], "sourceSha256": regions[name]["source_sha256"],
                           "bytes": regions[name]["byte_size"], "records": regions[name]["records"]}
                    for name in sorted(regions)},
        "files": [{"name": name, "path": selection["tables"][table]["file"], "bytes": selection["tables"][table]["bytes"],
                   "sha256": selection["tables"][table]["sha256"],
                   "sourceUrl": "https://www.irs.gov/charities-non-profits/"
                                "exempt-organizations-business-master-file-extract-eo-bmf",
                   "fetchedAt": min(entry["observed_at"] for entry in regions.values())}
                  for name, table in _SELECTED_TABLES.items()],
    }
    load_roster(pin=pin, root=Path(selection["generation"]["directory"]))
    pending = path.with_name(path.name + ".pending")
    pending.write_text(json.dumps(pin, indent=2) + "\n")
    os.replace(pending, path)
    return path


def verify_release(data_dir: Path) -> dict[str, Any]:
    """Check a compiled release's roster table against the roster originals that release retained.

    Reads only the release: its manifest, `sources/` and `tables/`. An example-only table, a missing region
    or a count that differs from the retained inventory refuses.
    """
    import duckdb

    data_dir = Path(data_dir)
    manifest = json.loads((data_dir / "seed-manifest.json").read_bytes())
    sources = {src["system"]: src for src in manifest["sources"]}
    missing = sorted({ORGANIZATIONS, REGION_FILES} - set(sources))
    _require(not missing and not manifest.get("fixtureOnly"),
             "Example-only IRS roster: the release retains no IRS EO BMF snapshot (constructed fixture only)")
    for name in (ORGANIZATIONS, REGION_FILES):
        _require(sources[name]["provenance"] == PROVENANCE
                 and sha256((data_dir / sources[name]["path"]).read_bytes()).hexdigest() == sources[name]["sha256"],
                 f"Retained roster original {name} differs from the release manifest")
    digest = sources[ORGANIZATIONS]["sha256"]
    table = str(data_dir / f"tables/{ALIAS}.parquet")
    with duckdb.connect() as con:
        inventory = con.execute("SELECT source_region, records, source_url FROM read_parquet(?) ORDER BY 1",
                                [str(data_dir / sources[REGION_FILES]["path"])]).fetchall()
        real, examples, distinct, dates = con.execute(
            "SELECT count(*) FILTER (WHERE source_sha256 = ?), count(*) FILTER (WHERE source_sha256 <> ?), "
            "count(DISTINCT ein), count(DISTINCT snapshot_date) FROM read_parquet(?)", [digest, digest, table]).fetchone()
        by_file = dict(con.execute(
            "SELECT split_part(source_locator, '#', 1), count(*) FROM read_parquet(?) WHERE source_sha256 = ? GROUP BY 1",
            [table, digest]).fetchall())
        same = con.execute(
            "SELECT count(*) FROM read_parquet(?) AS t JOIN read_parquet(?) AS o ON o.ein = t.ein AND o.name = "
            "t.organization_name AND o.source_url || '#L' || CAST(o.source_row_number AS VARCHAR) = t.source_locator "
            "WHERE t.source_sha256 = ?", [table, str(data_dir / sources[ORGANIZATIONS]["path"]), digest]).fetchone()[0]
    _require([row[0] for row in inventory] == list(EXPECTED_REGIONS), "The release's retained inventory lacks a region")
    _require(by_file == {url: records for _, records, url in inventory},
             "The release's roster rows differ from its retained regional inventory")
    _require(real == same == sum(by_file.values()) and distinct == real + examples and dates == 1,
             "The release's roster table is not the retained snapshot with unique EINs")
    return {"snapshotRecords": real, "exampleRows": examples, "regions": {name: records for name, records, _ in inventory},
            "organizationsSha256": digest, "regionFilesSha256": sources[REGION_FILES]["sha256"]}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    pin = commands.add_parser("pin", help="Pin a verified spicy-regs irs-eo-bmf selection")
    pin.add_argument("--selection", required=True, type=Path)
    commands.add_parser("verify", help="Recheck the pinned roster")
    release = commands.add_parser("verify-release", help="Check a compiled release's roster table")
    release.add_argument("data_dir", type=Path)
    args = parser.parse_args(argv)
    if args.command == "verify-release":
        print(json.dumps(verify_release(args.data_dir), indent=2))
        return 0
    if args.command == "pin":
        print(write_pin(json.loads(args.selection.read_bytes())))
    roster = load_roster()
    print(json.dumps({"snapshotDate": roster.pin["snapshotDate"], "records": roster.table.num_rows,
                      "regions": {name: entry["records"] for name, entry in roster.pin["regions"].items()},
                      "files": {name: pinned.sha256 for name, pinned in roster.files.items()}}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
