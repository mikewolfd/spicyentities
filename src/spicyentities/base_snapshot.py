"""Frozen full L0/L1/L2/L3 + prior/* base snapshot contract for SpicyEntities.

Freezes an accepted DDK-verified release (e.g. ``seed-v68``) into a self-contained,
digest-pinned snapshot directory so incremental declarative connectors can run
via ``spicyentities.connector_engine`` while preserving:

- All 38 L0/L1/L2/L3 Parquet tables verified against ``catalog.lock.json``,
- ``prior/entity-judgements.parquet`` and ``prior/review-queue.parquet`` for
  ``guard:judgement-history-preserved`` and ``guard:settled-queue-rows-preserved``,
- ``provenance/seed-manifest.json`` and ``provenance/l1_holder_index.parquet``
  (strictly excluding ``source/irs-exempt-organizations-ref`` / ``irs_roster.ALIAS``
  so IRS EO BMF bulk roster rows never supply identifier provenance).
"""

from __future__ import annotations

import json
import os
import shutil
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import Any
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from ddk.catalog_delivery import load_catalog_artifacts

from spicyentities import irs_roster
from spicyentities._seed_data import _layer_definitions
from spicyentities.connector_spec import (
    is_hex64,
    is_safe_relative_path,
    stream_file_sha256_and_size,
)
from spicyentities.guards import DISCRIMINATED_SOURCES, SYSTEM_SOURCES
from spicyentities.ledger import LEDGER_PATH, head_path_for

BASE_SNAPSHOT_SCHEMA_VERSION = "spicyentities.base_snapshot.v1"
MANIFEST_FILENAME = "base_snapshot.manifest.json"
BASE_LAYERS: tuple[str, ...] = ("original", "source", "extracted", "linked")
EXCLUDED_HOLDER_ALIASES: tuple[str, ...] = (irs_roster.ALIAS,)

L1_HOLDER_INDEX_SCHEMA: pa.Schema = pa.schema([
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])


class BaseSnapshotError(ValueError):
    """Raised when a base snapshot fails creation or fail-closed verification."""


@dataclass(frozen=True, slots=True)
class LedgerHeadPin:
    """Pinned state of ``ledger/head.json`` at snapshot freeze time."""

    seq: int
    sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {"seq": self.seq, "sha256": self.sha256}


@dataclass(frozen=True, slots=True)
class PinnedFileEntry:
    """Digest, byte size, and Parquet row count for one pinned snapshot Parquet table."""

    path: str
    sha256: str
    bytes: int
    rows: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "sha256": self.sha256,
            "bytes": self.bytes,
            "rows": self.rows,
        }


@dataclass(frozen=True, slots=True)
class PriorJudgementsEntry:
    """Pinned comparand for ``guard:judgement-history-preserved``."""

    path: str
    sha256: str
    bytes: int
    rows: int
    accepted_lock_sha256: str
    accepted_version: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "sha256": self.sha256,
            "bytes": self.bytes,
            "rows": self.rows,
            "acceptedLockSha256": self.accepted_lock_sha256,
            "acceptedVersion": self.accepted_version,
        }


@dataclass(frozen=True, slots=True)
class L1HolderIndexEntry:
    """Pinned L1 identifier provenance holder index (excluding ``irs_roster.ALIAS``)."""

    path: str
    sha256: str
    bytes: int
    rows: int
    excluded_aliases: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "sha256": self.sha256,
            "bytes": self.bytes,
            "rows": self.rows,
            "excludedAliases": list(self.excluded_aliases),
        }


@dataclass(frozen=True, slots=True)
class PinnedJsonEntry:
    """Digest and byte size for a pinned JSON artifact (e.g. ``provenance/seed-manifest.json``)."""

    path: str
    sha256: str
    bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "sha256": self.sha256,
            "bytes": self.bytes,
        }


@dataclass(frozen=True, slots=True)
class BaseSnapshotManifest:
    """In-memory representation of ``base_snapshot.manifest.json`` (``spicyentities.base_snapshot.v1``)."""

    schema_version: str
    source_release_id: str
    lock_sha256: str
    catalog_sha256: str
    as_of: str
    created_at: str
    ledger_head: LedgerHeadPin
    tables: Mapping[str, PinnedFileEntry]
    prior_judgements: PriorJudgementsEntry
    prior_review_queue: PinnedFileEntry
    l1_holder_index: L1HolderIndexEntry
    seed_manifest: PinnedJsonEntry
    source_specs: tuple[Mapping[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "schemaVersion": self.schema_version,
            "sourceReleaseId": self.source_release_id,
            "lockSha256": self.lock_sha256,
            "catalogSha256": self.catalog_sha256,
            "asOf": self.as_of,
            "createdAt": self.created_at,
            "ledgerHead": self.ledger_head.to_dict(),
            "tables": {alias: entry.to_dict() for alias, entry in sorted(self.tables.items())},
            "priorJudgements": self.prior_judgements.to_dict(),
            "priorReviewQueue": self.prior_review_queue.to_dict(),
            "l1HolderIndex": self.l1_holder_index.to_dict(),
            "seedManifest": self.seed_manifest.to_dict(),
            "sourceSpecs": [dict(spec) for spec in self.source_specs],
        }


@dataclass(frozen=True, slots=True)
class VerifiedBaseSnapshot:
    """Fail-closed verified frozen base snapshot with read-only table paths."""

    snapshot_dir: Path
    manifest: BaseSnapshotManifest
    catalog_dir: Path
    tables: Mapping[str, Path]
    prior_judgements: Path
    prior_review_queue: Path
    l1_holder_index: Path
    seed_manifest: Path


def expected_base_table_aliases() -> tuple[str, ...]:
    """Return the sorted 38 L0/L1/L2/L3 dataset aliases required in every base snapshot."""
    aliases: list[str] = []
    layers = _layer_definitions()
    for layer in BASE_LAYERS:
        for table in layers[layer]["tables"]:
            aliases.append(f"{layer}/{table['alias']}")
    return tuple(sorted(aliases))


def _register_parquet_literal(con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path) -> None:
    """Register one Parquet file without triggering DuckDB glob expansion on metacharacters."""
    raw = str(parquet_path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(parquet_path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _safe_child_path(root: Path, rel_path: str, *, label: str) -> Path:
    if not is_safe_relative_path(rel_path):
        raise BaseSnapshotError(f"{label}: unsafe relative path {rel_path!r}")
    root_resolved = root.resolve(strict=True)
    current = root_resolved
    for part in rel_path.split("/"):
        current = current / part
        if current.is_symlink():
            raise BaseSnapshotError(f"{label}: symbolic link not permitted at {rel_path!r}")
    if not current.is_file():
        raise BaseSnapshotError(f"{label}: missing regular file at {rel_path!r}")
    resolved = current.resolve(strict=True)
    if not resolved.is_relative_to(root_resolved):
        raise BaseSnapshotError(f"{label}: path escapes snapshot directory: {rel_path!r}")
    return resolved


def _read_ledger_head(ledger_path: Path) -> LedgerHeadPin:
    head_file = head_path_for(ledger_path)
    if not head_file.is_file():
        raise BaseSnapshotError(f"Ledger head pin missing: {head_file}")
    try:
        doc = json.loads(head_file.read_bytes())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BaseSnapshotError(f"Failed to read ledger head pin {head_file}: {exc}") from exc
    if not isinstance(doc, Mapping):
        raise BaseSnapshotError(f"Ledger head pin {head_file} must be a JSON object")
    seq = doc.get("seq")
    head_sha = doc.get("sha256")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0 or not is_hex64(head_sha):
        raise BaseSnapshotError(f"Ledger head pin {head_file} is malformed: seq={seq!r}, sha256={head_sha!r}")
    return LedgerHeadPin(seq=seq, sha256=head_sha)


def _copy_and_pin_parquet(src: Path, dst: Path) -> PinnedFileEntry:
    """Copy a Parquet file to ``dst``, compute exact SHA-256/bytes/rows from ``dst``, and return its pin."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    hasher = sha256()
    total = 0
    with src.open("rb") as reader, dst.open("wb") as writer:
        while chunk := reader.read(1 << 20):
            hasher.update(chunk)
            total += len(chunk)
            writer.write(chunk)
        writer.flush()
        os.fsync(writer.fileno())
    num_rows = pq.read_metadata(dst).num_rows
    return PinnedFileEntry(path="", sha256=hasher.hexdigest(), bytes=total, rows=int(num_rows))


def _index_catalog_pins(
    catalog_doc: Mapping[str, Any],
    *,
    label: str,
) -> tuple[dict[str, Mapping[str, Any]], dict[str, Mapping[str, Any]]]:
    """Index lock-verified ``versions`` (by dataset alias) and ``representations`` (by version id)."""
    versions_by_alias: dict[str, Mapping[str, Any]] = {}
    for ver in catalog_doc.get("versions", ()):
        if not isinstance(ver, Mapping):
            continue
        ds_alias = ver.get("dataset")
        if isinstance(ds_alias, str):
            if ds_alias in versions_by_alias:
                raise BaseSnapshotError(f"{label} pins multiple versions for dataset {ds_alias!r}")
            versions_by_alias[ds_alias] = ver
    reps_by_version: dict[str, Mapping[str, Any]] = {
        rep["version"]: rep
        for rep in catalog_doc.get("representations", ())
        if isinstance(rep, Mapping) and isinstance(rep.get("version"), str)
    }
    return versions_by_alias, reps_by_version


def _verify_entry_against_catalog_pins(
    alias: str,
    entry: PinnedFileEntry,
    *,
    versions_by_alias: Mapping[str, Mapping[str, Any]],
    reps_by_version: Mapping[str, Mapping[str, Any]],
    catalog_label: str,
) -> Mapping[str, Any]:
    """Verify a Parquet table pin against lock-verified ``catalog.ddk.json`` versions & representations."""
    ver = versions_by_alias.get(alias)
    if ver is None:
        raise BaseSnapshotError(f"{catalog_label} does not pin version for required table {alias!r}")
    pinned_sha = ver.get("reference", {}).get("value", {}).get("sha256")
    if pinned_sha != entry.sha256:
        raise BaseSnapshotError(
            f"Table {alias!r} SHA-256 ({entry.sha256}) differs from catalog lock pin ({pinned_sha})"
        )
    rep = reps_by_version.get(ver["id"])
    if rep is not None:
        if rep.get("byteSize") is not None and int(rep["byteSize"]) != entry.bytes:
            raise BaseSnapshotError(
                f"Table {alias!r} byte size ({entry.bytes}) differs from catalog pin ({rep['byteSize']})"
            )
        if rep.get("rowCount") is not None and int(rep["rowCount"]) != entry.rows:
            raise BaseSnapshotError(
                f"Table {alias!r} row count ({entry.rows}) differs from catalog pin ({rep['rowCount']})"
            )
    return ver


def _build_l1_holder_index(
    table_paths: Mapping[str, Path],
    output_path: Path,
    *,
    valid_source_shas: frozenset[str] | None = None,
    irs_roster_source_shas: frozenset[str] = frozenset(),
) -> L1HolderIndexEntry:
    """Build ``provenance/l1_holder_index.parquet`` via DuckDB across L1 ``source/*`` tables.

    Strictly excludes bulk IRS EO BMF roster rows from ``source/irs-exempt-organizations-ref``
    (keeping only non-bulk constructed rows with ``snapshot_date IS NULL`` and non-IRS-roster
    ``source_sha256``), mirroring ``build.py:1790-1820, 2116-2141``.
    """
    readers: dict[tuple[str, str], list[str]] = defaultdict(list)
    for system, sources_of_system in sorted(SYSTEM_SOURCES.items()):
        for target, col_name, _ in sources_of_system:
            readers[(target, col_name)].append(system)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:", config={"threads": 2})
    try:
        con.register(
            "forbidden_irs_shas",
            pa.table({"sha256": pa.array(sorted(irs_roster_source_shas), type=pa.string())}),
        )
        selects: list[str] = []
        registered_views: dict[str, str] = {}
        view_counter = 0

        for (target, col_name), systems in sorted(readers.items()):
            alias = f"source/{target}"
            src_path = table_paths.get(alias)
            if src_path is None:
                raise BaseSnapshotError(f"Missing L1 table {alias!r} needed to build l1_holder_index")
            if alias not in registered_views:
                view_name = f"src_t_{view_counter}"
                view_counter += 1
                _register_parquet_literal(con, view_name, src_path)
                registered_views[alias] = view_name
            view_name = registered_views[alias]
            col_ident = '"' + col_name.replace('"', '""') + '"'
            if alias in EXCLUDED_HOLDER_ALIASES:
                # CRITICAL (ss-c56x): exclude ALL bulk IRS EO BMF roster rows (snapshot_date IS NOT NULL
                # or IRS-roster source_sha256); retain only constructed non-roster example rows so
                # linked/entity-identifiers achieves 100% L1 provenance coverage without leaking bulk rows.
                for system in sorted(set(systems)):
                    selects.append(
                        f"SELECT {_sql_quote(system)} AS source_system, "
                        f"CAST({col_ident} AS VARCHAR) AS source_identifier, "
                        f"CAST(source_sha256 AS VARCHAR) AS source_sha256 "
                        f"FROM {view_name} "
                        f"WHERE {col_ident} IS NOT NULL "
                        f"AND source_sha256 IS NOT NULL "
                        f"AND snapshot_date IS NULL "
                        f"AND source_sha256 NOT IN (SELECT sha256 FROM forbidden_irs_shas)"
                    )
                continue
            discriminator = DISCRIMINATED_SOURCES.get(target)
            if discriminator is not None:
                disc_ident = '"' + discriminator.replace('"', '""') + '"'
                in_list = ", ".join(_sql_quote(s) for s in sorted(set(systems)))
                selects.append(
                    f"SELECT CAST({disc_ident} AS VARCHAR) AS source_system, "
                    f"CAST({col_ident} AS VARCHAR) AS source_identifier, "
                    f"CAST(source_sha256 AS VARCHAR) AS source_sha256 "
                    f"FROM {view_name} "
                    f"WHERE {col_ident} IS NOT NULL "
                    f"AND source_sha256 IS NOT NULL "
                    f"AND {disc_ident} IN ({in_list})"
                )
            else:
                for system in sorted(set(systems)):
                    selects.append(
                        f"SELECT {_sql_quote(system)} AS source_system, "
                        f"CAST({col_ident} AS VARCHAR) AS source_identifier, "
                        f"CAST(source_sha256 AS VARCHAR) AS source_sha256 "
                        f"FROM {view_name} "
                        f"WHERE {col_ident} IS NOT NULL "
                        f"AND source_sha256 IS NOT NULL"
                    )

        if not selects:
            table = L1_HOLDER_INDEX_SCHEMA.empty_table()
        else:
            union_sql = "\nUNION\n".join(selects)
            where_clauses: list[str] = [
                "u.source_sha256 NOT IN (SELECT sha256 FROM forbidden_irs_shas)"
            ]
            if valid_source_shas:
                valid_tbl = pa.table({"sha256": pa.array(sorted(valid_source_shas), type=pa.string())})
                con.register("valid_source_shas", valid_tbl)
                where_clauses.append("u.source_sha256 IN (SELECT sha256 FROM valid_source_shas)")
            where_sql = f"WHERE {' AND '.join(where_clauses)}"
            raw_table = con.execute(
                f"""
                SELECT DISTINCT
                    u.source_system,
                    u.source_identifier,
                    u.source_sha256
                FROM ({union_sql}) AS u
                {where_sql}
                ORDER BY u.source_system, u.source_identifier, u.source_sha256
                """
            ).to_arrow_table()
            table = raw_table.cast(L1_HOLDER_INDEX_SCHEMA)

        if irs_roster_source_shas and table.num_rows > 0:
            con.register("holder_out", table)
            bad = con.execute(
                "SELECT COUNT(*) FROM holder_out WHERE source_sha256 IN (SELECT sha256 FROM forbidden_irs_shas)"
            ).fetchone()[0]
            if bad:
                raise BaseSnapshotError(
                    f"IRS EO BMF source digest leaked into l1_holder_index ({bad} row(s))"
                )

        # Assert 100% L1 provenance coverage of linked/entity-identifiers (mirroring build.py:2135-2138).
        ids_path = table_paths.get("linked/entity-identifiers")
        if ids_path is not None:
            _register_parquet_literal(con, "linked_ids", ids_path)
            con.register("holder_check", table)
            uncovered = con.execute(
                """
                SELECT ei.source_system, ei.source_identifier
                FROM linked_ids AS ei
                LEFT JOIN (
                    SELECT DISTINCT source_system, source_identifier FROM holder_check
                ) AS h
                  ON h.source_system = ei.source_system
                 AND h.source_identifier = ei.source_identifier
                WHERE h.source_identifier IS NULL
                ORDER BY ei.source_system, ei.source_identifier
                LIMIT 5
                """
            ).fetchall()
            if uncovered:
                sample = ", ".join(f"{s}:{i}" for s, i in uncovered)
                raise BaseSnapshotError(
                    f"l1_holder_index does not cover all linked/entity-identifiers (e.g. {sample})"
                )
    finally:
        con.close()

    pq.write_table(table, output_path, compression="zstd", row_group_size=65_536)
    with output_path.open("rb") as handle:
        os.fsync(handle.fileno())
    file_sha, file_bytes = stream_file_sha256_and_size(output_path)
    return L1HolderIndexEntry(
        path="provenance/l1_holder_index.parquet",
        sha256=file_sha,
        bytes=file_bytes,
        rows=int(table.num_rows),
        excluded_aliases=EXCLUDED_HOLDER_ALIASES,
    )


def _infer_as_of(data_dir: Path, explicit_as_of: str | None) -> str:
    if explicit_as_of is not None:
        return explicit_as_of
    er_path = data_dir / "tables/answers/entity-resolution.parquet"
    if er_path.is_file():
        con = duckdb.connect(":memory:", config={"threads": 1})
        try:
            _register_parquet_literal(con, "er", er_path)
            row = con.execute("SELECT CAST(MAX(as_of) AS VARCHAR) FROM er").fetchone()
            if row and row[0]:
                return str(row[0])
        finally:
            con.close()
    from spicyentities.build import SEED_PARAMETERS

    return str(SEED_PARAMETERS["as_of"])


def freeze_base_snapshot(
    *,
    catalog_dir: Path,
    data_dir: Path,
    output_dir: Path,
    ledger_path: Path | None = None,
    expected_lock_sha256: str | None = None,
    as_of: str | None = None,
    created_at: str | None = None,
    overwrite: bool = False,
) -> BaseSnapshotManifest:
    """Freeze a DDK-verified release into an immutable, digest-pinned base snapshot directory.

    Verifies ``catalog_dir/catalog.lock.json`` via ``ddk.catalog_delivery.load_catalog_artifacts``,
    verifies all 38 L0/L1/L2/L3 Parquet tables against the catalog lock's pinned digests and row
    counts, copies ``linked/entity-judgements.parquet`` and ``linked/review-queue.parquet`` into
    ``prior/`` as the accepted release's history comparands, builds
    ``provenance/l1_holder_index.parquet`` via DuckDB excluding ``irs_roster.ALIAS``, and writes
    ``base_snapshot.manifest.json`` atomically.
    """
    if not isinstance(overwrite, bool):
        raise BaseSnapshotError(f"freeze_base_snapshot: overwrite must be bool, got {type(overwrite).__name__}")
    catalog_dir = Path(catalog_dir)
    data_dir = Path(data_dir)
    output_dir = Path(output_dir)
    resolved_ledger = LEDGER_PATH if ledger_path is None else Path(ledger_path)

    if output_dir.exists() or output_dir.is_symlink():
        if not overwrite:
            raise FileExistsError(
                f"Base snapshot output directory already exists (pass overwrite=True to replace): {output_dir}"
            )
        if output_dir.is_symlink() or output_dir.is_file():
            raise BaseSnapshotError(f"Refusing to overwrite non-directory path: {output_dir}")

    # 1. Fail-closed verification of the source DDK catalog lock & artifacts.
    try:
        artifacts = load_catalog_artifacts(
            catalog_dir,
            expected_lock_sha256=expected_lock_sha256,
            audience="local",
        )
    except Exception as exc:
        raise BaseSnapshotError(f"Catalog verification failed for {catalog_dir}: {exc}") from exc

    lock_sha256 = artifacts.lock_sha256
    catalog_bytes = artifacts.artifacts["catalog.ddk.json"]
    catalog_sha256 = sha256(catalog_bytes).hexdigest()
    catalog_doc = artifacts.catalog

    # Index pinned versions & representations from catalog.ddk.json.
    versions_by_alias, reps_by_version = _index_catalog_pins(catalog_doc, label=f"Catalog {catalog_dir}")

    # 2. Read and validate data_dir/seed-manifest.json.
    seed_manifest_src = data_dir / "seed-manifest.json"
    if not seed_manifest_src.is_file():
        raise BaseSnapshotError(f"Missing seed-manifest.json in {data_dir}")
    seed_manifest_bytes = seed_manifest_src.read_bytes()
    try:
        seed_manifest_doc = json.loads(seed_manifest_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BaseSnapshotError(f"Malformed seed-manifest.json in {data_dir}: {exc}") from exc
    if not isinstance(seed_manifest_doc, Mapping):
        raise BaseSnapshotError("seed-manifest.json must be a JSON object")
    source_release_id = seed_manifest_doc.get("releaseId")
    if not isinstance(source_release_id, str) or not source_release_id.strip():
        raise BaseSnapshotError("seed-manifest.json is missing a valid releaseId")
    raw_sources = seed_manifest_doc.get("sources")
    if not isinstance(raw_sources, list):
        raise BaseSnapshotError("seed-manifest.json is missing a 'sources' list")
    source_specs: list[dict[str, Any]] = []
    valid_source_shas: set[str] = set()
    irs_roster_source_shas: set[str] = set()
    for src in raw_sources:
        if not isinstance(src, Mapping):
            raise BaseSnapshotError("seed-manifest.json 'sources' entry must be a JSON object")
        s_sha = src.get("sha256")
        if not is_hex64(s_sha):
            raise BaseSnapshotError(f"seed-manifest.json source {src.get('system')!r} lacks valid 64-hex sha256")
        valid_source_shas.add(s_sha)
        if src.get("system") in (irs_roster.ORGANIZATIONS, irs_roster.REGION_FILES) or (
            src.get("provenance") == irs_roster.PROVENANCE
        ):
            irs_roster_source_shas.add(s_sha)
        source_specs.append(dict(src))

    # 3. Read ledger head pin.
    ledger_head = _read_ledger_head(resolved_ledger)
    resolved_as_of = _infer_as_of(data_dir, as_of)
    resolved_created_at = created_at or datetime.now(UTC).isoformat().replace("+00:00", "Z")

    # 4. Stage snapshot into a temporary sibling directory for atomic publication.
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage_dir = output_dir.parent / f".{output_dir.name}.{uuid4().hex[:10]}.tmp"
    stage_dir.mkdir(parents=True)
    try:
        # 4a. Copy full verified catalog artifact set into snapshot/catalog/ so load_catalog_artifacts succeeds.
        stage_catalog_dir = stage_dir / "catalog"
        stage_catalog_dir.mkdir(parents=True, exist_ok=True)
        for rel_name, body in sorted(artifacts.artifacts.items()):
            if not is_safe_relative_path(rel_name):
                raise BaseSnapshotError(f"Unsafe catalog artifact path: {rel_name!r}")
            dst = stage_catalog_dir / rel_name
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(body)
            with dst.open("rb") as handle:
                os.fsync(handle.fileno())

        # 4b. Copy and verify all 38 L0/L1/L2/L3 Parquet tables.
        required_aliases = expected_base_table_aliases()
        pinned_tables: dict[str, PinnedFileEntry] = {}
        staged_table_paths: dict[str, Path] = {}
        for alias in required_aliases:
            src_pq = data_dir / "tables" / f"{alias}.parquet"
            if not src_pq.is_file():
                raise BaseSnapshotError(f"Missing required base table {alias!r} at {src_pq}")
            rel_table_path = f"tables/{alias}.parquet"
            dst_pq = stage_dir / rel_table_path
            copied = _copy_and_pin_parquet(src_pq, dst_pq)
            entry = PinnedFileEntry(
                path=rel_table_path,
                sha256=copied.sha256,
                bytes=copied.bytes,
                rows=copied.rows,
            )
            # Cross-check against DDK catalog.ddk.json version/representation pins!
            _verify_entry_against_catalog_pins(
                alias,
                entry,
                versions_by_alias=versions_by_alias,
                reps_by_version=reps_by_version,
                catalog_label=f"Catalog {catalog_dir}",
            )
            pinned_tables[alias] = entry
            staged_table_paths[alias] = dst_pq

        # 4c. Copy accepted release's linked/entity-judgements & linked/review-queue into prior/
        #     (matching build.py:_accepted_history so history/settlement guards protect this frozen release).
        prior_judgements_dst = stage_dir / "prior/entity-judgements.parquet"
        prior_judgements_copy = _copy_and_pin_parquet(
            staged_table_paths["linked/entity-judgements"],
            prior_judgements_dst,
        )
        judgements_ver = versions_by_alias["linked/entity-judgements"]["id"]
        prior_judgements_entry = PriorJudgementsEntry(
            path="prior/entity-judgements.parquet",
            sha256=prior_judgements_copy.sha256,
            bytes=prior_judgements_copy.bytes,
            rows=prior_judgements_copy.rows,
            accepted_lock_sha256=lock_sha256,
            accepted_version=str(judgements_ver),
        )

        prior_queue_dst = stage_dir / "prior/review-queue.parquet"
        prior_queue_copy = _copy_and_pin_parquet(
            staged_table_paths["linked/review-queue"],
            prior_queue_dst,
        )
        prior_queue_entry = PinnedFileEntry(
            path="prior/review-queue.parquet",
            sha256=prior_queue_copy.sha256,
            bytes=prior_queue_copy.bytes,
            rows=prior_queue_copy.rows,
        )

        # 4d. Copy provenance/seed-manifest.json and build provenance/l1_holder_index.parquet.
        prov_dir = stage_dir / "provenance"
        prov_dir.mkdir(parents=True, exist_ok=True)
        staged_seed_manifest = prov_dir / "seed-manifest.json"
        staged_seed_manifest.write_bytes(seed_manifest_bytes)
        with staged_seed_manifest.open("rb") as handle:
            os.fsync(handle.fileno())
        seed_manifest_entry = PinnedJsonEntry(
            path="provenance/seed-manifest.json",
            sha256=sha256(seed_manifest_bytes).hexdigest(),
            bytes=len(seed_manifest_bytes),
        )

        l1_holder_entry = _build_l1_holder_index(
            staged_table_paths,
            prov_dir / "l1_holder_index.parquet",
            valid_source_shas=frozenset(valid_source_shas),
            irs_roster_source_shas=frozenset(irs_roster_source_shas),
        )

        # 4e. Write base_snapshot.manifest.json atomically.
        manifest = BaseSnapshotManifest(
            schema_version=BASE_SNAPSHOT_SCHEMA_VERSION,
            source_release_id=source_release_id,
            lock_sha256=lock_sha256,
            catalog_sha256=catalog_sha256,
            as_of=resolved_as_of,
            created_at=resolved_created_at,
            ledger_head=ledger_head,
            tables=MappingProxyType(pinned_tables),
            prior_judgements=prior_judgements_entry,
            prior_review_queue=prior_queue_entry,
            l1_holder_index=l1_holder_entry,
            seed_manifest=seed_manifest_entry,
            source_specs=tuple(MappingProxyType(dict(s)) for s in source_specs),
        )
        manifest_bytes = (json.dumps(manifest.to_dict(), indent=2, sort_keys=True) + "\n").encode("utf-8")
        manifest_file = stage_dir / MANIFEST_FILENAME
        manifest_file.write_bytes(manifest_bytes)
        with manifest_file.open("rb") as handle:
            os.fsync(handle.fileno())

        # 4f. Commit staged snapshot directory into output_dir.
        if output_dir.exists():
            backup_dir = output_dir.parent / f".{output_dir.name}.old.{uuid4().hex[:8]}"
            os.replace(output_dir, backup_dir)
            try:
                os.replace(stage_dir, output_dir)
            except BaseException:
                os.replace(backup_dir, output_dir)
                raise
            shutil.rmtree(backup_dir, ignore_errors=True)
        else:
            os.replace(stage_dir, output_dir)
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise

    return manifest


def _parse_pinned_file_entry(raw: Any, *, label: str) -> PinnedFileEntry:
    if not isinstance(raw, Mapping):
        raise BaseSnapshotError(f"{label}: expected JSON object")
    path = raw.get("path")
    if not is_safe_relative_path(path):
        raise BaseSnapshotError(f"{label}: unsafe relative path {path!r}")
    digest = raw.get("sha256")
    byte_size = raw.get("bytes")
    rows = raw.get("rows")
    if (
        not is_hex64(digest)
        or not isinstance(byte_size, int)
        or isinstance(byte_size, bool)
        or byte_size < 0
        or not isinstance(rows, int)
        or isinstance(rows, bool)
        or rows < 0
    ):
        raise BaseSnapshotError(f"{label}: malformed file pin entry {raw!r}")
    return PinnedFileEntry(path=path, sha256=digest, bytes=byte_size, rows=rows)


def _verify_pinned_parquet(snapshot_dir: Path, entry: PinnedFileEntry, *, label: str) -> Path:
    path = _safe_child_path(snapshot_dir, entry.path, label=label)
    actual_sha, actual_bytes = stream_file_sha256_and_size(path)
    if actual_bytes != entry.bytes:
        raise BaseSnapshotError(
            f"{label}: byte size mismatch for {entry.path} (expected {entry.bytes}, got {actual_bytes})"
        )
    if actual_sha != entry.sha256:
        raise BaseSnapshotError(
            f"{label}: SHA-256 mismatch for {entry.path} (expected {entry.sha256}, got {actual_sha})"
        )
    try:
        actual_rows = pq.read_metadata(path).num_rows
    except Exception as exc:
        raise BaseSnapshotError(f"{label}: unreadable Parquet file {entry.path}: {exc}") from exc
    if actual_rows != entry.rows:
        raise BaseSnapshotError(
            f"{label}: row count mismatch for {entry.path} (expected {entry.rows}, got {actual_rows})"
        )
    return path


def load_base_snapshot(
    snapshot_dir: Path,
    *,
    expected_lock_sha256: str | None = None,
) -> VerifiedBaseSnapshot:
    """Load and fail-closed verify every pinned file of a frozen base snapshot.

    Verifies:
    - ``base_snapshot.manifest.json`` schema version and field integrity,
    - ``catalog/`` lock & companion artifacts via ``ddk.catalog_delivery.load_catalog_artifacts``,
    - exact SHA-256, byte size, and Parquet row count for all 38 L0/L1/L2/L3 tables,
    - exact SHA-256, byte size, and Parquet row count for ``prior/entity-judgements.parquet``,
      ``prior/review-queue.parquet``, and ``provenance/l1_holder_index.parquet``,
    - ``irs_roster.ALIAS`` exclusion in ``l1HolderIndex.excludedAliases`` and schema of
      ``l1_holder_index.parquet``,
    - exact SHA-256 and byte size of ``provenance/seed-manifest.json``.
    """
    snapshot_dir = Path(snapshot_dir)
    if not snapshot_dir.exists() or not snapshot_dir.is_dir():
        raise BaseSnapshotError(f"Base snapshot directory does not exist: {snapshot_dir}")
    snapshot_root = snapshot_dir.resolve(strict=True)

    manifest_path = _safe_child_path(snapshot_root, MANIFEST_FILENAME, label="manifest")
    try:
        doc = json.loads(manifest_path.read_bytes())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BaseSnapshotError(f"Malformed {MANIFEST_FILENAME}: {exc}") from exc
    if not isinstance(doc, Mapping):
        raise BaseSnapshotError(f"{MANIFEST_FILENAME} must be a JSON object")

    schema_version = doc.get("schemaVersion")
    if schema_version != BASE_SNAPSHOT_SCHEMA_VERSION:
        raise BaseSnapshotError(
            f"Unsupported base snapshot schemaVersion {schema_version!r}; "
            f"expected {BASE_SNAPSHOT_SCHEMA_VERSION!r}"
        )

    source_release_id = doc.get("sourceReleaseId")
    lock_sha256 = doc.get("lockSha256")
    catalog_sha256 = doc.get("catalogSha256")
    as_of = doc.get("asOf")
    created_at = doc.get("createdAt")
    if not isinstance(source_release_id, str) or not source_release_id.strip():
        raise BaseSnapshotError("Manifest missing valid sourceReleaseId")
    if not is_hex64(lock_sha256) or not is_hex64(catalog_sha256):
        raise BaseSnapshotError("Manifest missing valid 64-hex lockSha256 or catalogSha256")
    if expected_lock_sha256 is not None and lock_sha256 != expected_lock_sha256:
        raise BaseSnapshotError(
            f"Base snapshot lockSha256 ({lock_sha256}) differs from expected_lock_sha256 ({expected_lock_sha256})"
        )
    if not isinstance(as_of, str) or not as_of.strip():
        raise BaseSnapshotError("Manifest missing valid asOf")
    if not isinstance(created_at, str) or not created_at.strip():
        raise BaseSnapshotError("Manifest missing valid createdAt")

    raw_ledger_head = doc.get("ledgerHead")
    if not isinstance(raw_ledger_head, Mapping):
        raise BaseSnapshotError("Manifest missing ledgerHead object")
    lh_seq = raw_ledger_head.get("seq")
    lh_sha = raw_ledger_head.get("sha256")
    if not isinstance(lh_seq, int) or isinstance(lh_seq, bool) or lh_seq < 0 or not is_hex64(lh_sha):
        raise BaseSnapshotError(f"Manifest ledgerHead is malformed: {raw_ledger_head!r}")
    ledger_head = LedgerHeadPin(seq=lh_seq, sha256=lh_sha)

    # Verify catalog/ via DDK lock verifier AND pin check against manifest lockSha256 / catalogSha256.
    catalog_dir = snapshot_root / "catalog"
    if catalog_dir.is_symlink() or not catalog_dir.is_dir():
        raise BaseSnapshotError(f"Base snapshot missing catalog directory: {catalog_dir}")
    try:
        artifacts = load_catalog_artifacts(
            catalog_dir,
            expected_lock_sha256=lock_sha256,
            audience="local",
        )
    except Exception as exc:
        raise BaseSnapshotError(f"Snapshot catalog lock verification failed: {exc}") from exc
    actual_catalog_sha = sha256(artifacts.artifacts["catalog.ddk.json"]).hexdigest()
    if actual_catalog_sha != catalog_sha256:
        raise BaseSnapshotError(
            f"Snapshot catalog.ddk.json SHA-256 ({actual_catalog_sha}) differs from manifest ({catalog_sha256})"
        )
    versions_by_alias, reps_by_version = _index_catalog_pins(
        artifacts.catalog,
        label=f"Snapshot catalog {catalog_dir}",
    )

    # Verify all 38 required L0/L1/L2/L3 tables against BOTH manifest AND lock-verified catalog pins (P0-2).
    raw_tables = doc.get("tables")
    if not isinstance(raw_tables, Mapping):
        raise BaseSnapshotError("Manifest missing 'tables' mapping")
    expected_aliases = set(expected_base_table_aliases())
    actual_aliases = set(raw_tables.keys())
    if actual_aliases != expected_aliases:
        missing = sorted(expected_aliases - actual_aliases)
        extra = sorted(actual_aliases - expected_aliases)
        raise BaseSnapshotError(
            f"Base snapshot table set mismatch (missing={missing}, extra={extra})"
        )
    pinned_tables: dict[str, PinnedFileEntry] = {}
    verified_table_paths: dict[str, Path] = {}
    for alias in sorted(expected_aliases):
        entry = _parse_pinned_file_entry(raw_tables[alias], label=f"tables[{alias}]")
        verified_table_paths[alias] = _verify_pinned_parquet(snapshot_root, entry, label=f"tables[{alias}]")
        _verify_entry_against_catalog_pins(
            alias,
            entry,
            versions_by_alias=versions_by_alias,
            reps_by_version=reps_by_version,
            catalog_label=f"Snapshot catalog {catalog_dir}",
        )
        pinned_tables[alias] = entry

    # Verify prior/entity-judgements.parquet and prior/review-queue.parquet against lock-verified tables (P0-2).
    raw_pj = doc.get("priorJudgements")
    if not isinstance(raw_pj, Mapping):
        raise BaseSnapshotError("Manifest missing priorJudgements")
    pj_base = _parse_pinned_file_entry(raw_pj, label="priorJudgements")
    acc_lock = raw_pj.get("acceptedLockSha256")
    acc_ver = raw_pj.get("acceptedVersion")
    if not is_hex64(acc_lock) or not isinstance(acc_ver, str) or not acc_ver.strip():
        raise BaseSnapshotError("Manifest priorJudgements missing valid acceptedLockSha256 or acceptedVersion")
    expected_jdg_pin = pinned_tables["linked/entity-judgements"]
    expected_jdg_ver = versions_by_alias["linked/entity-judgements"]["id"]
    if acc_lock != lock_sha256 or acc_ver != expected_jdg_ver:
        raise BaseSnapshotError(
            f"priorJudgements lock/version ({acc_lock}, {acc_ver!r}) disagrees with catalog lock "
            f"({lock_sha256}, {expected_jdg_ver!r})"
        )
    if (
        pj_base.sha256 != expected_jdg_pin.sha256
        or pj_base.bytes != expected_jdg_pin.bytes
        or pj_base.rows != expected_jdg_pin.rows
    ):
        raise BaseSnapshotError(
            "priorJudgements file pin disagrees with lock-verified linked/entity-judgements"
        )
    prior_judgements_entry = PriorJudgementsEntry(
        path=pj_base.path,
        sha256=pj_base.sha256,
        bytes=pj_base.bytes,
        rows=pj_base.rows,
        accepted_lock_sha256=acc_lock,
        accepted_version=acc_ver,
    )
    prior_judgements_path = _verify_pinned_parquet(snapshot_root, pj_base, label="priorJudgements")

    prior_queue_entry = _parse_pinned_file_entry(doc.get("priorReviewQueue"), label="priorReviewQueue")
    expected_rq_pin = pinned_tables["linked/review-queue"]
    if (
        prior_queue_entry.sha256 != expected_rq_pin.sha256
        or prior_queue_entry.bytes != expected_rq_pin.bytes
        or prior_queue_entry.rows != expected_rq_pin.rows
    ):
        raise BaseSnapshotError(
            "priorReviewQueue file pin disagrees with lock-verified linked/review-queue"
        )
    prior_queue_path = _verify_pinned_parquet(snapshot_root, prior_queue_entry, label="priorReviewQueue")

    # Verify provenance/l1_holder_index.parquet and irs_roster.ALIAS exclusion.
    raw_holder = doc.get("l1HolderIndex")
    if not isinstance(raw_holder, Mapping):
        raise BaseSnapshotError("Manifest missing l1HolderIndex")
    holder_base = _parse_pinned_file_entry(raw_holder, label="l1HolderIndex")
    raw_excluded = raw_holder.get("excludedAliases")
    if not isinstance(raw_excluded, list) or not all(isinstance(a, str) for a in raw_excluded):
        raise BaseSnapshotError("Manifest l1HolderIndex.excludedAliases must be a list of strings")
    if irs_roster.ALIAS not in raw_excluded:
        raise BaseSnapshotError(
            f"Manifest l1HolderIndex.excludedAliases must exclude {irs_roster.ALIAS!r}"
        )
    l1_holder_path = _verify_pinned_parquet(snapshot_root, holder_base, label="l1HolderIndex")
    holder_schema = pq.read_schema(l1_holder_path)
    if holder_schema.names != L1_HOLDER_INDEX_SCHEMA.names:
        raise BaseSnapshotError(
            f"l1_holder_index.parquet columns {holder_schema.names!r} differ from expected "
            f"{L1_HOLDER_INDEX_SCHEMA.names!r}"
        )
    l1_holder_entry = L1HolderIndexEntry(
        path=holder_base.path,
        sha256=holder_base.sha256,
        bytes=holder_base.bytes,
        rows=holder_base.rows,
        excluded_aliases=tuple(raw_excluded),
    )

    # Verify provenance/seed-manifest.json.
    raw_sm = doc.get("seedManifest")
    if not isinstance(raw_sm, Mapping):
        raise BaseSnapshotError("Manifest missing seedManifest entry")
    sm_path_rel = raw_sm.get("path")
    sm_sha = raw_sm.get("sha256")
    sm_bytes = raw_sm.get("bytes")
    if (
        not is_safe_relative_path(sm_path_rel)
        or not is_hex64(sm_sha)
        or not isinstance(sm_bytes, int)
        or isinstance(sm_bytes, bool)
        or sm_bytes < 0
    ):
        raise BaseSnapshotError(f"Manifest seedManifest entry malformed: {raw_sm!r}")
    seed_manifest_path = _safe_child_path(snapshot_root, sm_path_rel, label="seedManifest")
    actual_sm_sha, actual_sm_bytes = stream_file_sha256_and_size(seed_manifest_path)
    if actual_sm_bytes != sm_bytes or actual_sm_sha != sm_sha:
        raise BaseSnapshotError("provenance/seed-manifest.json differs from manifest digest or byte size")
    seed_manifest_entry = PinnedJsonEntry(path=sm_path_rel, sha256=sm_sha, bytes=sm_bytes)

    # Validate sourceSpecs list.
    raw_specs = doc.get("sourceSpecs")
    if not isinstance(raw_specs, list):
        raise BaseSnapshotError("Manifest missing sourceSpecs list")
    frozen_specs: list[Mapping[str, Any]] = []
    for spec in raw_specs:
        if not isinstance(spec, Mapping) or not is_hex64(spec.get("sha256")):
            raise BaseSnapshotError(f"Manifest sourceSpecs entry malformed: {spec!r}")
        frozen_specs.append(MappingProxyType(dict(spec)))

    manifest = BaseSnapshotManifest(
        schema_version=schema_version,
        source_release_id=source_release_id,
        lock_sha256=lock_sha256,
        catalog_sha256=catalog_sha256,
        as_of=as_of,
        created_at=created_at,
        ledger_head=ledger_head,
        tables=MappingProxyType(pinned_tables),
        prior_judgements=prior_judgements_entry,
        prior_review_queue=prior_queue_entry,
        l1_holder_index=l1_holder_entry,
        seed_manifest=seed_manifest_entry,
        source_specs=tuple(frozen_specs),
    )
    return VerifiedBaseSnapshot(
        snapshot_dir=snapshot_root,
        manifest=manifest,
        catalog_dir=catalog_dir,
        tables=MappingProxyType(verified_table_paths),
        prior_judgements=prior_judgements_path,
        prior_review_queue=prior_queue_path,
        l1_holder_index=l1_holder_path,
        seed_manifest=seed_manifest_path,
    )


__all__ = [
    "BASE_LAYERS",
    "BASE_SNAPSHOT_SCHEMA_VERSION",
    "EXCLUDED_HOLDER_ALIASES",
    "L1_HOLDER_INDEX_SCHEMA",
    "MANIFEST_FILENAME",
    "BaseSnapshotError",
    "BaseSnapshotManifest",
    "L1HolderIndexEntry",
    "LedgerHeadPin",
    "PinnedFileEntry",
    "PinnedJsonEntry",
    "PriorJudgementsEntry",
    "VerifiedBaseSnapshot",
    "expected_base_table_aliases",
    "freeze_base_snapshot",
    "load_base_snapshot",
]
