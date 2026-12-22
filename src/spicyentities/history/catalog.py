"""Bind a private partition manifest and compact index to a local catalog release."""
import hashlib
import json
import re
import shutil
from dataclasses import dataclass
from pathlib import Path

from .runner import FAMILIES, FORMAT, digest, packed, read_pinned, verify_part

ALIAS = "linked/organization-history"
SOURCE = "zz-organization-history"
COLUMNS = (
    ("history_id", "string", "Content key of one source-specific name or observation group."),
    ("org_id", "string", "Profile used to browse these records. Historical ownership requires separate dated evidence."),
    ("family", "string", "Source reader family in the retained manifest."),
    ("source_system", "string", "Namespace of the original identifier."),
    ("source_id", "string", "Identifier reported in that namespace."),
    ("kind", "string", "Type of historical observation."),
    ("role", "string", "Source-specific scope or participant role."),
    ("display_value", "string", "Name or event as reported where permitted. Open the private evidence for details."),
    ("basis", "string", "catalog, dated_owner, or identifier_only. Only dated evidence applies to a specific day."),
    ("first_observed", "date", "First dated report in this group. Continuity is unknown."),
    ("last_observed", "date", "Last dated report in this group. Gaps remain in the detailed evidence."),
    ("reports", "integer", "Number of retained facts in this group, including separate versions."),
    ("source_sha256", "string", "Digest of the local history manifest that pins the observations and evidence."),
)


def _check_generation(spec: dict) -> None:
    if spec.get("format") != FORMAT or spec.get("coverage") != "local_sources":
        raise ValueError("Unknown history bundle")
    from .. import label_hygiene
    if spec.get("label_hygiene_sha256") != digest(label_hygiene.__file__):
        raise ValueError("History does not match current label rules")
    if spec.get("assembler_sha256") != digest(Path(__file__).with_name("assemble.py")):
        raise ValueError("History does not match current association rules")
    if set(spec["families"]) != set(FAMILIES):
        raise ValueError("Incomplete history families")


def payload(path: Path | None, expected: str | None) -> bytes:
    if path is None and expected is None:
        return packed({"format": FORMAT, "coverage": "catalog_events_only"})
    if path is None or not expected:
        raise ValueError("History requires both the manifest and its digest")
    spec = read_pinned(path, expected)
    _check_generation(spec)
    if spec.get("coverage_sha256") != digest(path.parent / "coverage.json"):
        raise ValueError("History coverage changed")
    for family, receipt in spec["families"].items():
        root = path.parent / family / receipt["fingerprint"]
        if not root.resolve().is_relative_to(path.parent.resolve()):
            raise ValueError("Non-local history folder")
        items = read_pinned(root / "parts.json", receipt["sha256"])
        if (items["family"] != family or items["inputs_sha256"] != spec["inputs_sha256"]
                or items["fingerprint"] != receipt["fingerprint"] or not items["parts"]):
            raise ValueError("Wrong history generation")
        for part in items["parts"]:
            verify_part(root, part)
    if spec["index"]["file"] != "index.parquet" or digest(path.parent / "index.parquet") != spec["index"]["sha256"]:
        raise ValueError("Wrong history lookup index")
    return packed(spec)


def _history_digests(acquisitions: bytes) -> list[str | None]:
    import io
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    table = pq.read_table(io.BytesIO(acquisitions), columns=["publisher_system", "sha256"])
    return table.filter(pc.equal(table["publisher_system"], SOURCE))["sha256"].to_pylist()


def check_history_fallback(acquisitions: bytes) -> None:
    """Never silently replace a private history index with registry events alone."""
    previous = _history_digests(acquisitions)
    # Older releases predate the history input. An events-only build can continue in that mode.
    if previous and previous != [hashlib.sha256(payload(None, None)).hexdigest()]:
        raise ValueError("Previous release used organization history. Supply --history-manifest and --history-sha256.")


ORG_IDENTITY_DIGEST_FORMAT = "spicyentities.org_identity_digest.v1"


def _read_projected_parquet(source: Path | bytes, columns: tuple[str, ...], label: str):
    import io
    import pyarrow as pa
    import pyarrow.parquet as pq

    handle = io.BytesIO(source) if isinstance(source, (bytes, bytearray, memoryview)) else source
    try:
        return pq.read_table(handle, columns=list(columns))
    except (OSError, pa.ArrowException, ValueError) as exc:
        raise ValueError(f"Unable to read required columns {list(columns)} from {label}: {exc}") from exc


def org_identity_digest(
    entity_identifiers: Path | bytes,
    organizations: Path | bytes,
    entity_redirects: Path | bytes,
) -> str:
    """Compute a deterministic projected-row digest of the org-identity inputs consumed by organization history.

    Projects organization-identity ownership, primary flag, validity bounds, status, audience, and
    redirects from `linked/entity-identifiers` (non-EIN organizations), `linked/organizations`, and
    `linked/entity-redirects` (organizations). Additive unrelated columns (such as `audience` on
    `linked/entity-identifiers`), row ordering, or Parquet encoding differences do not invalidate
    carry-forward when organization identities are unchanged.

    Note: `--retain-history-lock` gates only these three identity tables and must NOT be used when
    organization labels, lifecycle events, standing relationships, or identifier attributes change.
    """
    import duckdb

    ei_tbl = _read_projected_parquet(
        entity_identifiers,
        ("entity_kind", "org_id", "source_system", "source_identifier", "is_primary", "valid_from", "valid_through"),
        "linked/entity-identifiers",
    )
    org_tbl = _read_projected_parquet(
        organizations,
        ("org_id", "org_kind", "status", "audience"),
        "linked/organizations",
    )
    red_tbl = _read_projected_parquet(
        entity_redirects,
        ("entity_kind", "superseded_id", "current_id", "reason", "since"),
        "linked/entity-redirects",
    )

    hasher = hashlib.sha256()
    hasher.update(f"{ORG_IDENTITY_DIGEST_FORMAT}\n".encode("ascii"))

    queries = (
        (
            "entity_identifiers",
            """
            SELECT to_json([
                CAST(org_id AS VARCHAR),
                CAST(source_system AS VARCHAR),
                CAST(source_identifier AS VARCHAR),
                CAST(is_primary AS VARCHAR),
                CAST(CAST(valid_from AS DATE) AS VARCHAR),
                CAST(CAST(valid_through AS DATE) AS VARCHAR)
            ]) AS row_json
            FROM ei_tbl
            WHERE entity_kind = 'organization' AND coalesce(source_system, '') <> 'ein'
            ORDER BY
                CAST(org_id AS VARCHAR) NULLS FIRST,
                CAST(source_system AS VARCHAR) NULLS FIRST,
                CAST(source_identifier AS VARCHAR) NULLS FIRST,
                CAST(is_primary AS VARCHAR) NULLS FIRST,
                CAST(CAST(valid_from AS DATE) AS VARCHAR) NULLS FIRST,
                CAST(CAST(valid_through AS DATE) AS VARCHAR) NULLS FIRST
            """,
        ),
        (
            "organizations",
            """
            SELECT to_json([
                CAST(org_id AS VARCHAR),
                CAST(org_kind AS VARCHAR),
                CAST(status AS VARCHAR),
                CAST(audience AS VARCHAR)
            ]) AS row_json
            FROM org_tbl
            ORDER BY
                CAST(org_id AS VARCHAR) NULLS FIRST,
                CAST(org_kind AS VARCHAR) NULLS FIRST,
                CAST(status AS VARCHAR) NULLS FIRST,
                CAST(audience AS VARCHAR) NULLS FIRST
            """,
        ),
        (
            "entity_redirects",
            """
            SELECT to_json([
                CAST(superseded_id AS VARCHAR),
                CAST(current_id AS VARCHAR),
                CAST(reason AS VARCHAR),
                CAST(CAST(since AS DATE) AS VARCHAR)
            ]) AS row_json
            FROM red_tbl
            WHERE entity_kind = 'organization'
            ORDER BY
                CAST(superseded_id AS VARCHAR) NULLS FIRST,
                CAST(current_id AS VARCHAR) NULLS FIRST,
                CAST(reason AS VARCHAR) NULLS FIRST,
                CAST(CAST(since AS DATE) AS VARCHAR) NULLS FIRST
            """,
        ),
    )

    with duckdb.connect() as con:
        con.register("ei_tbl", ei_tbl)
        con.register("org_tbl", org_tbl)
        con.register("red_tbl", red_tbl)
        for section, sql in queries:
            hasher.update(f"#{section}\n".encode("ascii"))
            reader = con.execute(sql).to_arrow_reader(65536)
            for batch in reader:
                for item in batch.column(0).to_pylist():
                    hasher.update(item.encode("utf-8"))
                    hasher.update(b"\n")
    return hasher.hexdigest()


@dataclass(frozen=True)
class RetainedIndex:
    """A compiled table and its source manifest from the same accepted release."""

    body: bytes
    table: Path
    table_sha256: str
    org_identity_sha256: str

    def check_org_identity(self, current_org_identity_sha256: str) -> None:
        if not re.fullmatch("[0-9a-f]{64}", self.org_identity_sha256 or ""):
            raise ValueError("Retained history lacks a valid prior organization identity digest")
        if not re.fullmatch("[0-9a-f]{64}", current_org_identity_sha256 or ""):
            raise ValueError("Invalid current organization identity digest")
        if current_org_identity_sha256 != self.org_identity_sha256:
            raise ValueError(
                "Organization identities changed since the accepted release "
                f"(prior {self.org_identity_sha256[:12]} != current {current_org_identity_sha256[:12]}); "
                "refusing --retain-history-lock. Rebuild organization history or supply --history-manifest."
            )

    def copy_to(self, target: Path, schema, *, current_org_identity_sha256: str) -> int:
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        self.check_org_identity(current_org_identity_sha256)
        shutil.copyfile(self.table, target)
        if digest(target) != self.table_sha256:
            raise ValueError("Changed retained history table")
        pf = pq.ParquetFile(target)
        rows = json.loads(self.body)["index"]["rows"]
        if not rows or pf.metadata.num_rows != rows or pf.schema_arrow != schema:
            raise ValueError("Unexpected retained history schema or row count")
        expected = hashlib.sha256(self.body).hexdigest()
        for batch in pf.iter_batches(columns=["source_sha256"]):
            pins = batch.column(0)
            if pins.null_count or not pc.all(pc.equal(pins, expected)).as_py():
                raise ValueError("History rows do not match the retained manifest")
        return rows


def retain_index(
    data_dir: Path,
    acquisitions: bytes,
    table_sha256: str,
    *,
    org_identity_sha256: str,
) -> RetainedIndex:
    """Pin a previous output for unchanged reuse. Never regenerate facts from partial inputs."""
    if not re.fullmatch("[0-9a-f]{64}", org_identity_sha256 or ""):
        raise ValueError("Retaining history requires a valid prior organization identity digest")
    pins = _history_digests(acquisitions)
    if len(pins) != 1 or not re.fullmatch("[0-9a-f]{64}", pins[0] or ""):
        raise ValueError("Expected exactly one pinned history acquisition")
    sha = pins[0]
    source = data_dir / "sources" / f"{SOURCE}-{sha[:12]}.json"
    spec = read_pinned(source, sha)
    _check_generation(spec)
    body = packed(spec)
    if hashlib.sha256(body).hexdigest() != sha:
        raise ValueError("Noncanonical retained history manifest")
    return RetainedIndex(body, data_dir / "tables" / f"{ALIAS}.parquet", table_sha256, org_identity_sha256)


def local_events(events, sha):
    """A build without external history exposes just its existing organization events."""
    for row in events:
        if row["entity_kind"] == "organization":
            yield dict(history_id=row["event_id"], org_id=row["entity_id"], family="registry",
                       source_system="spicyentities", source_id=row["entity_id"], kind="event",
                       role="subject", display_value=row["event_kind"], basis="catalog",
                       first_observed=None, last_observed=None, reports=1, source_sha256=sha)


def write_index(manifest: Path, body: bytes, target: Path, schema) -> int:
    """Stream the pre-aggregated index, binding the manifest digest into the catalog table."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    path = manifest.parent / "index.parquet"
    spec = json.loads(body)["index"]
    sha = hashlib.sha256(body).hexdigest()
    pf = pq.ParquetFile(path)
    if pf.schema_arrow.names != schema.names[:-1] or not pf.metadata.num_rows or pf.metadata.num_rows != spec["rows"]:
        raise ValueError("Unexpected history index schema or row count")
    with pq.ParquetWriter(target, schema, compression="zstd") as writer:
        for batch in pf.iter_batches(batch_size=65536):
            table = pa.Table.from_batches([batch]).append_column("source_sha256", pa.repeat(sha, batch.num_rows))
            writer.write_table(table.cast(schema), row_group_size=65536)
    if digest(path) != spec["sha256"] or pq.read_metadata(target).num_rows != spec["rows"]:
        raise ValueError("History index changed while copying")
    return spec["rows"]
