"""Bind a private partition manifest and compact index to a local catalog release."""
import hashlib
import json
from pathlib import Path

from .runner import FORMAT, digest, packed, read_pinned, verify_part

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


def payload(path: Path | None, expected: str | None) -> bytes:
    if path is None and expected is None:
        return packed({"format": FORMAT, "coverage": "catalog_events_only"})
    if path is None or not expected:
        raise ValueError("History requires both the manifest and its digest")
    spec = read_pinned(path, expected)
    if spec.get("format") != FORMAT or spec.get("coverage") != "local_sources":
        raise ValueError("Unknown history bundle")
    from .. import label_hygiene
    if spec.get("label_hygiene_sha256") != digest(label_hygiene.__file__):
        raise ValueError("History does not match current label rules")
    if spec.get("assembler_sha256") != digest(Path(__file__).with_name("assemble.py")):
        raise ValueError("History does not match current association rules")
    if spec.get("coverage_sha256") != digest(path.parent / "coverage.json"):
        raise ValueError("History coverage changed")
    from .runner import FAMILIES
    if set(spec["families"]) != set(FAMILIES):
        raise ValueError("Incomplete history families")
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


def check_history_fallback(acquisitions: bytes) -> None:
    """Never silently replace a private history index with registry events alone."""
    import io
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    table = pq.read_table(io.BytesIO(acquisitions), columns=["publisher_system", "sha256"])
    previous = table.filter(pc.equal(table["publisher_system"], SOURCE))["sha256"].to_pylist()
    # Older releases predate the history input. An events-only build can continue in that mode.
    if previous and previous != [hashlib.sha256(payload(None, None)).hexdigest()]:
        raise ValueError("Previous release used organization history. Supply --history-manifest and --history-sha256.")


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
