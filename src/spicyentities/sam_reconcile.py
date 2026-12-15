"""Reconcile SAM.gov registrations a peer catalog holds and this catalog does not (ss-yfoh).

What goes in: a review list of Unique Entity Identifiers (UEIs), the two SAM registration tables that
disagree about them (the *peer* table that holds them and the *selected* table this catalog landed), the
two USAspending recipient tables, the accepted catalogs, the ID ledger, the retained SAM.gov originals and
the comment posts whose names matched. Every file is read through a digest-pinned inputs file; a missing or
changed file refuses.

What happens: each UEI gets one registration decision from registration evidence alone:

- `existing_organization`: an organization already owns the UEI, or the ledger already issued its anchor.
- `propose_new_id`: the landing's own rule holds (grammar, a non-blank legal name, no owner) and nothing
  conflicts. The proposal is a candidate record in the P4 bundle shape; no ID is issued here.
- `hold`: a named reason blocks a decision (the legal name changed, or an existing organization carries the
  same name and a reviewer must choose between attaching and issuing).
- `reject`: the value cannot anchor an organization (grammar misfit or blank legal name).

A decision is about identity. Registration status is reported beside it and never folded in, because the
retained originals show why a later read can miss a live registration: SAM drops a record from its active
list while an update is processed and re-dates `registrationDate` when it returns, and the selected table
reads one registration year at a time. `registration_status` therefore says only what a retained read
shows (`active-at-last-retained-read`, `listed-not-active-at-last-retained-read` or
`not-listed-at-later-reads`), `expired_as_of` reports the review's as-of expiration screen beside the
decision, and every record that is not active in a retained original carries `recheck_on_refresh`.

Comment posts are a separate output. A name match is a lead for review and never a filer attribution, so
the comment tables carry no organization ID. Recipient amounts are never read: the recipient tables
contribute the recipient level, name and ID only (ss-nwj7 owns amounts).

What comes out: `registrations` (one row per UEI), `candidates` (the proposals, loadable by
`landing_registrants.land_registrants`), `recipients`, `original-observations`, `comment-leads`, `posts`
and `summary.json`.

How we check it: `replay` lands the candidates through the registrant landing and issues their anchors on a
scratch copy of the ledger twice. The first pass must issue exactly one ID per proposal and the second none.
The shared ledger is only read.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import os
import re
import shutil
import sqlite3
import tempfile
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities.names import NAME_RULE, normalized_sql, registered_key, registered_sql

SYSTEM = "sam"
#: Fields kept from an original's `entityRegistration`. Points of contact are never read into an output.
REGISTRATION_FIELDS = (
    "samRegistered", "ueiSAM", "entityEFTIndicator", "cageCode", "legalBusinessName", "dbaName",
    "purposeOfRegistrationDesc", "registrationStatus", "registrationDate", "lastUpdateDate",
    "registrationExpirationDate", "activationDate", "ueiStatus", "ueiExpirationDate", "ueiCreationDate",
    "publicDisplayFlag", "exclusionStatusFlag")
CORE_FIELDS = ("state", "city", "countryCode", "entityStructureDesc", "profitStructureDesc", "entityStartDate",
               "submissionDate", "entityURL")
ORIGINAL_COLUMNS = ("record_index", "line", *REGISTRATION_FIELDS, *CORE_FIELDS)
#: A retained extract with at least this many records, all registered in one year, is that year's read.
YEAR_READ_MIN_RECORDS = 1000
#: The P4 candidate columns `land_registrants` reads, plus the receipt columns the bundle carries.
CANDIDATE_COLUMNS = ("entity_kind", "source_system", "source_identifier", "source_identifier_raw", "name",
                     "attributes", "flags", "source_table", "locator", "provenance_url", "provenance_sha256",
                     "provenance_version", "identifier_note")
CATALOG_TABLES = ("identifiers", "organizations", "labels", "claims", "queue", "judgements")
DECISIONS = ("existing_organization", "propose_new_id", "hold", "reject")


def file_sha256(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_inputs(path: Path) -> dict[str, Any]:
    """The inputs file, with every named file, originals manifest and ledger head checked against its pin."""
    inputs = json.loads(path.read_text())
    for name, entry in _pinned(inputs):
        file = Path(entry["path"])
        if not file.is_file():
            raise ValueError(f"Input {name} is missing: {file}")
        if (found := file_sha256(file)) != entry["sha256"]:
            raise ValueError(f"Input {name} differs from its pin: {file} is {found}, pinned {entry['sha256']}")
    _verify_ledger_pin(inputs.get("ledger"))
    return inputs


def _pinned(inputs: Mapping[str, Any]) -> Iterator[tuple[str, Mapping[str, str]]]:
    yield from inputs["files"].items()
    for version, tables in inputs["catalogs"].items():
        for table in CATALOG_TABLES:
            yield f"{version}:{table}", tables[table]
    originals = inputs.get("originals")
    if (not isinstance(originals, Mapping) or not isinstance(originals.get("path"), str)
            or not isinstance(originals.get("sha256"), str) or not originals["sha256"]):
        raise ValueError("Input originals must be a digest-pinned mapping with 'path' and 'sha256'")
    yield "originals", originals


def _verify_ledger_pin(entry: Any) -> dict[str, Any]:
    """Validate that `entry` pins the ledger path plus its `head.json` sequence number and SHA-256."""
    from spicyentities.ledger import head_path_for

    if (not isinstance(entry, Mapping) or not isinstance(entry.get("path"), str)
            or not isinstance(entry.get("head_seq"), int) or isinstance(entry.get("head_seq"), bool)
            or not isinstance(entry.get("head_sha256"), str) or not entry["head_sha256"]):
        raise ValueError("Input ledger must be a pinned mapping with 'path', integer 'head_seq' and 'head_sha256'")
    ledger_path = Path(entry["path"])
    head_path = head_path_for(ledger_path)
    if not head_path.is_file():
        raise ValueError(f"Input ledger head is missing: {head_path}")
    head = json.loads(head_path.read_text())
    if head.get("seq") != entry["head_seq"] or head.get("sha256") != entry["head_sha256"]:
        raise ValueError(
            f"Input ledger head differs from its pin: {head_path} is seq={head.get('seq')} "
            f"sha256={head.get('sha256')}, pinned seq={entry['head_seq']} sha256={entry['head_sha256']}"
        )
    head_file_sha256 = file_sha256(head_path)
    if "head_file_sha256" in entry and head_file_sha256 != entry["head_file_sha256"]:
        raise ValueError(
            f"Input ledger head file differs from its pin: {head_path} is {head_file_sha256}, "
            f"pinned {entry['head_file_sha256']}"
        )
    return {"path": str(ledger_path), "head_seq": head["seq"], "head_sha256": head["sha256"],
            "head_file_sha256": head_file_sha256}


# --- Retained SAM.gov originals -------------------------------------------------------------------------------


def _original_count_status(declared_total: int | None, records: int, truncated_at_eof: bool) -> str:
    if truncated_at_eof:
        return "truncated-at-eof"
    if declared_total is None:
        return "missing-declared-total"
    if records < declared_total:
        return "short-of-declared"
    if records > declared_total:
        return "exceeds-declared"
    return "exact"


def original_records(path: Path) -> Iterator[tuple[int, int, dict[str, Any]]]:
    """Yield (record index, first line, record) from a SAM entity extract, read as a stream.

    SAM publishes `{"totalRecords": n, "entityData": [...]}` pretty-printed with each record's braces at four
    spaces, so one record is parsed at a time and a 1.5 GB extract never has to fit in memory. The first item
    yielded is `(-1, 0, {"totalRecords": n})`. If the file ends mid-record (or mid-gzip stream), a final
    `(-2, start_line, {"truncated_at_eof": True})` sentinel is yielded rather than dropping the partial record.
    """
    with path.open("rb") as handle:
        opener = gzip.open if handle.read(2) == b"\x1f\x8b" else open
    buffer: list[str] | None = None
    start = index = number = 0
    declared = False
    try:
        with opener(path, "rt", encoding="utf-8") as handle:
            for number, line in enumerate(handle, 1):
                if buffer is None:
                    if line.startswith("    {"):
                        buffer, start = ["{"], number
                    elif not declared and '"totalRecords"' in line:
                        declared = True
                        yield -1, 0, {"totalRecords": int(line.split(":")[1].strip().rstrip(","))}
                elif line.startswith("    }"):
                    buffer.append("}")
                    yield index, start, json.loads("".join(buffer))
                    buffer, index = None, index + 1
                else:
                    buffer.append(line)
    except EOFError:
        yield -2, start if buffer is not None else number, {"truncated_at_eof": True}
        return
    if buffer is not None:
        yield -2, start, {"truncated_at_eof": True}


def registration_row(index: int, line: int, record: Mapping[str, Any]) -> dict[str, Any]:
    """The registration-level facts of one original record. `pointsOfContact` is not read."""
    registration = record.get("entityRegistration") or {}
    core = record.get("coreData") or {}
    address = core.get("physicalAddress") or {}
    general = core.get("generalInformation") or {}
    information = core.get("entityInformation") or {}
    return {"record_index": index, "line": line, **{name: registration.get(name) for name in REGISTRATION_FIELDS},
            "state": address.get("stateOrProvinceCode"), "city": address.get("city"),
            "countryCode": address.get("countryCode"), "entityStructureDesc": general.get("entityStructureDesc"),
            "profitStructureDesc": general.get("profitStructureDesc"),
            "entityStartDate": information.get("entityStartDate"), "submissionDate": information.get("submissionDate"),
            "entityURL": information.get("entityURL")}


def _scan_original(job: tuple[str, str, str, str]) -> dict[str, Any]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    digest, path, encoding, out_dir = job
    out = Path(out_dir) / f"{digest}.parquet"
    # Always verify the original's digest, even on a resumed scan where the derived parquet already exists.
    # The raw store keeps one representation per original digest; a "gzip" encoding is its own wrapper.
    found = sha256()
    with (gzip.open if encoding == "gzip" else open)(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            found.update(chunk)
    if found.hexdigest() != digest:
        raise ValueError(f"Original {path} is {found.hexdigest()}, catalogued as {digest}")
    needs_scan = not out.exists()
    if not needs_scan:
        existing_meta = pq.read_schema(out).metadata or {}
        if existing_meta.get(b"original_sha256") != digest.encode() or b"truncated_at_eof" not in existing_meta:
            needs_scan = True
    if needs_scan:
        columns: dict[str, list[Any]] = {name: [] for name in ORIGINAL_COLUMNS}
        declared: int | None = None
        truncated_at_eof = False
        truncated_line: int | None = None
        for index, line, record in original_records(Path(path)):
            if index == -1:
                declared = record["totalRecords"]
                continue
            if index == -2:
                truncated_at_eof = True
                truncated_line = line
                continue
            for name, value in registration_row(index, line, record).items():
                columns[name].append(value)
        table = pa.table({name: pa.array(values, pa.int64() if name in ("record_index", "line") else pa.string())
                          for name, values in columns.items()})
        table = table.replace_schema_metadata({
            "original_sha256": digest,
            "declared_total": "" if declared is None else str(declared),
            "truncated_at_eof": "true" if truncated_at_eof else "false",
            "truncated_line": "" if truncated_line is None else str(truncated_line),
            "path": path,
        })
        partial = out.with_suffix(".partial")
        pq.write_table(table, partial, compression="zstd")
        partial.rename(out)
    meta = pq.read_schema(out).metadata or {}
    declared_raw = meta.get(b"declared_total", b"").decode()
    declared_total = int(declared_raw) if declared_raw and declared_raw != "None" else None
    records = pq.read_metadata(out).num_rows
    truncated_at_eof = meta.get(b"truncated_at_eof", b"false").decode() == "true"
    count_status = _original_count_status(declared_total, records, truncated_at_eof)
    return {
        "sha256": digest, "path": path, "declared_total": declared_total, "records": records,
        "truncated_at_eof": truncated_at_eof, "count_status": count_status,
        "complete_for_year_read": not truncated_at_eof and declared_total is not None and records >= declared_total,
        "table": str(out), "table_sha256": file_sha256(out),
    }


def scan_originals(catalog_db: Path, out_dir: Path, *, collection: str = "family:sam-entities",
                   workers: int = 3) -> dict[str, Any]:
    """Read every retained SAM entity original the source catalog lists into one registration table each.

    Resumable: an original whose table exists is not re-read. Returns (and writes `originals.json`) the
    manifest `reconcile` reads: each original's digest, store path, declared and read record counts.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(f"file:{catalog_db}?mode=ro", uri=True)
    jobs: dict[str, tuple[str, str, str, str]] = {}
    skipped = Counter()
    for digest, path, encoding, status in con.execute(
            "select sha256, local_path, json_extract(data, '$.encoding'), status from files where collection_id = ?",
            (collection,)):
        digest = (digest or "").removeprefix("sha256:")
        if status != "held" or not path or not Path(path).is_file():
            skipped[status if status != "held" else "held-without-file"] += 1
            continue
        with Path(path).open("rb") as handle:
            opener = gzip.open if handle.read(2) == b"\x1f\x8b" else open
        with opener(path, "rb") as handle:
            entity_extract = b'"totalRecords"' in handle.read(200)
        if entity_extract:
            jobs[digest] = (digest, path, encoding or "raw", str(out_dir))
        else:
            skipped["held-not-an-entity-extract"] += 1
    with ProcessPoolExecutor(workers) as pool:
        originals = sorted(pool.map(_scan_original, jobs.values()), key=lambda item: item["sha256"])
    manifest = {"catalog": str(catalog_db), "catalog_sha256": file_sha256(catalog_db), "collection": collection,
                "originals": originals, "not_read": dict(sorted(skipped.items()))}
    (out_dir / "originals.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


# --- Decisions ------------------------------------------------------------------------------------------------


def _parse_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if len(text) >= 10:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    return None


def _resolve_as_of(as_of: date | str | None, inputs: Mapping[str, Any], *fallbacks: Any) -> date:
    if as_of is not None:
        parsed = _parse_date(as_of)
        if parsed is None:
            raise ValueError(f"Invalid as_of date: {as_of!r}")
        return parsed
    if "as_of" in inputs and inputs["as_of"] is not None:
        parsed = _parse_date(inputs["as_of"])
        if parsed is None:
            raise ValueError(f"Invalid inputs['as_of'] date: {inputs['as_of']!r}")
        return parsed
    dates = [parsed for item in fallbacks if (parsed := _parse_date(item)) is not None]
    if not dates:
        raise ValueError("Cannot determine as_of date: pass as_of or set inputs['as_of']")
    return max(dates)


def source_difference(row: Mapping[str, Any]) -> tuple[str, str]:
    """Why the peer table holds this UEI and the selected table does not: a class and a plain explanation."""
    peer = (f"The peer table (registrations through {row['peer_through']}) labels it {row['status_label']}, "
            f"registrationDate {row['registered_on']}, expiring {row['expires_on']}.")
    year = row["registered_on"].year if row["registered_on"] else None
    pending = (" SAM drops a record from its public active list while an update is processed and re-dates it when it "
               "returns, so this is a pending renewal or a lapse; the retained files cannot tell which.")
    if row["original_captures"]:
        seen = (f" A retained SAM.gov original updated through {row['original_through']} lists it "
                f"{row['original_status']} with registrationDate {row['original_registered_on']}, last update "
                f"{row['original_updated_on']} and expiration {row['original_expires_on']}.")
        if row["later_captures_without"]:
            return "listed-then-not-listed", peer + seen + (
                f" {row['later_captures_without']} later retained read(s) of that registration year, the last "
                f"through {row['latest_read_through']}, no longer list it." + pending)
        orig_reg = row.get("original_registered_on")
        peer_reg = row.get("registered_on")
        if orig_reg and peer_reg and str(orig_reg) != str(peer_reg):
            orig_year = str(orig_reg)[:4]
            if year is not None and str(year) != orig_year:
                moved = f"SAM moved its registrationDate from {year} to {orig_year}."
            else:
                moved = f"SAM moved its registrationDate from {peer_reg} to {orig_reg}."
            return "reactivated-after-selected-read", peer + seen + (
                f" {moved} The selected table reads one registration year at a time and its newest rows stop at "
                f"{row['selected_through']}, so the record fell between two reads.")
        return "captured-not-selected", peer + seen + " The selected table still does not hold it."
    later = (f" No retained current-year read lists it either (the last runs through {row['latest_read_through']})."
             if row.get("latest_read_through") else " No complete retained year read is available to check.")
    if row["year_reads_without"]:
        return "not-listed-at-retained-year-read", peer + (
            f" The retained SAM.gov read of registration year {year} (updated through {row['year_read_through']}) "
            "does not list it.") + later + pending
    if row["selected_year_rows"] and row["selected_year_read_on"] is not None:
        selected_note = (
            f" The selected table read registration year {year} on about {row['selected_year_read_on']} "
            f"({row['selected_year_rows']} rows) and does not hold it; that read's original is not retained.")
    else:
        selected_note = (
            f" The selected table holds no rows for registration year {year} "
            f"(its newest rows stop at {row['selected_through']}); no read of that year is retained.")
    return "not-listed-at-selected-year-read", peer + selected_note + later + pending


def decide(row: Mapping[str, Any]) -> tuple[str, list[str]]:
    """One registration decision and its reasons, from identity evidence only (no status, comment or amount)."""
    if row["owners"] or row["ledger_id"]:
        return "existing_organization", [*(f"owned-by:{owner}" for owner in row["owners"]),
                                         *(["anchor-already-issued"] if row["ledger_id"] else [])]
    if not row["grammar_ok"]:
        return "reject", ["grammar-misfit"]
    if not row["legal_name"]:
        return "reject", ["blank-legal-name"]
    holds = []
    if row.get("peer_names_disagree") or row.get("peer_distinct_legal_names", 1) > 1:
        holds.append("peer-legal-names-disagree")
    if row["original_name_differs"]:
        holds.append("renamed-in-original")
    if row["same_name_organizations"]:
        holds.append("same-name-existing-organization")
    if row.get("same_name_review_ueis"):
        holds.append("same-name-in-review-batch")
    if row["prior_decisions"]:
        holds.append("prior-decision-names-uei")
    return ("hold", holds) if holds else ("propose_new_id", [])


def identity_evidence(row: Mapping[str, Any]) -> str:
    """What ties the UEI to its legal name: a retained SAM.gov original, a second federal source, or the peer copy."""
    if row["original_captures"] and not row["original_name_differs"]:
        return "sam-original"
    if row["recipient_name_agrees"]:
        return "usaspending-corroborated"
    return "peer-copy-only"


def registration_status(row: Mapping[str, Any]) -> str:
    """What the retained reads show after the peer snapshot. Absence is not a lapse: an update in progress also
    removes a record from SAM's active list, so `not-listed-at-later-reads` means unverified, never expired."""
    if row["original_captures"] and not row["later_captures_without"]:
        if row["original_status"] == "Active":
            return "active-at-last-retained-read"
        return "listed-not-active-at-last-retained-read"
    return "not-listed-at-later-reads"


def is_expired_as_of(row: Mapping[str, Any], as_of: date) -> bool | None:
    """Whether the latest observed registration expiration date is on or before `as_of` (status only)."""
    expires = _parse_date(row.get("expires_on"))
    orig_expires = _parse_date(row.get("original_expires_on"))
    orig_through = _parse_date(row.get("original_through"))
    peer_through = _parse_date(row.get("peer_through"))
    if orig_expires is not None and (
        expires is None or orig_through is None or peer_through is None or orig_through >= peer_through
    ):
        expires = orig_expires
    return None if expires is None else expires <= as_of


def recipient_role(levels: Sequence[str], parents: Sequence[str], children: int,
                   held_parents: Sequence[str] = (), held_children: int = 0) -> str:
    """USAspending's view of the UEI. Levels: R a recipient with no parent data, P a parent, C a child.

    Accepted ACQ-RL5 edges (`parents`, `children`) stay separate from held-only edges (`held_parents`,
    `held_children`) so a held parent link is never labelled `subsidiary`.
    """
    held = set(levels)
    if not held and not parents and not children and not held_parents and not held_children:
        return "not-listed"
    if parents:
        return "subsidiary"
    if children:
        return "parent"
    if held_parents:
        return "subsidiary-held-edge"
    if held_children:
        return "parent-held-edge"
    if {"P", "C"} <= held:
        return "own-parent"
    if "C" in held:
        return "child-parent-not-retained"
    if "P" in held:
        return "parent"
    return "recipient"


# --- The comparison -------------------------------------------------------------------------------------------


def _sql_path(entry: Mapping[str, Any] | Path | str) -> str:
    raw = entry["path"] if isinstance(entry, Mapping) else entry
    return "'" + str(raw).replace("'", "''") + "'"


def reconcile(inputs_path: Path, out_dir: Path, *, as_of: date | str | None = None) -> dict[str, Any]:
    """Compare every review UEI across the pinned inputs and write the decision tables. Returns the summary."""
    import duckdb
    import pyarrow as pa

    from spicyentities import guards
    from spicyentities.ledger import head_path_for, load_ledger

    inputs = load_inputs(inputs_path)
    files = inputs["files"]
    out_dir.mkdir(parents=True, exist_ok=True)
    originals_pin = inputs["originals"]
    ledger_pin = _verify_ledger_pin(inputs["ledger"])
    originals = json.loads(Path(originals_pin["path"]).read_text())
    for original in originals["originals"]:
        table_path = Path(original["table"])
        if not table_path.is_file():
            raise ValueError(f"Original table is missing: {table_path}")
        if file_sha256(table_path) != original["table_sha256"]:
            raise ValueError(f"Original table {table_path} differs from the originals manifest")
    con = duckdb.connect(config={"threads": 3, "memory_limit": "4GB"})
    run = con.execute
    legal, dba, label = (normalized_sql(expr) for expr in ("legal_business_name", "dba_name", "l.label"))
    run(f"create view review as select * from read_csv({_sql_path(files['review'])}, all_varchar = true)")
    run("create temp table target as select distinct uei from review")
    for alias in ("sam_peer", "sam_selected", "recipients_peer", "recipients_selected", "comment_evidence",
                  "rl5_edges", "rl5_held"):
        run(f"create view {alias} as select * from read_parquet({_sql_path(files[alias])})")
    run(f"""create temp table peer as
with peer_raw as (
  select *, {legal} as legal_key, nullif({dba}, '') as dba_key
  from sam_peer semi join target using (uei)
),
peer_stats as (
  select uei, count(*) as peer_rows, count(distinct legal_key) as peer_distinct_legal_names
  from peer_raw group by 1
)
select r.uei, nullif(trim(r.legal_business_name), '') as legal_name, nullif(trim(r.dba_name), '') as dba_name,
  r.cage_code, r.entity_structure_desc as structure_code, r.state, r.city, r.registration_status as status_label,
  try_cast(r.registration_date as date) as registered_on, try_cast(r.registration_expiration_date as date) as expires_on,
  r.exclusion_status_flag as exclusion_flag, r.legal_key, r.dba_key,
  s.peer_rows, s.peer_distinct_legal_names, s.peer_distinct_legal_names > 1 as peer_names_disagree
from peer_raw as r join peer_stats as s using (uei)
qualify row_number() over (partition by r.uei order by r.registration_expiration_date desc, r.legal_business_name nulls last) = 1""")
    peer_through, = run("select max(try_cast(registration_date as date)) from sam_peer").fetchone()
    selected_through, = run("select max(try_cast(registration_date as date)) from sam_selected").fetchone()
    # The peer stores SAM's structure codes and the selected table their descriptions: learn the mapping
    # from the registrations both hold instead of hard-coding a code list.
    run("""create temp table structure as
select p.entity_structure_desc as structure_code, mode(s.entity_structure_desc) as structure
from sam_peer as p join sam_selected as s using (uei) where p.entity_structure_desc is not null group by 1""")
    run("""create temp table selected_year as
select year(try_cast(registration_date as date)) as y, count(*) as n,
  cast(max(try_cast(registration_expiration_date as date)) - interval 1 year as date) as read_on
from sam_selected group by 1""")
    orig_items = originals["originals"]
    con.register("capture_path", pa.table({
        "original_sha256": pa.array([item["sha256"] for item in orig_items], pa.string()),
        "path": pa.array([item["table"] for item in orig_items], pa.string()),
        "declared_total": pa.array([item.get("declared_total") for item in orig_items], pa.int64()),
        "truncated_at_eof": pa.array([bool(item.get("truncated_at_eof", False)) for item in orig_items], pa.bool_()),
    }))
    if orig_items:
        paths = ", ".join(_sql_path(item["table"]) for item in orig_items)
        run(f"""create temp table capture as
select cp.original_sha256, coalesce(a.records, 0) as records, cp.declared_total, cp.truncated_at_eof,
  case
    when cp.truncated_at_eof then 'truncated-at-eof'
    when cp.declared_total is null then 'missing-declared-total'
    when coalesce(a.records, 0) < cp.declared_total then 'short-of-declared'
    when coalesce(a.records, 0) > cp.declared_total then 'exceeds-declared'
    else 'exact'
  end as count_status,
  a.through, a.first_year, a.last_year,
  (a.first_year is not null and a.first_year = a.last_year
   and coalesce(a.records, 0) >= {YEAR_READ_MIN_RECORDS}
   and not cp.truncated_at_eof
   and cp.declared_total is not null
   and coalesce(a.records, 0) >= cp.declared_total) as eligible_year_read
from capture_path as cp
left join (
  select cp2.original_sha256, count(*) as records, max(o.lastUpdateDate) as through,
    min(left(o.registrationDate, 4)) as first_year, max(left(o.registrationDate, 4)) as last_year
  from read_parquet([{paths}], filename = true) as o
  join capture_path as cp2 on cp2.path = o.filename
  group by 1
) as a using (original_sha256)""")
        run(f"""create temp table seen as
select cp.original_sha256, o.* exclude (filename),
  {normalized_sql('o.legalBusinessName')} as legal_key
from read_parquet([{paths}], filename = true) as o
join capture_path as cp on cp.path = o.filename
semi join target as t on t.uei = o.ueiSAM""")
    else:
        run("""create temp table capture (
  original_sha256 varchar, records bigint, declared_total bigint, truncated_at_eof boolean,
  count_status varchar, through varchar, first_year varchar, last_year varchar, eligible_year_read boolean)""")
        seen_cols = ", ".join(
            f"{name} {'bigint' if name in ('record_index', 'line') else 'varchar'}" for name in ORIGINAL_COLUMNS
        )
        run(f"create temp table seen (original_sha256 varchar, {seen_cols}, legal_key varchar)")
    run("""create temp table last_seen as
select s.*, c.through from seen as s join capture as c using (original_sha256)
qualify row_number() over (partition by s.ueiSAM order by c.through desc, s.lastUpdateDate desc) = 1""")
    # A complete read of one registration year: single year, enough records, not truncated and not short of declared_total.
    run("""create temp table year_read as
select original_sha256, through, first_year as y from capture where eligible_year_read""")
    run("""create temp table original_facts as
select p.uei,
  (select count(*) from seen as s where s.ueiSAM = p.uei) as original_captures,
  l.original_sha256, l.record_index, l.line, l.through as original_through, l.registrationStatus as original_status,
  l.registrationDate as original_registered_on, l.lastUpdateDate as original_updated_on,
  l.registrationExpirationDate as original_expires_on, l.publicDisplayFlag as original_public,
  l.legalBusinessName as original_legal_name, l.dbaName as original_dba_name,
  l.legal_key is not null and l.legal_key <> p.legal_key as original_name_differs,
  (select count(*) from year_read as y where y.y = left(l.registrationDate, 4) and y.through > l.through
     and not exists (select 1 from seen as s where s.ueiSAM = p.uei and s.original_sha256 = y.original_sha256))
    as later_captures_without,
  (select count(*) from year_read as y where y.y = cast(year(p.registered_on) as varchar)
     and not exists (select 1 from seen as s where s.ueiSAM = p.uei and s.original_sha256 = y.original_sha256))
    as year_reads_without,
  (select max(through) from year_read as y where y.y = cast(year(p.registered_on) as varchar)) as year_read_through
from peer as p left join last_seen as l on l.ueiSAM = p.uei""")
    # Recipient identity only. The amount column is never selected: decisions cannot depend on it.
    run(f"""create temp table recipient as
select source, uei, recipient_id, recipient_level, name, {normalized_sql('name')} as name_key from (
  select 'peer' as source, uei, recipient_id, recipient_level, name from recipients_peer
  union all select 'selected', uei, recipient_id, recipient_level, name from recipients_selected)
semi join target using (uei)""")
    catalogs = inputs["catalogs"]
    newest = sorted(catalogs)[-1]
    for version, tables in catalogs.items():
        for table in CATALOG_TABLES:
            run(f"create view {version}_{table} as select * from read_parquet({_sql_path(tables[table])})")
        run(f"""create temp table {version}_owner as
select source_identifier as uei, list(distinct org_id order by org_id) as owners from {version}_identifiers
semi join target on target.uei = source_identifier where entity_kind = 'organization' and source_system = '{SYSTEM}'
group by 1""")
        run(f"""create temp table {version}_prior as
select uei, list(distinct ref order by ref) as prior from (
  select t.uei, 'claim:' || c.claim_id as ref from target as t join {version}_claims as c
    on c.source_system = '{SYSTEM}' and c.source_identifier = t.uei
  union all select t.uei, 'judgement:' || j.judgement_id from target as t join {version}_judgements as j
    on (j.left_source_system = '{SYSTEM}' and j.left_source_identifier = t.uei)
    or (j.right_source_system = '{SYSTEM}' and j.right_source_identifier = t.uei)
  union all select t.uei, 'queue:' || q.queue_id || ':' || q.category from target as t join {version}_queue as q
    on (q.left_source_system = '{SYSTEM}' and q.left_source_identifier = t.uei)
    or (q.right_source_system = '{SYSTEM}' and q.right_source_identifier = t.uei)) group by 1""")
    # Organizations the newest catalog already names the same way. A same-name SAM registrant is a possible
    # duplicate only in the same state (one name, many local registrations is normal); another kind of
    # organization is a possible cross-system link in any state, because most carry no state.
    # SEC issuer labels often abbreviate a legal suffix that SAM spells out. Keep the
    # legal form in the comparison (an LLC is not a Corp). This is a duplicate screen
    # only. Neither a name nor an unrelated trade name confers identifier ownership.
    run(f"create temp macro registered_key(k) as {registered_sql('k')}")
    run(f"""create temp table named as
select l.entity_id as org_id, registered_key({label}) as name_key, l.valid_through, o.org_kind, o.state, o.status
from {newest}_labels as l join {newest}_organizations as o on o.org_id = l.entity_id
where l.entity_kind = 'organization'
  and registered_key({label}) in (select registered_key(legal_key) from peer union select registered_key(dba_key) from peer)""")
    run("""create temp table same_name as
with names as (select uei, state, registered_key(legal_key) as legal_key, registered_key(dba_key) as dba_key from peer)
select p.uei,
  list(distinct n.org_id || '|' || n.org_kind || '|' || coalesce(n.state, '')
       order by n.org_id || '|' || n.org_kind || '|' || coalesce(n.state, ''))
    filter (where p.legal_key <> '' and n.name_key = p.legal_key and n.status = 'active' and n.valid_through is null
            and (n.org_kind <> 'sam_registrant' or n.state is not distinct from p.state)) as same_name_organizations,
  count(distinct n.org_id) filter (where p.legal_key <> '' and n.name_key = p.legal_key) as legal_name_organizations,
  count(distinct n.org_id) filter (where p.dba_key is not null and n.name_key = p.dba_key) as dba_name_organizations
from names as p join named as n on n.name_key in (p.legal_key, p.dba_key) group by 1""")
    run("""create temp table parentage as
select t.uei,
  list(distinct e.object_identifier order by e.object_identifier)
    filter (where e.hold is null and e.subject_identifier = t.uei and e.object_identifier <> t.uei) as parent_ueis,
  list(distinct e.object_identifier order by e.object_identifier)
    filter (where e.hold is not null and e.subject_identifier = t.uei and e.object_identifier <> t.uei)
    as held_parent_ueis,
  list(distinct e.hold order by e.hold)
    filter (where e.hold is not null and e.subject_identifier = t.uei and e.object_identifier <> t.uei)
    as held_parent_reasons,
  count(distinct e.subject_identifier)
    filter (where e.hold is null and e.object_identifier = t.uei and e.subject_identifier <> t.uei) as child_ueis,
  count(distinct e.subject_identifier)
    filter (where e.hold is not null and e.object_identifier = t.uei and e.subject_identifier <> t.uei)
    as held_child_ueis,
  list(distinct e.asserted_by order by e.asserted_by) as parent_asserters
from target as t join (
  select subject_identifier, object_identifier, asserted_by, cast(null as varchar) as hold from rl5_edges
  union all select subject_identifier, object_identifier, asserted_by,
    coalesce(nullif(trim(hold), ''), 'held') as hold from rl5_held) as e
  on t.uei in (e.subject_identifier, e.object_identifier) group by 1""")
    run(f"""create temp table parent_owner as
select p.uei, list(distinct i.org_id order by i.org_id) as parent_org_ids
from (select uei, unnest(parent_ueis) as parent from parentage) as p join {newest}_identifiers as i
  on i.source_system = '{SYSTEM}' and i.source_identifier = p.parent group by 1""")
    run(f"""create temp table held_parent_owner as
select p.uei, list(distinct i.org_id order by i.org_id) as held_parent_org_ids
from (select uei, unnest(held_parent_ueis) as parent from parentage) as p join {newest}_identifiers as i
  on i.source_system = '{SYSTEM}' and i.source_identifier = p.parent group by 1""")
    oldest = sorted(catalogs)[0]
    cursor = run(f"""
select p.* exclude (legal_key, dba_key), p.legal_key as _legal_key, s.structure, {_literal(peer_through)} as peer_through,
  {_literal(selected_through)} as selected_through,
  exists (select 1 from sam_selected as x where x.uei = p.uei) as in_selected,
  coalesce((select n from selected_year as y where y.y = year(p.registered_on)), 0) as selected_year_rows,
  (select read_on from selected_year as y where y.y = year(p.registered_on)) as selected_year_read_on,
  (select max(through) from year_read) as latest_read_through,
  f.* exclude (uei),
  coalesce(o.owners, []) as owners, coalesce(o0.owners, []) as owners_{oldest},
  list_distinct(coalesce(d.prior, []) || coalesce(d0.prior, [])) as prior_decisions,
  coalesce(n.same_name_organizations, []) as same_name_organizations,
  coalesce(n.legal_name_organizations, 0) as legal_name_organizations,
  coalesce(n.dba_name_organizations, 0) as dba_name_organizations,
  coalesce((select list(distinct x.uei order by x.uei) from sam_peer as x
     where p.legal_key <> '' and {normalized_sql('x.legal_business_name')} = p.legal_key and x.uei <> p.uei), [])
    as peer_same_name_ueis,
  coalesce((select list(distinct r.recipient_level order by r.recipient_level) from recipient as r
     where r.uei = p.uei and r.source = 'peer'), []) as recipient_levels_peer,
  coalesce((select list(distinct r.recipient_level order by r.recipient_level) from recipient as r
     where r.uei = p.uei and r.source = 'selected'), []) as recipient_levels_selected,
  coalesce((select bool_or(r.name_key = p.legal_key) from recipient as r where r.uei = p.uei), false)
    as recipient_name_agrees,
  coalesce((select list(distinct r.name order by r.name) from recipient as r
     where r.uei = p.uei and r.name_key <> p.legal_key), []) as recipient_other_names,
  coalesce(g.parent_ueis, []) as parent_ueis, coalesce(g.held_parent_ueis, []) as held_parent_ueis,
  coalesce(g.held_parent_reasons, []) as held_parent_reasons,
  coalesce(g.child_ueis, 0) as child_ueis, coalesce(g.held_child_ueis, 0) as held_child_ueis,
  coalesce(g.parent_asserters, []) as parent_asserters, coalesce(w.parent_org_ids, []) as parent_org_ids,
  coalesce(hw.held_parent_org_ids, []) as held_parent_org_ids
from peer as p left join structure as s using (structure_code) left join original_facts as f using (uei)
left join {newest}_owner as o using (uei) left join {oldest}_owner as o0 using (uei)
left join {newest}_prior as d using (uei) left join {oldest}_prior as d0 using (uei)
left join same_name as n using (uei) left join parentage as g using (uei)
left join parent_owner as w using (uei) left join held_parent_owner as hw using (uei)
order by p.uei""")
    columns = [item[0] for item in cursor.description]
    rows = [dict(zip(columns, values, strict=True)) for values in cursor.fetchall()]
    missing = {uei for uei, in run("select uei from target").fetchall()} - {row["uei"] for row in rows}
    latest_read_through, = run("select max(through) from year_read").fetchone()
    review_as_of = _resolve_as_of(as_of, inputs, peer_through, selected_through, latest_read_through)
    pattern = guards.system_pattern(SYSTEM)
    ledger_path = Path(ledger_pin["path"])
    ledger = load_ledger(ledger_path)
    if len(ledger.by_anchor) != ledger_pin["head_seq"] or ledger.head_sha256 != ledger_pin["head_sha256"]:
        raise ValueError(
            f"Loaded ledger {ledger_path} ends at seq={len(ledger.by_anchor)} sha256={ledger.head_sha256}, "
            f"pinned seq={ledger_pin['head_seq']} sha256={ledger_pin['head_sha256']}"
        )
    grammar = re.compile(pattern)
    # Apply the same-state same-name rule symmetrically across the review batch too so landing order never
    # changes which UEIs are held.
    by_name_state: dict[tuple[str, str | None], list[str]] = {}
    for row in rows:
        row["grammar_ok"] = bool(grammar.fullmatch(row["uei"]))
        if row["grammar_ok"] and row["legal_name"] and row["_legal_key"]:
            by_name_state.setdefault((registered_key(row["_legal_key"]), row["state"]), []).append(row["uei"])
    for row in rows:
        legal_key = registered_key(row.pop("_legal_key"))
        if row["grammar_ok"] and row["legal_name"] and legal_key:
            row["same_name_review_ueis"] = sorted(
                other for other in by_name_state.get((legal_key, row["state"]), ()) if other != row["uei"]
            )
        else:
            row["same_name_review_ueis"] = []
        # A relationship-source conflict is a question about a parent edge, not about who the UEI is: it is
        # reported beside the decision and does not hold it.
        edge_reviews = [ref for ref in row["prior_decisions"] if ref.endswith(":relationship-source-conflict")]
        row["prior_decisions"] = [ref for ref in row["prior_decisions"] if ref not in edge_reviews]
        row["parent_edge_reviews"] = edge_reviews
        row["ledger_id"] = ledger.by_anchor.get(("organization", SYSTEM, row["uei"]))
        row["as_of"] = review_as_of
        row["expired_as_of"] = is_expired_as_of(row, review_as_of)
        row["difference"], row["difference_explanation"] = source_difference(row)
        row["decision"], row["reasons"] = decide(row)
        row["identity_evidence"] = identity_evidence(row)
        row["registration_status"] = registration_status(row)
        row["recheck_on_refresh"] = row["registration_status"] != "active-at-last-retained-read"
        row["recipient_role"] = recipient_role(
            [*row["recipient_levels_peer"], *row["recipient_levels_selected"]],
            row["parent_ueis"], row["child_ueis"], row["held_parent_ueis"], row["held_child_ueis"],
        )
    # A UEI the peer table does not hold cannot be compared: an explicit rejection, never a silent drop.
    rejected = [{
        "uei": uei, "decision": "reject", "reasons": ["absent-from-peer-table"],
        "recheck_on_refresh": True, "as_of": review_as_of,
    } for uei in sorted(missing)]
    _write_registrations(rows, rejected, out_dir)
    candidates = _write_candidates(rows, inputs, originals, out_dir)
    run(f"""copy (select r.source, r.uei, r.recipient_id, r.recipient_level, r.name, r.name_key = p.legal_key as name_agrees
from recipient as r join peer as p using (uei) order by all)
to {_sql_path(out_dir / "recipients.csv")} (format csv, header)""")
    run(f"""copy (select s.ueiSAM as uei, s.original_sha256, c.through as original_through, s.record_index, s.line,
  s.registrationStatus, s.registrationDate, s.lastUpdateDate, s.registrationExpirationDate, s.activationDate,
  s.ueiStatus, s.publicDisplayFlag, s.exclusionStatusFlag, s.legalBusinessName, s.dbaName, s.state, s.city,
  s.entityStructureDesc, s.entityStartDate, s.ueiCreationDate
from seen as s join capture as c using (original_sha256) order by 1, 3)
to {_sql_path(out_dir / "original-observations.csv")} (format csv, header)""")
    run(f"copy (select * from capture order by through, original_sha256) "
        f"to {_sql_path(out_dir / 'captures.csv')} (format csv, header)")
    all_rows = [*rows, *rejected]
    summary = _comment_tables(con, inputs, all_rows, out_dir, peer_through=peer_through)
    summary |= {
        "review_ueis": len(all_rows),
        "as_of": str(review_as_of),
        "catalog_name_rule": "registered-key@1", "name_rule": NAME_RULE, "peer_through": str(peer_through), "selected_through": str(selected_through),
        "decisions": dict(Counter(row["decision"] for row in all_rows)),
        "reasons": dict(sorted(Counter(reason.split(":")[0] if reason.startswith("owned-by") else reason
                                       for row in all_rows for reason in row["reasons"]).items())),
        "identity_evidence_of_proposals": dict(sorted(Counter(
            row["identity_evidence"] for row in rows if row["decision"] == "propose_new_id").items())),
        "registration_status_of_proposals": dict(sorted(Counter(
            row["registration_status"] for row in rows if row["decision"] == "propose_new_id").items())),
        "expired_as_of": sum(bool(row["expired_as_of"]) for row in rows),
        "recheck_on_refresh": sum(bool(row["recheck_on_refresh"]) for row in all_rows),
        "mechanism": _mechanism(con, selected_through),
        "source_differences": dict(sorted(Counter(row["difference"] for row in rows).items())),
        "recipient_roles": dict(sorted(Counter(row["recipient_role"] for row in rows).items())),
        "in_selected_table": sum(row["in_selected"] for row in rows),
        "owned_in": {newest: sum(bool(row["owners"]) for row in rows),
                     oldest: sum(bool(row[f"owners_{oldest}"]) for row in rows)},
        "candidates": candidates,
        "inputs": {name: entry["sha256"] for name, entry in _pinned(inputs)},
        "originals_manifest": {
            "path": originals_pin["path"],
            "sha256": originals_pin["sha256"],
            "catalog_sha256": originals.get("catalog_sha256"),
        },
        "ledger": {
            "path": ledger_pin["path"],
            "head_seq": ledger_pin["head_seq"],
            "head_sha256": ledger_pin["head_sha256"],
            "head_file_sha256": file_sha256(head_path_for(ledger_path)),
        },
        "originals_read": len(orig_items),
        "originals_incomplete": sum(
            bool(item.get("truncated_at_eof"))
            or item.get("declared_total") is None
            or item.get("records", 0) < item.get("declared_total", 0)
            for item in orig_items
        ),
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n")
    return summary


def _mechanism(con: Any, selected_through: Any) -> dict[str, Any]:
    """Population counts behind the explanation: how often SAM re-dates a record, and how many records the
    latest retained current-year read holds that the selected table missed."""
    redated, into_latest_year = con.execute("""
select count(*), count(*) filter (where year(s.registered_on) = (select max(y) from selected_year))
from sam_peer as p join (select uei, max(try_cast(registration_date as date)) as registered_on from sam_selected
                         group by 1) as s using (uei)
where s.registered_on <> try_cast(p.registration_date as date)""").fetchone()
    latest = con.execute("select original_sha256, through from year_read order by through desc limit 1").fetchone()
    result = {"registrations_in_both_tables_with_a_changed_registration_date": redated,
              "of_which_moved_into_the_latest_registration_year": into_latest_year,
              "selected_year_read_estimates": [
                  {"year": year, "estimated_read_on": str(read_on), "retained_read_through": str(through)}
                  for year, read_on, through in con.execute("""
select s.y, s.read_on, max(r.through) from selected_year as s join year_read as r on r.y = cast(s.y as varchar)
where s.y < (select max(y) from selected_year) group by 1, 2 order by 1""").fetchall()]}
    if latest and selected_through is not None:
        cutoff = str(selected_through)
        table = con.execute("select path from capture_path where original_sha256 = ?", [latest[0]]).fetchone()[0]
        missed, activated_after = con.execute(f"""
select count(*), count(*) filter (where o.activationDate > ?)
from read_parquet({_sql_path(table)}) as o anti join sam_selected as s on s.uei = o.ueiSAM
where o.registrationDate <= ?""", [cutoff, cutoff]).fetchone()
        result |= {"latest_retained_read": {"original_sha256": latest[0], "through": str(latest[1])},
                   "its_records_registered_by_the_selected_cutoff_and_absent_from_the_selected_table": missed,
                   "of_which_activated_after_the_selected_cutoff": activated_after}
    return result


def _literal(value: Any) -> str:
    return "NULL" if value is None else f"DATE '{value}'"


LIST_COLUMNS = ("owners", "prior_decisions", "same_name_organizations", "same_name_review_ueis", "peer_same_name_ueis",
                "recipient_levels_peer", "recipient_levels_selected", "recipient_other_names", "parent_ueis",
                "held_parent_ueis", "held_parent_reasons", "parent_asserters", "parent_org_ids",
                "held_parent_org_ids", "parent_edge_reviews", "reasons")


def _write_registrations(rows: list[dict[str, Any]], rejected: list[dict[str, Any]], out_dir: Path) -> None:
    import pyarrow as pa
    import pyarrow.csv
    import pyarrow.parquet as pq

    if not rows:
        raise ValueError("No review UEI is present in the peer table; nothing to reconcile")
    flat = [{name: (json.dumps(row[name]) if isinstance(row.get(name), list) else row.get(name)) for name in rows[0]}
            for row in [*rows, *rejected]]
    list_columns = [name for name in rows[0] if name in LIST_COLUMNS or name.startswith("owners_")]
    for item in flat:
        for name in list_columns:
            item[name] = item[name] if item[name] is not None else "[]"
    table = pa.Table.from_pylist(flat)
    for position, column in enumerate(table.schema):  # an all-null column has no type of its own
        if pa.types.is_null(column.type):
            table = table.set_column(position, column.name, table[column.name].cast(pa.string()))
    pq.write_table(table, out_dir / "registrations.parquet", compression="zstd")
    pyarrow.csv.write_csv(table, out_dir / "registrations.csv")


def _write_candidates(rows: Sequence[Mapping[str, Any]], inputs: Mapping[str, Any], originals: Mapping[str, Any],
                      out_dir: Path) -> dict[str, Any]:
    """The proposals as P4 candidate records. A record a retained original holds cites it; others cite the peer."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    peer = inputs["files"]["sam_peer"]
    records = []
    for row in rows:
        if row["decision"] != "propose_new_id":
            continue
        verified = row["identity_evidence"] == "sam-original"
        digest = row["original_sha256"] if verified else peer["sha256"]
        dba = (row["original_dba_name"] if verified else row["dba_name"]) or None
        registrations = int(row.get("peer_rows") or 1)
        distinct_names = int(row.get("peer_distinct_legal_names") or 1)
        flags = "multi_eft_registrations" if registrations > 1 else ""
        records.append({
            "entity_kind": "organization", "source_system": SYSTEM, "source_identifier": row["uei"],
            "source_identifier_raw": row["uei"],
            "name": row["original_legal_name"] if verified else row["legal_name"],
            "attributes": json.dumps({"registrations": registrations, "distinct_names": distinct_names,
                                      "cage_codes": [row["cage_code"]] if row["cage_code"] else None,
                                      "dba_names": [dba] if dba else None, "state": row["state"], "ein": None},
                                     separators=(",", ":")),
            "flags": flags,
            "source_table": "sam.gov entity extract" if verified else "civictechdc-spicy-regs sam_entities",
            "locator": (f"sam-entity-extract@sha256:{digest}#" + json.dumps(
                {"record": row["record_index"], "line": row["line"]}, separators=(",", ":"))
                        if verified else f"civictechdc:sam_entities.parquet:uei={row['uei']}"),
            "provenance_url": None if verified else peer.get("url"),
            "provenance_sha256": digest,
            "provenance_version": f"{'sam-entity-extract' if verified else 'civictechdc-sam-entities'}@{digest[:12]}",
            "identifier_note": f"ss-yfoh {row['identity_evidence']}; {row['registration_status']}; registration "
                               f"last observed {row['original_through'] if verified else row['peer_through']}",
        })
    table = pa.Table.from_pylist(records, schema=pa.schema([(name, pa.string()) for name in CANDIDATE_COLUMNS]))
    path = out_dir / "candidates.parquet"
    pq.write_table(table, path, compression="zstd")
    return {"path": str(path), "sha256": file_sha256(path), "bytes": path.stat().st_size, "records": len(records)}


def _comment_tables(con: Any, inputs: Mapping[str, Any], rows: Sequence[Mapping[str, Any]], out_dir: Path,
                    *, peer_through: Any = None) -> dict[str, Any]:
    """Posts whose names matched a review UEI, with posting dates checked against the registration.

    Kept apart from the registration decisions: a lead says a name matched one registration, never who filed.
    `registered_on` is the registrationDate the peer recorded. SAM re-dates that field, so a post before it is
    not evidence the organization was unregistered then; it only means this record cannot date the name.
    """
    import pyarrow as pa

    run = con.execute
    run(f"attach {_sql_path(inputs['files']['comments_db'])} as bridge (read_only)")
    decided_schema = pa.schema([
        ("uei", pa.string()), ("decision", pa.string()), ("identity_evidence", pa.string()),
        ("registration_status", pa.string()), ("registered_on", pa.date32()), ("expires_on", pa.date32()),
        ("structure", pa.string()), ("legal_name_organizations", pa.int64()),
    ])
    con.register("decided", pa.Table.from_pylist([
        {"uei": row["uei"], "decision": row["decision"], "identity_evidence": row.get("identity_evidence"),
         "registration_status": row.get("registration_status"),
         "registered_on": row.get("registered_on"), "expires_on": row.get("expires_on"),
         "structure": row.get("structure"),
         "legal_name_organizations": row.get("legal_name_organizations", 0)} for row in rows], schema=decided_schema))
    if peer_through is None and rows:
        peer_through = rows[0].get("peer_through")
    # The posting date is the publisher's calendar date as written. Casting the timestamp instead would move a
    # midnight-UTC posting to the previous day on a machine west of Greenwich.
    run("""create temp table post as
select r.uei, r.key_hash, e.row_no, any_value(e.comment_id) as comment_id, any_value(e.docket_id) as docket_id,
  any_value(e.agency_code) as agency_code, any_value(try_cast(left(c.posted_date, 10) as date)) as posted_on,
  any_value(c.hold_reason) as hold_reason, bool_or(e.channel = 'organization') as stated_in_organization_field,
  list(distinct e.channel order by e.channel) as channels
from (select distinct uei, key_hash from review) as r join comment_evidence as e using (key_hash)
left join bridge.coverage as c using (row_no) group by 1, 2, 3""")
    held, = run("select count(distinct row_no) from post where hold_reason is not null").fetchone()
    run("delete from post where hold_reason is not null")  # a held post never becomes a lead
    run(f"""create temp table dated as
select p.* exclude (hold_reason), d.decision, d.identity_evidence, d.registration_status,
  case when p.posted_on is null then 'undated'
       when d.registered_on is null then 'no-recorded-registration'
       when p.posted_on < d.registered_on then 'before-recorded-registration'
       when p.posted_on > {_literal(peer_through)} then 'after-peer-snapshot'
       else 'after-recorded-registration' end as date_check
from post as p join decided as d using (uei)""")
    run("""create temp table lead as
select r.uei, r.key_hash,
  case when r.exact_legal_name = 'true' then 'legal-name-exact' when r.legal_name = 'true' then 'legal-name-variant'
       else 'dba-only' end as match_basis,
  cast(r.same_name_uei_options as integer) as registration_options, d.legal_name_organizations as catalog_same_name_organizations,
  d.decision, d.identity_evidence, d.registration_status, d.structure, d.registered_on, d.expires_on,
  count(distinct p.row_no) as posts, count(distinct p.docket_id) as dockets, count(distinct p.agency_code) as agencies,
  count(distinct p.row_no) filter (where p.stated_in_organization_field) as posts_stating_name,
  min(p.posted_on) as first_posted, max(p.posted_on) as last_posted,
  count(distinct p.row_no) filter (where p.date_check = 'before-recorded-registration') as posts_before_recorded_registration,
  count(distinct p.row_no) filter (where p.date_check = 'after-recorded-registration') as posts_after_recorded_registration,
  count(distinct p.row_no) filter (where p.date_check = 'after-peer-snapshot') as posts_after_peer_snapshot,
  count(distinct p.row_no) filter (where p.date_check = 'undated') as posts_undated,
  count(distinct p.row_no) filter (where p.date_check = 'no-recorded-registration') as posts_without_recorded_registration
from (select distinct uei, key_hash, exact_legal_name, legal_name, same_name_uei_options from review) as r
join decided as d using (uei) left join dated as p using (uei, key_hash) group by all""")
    run("""create temp table lead_status as
select *, case
  when decision = 'reject' then 'no-lead-registration-rejected'
  when decision = 'hold' then 'registration-held'
  when decision = 'existing_organization' then 'existing-organization-name'
  when registration_options > 1 or catalog_same_name_organizations > 0 then 'ambiguous-name'
  when match_basis = 'dba-only' then 'dba-only-lead'
  when structure = 'Sole Proprietorship' then 'personal-name-risk'
  when posts > 0 and posts = posts_before_recorded_registration then 'all-posts-predate-recorded-registration'
  else 'single-registration-lead' end as lead_status
from lead""")
    run(f"copy (select * from lead_status order by lead_status, dockets desc, posts desc, uei, key_hash) "
        f"to {_sql_path(out_dir / 'comment-leads.csv')} (format csv, header)")
    run(f"""copy (select d.*, s.lead_status, s.match_basis from dated as d join lead_status as s using (uei, key_hash)
order by d.row_no, d.uei, d.key_hash) to {_sql_path(out_dir / 'posts.parquet')} (format parquet, compression zstd)""")

    def counted(where: str = "true") -> dict[str, int]:
        posts, dockets, ueis = run(f"""select count(distinct d.row_no), count(distinct d.docket_id), count(distinct d.uei)
from dated as d join lead_status as s using (uei, key_hash) where {where}""").fetchone()
        return {"posts": posts, "dockets": dockets, "organizations": ueis}

    return {
        "posts_held_and_excluded": held,
        "comment_scope": counted(),
        "by_decision": {name: counted(f"d.decision = '{name}'") for name in DECISIONS},
        "by_lead_status": {status: counted(f"s.lead_status = '{status}'") for status, in run(
            "select distinct lead_status from lead_status order by 1").fetchall()},
        "proposals_by_identity_evidence": {
            tier: counted(f"d.decision = 'propose_new_id' and d.identity_evidence = '{tier}'")
            for tier, in run(
                "select distinct identity_evidence from decided "
                "where decision = 'propose_new_id' and identity_evidence is not null order by 1").fetchall()},
        "proposals_by_registration_status": {
            status: counted(f"d.decision = 'propose_new_id' and d.registration_status = '{status}'")
            for status, in run(
                "select distinct registration_status from decided "
                "where decision = 'propose_new_id' and registration_status is not null order by 1").fetchall()},
        "single_registration_leads_by_date": {check: counted(
            f"s.lead_status = 'single-registration-lead' and d.date_check = '{check}'") for check, in run(
            "select distinct date_check from dated order by 1").fetchall()},
        "name_groups": run("select count(distinct key_hash) from lead").fetchone()[0],
        "posts_with_more_than_one_review_uei": run(
            "select count(*) from (select row_no from dated group by 1 having count(distinct uei) > 1)").fetchone()[0],
    }


# --- Replay ---------------------------------------------------------------------------------------------------


def replay(candidates: Path, reserved: Iterable[tuple[str, str]], ledger_path: Path, scratch: Path | None = None,
           *, originals_pin: Mapping[str, Any] | None = None, ledger_pin: Mapping[str, Any] | None = None
           ) -> dict[str, Any]:
    """Land the candidates through the registrant landing and issue their anchors on a scratch ledger, twice.

    `reserved` is every (system, value) an organization already owns. The shared ledger at `ledger_path` is only
    read and copied; the IDs issued on the copy are discarded with it, so nothing here is an issued ID.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicyentities import guards
    from spicyentities.bundles import BundleFile, Pins
    from spicyentities.landing_registrants import BULK_SYSTEMS, EIN_SOURCE, SOURCE, land_registrants
    from spicyentities.ledger import STORE_ENV, copy_ledger, head_path_for, issue, load_ledger

    if ledger_pin is not None:
        verified_ledger = _verify_ledger_pin(ledger_pin)
        if Path(verified_ledger["path"]).resolve() != ledger_path.resolve():
            raise ValueError(f"Ledger pin path {verified_ledger['path']} does not match {ledger_path}")
    originals_manifest: dict[str, Any] | None = None
    if originals_pin is not None:
        if (not isinstance(originals_pin, Mapping) or not isinstance(originals_pin.get("path"), str)
                or not isinstance(originals_pin.get("sha256"), str) or not originals_pin["sha256"]):
            raise ValueError("Input originals must be a digest-pinned mapping with 'path' and 'sha256'")
        orig_path = Path(originals_pin["path"])
        if not orig_path.is_file():
            raise ValueError(f"Input originals is missing: {orig_path}")
        if (found := file_sha256(orig_path)) != originals_pin["sha256"]:
            raise ValueError(f"Input originals differs from its pin: {orig_path} is {found}, pinned {originals_pin['sha256']}")
        originals_manifest = {"path": str(orig_path), "sha256": originals_pin["sha256"]}

    own_scratch = scratch is None
    scratch = scratch or Path(tempfile.mkdtemp(prefix="sam-reconcile-replay-"))
    scratch.mkdir(parents=True, exist_ok=True)
    try:
        ein = scratch / "ein.parquet"
        pq.write_table(pa.table({name: pa.array([], pa.string()) for name in (
            "source_identifier", "name", "attributes", "flags", "locator")}), ein)
        pins = Pins({name: BundleFile(name, "ss-yfoh", path, file_sha256(path), path.stat().st_size, None, "")
                     for name, path in ((SOURCE, candidates), (EIN_SOURCE, ein))}, (str(scratch), file_sha256(candidates)))
        landing = land_registrants({system: guards.system_pattern(system) for system in BULK_SYSTEMS},
                                   frozenset(reserved), pins)
        anchors = [("organization", system, value) for system, value in zip(
            landing.entities["anchor_system"].to_pylist(), landing.entities["anchor_identifier"].to_pylist(), strict=True)]
        head_path = head_path_for(ledger_path)
        before = head_path.read_bytes()
        head_before = json.loads(before)
        shared = load_ledger(ledger_path)
        if len(shared.by_anchor) != head_before["seq"] or shared.head_sha256 != head_before["sha256"]:
            raise ValueError(
                f"Loaded ledger {ledger_path} ends at seq={len(shared.by_anchor)} sha256={shared.head_sha256}, "
                f"head.json pinned seq={head_before['seq']} sha256={head_before['sha256']}"
            )
        already = [anchor for anchor in anchors if anchor in shared.by_anchor]
        tail = copy_ledger(scratch / "ledger", ledger_path)
        # The copy keeps its own store of links. A store override would point its writes (a shard rotation) at the
        # shared store, so the override is lifted while the copy is written and restored after.
        override = os.environ.pop(STORE_ENV, None)
        try:
            first = issue(anchors, tail)
            second = issue(anchors, tail)
            copy = load_ledger(tail)
        finally:
            if override is not None:
                os.environ[STORE_ENV] = override
        result = {
            "candidate_records": pq.read_metadata(candidates).num_rows,
            "entities_landed": landing.entities.num_rows,
            "queued_by_landing": len(landing.queue),
            "anchors_already_issued_in_shared_ledger": len(already),
            "first_pass_ids_issued": len(first),
            "second_pass_ids_issued": len(second),
            "ids_issued_twice": len(first) - len(set(first)),
            "scratch_ids_colliding_with_shared": len(set(first) & set(shared.by_anchor.values())),
            "shared_ledger_ids": len(shared.by_anchor),
            "scratch_ledger_ids": len(copy.by_anchor),
            "shared_ledger_head_unchanged": head_path.read_bytes() == before,
            "ledger": {
                "path": str(ledger_path),
                "head_seq": head_before["seq"],
                "head_sha256": head_before["sha256"],
                "head_file_sha256": sha256(before).hexdigest(),
            },
            "originals_manifest": originals_manifest,
        }
        result["ok"] = (result["entities_landed"] == result["candidate_records"] == result["first_pass_ids_issued"]
                        and not result["queued_by_landing"] and not result["second_pass_ids_issued"]
                        and not result["ids_issued_twice"] and not result["anchors_already_issued_in_shared_ledger"]
                        and not result["scratch_ids_colliding_with_shared"]
                        and result["scratch_ledger_ids"] == result["shared_ledger_ids"] + result["candidate_records"]
                        and result["shared_ledger_head_unchanged"])
        return result
    finally:
        if own_scratch:
            shutil.rmtree(scratch, ignore_errors=True)


def reserved_identifiers(identifiers: Path) -> frozenset[tuple[str, str]]:
    """Every (system, value) an organization owns in a catalog's `linked/entity-identifiers`."""
    import duckdb

    return frozenset(duckdb.connect().execute(
        "select source_system, source_identifier from read_parquet(?) where entity_kind = 'organization'",
        [str(identifiers)]).fetchall())


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m spicyentities.sam_reconcile", description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    scan = commands.add_parser("originals", help="read the retained SAM.gov originals into registration tables")
    scan.add_argument("--catalog", type=Path, required=True, help="the selected source catalog index.sqlite")
    scan.add_argument("--out", type=Path, required=True)
    run = commands.add_parser("run", help="compare every review UEI and write the decision tables")
    run.add_argument("--inputs", type=Path, required=True, help="digest-pinned inputs JSON")
    run.add_argument("--out", type=Path, required=True)
    run.add_argument("--as-of", default=None, help="review as-of date (YYYY-MM-DD) for expired_as_of")
    again = commands.add_parser("replay", help="land the candidates and issue on a scratch ledger copy, twice")
    again.add_argument("--inputs", type=Path, required=True)
    again.add_argument("--candidates", type=Path, required=True)
    again.add_argument("--out", type=Path, required=True, help="where to write replay.json")
    args = parser.parse_args(argv)
    if args.command == "originals":
        manifest = scan_originals(args.catalog, args.out)
        print(json.dumps({"originals": len(manifest["originals"]), "not_read": manifest["not_read"]}))
        return 0
    if args.command == "run":
        print(json.dumps(reconcile(args.inputs, args.out, as_of=args.as_of), indent=2, default=str))
        return 0
    inputs = load_inputs(args.inputs)
    newest = sorted(inputs["catalogs"])[-1]
    result = replay(
        args.candidates,
        reserved_identifiers(Path(inputs["catalogs"][newest]["identifiers"]["path"])),
        Path(inputs["ledger"]["path"]),
        originals_pin=inputs["originals"],
        ledger_pin=inputs["ledger"],
    )
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
