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
shows (`active-at-last-retained-read` or `not-listed-at-later-reads`), and every proposal that is not
active in a retained original carries `recheck_on_refresh`.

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
from hashlib import sha256
from pathlib import Path
from typing import Any

from spicyentities.names import NAME_RULE, normalized_sql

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
    """The inputs file, with every named file checked against its digest (a missing or changed file refuses)."""
    inputs = json.loads(path.read_text())
    for name, entry in _pinned(inputs):
        file = Path(entry["path"])
        if not file.is_file():
            raise ValueError(f"Input {name} is missing: {file}")
        if (found := file_sha256(file)) != entry["sha256"]:
            raise ValueError(f"Input {name} differs from its pin: {file} is {found}, pinned {entry['sha256']}")
    return inputs


def _pinned(inputs: Mapping[str, Any]) -> Iterator[tuple[str, Mapping[str, str]]]:
    yield from inputs["files"].items()
    for version, tables in inputs["catalogs"].items():
        for table in CATALOG_TABLES:
            yield f"{version}:{table}", tables[table]


# --- Retained SAM.gov originals -------------------------------------------------------------------------------


def original_records(path: Path) -> Iterator[tuple[int, int, dict[str, Any]]]:
    """Yield (record index, first line, record) from a SAM entity extract, read as a stream.

    SAM publishes `{"totalRecords": n, "entityData": [...]}` pretty-printed with each record's braces at four
    spaces, so one record is parsed at a time and a 1.5 GB extract never has to fit in memory. The first item
    yielded is `(-1, 0, {"totalRecords": n})`.
    """
    with path.open("rb") as handle:
        opener = gzip.open if handle.read(2) == b"\x1f\x8b" else open
    buffer: list[str] | None = None
    start = index = 0
    declared = False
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
    if not out.exists():
        # The raw store keeps one representation per original digest; a "gzip" encoding is its own wrapper.
        found = sha256()
        with (gzip.open if encoding == "gzip" else open)(path, "rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                found.update(chunk)
        if found.hexdigest() != digest:
            raise ValueError(f"Original {path} is {found.hexdigest()}, catalogued as {digest}")
        columns: dict[str, list[Any]] = {name: [] for name in ORIGINAL_COLUMNS}
        declared = None
        for index, line, record in original_records(Path(path)):
            if index < 0:
                declared = record["totalRecords"]
                continue
            for name, value in registration_row(index, line, record).items():
                columns[name].append(value)
        table = pa.table({name: pa.array(values, pa.int64() if name in ("record_index", "line") else pa.string())
                          for name, values in columns.items()})
        table = table.replace_schema_metadata({"original_sha256": digest, "declared_total": str(declared),
                                               "path": path})
        partial = out.with_suffix(".partial")
        pq.write_table(table, partial, compression="zstd")
        partial.rename(out)
    meta = pq.read_schema(out).metadata
    return {"sha256": digest, "path": path, "declared_total": int(meta[b"declared_total"].decode()),
            "records": pq.read_metadata(out).num_rows, "table": str(out), "table_sha256": file_sha256(out)}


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
        if str(row["original_registered_on"]) != str(row["registered_on"]):
            return "reactivated-after-selected-read", peer + seen + (
                f" SAM moved its registrationDate from {year} to {str(row['original_registered_on'])[:4]}. The "
                f"selected table reads one registration year at a time and its newest rows stop at "
                f"{row['selected_through']}, so the record fell between two reads.")
        return "captured-not-selected", peer + seen + " The selected table still does not hold it."
    later = f" No retained current-year read lists it either (the last runs through {row['latest_read_through']})."
    if row["year_reads_without"]:
        return "not-listed-at-retained-year-read", peer + (
            f" The retained SAM.gov read of registration year {year} (updated through {row['year_read_through']}) "
            "does not list it.") + later + pending
    return "not-listed-at-selected-year-read", peer + (
        f" The selected table read registration year {year} on about {row['selected_year_read_on']} "
        f"({row['selected_year_rows']} rows) and does not hold it; that read's original is not retained.") + later + pending


def decide(row: Mapping[str, Any]) -> tuple[str, list[str]]:
    """One registration decision and its reasons, from registration evidence only (no comment, no amount)."""
    if row["owners"] or row["ledger_id"]:
        return "existing_organization", [*(f"owned-by:{owner}" for owner in row["owners"]),
                                         *(["anchor-already-issued"] if row["ledger_id"] else [])]
    if not row["grammar_ok"]:
        return "reject", ["grammar-misfit"]
    if not row["legal_name"]:
        return "reject", ["blank-legal-name"]
    holds = []
    if row["peer_rows"] != 1:
        holds.append("peer-records-disagree")
    if row["original_name_differs"]:
        holds.append("renamed-in-original")
    if row["exclusion_flag"] == "Y":
        holds.append("exclusion-flag")
    if row["same_name_organizations"]:
        holds.append("same-name-existing-organization")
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
    if row["original_captures"] and not row["later_captures_without"] and row["original_status"] == "Active":
        return "active-at-last-retained-read"
    return "not-listed-at-later-reads"


def recipient_role(levels: Sequence[str], parents: Sequence[str], children: int) -> str:
    """USAspending's view of the UEI. Levels: R a recipient with no parent data, P a parent, C a child."""
    held = set(levels)
    if not held and not parents and not children:
        return "not-listed"
    if parents:
        return "subsidiary"
    if children:
        return "parent"
    if {"P", "C"} <= held:
        return "own-parent"
    if "C" in held:
        return "child-parent-not-retained"
    if "P" in held:
        return "parent"
    return "recipient"


# --- The comparison -------------------------------------------------------------------------------------------


def _sql_path(entry: Mapping[str, str]) -> str:
    return "'" + str(entry["path"]).replace("'", "''") + "'"


def reconcile(inputs_path: Path, out_dir: Path) -> dict[str, Any]:
    """Compare every review UEI across the pinned inputs and write the decision tables. Returns the summary."""
    import duckdb
    import pyarrow as pa

    from spicyentities import guards
    from spicyentities.ledger import load_ledger

    inputs = load_inputs(inputs_path)
    files = inputs["files"]
    out_dir.mkdir(parents=True, exist_ok=True)
    originals = json.loads(Path(inputs["originals"]).read_text())
    for original in originals["originals"]:
        if file_sha256(Path(original["table"])) != original["table_sha256"]:
            raise ValueError(f"Original table {original['table']} differs from the originals manifest")
    con = duckdb.connect(config={"threads": 3, "memory_limit": "4GB"})
    run = con.execute
    legal, dba, label = (normalized_sql(expr) for expr in ("legal_business_name", "dba_name", "l.label"))
    run(f"create view review as select * from read_csv({_sql_path(files['review'])}, all_varchar = true)")
    run("create temp table target as select distinct uei from review")
    for alias in ("sam_peer", "sam_selected", "recipients_peer", "recipients_selected", "comment_evidence",
                  "rl5_edges", "rl5_held"):
        run(f"create view {alias} as select * from read_parquet({_sql_path(files[alias])})")
    run(f"""create temp table peer as
select uei, nullif(trim(legal_business_name), '') as legal_name, nullif(trim(dba_name), '') as dba_name, cage_code,
  entity_structure_desc as structure_code, state, city, registration_status as status_label,
  try_cast(registration_date as date) as registered_on, try_cast(registration_expiration_date as date) as expires_on,
  exclusion_status_flag as exclusion_flag, {legal} as legal_key, nullif({dba}, '') as dba_key,
  count(*) over (partition by uei) as peer_rows
from sam_peer semi join target using (uei)
qualify row_number() over (partition by uei order by registration_expiration_date desc) = 1""")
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
    paths = ", ".join("'" + item["table"].replace("'", "''") + "'" for item in originals["originals"])
    run(f"""create temp table capture as
select regexp_extract(filename, '([0-9a-f]{{64}})', 1) as original_sha256, count(*) as records,
  max(lastUpdateDate) as through, min(left(registrationDate, 4)) as first_year, max(left(registrationDate, 4)) as last_year
from read_parquet([{paths}], filename = true) group by 1""")
    con.register("capture_path", pa.table({
        "original_sha256": [item["sha256"] for item in originals["originals"]],
        "path": [item["table"] for item in originals["originals"]]}))
    run(f"""create temp table seen as
select regexp_extract(o.filename, '([0-9a-f]{{64}})', 1) as original_sha256, o.* exclude (filename),
  {normalized_sql('o.legalBusinessName')} as legal_key
from read_parquet([{paths}], filename = true) as o semi join target as t on t.uei = o.ueiSAM""")
    run("""create temp table last_seen as
select s.*, c.through from seen as s join capture as c using (original_sha256)
qualify row_number() over (partition by s.ueiSAM order by c.through desc, s.lastUpdateDate desc) = 1""")
    # A read of one registration year: every record registered in that year, and enough of them to be the year.
    run(f"""create temp table year_read as
select original_sha256, through, first_year as y from capture
where first_year = last_year and records >= {YEAR_READ_MIN_RECORDS}""")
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
    run(f"""create temp table named as
select l.entity_id as org_id, l.label_kind, {label} as name_key, l.valid_through, o.org_kind, o.state, o.status
from {newest}_labels as l join {newest}_organizations as o on o.org_id = l.entity_id
where l.entity_kind = 'organization' and {label} in (select legal_key from peer union select dba_key from peer)""")
    run("""create temp table same_name as
select p.uei,
  list(distinct n.org_id || '|' || n.org_kind || '|' || coalesce(n.state, '')
       order by n.org_id || '|' || n.org_kind || '|' || coalesce(n.state, ''))
    filter (where n.name_key = p.legal_key and n.status = 'active' and n.valid_through is null
            and (n.org_kind <> 'sam_registrant' or n.state is not distinct from p.state)) as same_name_organizations,
  count(distinct n.org_id) filter (where n.name_key = p.legal_key) as legal_name_organizations,
  count(distinct n.org_id) filter (where n.name_key = p.dba_key) as dba_name_organizations
from peer as p join named as n on n.name_key in (p.legal_key, p.dba_key) group by 1""")
    run("""create temp table parentage as
select t.uei,
  list(distinct e.object_identifier order by e.object_identifier)
    filter (where e.subject_identifier = t.uei and e.object_identifier <> t.uei) as parent_ueis,
  count(distinct e.subject_identifier) filter (where e.object_identifier = t.uei and e.subject_identifier <> t.uei)
    as child_ueis,
  list(distinct e.asserted_by order by e.asserted_by) as parent_asserters
from target as t join (
  select subject_identifier, object_identifier, asserted_by from rl5_edges
  union all select subject_identifier, object_identifier, asserted_by from rl5_held) as e
  on t.uei in (e.subject_identifier, e.object_identifier) group by 1""")
    run(f"""create temp table parent_owner as
select p.uei, list(distinct i.org_id order by i.org_id) as parent_org_ids
from (select uei, unnest(parent_ueis) as parent from parentage) as p join {newest}_identifiers as i
  on i.source_system = '{SYSTEM}' and i.source_identifier = p.parent group by 1""")
    oldest = sorted(catalogs)[0]
    cursor = run(f"""
select p.* exclude (legal_key, dba_key), s.structure, {_literal(peer_through)} as peer_through,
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
  (select list(distinct x.uei order by x.uei) from sam_peer as x
     where {normalized_sql('x.legal_business_name')} = p.legal_key and x.uei <> p.uei) as peer_same_name_ueis,
  coalesce((select list(distinct r.recipient_level order by r.recipient_level) from recipient as r
     where r.uei = p.uei and r.source = 'peer'), []) as recipient_levels_peer,
  coalesce((select list(distinct r.recipient_level order by r.recipient_level) from recipient as r
     where r.uei = p.uei and r.source = 'selected'), []) as recipient_levels_selected,
  coalesce((select bool_or(r.name_key = p.legal_key) from recipient as r where r.uei = p.uei), false)
    as recipient_name_agrees,
  coalesce((select list(distinct r.name order by r.name) from recipient as r
     where r.uei = p.uei and r.name_key <> p.legal_key), []) as recipient_other_names,
  coalesce(g.parent_ueis, []) as parent_ueis, coalesce(g.child_ueis, 0) as child_ueis,
  coalesce(g.parent_asserters, []) as parent_asserters, coalesce(w.parent_org_ids, []) as parent_org_ids
from peer as p left join structure as s using (structure_code) left join original_facts as f using (uei)
left join {newest}_owner as o using (uei) left join {oldest}_owner as o0 using (uei)
left join {newest}_prior as d using (uei) left join {oldest}_prior as d0 using (uei)
left join same_name as n using (uei) left join parentage as g using (uei) left join parent_owner as w using (uei)
order by p.uei""")
    columns = [item[0] for item in cursor.description]
    rows = [dict(zip(columns, values, strict=True)) for values in cursor.fetchall()]
    missing = {uei for uei, in run("select uei from target").fetchall()} - {row["uei"] for row in rows}
    pattern = guards.system_pattern(SYSTEM)
    ledger = load_ledger(Path(inputs["ledger"]))
    grammar = re.compile(pattern)
    for row in rows:
        # A relationship-source conflict is a question about a parent edge, not about who the UEI is: it is
        # reported beside the decision and does not hold it.
        edge_reviews = [ref for ref in row["prior_decisions"] if ref.endswith(":relationship-source-conflict")]
        row["prior_decisions"] = [ref for ref in row["prior_decisions"] if ref not in edge_reviews]
        row["parent_edge_reviews"] = edge_reviews
        row["grammar_ok"] = bool(grammar.fullmatch(row["uei"]))
        row["ledger_id"] = ledger.by_anchor.get(("organization", SYSTEM, row["uei"]))
        row["difference"], row["difference_explanation"] = source_difference(row)
        row["decision"], row["reasons"] = decide(row)
        row["identity_evidence"] = identity_evidence(row)
        row["registration_status"] = registration_status(row)
        row["recheck_on_refresh"] = row["registration_status"] != "active-at-last-retained-read"
        row["recipient_role"] = recipient_role(
            [*row["recipient_levels_peer"], *row["recipient_levels_selected"]], row["parent_ueis"], row["child_ueis"])
    # A UEI the peer table does not hold cannot be compared: an explicit rejection, never a silent drop.
    rejected = [{"uei": uei, "decision": "reject", "reasons": ["absent-from-peer-table"]} for uei in sorted(missing)]
    _write_registrations(rows, rejected, out_dir)
    candidates = _write_candidates(rows, inputs, originals, out_dir)
    run(f"""copy (select r.source, r.uei, r.recipient_id, r.recipient_level, r.name, r.name_key = p.legal_key as name_agrees
from recipient as r join peer as p using (uei) order by all)
to '{out_dir / "recipients.csv"}' (format csv, header)""")
    run(f"""copy (select s.ueiSAM as uei, s.original_sha256, c.through as original_through, s.record_index, s.line,
  s.registrationStatus, s.registrationDate, s.lastUpdateDate, s.registrationExpirationDate, s.activationDate,
  s.ueiStatus, s.publicDisplayFlag, s.exclusionStatusFlag, s.legalBusinessName, s.dbaName, s.state, s.city,
  s.entityStructureDesc, s.entityStartDate, s.ueiCreationDate
from seen as s join capture as c using (original_sha256) order by 1, 3)
to '{out_dir / "original-observations.csv"}' (format csv, header)""")
    run(f"copy (select * from capture order by through, original_sha256) to '{out_dir / 'captures.csv'}' (format csv, header)")
    summary = _comment_tables(con, inputs, rows, out_dir)
    summary |= {
        "review_ueis": len(rows) + len(rejected),
        "name_rule": NAME_RULE, "peer_through": str(peer_through), "selected_through": str(selected_through),
        "decisions": dict(Counter(row["decision"] for row in rows) + Counter(item["decision"] for item in rejected)),
        "reasons": dict(sorted(Counter(reason.split(":")[0] if reason.startswith("owned-by") else reason
                                       for row in rows for reason in row["reasons"]).items())),
        "identity_evidence_of_proposals": dict(sorted(Counter(
            row["identity_evidence"] for row in rows if row["decision"] == "propose_new_id").items())),
        "registration_status_of_proposals": dict(sorted(Counter(
            row["registration_status"] for row in rows if row["decision"] == "propose_new_id").items())),
        "recheck_on_refresh": sum(row["recheck_on_refresh"] for row in rows),
        "mechanism": _mechanism(con, selected_through),
        "source_differences": dict(sorted(Counter(row["difference"] for row in rows).items())),
        "recipient_roles": dict(sorted(Counter(row["recipient_role"] for row in rows).items())),
        "in_selected_table": sum(row["in_selected"] for row in rows),
        "owned_in": {newest: sum(bool(row["owners"]) for row in rows),
                     oldest: sum(bool(row[f"owners_{oldest}"]) for row in rows)},
        "candidates": candidates,
        "inputs": {name: entry["sha256"] for name, entry in _pinned(inputs)},
        "originals_read": len(originals["originals"]),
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
    if latest:
        table = con.execute("select path from capture_path where original_sha256 = ?", [latest[0]]).fetchone()[0]
        missed, activated_after = con.execute(f"""
select count(*), count(*) filter (where o.activationDate > '{selected_through}')
from read_parquet('{table}') as o anti join sam_selected as s on s.uei = o.ueiSAM
where o.registrationDate <= '{selected_through}'""").fetchone()
        result |= {"latest_retained_read": {"original_sha256": latest[0], "through": str(latest[1])},
                   "its_records_registered_by_the_selected_cutoff_and_absent_from_the_selected_table": missed,
                   "of_which_activated_after_the_selected_cutoff": activated_after}
    return result


def _literal(value: Any) -> str:
    return "NULL" if value is None else f"DATE '{value}'"


LIST_COLUMNS = ("owners", "prior_decisions", "same_name_organizations", "peer_same_name_ueis", "recipient_levels_peer",
                "recipient_levels_selected", "recipient_other_names", "parent_ueis", "parent_asserters",
                "parent_org_ids", "parent_edge_reviews", "reasons")


def _write_registrations(rows: list[dict[str, Any]], rejected: list[dict[str, Any]], out_dir: Path) -> None:
    import pyarrow as pa
    import pyarrow.csv
    import pyarrow.parquet as pq

    if not rows:
        raise ValueError("No review UEI is present in the peer table; nothing to reconcile")
    flat = [{name: (json.dumps(row[name]) if isinstance(row.get(name), list) else row.get(name)) for name in rows[0]}
            for row in [*rows, *rejected]]
    for item in flat:
        for name in LIST_COLUMNS:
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
        records.append({
            "entity_kind": "organization", "source_system": SYSTEM, "source_identifier": row["uei"],
            "source_identifier_raw": row["uei"],
            "name": row["original_legal_name"] if verified else row["legal_name"],
            "attributes": json.dumps({"registrations": 1, "distinct_names": 1,
                                      "cage_codes": [row["cage_code"]] if row["cage_code"] else None,
                                      "dba_names": [dba] if dba else None, "state": row["state"], "ein": None},
                                     separators=(",", ":")),
            "flags": "",
            "source_table": "sam.gov entity extract" if verified else "civictechdc-spicy-regs sam_entities",
            "locator": (f"sam-entity-extract@sha256:{digest}#" + json.dumps(
                {"record": row["record_index"], "line": row["line"]}, separators=(",", ":"))
                        if verified else f"sam_entities.parquet:uei={row['uei']}"),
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


def _comment_tables(con: Any, inputs: Mapping[str, Any], rows: Sequence[Mapping[str, Any]], out_dir: Path
                    ) -> dict[str, Any]:
    """Posts whose names matched a review UEI, with posting dates checked against the registration.

    Kept apart from the registration decisions: a lead says a name matched one registration, never who filed.
    `registered_on` is the registrationDate the peer recorded. SAM re-dates that field, so a post before it is
    not evidence the organization was unregistered then; it only means this record cannot date the name.
    """
    import pyarrow as pa

    run = con.execute
    database = str(inputs["files"]["comments_db"]["path"]).replace("'", "''")
    run(f"attach '{database}' as bridge (read_only)")
    con.register("decided", pa.Table.from_pylist([
        {"uei": row["uei"], "decision": row["decision"], "identity_evidence": row["identity_evidence"],
         "registration_status": row["registration_status"],
         "registered_on": row["registered_on"], "expires_on": row["expires_on"], "structure": row["structure"],
         "legal_name_organizations": row["legal_name_organizations"]} for row in rows]))
    peer_through = rows[0]["peer_through"]
    # The posting date is the publisher's calendar date as written. Casting the timestamp instead would move a
    # midnight-UTC posting to the previous day on a machine west of Greenwich.
    run(f"""create temp table post as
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
       when p.posted_on < d.registered_on then 'before-recorded-registration'
       when p.posted_on > {_literal(peer_through)} then 'after-peer-snapshot'
       else 'after-recorded-registration' end as date_check
from post as p join decided as d using (uei)""")
    run(f"""create temp table lead as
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
  count(distinct p.row_no) filter (where p.date_check = 'undated') as posts_undated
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
        f"to '{out_dir / 'comment-leads.csv'}' (format csv, header)")
    run(f"""copy (select d.*, s.lead_status, s.match_basis from dated as d join lead_status as s using (uei, key_hash)
order by d.row_no, d.uei, d.key_hash) to '{out_dir / 'posts.parquet'}' (format parquet, compression zstd)""")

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
            for tier, in run("select distinct identity_evidence from decided order by 1").fetchall()},
        "proposals_by_registration_status": {
            status: counted(f"d.decision = 'propose_new_id' and d.registration_status = '{status}'")
            for status, in run("select distinct registration_status from decided order by 1").fetchall()},
        "single_registration_leads_by_date": {check: counted(
            f"s.lead_status = 'single-registration-lead' and d.date_check = '{check}'") for check, in run(
            "select distinct date_check from dated order by 1").fetchall()},
        "name_groups": run("select count(distinct key_hash) from lead").fetchone()[0],
        "posts_with_more_than_one_review_uei": run(
            "select count(*) from (select row_no from dated group by 1 having count(distinct uei) > 1)").fetchone()[0],
    }


# --- Replay ---------------------------------------------------------------------------------------------------


def replay(candidates: Path, reserved: Iterable[tuple[str, str]], ledger_path: Path, scratch: Path | None = None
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
        before = head_path_for(ledger_path).read_bytes()
        shared = load_ledger(ledger_path)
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
            "shared_ledger_head_unchanged": head_path_for(ledger_path).read_bytes() == before,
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
        print(json.dumps(reconcile(args.inputs, args.out), indent=2, default=str))
        return 0
    inputs = load_inputs(args.inputs)
    newest = sorted(inputs["catalogs"])[-1]
    result = replay(args.candidates, reserved_identifiers(Path(inputs["catalogs"][newest]["identifiers"]["path"])),
                    Path(inputs["ledger"]))
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
