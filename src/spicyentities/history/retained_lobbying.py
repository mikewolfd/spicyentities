"""Compare verified LDA filing pages to the private civic selection, without issuing IDs."""

import argparse
from collections import Counter
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa

from spicyentities import guards
from spicyentities.guards import system_pattern
from spicyentities.relationships import require_allowed
from . import civic, inputs, model
from .runner import lit

# Exact identifier systems this reader validates via `guards.system_pattern`.
GUARD_SYSTEMS: tuple[str, ...] = ("lda_client", "lda_registrant")

FAMILY = "family:lobbying-filings"
ROUTE = civic._API["lobbying-filings"]
ADDRESS = "address_line1,address_line2,city,region,postal_code,country"
FIELDS = (
    civic._fields("url,filing_uuid,dt_posted," + civic._FILING_ADDRESS)
    + f",registrant STRUCT({civic._fields('id,name,' + civic._ADDRESS)}),"
    + f"client STRUCT({civic._fields('id,name,state,country')}),"
    + f"affiliated_organizations STRUCT({civic._fields('name,' + civic._ADDRESS)})[],"
    + f"foreign_entities STRUCT({civic._fields('name,address,city,state,country')})[]"
)


def _pinned(path, sha):
    if inputs.digest(path) != inputs.bare(sha):
        raise ValueError(f"changed pin {path}")
    return json.loads(path.read_bytes())


def _body(raw, row):
    sha = inputs.bare(row["source_sha256"])
    suffix = {"gzip": ".gz", "raw": ""}[row["encoding"]]
    expected = f"objects/sha256/{sha[:2]}/{sha}{suffix}"
    if row["object"] != expected:
        raise ValueError("noncanonical raw path")
    data = (raw / expected).read_bytes()
    if len(data) != row["bytes"] or hashlib.sha256(data).hexdigest() != inputs.bare(row["sha256"]):
        raise ValueError(f"changed stored object {sha}")
    decoded = gzip.decompress(data) if suffix else data
    if hashlib.sha256(decoded).hexdigest() != sha:
        raise ValueError(f"changed decoded object {sha}")
    return decoded


def _permission(data, sha):
    m = data["mapping"]
    if (
        m["dataset_id"] != FAMILY
        or m["mapping_status"] != "mapped"
        or m["field_conflicts"]
        or m["role"] not in ("source-body", "original-response", "evidence")
        or m["http_status"] not in (None, 200)
        or m["response_complete"] is False
        or m["source_file_complete"] is False
    ):
        return "unapproved_receipt"
    if data.get("source_url") and data["source_url"].split("?")[0] != ROUTE:
        return "other_route"
    # A provisional archive receipt establishes custody only. Require native
    # identification in the bytes as well, including every result's URL.
    content = m["content_metadata"]
    # The index stops inspecting large originals. Only its explicit size
    # cutoff permits a fresh content check under the same receipt controls.
    oversized = content["outcome"] == "not-read" and content["scope"].get("reason") == "byte-limit"
    if not oversized and (content["outcome"] != "ok" or content["dataset_id"] != FAMILY):
        return "unconfirmed_content_" + content["outcome"]
    if inputs.bare(content["raw_sha256"]) != sha:
        raise ValueError("content mapping disagrees with source")
    return None


def _inventory(evidence, central_sha, counts, refused):
    work = evidence / "inputs-work"
    ctl = _pinned(work / "central-v2.json", central_sha)
    path = work / "central.jsonl"
    if ctl["central"]["sha256"] != inputs.digest(path):
        raise ValueError("changed central inventory")
    with path.open() as stream:
        rows = {r["id"]: r for r in map(json.loads, stream) if r["collection"] == FAMILY}
    if Counter(r["status"] for r in rows.values()) != ctl["counts"][FAMILY]:
        raise ValueError("missing central records")
    index = Path(ctl["index"]["catalog"])
    if inputs.digest(index) != ctl["index"]["catalog_sha256"]:
        raise ValueError("changed source index")
    distinct = {}
    with sqlite3.connect(index.as_uri() + "?mode=ro&immutable=1", uri=True) as db:
        for key, payload in db.execute("SELECT id,data FROM files WHERE collection_id=?", (FAMILY,)):
            row = rows.pop(key)
            counts["references"] += 1
            if row["status"] != "verified":
                refused[key] = row["status"]
                continue
            sha = inputs.bare(row["source_sha256"])
            reason = _permission(json.loads(payload), sha)
            if reason:
                refused[key] = reason
                continue
            if sha in distinct:
                counts["duplicate_references"] += 1
            else:
                distinct[sha] = row
    if rows:
        raise ValueError("incomplete source index")
    return ctl, distinct


def _batch(db, batch, denied):
    # Transform only named fields. Never materialize lobbying activities,
    # disclosures, amounts, contacts or unapproved party roles as columns.
    db.register(
        "documents", pa.table({"sha": list(batch), "body": pa.array(list(batch.values()), pa.string())})
    )
    db.execute(f"""CREATE OR REPLACE TEMP TABLE pages AS
        SELECT sha, doc.results AS items, doc.event AS log_event FROM (
          SELECT sha, json_transform(try_cast(body AS JSON), '{{"event":"VARCHAR","results":"STRUCT({FIELDS})[]"}}') doc
          FROM documents)""")
    db.unregister("documents")
    for sha, reason in db.execute("""SELECT sha,if(log_event IS NOT NULL,'acquisition_log',
          if(items IS NULL,'not_page','valid_empty')) FROM pages
          WHERE items IS NULL OR len(items)=0 OR log_event IS NOT NULL""").fetchall():
        denied[sha] = reason
    db.execute("""CREATE OR REPLACE TEMP TABLE records AS
         SELECT sha, generate_subscripts(items,1)-1 pos, unnest(items) AS item
         FROM pages WHERE log_event IS NULL""")
    db.execute("DROP TABLE pages")
    invalid = db.execute(f"""SELECT DISTINCT sha FROM records WHERE
          (try_cast(item.filing_uuid AS UUID)::VARCHAR = item.filing_uuid AND
           item.url = '{ROUTE}' || item.filing_uuid || '/') IS NOT TRUE""").fetchall()
    for (sha,) in invalid:
        denied[sha] = "wrong_native_route_or_uuid"
        db.execute("DELETE FROM records WHERE sha=?", [sha])
    return db.execute("SELECT count(*) FROM records").fetchone()[0]


def _role(role, profile=False):
    affiliate = role == "affiliate"
    foreign = role == "foreign_entity"
    if affiliate:
        source = "lobbying_affiliated_organizations"
        party = "party"
        key = "item.filing_uuid||'/'||idx"
        table = """(SELECT *,unnest(item.affiliated_organizations) party,
            generate_subscripts(item.affiliated_organizations,1)-1 idx FROM records)"""
    elif foreign:
        source = "lobbying_foreign_entities"
        party = "party"
        key = "item.filing_uuid||'/'||idx"
        table = """(SELECT *,unnest(item.foreign_entities) party,
            generate_subscripts(item.foreign_entities,1)-1 idx FROM records)"""
    else:
        source = f"lobbying_{role}s" if profile else "lobbying_filings"
        party = f"item.{role}"
        key = party + ".id"
        table = "records"
    system = (
        "lda_affiliate_mention"
        if affiliate
        else "lda_foreign_entity_mention"
        if foreign
        else "lda_" + role
    )
    valid = "true" if (affiliate or foreign) else f"regexp_full_match({key},{lit(guards.system_pattern(system))})"
    if role == "client":
        fields = ["NULL::VARCHAR"] * 6
        if profile:
            fields[3], fields[5] = "item.client.state", "item.client.country"
    elif foreign:
        # Hold foreign-entity parties without promoting unclassified names or amounts.
        fields = ["party.address", "NULL::VARCHAR", "party.city", "party.state", "NULL::VARCHAR", "party.country"]
    elif profile or affiliate:
        fields = [
            party + ".address_1",
            f"nullif(concat_ws(chr(10),{party}.address_2,{party}.address_3,{party}.address_4),'')",
            *(party + "." + f for f in ("city", "state", "zip", "country")),
        ]
    else:
        fields = ["item." + f for f in civic._FILING_ADDRESS.split(",")]
    record = key if (affiliate or foreign or profile) else "item.filing_uuid"
    name_guard = "nullif(trim(party.name),'') IS NOT NULL" if foreign else civic._organization(party + ".name")
    label_expr = "NULL::VARCHAR" if foreign else f"{party}.name"
    # Keep address fields masked on non-organization foreign parties to avoid leaking personal locations.
    office_allowed = civic._organization(party + ".name") if foreign else "true"
    return f"""SELECT sha,pos,item.filing_uuid uuid, '{source}' AS source,
        '{role}' AS role, '{system}' AS source_system, {key} AS source_id,
        {record} AS record_id, {'idx::VARCHAR' if (affiliate or foreign) else 'NULL::VARCHAR'} AS idx,
        {'NULL::DATE' if profile else 'try_cast(item.dt_posted AS TIMESTAMPTZ)::DATE'} AS posted,
        {label_expr} AS label, {civic._office(fields, office_allowed)}
        FROM {table} WHERE {valid} AND {name_guard}"""


def _scan(db, raw, distinct, stage, counts, denied):
    batch = {}
    size = 0
    query = " UNION ALL ".join(
        _role(role, profile)
        for role in ("client", "registrant", "affiliate", "foreign_entity")
        for profile in ([False] if role in ("affiliate", "foreign_entity") else [False, True])
    )

    def flush():
        counts["filings"] += _batch(db, batch, denied)
        counts["affiliate_occurrences"] += db.execute(
            "SELECT coalesce(sum(len(item.affiliated_organizations)),0) FROM records"
        ).fetchone()[0]
        counts["foreign_entity_occurrences"] += db.execute(
            "SELECT coalesce(sum(len(item.foreign_entities)),0) FROM records"
        ).fetchone()[0]
        path = stage / f"batch-{counts['objects']}.parquet"
        db.execute(f"COPY ({query}) TO {lit(str(path))} (FORMAT parquet, COMPRESSION zstd)")
        batch.clear()

    for sha, row in distinct.items():
        data = _body(raw, row)
        batch[sha] = data
        size += len(data)
        counts["objects"] += 1
        if size >= 24 * 1024**2:
            flush()
            size = 0
    if batch:
        flush()
    db.execute("DROP TABLE IF EXISTS records")


def _connect(stage):
    return duckdb.connect(
        config={
            "threads": 2,
            "memory_limit": "640MiB",
            "TimeZone": "UTC",
            "temp_directory": str(stage),
            "max_temp_directory_size": "3GiB",
            "preserve_insertion_order": False,
        }
    )


def _selection(root, pin, ctl):
    fingerprint, parts_sha = _pinned(root / "evidence/selected-partitions.json", pin)["civic"]
    path = root / "data/civic" / inputs.bare(fingerprint)
    selected = _pinned(path / "parts.json", parts_sha)
    if (
        selected["family"] != "civic"
        or selected["fingerprint"] != fingerprint
        or selected["inputs_sha256"] != ctl["manifest_sha256"]
    ):
        raise ValueError("unrelated civic selection")
    paths = []
    for part in selected["parts"]:
        name = part["file"]
        if not name.startswith(("lda_filings_", "lobbying_")):
            continue
        if Path(name).name != name or inputs.digest(path / name) != part["sha256"]:
            raise ValueError("changed civic partition")
        paths.append(str(path / name))
    if not any(Path(p).name.startswith("lda_filings_") for p in paths) or not all(
        str(path / f"lobbying_{p}.parquet") in paths
        for p in ("clients", "registrants", "affiliated_organizations")
    ):
        raise ValueError("incomplete civic baseline")
    return parts_sha, paths


def _compare(db, stage, paths, counts):
    db.execute(
        f"CREATE TEMP VIEW approved AS SELECT * FROM read_parquet({lit(str(stage / 'batch-*.parquet'))})"
    )
    db.execute(f"""CREATE TEMP VIEW selected AS SELECT source,role,record_id,source_id,value AS label,{ADDRESS}
       FROM read_parquet({paths!r}) WHERE kind='name' AND audience='internal_evidence_only'""")
    db.execute("CREATE TEMP TABLE additions AS SELECT * FROM approved LIMIT 0")
    db.execute("ALTER TABLE additions ADD COLUMN kind VARCHAR DEFAULT 'name'")
    reports = {}
    # Filing facts retain the native UUID. A nested profile is the same
    # observation wherever the agency repeats the same ID, spelling and office.
    # Select one reproducible evidence pointer, never a latest/earliest date.
    for source, role in (
        ("lobbying_filings", "client"),
        ("lobbying_filings", "registrant"),
        ("lobbying_affiliated_organizations", "affiliate"),
        ("lobbying_foreign_entities", "foreign_entity"),
        ("lobbying_clients", "client"),
        ("lobbying_registrants", "registrant"),
    ):
        where = f"source='{source}' AND role='{role}'"
        total = counts[
            "affiliate_occurrences"
            if role == "affiliate"
            else "foreign_entity_occurrences"
            if role == "foreign_entity"
            else "filings"
        ]
        keys = "source,role,source_system,record_id,source_id,label," + ADDRESS
        db.execute(f"""CREATE OR REPLACE TEMP TABLE candidates AS
            SELECT {keys}, arg_min(struct_pack(sha,pos,uuid,idx,posted), (sha,pos)) AS witness,
                count(*) AS copies FROM approved WHERE {where} GROUP BY ALL""")
        n, permitted = db.execute("SELECT count(*),coalesce(sum(copies),0) FROM candidates").fetchone()
        if role == "foreign_entity":
            added = db.execute(
                """INSERT INTO additions BY NAME
                   SELECT a.* EXCLUDE(witness,copies), unnest(a.witness),
                     'held_unclassified_foreign_party' AS kind
                   FROM candidates a"""
            ).fetchone()[0]
            addresses = 0
        else:
            # A withheld address cannot add a fact to an already-covered name.
            # Compare exact values, including NULL, without normalizing spellings.
            db.execute(f"CREATE OR REPLACE TEMP TABLE baseline AS SELECT * FROM selected WHERE {where}")
            # Separate the two equality joins so DuckDB can use a hash table.
            identity = "record_id,source_id,label"
            empty = f"coalesce({ADDRESS}) IS NULL"
            added = db.execute(f"""INSERT INTO additions BY NAME
                SELECT a.* EXCLUDE(witness,copies), unnest(a.witness)
                FROM (SELECT * FROM candidates WHERE {empty}) a
                ANTI JOIN (
                     SELECT {identity} FROM baseline UNION ALL
                     SELECT {identity} FROM candidates WHERE NOT ({empty})
                ) b USING({identity})
                UNION ALL
                SELECT a.* EXCLUDE(witness,copies), unnest(a.witness)
                FROM (SELECT * FROM candidates WHERE NOT ({empty})) a
                ANTI JOIN baseline b ON a.record_id=b.record_id AND a.source_id=b.source_id
                    AND a.label=b.label AND ({','.join('a.'+k for k in ADDRESS.split(','))})
                          = ({','.join('b.'+k for k in ADDRESS.split(','))})
                """).fetchone()[0]
            addresses = db.execute(f"""UPDATE additions a SET kind='address'
                WHERE a.source='{source}' AND a.role='{role}'
                AND EXISTS (SELECT 1 FROM baseline b WHERE a.record_id=b.record_id
                    AND a.source_id=b.source_id AND a.label=b.label)""").fetchone()[0]
            db.execute("DROP TABLE baseline")
        reports[f"{source}/{role}"] = dict(
            address_only=addresses,
            name_reports=added - addresses if role != "foreign_entity" else 0,
            held_unclassified_foreign_parties=added if role == "foreign_entity" else 0,
            occurrences=total,
            held=total - permitted,
            repeated=permitted - n,
            already_covered=n - added,
            incremental=added,
        )
        db.execute("DROP TABLE candidates")
    return reports


def _write(db, objects, target):
    db.register(
        "objects",
        pa.Table.from_pylist(
            [
                dict(sha=sha, source_sha256=inputs.bare(r["sha256"]), source_path=r["object"])
                for sha, r in objects.items()
            ]
        ),
    )
    query = model.history_sql(f"""SELECT source, sha AS source_version, source_sha256, source_path,
        source_system,source_id,record_id,role,kind,IF(kind='name', label, NULL) AS value,
        'retained_lobbying@1' AS method_version,
        CASE WHEN kind='address' AND source='lobbying_filings'
                    THEN IF(coalesce(address_line1,address_line2,city,region,postal_code) IS NULL,
                            'registrant_country','registrant_address')
             WHEN kind='address' THEN role||'_reported_address'
             WHEN role='foreign_entity' THEN 'foreign_entities.name'
             WHEN source='lobbying_filings' THEN role||'.name' ELSE 'name' END AS field_path,
        'lobbying_filings@sha256:'||sha||'#/results/'||pos||CASE WHEN role='affiliate'
             THEN '/affiliated_organizations/'||idx
             WHEN role='foreign_entity' THEN '/foreign_entities/'||idx
             WHEN source='lobbying_filings' THEN '' ELSE '/'||role END AS locator,
        CASE WHEN role='foreign_entity' THEN 'held_foreign_entity_mention'
             WHEN source='lobbying_filings' THEN 'representation_filing' ELSE role||'_profile' END AS scope,
        CASE WHEN role IN ('affiliate', 'foreign_entity') THEN idx WHEN source<>'lobbying_filings' THEN uuid END AS element_id,
        IF(source='lobbying_filings' OR role IN ('affiliate', 'foreign_entity'),'lda:'||uuid,NULL) AS event_id,
        IF(source='lobbying_filings' OR role IN ('affiliate', 'foreign_entity'),'filing',NULL) AS event_type,
        IF(source='lobbying_filings' OR role IN ('affiliate', 'foreign_entity'),role,NULL) AS participant_role,
        posted AS observed_on, IF(posted IS NULL,'unknown','day') AS precision,
        CASE WHEN source='lobbying_filings' THEN 'filing_posted_utc'
             WHEN role IN ('affiliate', 'foreign_entity') THEN 'filing' ELSE 'profile_snapshot' END AS date_basis,
        CASE WHEN source<>'lobbying_filings' THEN role||'_reported'
             WHEN role='registrant' THEN 'registrant_filing' END AS address_type, {ADDRESS}
        FROM additions JOIN objects USING(sha)""")
    db.execute(f"COPY ({query}) TO {lit(str(target))} (FORMAT parquet, COMPRESSION zstd)")
    rows, distinct, unsafe = db.execute(
        f"""SELECT count(*),count(DISTINCT fact_id),
        count(*) FILTER (WHERE audience <> 'internal_evidence_only' OR relationship_key IS NOT NULL
            OR (kind='name' AND NOT {civic._organization('value')})
            OR (kind='address' AND (value IS NOT NULL OR coalesce({ADDRESS}) IS NULL))
            OR (kind='held_unclassified_foreign_party' AND (value IS NOT NULL OR scope <> 'held_foreign_entity_mention')))
        FROM read_parquet(?)""",
        [str(target)],
    ).fetchone()
    if rows != distinct or unsafe:
        raise ValueError("duplicate or unauthorized supplemental facts")
    return dict(file=target.name, rows=rows, bytes=target.stat().st_size, sha256=inputs.digest(target))


def _finish(root, out, stage, central_sha, selected_sha, counts, refused, denied):
    ctl = _pinned(root / "evidence/inputs-work/central-v2.json", central_sha)
    path = root / "evidence/inputs-work/central.jsonl"
    if ctl["central"]["sha256"] != inputs.digest(path):
        raise ValueError("changed central inventory")
    with path.open() as stream:
        objects = {
            inputs.bare(r["source_sha256"]): r
            for r in map(json.loads, stream)
            if r["collection"] == FAMILY and r["id"] not in refused and r["status"] == "verified"
        }
    if len(objects) != counts["objects"]:
        raise ValueError("inventory drift")
    parts_sha, paths = _selection(root, selected_sha, ctl)
    with _connect(stage) as db:
        comparisons = _compare(db, stage, paths, counts)
        output = _write(db, objects, out / "facts.parquet")
    if output["rows"] != sum(r["incremental"] for r in comparisons.values()):
        raise ValueError("incremental count mismatch")
    receipt = dict(
        format="private-retained-lobbying@1",
        authority=inputs.RIGHTS["civic"],
        allowed_route=ROUTE,
        central_sha256=central_sha,
        selected_sha256=selected_sha,
        civic_parts_sha256=parts_sha,
        reader_sha256=inputs.digest(__file__),
        scope="Only explicitly identified LDA filing pages. Provisional receipts do not date captures. "
        "Repeated profiles use one witness per ID, spelling and approved office. "
        "Posted dates apply to filings only. No ownership, publication, payment or individual records.",
        counts=counts,
        accepted_pages=counts["objects"] - len(denied),
        object_limits="Exclude non-pages, unconfirmed content and non-filing routes. A filing's office fields are top-level. The role name is nested.",
        refused_references=refused,
        refusal_counts=Counter(refused.values()),
        excluded_objects=denied,
        exclusion_counts=Counter(denied.values()),
        comparisons=comparisons,
        output=output,
    )
    path = out / "receipt.json"
    with path.open("x") as handle:
        json.dump(receipt, handle, indent=2, sort_keys=True)
    (out / "receipt.sha256").write_text(f"{inputs.digest(path)}  receipt.json\n")
    return output


def run(root, raw, central_sha, selected_sha):
    for table in ("lobbying_filings", "lobbying_clients", "lobbying_affiliated_organizations", "lobbying_foreign_entities"):
        require_allowed(table)
    if not inputs.authorized("raw", "lobbying-filings", "civic"):
        raise ValueError("unapproved source")
    out = root / "supplement/lobbying"
    if (
        out.absolute() != out.resolve()
        or root.parent.name != "artifacts"
        or not root.name.startswith("org-history-")
    ):
        raise ValueError("require a fresh external history supplement directory")
    out.mkdir(mode=0o700, parents=True)
    counts, refused, denied = Counter(), {}, {}
    _, objects = _inventory(root / "evidence", central_sha, counts, refused)
    with TemporaryDirectory(dir=out) as tmp:
        stage = Path(tmp)
        with _connect(stage) as db:
            _scan(db, raw, objects, stage, counts, denied)
        return _finish(root, out, stage, central_sha, selected_sha, counts, refused, denied)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("raw", type=Path)
    parser.add_argument("central_sha")
    parser.add_argument("selected_sha")
    print(run(**vars(parser.parse_args())))
