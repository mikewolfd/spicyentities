"""Compile a sealed lookup directory from a digest-pinned public export, without selecting a release."""

from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile

import duckdb

from .report import CHALLENGE_PATH, load_challenge
from .resolver import DATABASE, FORMAT, RUNTIME, SEAL, Resolver, digest, label_key


def _inputs(con, root: Path, expected: str):
    pointer = (root / "publication.v1.json").read_bytes()
    if hashlib.sha256(pointer).hexdigest() != expected:
        raise ValueError("Unexpected publication digest")
    m = json.loads(pointer)
    if m["schemaVersion"] != "spicyentities.publication.v1" or m["privacyAudit"]["passed"] is not True:
        raise ValueError("Expected an audited public release")
    # The public exporter audits the full export. Recheck the exact columns and ownership we admit,
    # without materializing every unrelated relationship, search row and witness table in memory.
    unit_inputs = ("government_units", "government_unit_codes")
    government = any(name in m["tables"] for name in unit_inputs)
    tables = ("people", "organizations", "entity_resolution", "entity_identifiers", "entity_labels", "entity_redirects")
    for name in tables + (unit_inputs if government else ()):
        entry = m["tables"][name]
        rel = Path(m["prefix"]) / f"{name}.parquet"
        path = root / rel
        if (rel.is_absolute() or ".." in rel.parts or rel.as_posix() != entry["path"]
                or path.resolve() != path or entry["audience"] != "publishable"
                or path.stat().st_size != entry["bytes"] or digest(path) != entry["sha256"]):
            raise ValueError(f"Invalid public input: {name}")
        table = con.read_parquet(str(path))
        table.create_view(name)
        if table.aggregate("count(*)").fetchone()[0] != entry["rows"]:
            raise ValueError(f"Unexpected row count: {name}")
        if name in ("people", "organizations", "entity_resolution", *unit_inputs) and "audience" not in table.columns:
            raise ValueError(f"Missing audience: {name}")
        if "audience" in table.columns and table.filter("audience IS DISTINCT FROM 'publishable'").limit(1).fetchone():
            raise ValueError(f"Private row: {name}")
    dates = con.execute("SELECT DISTINCT as_of FROM entity_resolution").fetchall()
    if len(dates) != 1 or not isinstance(dates[0][0], date):
        raise ValueError("Expected one release date")
    return m, dates[0][0].isoformat()


def _rows(con, sql):
    result = con.execute(sql)
    while batch := result.fetchmany(8192):
        yield from batch


def _populate(con, db, day, *, government=False):
    if not government:
        con.execute("""
            CREATE TEMP TABLE government_units(gov_unit_id VARCHAR, canonical_name VARCHAR, unit_kind VARCHAR);
            CREATE TEMP TABLE government_unit_codes(gov_unit_id VARCHAR, source_system VARCHAR, source_identifier VARCHAR,
                                                    valid_from DATE, valid_through DATE);
        """)
    # Preserve public raw IDs and redirects. The integer key stays private to the index.
    con.execute("""
        CREATE TEMP TABLE owners AS
        WITH names AS (
            SELECT person_id AS id, canonical_name, 'person' AS kind, primary_role AS role, NULL AS state FROM people
            UNION ALL SELECT org_id, canonical_name, 'organization', org_kind, state FROM organizations
            UNION ALL SELECT gov_unit_id, canonical_name, 'gov_unit', unit_kind, NULL FROM government_units
        )
        SELECT row_number() OVER (ORDER BY n.id) AS num, n.*, r.status, r.current_entity_id AS current_id,
               r.current_successor_entity_ids AS successors
        FROM names n FULL JOIN entity_resolution r ON n.id=r.entity_id AND n.kind=r.entity_kind
    """)
    # Missing or duplicate owner, label or identifier is a refusal, never a silently dropped join.
    if con.execute("""
        SELECT 1 FROM entity_redirects d FULL JOIN
          (SELECT id, current_id FROM owners WHERE current_id<>id AND kind<>'gov_unit') o
          ON d.superseded_id=o.id AND d.current_id=o.current_id
        WHERE o.id IS NULL OR d.superseded_id IS NULL LIMIT 1
    """).fetchone():
        raise ValueError("Redirect and resolution disagree")
    if con.execute("""
        WITH targets AS (
            SELECT kind, unnest(string_split(successors,' ')) AS target FROM owners
            UNION ALL SELECT kind, current_id FROM owners WHERE current_id<>id
        )
        SELECT 1 FROM targets t ANTI JOIN owners p
          ON t.target=p.id AND (t.kind='gov_unit')=(p.kind='gov_unit') LIMIT 1
    """).fetchone():
        raise ValueError("Nonpublic successor or link across the government unit boundary")
    db.executescript("""
        BEGIN;
        CREATE TABLE entity(id TEXT UNIQUE NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL, role TEXT,
                            state TEXT, status TEXT NOT NULL, current TEXT, successors TEXT);
        CREATE TABLE identifier(system TEXT NOT NULL, value TEXT NOT NULL, owner INTEGER NOT NULL,
                                start TEXT, end TEXT, PRIMARY KEY(system,value,owner)) WITHOUT ROWID;
        CREATE TABLE label(k TEXT NOT NULL, label TEXT, label_kind TEXT NOT NULL, tenure INTEGER,
                           start TEXT, end TEXT, owner INTEGER NOT NULL);
    """)
    db.executemany("INSERT INTO entity(rowid,id,name,kind,role,state,status,current,successors) VALUES(?,?,?,?,?,?,?,?,?)",
                   _rows(con, """SELECT num,id,canonical_name,kind,role,state,status,
                                    CASE WHEN current_id=id THEN '' ELSE current_id END,successors
                             FROM owners ORDER BY num"""))
    if db.execute("""SELECT 1 FROM entity e LEFT JOIN entity p ON p.id=e.current
                     WHERE e.current<>'' AND (p.id IS NULL OR p.current IS NOT '') LIMIT 1""").fetchone():
        raise ValueError("Dangling or multi-hop resolution")
    con.execute("SET VARIABLE day = CAST(? AS DATE)", [day])
    current = """(valid_from IS NULL OR valid_from<=getvariable('day'))
                 AND (valid_through IS NULL OR valid_through>=getvariable('day'))"""
    db.executemany("INSERT INTO identifier VALUES(?,?,?,?,?)", _rows(con, f"""
        SELECT source_system, source_identifier, num, valid_from::VARCHAR, valid_through::VARCHAR
        FROM entity_identifiers i LEFT JOIN owners o
          ON o.kind=i.entity_kind AND o.id=CASE WHEN i.org_id IS NULL THEN i.person_id
                                              WHEN i.person_id IS NULL THEN i.org_id END
        WHERE {current}
        UNION ALL
        SELECT source_system, source_identifier, num, valid_from::VARCHAR, valid_through::VARCHAR
        FROM government_unit_codes c LEFT JOIN owners o ON o.kind='gov_unit' AND o.id=c.gov_unit_id
        WHERE {current} ORDER BY 1,2,3,4,5
    """))
    labels = _rows(con, f"""
        SELECT label, label_kind, tenure, valid_from::VARCHAR, valid_through::VARCHAR, num, canonical_name
        FROM entity_labels l LEFT JOIN owners o ON o.id=l.entity_id AND o.kind=l.entity_kind
        WHERE {current} ORDER BY num, label_kind, label, tenure, valid_from, valid_through
    """)
    db.executemany("INSERT INTO label VALUES(?,?,?,?,?,?,?)", (
        (label_key(row[0]), None if row[0] == row[-1] else row[0], *row[1:-1]) for row in labels
    ))
    db.executemany("INSERT INTO label VALUES(?,NULL,'canonical',1,NULL,NULL,?)", (
        (label_key(name), num) for name, num in _rows(con, """
            SELECT canonical_name, num FROM owners WHERE kind='gov_unit' AND status='active' ORDER BY num
        """)
    ))
    db.executescript("""
        CREATE INDEX label_exact ON label(k);
        CREATE INDEX chamber ON identifier(owner) WHERE system IN ('lis','house_history');
        CREATE VIRTUAL TABLE person_name USING fts5(k, content='', detail=none, columnsize=0);
        INSERT INTO person_name(rowid,k)
            SELECT l.rowid, l.k FROM label l JOIN entity e ON l.owner=e.rowid
            WHERE e.kind='person' ORDER BY l.rowid;
        INSERT INTO person_name(person_name) VALUES('optimize');
        INSERT INTO person_name(person_name) VALUES('integrity-check');
    """)


def challenge(resolver, items):
    """Replay published endpoint pairs. Never embed challenge data or private negatives in the pack."""
    outcomes = Counter()
    for item in items:
        if item["expected"] == "unlabeled":
            outcomes["unlabeled"] += 1
            continue
        pair = [resolver.resolve(source_system=side["system"], source_identifier=side["id"],
                                 entity_kind=item["entity_kind"]) for side in (item["left"], item["right"])]
        if any(hit["verdict"] != "MATCH" for hit in pair):
            outcomes["unavailable"] += 1
        elif (pair[0]["current_entity_id"] == pair[1]["current_entity_id"]) != (item["expected"] == "same"):
            raise ValueError(f"Challenge violation: {item['item_id']}")
        else:
            outcomes[item["expected"]] += 1
    for name in ("Qzxv Test Entity 722819", "Not A Real Civic Office 4812", "Zzzqx Xqzxfake"):
        if resolver.resolve(name)["verdict"] != "ABSTAIN":
            raise ValueError("Unknown-name control failed")
    return dict(outcomes)


def build(export: Path, target: Path, *, publication_sha256: str) -> dict:
    """Build to a new directory. A failed build leaves the selected version intact."""
    target = target.absolute()
    if target.exists() or target.is_symlink():
        raise FileExistsError(target)
    if target.resolve().is_relative_to(export.resolve()):
        raise ValueError("Keep the pack outside the source export")
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        stage = Path(tmp) / "sealed"
        stage.mkdir()
        path = stage / DATABASE
        with duckdb.connect(config={"threads": 1, "memory_limit": "780MB", "temp_directory": tmp}) as con:
            publication, day = _inputs(con, export.resolve(), publication_sha256)
            with closing(sqlite3.connect(path)) as db:
                with db:
                    db.executescript("""
                        PRAGMA cache_size=-65536;
                        PRAGMA journal_mode=OFF;
                        PRAGMA synchronous=OFF;
                        PRAGMA temp_store=FILE;
                        CREATE TABLE snapshot(format,release,day,publication);
                        BEGIN;
                    """)
                    db.execute("INSERT INTO snapshot VALUES(?,?,?,?)",
                               [FORMAT, publication["releaseId"], day, publication_sha256])
                    _populate(con, db, day, government="government_units" in publication["tables"])

        meta = {"format": FORMAT, "runtime": RUNTIME, "releaseId": publication["releaseId"],
                "asOf": day, "publicationSha256": publication_sha256, "privacy": "publishable",
                "sha256": digest(path), "bytes": path.stat().st_size}
        seal = stage / SEAL
        seal.write_text(json.dumps(meta, sort_keys=True) + "\n", encoding="utf-8")
        pin = digest(seal)
        with Resolver(stage, seal_sha256=pin) as resolver:
            results = challenge(resolver, load_challenge())
        os.rename(stage, target)
    return {**meta, "sealSha256": pin, "challenge": results, "challengeSha256": digest(CHALLENGE_PATH)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("target", type=Path)
    parser.add_argument("--publication-sha256", required=True)
    print(json.dumps(build(**vars(parser.parse_args())), sort_keys=True))
