"""Compile a sealed lookup directory from a digest-pinned public export, without selecting a release."""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping
from contextlib import closing
from datetime import date
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from .entity_graph import classify_relationship_family
from .report import CHALLENGE_PATH, load_challenge
from .resolver import (
    DATABASE,
    FORMAT,
    FORMAT_V1,
    FORMAT_V2,
    RUNTIME,
    SEAL,
    SUPPORTED_FORMATS,
    TENURE_NULL_SENTINEL,
    ParquetRing2ExactIdLookup,
    Resolver,
    digest,
    label_key,
    pack_date,
    pack_entity_id,
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_GLOB_METACHARS = frozenset("*?[]")
_DUCKDB_SIZE_RE = re.compile(
    r"^[1-9][0-9]*(?:\.[0-9]+)?\s*(?:B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)$"
)
_ZSTD_CHUNK_BYTES = 1024 * 1024
_DEFAULT_ZSTD_LEVEL = 3
SUPPORTS_V2_ONLY_EXPORT = True


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _has_glob_metachars(path: Path) -> bool:
    s = path.as_posix()
    return any(ch in _GLOB_METACHARS for ch in s)


def _register_parquet_view(
    con: duckdb.DuckDBPyConnection, name: str, paths: list[Path]
) -> None:
    if not paths:
        raise ValueError(f"Empty Parquet path list for {name}")
    if any(_has_glob_metachars(p) for p in paths):
        reg = f"__raw_{name}"
        con.register(reg, ds.dataset([p.as_posix() for p in paths], format="parquet"))
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM {reg}")
    elif len(paths) == 1:
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({_sql_quote(paths[0].as_posix())})")
    else:
        quoted = ", ".join(_sql_quote(p.as_posix()) for p in paths)
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet([{quoted}], union_by_name=true)")


def _verify_v1_table_part(root: Path, m: Mapping[str, Any], name: str, entry: Mapping[str, Any]) -> list[Path]:
    rel = Path(m["prefix"]) / f"{name}.parquet"
    path = root / rel
    if (
        rel.is_absolute()
        or ".." in rel.parts
        or rel.as_posix() != entry.get("path")
        or path.is_symlink()
        or path.resolve() != path
        or entry.get("audience") != "publishable"
        or path.stat().st_size != entry.get("bytes")
        or digest(path) != entry.get("sha256")
    ):
        raise ValueError(f"Invalid public input: {name}")
    return [path]


def _verify_v2_table_parts(root: Path, name: str, entry: Mapping[str, Any]) -> tuple[list[Path], int]:
    if not isinstance(entry, Mapping) or entry.get("audience") != "publishable":
        raise ValueError(f"Invalid public input: {name}")
    raw_parts = entry.get("parts")
    if not isinstance(raw_parts, list) or not raw_parts:
        raise ValueError(f"Invalid public input: {name} missing parts[]")
    paths: list[Path] = []
    seen_paths: set[str] = set()
    total_rows = 0
    total_bytes = 0
    for idx, part in enumerate(raw_parts):
        if not isinstance(part, Mapping):
            raise ValueError(f"Invalid public input: {name}.parts[{idx}]")
        rel_str = part.get("path")
        if not isinstance(rel_str, str) or not rel_str.strip():
            raise ValueError(f"Invalid public input: {name}.parts[{idx}]")
        rel = Path(rel_str)
        path = root / rel
        p_bytes = part.get("bytes")
        p_rows = part.get("rows")
        p_sha = part.get("sha256")
        if (
            rel.is_absolute()
            or ".." in rel.parts
            or rel.as_posix() != rel_str
            or rel_str in seen_paths
            or path.is_symlink()
            or path.resolve() != path
            or not path.is_file()
            or not isinstance(p_bytes, int)
            or isinstance(p_bytes, bool)
            or p_bytes <= 0
            or not isinstance(p_rows, int)
            or isinstance(p_rows, bool)
            or p_rows < 0
            or not isinstance(p_sha, str)
            or not _HEX64_RE.fullmatch(p_sha)
            or path.stat().st_size != p_bytes
            or digest(path) != p_sha
        ):
            raise ValueError(f"Invalid public input: {name}.parts[{idx}]")
        seen_paths.add(rel_str)
        paths.append(path)
        total_rows += p_rows
        total_bytes += p_bytes
    if total_rows != entry.get("rows") or total_bytes != entry.get("bytes"):
        raise ValueError(f"Invalid public input: {name} part totals mismatch")
    return paths, total_rows


def _load_manifest_for_digest(root: Path, expected: str) -> tuple[dict[str, Any], str]:
    """Locate publication.v2.json or publication.v1.json whose exact bytes hash to `expected`."""
    for filename in ("publication.v2.json", "publication.v1.json"):
        cand = root / filename
        if not cand.exists() and not cand.is_symlink():
            continue
        if cand.is_symlink() or cand.resolve() != cand:
            raise ValueError(f"Invalid publication manifest path: {filename}")
        raw = cand.read_bytes()
        if hashlib.sha256(raw).hexdigest() == expected:
            m = json.loads(raw)
            schema_version = m.get("schemaVersion")
            expected_schema = (
                "spicyentities.publication.v2"
                if filename == "publication.v2.json"
                else "spicyentities.publication.v1"
            )
            if (
                schema_version != expected_schema
                or not isinstance(m.get("privacyAudit"), Mapping)
                or m["privacyAudit"].get("passed") is not True
            ):
                raise ValueError("Expected an audited public release")
            return m, schema_version
    raise ValueError("Unexpected publication digest")


def _inputs(con: duckdb.DuckDBPyConnection, root: Path, expected: str) -> tuple[dict[str, Any], str, bool]:
    m, schema_version = _load_manifest_for_digest(root, expected)
    is_v2_pub = schema_version == "spicyentities.publication.v2"
    # The public exporter audits the full export. Recheck the exact columns and ownership we admit,
    # without materializing unrelated search rows and witness tables in memory.
    unit_inputs = ("government_units", "government_unit_codes")
    government = any(name in m["tables"] for name in unit_inputs)
    if government and not all(name in m["tables"] for name in unit_inputs):
        raise ValueError("Incomplete government unit tables in publication")
    required_tables = (
        "people",
        "organizations",
        "entity_resolution",
        "entity_identifiers",
        "entity_labels",
        "entity_redirects",
    )
    has_projected = "projected_relationships" in m["tables"]
    optional_tables = ("projected_relationships",) if has_projected else ()
    audience_required = {"people", "organizations", "entity_resolution", *unit_inputs}

    for name in required_tables + (unit_inputs if government else ()) + optional_tables:
        if name not in m["tables"]:
            raise ValueError(f"Missing required public input: {name}")
        entry = m["tables"][name]
        if is_v2_pub:
            paths, expected_rows = _verify_v2_table_parts(root, name, entry)
        else:
            paths = _verify_v1_table_part(root, m, name, entry)
            expected_rows = entry["rows"]
        _register_parquet_view(con, name, paths)
        rel = con.table(name)
        if rel.aggregate("count(*)").fetchone()[0] != expected_rows:
            raise ValueError(f"Unexpected row count: {name}")
        if name in audience_required and "audience" not in rel.columns:
            raise ValueError(f"Missing audience: {name}")
        if "audience" in rel.columns and rel.filter("audience IS DISTINCT FROM 'publishable'").limit(1).fetchone():
            raise ValueError(f"Private row: {name}")

    dates = con.execute("SELECT DISTINCT as_of FROM entity_resolution").fetchall()
    if len(dates) != 1 or not isinstance(dates[0][0], date):
        raise ValueError("Expected one release date")
    return m, dates[0][0].isoformat(), has_projected


def _rows(con: duckdb.DuckDBPyConnection, sql: str):
    result = con.execute(sql)
    while batch := result.fetchmany(8192):
        yield from batch


def _prepare_and_validate_full_owners(
    con: duckdb.DuckDBPyConnection,
    *,
    government: bool,
    work_dir: Path,
    owners_filename: str = "full_owners.parquet",
) -> Path:
    """Validate full-universe entity_resolution/redirects/successor bijections BEFORE Ring-1 slicing."""
    if not government:
        con.execute("""
            CREATE TEMP TABLE government_units(gov_unit_id VARCHAR, canonical_name VARCHAR, unit_kind VARCHAR);
            CREATE TEMP TABLE government_unit_codes(gov_unit_id VARCHAR, source_system VARCHAR, source_identifier VARCHAR,
                                                    valid_from DATE, valid_through DATE);
        """)
    # Enforce both sides of entity_resolution <-> (people U organizations U government_units).
    if con.execute("""
        SELECT 1 FROM entity_resolution r ANTI JOIN (
            SELECT person_id AS id, 'person' AS kind FROM people
            UNION ALL SELECT org_id, 'organization' FROM organizations
            UNION ALL SELECT gov_unit_id, 'gov_unit' FROM government_units
        ) n ON n.id = r.entity_id AND n.kind = r.entity_kind LIMIT 1
    """).fetchone():
        raise ValueError("Missing entity row for entity_resolution")

    unsorted_pq = work_dir / "full_owners_unsorted.parquet"
    owners_pq = work_dir / owners_filename
    unsorted_sql = _sql_quote(unsorted_pq.as_posix())
    owners_sql = _sql_quote(owners_pq.as_posix())
    con.execute(f"""
        COPY (
            WITH names AS (
                SELECT person_id AS id, canonical_name, 'person' AS kind, primary_role AS role, NULL::VARCHAR AS state FROM people
                UNION ALL SELECT org_id, canonical_name, 'organization', org_kind, state FROM organizations
                UNION ALL SELECT gov_unit_id, canonical_name, 'gov_unit', unit_kind, NULL::VARCHAR FROM government_units
            )
            SELECT n.*, r.status, r.current_entity_id AS current_id,
                   r.current_successor_entity_ids AS successors
            FROM names n LEFT JOIN entity_resolution r ON n.id=r.entity_id AND n.kind=r.entity_kind
        ) TO {unsorted_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    con.execute(f"""
        COPY (
            SELECT * FROM read_parquet({unsorted_sql}) ORDER BY id
        ) TO {owners_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    unsorted_pq.unlink()
    con.execute(f"""
        CREATE OR REPLACE VIEW full_owners AS
        SELECT CAST(file_row_number + 1 AS BIGINT) AS num, * EXCLUDE (file_row_number)
        FROM read_parquet({owners_sql}, file_row_number=true)
    """)
    if con.execute("SELECT 1 FROM full_owners WHERE status IS NULL LIMIT 1").fetchone():
        raise ValueError("Missing entity_resolution row for entity")
    if con.execute("""
        SELECT 1 FROM entity_redirects d FULL JOIN
          (SELECT id, current_id FROM full_owners WHERE current_id IS NOT NULL AND current_id<>id AND kind<>'gov_unit') o
          ON d.superseded_id=o.id AND d.current_id=o.current_id
        WHERE o.id IS NULL OR d.superseded_id IS NULL LIMIT 1
    """).fetchone():
        raise ValueError("Redirect and resolution disagree")
    if con.execute("""
        WITH targets AS (
            SELECT kind, unnest(string_split(successors,' ')) AS target FROM full_owners
            WHERE successors IS NOT NULL AND successors <> ''
            UNION ALL SELECT kind, current_id FROM full_owners WHERE current_id IS NOT NULL AND current_id<>id
        )
        SELECT 1 FROM targets t ANTI JOIN full_owners p
          ON t.target=p.id AND (t.kind='gov_unit')=(p.kind='gov_unit') LIMIT 1
    """).fetchone():
        raise ValueError("Nonpublic successor or link across the government unit boundary")
    if con.execute("""
        SELECT 1 FROM full_owners e LEFT JOIN full_owners p ON p.id = e.current_id
        WHERE e.current_id IS NOT NULL AND e.current_id <> e.id
          AND (p.id IS NULL OR p.current_id IS NULL OR p.current_id <> p.id) LIMIT 1
    """).fetchone():
        raise ValueError("Dangling or multi-hop resolution")
    return owners_pq


def _build_ring1_ids(
    con: duckdb.DuckDBPyConnection,
    *,
    has_projected: bool,
    work_dir: Path,
) -> Path:
    """Compute exact Ring-1 membership via tiny-graph recursive closure under entity_resolution & entity_redirects."""
    proj_clause = (
        """
        UNION ALL
        SELECT CAST(subject_entity_id AS VARCHAR) AS id FROM projected_relationships WHERE subject_entity_id IS NOT NULL
        UNION ALL
        SELECT CAST(object_entity_id AS VARCHAR) AS id FROM projected_relationships WHERE object_entity_id IS NOT NULL
        """
        if has_projected
        else ""
    )
    seed_pq = work_dir / "ring1_seed.parquet"
    seed_sql = _sql_quote(seed_pq.as_posix())
    ring1_pq = work_dir / "ring1_ids.parquet"
    ring1_sql = _sql_quote(ring1_pq.as_posix())

    # 1. Spillable DISTINCT seed set (avoids pinning 5M+ rows in DuckDB recursive CTE working table).
    con.execute(f"""
        COPY (
            SELECT DISTINCT id FROM (
                SELECT CAST(person_id AS VARCHAR) AS id FROM people WHERE person_id IS NOT NULL
                UNION ALL
                SELECT CAST(gov_unit_id AS VARCHAR) AS id FROM government_units WHERE gov_unit_id IS NOT NULL
                UNION ALL
                SELECT CAST(org_id AS VARCHAR) AS id FROM organizations WHERE starts_with(CAST(org_id AS VARCHAR), 'org:')
                {proj_clause}
                UNION ALL
                SELECT CAST(org_id AS VARCHAR) AS id FROM entity_identifiers
                WHERE org_id IS NOT NULL AND source_system IS NOT NULL AND source_system <> 'state_charter'
            ) WHERE id IS NOT NULL AND id <> ''
        ) TO {seed_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)

    # 2. Run WITH RECURSIVE strictly on the small resolution/redirect edge graph seeded by (seed ∩ V(edges)).
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _ring1_closure_links AS
        WITH raw_pairs AS (
            SELECT entity_id AS a, current_entity_id AS b
            FROM entity_resolution
            WHERE entity_id IS NOT NULL AND current_entity_id IS NOT NULL AND entity_id <> current_entity_id
            UNION
            SELECT entity_id AS a, unnest(string_split(current_successor_entity_ids, ' ')) AS b
            FROM entity_resolution
            WHERE entity_id IS NOT NULL
              AND current_successor_entity_ids IS NOT NULL
              AND current_successor_entity_ids <> ''
            UNION
            SELECT superseded_id AS a, current_id AS b
            FROM entity_redirects
            WHERE superseded_id IS NOT NULL AND current_id IS NOT NULL AND superseded_id <> current_id
        ),
        clean_pairs AS (
            SELECT a, b FROM raw_pairs WHERE a IS NOT NULL AND a <> '' AND b IS NOT NULL AND b <> ''
        )
        SELECT a AS src, b AS dst FROM clean_pairs
        UNION
        SELECT b AS src, a AS dst FROM clean_pairs
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _ring1_closure_extra AS
        WITH RECURSIVE closed(id) AS (
            SELECT DISTINCT l.src AS id
            FROM _ring1_closure_links l
            SEMI JOIN read_parquet({seed_sql}) s ON s.id = l.src
            UNION
            SELECT l.dst FROM closed c JOIN _ring1_closure_links l ON l.src = c.id
        )
        SELECT DISTINCT id FROM closed WHERE id IS NOT NULL AND id <> ''
    """)
    con.execute(f"""
        COPY (
            SELECT id FROM read_parquet({seed_sql})
            UNION
            SELECT id FROM _ring1_closure_extra
        ) TO {ring1_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    con.execute("DROP TABLE IF EXISTS _ring1_closure_extra")
    con.execute("DROP TABLE IF EXISTS _ring1_closure_links")
    seed_pq.unlink(missing_ok=True)
    con.execute(f"CREATE OR REPLACE VIEW ring1_ids AS SELECT id FROM read_parquet({ring1_sql})")
    return ring1_pq


def _compute_authority_counts(
    con: duckdb.DuckDBPyConnection,
    *,
    day: str,
    has_projected: bool,
    work_dir: Path,
) -> Path:
    """Compute spam-immune static authority_count = distinct_corroborating_source_families(e) for Ring-1 entities."""
    con.execute("SET VARIABLE day = CAST(? AS DATE)", [day])
    current = (
        "(valid_from IS NULL OR valid_from<=getvariable('day')) "
        "AND (valid_through IS NULL OR valid_through>=getvariable('day'))"
    )
    # Build mapping from distinct projected relationship_types to canonical 6-family names.
    if has_projected:
        rel_types = [
            r[0]
            for r in con.execute(
                "SELECT DISTINCT relationship_type FROM projected_relationships WHERE relationship_type IS NOT NULL"
            ).fetchall()
        ]
        fam_rows: list[tuple[str, str]] = []
        for rt in rel_types:
            fam = classify_relationship_family(rt)
            if fam is not None:
                fam_rows.append((rt, fam))
        con.execute("CREATE TEMP TABLE _rel_family_map(relationship_type VARCHAR, family VARCHAR)")
        if fam_rows:
            con.executemany("INSERT INTO _rel_family_map VALUES (?, ?)", fam_rows)
        rel_fam_cte = """
            , rel_families AS (
                SELECT p.subject_entity_id AS eid, m.family AS fam
                FROM projected_relationships p
                JOIN _rel_family_map m ON m.relationship_type = p.relationship_type
                SEMI JOIN ring1_ids r ON r.id = p.subject_entity_id
                WHERE p.subject_entity_id IS NOT NULL
                UNION
                SELECT p.object_entity_id AS eid, m.family AS fam
                FROM projected_relationships p
                JOIN _rel_family_map m ON m.relationship_type = p.relationship_type
                SEMI JOIN ring1_ids r ON r.id = p.object_entity_id
                WHERE p.object_entity_id IS NOT NULL
            )
            , rel_counts AS (
                SELECT eid, COUNT(DISTINCT fam) AS n_rel_fams
                FROM rel_families
                GROUP BY eid
            )
        """
        rel_join = "LEFT JOIN rel_counts rc ON rc.eid = r.id"
        rel_col = "COALESCE(rc.n_rel_fams, 0)"
    else:
        rel_fam_cte = ""
        rel_join = ""
        rel_col = "0"

    auth_pq = work_dir / "authority_counts.parquet"
    auth_sql = _sql_quote(auth_pq.as_posix())
    con.execute(f"""
        COPY (
            WITH id_systems AS (
                SELECT
                    CASE WHEN i.org_id IS NULL THEN i.person_id
                         WHEN i.person_id IS NULL THEN i.org_id END AS eid,
                    i.source_system AS sys
                FROM entity_identifiers i
                SEMI JOIN ring1_ids r
                  ON r.id = CASE WHEN i.org_id IS NULL THEN i.person_id
                                 WHEN i.person_id IS NULL THEN i.org_id END
                WHERE {current}
                  AND i.source_system IS NOT NULL
                UNION
                SELECT c.gov_unit_id AS eid, c.source_system AS sys
                FROM government_unit_codes c
                SEMI JOIN ring1_ids r ON r.id = c.gov_unit_id
                WHERE {current}
                  AND c.source_system IS NOT NULL
            ),
            sys_counts AS (
                SELECT eid, COUNT(DISTINCT sys) AS n_sys
                FROM id_systems
                WHERE eid IS NOT NULL
                GROUP BY eid
            )
            {rel_fam_cte}
            SELECT
                r.id,
                CAST(COALESCE(sc.n_sys, 0) + {rel_col} AS BIGINT) AS authority_count
            FROM ring1_ids r
            LEFT JOIN sys_counts sc ON sc.eid = r.id
            {rel_join}
        ) TO {auth_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    con.execute(f"CREATE OR REPLACE VIEW authority_counts AS SELECT id, authority_count FROM read_parquet({auth_sql})")
    return auth_pq


def _populate_v1(con: duckdb.DuckDBPyConnection, db: sqlite3.Connection, day: str, *, government: bool, work_dir: Path) -> None:
    """Legacy FORMAT_V1 population (preserved verbatim for paired ABBA comparison)."""
    full_owners_pq = _prepare_and_validate_full_owners(con, government=government, work_dir=work_dir, owners_filename="owners.parquet")
    con.execute("CREATE OR REPLACE VIEW owners AS SELECT * FROM full_owners")
    db.executescript("""
        BEGIN;
        CREATE TABLE entity(id TEXT UNIQUE NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL, role TEXT,
                            state TEXT, status TEXT NOT NULL, current TEXT, successors TEXT);
        CREATE TABLE identifier(system TEXT NOT NULL, value TEXT NOT NULL, owner INTEGER NOT NULL,
                                start TEXT, end TEXT, PRIMARY KEY(system,value,owner)) WITHOUT ROWID;
        CREATE TABLE label(k TEXT NOT NULL, label TEXT, label_kind TEXT NOT NULL, tenure INTEGER,
                           start TEXT, end TEXT, owner INTEGER NOT NULL);
    """)
    con.execute("SET preserve_insertion_order = true")
    db.executemany(
        "INSERT INTO entity(rowid,id,name,kind,role,state,status,current,successors) VALUES(?,?,?,?,?,?,?,?,?)",
        _rows(
            con,
            """SELECT num,id,canonical_name,kind,role,state,status,
                      CASE WHEN current_id=id THEN '' ELSE current_id END,successors
               FROM owners""",
        ),
    )
    con.execute("SET preserve_insertion_order = false")
    if db.execute("""SELECT 1 FROM entity e LEFT JOIN entity p ON p.id=e.current
                     WHERE e.current<>'' AND (p.id IS NULL OR p.current IS NOT '') LIMIT 1""").fetchone():
        raise ValueError("Dangling or multi-hop resolution")
    con.execute("SET VARIABLE day = CAST(? AS DATE)", [day])
    current = (
        "(valid_from IS NULL OR valid_from<=getvariable('day')) "
        "AND (valid_through IS NULL OR valid_through>=getvariable('day'))"
    )
    ids_unsorted_pq = work_dir / "identifiers_unsorted.parquet"
    ids_pq = work_dir / "identifiers_sorted.parquet"
    ids_unsorted_sql = _sql_quote(ids_unsorted_pq.as_posix())
    ids_sql = _sql_quote(ids_pq.as_posix())
    con.execute(f"""
        COPY (
            SELECT source_system, source_identifier, num, valid_from::VARCHAR AS vf, valid_through::VARCHAR AS vt
            FROM entity_identifiers i LEFT JOIN (SELECT id, kind, num FROM owners) o
              ON o.kind=i.entity_kind AND o.id=CASE WHEN i.org_id IS NULL THEN i.person_id
                                                  WHEN i.person_id IS NULL THEN i.org_id END
            WHERE {current}
            UNION ALL
            SELECT source_system, source_identifier, num, valid_from::VARCHAR AS vf, valid_through::VARCHAR AS vt
            FROM government_unit_codes c LEFT JOIN (SELECT id, kind, num FROM owners WHERE kind='gov_unit') o
              ON o.id=c.gov_unit_id
            WHERE {current}
        ) TO {ids_unsorted_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    con.execute(f"""
        COPY (
            SELECT source_system, source_identifier, num, vf, vt
            FROM read_parquet({ids_unsorted_sql})
            ORDER BY 1,2,3,4,5
        ) TO {ids_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    ids_unsorted_pq.unlink()
    con.execute("SET preserve_insertion_order = true")
    db.executemany(
        "INSERT INTO identifier VALUES(?,?,?,?,?)",
        _rows(con, f"SELECT source_system, source_identifier, num, vf, vt FROM read_parquet({ids_sql})"),
    )
    con.execute("SET preserve_insertion_order = false")
    ids_pq.unlink()

    labels_unsorted_pq = work_dir / "labels_unsorted.parquet"
    labels_pq = work_dir / "labels_sorted.parquet"
    labels_unsorted_sql = _sql_quote(labels_unsorted_pq.as_posix())
    labels_sql = _sql_quote(labels_pq.as_posix())
    con.execute(f"""
        COPY (
            SELECT label, label_kind, tenure, valid_from::VARCHAR AS vf, valid_through::VARCHAR AS vt, num, canonical_name
            FROM entity_labels l LEFT JOIN (SELECT id, kind, num, canonical_name FROM owners) o
              ON o.id=l.entity_id AND o.kind=l.entity_kind
            WHERE {current}
        ) TO {labels_unsorted_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    con.execute(f"""
        COPY (
            SELECT label, label_kind, tenure, vf, vt, num, canonical_name
            FROM read_parquet({labels_unsorted_sql})
            ORDER BY num, label_kind, label, tenure, vf, vt
        ) TO {labels_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    labels_unsorted_pq.unlink()
    con.execute("SET preserve_insertion_order = true")
    labels = _rows(con, f"SELECT label, label_kind, tenure, vf, vt, num, canonical_name FROM read_parquet({labels_sql})")
    db.executemany(
        "INSERT INTO label VALUES(?,?,?,?,?,?,?)",
        ((label_key(row[0]), None if row[0] == row[-1] else row[0], *row[1:-1]) for row in labels),
    )
    con.execute("SET preserve_insertion_order = false")
    labels_pq.unlink()
    db.executemany(
        "INSERT INTO label VALUES(?,NULL,'canonical',1,NULL,NULL,?)",
        (
            (label_key(name), num)
            for name, num in _rows(
                con,
                "SELECT canonical_name, num FROM owners WHERE kind='gov_unit' AND status='active' ORDER BY num",
            )
        ),
    )
    full_owners_pq.unlink(missing_ok=True)


def _finalize_indexes_v1(db: sqlite3.Connection) -> None:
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


def _populate_v2(
    con: duckdb.DuckDBPyConnection,
    db: sqlite3.Connection,
    day: str,
    *,
    government: bool,
    has_projected: bool,
    work_dir: Path,
) -> tuple[dict[str, int], dict[str, int], dict[str, int]]:
    """Populate compact Ring-1 FORMAT_V2 schema with dictionary tables, 9-byte IDs, and deduplicated WITHOUT ROWID labels."""
    # 1. Validate FULL universe (Ring 1 + Ring 2) BEFORE Ring-1 slicing.
    full_owners_pq = _prepare_and_validate_full_owners(
        con, government=government, work_dir=work_dir, owners_filename="full_owners.parquet"
    )
    # Fail-closed check for dangling entity_identifiers and entity_labels across the FULL release
    # BEFORE slicing to Ring 1 (so corrupt Ring-2 rows never silently slip past!).
    con.execute("SET VARIABLE day = CAST(? AS DATE)", [day])
    current = (
        "(valid_from IS NULL OR valid_from<=getvariable('day')) "
        "AND (valid_through IS NULL OR valid_through>=getvariable('day'))"
    )
    if con.execute(f"""
        SELECT 1 FROM entity_identifiers i ANTI JOIN full_owners o
          ON o.kind = i.entity_kind
         AND o.id = CASE WHEN i.org_id IS NULL THEN i.person_id
                         WHEN i.person_id IS NULL THEN i.org_id END
        WHERE {current}
        LIMIT 1
    """).fetchone():
        raise ValueError("Dangling entity_identifiers row")
    if con.execute(f"""
        SELECT 1 FROM government_unit_codes c ANTI JOIN (SELECT id FROM full_owners WHERE kind='gov_unit') o
          ON o.id = c.gov_unit_id
        WHERE {current}
        LIMIT 1
    """).fetchone():
        raise ValueError("Dangling government_unit_codes row")
    if con.execute(f"""
        SELECT 1 FROM entity_labels l ANTI JOIN full_owners o
          ON o.id = l.entity_id AND o.kind = l.entity_kind
        WHERE {current}
        LIMIT 1
    """).fetchone():
        raise ValueError("Dangling entity_labels row")
    if con.execute(f"""
        SELECT 1 FROM entity_labels l
        WHERE {current} AND (l.label IS NULL OR l.label_kind IS NULL)
        LIMIT 1
    """).fetchone():
        raise ValueError("NULL label or label_kind in entity_labels")

    # 2. Compute Ring-1 membership + static authority_count, then assign dense rowids 1..N_ring1
    #    ordered by (authority_count DESC, id ASC) so bounded unordered FTS5 LIMIT scans visit
    #    the highest-corroborated entities first!
    ring1_pq = _build_ring1_ids(con, has_projected=has_projected, work_dir=work_dir)
    auth_pq = _compute_authority_counts(con, day=day, has_projected=has_projected, work_dir=work_dir)
    ring1_owners_pq = work_dir / "ring1_owners.parquet"
    ring1_owners_sql = _sql_quote(ring1_owners_pq.as_posix())
    con.execute(f"""
        COPY (
            SELECT
                o.id, o.canonical_name, o.kind, o.role, o.state, o.status, o.current_id, o.successors,
                COALESCE(a.authority_count, 0)::BIGINT AS authority_count
            FROM full_owners o
            SEMI JOIN ring1_ids r ON r.id = o.id
            LEFT JOIN authority_counts a ON a.id = o.id
            ORDER BY COALESCE(a.authority_count, 0) DESC, o.id ASC
        ) TO {ring1_owners_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    full_owners_pq.unlink(missing_ok=True)
    auth_pq.unlink(missing_ok=True)
    ring1_pq.unlink(missing_ok=True)
    con.execute(f"""
        CREATE OR REPLACE VIEW owners AS
        SELECT CAST(file_row_number + 1 AS BIGINT) AS num, * EXCLUDE (file_row_number)
        FROM read_parquet({ring1_owners_sql}, file_row_number=true)
    """)

    # 3. Create v2 tables & populate deterministic sorted dictionary tables.
    db.executescript("""
        BEGIN;
        CREATE TABLE kind_dict(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);
        CREATE TABLE status_dict(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);
        CREATE TABLE system_dict(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);
        CREATE TABLE role_dict(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);
        CREATE TABLE label_kind_dict(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);

        CREATE TABLE entity(
            id BLOB UNIQUE NOT NULL,
            name TEXT NOT NULL,
            kind_id INTEGER NOT NULL,
            role_id INTEGER,
            state TEXT,
            status_id INTEGER NOT NULL,
            current_id BLOB,
            successors TEXT,
            authority_count INTEGER NOT NULL
        );

        CREATE TABLE identifier(
            system_id INTEGER NOT NULL,
            value TEXT NOT NULL,
            owner INTEGER NOT NULL,
            start INTEGER,
            end INTEGER,
            PRIMARY KEY(system_id, value, owner)
        ) WITHOUT ROWID;

        CREATE TABLE label(
            k TEXT NOT NULL,
            owner INTEGER NOT NULL,
            label_kind_id INTEGER NOT NULL,
            tenure INTEGER NOT NULL,
            label TEXT,
            start INTEGER,
            end INTEGER,
            PRIMARY KEY(k, owner, label_kind_id, tenure)
        ) WITHOUT ROWID;

        CREATE TABLE person_label(
            owner INTEGER NOT NULL,
            k TEXT NOT NULL,
            label_kind_id INTEGER NOT NULL,
            tenure INTEGER NOT NULL,
            label TEXT,
            start INTEGER,
            end INTEGER,
            PRIMARY KEY(owner, k, label_kind_id, tenure)
        ) WITHOUT ROWID;
    """)

    kind_names = sorted({r[0] for r in con.execute("SELECT DISTINCT kind FROM owners WHERE kind IS NOT NULL").fetchall()})
    status_names = sorted({r[0] for r in con.execute("SELECT DISTINCT status FROM owners WHERE status IS NOT NULL").fetchall()})
    role_names = sorted({r[0] for r in con.execute("SELECT DISTINCT role FROM owners WHERE role IS NOT NULL").fetchall()})

    # Gather Ring-1 current identifiers (spilled sorted Parquet) + distinct systems.
    ids_unsorted_pq = work_dir / "identifiers_unsorted.parquet"
    ids_pq = work_dir / "identifiers_sorted.parquet"
    ids_unsorted_sql = _sql_quote(ids_unsorted_pq.as_posix())
    ids_sql = _sql_quote(ids_pq.as_posix())
    con.execute(f"""
        COPY (
            SELECT i.source_system, i.source_identifier, o.num, i.valid_from::VARCHAR AS vf, i.valid_through::VARCHAR AS vt
            FROM entity_identifiers i
            JOIN (SELECT id, kind, num FROM owners) o
              ON o.kind = i.entity_kind
             AND o.id = CASE WHEN i.org_id IS NULL THEN i.person_id
                             WHEN i.person_id IS NULL THEN i.org_id END
            WHERE {current}
            UNION ALL
            SELECT c.source_system, c.source_identifier, o.num, c.valid_from::VARCHAR AS vf, c.valid_through::VARCHAR AS vt
            FROM government_unit_codes c
            JOIN (SELECT id, kind, num FROM owners WHERE kind='gov_unit') o
              ON o.id = c.gov_unit_id
            WHERE {current}
        ) TO {ids_unsorted_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    system_names = sorted(
        {
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT source_system FROM read_parquet({ids_unsorted_sql}) WHERE source_system IS NOT NULL"
            ).fetchall()
        }
    )

    # Gather Ring-1 current non-matching_alias labels + synthetic active gov_unit canonical labels.
    labels_unsorted_pq = work_dir / "labels_unsorted.parquet"
    labels_unsorted_sql = _sql_quote(labels_unsorted_pq.as_posix())
    con.execute(f"""
        COPY (
            SELECT l.label, l.label_kind,
                   TRY_CAST(NULLIF(trim(CAST(l.tenure AS VARCHAR)), '') AS BIGINT) AS tenure,
                   l.valid_from::VARCHAR AS vf, l.valid_through::VARCHAR AS vt,
                   o.num, o.canonical_name, o.kind
            FROM entity_labels l
            JOIN (SELECT id, kind, num, canonical_name FROM owners) o
              ON o.id = l.entity_id AND o.kind = l.entity_kind
            WHERE {current}
              AND lower(l.label_kind) <> 'matching_alias'
            UNION ALL
            SELECT o.canonical_name AS label, 'canonical'::VARCHAR AS label_kind, 1::BIGINT AS tenure,
                   NULL::VARCHAR AS vf, NULL::VARCHAR AS vt, o.num, o.canonical_name, o.kind
            FROM owners o
            WHERE o.kind = 'gov_unit' AND o.status = 'active'
        ) TO {labels_unsorted_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    label_kind_names = sorted(
        {
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT label_kind FROM read_parquet({labels_unsorted_sql}) WHERE label_kind IS NOT NULL"
            ).fetchall()
        }
    )

    kind_map = {name: i + 1 for i, name in enumerate(kind_names)}
    status_map = {name: i + 1 for i, name in enumerate(status_names)}
    system_map = {name: i + 1 for i, name in enumerate(system_names)}
    role_map = {name: i + 1 for i, name in enumerate(role_names)}
    label_kind_map = {name: i + 1 for i, name in enumerate(label_kind_names)}

    db.executemany("INSERT INTO kind_dict(id, name) VALUES(?, ?)", ((i, n) for n, i in kind_map.items()))
    db.executemany("INSERT INTO status_dict(id, name) VALUES(?, ?)", ((i, n) for n, i in status_map.items()))
    db.executemany("INSERT INTO system_dict(id, name) VALUES(?, ?)", ((i, n) for n, i in system_map.items()))
    db.executemany("INSERT INTO role_dict(id, name) VALUES(?, ?)", ((i, n) for n, i in role_map.items()))
    db.executemany("INSERT INTO label_kind_dict(id, name) VALUES(?, ?)", ((i, n) for n, i in label_kind_map.items()))

    # 5. Stream entities into `entity` in dense 1..N_ring1 rowid order (authority_count DESC, id ASC).
    #    3-state current_id encoding: NULL = self-current, b"" (X'') = split/withdrawn (NULL), BLOB = redirect.
    con.execute("SET preserve_insertion_order = true")
    db.executemany(
        """INSERT INTO entity(rowid, id, name, kind_id, role_id, state, status_id, current_id, successors, authority_count)
           VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            (
                num,
                pack_entity_id(eid),
                cname,
                kind_map[kind],
                None if role is None else role_map[role],
                state,
                status_map[status],
                None if cur_id == eid else (b"" if cur_id is None else pack_entity_id(cur_id)),
                succ,
                int(auth_cnt if auth_cnt is not None and auth_cnt > 0 else 0),
            )
            for num, eid, cname, kind, role, state, status, cur_id, succ, auth_cnt in _rows(
                con,
                """SELECT o.num, o.id, o.canonical_name, o.kind, o.role, o.state, o.status,
                          o.current_id, o.successors, o.authority_count
                   FROM owners o
                   ORDER BY o.num""",
            )
        ),
    )
    con.execute("SET preserve_insertion_order = false")
    ring1_owners_pq.unlink(missing_ok=True)

    # Verify Ring-1 redirect closure inside SQLite as well (fail closed, preserving 3-state X'' split/withdrawn).
    if db.execute("""
        SELECT 1 FROM entity e LEFT JOIN entity p ON p.id = e.current_id
        WHERE e.current_id IS NOT NULL AND e.current_id <> X''
          AND (p.id IS NULL OR p.current_id IS NOT NULL) LIMIT 1
    """).fetchone():
        raise ValueError("Dangling or multi-hop resolution")

    # 6. Sort and stream Ring-1 identifiers into WITHOUT ROWID `identifier` (in PK order for fast B-tree append).
    # Sort by (source_system, source_identifier, num, vf, vt) — since system_map assigns IDs in sorted
    # order of source_system, this matches PRIMARY KEY(system_id, value, owner) identically!
    con.execute(f"""
        COPY (
            SELECT source_system, source_identifier, num, vf, vt
            FROM read_parquet({ids_unsorted_sql})
            ORDER BY 1, 2, 3, 4, 5
        ) TO {ids_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    ids_unsorted_pq.unlink(missing_ok=True)
    con.execute("SET preserve_insertion_order = true")
    db.executemany(
        "INSERT INTO identifier(system_id, value, owner, start, end) VALUES(?, ?, ?, ?, ?)",
        (
            (system_map[sys_name], val, num, pack_date(vf), pack_date(vt))
            for sys_name, val, num, vf, vt in _rows(
                con, f"SELECT source_system, source_identifier, num, vf, vt FROM read_parquet({ids_sql})"
            )
        ),
    )
    con.execute("SET preserve_insertion_order = false")
    ids_pq.unlink(missing_ok=True)

    # 7. Sort labels by (owner, label_kind, tenure, ...) so per-owner deterministic deduplication of
    #    (label_key(label), owner, label_kind_id, tenure) needs O(labels_per_owner) RAM (never O(total_labels))
    #    and catches all punctuation-collapsed PK duplicates (e.g. 5,252 in seed-v72!).
    labels_by_owner_pq = work_dir / "labels_by_owner.parquet"
    labels_by_owner_sql = _sql_quote(labels_by_owner_pq.as_posix())
    con.execute(f"""
        COPY (
            SELECT num, label, label_kind, tenure, vf, vt, canonical_name, kind
            FROM read_parquet({labels_unsorted_sql})
            ORDER BY num, label_kind, tenure NULLS FIRST, label, vf NULLS FIRST, vt NULLS FIRST
        ) TO {labels_by_owner_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    labels_unsorted_pq.unlink(missing_ok=True)

    # Deduplicate per owner in Python using exact label_key(), then write deduped stream to Parquet
    # so DuckDB can sort into exact WITHOUT ROWID `label` PK order `(k, owner, label_kind_id, tenure)`
    # while inserting `person_label` directly in `(owner, k, label_kind_id, tenure)` order!
    dedup_unsorted_pq = work_dir / "labels_deduped_unsorted.parquet"
    dedup_stage_pq = work_dir / "labels_deduped.parquet"
    dedup_unsorted_sql = _sql_quote(dedup_unsorted_pq.as_posix())
    dedup_stage_sql = _sql_quote(dedup_stage_pq.as_posix())
    dedup_schema = pa.schema(
        [
            pa.field("k", pa.string(), nullable=False),
            pa.field("owner", pa.int64(), nullable=False),
            pa.field("label_kind_id", pa.int32(), nullable=False),
            pa.field("tenure", pa.int64(), nullable=False),
            pa.field("label", pa.string(), nullable=True),
            pa.field("start", pa.int32(), nullable=True),
            pa.field("end", pa.int32(), nullable=True),
        ]
    )

    def _choose_label_winner(
        existing: tuple[str | None, int | None, int | None],
        candidate: tuple[str | None, int | None, int | None],
    ) -> tuple[str | None, int | None, int | None]:
        """Deterministic tie-break: canonical (label IS NULL) first, else smallest raw label; earliest start, latest end."""
        ex_lbl, ex_st, ex_en = existing
        ca_lbl, ca_st, ca_en = candidate
        if ex_lbl is None or ca_lbl is None:
            win_lbl = None
        else:
            win_lbl = min(ex_lbl, ca_lbl)
        if ex_st is None or ca_st is None:
            win_st = None
        else:
            win_st = min(ex_st, ca_st)
        if ex_en is None or ca_en is None:
            win_en = None
        else:
            win_en = max(ex_en, ca_en)
        return (win_lbl, win_st, win_en)

    def _flush_dedup_chunk(
        writer: pq.ParquetWriter, cols: list[list[Any]]
    ) -> None:
        if not cols[0]:
            return
        writer.write_batch(pa.RecordBatch.from_arrays(cols, schema=dedup_schema))
        for col in cols:
            col.clear()

    con.execute("SET preserve_insertion_order = true")
    cur_owner: int | None = None
    cur_is_person = False
    cur_group: dict[tuple[str, int, int], tuple[str | None, int | None, int | None]] = {}
    out_cols: list[list[Any]] = [[] for _ in range(7)]
    person_label_buf: list[tuple[Any, ...]] = []
    _BATCH_FLUSH = 65536

    with pq.ParquetWriter(dedup_unsorted_pq, dedup_schema, compression="zstd") as dedup_writer:
        for num, raw_lbl, lk_name, tenure, vf, vt, cname, kind in _rows(
            con,
            f"SELECT num, label, label_kind, tenure, vf, vt, canonical_name, kind FROM read_parquet({labels_by_owner_sql})",
        ):
            if cur_owner is not None and num != cur_owner:
                for (k_val, lk_id, ten_val), (lbl_val, st_val, en_val) in sorted(cur_group.items()):
                    out_cols[0].append(k_val)
                    out_cols[1].append(cur_owner)
                    out_cols[2].append(lk_id)
                    out_cols[3].append(ten_val)
                    out_cols[4].append(lbl_val)
                    out_cols[5].append(st_val)
                    out_cols[6].append(en_val)
                    if cur_is_person:
                        person_label_buf.append((cur_owner, k_val, lk_id, ten_val, lbl_val, st_val, en_val))
                cur_group.clear()
                if len(out_cols[0]) >= _BATCH_FLUSH:
                    _flush_dedup_chunk(dedup_writer, out_cols)
                if len(person_label_buf) >= _BATCH_FLUSH:
                    db.executemany(
                        "INSERT INTO person_label(owner, k, label_kind_id, tenure, label, start, end) VALUES(?, ?, ?, ?, ?, ?, ?)",
                        person_label_buf,
                    )
                    person_label_buf.clear()
            cur_owner = int(num)
            cur_is_person = kind == "person"
            k_val = label_key(raw_lbl)
            lk_id = label_kind_map[lk_name]
            if tenure is None or (isinstance(tenure, str) and not tenure.strip()):
                ten_val = TENURE_NULL_SENTINEL
            else:
                ten_val = int(tenure)
                if ten_val == TENURE_NULL_SENTINEL:
                    raise ValueError(
                        f"Label tenure collides with reserved TENURE_NULL_SENTINEL ({TENURE_NULL_SENTINEL})"
                    )
            stored_lbl = None if raw_lbl == cname else raw_lbl
            st_val = pack_date(vf)
            en_val = pack_date(vt)
            pk = (k_val, lk_id, ten_val)
            cand = (stored_lbl, st_val, en_val)
            if pk in cur_group:
                cur_group[pk] = _choose_label_winner(cur_group[pk], cand)
            else:
                cur_group[pk] = cand

        if cur_owner is not None and cur_group:
            for (k_val, lk_id, ten_val), (lbl_val, st_val, en_val) in sorted(cur_group.items()):
                out_cols[0].append(k_val)
                out_cols[1].append(cur_owner)
                out_cols[2].append(lk_id)
                out_cols[3].append(ten_val)
                out_cols[4].append(lbl_val)
                out_cols[5].append(st_val)
                out_cols[6].append(en_val)
                if cur_is_person:
                    person_label_buf.append((cur_owner, k_val, lk_id, ten_val, lbl_val, st_val, en_val))
            cur_group.clear()
        _flush_dedup_chunk(dedup_writer, out_cols)

    if person_label_buf:
        db.executemany(
            "INSERT INTO person_label(owner, k, label_kind_id, tenure, label, start, end) VALUES(?, ?, ?, ?, ?, ?, ?)",
            person_label_buf,
        )
        person_label_buf.clear()
    con.execute("SET preserve_insertion_order = false")
    labels_by_owner_pq.unlink(missing_ok=True)

    # Spill sorted deduped labels in exact WITHOUT ROWID `label` PK order `(k, owner, label_kind_id, tenure)`.
    con.execute(f"""
        COPY (
            SELECT k, owner, label_kind_id, tenure, label, start, "end"
            FROM read_parquet({dedup_unsorted_sql})
            ORDER BY k, owner, label_kind_id, tenure
        ) TO {dedup_stage_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 65536)
    """)
    dedup_unsorted_pq.unlink(missing_ok=True)

    con.execute("SET preserve_insertion_order = true")
    db.executemany(
        "INSERT INTO label(k, owner, label_kind_id, tenure, label, start, end) VALUES(?, ?, ?, ?, ?, ?, ?)",
        _rows(con, f'SELECT k, owner, label_kind_id, tenure, label, start, "end" FROM read_parquet({dedup_stage_sql})'),
    )
    con.execute("SET preserve_insertion_order = false")
    dedup_stage_pq.unlink(missing_ok=True)

    return kind_map, system_map, label_kind_map


def _finalize_indexes_v2(
    db: sqlite3.Connection,
    *,
    kind_map: Mapping[str, int],
    system_map: Mapping[str, int],
    label_kind_map: Mapping[str, int],
) -> None:
    chamber_ids = sorted(system_map[s] for s in ("lis", "house_history") if s in system_map)
    if chamber_ids:
        chamber_csv = ",".join(str(cid) for cid in chamber_ids)
        db.execute(f"CREATE INDEX chamber ON identifier(owner) WHERE system_id IN ({chamber_csv})")

    # Person FTS5 keyed on entity.rowid (detail=none, columnsize=0; PersonMentionIndex scores shortlist).
    db.execute("CREATE VIRTUAL TABLE person_name USING fts5(k, content='', detail=none, columnsize=0)")
    person_kind_id = kind_map.get("person")
    if person_kind_id is not None:
        # Aggregate distinct non-empty label keys per person entity.rowid into one FTS5 document per person.
        cur_owner: int | None = None
        keys_buf: list[str] = []
        fts_batch: list[tuple[int, str]] = []
        for owner, k_val in db.execute("SELECT owner, k FROM person_label ORDER BY owner, k"):
            if cur_owner is not None and owner != cur_owner:
                doc = " ".join(dict.fromkeys(k for k in keys_buf if k))
                if doc:
                    fts_batch.append((cur_owner, doc))
                keys_buf.clear()
                if len(fts_batch) >= 8192:
                    db.executemany("INSERT INTO person_name(rowid, k) VALUES(?, ?)", fts_batch)
                    fts_batch.clear()
            cur_owner = int(owner)
            if k_val:
                keys_buf.append(k_val)
        if cur_owner is not None and keys_buf:
            doc = " ".join(dict.fromkeys(k for k in keys_buf if k))
            if doc:
                fts_batch.append((cur_owner, doc))
        if fts_batch:
            db.executemany("INSERT INTO person_name(rowid, k) VALUES(?, ?)", fts_batch)

    # Compact Cached-DF Okapi BM25 Org FTS5 (`detail=none, columnsize=0`) + `org_alias_name` + `term_df`:
    # Eliminates SQLite FTS5's O(DF) posting-list scan in `fts5Bm25GetData()` AND drops `org_name_docsize`
    # (~78 MiB saved), while indexing all Ring-1 publishable non-canonical org aliases (dba/former/alias/short).
    db.execute("CREATE VIRTUAL TABLE org_name USING fts5(k, content='', detail=none, columnsize=0)")
    db.execute("CREATE TABLE org_alias_map(rowid INTEGER PRIMARY KEY, owner INTEGER NOT NULL, label TEXT NOT NULL)")
    db.execute("CREATE VIRTUAL TABLE org_alias_name USING fts5(k, content='', detail=none, columnsize=0)")
    db.execute("CREATE TABLE term_df(term TEXT PRIMARY KEY, df INTEGER NOT NULL) WITHOUT ROWID")
    db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID")

    term_counts: Counter[str] = Counter()
    org_doc_count = 0
    org_total_tokens = 0
    org_kind_id = kind_map.get("organization")
    if org_kind_id is not None:
        org_batch: list[tuple[int, str]] = []
        # Exclude retired split/withdrawn orgs (current_id = X'') from org_name & term_df.
        for rowid, cname in db.execute(
            """SELECT rowid, name FROM entity
               WHERE kind_id = ? AND (current_id IS NULL OR current_id <> X'')
               ORDER BY rowid""",
            (org_kind_id,),
        ):
            k_val = label_key(cname)
            if k_val:
                toks = k_val.split()
                org_doc_count += 1
                org_total_tokens += len(toks)
                for tok in set(toks):
                    term_counts[tok] += 1
                org_batch.append((int(rowid), k_val))
                if len(org_batch) >= 8192:
                    db.executemany("INSERT INTO org_name(rowid, k) VALUES(?, ?)", org_batch)
                    org_batch.clear()
        if org_batch:
            db.executemany("INSERT INTO org_name(rowid, k) VALUES(?, ?)", org_batch)

        # Index distinct non-canonical, non-matching_alias Ring-1 org aliases ordered by owner
        # (`entity.rowid`, which is already ordered by authority_count DESC, id ASC), excluding split/withdrawn.
        canon_lk_id = label_kind_map.get("canonical")
        if canon_lk_id is not None:
            alias_sql = """
                SELECT l.owner, l.k, COALESCE(l.label, e.name) AS raw_label, e.name AS canonical_name
                FROM label l
                JOIN entity e ON e.rowid = l.owner
                WHERE e.kind_id = ?
                  AND (e.current_id IS NULL OR e.current_id <> X'')
                  AND l.label_kind_id != ?
                ORDER BY l.owner, l.k, raw_label
            """
            alias_params: tuple[Any, ...] = (org_kind_id, canon_lk_id)
        else:
            alias_sql = """
                SELECT l.owner, l.k, COALESCE(l.label, e.name) AS raw_label, e.name AS canonical_name
                FROM label l
                JOIN entity e ON e.rowid = l.owner
                WHERE e.kind_id = ?
                  AND (e.current_id IS NULL OR e.current_id <> X'')
                ORDER BY l.owner, l.k, raw_label
            """
            alias_params = (org_kind_id,)

        alias_rowid = 0
        cur_alias_owner: int | None = None
        cur_canon_key = ""
        seen_owner_keys: set[str] = set()
        alias_map_batch: list[tuple[int, int, str]] = []
        alias_fts_batch: list[tuple[int, str]] = []
        for owner, k_val, raw_label, cname in db.execute(alias_sql, alias_params):
            if not k_val:
                continue
            owner_int = int(owner)
            if owner_int != cur_alias_owner:
                cur_alias_owner = owner_int
                cur_canon_key = label_key(cname)
                seen_owner_keys.clear()
            if k_val == cur_canon_key or k_val in seen_owner_keys:
                continue
            seen_owner_keys.add(k_val)
            alias_rowid += 1
            toks = k_val.split()
            org_doc_count += 1
            org_total_tokens += len(toks)
            for tok in set(toks):
                term_counts[tok] += 1
            alias_map_batch.append((alias_rowid, owner_int, raw_label))
            alias_fts_batch.append((alias_rowid, k_val))
            if len(alias_map_batch) >= 8192:
                db.executemany(
                    "INSERT INTO org_alias_map(rowid, owner, label) VALUES(?, ?, ?)",
                    alias_map_batch,
                )
                db.executemany(
                    "INSERT INTO org_alias_name(rowid, k) VALUES(?, ?)",
                    alias_fts_batch,
                )
                alias_map_batch.clear()
                alias_fts_batch.clear()
        if alias_map_batch:
            db.executemany(
                "INSERT INTO org_alias_map(rowid, owner, label) VALUES(?, ?, ?)",
                alias_map_batch,
            )
            db.executemany(
                "INSERT INTO org_alias_name(rowid, k) VALUES(?, ?)",
                alias_fts_batch,
            )

    if term_counts:
        df_batch: list[tuple[str, int]] = []
        for term in sorted(term_counts):
            df_val = term_counts[term]
            if df_val >= 2:
                df_batch.append((term, df_val))
                if len(df_batch) >= 16384:
                    db.executemany("INSERT INTO term_df(term, df) VALUES(?, ?)", df_batch)
                    df_batch.clear()
        if df_batch:
            db.executemany("INSERT INTO term_df(term, df) VALUES(?, ?)", df_batch)

    org_avgdl = (org_total_tokens / org_doc_count) if org_doc_count > 0 else 1.0
    db.executemany(
        "INSERT INTO meta(key, value) VALUES(?, ?)",
        [
            ("org_avgdl", repr(org_avgdl)),
            ("org_doc_count", str(org_doc_count)),
        ],
    )

    db.executescript("""
        INSERT INTO person_name(person_name) VALUES('optimize');
        INSERT INTO person_name(person_name) VALUES('integrity-check');
        INSERT INTO org_name(org_name) VALUES('optimize');
        INSERT INTO org_name(org_name) VALUES('integrity-check');
        INSERT INTO org_alias_name(org_alias_name) VALUES('optimize');
        INSERT INTO org_alias_name(org_alias_name) VALUES('integrity-check');
    """)


def _compress_zstd(src: Path, dst: Path, *, level: int = _DEFAULT_ZSTD_LEVEL) -> tuple[str, int]:
    """Deterministically stream-compress `src` to `dst` using pinned `backports.zstd` primary backend."""
    bzstd: Any = None
    try:
        import backports.zstd as bzstd  # type: ignore[import-not-found]
    except ImportError:
        bzstd = None

    hasher = hashlib.sha256()
    if bzstd is not None:
        with src.open("rb") as inp, bzstd.open(dst, "wb", level=level) as out:
            while chunk := inp.read(_ZSTD_CHUNK_BYTES):
                out.write(chunk)
    else:
        import zstandard as zstd_mod  # type: ignore[import-not-found]

        cctx = zstd_mod.ZstdCompressor(level=level)
        with src.open("rb") as inp, dst.open("wb") as out:
            with cctx.stream_writer(out, closefd=False) as writer:
                while chunk := inp.read(_ZSTD_CHUNK_BYTES):
                    writer.write(chunk)

    with dst.open("rb") as f:
        while chunk := f.read(_ZSTD_CHUNK_BYTES):
            hasher.update(chunk)
    return hasher.hexdigest(), dst.stat().st_size


def challenge(
    resolver: Resolver,
    items,
    *,
    ring2_lookup: ParquetRing2ExactIdLookup | None = None,
) -> dict[str, int]:
    """Replay published endpoint pairs. Never embed challenge data or private negatives in the pack."""
    outcomes: Counter[str] = Counter()
    for item in items:
        if item["expected"] == "unlabeled":
            outcomes["unlabeled"] += 1
            continue
        pair = []
        for side in (item["left"], item["right"]):
            hit = resolver.resolve(
                source_system=side["system"],
                source_identifier=side["id"],
                entity_kind=item["entity_kind"],
            )
            if (
                hit["verdict"] != "MATCH"
                and hit.get("reason") == "no_current_identifier"
                and ring2_lookup is not None
            ):
                hit = ring2_lookup.resolve_exact_id(
                    source_system=side["system"],
                    source_identifier=side["id"],
                    entity_kind=item["entity_kind"],
                )
            pair.append(hit)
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


def _read_duckdb_size_env(name: str, default: str) -> str:
    raw = (os.environ.get(name) or "").strip()
    val = raw or default
    if not _DUCKDB_SIZE_RE.fullmatch(val):
        raise ValueError(
            f"{name} must be a valid DuckDB byte size (e.g. '8GB', '512MB'), got {val!r}"
        )
    return val


def build(
    export: Path,
    target: Path,
    *,
    publication_sha256: str,
    format_version: str = FORMAT,
    emit_zst: bool = False,
    zst_path: Path | None = None,
    zst_level: int = _DEFAULT_ZSTD_LEVEL,
) -> dict[str, Any]:
    """Build to a new directory. A failed build leaves the selected version intact."""
    if format_version not in SUPPORTED_FORMATS:
        raise ValueError(f"Unsupported resolver format_version: {format_version!r}")
    if not isinstance(emit_zst, bool):
        raise ValueError("emit_zst must be a bool")
    if not isinstance(zst_level, int) or isinstance(zst_level, bool) or not 1 <= zst_level <= 22:
        raise ValueError(f"zst_level must be an integer in 1..22, got {zst_level!r}")
    target = target.absolute()
    if target.exists() or target.is_symlink():
        raise FileExistsError(target)
    export_resolved = export.resolve()
    target_resolved = target.resolve()
    if target_resolved.is_relative_to(export_resolved):
        raise ValueError("Keep the pack outside the source export")

    final_zst_path: Path | None = None
    if emit_zst:
        final_zst_path = (
            Path(zst_path).absolute()
            if zst_path is not None
            else target.parent / f"{target.name}.sqlite3.zst"
        )
        if final_zst_path.exists() or final_zst_path.is_symlink():
            raise FileExistsError(final_zst_path)
        if final_zst_path.resolve().is_relative_to(target_resolved):
            raise ValueError("Keep the .zst sidecar outside the closed resolver directory")

    mem_limit = _read_duckdb_size_env("SPICYENTITIES_RESOLVER_DUCKDB_MEMORY_LIMIT", "8GB")
    max_temp = _read_duckdb_size_env("SPICYENTITIES_RESOLVER_DUCKDB_MAX_TEMP", "64GB")
    staged_zst: Path | None = None
    try:
        with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
            stage = Path(tmp) / "sealed"
            stage.mkdir()
            path = stage / DATABASE
            duckdb_path = Path(tmp) / "resolver_pack_build.duckdb"
            work_dir = Path(tmp)
            kind_map: dict[str, int] = {}
            system_map: dict[str, int] = {}
            label_kind_map: dict[str, int] = {}
            page_size = 8192 if format_version == FORMAT_V2 else 4096
            with closing(sqlite3.connect(path)) as db:
                with db:
                    with duckdb.connect(
                        str(duckdb_path),
                        config={
                            "threads": 1,
                            "memory_limit": mem_limit,
                            "preserve_insertion_order": False,
                            "temp_directory": tmp,
                            "max_temp_directory_size": max_temp,
                        },
                    ) as con:
                        publication, day, has_projected = _inputs(con, export_resolved, publication_sha256)
                        db.executescript(f"""
                            PRAGMA page_size={page_size};
                            PRAGMA cache_size=-65536;
                            PRAGMA journal_mode=OFF;
                            PRAGMA synchronous=OFF;
                            PRAGMA temp_store=FILE;
                            CREATE TABLE snapshot(format TEXT NOT NULL, release TEXT NOT NULL,
                                                  day TEXT NOT NULL, publication TEXT NOT NULL);
                            BEGIN;
                        """)
                        db.execute(
                            "INSERT INTO snapshot VALUES(?,?,?,?)",
                            [format_version, publication["releaseId"], day, publication_sha256],
                        )
                        government = "government_units" in publication["tables"]
                        if format_version == FORMAT_V1:
                            _populate_v1(con, db, day, government=government, work_dir=work_dir)
                        else:
                            kind_map, system_map, label_kind_map = _populate_v2(
                                con,
                                db,
                                day,
                                government=government,
                                has_projected=has_projected,
                                work_dir=work_dir,
                            )
                    # Release DuckDB buffers and scratch files before SQLite builds FTS5/indexes.
                    for scratch in (duckdb_path, work_dir / "owners.parquet", work_dir / "full_owners.parquet"):
                        if scratch.exists():
                            scratch.unlink()
                    if format_version == FORMAT_V1:
                        _finalize_indexes_v1(db)
                    else:
                        _finalize_indexes_v2(
                            db,
                            kind_map=kind_map,
                            system_map=system_map,
                            label_kind_map=label_kind_map,
                        )
                if format_version == FORMAT_V2:
                    # Reclaim FTS5 optimize freelist & B-tree split slack into dense 8K pages before SHA-256 seal.
                    db.isolation_level = None
                    db.execute("VACUUM")

            meta: dict[str, Any] = {
                "format": format_version,
                "runtime": RUNTIME,
                "releaseId": publication["releaseId"],
                "asOf": day,
                "publicationSha256": publication_sha256,
                "privacy": "publishable",
                "sha256": digest(path),
                "bytes": path.stat().st_size,
            }

            zst_receipt_fields: dict[str, Any] = {}
            if emit_zst and final_zst_path is not None:
                # Stage .zst directly on final_zst_path.parent (same filesystem -> atomic os.replace, no EXDEV)
                # BEFORE committing target.
                final_zst_path.parent.mkdir(parents=True, exist_ok=True)
                if final_zst_path.exists() or final_zst_path.is_symlink():
                    raise FileExistsError(final_zst_path)
                if final_zst_path.resolve().is_relative_to(target_resolved):
                    raise ValueError("Keep the .zst sidecar outside the closed resolver directory")
                fd, tmp_zst_name = tempfile.mkstemp(
                    prefix=".resolver-zst-", suffix=".tmp", dir=final_zst_path.parent
                )
                os.close(fd)
                staged_zst = Path(tmp_zst_name)
                zst_sha, zst_bytes = _compress_zstd(path, staged_zst, level=zst_level)
                # Always record canonical wire filename inside resolver.json so sealSha256 is
                # invariant to local target.name / zst_path and matches consumer expectations.
                meta["compressed"] = {
                    "codec": "zstd",
                    "path": f"{DATABASE}.zst",
                    "bytes": zst_bytes,
                    "sha256": zst_sha,
                }
                zst_receipt_fields = {
                    "zstPath": str(final_zst_path),
                    "zstSha256": zst_sha,
                    "zstBytes": zst_bytes,
                }

            seal = stage / SEAL
            seal.write_text(json.dumps(meta, sort_keys=True) + "\n", encoding="utf-8")
            pin = digest(seal)
            with Resolver(stage, seal_sha256=pin) as resolver:
                sig_params = inspect.signature(challenge).parameters
                accepts_ring2 = "ring2_lookup" in sig_params or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
                )
                if format_version == FORMAT_V2 and accepts_ring2:
                    with ParquetRing2ExactIdLookup(
                        export_resolved, publication_sha256=publication_sha256
                    ) as ring2:
                        results = challenge(resolver, load_challenge(), ring2_lookup=ring2)
                else:
                    results = challenge(resolver, load_challenge())
            os.rename(stage, target)
            if staged_zst is not None and final_zst_path is not None:
                try:
                    os.replace(staged_zst, final_zst_path)
                    staged_zst = None
                except BaseException:
                    # Roll back target into stage so a failed .zst commit never leaves target without its .zst!
                    try:
                        os.rename(target, stage)
                    except OSError:
                        pass
                    raise
    finally:
        if staged_zst is not None:
            staged_zst.unlink(missing_ok=True)
    return {
        **meta,
        **zst_receipt_fields,
        "sealSha256": pin,
        "challenge": results,
        "challengeSha256": digest(CHALLENGE_PATH),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("target", type=Path)
    parser.add_argument("--publication-sha256", required=True)
    parser.add_argument("--format-version", choices=sorted(SUPPORTED_FORMATS), default=FORMAT)
    parser.add_argument("--emit-zst", action="store_true")
    parser.add_argument("--zst-path", type=Path, default=None)
    print(json.dumps(build(**vars(parser.parse_args())), sort_keys=True))
