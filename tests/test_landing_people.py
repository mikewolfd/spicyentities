"""Column-wise Arrow/DuckDB BulkRows people landing tests and 100K benchmark (ss-oiux Pillar 3)."""

from __future__ import annotations

import json
import time
import tracemalloc
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities._seed_data import BulkRows
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.guards import PERSON_PRIMARY_ROLES, system_pattern
from spicyentities.landing_people import (
    ENTITY_NAMES_SCHEMA,
    IDENTIFIERS_SCHEMA,
    LABELS_SCHEMA,
    PEOPLE_SCHEMA,
    empty_materialized_people_bulk,
    empty_people_landing,
    land_people_bulk,
    materialize_people_bulk,
)
from spicyentities.names import normalize_name
from spicyentities.paths import DATAMAP_ROOT


def _odcs_pyarrow_schema(table_name: str) -> pa.Schema:
    backend = DdkSeedCatalogBackend()
    odcs = json.loads((DATAMAP_ROOT / "linked/linked.odcs.json").read_bytes())
    target, = (obj for obj in odcs["schema"] if obj["name"] == table_name)
    return backend.odcs_schema_to_pyarrow({"properties": target["properties"]}, pa)


def test_bulk_people_schemas_match_linked_odcs_types_and_nullability() -> None:
    """Exact column names, Arrow types, and non-nullability parity with linked/people, entity-identifiers, entity-labels."""
    assert PEOPLE_SCHEMA == _odcs_pyarrow_schema("people")
    assert IDENTIFIERS_SCHEMA == _odcs_pyarrow_schema("entity_identifiers")
    assert LABELS_SCHEMA == _odcs_pyarrow_schema("entity_labels")

    empty_pre = empty_people_landing()
    empty_mat = empty_materialized_people_bulk()
    assert empty_pre.entities.num_rows == 0
    assert empty_mat.people.schema == PEOPLE_SCHEMA
    assert empty_mat.entity_identifiers.schema == IDENTIFIERS_SCHEMA
    assert empty_mat.entity_names.schema == ENTITY_NAMES_SCHEMA
    assert empty_mat.entity_labels.schema == LABELS_SCHEMA


def test_land_and_materialize_people_bulk_validates_normalizes_and_queues(tmp_path: Path) -> None:
    """Admits valid civic people, attaches secondary IDs & aliases, enforces PERSON_PRIMARY_ROLES, and queues misfits."""
    candidates = pa.table({
        "anchor_system": [
            "lda_lobbyist",
            "lda_lobbyist",
            "fec_candidate",
            "lda_lobbyist",  # grammar misfit
            "lda_lobbyist",  # blank name
            "lda_lobbyist",  # invalid role
            "lda_lobbyist",  # already reserved
        ],
        "anchor_identifier": [
            "20001",
            "20002",
            "H2CA12345",
            "NOT-DIGITS",
            "20003",
            "20004",
            "20099",
        ],
        "canonical_name": [
            "José García-López",
            "Elena Vance",
            "Marcus Sterling",
            "Bad Grammar Person",
            "   ",
            "Rogue Role Person",
            "Reserved Person",
        ],
        "birth_year": pa.array([1972, None, 1965, 1980, 1981, 1982, 1983], type=pa.int64()),
        "primary_role": [
            "lobbyist",
            "executive_official",
            "federal_candidate",
            "lobbyist",
            "lobbyist",
            "unapproved_role",
            "lobbyist",
        ],
        "audience": [
            "publishable",
            "publishable",
            "publishable",
            "internal_evidence_only",
            "internal_evidence_only",
            "internal_evidence_only",
            "publishable",
        ],
        "aliases": pa.array(
            [
                ["Jose Garcia", "José García-López"],  # exact canonical dup dropped
                ["E. Vance", "Elena M. Vance"],
                None,
                None,
                None,
                None,
                None,
            ],
            type=pa.list_(pa.string()),
        ),
        "valid_from": pa.array(
            [date(2020, 1, 1), None, date(2022, 1, 1), None, None, None, None],
            type=pa.date32(),
        ),
    })

    extra_ids = pa.table({
        "anchor_system": ["fec_candidate"],
        "anchor_identifier": ["H2CA12345"],
        "source_system": ["bonica_rid"],
        "source_identifier": ["cand999001"],
    })

    patterns = {
        "lda_lobbyist": system_pattern("lda_lobbyist") or r"^[0-9]{1,10}$",
        "fec_candidate": system_pattern("fec_candidate") or r"^[HSP][0-9][A-Z0-9]{7}$",
        "bonica_rid": system_pattern("bonica_rid") or r"^[A-Za-z0-9_-]+$",
    }

    landing = land_people_bulk(
        candidates,
        patterns=patterns,
        reserved=[("lda_lobbyist", "20099")],
        extra_identifiers=extra_ids,
        allowed_roles=PERSON_PRIMARY_ROLES,
        source_sha256="a" * 64,
    )

    assert landing.entities.num_rows == 3
    assert landing.identifiers.num_rows == 4  # 3 primaries + 1 bonica_rid secondary
    assert landing.labels.num_rows == 6  # 3 canonical + 3 distinct aliases
    assert landing.entity_names.num_rows == 6
    assert len(landing.queue) == 3
    assert {q["category"] for q in landing.queue} == {"grammar-misfit", "upstream-hold", "invalid-primary-role"}
    assert landing.stats["lda_lobbyist: already owned in the spine (not minted)"] == 1
    assert landing.stats["lda_lobbyist: entities minted"] == 2
    assert landing.stats["fec_candidate: entities minted"] == 1

    # Verify DuckDB normalized_sql matches Python normalize_name identically.
    for row in landing.entities.to_pylist():
        assert row["normalized_name"] == normalize_name(row["canonical_name"])

    id_map = {
        ("fec_candidate", "H2CA12345"): "person:0000000000000001",
        ("lda_lobbyist", "20001"): "person:0000000000000002",
        ("lda_lobbyist", "20002"): "person:0000000000000003",
    }
    mat_from_map = materialize_people_bulk(landing, id_map)
    id_table = pa.table({
        "anchor_system": ["fec_candidate", "lda_lobbyist", "lda_lobbyist"],
        "anchor_identifier": ["H2CA12345", "20001", "20002"],
        "person_id": ["person:0000000000000001", "person:0000000000000002", "person:0000000000000003"],
    })
    mat_from_arrow = materialize_people_bulk(landing, id_table)

    # Both materialization paths yield byte-identical Arrow tables with exact schemas.
    assert mat_from_map.people.equals(mat_from_arrow.people)
    assert mat_from_map.entity_identifiers.equals(mat_from_arrow.entity_identifiers)
    assert mat_from_map.entity_names.equals(mat_from_arrow.entity_names)
    assert mat_from_map.entity_labels.equals(mat_from_arrow.entity_labels)
    assert mat_from_arrow.people.schema == PEOPLE_SCHEMA
    assert mat_from_arrow.entity_identifiers.schema == IDENTIFIERS_SCHEMA
    assert mat_from_arrow.entity_labels.schema == LABELS_SCHEMA
    assert mat_from_arrow.entity_names.schema == ENTITY_NAMES_SCHEMA

    # Verify BulkRows Parquet write round-trip parity (mirrors build.py:1299-1304).
    bulk_rows = BulkRows([], mat_from_arrow.people, mat_from_arrow.sources)
    base_tbl = pa.Table.from_pylist(bulk_rows, schema=PEOPLE_SCHEMA)
    combined = pa.concat_tables([base_tbl, bulk_rows.bulk])
    out_pq = tmp_path / "people.parquet"
    pq.write_table(combined, out_pq)
    read_back = pq.read_table(out_pq)
    assert read_back.schema == PEOPLE_SCHEMA
    assert read_back.num_rows == 3
    assert read_back["person_id"].to_pylist() == [
        "person:0000000000000001",
        "person:0000000000000002",
        "person:0000000000000003",
    ]


def test_bulk_people_100k_benchmark_low_memory_and_deterministic_ordering() -> None:
    """ss-oiux Pillar 3: 100,000-row synthetic benchmark proving low Python heap and deterministic ordering."""
    n = 100_000
    roles = ("lobbyist", "federal_candidate", "executive_official", "non_article_iii_judge")
    ids_fwd = [f"{i + 1:07d}" for i in range(n)]
    names_fwd = [f"Civic Person {i:06d}" for i in range(n)]
    roles_fwd = [roles[i % len(roles)] for i in range(n)]
    births_fwd = [1940 + (i % 60) if i % 3 else None for i in range(n)]

    cand_fwd = pa.table({
        "anchor_system": pa.array(["lda_lobbyist"] * n, type=pa.string()),
        "anchor_identifier": pa.array(ids_fwd, type=pa.string()),
        "canonical_name": pa.array(names_fwd, type=pa.string()),
        "birth_year": pa.array(births_fwd, type=pa.int64()),
        "primary_role": pa.array(roles_fwd, type=pa.string()),
        "audience": pa.array(["publishable"] * n, type=pa.string()),
    })
    anchor_ids = pa.table({
        "anchor_system": pa.array(["lda_lobbyist"] * n, type=pa.string()),
        "anchor_identifier": pa.array(ids_fwd, type=pa.string()),
        "person_id": pa.array([f"person:{i:016x}" for i in range(n)], type=pa.string()),
    })
    patterns = {"lda_lobbyist": r"^[0-9]{1,10}$"}

    tracemalloc.start()
    t0 = time.perf_counter()
    landing = land_people_bulk(cand_fwd, patterns=patterns, source_sha256="b" * 64)
    materialized = materialize_people_bulk(landing, anchor_ids)
    elapsed = time.perf_counter() - t0
    _current, peak_py_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert materialized.people.num_rows == n
    assert materialized.entity_identifiers.num_rows == n
    assert materialized.entity_names.num_rows == n
    assert materialized.entity_labels.num_rows == n
    assert materialized.people.schema == PEOPLE_SCHEMA
    assert materialized.entity_identifiers.schema == IDENTIFIERS_SCHEMA
    assert materialized.entity_labels.schema == LABELS_SCHEMA

    # Zero-dict columnar path must keep Python heap peak tiny (< 40 MiB for 100K rows; dict path took ~1.3 GiB for 34K).
    peak_py_mib = peak_py_bytes / (1024 * 1024)
    assert peak_py_mib < 40.0, f"Python tracemalloc peak too high for 100K BulkRows people: {peak_py_mib:.2f} MiB"
    assert elapsed < 20.0, f"100K BulkRows people landing took too long: {elapsed:.2f}s"

    # Reversed input order must yield byte-identical deterministic output tables.
    cand_rev = cand_fwd.take(pa.array(range(n - 1, -1, -1), type=pa.int64()))
    landing_rev = land_people_bulk(cand_rev, patterns=patterns, source_sha256="b" * 64)
    mat_rev = materialize_people_bulk(landing_rev, anchor_ids)
    assert materialized.people.equals(mat_rev.people)
    assert materialized.entity_identifiers.equals(mat_rev.entity_identifiers)
    assert materialized.entity_labels.equals(mat_rev.entity_labels)
    assert materialized.entity_names.equals(mat_rev.entity_names)
