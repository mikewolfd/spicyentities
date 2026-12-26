"""Tests for spicyentities.dossier and spicyentities.power_diff."""

from __future__ import annotations

import json
import os
import re
import threading
import time
import zlib
from collections.abc import Mapping
from datetime import date
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import ddk_sidecar
from spicyentities import dossier as dossier_mod
from spicyentities import power_diff as power_diff_mod
from spicyentities.dossier import (
    DEFAULT_STATUTORY_NOTICE,
    DossierSource,
    DossierSourceError,
    PrivacyViolationError,
    clear_source_cache,
    dossier,
)
from spicyentities.power_diff import power_diff, render_power_diff_markdown

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module", autouse=True)
def _httpfs_installed() -> None:
    """Install DuckDB's httpfs on a fresh machine; ``dossier`` only loads it.

    Offline, the install fails too, and the tests that read over HTTP then fail with their own error.
    """
    con = duckdb.connect()
    try:
        con.execute("LOAD httpfs")
    except duckdb.Error:
        try:
            con.execute("INSTALL httpfs")
        except duckdb.Error:
            pass
    finally:
        con.close()


# ---------------------------------------------------------------------------
# Synthetic v1 / v2 / Iceberg fixture builders
# ---------------------------------------------------------------------------


def _write_parquet_file(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, path, compression="zstd")
    raw = path.read_bytes()
    return {
        "sha256": sha256(raw).hexdigest(),
        "bytes": len(raw),
        "rows": table.num_rows,
        "rowGroups": pq.ParquetFile(path).num_row_groups,
    }


def _schemas() -> dict[str, pa.Schema]:
    return {
        "people": pa.schema(
            [
                ("person_id", pa.string()),
                ("canonical_name", pa.string()),
                ("normalized_name", pa.string()),
                ("birth_year", pa.int64()),
                ("primary_role", pa.string()),
                ("status", pa.string()),
                ("audience", pa.string()),
            ]
        ),
        "organizations": pa.schema(
            [
                ("org_id", pa.string()),
                ("canonical_name", pa.string()),
                ("org_kind", pa.string()),
                ("parent_org_id", pa.string()),
                ("state", pa.string()),
                ("country", pa.string()),
                ("status", pa.string()),
                ("audience", pa.string()),
            ]
        ),
        "entity_resolution": pa.schema(
            [
                ("entity_id", pa.string()),
                ("entity_kind", pa.string()),
                ("status", pa.string()),
                ("resolution_status", pa.string()),
                ("current_entity_id", pa.string()),
                ("successor_entity_ids", pa.string()),
                ("current_successor_entity_ids", pa.string()),
                ("audience", pa.string()),
                ("as_of", pa.date32()),
            ]
        ),
        "person_crosswalk": pa.schema(
            [
                ("person_id", pa.string()),
                ("as_of", pa.date32()),
                ("canonical_name", pa.string()),
                ("primary_role", pa.string()),
                ("birth_year", pa.int64()),
                ("status", pa.string()),
                ("audience", pa.string()),
                ("bioguide_id", pa.string()),
                ("fjc_nid", pa.string()),
                ("courtlistener_person_id", pa.string()),
                ("scdb_justice_id", pa.string()),
                ("fec_candidate_id", pa.string()),
                ("npi", pa.string()),
                ("icpsr_id", pa.string()),
                ("fec_candidate_ids", pa.list_(pa.string())),
                ("icpsr_ids", pa.list_(pa.string())),
            ]
        ),
        "organization_crosswalk": pa.schema(
            [
                ("org_id", pa.string()),
                ("as_of", pa.date32()),
                ("canonical_name", pa.string()),
                ("org_kind", pa.string()),
                ("parent_org_id", pa.string()),
                ("status", pa.string()),
                ("audience", pa.string()),
                ("agency_id", pa.string()),
                ("agency_code", pa.string()),
                ("uei", pa.string()),
                ("ein", pa.string()),
                ("sec_cik", pa.string()),
                ("fec_committee_id", pa.string()),
                ("lda_registrant_id", pa.string()),
                ("lda_client_id", pa.string()),
                ("state", pa.string()),
                ("country", pa.string()),
                ("regulations_gov_agency_codes", pa.list_(pa.string())),
            ]
        ),
        "entity_identifiers": pa.schema(
            [
                ("entity_kind", pa.string()),
                ("source_system", pa.string()),
                ("source_identifier", pa.string()),
                ("person_id", pa.string()),
                ("org_id", pa.string()),
                ("is_primary", pa.bool_()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
                ("audience", pa.string()),
            ]
        ),
        "entity_labels": pa.schema(
            [
                ("entity_id", pa.string()),
                ("label_kind", pa.string()),
                ("label", pa.string()),
                ("tenure", pa.int64()),
                ("entity_kind", pa.string()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
            ]
        ),
        "entity_lifecycle_events": pa.schema(
            [
                ("event_id", pa.string()),
                ("entity_id", pa.string()),
                ("entity_kind", pa.string()),
                ("event_kind", pa.string()),
                ("effective_on", pa.date32()),
                ("related_entity_id", pa.string()),
                ("evidence", pa.string()),
            ]
        ),
        "entity_redirects": pa.schema(
            [
                ("superseded_id", pa.string()),
                ("entity_kind", pa.string()),
                ("current_id", pa.string()),
                ("reason", pa.string()),
                ("since", pa.date32()),
            ]
        ),
        "projected_relationships": pa.schema(
            [
                ("relationship_key", pa.string()),
                ("as_of", pa.date32()),
                ("relationship_type", pa.string()),
                ("subject_kind", pa.string()),
                ("subject_system", pa.string()),
                ("subject_identifier", pa.string()),
                ("subject_entity_id", pa.string()),
                ("object_kind", pa.string()),
                ("object_system", pa.string()),
                ("object_identifier", pa.string()),
                ("object_entity_id", pa.string()),
                ("role_detail", pa.string()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
                ("is_current", pa.bool_()),
                ("assumed_open", pa.bool_()),
                ("asserted_by", pa.string()),
                ("episode_count", pa.int64()),
                ("date_precision", pa.string()),
                ("episode_evidence", pa.string()),
                ("conflict", pa.bool_()),
                ("audience", pa.string()),
                ("observation_span_mismatch", pa.bool_()),
            ]
        ),
        "relationship_episodes": pa.schema(
            [
                ("relationship_key", pa.string()),
                ("asserted_by", pa.string()),
                ("episode_ordinal", pa.int64()),
                ("as_of", pa.date32()),
                ("relationship_type", pa.string()),
                ("subject_kind", pa.string()),
                ("subject_system", pa.string()),
                ("subject_identifier", pa.string()),
                ("subject_entity_id", pa.string()),
                ("object_kind", pa.string()),
                ("object_system", pa.string()),
                ("object_identifier", pa.string()),
                ("object_entity_id", pa.string()),
                ("role_detail", pa.string()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
                ("end_kind", pa.string()),
                ("date_precision", pa.string()),
                ("date_basis", pa.string()),
                ("observed_at", pa.date32()),
                ("evidence_locator", pa.string()),
                ("audience", pa.string()),
            ]
        ),
    }


def _make_rel_row(
    *,
    rkey: str,
    rtype: str,
    skind: str,
    sid: str,
    okind: str,
    oid: str,
    as_of: date = date(2026, 12, 1),
    valid_from: date = date(2024, 1, 1),
    valid_through: date | None = None,
    is_current: bool = True,
    assumed_open: bool = False,
    conflict: bool = False,
    asserted_by: str = "test:source",
    role_detail: str | None = None,
    audience: str = "publishable",
) -> dict[str, Any]:
    return {
        "relationship_key": rkey,
        "as_of": as_of,
        "relationship_type": rtype,
        "subject_kind": skind,
        "subject_system": "sam",
        "subject_identifier": sid,
        "subject_entity_id": sid,
        "object_kind": okind,
        "object_system": "sam",
        "object_identifier": oid,
        "object_entity_id": oid,
        "role_detail": role_detail,
        "valid_from": valid_from,
        "valid_through": valid_through,
        "is_current": is_current,
        "assumed_open": assumed_open,
        "asserted_by": asserted_by,
        "episode_count": 1,
        "date_precision": "exact_day",
        "episode_evidence": "",
        "conflict": conflict,
        "audience": audience,
        "observation_span_mismatch": False,
    }


def _make_episode_row(
    rel: dict[str, Any],
    locator: str,
    *,
    ordinal: int = 1,
    audience: str = "publishable",
) -> dict[str, Any]:
    return {
        "relationship_key": rel["relationship_key"],
        "asserted_by": rel["asserted_by"],
        "episode_ordinal": ordinal,
        "as_of": rel["as_of"],
        "relationship_type": rel["relationship_type"],
        "subject_kind": rel["subject_kind"],
        "subject_system": rel["subject_system"],
        "subject_identifier": rel["subject_identifier"],
        "subject_entity_id": rel["subject_entity_id"],
        "object_kind": rel["object_kind"],
        "object_system": rel["object_system"],
        "object_identifier": rel["object_identifier"],
        "object_entity_id": rel["object_entity_id"],
        "role_detail": rel["role_detail"],
        "valid_from": rel["valid_from"],
        "valid_through": rel["valid_through"],
        "end_kind": "open" if rel["valid_through"] is None else "exact",
        "date_precision": "exact_day",
        "date_basis": "stated",
        "observed_at": rel["as_of"],
        "evidence_locator": locator,
        "audience": audience,
    }


def _build_fixture_dataset(*, inject_private_leaks: bool = False) -> dict[str, list[dict[str, Any]]]:
    as_of = date(2026, 12, 1)
    people = [
        {
            "person_id": "person:alice",
            "canonical_name": "Alice Public",
            "normalized_name": "alice public",
            "birth_year": 1975,
            "primary_role": "legislator",
            "status": "active",
            "audience": "publishable",
        },
        {
            "person_id": "person:bob",
            "canonical_name": "Bob Lobbyist",
            "normalized_name": "bob lobbyist",
            "birth_year": 1980,
            "primary_role": "lobbyist",
            "status": "active",
            "audience": "publishable",
        },
    ]
    orgs = [
        {
            "org_id": "org:acme",
            "canonical_name": "Acme Defense Corp",
            "org_kind": "corporation",
            "parent_org_id": "org:parent1",
            "state": "VA",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:parent1",
            "canonical_name": "Parent Holdings Inc",
            "org_kind": "corporation",
            "parent_org_id": "org:grandparent",
            "state": "DE",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:grandparent",
            "canonical_name": "Global Apex Group",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "NY",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:sub1",
            "canonical_name": "Acme Sub LLC",
            "org_kind": "corporation",
            "parent_org_id": "org:acme",
            "state": "VA",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:lobby_firm",
            "canonical_name": "K Street Advisors LLP",
            "org_kind": "lobbying_firm",
            "parent_org_id": None,
            "state": "DC",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:ofac",
            "canonical_name": "Treasury OFAC",
            "org_kind": "federal_agency",
            "parent_org_id": None,
            "state": "DC",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:fund10",
            "canonical_name": "Civic Index Fund",
            "org_kind": "investment_fund",
            "parent_org_id": None,
            "state": "NY",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:acme_old",
            "canonical_name": "Acme Legacy Corp",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "VA",
            "country": "US",
            "status": "merged",
            "audience": "publishable",
        },
        {
            "org_id": "org:split_old",
            "canonical_name": "Former Combined Bureau",
            "org_kind": "federal_agency",
            "parent_org_id": None,
            "state": "DC",
            "country": "US",
            "status": "split",
            "audience": "publishable",
        },
        # Cycle nodes: org:cyc_a -> org:cyc_b -> org:cyc_a, plus self-loop org:cyc_self -> org:cyc_self
        {
            "org_id": "org:cyc_a",
            "canonical_name": "Cycle Alpha Corp",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "DE",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:cyc_b",
            "canonical_name": "Cycle Beta Corp",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "DE",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:cyc_self",
            "canonical_name": "Self Loop Inc",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "DE",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:disputed_parent",
            "canonical_name": "Disputed Parent Co",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "TX",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
        {
            "org_id": "org:behind_disputed",
            "canonical_name": "Behind Disputed Grandparent",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "TX",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        },
    ]

    entity_resolution = [
        *[
            {
                "entity_id": p["person_id"],
                "entity_kind": "person",
                "status": p["status"],
                "resolution_status": "current",
                "current_entity_id": p["person_id"],
                "successor_entity_ids": None,
                "current_successor_entity_ids": p["person_id"],
                "audience": p["audience"],
                "as_of": as_of,
            }
            for p in people
        ],
        *[
            {
                "entity_id": o["org_id"],
                "entity_kind": "organization",
                "status": o["status"],
                "resolution_status": (
                    "redirected"
                    if o["org_id"] == "org:acme_old"
                    else "split"
                    if o["org_id"] == "org:split_old"
                    else "current"
                ),
                "current_entity_id": (
                    "org:acme"
                    if o["org_id"] == "org:acme_old"
                    else None
                    if o["org_id"] == "org:split_old"
                    else o["org_id"]
                ),
                "successor_entity_ids": (
                    "org:acme org:sub1" if o["org_id"] == "org:split_old" else None
                ),
                "current_successor_entity_ids": (
                    "org:acme org:sub1"
                    if o["org_id"] == "org:split_old"
                    else "org:acme"
                    if o["org_id"] == "org:acme_old"
                    else o["org_id"]
                ),
                "audience": o["audience"],
                "as_of": as_of,
            }
            for o in orgs
        ],
    ]

    person_crosswalk = [
        {
            "person_id": "person:alice",
            "as_of": as_of,
            "canonical_name": "Alice Public",
            "primary_role": "legislator",
            "birth_year": 1975,
            "status": "active",
            "audience": "publishable",
            "bioguide_id": "A000001",
            "fjc_nid": None,
            "courtlistener_person_id": None,
            "scdb_justice_id": None,
            "fec_candidate_id": "H0VA01001",
            "npi": None,
            "icpsr_id": "99001",
            "fec_candidate_ids": ["H0VA01001"],
            "icpsr_ids": ["99001"],
        }
    ]
    org_crosswalk = [
        {
            "org_id": "org:acme",
            "as_of": as_of,
            "canonical_name": "Acme Defense Corp",
            "org_kind": "corporation",
            "parent_org_id": "org:parent1",
            "status": "active",
            "audience": "publishable",
            "agency_id": None,
            "agency_code": None,
            "uei": "ACME00000001",
            "ein": "123456789",
            "sec_cik": "0001234567",
            "fec_committee_id": None,
            "lda_registrant_id": None,
            "lda_client_id": "CL-99",
            "state": "VA",
            "country": "US",
            "regulations_gov_agency_codes": [],
        }
    ]
    identifiers = [
        {
            "entity_kind": "organization",
            "source_system": "sam",
            "source_identifier": "ACME00000001",
            "person_id": None,
            "org_id": "org:acme",
            "is_primary": True,
            "valid_from": date(2020, 1, 1),
            "valid_through": None,
            "audience": "publishable",
        },
        {
            "entity_kind": "organization",
            "source_system": "sec",
            "source_identifier": "0001234567",
            "person_id": None,
            "org_id": "org:acme",
            "is_primary": False,
            "valid_from": date(2020, 1, 1),
            "valid_through": None,
            "audience": "publishable",
        },
        {
            "entity_kind": "person",
            "source_system": "bioguide",
            "source_identifier": "A000001",
            "person_id": "person:alice",
            "org_id": None,
            "is_primary": True,
            "valid_from": date(2019, 1, 3),
            "valid_through": None,
            "audience": "publishable",
        },
    ]
    labels = [
        {
            "entity_id": "org:acme",
            "label_kind": "canonical",
            "label": "Acme Defense Corp",
            "tenure": 0,
            "entity_kind": "organization",
            "valid_from": date(2020, 1, 1),
            "valid_through": None,
        },
        {
            "entity_id": "org:acme",
            "label_kind": "former_name",
            "label": "Acme Legacy Corp",
            "tenure": 1,
            "entity_kind": "organization",
            "valid_from": date(2010, 1, 1),
            "valid_through": date(2019, 12, 31),
        },
    ]
    lifecycle_events = [
        {
            "event_id": "evt:acme:rename1",
            "entity_id": "org:acme",
            "entity_kind": "organization",
            "event_kind": "renamed",
            "effective_on": date(2020, 1, 1),
            "related_entity_id": "org:acme_old",
            "evidence": "sam:entity-rename#acme-2020",
        }
    ]
    redirects = [
        {
            "superseded_id": "org:acme_old",
            "entity_kind": "organization",
            "current_id": "org:acme",
            "reason": "merged",
            "since": date(2020, 1, 1),
        }
    ]

    rels = [
        # Ownership tree: acme -> parent1 -> grandparent, plus sub1 -> acme
        _make_rel_row(
            rkey="rk:up:acme->parent1",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:acme",
            okind="organization",
            oid="org:parent1",
            valid_from=date(2022, 1, 1),
        ),
        _make_rel_row(
            rkey="rk:up:parent1->grandparent",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:parent1",
            okind="organization",
            oid="org:grandparent",
            valid_from=date(2021, 1, 1),
        ),
        _make_rel_row(
            rkey="rk:up:sub1->acme",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:sub1",
            okind="organization",
            oid="org:acme",
            valid_from=date(2023, 1, 1),
        ),
        # Disputed parent edge + grandparent behind disputed parent (should NOT walk through conflict!)
        _make_rel_row(
            rkey="rk:up:acme->disputed",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:acme",
            okind="organization",
            oid="org:disputed_parent",
            valid_from=date(2025, 1, 1),
            conflict=True,
        ),
        _make_rel_row(
            rkey="rk:up:disputed->behind",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:disputed_parent",
            okind="organization",
            oid="org:behind_disputed",
            valid_from=date(2025, 1, 1),
        ),
        # Leadership (strict current)
        _make_rel_row(
            rkey="rk:dir:alice->acme",
            rtype="director_of",
            skind="person",
            sid="person:alice",
            okind="organization",
            oid="org:acme",
            role_detail="Independent Director",
            valid_from=date(2024, 2, 1),
        ),
        # Leadership (assumed_open=True -> excluded unless include_assumed_open=True)
        _make_rel_row(
            rkey="rk:off:bob->acme:ao",
            rtype="officer_of",
            skind="person",
            sid="person:bob",
            okind="organization",
            oid="org:acme",
            role_detail="SVP Strategy",
            valid_from=date(2025, 3, 1),
            valid_through=date(2025, 11, 1),
            is_current=True,
            assumed_open=True,
            asserted_by="sec:forms345",
        ),
        # Historical relationship (excluded unless include_historical=True or as_of in 2022)
        _make_rel_row(
            rkey="rk:dir:bob->acme:hist",
            rtype="director_of",
            skind="person",
            sid="person:bob",
            okind="organization",
            oid="org:acme",
            valid_from=date(2021, 1, 1),
            valid_through=date(2023, 12, 31),
            is_current=False,
        ),
        # Lobbying
        _make_rel_row(
            rkey="rk:lob:firm->acme",
            rtype="lobbies_for",
            skind="organization",
            sid="org:lobby_firm",
            okind="organization",
            oid="org:acme",
            valid_from=date(2024, 1, 1),
            asserted_by="lda:filings",
        ),
        # Sanctions / exclusions
        _make_rel_row(
            rkey="rk:sanc:acme->ofac",
            rtype="sanctioned_by",
            skind="organization",
            sid="org:acme",
            okind="organization",
            oid="org:ofac",
            valid_from=date(2025, 6, 1),
            asserted_by="ofac:sdn",
        ),
        # Other relationship (ten_percent_owner_of)
        _make_rel_row(
            rkey="rk:10pct:fund->acme",
            rtype="ten_percent_owner_of",
            skind="organization",
            sid="org:fund10",
            okind="organization",
            oid="org:acme",
            valid_from=date(2024, 5, 1),
            asserted_by="sec:forms345",
        ),
        # Cycles: cyc_a -> cyc_b -> cyc_a and cyc_self -> cyc_self
        _make_rel_row(
            rkey="rk:up:cyc_a->cyc_b",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:cyc_a",
            okind="organization",
            oid="org:cyc_b",
        ),
        _make_rel_row(
            rkey="rk:up:cyc_b->cyc_a",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:cyc_b",
            okind="organization",
            oid="org:cyc_a",
        ),
        _make_rel_row(
            rkey="rk:up:cyc_self->cyc_self",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:cyc_self",
            okind="organization",
            oid="org:cyc_self",
        ),
    ]

    episodes = [
        _make_episode_row(rel, f"primary:{rel['relationship_key']}@sha256:abc123#row=1")
        for rel in rels
    ]
    # Add a duplicate locator and a second locator for rk:dir:alice->acme to test deduplication
    episodes.append(
        _make_episode_row(rels[5], "primary:rk:dir:alice->acme@sha256:abc123#row=1", ordinal=2)
    )
    episodes.append(
        _make_episode_row(rels[5], "primary:rk:dir:alice->acme@sha256:def456#row=2", ordinal=3)
    )

    if inject_private_leaks:
        # Inject internal_evidence_only private individual & edges across EVERY table!
        people.append(
            {
                "person_id": "person:secret_private",
                "canonical_name": "SECRET PRIVATE CITIZEN",
                "normalized_name": "secret private citizen",
                "birth_year": 1990,
                "primary_role": "sec_insider",
                "status": "active",
                "audience": "internal_evidence_only",
            }
        )
        orgs.append(
            {
                "org_id": "org:secret_internal",
                "canonical_name": "SECRET INTERNAL SHELL",
                "org_kind": "corporation",
                "parent_org_id": None,
                "state": "WY",
                "country": "US",
                "status": "active",
                "audience": "internal_evidence_only",
            }
        )
        entity_resolution.extend(
            [
                {
                    "entity_id": "person:secret_private",
                    "entity_kind": "person",
                    "status": "active",
                    "resolution_status": "current",
                    "current_entity_id": "person:secret_private",
                    "successor_entity_ids": None,
                    "current_successor_entity_ids": "person:secret_private",
                    "audience": "internal_evidence_only",
                    "as_of": as_of,
                },
                {
                    "entity_id": "org:secret_internal",
                    "entity_kind": "organization",
                    "status": "merged",
                    "resolution_status": "redirected",
                    "current_entity_id": "org:acme",
                    "successor_entity_ids": None,
                    "current_successor_entity_ids": "org:acme",
                    "audience": "internal_evidence_only",
                    "as_of": as_of,
                },
            ]
        )
        identifiers.append(
            {
                "entity_kind": "organization",
                "source_system": "internal_ssn",
                "source_identifier": "SECRET-ID-999",
                "person_id": None,
                "org_id": "org:acme",
                "is_primary": False,
                "valid_from": date(2024, 1, 1),
                "valid_through": None,
                "audience": "internal_evidence_only",
            }
        )
        lifecycle_events.append(
            {
                "event_id": "evt:acme:secret_link",
                "entity_id": "org:acme",
                "entity_kind": "organization",
                "event_kind": "merged",
                "effective_on": date(2024, 6, 1),
                "related_entity_id": "org:secret_internal",
                "evidence": "public:event",
            }
        )
        redirects.append(
            {
                "superseded_id": "org:secret_internal",
                "entity_kind": "organization",
                "current_id": "org:acme",
                "reason": "merged",
                "since": date(2024, 6, 1),
            }
        )
        # Edge 1: explicitly marked audience='internal_evidence_only'
        secret_rel_1 = _make_rel_row(
            rkey="rk:secret:internal_edge",
            rtype="director_of",
            skind="person",
            sid="person:alice",
            okind="organization",
            oid="org:acme",
            audience="internal_evidence_only",
        )
        # Edge 2: MALFORMED edge claiming audience='publishable' whose counterparty is internal_evidence_only!
        secret_rel_2 = _make_rel_row(
            rkey="rk:secret:malformed_private_endpoint",
            rtype="director_of",
            skind="person",
            sid="person:secret_private",
            okind="organization",
            oid="org:acme",
            audience="publishable",
        )
        rels.extend([secret_rel_1, secret_rel_2])
        # Internal episode locator attached to an otherwise publishable relationship!
        episodes.append(
            _make_episode_row(
                rels[5],
                "SECRET_INTERNAL_LOCATOR_DO_NOT_LEAK",
                ordinal=99,
                audience="internal_evidence_only",
            )
        )
        episodes.append(_make_episode_row(secret_rel_1, "SECRET_LOCATOR_1", audience="internal_evidence_only"))
        episodes.append(_make_episode_row(secret_rel_2, "SECRET_LOCATOR_2", audience="publishable"))

    return {
        "people": people,
        "organizations": orgs,
        "entity_resolution": entity_resolution,
        "person_crosswalk": person_crosswalk,
        "organization_crosswalk": org_crosswalk,
        "entity_identifiers": identifiers,
        "entity_labels": labels,
        "entity_lifecycle_events": lifecycle_events,
        "entity_redirects": redirects,
        "projected_relationships": rels,
        "relationship_episodes": episodes,
    }


def _export_v1_release(
    root: Path,
    dataset: Mapping[str, list[dict[str, Any]]],
    *,
    release_id: str = "urn:spicyentities:release:test-v1:111111111111",
    lock_sha256: str = "a" * 64,
    published_at: str = "2026-12-23T00:00:00Z",
    base_url: str = "https://data.spicygov.ai/spicyentities",
    prefix: str = "releases/test-v1",
) -> Path:
    schemas = _schemas()
    tables_meta: dict[str, Any] = {}
    for tname, rows in dataset.items():
        rel_path = f"{prefix}/{tname}.parquet"
        stats = _write_parquet_file(root / rel_path, rows, schemas[tname])
        tables_meta[tname] = {
            "audience": "publishable",
            "path": rel_path,
            "url": f"{base_url.rstrip('/')}/{rel_path}",
            **stats,
        }
    manifest = {
        "schemaVersion": "spicyentities.publication.v1",
        "releaseId": release_id,
        "lockSha256": lock_sha256,
        "publishedAt": published_at,
        "baseUrl": base_url,
        "prefix": prefix,
        "privacyAudit": {"passed": True},
        "statutoryNotice": DEFAULT_STATUTORY_NOTICE,
        "tables": tables_meta,
    }
    (root / "publication.v1.json").write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    return root


def _export_v2_release(
    root: Path,
    dataset: Mapping[str, list[dict[str, Any]]],
    *,
    release_id: str = "urn:spicyentities:release:test-v2:222222222222",
    lock_sha256: str = "b" * 64,
    published_at: str = "2026-12-23T01:00:00Z",
    base_url: str = "https://data.spicygov.ai/spicyentities",
    prefix: str = "releases/test-v2",
) -> Path:
    """Emit a sharded publication.v2.json with composite (key, shard_bucket) parts[]."""
    schemas = _schemas()
    sharded_specs = {
        "projected_relationships": "relationship_type",
        "relationship_episodes": "relationship_type",
        "entity_identifiers": "entity_kind",
        "entity_labels": "entity_kind",
    }
    tables_meta: dict[str, Any] = {}
    for tname, rows in dataset.items():
        if tname in sharded_specs:
            pkey = sharded_specs[tname]
            grouped: dict[str, list[dict[str, Any]]] = {}
            for r in rows:
                grouped.setdefault(str(r[pkey]), []).append(r)
            if not grouped:
                grouped["empty"] = []
            parts_meta: list[dict[str, Any]] = []
            total_rows = 0
            total_bytes = 0
            for pval in sorted(grouped):
                bucket_rows = grouped[pval]
                # Split into 2 shard buckets when >= 2 rows to exercise multi-shard buckets!
                chunks = (
                    [bucket_rows[: len(bucket_rows) // 2], bucket_rows[len(bucket_rows) // 2 :]]
                    if len(bucket_rows) >= 2
                    else [bucket_rows]
                )
                for idx, chunk in enumerate(chunks):
                    sb = f"{idx:02d}"
                    rel_path = f"{prefix}/{tname}/{pkey}={pval}/shard_bucket={sb}/part-{idx:02d}.parquet"
                    stats = _write_parquet_file(root / rel_path, chunk, schemas[tname])
                    total_rows += stats["rows"]
                    total_bytes += stats["bytes"]
                    parts_meta.append(
                        {
                            "partId": f"{pkey}={pval}/shard_bucket={sb}",
                            "partitionValues": {pkey: pval, "shard_bucket": sb},
                            "path": rel_path,
                            "url": f"{base_url.rstrip('/')}/{rel_path}",
                            **stats,
                        }
                    )
            tables_meta[tname] = {
                "audience": "publishable",
                "rows": total_rows,
                "bytes": total_bytes,
                "partitionKeys": [pkey, "shard_bucket"],
                "parts": parts_meta,
            }
        else:
            rel_path = f"{prefix}/{tname}.parquet"
            stats = _write_parquet_file(root / rel_path, rows, schemas[tname])
            tables_meta[tname] = {
                "audience": "publishable",
                "rows": stats["rows"],
                "bytes": stats["bytes"],
                "partitionKeys": [],
                "path": rel_path,
                "url": f"{base_url.rstrip('/')}/{rel_path}",
                "sha256": stats["sha256"],
                "parts": [
                    {
                        "partId": "single",
                        "partitionValues": {},
                        "path": rel_path,
                        "url": f"{base_url.rstrip('/')}/{rel_path}",
                        **stats,
                    }
                ],
            }

    manifest = {
        "schemaVersion": "spicyentities.publication.v2",
        "releaseId": release_id,
        "lockSha256": lock_sha256,
        "publishedAt": published_at,
        "baseUrl": base_url,
        "prefix": prefix,
        "privacyAudit": {"passed": True},
        "statutoryNotice": DEFAULT_STATUTORY_NOTICE,
        "tables": tables_meta,
    }
    (root / "publication.v2.json").write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    return root


class _LoopbackFileServer:
    """Loopback ThreadingHTTPServer supporting HEAD, Range GET (206), User-Agent logging, and optional 302."""

    def __init__(
        self,
        root_dir: Path,
        *,
        redirect_paths: Mapping[str, str] | set[str] | None = None,
    ) -> None:
        self.root_dir = root_dir.resolve()
        if isinstance(redirect_paths, Mapping):
            self.redirect_map: dict[str, str] = dict(redirect_paths)
        elif redirect_paths:
            self.redirect_map = {p: "/elsewhere" for p in redirect_paths}
        else:
            self.redirect_map = {}
        self.requests: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        server_ref = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def _handle(self, head_only: bool) -> None:
                ua = self.headers.get("User-Agent")
                rng = self.headers.get("Range")
                with server_ref._lock:
                    server_ref.requests.append(
                        {"method": self.command, "path": self.path, "user_agent": ua, "range": rng}
                    )
                if self.path in server_ref.redirect_map:
                    self.send_response(302)
                    self.send_header("Location", server_ref.redirect_map[self.path])
                    self.end_headers()
                    return
                rel = self.path.lstrip("/")
                target = (server_ref.root_dir / rel).resolve()
                if not str(target).startswith(str(server_ref.root_dir)) or not target.is_file():
                    self.send_response(404)
                    self.end_headers()
                    return
                data = target.read_bytes()
                if rng and rng.startswith("bytes="):
                    s_raw, e_raw = rng[6:].split("-", 1)
                    start = int(s_raw) if s_raw else 0
                    end = int(e_raw) if e_raw else len(data) - 1
                    end = min(end, len(data) - 1)
                    chunk = data[start : end + 1]
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.send_header("Accept-Ranges", "bytes")
                    self.end_headers()
                    if not head_only:
                        self.wfile.write(chunk)
                else:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    self.send_header("Accept-Ranges", "bytes")
                    self.end_headers()
                    if not head_only:
                        self.wfile.write(data)

            def do_HEAD(self) -> None:
                self._handle(head_only=True)

            def do_GET(self) -> None:
                self._handle(head_only=False)

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._httpd.server_address[1]}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def __enter__(self) -> _LoopbackFileServer:
        self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5.0)


def _arrow_schema_to_iceberg_schema(arrow_schema: pa.Schema) -> dict[str, Any]:
    fields: list[dict[str, Any]] = []
    next_id = 1
    for field in arrow_schema:
        fid = next_id
        next_id += 1
        t = field.type
        if pa.types.is_string(t) or pa.types.is_large_string(t):
            it: Any = "string"
        elif pa.types.is_int64(t):
            it = "long"
        elif pa.types.is_int32(t):
            it = "int"
        elif pa.types.is_boolean(t):
            it = "boolean"
        elif pa.types.is_date32(t):
            it = "date"
        elif pa.types.is_list(t):
            elem_id = next_id
            next_id += 1
            it = {"type": "list", "element-id": elem_id, "element": "string", "element-required": False}
        else:
            it = "string"
        fields.append({"id": fid, "name": field.name, "required": False, "type": it})
    return {"schema-id": 0, "type": "struct", "fields": fields}


def _export_iceberg_sidecar(
    root: Path,
    v1_root: Path,
    base_url: str,
    release_hex: str = "11223344556677889900aabbccddeeff11223344556677889900aabbccddeeff",
) -> Path:
    """Create valid Iceberg v2 metadata + Avro manifests + current.json pointing at v1_root Parquets."""
    v1_manifest = json.loads((v1_root / "publication.v1.json").read_text(encoding="utf-8"))
    snaps: list[dict[str, Any]] = []
    short_id = release_hex[:16]

    for idx, (tname, tmeta) in enumerate(sorted(v1_manifest["tables"].items()), start=1):
        pq_path = v1_root / tmeta["path"]
        pf = pq.ParquetFile(pq_path)
        ice_schema = _arrow_schema_to_iceberg_schema(pf.schema_arrow)
        name_mapping = ddk_sidecar._build_iceberg_name_mapping(ice_schema)
        snap_id = 100000 + idx
        meta_dir = root / "ddk-catalogs" / "spicyentities" / "releases" / release_hex / "iceberg" / tname / "metadata"
        meta_dir.mkdir(parents=True, exist_ok=True)
        man_rel = f"ddk-catalogs/spicyentities/releases/{release_hex}/iceberg/{tname}/metadata/manifest-{short_id}.avro"
        ml_rel = f"ddk-catalogs/spicyentities/releases/{release_hex}/iceberg/{tname}/metadata/snap-{short_id}.avro"
        meta_rel = f"ddk-catalogs/spicyentities/releases/{release_hex}/iceberg/{tname}/metadata/{short_id}.metadata.json"

        data_url = f"{base_url.rstrip('/')}/{tmeta['path']}"
        man_url = f"{base_url.rstrip('/')}/{man_rel}"
        ml_url = f"{base_url.rstrip('/')}/{ml_rel}"
        meta_url = f"{base_url.rstrip('/')}/{meta_rel}"

        man_bytes, ml_bytes = ddk_sidecar.build_iceberg_v2_manifest_and_list(
            iceberg_schema=ice_schema,
            snapshot_id=snap_id,
            data_file_url=data_url,
            file_size_in_bytes=tmeta["bytes"],
            record_count=tmeta["rows"],
            manifest_url=man_url,
        )
        (root / man_rel).write_bytes(man_bytes)
        (root / ml_rel).write_bytes(ml_bytes)

        meta_doc = {
            "format-version": 2,
            "table-uuid": f"00000000-0000-4000-8000-{idx:012d}",
            "location": f"{base_url.rstrip('/')}/ddk-catalogs/spicyentities/releases/{release_hex}/iceberg/{tname}",
            "last-sequence-number": 1,
            "last-updated-ms": 1798000000000,
            "last-column-id": max(f["id"] for f in ice_schema["fields"]),
            "current-schema-id": 0,
            "schemas": [ice_schema],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {"schema.name-mapping.default": json.dumps(name_mapping, sort_keys=True)},
            "current-snapshot-id": snap_id,
            "snapshots": [
                {
                    "sequence-number": 1,
                    "snapshot-id": snap_id,
                    "timestamp-ms": 1798000000000,
                    "manifest-list": ml_url,
                    "summary": {"operation": "append"},
                    "schema-id": 0,
                }
            ],
            "snapshot-log": [{"timestamp-ms": 1798000000000, "snapshot-id": snap_id}],
            "metadata-log": [],
        }
        meta_bytes = json.dumps(meta_doc, sort_keys=True).encode("utf-8")
        (root / meta_rel).write_bytes(meta_bytes)
        snaps.append(
            {
                "table_name": tname,
                "metadata_location": meta_url,
                "metadata_sha256": sha256(meta_bytes).hexdigest(),
                "manifest_list": ml_url,
                "snapshot_id": snap_id,
                "schema_id": 0,
            }
        )

    rm_rel = f"ddk-catalogs/spicyentities/releases/{release_hex}/catalog/release.manifest.json"
    rm_path = root / rm_rel
    rm_path.parent.mkdir(parents=True, exist_ok=True)
    rm_doc = {
        "schema_version": "ddk-remote-pointer-v1",
        "dataset": "spicyentities",
        "release_id": release_hex,
        "logical_tables": [{"table_name": s["table_name"]} for s in snaps],
        "iceberg_snapshots": snaps,
    }
    rm_bytes = json.dumps(rm_doc, indent=2, sort_keys=True).encode("utf-8")
    rm_path.write_bytes(rm_bytes)

    ptr_path = root / "ddk-catalogs" / "spicyentities" / "current.json"
    ptr_path.parent.mkdir(parents=True, exist_ok=True)
    ptr_doc = {
        "schema_version": "ddk-remote-pointer-v1",
        "dataset": "spicyentities",
        "release_id": release_hex,
        "lock_sha256": v1_manifest["lockSha256"],
        "published_at": v1_manifest["publishedAt"],
        "release_manifest": {
            "remote_key": rm_rel,
            "sha256": sha256(rm_bytes).hexdigest(),
            "size": len(rm_bytes),
        },
        "iceberg_snapshots": snaps,
    }
    ptr_path.write_text(json.dumps(ptr_doc, indent=2, sort_keys=True), encoding="utf-8")
    return ptr_path


# ---------------------------------------------------------------------------
# 1. dossier() over v1 and multi-part v2 + redirects + splits + cycles + strict_links
# ---------------------------------------------------------------------------


def test_dossier_v1_and_v2_parity_full_schema(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v1_dir = _export_v1_release(tmp_path / "v1", dataset)
    v2_dir = _export_v2_release(tmp_path / "v2", dataset)

    d_v1 = dossier("org:acme", source=DossierSource(public_dir=v1_dir))
    d_v2 = dossier("org:acme", source=DossierSource(public_dir=v2_dir))

    # Provenance differs (release_id/lock_sha256/published_at); every data field must match 100%!
    for doc in (d_v1, d_v2):
        assert doc["schema_version"] == "spicyentities.dossier.v1"
        assert doc["found"] is True
        assert doc["requested_entity_id"] == "org:acme"
        assert doc["resolved_entity_id"] == "org:acme"
        assert doc["entity_kind"] == "organization"
        assert doc["as_of"] == "2026-12-01"
        assert doc["entity"]["canonical_name"] == "Acme Defense Corp"
        assert doc["entity"]["audience"] == "publishable"
        assert doc["resolution"] == {
            "resolution_status": "current",
            "redirected_from": ["org:acme_old"],
            "split_successors": [],
        }
        assert doc["crosswalk"]["uei"] == "ACME00000001"
        assert doc["crosswalk"]["sec_cik"] == "0001234567"
        assert len(doc["identifiers"]) == 2
        assert doc["identifiers"][0]["is_primary"] is True
        assert len(doc["labels"]) == 2
        assert len(doc["lifecycle_events"]) == 1

        # Ownership tree: depth 1 = parent1 + disputed_parent (flagged conflict=True);
        # depth 2 = grandparent ONLY (never traverses behind disputed_parent!).
        parents = doc["ownership_tree"]["parents"]
        parent_ids_depths = [(p["entity_id"], p["depth"], p["conflict"]) for p in parents]
        assert ("org:parent1", 1, False) in parent_ids_depths
        assert ("org:disputed_parent", 1, True) in parent_ids_depths
        assert ("org:grandparent", 2, False) in parent_ids_depths
        assert all(p["entity_id"] != "org:behind_disputed" for p in parents)

        subs = doc["ownership_tree"]["subsidiaries"]
        assert [s["entity_id"] for s in subs] == ["org:sub1"]

        # Buckets & strict_links default (assumed_open officer_of and historical director_of excluded!)
        assert [r["relationship_key"] for r in doc["leadership_and_roles"]] == ["rk:dir:alice->acme"]
        assert doc["leadership_and_roles"][0]["direction"] == "incoming"
        assert doc["leadership_and_roles"][0]["counterparty"]["canonical_name"] == "Alice Public"
        # Deduplicated locators from relationship_episodes (2 distinct locators, duplicate collapsed)
        assert doc["leadership_and_roles"][0]["locators"] == [
            "primary:rk:dir:alice->acme@sha256:abc123#row=1",
            "primary:rk:dir:alice->acme@sha256:def456#row=2",
        ]
        assert [r["relationship_key"] for r in doc["lobbying_and_fara"]] == ["rk:lob:firm->acme"]
        assert [r["relationship_key"] for r in doc["sanctions_and_exclusions"]] == ["rk:sanc:acme->ofac"]
        assert [r["relationship_key"] for r in doc["other_relationships"]] == ["rk:10pct:fund->acme"]
        assert doc["privacy"] == {
            "audience": "publishable",
            "contains_private_individuals": False,
            "statutory_notice": DEFAULT_STATUTORY_NOTICE,
        }
        assert doc["provenance"]["read_mode"] == "local_parquet"
        assert len(doc["locators"]) == len(set(doc["locators"]))
        assert "primary:rk:dir:alice->acme@sha256:def456#row=2" in doc["locators"]

    # Compare all non-provenance fields between v1 and v2
    d_v1_cmp = {k: v for k, v in d_v1.items() if k != "provenance"}
    d_v2_cmp = {k: v for k, v in d_v2.items() if k != "provenance"}
    assert d_v1_cmp == d_v2_cmp


def test_dossier_redirects_splits_absent_and_release_subdir(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v1_dir = _export_v1_release(tmp_path / "v1", dataset)

    # Also test passing the release subdirectory directly (like .../releases/seed-v68-.../)
    src = DossierSource(public_dir=v1_dir / "releases" / "test-v1")

    # 1-hop redirect
    d_red = dossier("org:acme_old", source=src)
    assert d_red["found"] is True
    assert d_red["requested_entity_id"] == "org:acme_old"
    assert d_red["resolved_entity_id"] == "org:acme"
    assert d_red["entity"]["canonical_name"] == "Acme Defense Corp"
    assert d_red["resolution"]["resolution_status"] == "redirected"
    assert "org:acme_old" in d_red["resolution"]["redirected_from"]

    # Split entity
    d_split = dossier("org:split_old", source=src)
    assert d_split["found"] is True
    assert d_split["resolution"]["resolution_status"] == "split"
    assert d_split["resolution"]["split_successors"] == ["org:acme", "org:sub1"]

    # Absent entity
    d_missing = dossier("org:does_not_exist", source=src)
    assert d_missing["found"] is False
    assert d_missing["resolved_entity_id"] is None
    assert d_missing["entity"] is None
    assert d_missing["resolution"]["resolution_status"] == "not_found"
    assert d_missing["locators"] == []
    assert d_missing["privacy"]["audience"] == "publishable"


def test_dossier_ownership_cycles_and_depth_limit(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v1_dir = _export_v1_release(tmp_path / "v1", dataset)
    src = DossierSource(public_dir=v1_dir)

    # 2-node cycle org:cyc_a -> org:cyc_b -> org:cyc_a terminates cleanly without duplicates!
    d_cyc = dossier("org:cyc_a", source=src, max_ownership_depth=5)
    assert d_cyc["found"] is True
    assert [p["entity_id"] for p in d_cyc["ownership_tree"]["parents"]] == ["org:cyc_b"]
    assert d_cyc["ownership_tree"]["parents"][0]["depth"] == 1

    # Self-loop org:cyc_self -> org:cyc_self never emits itself!
    d_self = dossier("org:cyc_self", source=src, max_ownership_depth=5)
    assert d_self["found"] is True
    assert d_self["ownership_tree"]["parents"] == []
    assert d_self["ownership_tree"]["subsidiaries"] == []

    # max_ownership_depth=1 caps grandparent
    d_depth1 = dossier("org:acme", source=src, max_ownership_depth=1)
    assert all(p["depth"] <= 1 for p in d_depth1["ownership_tree"]["parents"])
    assert all(p["entity_id"] != "org:grandparent" for p in d_depth1["ownership_tree"]["parents"])


def test_dossier_strict_links_assumed_open_historical_and_as_of(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v1_dir = _export_v1_release(tmp_path / "v1", dataset)
    src = DossierSource(public_dir=v1_dir)

    # Default strict_links excludes assumed_open and historical
    d_strict = dossier("org:acme", source=src)
    strict_keys = {r["relationship_key"] for r in d_strict["leadership_and_roles"]}
    assert strict_keys == {"rk:dir:alice->acme"}

    # include_assumed_open=True includes officer_of with assumed_open=True
    d_ao = dossier("org:acme", source=src, include_assumed_open=True)
    ao_map = {r["relationship_key"]: r for r in d_ao["leadership_and_roles"]}
    assert set(ao_map) == {"rk:dir:alice->acme", "rk:off:bob->acme:ao"}
    assert ao_map["rk:off:bob->acme:ao"]["assumed_open"] is True

    # include_historical=True includes historical bob director_of
    d_hist = dossier("org:acme", source=src, include_historical=True)
    hist_map = {r["relationship_key"]: r for r in d_hist["leadership_and_roles"]}
    assert set(hist_map) == {"rk:dir:alice->acme", "rk:dir:bob->acme:hist"}
    assert hist_map["rk:dir:bob->acme:hist"]["is_current"] is False

    # as_of="2022-06-01" evaluates historical active state cleanly
    d_2022 = dossier("org:acme", source=src, as_of="2022-06-01")
    assert d_2022["as_of"] == "2022-06-01"
    keys_2022 = {r["relationship_key"] for r in d_2022["leadership_and_roles"]}
    assert keys_2022 == {"rk:dir:bob->acme:hist"}


# ---------------------------------------------------------------------------
# 2. Zero-leakage privacy tests (dossier + power_diff + missing audience fail-closed)
# ---------------------------------------------------------------------------


def test_zero_leakage_internal_evidence_only_rows_never_surface(tmp_path: Path) -> None:
    clear_source_cache()
    leaked_dataset = _build_fixture_dataset(inject_private_leaks=True)
    v1_dir = _export_v1_release(tmp_path / "leaked_v1", leaked_dataset)
    src = DossierSource(public_dir=v1_dir)

    # Direct lookup of internal_evidence_only person MUST return found=False
    d_priv = dossier("person:secret_private", source=src)
    assert d_priv["found"] is False
    assert d_priv["entity"] is None
    assert "SECRET PRIVATE CITIZEN" not in json.dumps(d_priv)

    # Direct lookup of internal_evidence_only redirected org MUST return found=False (no redirect disclosure!)
    d_priv_red = dossier("org:secret_internal", source=src)
    assert d_priv_red["found"] is False
    assert d_priv_red["resolved_entity_id"] is None

    # Lookup of publishable org:acme MUST contain ZERO leakage from any table!
    d_acme = dossier("org:acme", source=src, include_assumed_open=True, include_historical=True)
    serialized = json.dumps(d_acme)
    for forbidden in (
        "person:secret_private",
        "SECRET PRIVATE CITIZEN",
        "org:secret_internal",
        "SECRET INTERNAL SHELL",
        "SECRET-ID-999",
        "rk:secret:internal_edge",
        "rk:secret:malformed_private_endpoint",
        "SECRET_INTERNAL_LOCATOR_DO_NOT_LEAK",
        "SECRET_LOCATOR_1",
        "SECRET_LOCATOR_2",
    ):
        assert forbidden not in serialized, f"Leaked forbidden token {forbidden!r} in dossier!"

    # Also test malformed entity_labels table with an injected audience='internal_evidence_only' row!
    lbl_path = v1_dir / "releases" / "test-v1" / "entity_labels.parquet"
    lbl_tbl = pq.read_table(lbl_path)
    pub_lbl = lbl_tbl.append_column("audience", pa.array(["publishable"] * lbl_tbl.num_rows, type=pa.string()))
    bad_lbl = pa.Table.from_pylist(
        [
            {
                "entity_id": "org:acme",
                "label_kind": "aka",
                "label": "SECRET_INTERNAL_LABEL_DO_NOT_LEAK",
                "tenure": 9,
                "entity_kind": "organization",
                "valid_from": date(2024, 1, 1),
                "valid_through": None,
                "audience": "internal_evidence_only",
            }
        ],
        schema=pub_lbl.schema,
    )
    pq.write_table(pa.concat_tables([pub_lbl, bad_lbl]), lbl_path)
    clear_source_cache()
    d_acme_lbl = dossier("org:acme", source=src)
    assert "SECRET_INTERNAL_LABEL_DO_NOT_LEAK" not in json.dumps(d_acme_lbl)

    # Also test power_diff with leaked prev & curr!
    clean_prev_dir = _export_v1_release(
        tmp_path / "clean_prev",
        _build_fixture_dataset(inject_private_leaks=False),
        release_id="urn:spicyentities:release:prev:1111",
        lock_sha256="1" * 64,
    )
    diff = power_diff(
        DossierSource(public_dir=clean_prev_dir),
        src,
        include_assumed_open=True,
    )
    diff_json = json.dumps(diff)
    diff_md = render_power_diff_markdown(diff)
    for forbidden in (
        "person:secret_private",
        "SECRET PRIVATE CITIZEN",
        "org:secret_internal",
        "SECRET INTERNAL SHELL",
        "rk:secret:internal_edge",
        "rk:secret:malformed_private_endpoint",
        "SECRET_INTERNAL_LOCATOR_DO_NOT_LEAK",
    ):
        assert forbidden not in diff_json
        assert forbidden not in diff_md
    assert all(v == 0 for v in diff["summary"].values())


def test_fail_closed_privacy_audit_and_missing_audience_column(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v1_dir = _export_v1_release(tmp_path / "bad_audit", dataset)

    # Corrupt privacyAudit.passed -> False
    mpath = v1_dir / "publication.v1.json"
    doc = json.loads(mpath.read_text(encoding="utf-8"))
    doc["privacyAudit"]["passed"] = False
    mpath.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(PrivacyViolationError, match="privacyAudit"):
        dossier("org:acme", source=DossierSource(public_dir=v1_dir))

    # Restore privacyAudit, add forbidden table -> fail closed
    doc["privacyAudit"]["passed"] = True
    doc["tables"]["review_queue"] = doc["tables"]["people"]
    mpath.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(PrivacyViolationError, match="forbidden internal table"):
        dossier("org:acme", source=DossierSource(public_dir=v1_dir))

    # Drop audience column from people.parquet -> fail closed
    v1_no_aud = _export_v1_release(tmp_path / "no_aud", dataset)
    p_path = v1_no_aud / "releases" / "test-v1" / "people.parquet"
    tbl = pq.read_table(p_path).drop(["audience"])
    pq.write_table(tbl, p_path)
    with pytest.raises(PrivacyViolationError, match="audience"):
        dossier("person:alice", source=DossierSource(public_dir=v1_no_aud))


# ---------------------------------------------------------------------------
# 3. Loopback HTTP-Range (v2 parts[] + User-Agent + partition pruning) & Iceberg
# ---------------------------------------------------------------------------


def test_http_range_v2_user_agent_partition_pruning_and_fail_closed_guards(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    srv_root = tmp_path / "http_root"
    srv_root.mkdir()

    with _LoopbackFileServer(srv_root, redirect_paths={"/redir.json"}) as srv:
        _export_v2_release(
            srv_root,
            dataset,
            base_url=srv.base_url,
            prefix="releases/http-v2",
        )
        pub_url = f"{srv.base_url}/publication.v2.json"

        # Default allow_insecure_http=False MUST reject http:// fail-closed!
        with pytest.raises(DossierSourceError, match="HTTPS"):
            dossier("org:acme", source=DossierSource(publication_url=pub_url))

        # HTTP 302 redirect MUST be refused fail-closed!
        with pytest.raises(DossierSourceError, match="redirect"):
            dossier(
                "org:acme",
                source=DossierSource(
                    publication_url=f"{srv.base_url}/redir.json",
                    allow_insecure_http=True,
                ),
            )

        # Cross-origin URL inside manifest MUST be refused fail-closed!
        bad_manifest = json.loads((srv_root / "publication.v2.json").read_text(encoding="utf-8"))
        bad_manifest["tables"]["people"]["parts"][0]["url"] = "https://evil.example.org/people.parquet"
        (srv_root / "bad_origin.json").write_text(json.dumps(bad_manifest), encoding="utf-8")
        with pytest.raises(DossierSourceError, match="cross-origin"):
            dossier(
                "org:acme",
                source=DossierSource(
                    publication_url=f"{srv.base_url}/bad_origin.json",
                    allow_insecure_http=True,
                ),
            )

        # Valid HTTP-Range v2 read with custom User-Agent
        srv.requests.clear()
        custom_ua = "spicyentities-test-client/4.2"
        src_http = DossierSource(
            publication_url=pub_url,
            user_agent=custom_ua,
            allow_insecure_http=True,
        )
        d_http = dossier("org:acme", source=src_http)
        assert d_http["found"] is True
        assert d_http["provenance"]["read_mode"] == "http_range"
        assert d_http["entity"]["canonical_name"] == "Acme Defense Corp"
        assert [r["relationship_key"] for r in d_http["lobbying_and_fara"]] == ["rk:lob:firm->acme"]
        assert "primary:rk:lob:firm->acme@sha256:abc123#row=1" in d_http["locators"]

        # Verify explicit User-Agent on EVERY request and genuine HTTP Range requests!
        assert srv.requests
        assert all(custom_ua in (req["user_agent"] or "") for req in srv.requests)
        assert any(
            req["method"] == "GET" and (req["range"] or "").startswith("bytes=")
            for req in srv.requests
        )

        # Verify v2 partition pruning in power_diff: filtering to lobbies_for NEVER touches director_of shards!
        srv.requests.clear()
        diff_lob = power_diff(
            src_http,
            src_http,
            relationship_types=["lobbies_for"],
        )
        assert diff_lob["summary"]["edges_added"] == 0
        requested_paths = [req["path"] for req in srv.requests]
        assert any("relationship_type=lobbies_for" in p for p in requested_paths)
        assert not any("relationship_type=director_of" in p for p in requested_paths)


def test_iceberg_pointer_scan_and_tampered_sha256_fail_closed(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    srv_root = tmp_path / "iceberg_root"
    srv_root.mkdir()

    with _LoopbackFileServer(srv_root) as srv:
        _export_v1_release(
            srv_root,
            dataset,
            base_url=srv.base_url,
            prefix="releases/ice-v1",
        )
        ptr_path = _export_iceberg_sidecar(srv_root, srv_root, srv.base_url)
        ptr_url = f"{srv.base_url}/ddk-catalogs/spicyentities/current.json"

        # allow_insecure_http=False fails closed on http://
        with pytest.raises(DossierSourceError, match="HTTPS"):
            dossier("org:acme", source=DossierSource(iceberg_pointer_url=ptr_url))

        # Live DuckDB iceberg_scan() over loopback HTTP
        d_ice = dossier(
            "org:acme",
            source=DossierSource(
                iceberg_pointer_url=ptr_url,
                user_agent="spicyentities-iceberg-test/1.0",
                allow_insecure_http=True,
            ),
        )
        assert d_ice["found"] is True
        assert d_ice["provenance"]["read_mode"] == "iceberg_scan"
        assert d_ice["entity"]["canonical_name"] == "Acme Defense Corp"
        assert [r["relationship_key"] for r in d_ice["leadership_and_roles"]] == ["rk:dir:alice->acme"]
        assert "primary:rk:dir:alice->acme@sha256:def456#row=2" in d_ice["locators"]

        # Also verify power_diff works over iceberg_pointer_url!
        diff_ice = power_diff(
            DossierSource(
                iceberg_pointer_url=ptr_url,
                user_agent="spicyentities-iceberg-test/1.0",
                allow_insecure_http=True,
            ),
            DossierSource(
                iceberg_pointer_url=ptr_url,
                user_agent="spicyentities-iceberg-test/1.0",
                allow_insecure_http=True,
            ),
        )
        assert diff_ice["schema_version"] == "spicyentities.power_diff.v1"
        assert all(v == 0 for v in diff_ice["summary"].values())

        # Tamper metadata_sha256 in pointer -> MUST fail closed before scanning!
        clear_source_cache()
        ptr_doc = json.loads(ptr_path.read_text(encoding="utf-8"))
        ptr_doc["iceberg_snapshots"][0]["metadata_sha256"] = "0" * 64
        bad_ptr_path = srv_root / "ddk-catalogs" / "spicyentities" / "bad_current.json"
        bad_ptr_path.write_text(json.dumps(ptr_doc), encoding="utf-8")
        with pytest.raises(DossierSourceError, match="SHA-256 mismatch"):
            dossier(
                "org:acme",
                source=DossierSource(
                    iceberg_pointer_url=f"{srv.base_url}/ddk-catalogs/spicyentities/bad_current.json",
                    allow_insecure_http=True,
                ),
            )


# ---------------------------------------------------------------------------
# 4. power_diff() all categories, Markdown rendering, filters & determinism
# ---------------------------------------------------------------------------


def test_power_diff_all_transitions_markdown_and_determinism(tmp_path: Path) -> None:
    clear_source_cache()
    prev_data = _build_fixture_dataset(inject_private_leaks=False)
    curr_data = _build_fixture_dataset(inject_private_leaks=False)

    # 1. Entity added: org:newco
    curr_data["organizations"].append(
        {
            "org_id": "org:newco",
            "canonical_name": "NewCo Aerospace Inc",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "CA",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        }
    )
    curr_data["entity_resolution"].append(
        {
            "entity_id": "org:newco",
            "entity_kind": "organization",
            "status": "active",
            "resolution_status": "current",
            "current_entity_id": "org:newco",
            "successor_entity_ids": None,
            "current_successor_entity_ids": "org:newco",
            "audience": "publishable",
            "as_of": date(2026, 12, 15),
        }
    )

    # 2. New entity redirect: org:sub1 -> org:acme
    curr_data["entity_redirects"].append(
        {
            "superseded_id": "org:sub1",
            "entity_kind": "organization",
            "current_id": "org:acme",
            "reason": "merged",
            "since": date(2026, 12, 10),
        }
    )

    # 3. New entity split: org:parent1 splits into org:acme and org:newco
    for row in curr_data["entity_resolution"]:
        row["as_of"] = date(2026, 12, 15)
        if row["entity_id"] == "org:parent1":
            row["status"] = "split"
            row["resolution_status"] = "split"
            row["current_entity_id"] = None
            row["successor_entity_ids"] = "org:acme org:newco"
            row["current_successor_entity_ids"] = "org:acme org:newco"

    # 4. Edge added: lobbying relationship lobby_firm -> newco
    new_edge = _make_rel_row(
        rkey="rk:lob:firm->newco",
        rtype="lobbies_for",
        skind="organization",
        sid="org:lobby_firm",
        okind="organization",
        oid="org:newco",
        as_of=date(2026, 12, 15),
        valid_from=date(2026, 12, 5),
        asserted_by="lda:filings",
    )
    curr_data["projected_relationships"].append(new_edge)
    curr_data["relationship_episodes"].append(
        _make_episode_row(new_edge, "lda:2026q4@sha256:9999#filing=42")
    )

    # 5. Edge ended: rk:dir:alice->acme transitions is_current True -> False with valid_through=2026-12-10
    # 6. Edge reopened: rk:dir:bob->acme:hist transitions is_current False -> True with valid_through=None
    # 7. Edge newly conflicted: rk:up:sub1->acme flips conflict False -> True
    for rel in curr_data["projected_relationships"]:
        rel["as_of"] = date(2026, 12, 15)
        if rel["relationship_key"] == "rk:dir:alice->acme":
            rel["is_current"] = False
            rel["valid_through"] = date(2026, 12, 10)
        elif rel["relationship_key"] == "rk:dir:bob->acme:hist":
            rel["is_current"] = True
            rel["valid_through"] = None
        elif rel["relationship_key"] == "rk:up:sub1->acme":
            rel["conflict"] = True

    prev_dir = _export_v1_release(
        tmp_path / "diff_prev",
        prev_data,
        release_id="urn:spicyentities:release:seed-v68:aaaa11111111",
        lock_sha256="a" * 64,
        published_at="2026-12-01T00:00:00Z",
    )
    curr_dir = _export_v2_release(
        tmp_path / "diff_curr",
        curr_data,
        release_id="urn:spicyentities:release:seed-v69:bbbb22222222",
        lock_sha256="b" * 64,
        published_at="2026-12-15T00:00:00Z",
    )

    # Also write a shuffled-row copy of curr_dir to prove strict determinism!
    shuffled_curr = {k: list(reversed(v)) for k, v in curr_data.items()}
    curr_dir_shuffled = _export_v2_release(
        tmp_path / "diff_curr_shuffled",
        shuffled_curr,
        release_id="urn:spicyentities:release:seed-v69:bbbb22222222",
        lock_sha256="b" * 64,
        published_at="2026-12-15T00:00:00Z",
    )

    diff = power_diff(DossierSource(public_dir=prev_dir), DossierSource(public_dir=curr_dir))
    diff_shuf = power_diff(
        DossierSource(public_dir=prev_dir),
        DossierSource(public_dir=curr_dir_shuffled),
    )
    assert diff == diff_shuf
    assert diff["schema_version"] == "spicyentities.power_diff.v1"
    assert len(diff["diff_id"]) == 16
    assert diff["rollup_granularity"] == "release"

    assert [e["entity_id"] for e in diff["entities_added"]] == ["org:newco"]
    assert [(r["superseded_id"], r["current_id"]) for r in diff["entities_redirected"]] == [
        ("org:sub1", "org:acme")
    ]
    assert diff["entities_split"] == [
        {
            "entity_id": "org:parent1",
            "entity_kind": "organization",
            "split_successors": ["org:acme", "org:newco"],
        }
    ]
    assert [e["relationship_key"] for e in diff["edges_added"]] == ["rk:lob:firm->newco"]
    assert diff["edges_added"][0]["locators"] == ["lda:2026q4@sha256:9999#filing=42"]
    assert [e["relationship_key"] for e in diff["edges_ended"]] == ["rk:dir:alice->acme"]
    assert diff["edges_ended"][0]["prev_valid_through"] is None
    assert diff["edges_ended"][0]["curr_valid_through"] == "2026-12-10"
    assert [e["relationship_key"] for e in diff["edges_reopened"]] == ["rk:dir:bob->acme:hist"]
    assert diff["edges_reopened"][0]["prev_valid_through"] == "2023-12-31"
    assert diff["edges_reopened"][0]["curr_valid_through"] is None
    assert [e["relationship_key"] for e in diff["edges_newly_conflicted"]] == ["rk:up:sub1->acme"]

    assert diff["summary"]["entities_added"] == 1
    assert diff["summary"]["entities_redirected"] == 1
    assert diff["summary"]["entities_split"] == 1
    assert diff["summary"]["edges_added"] == 1
    assert diff["summary"]["edges_ended"] == 1
    assert diff["summary"]["edges_reopened"] == 1
    assert diff["summary"]["edges_newly_conflicted"] == 1
    assert diff["summary"]["ownership_changes"] == 1
    assert diff["summary"]["leadership_changes"] == 2
    assert diff["summary"]["lobbying_changes"] == 1
    assert diff["privacy"]["audience"] == "publishable"
    assert diff["privacy"]["contains_private_individuals"] is False

    # Markdown rendering determinism & content checks
    md = render_power_diff_markdown(diff)
    assert md == render_power_diff_markdown(diff_shuf)
    assert f"`{diff['diff_id']}`" in md
    assert "## Entities Added" in md
    assert "## Entities Redirected" in md
    assert "## Entities Split" in md
    assert "## Edges Added" in md
    assert "## Edges Ended" in md
    assert "## Edges Reopened" in md
    assert "## Edges Newly Conflicted" in md
    assert "lda:2026q4@sha256:9999#filing=42" in md

    # Filtered power_diff by entity_ids and relationship_types
    filtered = power_diff(
        DossierSource(public_dir=prev_dir),
        DossierSource(public_dir=curr_dir),
        entity_ids=["org:newco"],
        relationship_types=["lobbies_for"],
    )
    assert filtered["diff_id"] != diff["diff_id"]
    assert [e["relationship_key"] for e in filtered["edges_added"]] == ["rk:lob:firm->newco"]
    assert filtered["edges_ended"] == []
    assert filtered["edges_reopened"] == []


# ---------------------------------------------------------------------------
# 5. CLI smoke tests, MCP schemas, and zero private paths hygiene
# ---------------------------------------------------------------------------


def test_cli_entrypoints_and_mcp_schemas(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v1_dir = _export_v1_release(tmp_path / "cli_v1", dataset)

    rc = dossier_mod.main(["org:acme", "--public-dir", str(v1_dir), "--json"])
    assert rc == 0
    out_json = json.loads(capsys.readouterr().out)
    assert out_json["found"] is True
    assert out_json["resolved_entity_id"] == "org:acme"

    rc_text = dossier_mod.main(["org:acme", "--public-dir", str(v1_dir)])
    assert rc_text == 0
    assert "Acme Defense Corp" in capsys.readouterr().out

    rc_diff = power_diff_mod.main(
        ["--prev", str(v1_dir), "--curr", str(v1_dir), "--format", "markdown"]
    )
    assert rc_diff == 0
    assert "# SpicyEntities Power Diff" in capsys.readouterr().out

    assert "get_entity_dossier" in dossier_mod.MCP_TOOL_SCHEMAS
    assert "get_power_diff" in power_diff_mod.MCP_TOOL_SCHEMAS


def test_v2_manifest_validation_rejects_duplicates_mismatches_and_traversal(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v2_dir = _export_v2_release(tmp_path / "v2_bad", dataset)
    mpath = v2_dir / "publication.v2.json"
    base_doc = json.loads(mpath.read_text(encoding="utf-8"))

    # Duplicate partitionValues in parts[]
    dup_doc = json.loads(json.dumps(base_doc))
    parts = dup_doc["tables"]["projected_relationships"]["parts"]
    parts[1]["partitionValues"] = dict(parts[0]["partitionValues"])
    mpath.write_text(json.dumps(dup_doc), encoding="utf-8")
    with pytest.raises(DossierSourceError, match="Duplicate partitionValues"):
        dossier("org:acme", source=DossierSource(public_dir=v2_dir))

    # Row-count mismatch between sum(parts.rows) and table.rows
    row_doc = json.loads(json.dumps(base_doc))
    row_doc["tables"]["projected_relationships"]["rows"] += 99
    mpath.write_text(json.dumps(row_doc), encoding="utf-8")
    with pytest.raises(DossierSourceError, match=r"sum\(parts\.rows\)"):
        dossier("org:acme", source=DossierSource(public_dir=v2_dir))

    # Path traversal in part path
    trav_doc = json.loads(json.dumps(base_doc))
    trav_doc["tables"]["people"]["parts"][0]["path"] = "../escape.parquet"
    mpath.write_text(json.dumps(trav_doc), encoding="utf-8")
    with pytest.raises(DossierSourceError, match="Path traversal"):
        dossier("org:acme", source=DossierSource(public_dir=v2_dir))


def test_zero_hardcoded_private_paths() -> None:
    forbidden = (
        r"/Use" + r"rs/",
        r"/ho" + r"me/",
        r"/priv" + r"ate/tmp/",
        r"\.\./arti" + r"facts/",
    )
    for rel in (
        Path("src/spicyentities/dossier.py"),
        Path("src/spicyentities/power_diff.py"),
        Path("tests/test_dossier_diff.py"),
    ):
        text = (REPO_ROOT / rel).read_text(encoding="utf-8")
        for pat in forbidden:
            assert re.search(pat, text) is None, f"Forbidden private path pattern {pat!r} in {rel}"


# ---------------------------------------------------------------------------
# 6. Blind-review P0 / P1 / P2 regression tests (all 10 findings)
# ---------------------------------------------------------------------------


def test_p0_1_iceberg_ssrf_local_disk_cross_origin_and_release_manifest(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    srv_a_root = tmp_path / "srv_a"
    srv_b_root = tmp_path / "srv_b"
    srv_a_root.mkdir()
    srv_b_root.mkdir()
    secret_file = srv_b_root / "secret.parquet"
    pq.write_table(pa.table({"x": [1]}), secret_file)

    with _LoopbackFileServer(srv_a_root) as srv_a, _LoopbackFileServer(srv_b_root) as srv_b:
        _export_v1_release(srv_a_root, dataset, base_url=srv_a.base_url, prefix="releases/ice-p0")
        ptr_path = _export_iceberg_sidecar(srv_a_root, srv_a_root, srv_a.base_url)
        base_ptr = json.loads(ptr_path.read_text(encoding="utf-8"))

        # 1a. Tampered release_manifest SHA-256 fails closed!
        bad_rm_sha = json.loads(json.dumps(base_ptr))
        bad_rm_sha["release_manifest"]["sha256"] = "0" * 64
        (srv_a_root / "bad_rm_sha.json").write_text(json.dumps(bad_rm_sha), encoding="utf-8")
        with pytest.raises(DossierSourceError, match="release_manifest SHA-256 mismatch"):
            dossier(
                "org:acme",
                source=DossierSource(
                    iceberg_pointer_url=f"{srv_a.base_url}/bad_rm_sha.json",
                    allow_insecure_http=True,
                ),
            )

        # 1b. Cross-origin release_manifest URL fails closed and never contacts srv_b!
        bad_rm_orig = json.loads(json.dumps(base_ptr))
        bad_rm_orig["release_manifest"]["url"] = f"{srv_b.base_url}/secret.parquet"
        (srv_a_root / "bad_rm_orig.json").write_text(json.dumps(bad_rm_orig), encoding="utf-8")
        with pytest.raises(DossierSourceError, match="cross-origin"):
            dossier(
                "org:acme",
                source=DossierSource(
                    iceberg_pointer_url=f"{srv_a.base_url}/bad_rm_orig.json",
                    allow_insecure_http=True,
                ),
            )
        assert srv_b.requests == []

        # 1c. Helper to rewrite entity_resolution's Avro manifest data_file.file_path + re-pin metadata_sha256
        def _build_malicious_iceberg_pointer(name: str, malicious_data_file_path: str) -> str:
            rel_hex = base_ptr["release_id"]
            short_id = rel_hex[:16]
            er_pq = srv_a_root / "releases" / "ice-p0" / "entity_resolution.parquet"
            ice_schema = _arrow_schema_to_iceberg_schema(pq.ParquetFile(er_pq).schema_arrow)
            man_rel = f"evil/{name}/manifest.avro"
            ml_rel = f"evil/{name}/snap.avro"
            meta_rel = f"evil/{name}/meta.json"
            (srv_a_root / "evil" / name).mkdir(parents=True, exist_ok=True)
            man_bytes, ml_bytes = ddk_sidecar.build_iceberg_v2_manifest_and_list(
                iceberg_schema=ice_schema,
                snapshot_id=777,
                data_file_url=malicious_data_file_path,
                file_size_in_bytes=123,
                record_count=1,
                manifest_url=f"{srv_a.base_url}/{man_rel}",
            )
            (srv_a_root / man_rel).write_bytes(man_bytes)
            (srv_a_root / ml_rel).write_bytes(ml_bytes)
            orig_meta_path = (
                srv_a_root
                / "ddk-catalogs"
                / "spicyentities"
                / "releases"
                / rel_hex
                / "iceberg"
                / "entity_resolution"
                / "metadata"
                / f"{short_id}.metadata.json"
            )
            meta_doc = json.loads(orig_meta_path.read_text(encoding="utf-8"))
            meta_doc["current-snapshot-id"] = 777
            meta_doc["snapshots"][0]["snapshot-id"] = 777
            meta_doc["snapshots"][0]["manifest-list"] = f"{srv_a.base_url}/{ml_rel}"
            meta_bytes = json.dumps(meta_doc, sort_keys=True).encode("utf-8")
            (srv_a_root / meta_rel).write_bytes(meta_bytes)

            ptr = json.loads(json.dumps(base_ptr))
            for snap in ptr["iceberg_snapshots"]:
                if snap["table_name"] == "entity_resolution":
                    snap["metadata_location"] = f"{srv_a.base_url}/{meta_rel}"
                    snap["metadata_sha256"] = sha256(meta_bytes).hexdigest()
                    snap["manifest_list"] = f"{srv_a.base_url}/{ml_rel}"
            ptr_file = srv_a_root / f"evil_{name}_current.json"
            ptr_file.write_text(json.dumps(ptr), encoding="utf-8")
            return f"{srv_a.base_url}/evil_{name}_current.json"

        # Local-disk path in Iceberg data_file MUST fail closed!
        local_disk_ptr = _build_malicious_iceberg_pointer("local_disk", str(secret_file))
        with pytest.raises(DossierSourceError, match="Unsupported URL scheme"):
            dossier(
                "org:acme",
                source=DossierSource(iceberg_pointer_url=local_disk_ptr, allow_insecure_http=True),
            )

        # file:// URI in Iceberg data_file MUST fail closed!
        file_uri_ptr = _build_malicious_iceberg_pointer("file_uri", secret_file.as_uri())
        with pytest.raises(DossierSourceError, match="Unsupported URL scheme"):
            dossier(
                "org:acme",
                source=DossierSource(iceberg_pointer_url=file_uri_ptr, allow_insecure_http=True),
            )

        # Cross-origin URL in Iceberg data_file MUST fail closed and NEVER touch srv_b!
        cross_origin_ptr = _build_malicious_iceberg_pointer("cross_orig", f"{srv_b.base_url}/secret.parquet")
        with pytest.raises(DossierSourceError, match="cross-origin"):
            dossier(
                "org:acme",
                source=DossierSource(iceberg_pointer_url=cross_origin_ptr, allow_insecure_http=True),
            )
        assert srv_b.requests == []

        # Also verify pure-remote DuckDB handle blocks LocalFileSystem directly!
        handle = dossier_mod._open_source(
            DossierSource(
                iceberg_pointer_url=f"{srv_a.base_url}/ddk-catalogs/spicyentities/current.json",
                allow_insecure_http=True,
            )
        )
        with pytest.raises(Exception, match="LocalFileSystem"):
            handle.con.execute(f"SELECT * FROM read_parquet('{secret_file}')").fetchall()


def test_p0_2_remote_parquet_302_redirect_blocked_fail_closed(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    srv_a_root = tmp_path / "redir_a"
    srv_b_root = tmp_path / "redir_b"
    srv_a_root.mkdir()
    srv_b_root.mkdir()
    (srv_b_root / "stolen.parquet").write_bytes(b"PAR1")

    with _LoopbackFileServer(srv_b_root) as srv_b:
        redirect_target = f"{srv_b.base_url}/stolen.parquet"
        redirect_map = {"/releases/redir-v2/organizations.parquet": redirect_target}
        with _LoopbackFileServer(srv_a_root, redirect_paths=redirect_map) as srv_a:
            _export_v2_release(
                srv_a_root,
                dataset,
                base_url=srv_a.base_url,
                prefix="releases/redir-v2",
            )
            pub_url = f"{srv_a.base_url}/publication.v2.json"
            with pytest.raises(DossierSourceError, match="redirect"):
                dossier(
                    "org:acme",
                    source=DossierSource(publication_url=pub_url, allow_insecure_http=True),
                )
            # Crucially, DuckDB httpfs NEVER followed the 302 to srv_b!
            assert srv_b.requests == []

        # Also verify Iceberg pointer data_file 302 redirect is blocked fail-closed!
        clear_source_cache()
        ice_a_root = tmp_path / "redir_ice_a"
        ice_a_root.mkdir()
        ice_redirect_map = {"/releases/redir-ice/organizations.parquet": redirect_target}
        with _LoopbackFileServer(ice_a_root, redirect_paths=ice_redirect_map) as srv_ice:
            _export_v1_release(
                ice_a_root,
                dataset,
                base_url=srv_ice.base_url,
                prefix="releases/redir-ice",
            )
            _export_iceberg_sidecar(ice_a_root, ice_a_root, srv_ice.base_url)
            with pytest.raises(DossierSourceError, match="redirect"):
                dossier(
                    "org:acme",
                    source=DossierSource(
                        iceberg_pointer_url=f"{srv_ice.base_url}/ddk-catalogs/spicyentities/current.json",
                        allow_insecure_http=True,
                    ),
                )
            assert srv_b.requests == []


def test_p0_3_all_five_fail_open_privacy_bypasses_closed(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=True)

    # Set organizations.parent_org_id on org:acme to internal org:secret_internal!
    for org in dataset["organizations"]:
        if org["org_id"] == "org:acme":
            org["parent_org_id"] = "org:secret_internal"

    # Add a ghost internal redirect whose superseded_id is NOT even present in entity_resolution!
    dataset["entity_redirects"].append(
        {
            "superseded_id": "org:ghost_internal_not_in_res",
            "entity_kind": "organization",
            "current_id": "org:acme",
            "reason": "merged",
            "since": date(2025, 1, 1),
        }
    )

    # Add government_units with a publishable unit pointing to an internal parent_gov_unit_id!
    gov_schema = pa.schema(
        [
            ("gov_unit_id", pa.string()),
            ("unit_kind", pa.string()),
            ("canonical_name", pa.string()),
            ("parent_gov_unit_id", pa.string()),
            ("valid_from", pa.date32()),
            ("valid_through", pa.date32()),
            ("audience", pa.string()),
        ]
    )
    gov_rows = [
        {
            "gov_unit_id": "gov_unit:pub_court",
            "unit_kind": "state_court",
            "canonical_name": "Public Court",
            "parent_gov_unit_id": "gov_unit:secret_parent",
            "valid_from": date(2000, 1, 1),
            "valid_through": None,
            "audience": "publishable",
        },
        {
            "gov_unit_id": "gov_unit:secret_parent",
            "unit_kind": "state_court",
            "canonical_name": "Secret Internal Unit",
            "parent_gov_unit_id": None,
            "valid_from": date(2000, 1, 1),
            "valid_through": None,
            "audience": "internal_evidence_only",
        },
    ]
    dataset["entity_resolution"].extend(
        [
            {
                "entity_id": "gov_unit:pub_court",
                "entity_kind": "gov_unit",
                "status": "active",
                "resolution_status": "current",
                "current_entity_id": "gov_unit:pub_court",
                "successor_entity_ids": None,
                "current_successor_entity_ids": "gov_unit:pub_court",
                "audience": "publishable",
                "as_of": date(2026, 12, 1),
            },
            {
                "entity_id": "gov_unit:secret_parent",
                "entity_kind": "gov_unit",
                "status": "active",
                "resolution_status": "current",
                "current_entity_id": "gov_unit:secret_parent",
                "successor_entity_ids": None,
                "current_successor_entity_ids": "gov_unit:secret_parent",
                "audience": "internal_evidence_only",
                "as_of": date(2026, 12, 1),
            },
        ]
    )

    v1_dir = _export_v1_release(tmp_path / "p03_full", dataset)
    # Attach government_units table to v1 manifest
    gov_rel = "releases/test-v1/government_units.parquet"
    gov_stats = _write_parquet_file(v1_dir / gov_rel, gov_rows, gov_schema)
    mpath = v1_dir / "publication.v1.json"
    mdoc = json.loads(mpath.read_text(encoding="utf-8"))
    mdoc["tables"]["government_units"] = {
        "audience": "publishable",
        "path": gov_rel,
        "url": f"https://data.spicygov.ai/spicyentities/{gov_rel}",
        **gov_stats,
    }
    mpath.write_text(json.dumps(mdoc, indent=2, sort_keys=True), encoding="utf-8")

    src = DossierSource(public_dir=v1_dir)

    # Bypass 3a: organizations.parent_org_id pointing to internal org MUST be nulled!
    d_acme = dossier("org:acme", source=src)
    assert d_acme["entity"]["parent_org_id"] is None
    # Bypass 2a: ghost redirect NOT in publishable entity_resolution MUST NOT appear in redirected_from!
    assert "org:ghost_internal_not_in_res" not in d_acme["resolution"]["redirected_from"]
    assert "org:secret_internal" not in d_acme["resolution"]["redirected_from"]
    assert d_acme["resolution"]["redirected_from"] == ["org:acme_old"]
    # Bypass 2b: querying ghost internal redirect directly MUST return found=False!
    d_ghost = dossier("org:ghost_internal_not_in_res", source=src)
    assert d_ghost["found"] is False

    # Bypass 3b: government_units.parent_gov_unit_id pointing to internal gov_unit MUST be nulled!
    d_gov = dossier("gov_unit:pub_court", source=src)
    assert d_gov["found"] is True
    assert d_gov["entity"]["parent_gov_unit_id"] is None

    # Bypass 1 & 4: Manifest omitting entity_resolution MUST STILL fail closed on lifecycle_events & redirects!
    no_res_dir = _export_v1_release(tmp_path / "p03_no_res", dataset, lock_sha256="c" * 64)
    no_res_mpath = no_res_dir / "publication.v1.json"
    no_res_doc = json.loads(no_res_mpath.read_text(encoding="utf-8"))
    del no_res_doc["tables"]["entity_resolution"]
    no_res_mpath.write_text(json.dumps(no_res_doc), encoding="utf-8")

    d_no_res = dossier("org:acme", source=DossierSource(public_dir=no_res_dir))
    assert d_no_res["found"] is True
    assert d_no_res["entity"]["parent_org_id"] is None
    assert "org:secret_internal" not in json.dumps(d_no_res)
    assert "org:ghost_internal_not_in_res" not in json.dumps(d_no_res)
    for evt in d_no_res["lifecycle_events"]:
        assert evt["related_entity_id"] != "org:secret_internal"

    clean_prev_dir = _export_v1_release(
        tmp_path / "p03_clean_prev",
        _build_fixture_dataset(inject_private_leaks=False),
        lock_sha256="d" * 64,
    )
    diff_no_res = power_diff(DossierSource(public_dir=clean_prev_dir), DossierSource(public_dir=no_res_dir))
    assert "org:secret_internal" not in json.dumps(diff_no_res)
    assert "org:ghost_internal_not_in_res" not in json.dumps(diff_no_res)

    # Bypass 5: power_diff when ALL entity tables (people/organizations/government_units) are omitted
    # MUST fail closed (0 edges emitted instead of skipping endpoint semi-joins)!
    no_ent_dir = _export_v1_release(tmp_path / "p03_no_ent", dataset, lock_sha256="e" * 64)
    no_ent_mpath = no_ent_dir / "publication.v1.json"
    no_ent_doc = json.loads(no_ent_mpath.read_text(encoding="utf-8"))
    del no_ent_doc["tables"]["people"]
    del no_ent_doc["tables"]["organizations"]
    no_ent_mpath.write_text(json.dumps(no_ent_doc), encoding="utf-8")
    diff_no_ent = power_diff(DossierSource(public_dir=clean_prev_dir), DossierSource(public_dir=no_ent_dir))
    assert diff_no_ent["edges_added"] == []
    assert "person:secret_private" not in json.dumps(diff_no_ent)


def test_p1_4_glob_metachars_and_mixed_mode_power_diff_isolation(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)

    # 4a. Manifest rel_path containing glob metacharacters MUST be rejected fail-closed!
    bad_glob_dir = _export_v1_release(tmp_path / "glob_bad", dataset)
    mpath = bad_glob_dir / "publication.v1.json"
    doc = json.loads(mpath.read_text(encoding="utf-8"))
    doc["tables"]["people"]["path"] = "releases/test-v1/people*.parquet"
    mpath.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(DossierSourceError, match="Glob metacharacters"):
        dossier("person:alice", source=DossierSource(public_dir=bad_glob_dir))

    # 4b. Local public_dir whose directory path contains glob metacharacters [1]*? works cleanly
    #     for BOTH dossier() AND two distinct releases diffed across repeated power_diff() calls!
    curr_data = _build_fixture_dataset(inject_private_leaks=False)
    curr_data["organizations"].append(
        {
            "org_id": "org:mixed_new",
            "canonical_name": "Mixed Mode Corp",
            "org_kind": "corporation",
            "parent_org_id": None,
            "state": "NY",
            "country": "US",
            "status": "active",
            "audience": "publishable",
        }
    )
    curr_data["entity_resolution"].append(
        {
            "entity_id": "org:mixed_new",
            "entity_kind": "organization",
            "status": "active",
            "resolution_status": "current",
            "current_entity_id": "org:mixed_new",
            "successor_entity_ids": None,
            "current_successor_entity_ids": "org:mixed_new",
            "audience": "publishable",
            "as_of": date(2026, 12, 20),
        }
    )
    weird_prev = tmp_path / "dir[1]*?bracket" / "prev"
    weird_curr = tmp_path / "dir[1]*?bracket" / "curr"
    _export_v2_release(weird_prev, dataset, lock_sha256="1" * 64)
    _export_v2_release(weird_curr, curr_data, lock_sha256="2" * 64)
    d_weird = dossier("org:acme", source=DossierSource(public_dir=weird_prev))
    assert d_weird["found"] is True
    assert d_weird["entity"]["canonical_name"] == "Acme Defense Corp"

    # Repeated power_diff() calls across two distinct glob-char dirs on fresh shared_con instances
    # MUST NOT collide on view names or crash on stale id(con) caching!
    diff_weird_1 = power_diff(DossierSource(public_dir=weird_prev), DossierSource(public_dir=weird_curr))
    diff_weird_2 = power_diff(DossierSource(public_dir=weird_prev), DossierSource(public_dir=weird_curr))
    assert diff_weird_1 == diff_weird_2
    assert [e["entity_id"] for e in diff_weird_1["entities_added"]] == ["org:mixed_new"]
    assert diff_weird_1["summary"]["entities_added"] == 1

    # 4c. Mixed-mode power_diff (local prev vs HTTP-Range curr, and reverse) stays strictly isolated!
    local_prev = _export_v1_release(tmp_path / "mix_prev", dataset, lock_sha256="1" * 64)
    srv_root = tmp_path / "mix_remote_curr"
    srv_root.mkdir()
    with _LoopbackFileServer(srv_root) as srv:
        _export_v2_release(srv_root, curr_data, base_url=srv.base_url, lock_sha256="2" * 64)
        remote_curr_src = DossierSource(
            publication_url=f"{srv.base_url}/publication.v2.json",
            allow_insecure_http=True,
        )
        local_prev_src = DossierSource(public_dir=local_prev)
        mixed = power_diff(local_prev_src, remote_curr_src)
        local_ref = power_diff(local_prev_src, DossierSource(public_dir=srv_root))
        assert mixed == local_ref
        assert [e["entity_id"] for e in mixed["entities_added"]] == ["org:mixed_new"]


def test_p1_5_depth1_parents_mixed_date_and_none_valid_from(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    # Add a second depth-1 ultimate_parent edge with valid_from=None alongside an existing date!
    edge_none_vf = _make_rel_row(
        rkey="rk:up:acme->fund10:none_vf",
        rtype="ultimate_parent",
        skind="organization",
        sid="org:acme",
        okind="organization",
        oid="org:fund10",
        valid_from=None,  # type: ignore[arg-type]
    )
    edge_none_vf["valid_from"] = None
    dataset["projected_relationships"].append(edge_none_vf)
    v1_dir = _export_v1_release(tmp_path / "p15_none_vf", dataset)

    d = dossier("org:acme", source=DossierSource(public_dir=v1_dir))
    parent_ids = {p["entity_id"] for p in d["ownership_tree"]["parents"] if p["depth"] == 1}
    assert {"org:parent1", "org:fund10"}.issubset(parent_ids)


def test_p1_6_power_diff_ended_and_reopened_when_newly_conflicted(tmp_path: Path) -> None:
    clear_source_cache()
    prev_data = _build_fixture_dataset(inject_private_leaks=False)
    curr_data = _build_fixture_dataset(inject_private_leaks=False)

    for rel in curr_data["projected_relationships"]:
        # Ended AND newly conflicted simultaneously
        if rel["relationship_key"] == "rk:dir:alice->acme":
            rel["is_current"] = False
            rel["valid_through"] = date(2026, 12, 10)
            rel["conflict"] = True
        # Reopened AND newly conflicted simultaneously
        elif rel["relationship_key"] == "rk:dir:bob->acme:hist":
            rel["is_current"] = True
            rel["valid_through"] = None
            rel["conflict"] = True

    prev_dir = _export_v1_release(tmp_path / "p16_prev", prev_data, lock_sha256="a" * 64)
    curr_dir = _export_v1_release(tmp_path / "p16_curr", curr_data, lock_sha256="b" * 64)
    diff = power_diff(DossierSource(public_dir=prev_dir), DossierSource(public_dir=curr_dir))

    ended_map = {e["relationship_key"]: e for e in diff["edges_ended"]}
    reopened_map = {e["relationship_key"]: e for e in diff["edges_reopened"]}
    conf_keys = {e["relationship_key"] for e in diff["edges_newly_conflicted"]}

    assert "rk:dir:alice->acme" in ended_map
    assert ended_map["rk:dir:alice->acme"]["conflict"] is True
    assert "rk:dir:bob->acme:hist" in reopened_map
    assert reopened_map["rk:dir:bob->acme:hist"]["conflict"] is True
    assert {"rk:dir:alice->acme", "rk:dir:bob->acme:hist"}.issubset(conf_keys)

    md = render_power_diff_markdown(diff)
    assert "conflict=true" in md


def test_p1_7_power_diff_buckets_not_starved_by_limit_per_category(tmp_path: Path) -> None:
    clear_source_cache()
    prev_data = _build_fixture_dataset(inject_private_leaks=False)
    curr_data = _build_fixture_dataset(inject_private_leaks=False)

    # Add 3 director_of edges (alphabetically first!) + 1 lobbies_for + 1 sanctioned_by + 1 ultimate_parent
    added_edges = [
        _make_rel_row(
            rkey=f"rk:dir:new_{i}",
            rtype="director_of",
            skind="person",
            sid="person:alice",
            okind="organization",
            oid="org:sub1",
        )
        for i in range(3)
    ] + [
        _make_rel_row(
            rkey="rk:lob:new_bucket",
            rtype="lobbies_for",
            skind="organization",
            sid="org:lobby_firm",
            okind="organization",
            oid="org:sub1",
        ),
        _make_rel_row(
            rkey="rk:sanc:new_bucket",
            rtype="sanctioned_by",
            skind="organization",
            sid="org:sub1",
            okind="organization",
            oid="org:ofac",
        ),
        _make_rel_row(
            rkey="rk:up:new_bucket",
            rtype="ultimate_parent",
            skind="organization",
            sid="org:fund10",
            okind="organization",
            oid="org:parent1",
        ),
    ]
    for e in added_edges:
        curr_data["projected_relationships"].append(e)
        curr_data["relationship_episodes"].append(_make_episode_row(e, f"loc:{e['relationship_key']}"))

    prev_dir = _export_v1_release(tmp_path / "p17_prev", prev_data, lock_sha256="a" * 64)
    curr_dir = _export_v1_release(tmp_path / "p17_curr", curr_data, lock_sha256="b" * 64)
    diff = power_diff(
        DossierSource(public_dir=prev_dir),
        DossierSource(public_dir=curr_dir),
        limit_per_category=2,
    )

    assert len(diff["edges_added"]) == 2
    assert diff["summary"]["edges_added"] == 6
    # None of the later-alphabet buckets are starved, AND all carry enriched names + locators!
    assert [e["relationship_key"] for e in diff["buckets"]["lobbying"]] == ["rk:lob:new_bucket"]
    assert diff["buckets"]["lobbying"][0]["object"]["canonical_name"] == "Acme Sub LLC"
    assert diff["buckets"]["lobbying"][0]["locators"] == ["loc:rk:lob:new_bucket"]
    assert [e["relationship_key"] for e in diff["buckets"]["sanctions_exclusions"]] == ["rk:sanc:new_bucket"]
    assert [e["relationship_key"] for e in diff["buckets"]["ownership"]] == ["rk:up:new_bucket"]
    assert diff["buckets"]["ownership"][0]["locators"] == ["loc:rk:up:new_bucket"]


def test_p2_8_diff_id_distinguishes_none_from_empty_list(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    v1_dir = _export_v1_release(tmp_path / "p28", dataset)
    src = DossierSource(public_dir=v1_dir)

    d_none = power_diff(src, src, entity_ids=None)
    d_empty = power_diff(src, src, entity_ids=[])
    d_rt_empty = power_diff(src, src, relationship_types=[])

    assert d_none["diff_id"] != d_empty["diff_id"]
    assert d_none["diff_id"] != d_rt_empty["diff_id"]
    assert d_empty["diff_id"] != d_rt_empty["diff_id"]


def test_p2_9_forbidden_sidecar_table_names_rejected(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)
    for bad_name in (
        "entity_relationships",
        "entity-relationships",
        "identifier_attributes",
        "acquisitions",
        "originals",
        "normalized_entity_names",
        "normalized-entity-names",
    ):
        dpath = _export_v1_release(tmp_path / f"p29_{bad_name}", dataset)
        mpath = dpath / "publication.v1.json"
        doc = json.loads(mpath.read_text(encoding="utf-8"))
        doc["tables"][bad_name] = doc["tables"]["people"]
        mpath.write_text(json.dumps(doc), encoding="utf-8")
        with pytest.raises(PrivacyViolationError, match="forbidden internal table"):
            dossier("org:acme", source=DossierSource(public_dir=dpath))


def test_p2_10_v2_partition_keys_conflict_parent_and_cap_after_privacy(tmp_path: Path) -> None:
    clear_source_cache()
    dataset = _build_fixture_dataset(inject_private_leaks=False)

    # 10a. v2 part missing a declared partitionKey MUST fail closed!
    v2_bad = _export_v2_release(tmp_path / "p210_v2_keys", dataset)
    mpath = v2_bad / "publication.v2.json"
    doc = json.loads(mpath.read_text(encoding="utf-8"))
    del doc["tables"]["projected_relationships"]["parts"][0]["partitionValues"]["shard_bucket"]
    mpath.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(DossierSourceError, match="partitionValues keys"):
        dossier("org:acme", source=DossierSource(public_dir=v2_bad))

    # 10b. Parallel conflicted edge org:acme -> org:parent1 MUST flag conflict=True AND stop grandparent traversal!
    dataset_conf = _build_fixture_dataset(inject_private_leaks=False)
    conf_edge = _make_rel_row(
        rkey="rk:up:acme->parent1:conflict",
        rtype="ultimate_parent",
        skind="organization",
        sid="org:acme",
        okind="organization",
        oid="org:parent1",
        conflict=True,
    )
    dataset_conf["projected_relationships"].append(conf_edge)
    dataset_conf["relationship_episodes"].append(_make_episode_row(conf_edge, "loc:conflict:parent1"))
    v1_conf = _export_v1_release(tmp_path / "p210_conf_parent", dataset_conf)
    d_conf = dossier("org:acme", source=DossierSource(public_dir=v1_conf))
    p_map = {p["entity_id"]: p for p in d_conf["ownership_tree"]["parents"]}
    assert p_map["org:parent1"]["conflict"] is True
    assert "loc:conflict:parent1" in p_map["org:parent1"]["locators"]
    assert "org:grandparent" not in p_map

    # 10c. Non-publishable counterparties MUST be filtered BEFORE max_relationships_per_type cap!
    dataset_cap = _build_fixture_dataset(inject_private_leaks=False)
    # Remove existing director_of edges for org:acme, add 2 malformed internal counterparties sorting
    # BEFORE person:z_public!
    dataset_cap["projected_relationships"] = [
        r for r in dataset_cap["projected_relationships"] if r["relationship_type"] != "director_of"
    ]
    for idx in range(2):
        pid = f"person:00_internal_{idx}"
        dataset_cap["people"].append(
            {
                "person_id": pid,
                "canonical_name": f"Internal {idx}",
                "normalized_name": f"internal {idx}",
                "birth_year": 1980,
                "primary_role": "sec_insider",
                "status": "active",
                "audience": "internal_evidence_only",
            }
        )
        dataset_cap["projected_relationships"].append(
            _make_rel_row(
                rkey=f"rk:dir:int_{idx}",
                rtype="director_of",
                skind="person",
                sid=pid,
                okind="organization",
                oid="org:acme",
                audience="publishable",
            )
        )
    dataset_cap["people"].append(
        {
            "person_id": "person:zz_public",
            "canonical_name": "Zed Public",
            "normalized_name": "zed public",
            "birth_year": 1970,
            "primary_role": "legislator",
            "status": "active",
            "audience": "publishable",
        }
    )
    dataset_cap["projected_relationships"].append(
        _make_rel_row(
            rkey="rk:dir:zz_pub",
            rtype="director_of",
            skind="person",
            sid="person:zz_public",
            okind="organization",
            oid="org:acme",
            audience="publishable",
        )
    )
    v1_cap = _export_v1_release(tmp_path / "p210_cap", dataset_cap)
    d_cap = dossier("org:acme", source=DossierSource(public_dir=v1_cap), max_relationships_per_type=1)
    assert [r["counterparty"]["entity_id"] for r in d_cap["leadership_and_roles"]] == ["person:zz_public"]


def test_p2_avro_deflate_bomb_and_head_preflight_405_or_302(tmp_path: Path) -> None:
    # 1. Avro deflate decompression bomb exceeding _MAX_MANIFEST_BYTES MUST fail closed!
    def _encode_zigzag(n: int) -> bytes:
        u = (n << 1) ^ (n >> 63)
        out = bytearray()
        while u & ~0x7F:
            out.append((u & 0x7F) | 0x80)
            u >>= 7
        out.append(u)
        return bytes(out)

    def _encode_bytes(b: bytes) -> bytes:
        return _encode_zigzag(len(b)) + b

    schema_bytes = json.dumps({"type": "record", "name": "R", "fields": []}).encode("utf-8")
    sync = b"0123456789abcdef"
    comp = zlib.compressobj(level=9, wbits=-zlib.MAX_WBITS)
    bomb_payload = comp.compress(b"\x00" * (dossier_mod._MAX_MANIFEST_BYTES + 4096)) + comp.flush()
    ocf = (
        b"Obj\x01"
        + _encode_zigzag(2)
        + _encode_bytes(b"avro.schema")
        + _encode_bytes(schema_bytes)
        + _encode_bytes(b"avro.codec")
        + _encode_bytes(b"deflate")
        + _encode_zigzag(0)
        + sync
        + _encode_zigzag(1)
        + _encode_zigzag(len(bomb_payload))
        + bomb_payload
        + sync
    )
    with pytest.raises(DossierSourceError, match="exceeded"):
        dossier_mod._decode_avro_ocf_records(ocf)

    # 2. _preflight_remote_parquet_url: tolerates 405 on HEAD when GET Range returns 206,
    #    and refuses 302 on HEAD even when GET would return 206!
    sample_bytes = b"PAR1sample"

    class _SpecialHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def do_HEAD(self) -> None:
            if self.path == "/head_405.parquet":
                self.send_response(405)
                self.end_headers()
            elif self.path == "/head_302.parquet":
                self.send_response(302)
                self.send_header("Location", "http://evil.example/x.parquet")
                self.end_headers()
            else:
                self.send_response(404)
                self.end_headers()

        def do_GET(self) -> None:
            self.send_response(206)
            self.send_header("Content-Range", f"bytes 0-0/{len(sample_bytes)}")
            self.send_header("Content-Length", "1")
            self.end_headers()
            self.wfile.write(sample_bytes[:1])

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _SpecialHandler)
    port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    try:
        dossier_mod._preflight_remote_parquet_url(
            f"http://127.0.0.1:{port}/head_405.parquet",
            user_agent="test-ua/1.0",
            allow_insecure_http=True,
        )
        with pytest.raises(DossierSourceError, match="redirect on HEAD"):
            dossier_mod._preflight_remote_parquet_url(
                f"http://127.0.0.1:{port}/head_302.parquet",
                user_agent="test-ua/1.0",
                allow_insecure_http=True,
            )
    finally:
        httpd.shutdown()
        httpd.server_close()
        t.join(timeout=5.0)


# ---------------------------------------------------------------------------
# 7. Read-only live seed-v68 latency smoke (< 50 ms warm!)
# ---------------------------------------------------------------------------


def _locate_live_seed_v68_dir() -> Path | None:
    env_override = os.environ.get("SPICYENTITIES_SEED_V68_DIR")
    if env_override:
        cand = Path(env_override).expanduser()
        if cand.is_dir():
            return cand
    cand = Path.home() / "Work" / "artifacts" / "public68-live" / "releases" / "seed-v68-a9d2acd1dcfd"
    return cand if cand.is_dir() else None


def test_live_seed_v68_warm_dossier_latency_under_50ms() -> None:
    seed_dir = _locate_live_seed_v68_dir()
    if seed_dir is None:
        pytest.skip("Live seed-v68 public release directory not present")

    clear_source_cache()
    src = DossierSource(public_dir=seed_dir)

    # Warm up connection & column schema cache once
    warm_org = dossier("org:f095b4390cbc491a", source=src)
    assert warm_org["found"] is True
    assert warm_org["privacy"]["audience"] == "publishable"
    assert warm_org["provenance"]["read_mode"] == "local_parquet"

    # Measure warm latency across multiple distinct real seed-v68 entities
    timings_ms: list[float] = []
    for eid in (
        "org:f095b4390cbc491a",
        "org:00ab9f04e705fba7",  # 1-hop redirect
        "person:df4de5034a84d861",
    ):
        t0 = time.perf_counter()
        result = dossier(eid, source=src)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        timings_ms.append(elapsed_ms)
        assert result["found"] is True
        assert result["privacy"]["contains_private_individuals"] is False
        assert elapsed_ms < 50.0, f"Warm dossier({eid}) took {elapsed_ms:.2f} ms (>= 50 ms budget)"
