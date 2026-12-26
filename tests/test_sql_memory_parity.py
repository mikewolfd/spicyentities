"""Parity and guard-equivalence tests for the ss-ipw7 memory-safe SQL rewrites.

Verifies:
1. Offline compact fixtures (via DuckDB): every row and column produced by the rewritten
   ``organization_crosswalk.sql`` and ``entity_resolution.sql`` matches the contract, and
   ``guard:identity-targets-resolve`` catches every invalid target class without weakening
   any check.
2. Selected certified catalog (skipped cleanly when external artifacts/catalog are
   absent): 0 symmetric row diffs between certified ``organization-crosswalk.parquet`` /
   ``entity-resolution.parquet`` and the rewritten SQL executed over that catalog's
   ``linked/`` Parquet tables, and 0 violations from ``guard:identity-targets-resolve``.
"""

from __future__ import annotations

from datetime import date
import json
import os
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from spicyentities.build import SEED_PARAMETERS
from spicyentities.bundles import load_pins
from spicyentities.guards import entity_resolution_guards
from spicyentities.paths import DATAMAP_ROOT, REPO_ROOT

from _artifacts import empty_unit_tables, require_phase2_bundles

AS_OF = SEED_PARAMETERS["as_of"]
AS_OF_DATE = date.fromisoformat(AS_OF)


_EXPECTED_ORG_CROSSWALK_COLS = [
    "org_id", "as_of", "canonical_name", "org_kind", "parent_org_id", "status", "audience",
    "agency_id", "agency_code", "uei", "ein", "sec_cik", "fec_committee_id",
    "lda_registrant_id", "lda_client_id", "state", "country",
    "identifier_count", "affiliated_person_count", "regulations_gov_agency_codes",
    # J1-4 Wave 3/4 trailing identifier columns
    "state_charter_id", "fcc_frn", "lei", "cms_pac_id", "gleif_ra_entity",
    "cms_ccn", "sec_crd", "sec_adv_file", "org_npi", "bic",
    "dotgov_domain", "ofac_uid", "ipeds_unitid", "opeid", "fara_reg",
    "ror_id", "fdic_cert", "ocd_organization_id", "epa_tri_facility_id",
    "epa_frs_id", "mic",
]


def _read_sql(filename: str, *, as_of: str = AS_OF) -> str:
    return (DATAMAP_ROOT / "answers/sql" / filename).read_text(encoding="utf-8").replace("$as_of", f"'{as_of}'")


def _guard_identity_targets_sql() -> str:
    rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:identity-targets-resolve")
    return rule["query"]


# --- Offline compact fixture tests (always run in CI via DuckDB) ----------------------


def test_organization_crosswalk_sql_compact_fixture_parity() -> None:
    """Rewritten organization_crosswalk.sql produces exact columns, MIN pivots, validity bounds, and counts."""
    con = duckdb.connect()
    con.register(
        "organizations",
        pa.table(
            {
                "org_id": ["org:0001", "org:0002", "org:0003", "org:0004"],
                "canonical_name": ["SAM Corp", "PAC Committee", "Multi Agency Co", "No IDs Org"],
                "org_kind": ["business", "pac", "federal_agency", "nonprofit"],
                "parent_org_id": [None, "org:0001", None, None],
                "state": ["VA", "DC", "DC", "NY"],
                "country": ["US", "US", "US", "US"],
                "status": ["active", "active", "active", "inactive"],
                "audience": ["publishable", "publishable", "publishable", "internal_evidence_only"],
            },
            schema=pa.schema([
                ("org_id", pa.string()),
                ("canonical_name", pa.string()),
                ("org_kind", pa.string()),
                ("parent_org_id", pa.string()),
                ("state", pa.string()),
                ("country", pa.string()),
                ("status", pa.string()),
                ("audience", pa.string()),
            ]),
        ),
    )
    con.register(
        "entity_identifiers",
        pa.table(
            {
                "entity_kind": [
                    "organization",  # org:0001 current publishable SAM UEI
                    "organization",  # org:0001 internal-only LEI (excluded on publishable org)
                    "organization",  # org:0002 current FEC committee
                    "organization",  # org:0003 federal_agencies (min picks 'alpha-agency')
                    "organization",  # org:0003 federal_agencies second current slug
                    "organization",  # org:0003 regulations_gov_agency
                    "organization",  # org:0003 ein
                    "organization",  # org:0003 sec
                    "organization",  # org:0003 lda_registrant
                    "organization",  # org:0003 lda_client
                    "organization",  # org:0003 ror (projected as ror_id)
                    "organization",  # org:0003 state_charter (Wave 4A trailing column)
                    "organization",  # org:0003 unprojected system (sec_series) still counts in identifier_count
                    "organization",  # org:0003 expired federal_agencies (excluded)
                    "organization",  # org:0003 future ein (excluded)
                    "organization",  # org:0004 expired only -> 0 current identifiers
                    "person",        # person:0001 current bioguide
                    "person",        # person:0002 current sec_person
                    "person",        # person:0003 expired sec_person (excluded from affiliated_person_count)
                ],
                "source_system": [
                    "sam",
                    "lei",
                    "fec_committee",
                    "federal_agencies",
                    "federal_agencies",
                    "regulations_gov_agency",
                    "ein",
                    "sec",
                    "lda_registrant",
                    "lda_client",
                    "ror",
                    "state_charter",
                    "sec_series",
                    "federal_agencies",
                    "ein",
                    "sam",
                    "bioguide",
                    "sec_person",
                    "sec_person",
                ],
                "source_identifier": [
                    "UEI000000001",
                    "549300INTERNAL000001",
                    "C00000002",
                    "zulu-agency",
                    "alpha-agency",
                    "AGY",
                    "123456789",
                    "0000000003",
                    "10001",
                    "20001",
                    "012345678",
                    "US-DE|1234567",
                    "S000000003",
                    "000-expired-agency",
                    "000000000",
                    "UEI000000004",
                    "B000001",
                    "0000000012",
                    "0000000013",
                ],
                "person_id": [None] * 16 + ["person:0001", "person:0002", "person:0003"],
                "org_id": [
                    "org:0001",
                    "org:0001",
                    "org:0002",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0003",
                    "org:0004",
                    None,
                    None,
                    None,
                ],
                "valid_from": [
                    None,
                    None,
                    date(2020, 1, 1),
                    None,
                    AS_OF_DATE,       # inclusive lower bound
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    date(2027, 1, 1),  # after as_of
                    None,
                    None,
                    None,
                    None,
                ],
                "valid_through": [
                    None,
                    None,
                    AS_OF_DATE,        # inclusive upper bound
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    date(2020, 12, 31),  # before as_of
                    None,
                    date(2025, 1, 1),    # before as_of
                    None,
                    None,
                    date(2025, 1, 1),    # before as_of
                ],
                "audience": [
                    "publishable",
                    "internal_evidence_only",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "publishable",
                    "internal_evidence_only",
                    "publishable",
                    "internal_evidence_only",
                    "internal_evidence_only",
                ],
            },
            schema=pa.schema([
                ("entity_kind", pa.string()),
                ("source_system", pa.string()),
                ("source_identifier", pa.string()),
                ("person_id", pa.string()),
                ("org_id", pa.string()),
                ("valid_from", pa.date32()),
                ("valid_through", pa.date32()),
                ("audience", pa.string()),
            ]),
        ),
    )
    # The earlier projection job has removed the expired identifier. Two relationships
    # involving the same person count once and an internal row must not affect the total.
    con.execute(f"""CREATE TABLE projected_relationships AS
        SELECT *, DATE '{AS_OF}' AS as_of FROM (VALUES
            ('person','person:0001','organization','org:0002','k1','publishable'),
            ('person','person:0001','organization','org:0002','k2','publishable'),
            ('organization','org:0003','person','person:0002','k3','publishable'),
            ('person','person:0003','organization','org:0003','k4','internal_evidence_only')
        ) q(subject_kind,subject_entity_id,object_kind,object_entity_id,relationship_key,audience)""")

    rel = con.execute(_read_sql("organization_crosswalk.sql"))
    cols = [desc[0] for desc in rel.description]
    assert cols == _EXPECTED_ORG_CROSSWALK_COLS
    rows = {row["org_id"]: row for row in (dict(zip(cols, rec, strict=True)) for rec in rel.fetchall())}
    assert set(rows) == {"org:0001", "org:0002", "org:0003", "org:0004"}

    empty_wave34 = {col: None for col in _EXPECTED_ORG_CROSSWALK_COLS[20:]}
    assert rows["org:0001"] == {
        "org_id": "org:0001", "as_of": AS_OF_DATE, "canonical_name": "SAM Corp", "org_kind": "business",
        "parent_org_id": None, "status": "active", "audience": "publishable",
        "agency_id": None, "agency_code": None, "uei": "UEI000000001", "ein": None, "sec_cik": None,
        "fec_committee_id": None, "lda_registrant_id": None, "lda_client_id": None,
        "state": "VA", "country": "US", "identifier_count": 1, "affiliated_person_count": 0,
        "regulations_gov_agency_codes": None,
        **empty_wave34,
    }
    assert rows["org:0002"]["fec_committee_id"] == "C00000002"
    assert rows["org:0002"]["identifier_count"] == 1
    assert rows["org:0002"]["affiliated_person_count"] == 1  # two episodes for same person count once
    assert rows["org:0002"]["regulations_gov_agency_codes"] is None
    assert rows["org:0003"] == {
        "org_id": "org:0003", "as_of": AS_OF_DATE, "canonical_name": "Multi Agency Co", "org_kind": "federal_agency",
        "parent_org_id": None, "status": "active", "audience": "publishable",
        "agency_id": "alpha-agency", "agency_code": "AGY", "uei": None, "ein": "123456789",
        "sec_cik": "0000000003", "fec_committee_id": None, "lda_registrant_id": "10001", "lda_client_id": "20001",
        "state": "DC", "country": "US", "identifier_count": 10, "affiliated_person_count": 1,
        "regulations_gov_agency_codes": ["AGY"],
        **empty_wave34,
        "state_charter_id": "US-DE|1234567",
        "ror_id": "012345678",
    }
    assert rows["org:0004"]["identifier_count"] == 0
    assert rows["org:0004"]["uei"] is None
    assert rows["org:0004"]["affiliated_person_count"] == 0
    assert rows["org:0004"]["regulations_gov_agency_codes"] is None
    older = _read_sql("organization_crosswalk.sql", as_of="2001-06-01")
    assert con.execute(f"SELECT count(affiliated_person_count) FROM ({older}) t").fetchone() == (0,)


def test_person_crosswalk_sql_trailing_arrays_and_audience_scoped_identifier_count() -> None:
    """Wave 2A: person_crosswalk emits fec_candidate_ids, has_multiple_fec_candidates, icpsr_ids, and audience-scoped identifier_count."""
    con = duckdb.connect()
    con.register(
        "people",
        pa.table(
            {
                "person_id": ["person:0001", "person:0002", "person:0003", "person:0004", "person:0005"],
                "canonical_name": ["Multi Cand", "Internal Person", "Single Cand", "Multi ICPSR Only", "Bioguide Only"],
                "primary_role": ["legislator", "hearing_witness", "federal_candidate", "legislator", "legislator"],
                "birth_year": pa.array([1960, None, 1975, 1955, 1970], type=pa.int64()),
                "status": ["active", "active", "active", "active", "active"],
                "audience": ["publishable", "internal_evidence_only", "publishable", "publishable", "publishable"],
            },
        ),
    )
    con.register(
        "entity_identifiers",
        pa.table(
            {
                "entity_kind": ["person"] * 11,
                "source_system": [
                    "bioguide", "fec_candidate", "fec_candidate", "icpsr",
                    "ct_witness_appearance",  # held secondary on publishable person: excluded from pub count
                    "ct_witness_appearance",  # on internal person: counted for internal person
                    "fec_candidate",          # single FEC candidate on person:0003
                    "icpsr", "icpsr", "icpsr",  # unsorted + duplicate ICPSR on person:0004 (no FEC)
                    "bioguide",               # person:0005 has neither FEC nor ICPSR (tests FILTER NULL)
                ],
                "source_identifier": [
                    "B000001", "S0CA00001", "H0CA00001", "12345",
                    "006a8b9f542c34e0",
                    "01bf15bf4423cf7b",
                    "H0NY00003",
                    "22222", "11111", "22222",
                    "B000005",
                ],
                "person_id": [
                    "person:0001", "person:0001", "person:0001", "person:0001",
                    "person:0001",
                    "person:0002",
                    "person:0003",
                    "person:0004", "person:0004", "person:0004",
                    "person:0005",
                ],
                "org_id": pa.array([None] * 11, type=pa.string()),
                "valid_from": pa.array([None] * 11, type=pa.date32()),
                "valid_through": pa.array([None] * 11, type=pa.date32()),
                "audience": [
                    "publishable", "publishable", "publishable", "publishable",
                    "internal_evidence_only",
                    "internal_evidence_only",
                    "publishable",
                    "publishable", "publishable", "publishable",
                    "publishable",
                ],
            },
        ),
    )
    con.execute(f"""CREATE TABLE projected_relationships AS
        SELECT 'person' AS subject_kind, 'person:0001' AS subject_entity_id,
               'organization' AS object_kind, 'org:0001' AS object_entity_id,
               'k1' AS relationship_key, 'publishable' AS audience, DATE '{AS_OF}' AS as_of""")
    rel = con.execute(_read_sql("person_crosswalk.sql"))
    cols = [d[0] for d in rel.description]
    expected_person_cols = [
        "person_id", "as_of", "canonical_name", "primary_role", "birth_year", "status", "audience",
        "bioguide_id", "fjc_nid", "courtlistener_person_id", "scdb_justice_id", "fec_candidate_id", "npi",
        "identifier_count", "affiliation_count",
        "icpsr_id", "fec_candidate_ids", "has_multiple_fec_candidates", "icpsr_ids",
        # J1-4 trailing identifier columns
        "ct_witness_appearance_key", "lda_lobbyist_id", "sec_person_cik",
        "ocd_person_id", "wikidata_id", "senate_nomination_id", "opm_plum_appointee_id",
    ]
    assert cols == expected_person_cols
    assert cols[15:19] == ["icpsr_id", "fec_candidate_ids", "has_multiple_fec_candidates", "icpsr_ids"]
    rows = {r["person_id"]: r for r in (dict(zip(cols, rec, strict=True)) for rec in rel.fetchall())}
    # person:0001 has 4 publishable IDs + 1 internal held witness ID -> identifier_count == 4 (public count),
    # and internal ct_witness_appearance must NOT leak into ct_witness_appearance_key.
    assert rows["person:0001"]["identifier_count"] == 4
    assert rows["person:0001"]["fec_candidate_id"] == "H0CA00001"
    assert rows["person:0001"]["fec_candidate_ids"] == ["H0CA00001", "S0CA00001"]
    assert rows["person:0001"]["has_multiple_fec_candidates"] is True
    assert rows["person:0001"]["icpsr_ids"] == ["12345"]
    assert rows["person:0001"]["ct_witness_appearance_key"] is None
    # person:0002 is internal -> counts and projects all valid identifiers (1).
    assert rows["person:0002"]["identifier_count"] == 1
    assert rows["person:0002"]["fec_candidate_ids"] is None
    assert rows["person:0002"]["has_multiple_fec_candidates"] is False
    assert rows["person:0002"]["ct_witness_appearance_key"] == "01bf15bf4423cf7b"
    # person:0003 has 1 FEC candidate -> has_multiple_fec_candidates is False.
    assert rows["person:0003"]["fec_candidate_ids"] == ["H0NY00003"]
    assert rows["person:0003"]["has_multiple_fec_candidates"] is False
    assert rows["person:0003"]["ct_witness_appearance_key"] is None
    # person:0004 has unsorted duplicate ICPSR IDs and no FEC candidate -> sorted distinct list + NULL fec array.
    assert rows["person:0004"]["icpsr_id"] == "11111"
    assert rows["person:0004"]["icpsr_ids"] == ["11111", "22222"]
    assert rows["person:0004"]["fec_candidate_ids"] is None
    assert rows["person:0004"]["has_multiple_fec_candidates"] is False
    # person:0005 has only bioguide -> both filtered array_agg columns must stay NULL (never []).
    assert rows["person:0005"]["bioguide_id"] == "B000005"
    assert rows["person:0005"]["fec_candidate_ids"] is None
    assert rows["person:0005"]["icpsr_ids"] is None
    assert rows["person:0005"]["has_multiple_fec_candidates"] is False


def test_entity_resolution_sql_compact_fixture_parity() -> None:
    """Rewritten entity_resolution.sql preserves every resolution status, least-public redirect audience, split, and walk."""
    con = duckdb.connect()
    con.register(
        "people",
        pa.table(
            {
                "person_id": ["person:active", "person:dup", "person:rekinded", "person:withdrawn"],
                "status": ["active", "duplicate", "rekinded", "withdrawn"],
                "audience": ["publishable", "internal_evidence_only", "internal_evidence_only", "internal_evidence_only"],
            }
        ),
    )
    con.register(
        "organizations",
        pa.table(
            {
                "org_id": [
                    "org:active", "org:inactive", "org:merged", "org:pub_merged",
                    "org:pub_to_int", "org:int_target", "org:pub_to_null", "org:null_target",
                    "org:pub_dangling", "org:split", "org:succ_a", "org:succ_b", "org:future_leaf",
                ],
                "status": [
                    "active", "inactive", "merged", "merged",
                    "merged", "active", "merged", "active",
                    "merged", "split", "active", "active", "active",
                ],
                "audience": [
                    "publishable", "publishable", "internal_evidence_only", "publishable",
                    "publishable", "internal_evidence_only", "publishable", None,
                    "publishable", "publishable", "publishable", "publishable", "publishable",
                ],
            }
        ),
    )
    con.register(
        "entity_redirects",
        pa.table(
            {
                "superseded_id": [
                    "person:dup", "person:rekinded", "org:merged", "org:pub_merged",
                    "org:pub_to_int", "org:pub_to_null", "org:pub_dangling",
                ],
                "current_id": [
                    "person:active", "org:active", "org:split", "org:active",
                    "org:int_target", "org:null_target", "org:nonexistent_target",
                ],
            }
        ),
    )
    con.register(
        "entity_lifecycle_events",
        pa.table(
            {
                "entity_id": ["org:merged", "org:split", "org:split", "org:succ_a"],
                "event_kind": ["merged", "split", "split", "deactivated"],
                "effective_on": [date(2020, 1, 1), date(2021, 1, 1), date(2021, 1, 1), date(2027, 6, 1)],
                "related_entity_id": ["org:split", "org:succ_b", "org:succ_a", "org:future_leaf"],
            },
            schema=pa.schema([
                ("entity_id", pa.string()),
                ("event_kind", pa.string()),
                ("effective_on", pa.date32()),
                ("related_entity_id", pa.string()),
            ]),
        ),
    )

    empty_unit_tables(con)
    rel = con.execute(_read_sql("entity_resolution.sql"))
    cols = [desc[0] for desc in rel.description]
    assert cols == [
        "entity_id", "entity_kind", "status", "resolution_status", "current_entity_id",
        "successor_entity_ids", "current_successor_entity_ids", "audience", "as_of",
    ]
    rows = {row["entity_id"]: row for row in (dict(zip(cols, rec, strict=True)) for rec in rel.fetchall())}
    assert len(rows) == 17

    assert rows["person:active"] == {
        "entity_id": "person:active", "entity_kind": "person", "status": "active",
        "resolution_status": "current", "current_entity_id": "person:active",
        "successor_entity_ids": None, "current_successor_entity_ids": None,
        "audience": "publishable", "as_of": AS_OF_DATE,
    }
    assert rows["person:dup"]["resolution_status"] == "redirected"
    assert rows["person:dup"]["current_entity_id"] == "person:active"
    assert rows["person:dup"]["audience"] == "internal_evidence_only"  # least-public: never elevated by redirect target

    assert rows["person:rekinded"]["resolution_status"] == "redirected"
    assert rows["person:rekinded"]["current_entity_id"] == "org:active"
    assert rows["person:rekinded"]["audience"] == "internal_evidence_only"

    assert rows["org:pub_merged"]["resolution_status"] == "redirected"
    assert rows["org:pub_merged"]["current_entity_id"] == "org:active"
    assert rows["org:pub_merged"]["audience"] == "publishable"

    assert rows["org:pub_to_int"]["resolution_status"] == "redirected"
    assert rows["org:pub_to_int"]["current_entity_id"] == "org:int_target"
    assert rows["org:pub_to_int"]["audience"] == "internal_evidence_only"

    # Fail-closed redirect target audience: NULL target audience and dangling redirect target stay internal.
    assert rows["org:pub_to_null"]["resolution_status"] == "redirected"
    assert rows["org:pub_to_null"]["current_entity_id"] == "org:null_target"
    assert rows["org:pub_to_null"]["audience"] == "internal_evidence_only"

    assert rows["org:pub_dangling"]["resolution_status"] == "redirected"
    assert rows["org:pub_dangling"]["current_entity_id"] == "org:nonexistent_target"
    assert rows["org:pub_dangling"]["audience"] == "internal_evidence_only"

    assert rows["org:merged"]["audience"] == "internal_evidence_only"

    assert rows["person:withdrawn"]["resolution_status"] == "withdrawn"
    assert rows["person:withdrawn"]["current_entity_id"] is None
    assert rows["person:withdrawn"]["successor_entity_ids"] is None

    assert rows["org:inactive"]["resolution_status"] == "current"
    assert rows["org:inactive"]["current_entity_id"] == "org:inactive"

    # Two-hop walk org:merged -> org:split -> (org:succ_a, org:succ_b); future transfer org:succ_a -> org:future_leaf ignored.
    assert rows["org:merged"]["resolution_status"] == "redirected"
    assert rows["org:merged"]["current_entity_id"] == "org:split"
    assert rows["org:merged"]["current_successor_entity_ids"] == "org:succ_a org:succ_b"
    assert rows["org:split"]["resolution_status"] == "split"
    assert rows["org:split"]["current_entity_id"] is None
    assert rows["org:split"]["successor_entity_ids"] == "org:succ_a org:succ_b"
    assert rows["org:split"]["current_successor_entity_ids"] == "org:succ_a org:succ_b"
    assert rows["org:succ_a"]["current_successor_entity_ids"] is None

    # guard:redirected-audience-never-elevated passes cleanly on least-public entity_resolution and catches elevation.
    guard_rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:redirected-audience-never-elevated")
    con.execute(f"CREATE TEMP TABLE er_out AS {_read_sql('entity_resolution.sql')}")
    guard_sql = guard_rule["query"].replace("${object}", "er_out")
    assert con.execute(guard_sql).fetchone()[0] == 0
    con.execute("UPDATE er_out SET audience = 'publishable' WHERE entity_id = 'person:dup'")
    assert con.execute(guard_sql).fetchone()[0] == 1
    con.execute("UPDATE er_out SET audience = 'publishable' WHERE entity_id = 'org:pub_to_int'")
    assert con.execute(guard_sql).fetchone()[0] == 2
    odcs = json.loads((DATAMAP_ROOT / "answers/answers.odcs.json").read_text(encoding="utf-8"))
    er_obj, = (obj for obj in odcs["schema"] if obj["id"] == "entity_resolution")
    odcs_guard, = (q for q in er_obj["quality"] if q["name"] == "guard:redirected-audience-never-elevated")
    assert odcs_guard["query"] == guard_rule["query"]


def _base_guard_tables() -> dict[str, list[dict[str, Any]]]:
    """Minimal clean linked tables that satisfy guard:identity-targets-resolve with 0 violations."""
    return {
        "people": [
            {"person_id": "person:p1"},
            {"person_id": "person:p2"},
        ],
        "organizations": [
            {"org_id": "org:o1"},
            {"org_id": "org:o2"},
        ],
        "entity_identifiers": [
            {"entity_kind": "person", "source_system": "bioguide", "source_identifier": "B000001", "person_id": "person:p1", "org_id": None},
            {"entity_kind": "person", "source_system": "fec_candidate", "source_identifier": "H000001", "person_id": "person:p1", "org_id": None},
            {"entity_kind": "organization", "source_system": "sam", "source_identifier": "UEI000000001", "person_id": None, "org_id": "org:o1"},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000000001", "person_id": None, "org_id": "org:o1"},
        ],
        "entity_labels": [
            {"entity_kind": "person", "entity_id": "person:p1"},
            {"entity_kind": "organization", "entity_id": "org:o1"},
        ],
        "entity_lifecycle_events": [
            {"entity_kind": "person", "event_kind": "rekinded", "entity_id": "person:p2", "related_entity_id": "org:o2"},
            {"entity_kind": "organization", "event_kind": "merged", "entity_id": "org:o2", "related_entity_id": "org:o1"},
            {"entity_kind": "person", "event_kind": "renamed", "entity_id": "person:p1", "related_entity_id": None},
        ],
        "entity_redirects": [
            {"entity_kind": "person", "reason": "rekinded", "superseded_id": "person:p2", "current_id": "org:o2"},
            {"entity_kind": "organization", "reason": "merged", "superseded_id": "org:o2", "current_id": "org:o1"},
        ],
        "entity_judgements": [
            # Valid positive (both sides indexed)
            {
                "entity_kind": "person", "judgement": "positive",
                "left_source_system": "bioguide", "left_source_identifier": "B000001",
                "right_source_system": "fec_candidate", "right_source_identifier": "H000001",
            },
            # Valid one-sided negative (right unindexed, left indexed)
            {
                "entity_kind": "person", "judgement": "negative",
                "left_source_system": "bioguide", "left_source_identifier": "B000001",
                "right_source_system": "icpsr", "right_source_identifier": "99999",
            },
            # Valid org mention resolution (org_mention on left, indexed org on right)
            {
                "entity_kind": "organization", "judgement": "positive",
                "left_source_system": "org_mention", "left_source_identifier": "fec:0123456789abcdef",
                "right_source_system": "sam", "right_source_identifier": "UEI000000001",
            },
            # Valid person mention resolution (indexed person on left, person_mention on right)
            {
                "entity_kind": "person", "judgement": "positive",
                "left_source_system": "bioguide", "left_source_identifier": "B000001",
                "right_source_system": "person_mention", "right_source_identifier": "ct:0123456789abcdef",
            },
        ],
    }


_GUARD_SCHEMAS: dict[str, pa.Schema] = {
    "people": pa.schema([("person_id", pa.string())]),
    "organizations": pa.schema([("org_id", pa.string())]),
    "entity_identifiers": pa.schema([
        ("entity_kind", pa.string()),
        ("source_system", pa.string()),
        ("source_identifier", pa.string()),
        ("person_id", pa.string()),
        ("org_id", pa.string()),
    ]),
    "entity_labels": pa.schema([("entity_kind", pa.string()), ("entity_id", pa.string())]),
    "entity_lifecycle_events": pa.schema([
        ("entity_kind", pa.string()),
        ("event_kind", pa.string()),
        ("entity_id", pa.string()),
        ("related_entity_id", pa.string()),
    ]),
    "entity_redirects": pa.schema([
        ("entity_kind", pa.string()),
        ("reason", pa.string()),
        ("superseded_id", pa.string()),
        ("current_id", pa.string()),
    ]),
    "entity_judgements": pa.schema([
        ("entity_kind", pa.string()),
        ("judgement", pa.string()),
        ("left_source_system", pa.string()),
        ("left_source_identifier", pa.string()),
        ("right_source_system", pa.string()),
        ("right_source_identifier", pa.string()),
    ]),
}


def _eval_identity_guard(tables: dict[str, list[dict[str, Any]]]) -> int:
    con = duckdb.connect()
    for name, schema in _GUARD_SCHEMAS.items():
        con.register(name, pa.Table.from_pylist(tables[name], schema=schema))
    return int(con.execute(_guard_identity_targets_sql()).fetchone()[0])


def test_guard_identity_targets_resolve_clean_and_odcs_synced() -> None:
    """Clean fixture yields 0 violations and datamap ODCS declaration matches guards.py verbatim."""
    assert _eval_identity_guard(_base_guard_tables()) == 0
    odcs = json.loads((DATAMAP_ROOT / "answers/answers.odcs.json").read_text(encoding="utf-8"))
    er_obj, = (obj for obj in odcs["schema"] if obj["id"] == "entity_resolution")
    odcs_rule, = (q for q in er_obj["quality"] if q["name"] == "guard:identity-targets-resolve")
    assert odcs_rule["query"] == _guard_identity_targets_sql()


@pytest.mark.parametrize(
    ("case_name", "table", "bad_row"),
    [
        ("identifier-missing-person", "entity_identifiers", {"entity_kind": "person", "source_system": "fjc", "source_identifier": "99", "person_id": "person:missing", "org_id": None}),
        ("identifier-missing-org", "entity_identifiers", {"entity_kind": "organization", "source_system": "ein", "source_identifier": "123456789", "person_id": None, "org_id": "org:missing"}),
        ("identifier-wrong-kind-person-to-org", "entity_identifiers", {"entity_kind": "person", "source_system": "fjc", "source_identifier": "99", "person_id": "org:o1", "org_id": None}),
        ("identifier-wrong-kind-org-to-person", "entity_identifiers", {"entity_kind": "organization", "source_system": "ein", "source_identifier": "123456789", "person_id": None, "org_id": "person:p1"}),
        ("identifier-null-target", "entity_identifiers", {"entity_kind": "person", "source_system": "fjc", "source_identifier": "99", "person_id": None, "org_id": None}),
        ("label-missing-person", "entity_labels", {"entity_kind": "person", "entity_id": "person:missing"}),
        ("label-missing-org", "entity_labels", {"entity_kind": "organization", "entity_id": "org:missing"}),
        ("label-wrong-kind-cross-ref", "entity_labels", {"entity_kind": "person", "entity_id": "org:o1"}),
        ("label-unknown-kind", "entity_labels", {"entity_kind": "bogus", "entity_id": "person:p1"}),
        ("event-dangling-entity", "entity_lifecycle_events", {"entity_kind": "organization", "event_kind": "renamed", "entity_id": "org:missing", "related_entity_id": None}),
        ("event-dangling-related", "entity_lifecycle_events", {"entity_kind": "organization", "event_kind": "merged", "entity_id": "org:o1", "related_entity_id": "org:missing"}),
        ("event-rekinded-wrong-target-kind", "entity_lifecycle_events", {"entity_kind": "person", "event_kind": "rekinded", "entity_id": "person:p1", "related_entity_id": "person:p2"}),
        ("redirect-dangling-superseded", "entity_redirects", {"entity_kind": "organization", "reason": "merged", "superseded_id": "org:missing", "current_id": "org:o1"}),
        ("redirect-dangling-current", "entity_redirects", {"entity_kind": "organization", "reason": "merged", "superseded_id": "org:o2", "current_id": "org:missing"}),
        ("redirect-rekinded-wrong-target-kind", "entity_redirects", {"entity_kind": "person", "reason": "rekinded", "superseded_id": "person:p1", "current_id": "person:p2"}),
        ("judgement-positive-missing-left", "entity_judgements", {"entity_kind": "person", "judgement": "positive", "left_source_system": "bioguide", "left_source_identifier": "MISSING", "right_source_system": "fec_candidate", "right_source_identifier": "H000001"}),
        ("judgement-positive-missing-right", "entity_judgements", {"entity_kind": "person", "judgement": "positive", "left_source_system": "bioguide", "left_source_identifier": "B000001", "right_source_system": "fec_candidate", "right_source_identifier": "MISSING"}),
        ("judgement-negative-both-missing", "entity_judgements", {"entity_kind": "person", "judgement": "negative", "left_source_system": "bonica_rid", "left_source_identifier": "MISSING1", "right_source_system": "icpsr", "right_source_identifier": "MISSING2"}),
        ("judgement-org-mention-on-person", "entity_judgements", {"entity_kind": "person", "judgement": "positive", "left_source_system": "bioguide", "left_source_identifier": "B000001", "right_source_system": "org_mention", "right_source_identifier": "fec:0123456789abcdef"}),
        ("judgement-person-mention-on-org", "entity_judgements", {"entity_kind": "organization", "judgement": "positive", "left_source_system": "person_mention", "left_source_identifier": "ct:0123456789abcdef", "right_source_system": "sam", "right_source_identifier": "UEI000000001"}),
        ("judgement-mention-with-unindexed-other-side", "entity_judgements", {"entity_kind": "organization", "judgement": "positive", "left_source_system": "org_mention", "left_source_identifier": "fec:0123456789abcdef", "right_source_system": "sam", "right_source_identifier": "MISSING_UEI"}),
        ("judgement-null-entity-kind-with-mention", "entity_judgements", {"entity_kind": None, "judgement": "positive", "left_source_system": "org_mention", "left_source_identifier": "fec:0123456789abcdef", "right_source_system": "sam", "right_source_identifier": "UEI000000001"}),
    ],
)
def test_guard_identity_targets_resolve_catches_every_invalid_target(
    case_name: str, table: str, bad_row: dict[str, Any]
) -> None:
    tables = _base_guard_tables()
    tables[table].append(bad_row)
    assert _eval_identity_guard(tables) == 1, case_name


# --- Selected certified catalog parity tests (skipped cleanly without local catalog) ---


def _certified_catalog_data_dir() -> Path:
    require_phase2_bundles()
    candidates: list[Path] = []
    env_dir = os.environ.get("SPICYENTITIES_CATALOG_DATA_DIR")
    if env_dir:
        candidates.append(Path(env_dir))
    candidates.append(REPO_ROOT.parent / "artifacts/spicyentities-cat-20261204/spicyentities-cat-data")
    bundles_root = Path(load_pins().key[0])
    if len(bundles_root.parents) >= 2:
        candidates.append(bundles_root.parents[1] / "spicyentities-cat-20261204/spicyentities-cat-data")
    for candidate in candidates:
        if (candidate / "tables/answers/organization-crosswalk.parquet").is_file() and (
            candidate / "tables/answers/entity-resolution.parquet"
        ).is_file():
            return candidate
    pytest.skip("requires local certified catalog data directory")


def _register_linked_views(con: duckdb.DuckDBPyConnection, data_dir: Path) -> None:
    linked = data_dir / "tables/linked"
    for sql_name, file_stem in (
        ("organizations", "organizations"),
        ("people", "people"),
        ("entity_identifiers", "entity-identifiers"),
        ("entity_relationships", "entity-relationships"),
        ("entity_redirects", "entity-redirects"),
        ("entity_lifecycle_events", "entity-lifecycle-events"),
        ("entity_labels", "entity-labels"),
        ("entity_judgements", "entity-judgements"),
    ):
        con.execute(f"CREATE VIEW {sql_name} AS SELECT * FROM read_parquet('{linked / f'{file_stem}.parquet'}')")


def test_certified_organization_crosswalk_zero_row_diff() -> None:
    """Rewritten organization_crosswalk.sql has 0 row diffs vs certified organization-crosswalk.parquet."""
    data_dir = _certified_catalog_data_dir()
    cert = data_dir / "tables/answers/organization-crosswalk.parquet"
    con = duckdb.connect()
    _register_linked_views(con, data_dir)
    con.read_parquet(data_dir / "tables/answers/projected-relationships.parquet").create_view("projected_relationships")
    con.execute(f"CREATE TEMP TABLE rewritten AS {_read_sql('organization_crosswalk.sql')}")
    con.execute(f"CREATE VIEW certified AS SELECT * FROM read_parquet('{cert}')")

    rewritten_cols = [c[0] for c in con.execute("DESCRIBE rewritten").fetchall()]
    certified_cols = [c[0] for c in con.execute("DESCRIBE certified").fetchall()]
    assert rewritten_cols == _EXPECTED_ORG_CROSSWALK_COLS
    assert rewritten_cols[19] == "regulations_gov_agency_codes"
    shared_cols = certified_cols if rewritten_cols[: len(certified_cols)] == certified_cols else rewritten_cols
    assert rewritten_cols[: len(shared_cols)] == shared_cols
    col_list = ", ".join(shared_cols)
    rewritten_count = con.execute("SELECT COUNT(*) FROM rewritten").fetchone()[0]
    certified_count = con.execute("SELECT COUNT(*) FROM certified").fetchone()[0]
    assert rewritten_count == certified_count
    assert con.execute(f"SELECT COUNT(*) FROM (SELECT {col_list} FROM rewritten EXCEPT ALL SELECT {col_list} FROM certified)").fetchone()[0] == 0
    assert con.execute(f"SELECT COUNT(*) FROM (SELECT {col_list} FROM certified EXCEPT ALL SELECT {col_list} FROM rewritten)").fetchone()[0] == 0


def test_certified_entity_resolution_zero_row_diff() -> None:
    """Rewritten entity_resolution.sql has 0 row diffs vs certified entity-resolution.parquet."""
    data_dir = _certified_catalog_data_dir()
    cert = data_dir / "tables/answers/entity-resolution.parquet"
    con = duckdb.connect()
    _register_linked_views(con, data_dir)
    linked = data_dir / "tables/linked"
    if (linked / "government-units.parquet").is_file():
        con.read_parquet(linked / "government-units.parquet").create_view("government_units")
        con.read_parquet(linked / "government-unit-events.parquet").create_view("government_unit_events")
    else:
        empty_unit_tables(con)
    con.execute(f"CREATE TEMP TABLE rewritten AS {_read_sql('entity_resolution.sql')}")
    con.execute(f"CREATE VIEW certified AS SELECT * FROM read_parquet('{cert}')")

    rewritten_cols = [c[0] for c in con.execute("DESCRIBE rewritten").fetchall()]
    certified_cols = [c[0] for c in con.execute("DESCRIBE certified").fetchall()]
    assert rewritten_cols == certified_cols
    rewritten_count = con.execute("SELECT COUNT(*) FROM rewritten").fetchone()[0]
    certified_count = con.execute("SELECT COUNT(*) FROM certified").fetchone()[0]
    assert rewritten_count == certified_count
    non_aud = ", ".join(c for c in certified_cols if c != "audience")
    assert con.execute(f"SELECT COUNT(*) FROM (SELECT {non_aud} FROM rewritten EXCEPT ALL SELECT {non_aud} FROM certified)").fetchone()[0] == 0
    assert con.execute(f"SELECT COUNT(*) FROM (SELECT {non_aud} FROM certified EXCEPT ALL SELECT {non_aud} FROM rewritten)").fetchone()[0] == 0
    # Any audience diff vs an older pre-v68 certified catalog must be strictly a redirected internal spine row
    # that pre-v68 mistakenly elevated to publishable and v68 corrected to internal_evidence_only.
    unexpected_aud_diffs = con.execute("""
        WITH spine AS (
            SELECT person_id AS entity_id, audience FROM people
            UNION ALL SELECT org_id AS entity_id, audience FROM organizations
            UNION ALL SELECT gov_unit_id AS entity_id, audience FROM government_units
        )
        SELECT COUNT(*)
        FROM rewritten AS r
        JOIN certified AS c ON c.entity_id = r.entity_id AND c.entity_kind = r.entity_kind
        LEFT JOIN spine AS s ON s.entity_id = r.entity_id
        WHERE r.audience IS DISTINCT FROM c.audience
          AND NOT (
              c.audience = 'publishable'
              AND r.audience = 'internal_evidence_only'
              AND COALESCE(s.audience, '') <> 'publishable'
          )
    """).fetchone()[0]
    assert unexpected_aud_diffs == 0


def test_certified_guard_identity_targets_resolve_zero_violations() -> None:
    """Rewritten guard:identity-targets-resolve reports 0 violations on certified linked tables."""
    data_dir = _certified_catalog_data_dir()
    con = duckdb.connect()
    _register_linked_views(con, data_dir)
    assert con.execute(_guard_identity_targets_sql()).fetchone()[0] == 0
