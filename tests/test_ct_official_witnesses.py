"""Unit and live-bundle verification tests for Stream 3C (`ct_official_witnesses.py`, ss-uwj0)."""

from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from refspec.spicyentities import KeyErrorDiagnostic

from spicyentities.acquisitions.ct_official_witnesses import (
    ACTOR,
    AUDIT_CT_BIO_N,
    AUDIT_CT_BIO_N_H,
    AUDIT_CT_BIO_SUCCESSES,
    AUDIT_CT_FJC_N,
    AUDIT_CT_FJC_N_H,
    AUDIT_CT_FJC_SUCCESSES,
    AUDIT_CT_NOM_N,
    AUDIT_CT_NOM_N_H,
    AUDIT_CT_NOM_SUCCESSES,
    AUDIT_FILENAMES,
    CT_OFFICIALS_PIN_KEYS,
    GRADE_CT_BIO,
    GRADE_CT_FJC,
    GRADE_CT_NOM,
    INTERNAL_AUDIENCE,
    METHOD_CT_BIO,
    METHOD_CT_FJC,
    METHOD_CT_NOM,
    NOM_ORG_SLUG_ALIASES,
    PUBLIC_AUDIENCE,
    STRATUM_CT_BIO,
    STRATUM_CT_FJC,
    STRATUM_CT_NOM,
    SYSTEM_BIOGUIDE,
    SYSTEM_FJC,
    SYSTEM_NOMINATION,
    SYSTEM_WITNESS,
    CatalogReference,
    FjcTarget,
    audit_registry_entries,
    build_ct_official_witnesses_bundle,
    build_ct_official_witnesses_landing,
    dedupe_and_cluster_nominations,
    draw_blind_audit_samples,
    has_military_rank,
    is_federal_judicial_cue,
    load_ct_official_witnesses_bundle,
    parse_civilian_nomination_description,
    validate_witness_key,
)
from spicyentities.acquisitions.manifest import BUNDLES_ROOT_ENV, sha256_file


def _write_parquet(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        cols = {f.name: pa.array([r.get(f.name) for r in rows], type=f.type) for f in schema}
        tbl = pa.table(cols, schema=schema)
    else:
        tbl = pa.table([pa.array([], type=f.type) for f in schema], schema=schema)
    pq.write_table(tbl, path)


_WITNESSES_SCHEMA = pa.schema([
    pa.field("witness_key", pa.string()),
    pa.field("occasion", pa.string()),
    pa.field("event_id", pa.int64()),
    pa.field("package_id", pa.string()),
    pa.field("name", pa.string()),
    pa.field("rank", pa.string()),
    pa.field("position", pa.string()),
    pa.field("organization", pa.string()),
    pa.field("witness_type", pa.string()),
    pa.field("bioguide_id", pa.string()),
    pa.field("superseded_by", pa.string()),
    pa.field("matched_bioguide_id", pa.string()),
    pa.field("match_basis", pa.string()),
    pa.field("person_key", pa.string()),
    pa.field("last_listed_on", pa.date32()),
])

_PEOPLE_SCHEMA = pa.schema([
    pa.field("person_key", pa.string()),
    pa.field("name", pa.string()),
    pa.field("first_seen_date", pa.date32()),
    pa.field("last_seen_date", pa.date32()),
])

_MEETINGS_SCHEMA = pa.schema([
    pa.field("event_id", pa.int64()),
    pa.field("meeting_date", pa.date32()),
    pa.field("congress", pa.int16()),
])

_WIT_ORGS_SCHEMA = pa.schema([
    pa.field("witness_key", pa.string()),
    pa.field("field", pa.string()),
    pa.field("org_id", pa.string()),
])

_ORGS_SCHEMA = pa.schema([
    pa.field("org_id", pa.string()),
    pa.field("display_name", pa.string()),
    pa.field("kind", pa.string()),
])

_ORG_IDS_SCHEMA = pa.schema([
    pa.field("org_id", pa.string()),
    pa.field("scheme", pa.string()),
    pa.field("value", pa.string()),
])

_NOMINATIONS_SCHEMA = pa.schema([
    pa.field("nomination_id", pa.string()),
    pa.field("congress", pa.string()),
    pa.field("number", pa.string()),
    pa.field("part_number", pa.string()),
    pa.field("description", pa.string()),
    pa.field("organization", pa.string()),
    pa.field("received_date", pa.string()),
    pa.field("is_civilian", pa.bool_()),
    pa.field("is_military", pa.bool_()),
    pa.field("update_date", pa.string()),
    pa.field("detail_update_date", pa.string()),
    pa.field("list_update_date", pa.string()),
    pa.field("source_revision_sha256", pa.string()),
])


def _synthetic_catalog_ref() -> CatalogReference:
    return CatalogReference(
        active_publishable_bioguides={
            "S000148": ("person:bio-schumer", "Charles E. Schumer"),
            "N000002": ("person:bio-nadler", "Jerrold Nadler"),
        },
        active_fjc_judges=[
            FjcTarget(
                fjc_nid="1393281",
                person_id="person:fjc-kagan",
                canonical_name="Elena Kagan",
                birth_year=1960,
                death_year=None,
                audience=PUBLIC_AUDIENCE,
            ),
            FjcTarget(
                fjc_nid="1378391",
                person_id="person:fjc-old-brown",
                canonical_name="John Robert Brown",
                birth_year=1909,
                death_year=1993,
                audience=PUBLIC_AUDIENCE,
            ),
            # Ambiguous pair sharing first/last and overlapping era: must abstain!
            FjcTarget(
                fjc_nid="9000001",
                person_id="person:fjc-ambig-1",
                canonical_name="Robert Miller",
                birth_year=1955,
                death_year=None,
                audience=PUBLIC_AUDIENCE,
            ),
            FjcTarget(
                fjc_nid="9000002",
                person_id="person:fjc-ambig-2",
                canonical_name="Robert Miller",
                birth_year=1960,
                death_year=None,
                audience=PUBLIC_AUDIENCE,
            ),
            # Bioguide-anchored former Member of Congress who became an FJC judge
            FjcTarget(
                fjc_nid="1388001",
                person_id="person:bio-judge-anchored",
                canonical_name="Abner J. Mikva",
                birth_year=1926,
                death_year=2016,
                audience=PUBLIC_AUDIENCE,
            ),
        ],
        existing_witness_keys=frozenset({"0000000000000091"}),
        held_quarantine_witness_keys=frozenset({"0000000000000092"}),
        fr_agency_to_se_org={
            "268": "org:doj",
            "166": "org:fbi",
            "145": "org:epa",
            "134": "org:dod",
        },
        wikidata_to_se_org={},
        se_org_parent={
            "org:fbi": "org:doj",
        },
        se_org_name={
            "org:doj": "Justice Department",
            "org:fbi": "Federal Bureau of Investigation",
            "org:epa": "Environmental Protection Agency",
            "org:dod": "Defense Department",
        },
        se_org_kind={
            "org:doj": "federal_agency",
            "org:fbi": "federal_agency",
            "org:epa": "federal_agency",
            "org:dod": "federal_agency",
        },
        se_org_slug_to_id={
            "justice-department": "org:doj",
            "federal-bureau-of-investigation": "org:fbi",
            "environmental-protection-agency": "org:epa",
            "defense-department": "org:dod",
        },
        se_org_name_variants={
            "justice department": {"org:doj"},
            "department of justice": {"org:doj"},
            "federal bureau of investigation": {"org:fbi"},
            "environmental protection agency": {"org:epa"},
            "defense department": {"org:dod"},
            "department of defense": {"org:dod"},
        },
    )


# --- Pure unit tests: grammar, rank filter, judicial cues, nomination parsing & clustering --------


def test_validate_witness_key_strict_grammar() -> None:
    assert validate_witness_key("a1b2c3d4e5f60718") == "a1b2c3d4e5f60718"
    for bad in ("A1B2C3D4E5F60718", "short", "zzzzzzzzzzzzzzzz", "person:a1b2c3d4e5f60718", ""):
        with pytest.raises(KeyErrorDiagnostic):
            validate_witness_key(bad)


def test_has_military_rank_blocks_officers_but_protects_given_name_major() -> None:
    assert has_military_rank("General", "Mark Milley")
    assert has_military_rank("Lt. Gen.", "Scott Berrier")
    assert has_military_rank(None, "Master Chief Jason Vanderhaden")
    assert has_military_rank(None, "LTG. Ronald J. Place")
    assert has_military_rank(None, "Rdml. Robert P. Hayes")
    assert has_military_rank(None, "Col Lorry M. Fenner")
    assert has_military_rank(None, "Major General John Peabody")
    assert has_military_rank(None, "Major John Smith")
    # Given name "Major" (civilian SBA official Major Clark / Major Clark, III) is NOT a military rank.
    assert not has_military_rank(None, "Major Clark")
    assert not has_military_rank(None, "Major Clark, III")
    assert not has_military_rank(None, "Elena Kagan")


def test_federal_judicial_cue_excludes_doj_and_state_courts() -> None:
    assert is_federal_judicial_cue("judicial", "Associate Justice", "Supreme Court of the United States")[0]
    assert is_federal_judicial_cue(None, "to be United States District Judge for the Southern District of Florida", None)[0]
    assert is_federal_judicial_cue("government", "Director", "Administrative Office of the United States Courts")[0]
    assert is_federal_judicial_cue("government", "Chair, Budget Committee", "Judicial Conference")[0]
    # Must NOT match bare "Department of Justice" or "Safety and Justice Program".
    assert not is_federal_judicial_cue("government", "Assistant Director", "Federal Bureau of Investigation, U.S. Department of Justice")[0]
    assert not is_federal_judicial_cue("research_or_university", "Director, RAND Safety and Justice Program", "RAND")[0]
    # Must NOT match state / local / immigration courts (including `<State> Supreme Court` per P1-2).
    assert not is_federal_judicial_cue("judicial", "Chief Justice", "Supreme Court of Texas")[0]
    assert not is_federal_judicial_cue("judicial", "Judge", "Missouri Supreme Court, Jefferson City, Missouri")[0]
    assert not is_federal_judicial_cue(None, "Chief Justice", "California Supreme Court")[0]
    assert not is_federal_judicial_cue(None, "Judge", "California Superior Court, San Francisco")[0]
    assert not is_federal_judicial_cue(None, "President Judge", "Court of Common Pleas of Philadelphia County")[0]
    assert not is_federal_judicial_cue("government", "Immigration Judge", "Executive Office for Immigration Review")[0]
    # Must STILL match SCOTUS with leading "The" or "United States".
    assert is_federal_judicial_cue("judicial", "Retired Associate Justice", "The Supreme Court of the United States, Washington, DC")[0]
    assert is_federal_judicial_cue("judicial", "Chief Justice", "United States Supreme Court")[0]


def test_parse_and_cluster_nominations_earliest_anchor_and_split_homonyms() -> None:
    rows = [
        # Duplicate snapshot of 112-pn-859 (older revision should be dropped)
        {
            "nomination_id": "112-pn-859", "congress": "112", "number": "859", "part_number": "00",
            "description": "Michael E. Horowitz, of Maryland, to be Inspector General, Department of Justice.",
            "organization": "Department of Justice", "received_date": "2011-07-29",
            "is_civilian": True, "is_military": False,
            "update_date": "2011-07-29", "detail_update_date": "2011-07-29", "list_update_date": "2011-07-29",
            "source_revision_sha256": "aaa",
        },
        {
            "nomination_id": "112-pn-859", "congress": "112", "number": "859", "part_number": "00",
            "description": "Michael E. Horowitz, of Maryland, to be Inspector General, Department of Justice, vice Glenn A. Fine.",
            "organization": "Department of Justice", "received_date": "2011-07-29",
            "is_civilian": True, "is_military": False,
            "update_date": "2012-03-29", "detail_update_date": "2012-03-29", "list_update_date": "2012-03-29",
            "source_revision_sha256": "bbb",
        },
        # Earlier nomination for same person (same state MD -> merges, anchor becomes 108-pn-222)
        {
            "nomination_id": "108-pn-222", "congress": "108", "number": "222", "part_number": "00",
            "description": "Michael E. Horowitz, of Maryland, to be a Member of the U.S. Sentencing Commission.",
            "organization": "United States Sentencing Commission", "received_date": "2003-01-16",
            "is_civilian": True, "is_military": False,
            "update_date": "2003-01-16", "detail_update_date": "2003-01-16", "list_update_date": "2003-01-16",
            "source_revision_sha256": "ccc",
        },
        # Two different Mark Greens (WI @ State vs OK @ DOJ -> MUST stay split!)
        {
            "nomination_id": "110-pn-500", "congress": "110", "number": "500", "part_number": "00",
            "description": "Mark Green, of Wisconsin, to be Ambassador to Tanzania.",
            "organization": "Department of State", "received_date": "2007-06-01",
            "is_civilian": True, "is_military": False,
            "update_date": "2007-06-01", "detail_update_date": "2007-06-01", "list_update_date": "2007-06-01",
            "source_revision_sha256": "ddd",
        },
        {
            "nomination_id": "111-pn-900", "congress": "111", "number": "900", "part_number": "00",
            "description": "Mark F. Green, of Oklahoma, to be United States Attorney for the Eastern District of Oklahoma.",
            "organization": "Department of Justice", "received_date": "2009-09-01",
            "is_civilian": True, "is_military": False,
            "update_date": "2009-09-01", "detail_update_date": "2009-09-01", "list_update_date": "2009-09-01",
            "source_revision_sha256": "eee",
        },
        # Bulk list & military rows (must be excluded)
        {
            "nomination_id": "108-pn-270", "congress": "108", "number": "270", "part_number": "00",
            "description": "The following-named Career Members of the Senior Foreign Service...",
            "organization": "Department of Agriculture", "received_date": "2003-02-01",
            "is_civilian": True, "is_military": False,
            "update_date": "2003-02-01", "detail_update_date": "2003-02-01", "list_update_date": "2003-02-01",
            "source_revision_sha256": "fff",
        },
        {
            "nomination_id": "118-pn-10", "congress": "118", "number": "10", "part_number": "00",
            "description": "John Q. Officer, to be Colonel in the Air Force.",
            "organization": "Air Force", "received_date": "2023-01-10",
            "is_civilian": False, "is_military": True,
            "update_date": "2023-01-10", "detail_update_date": "2023-01-10", "list_update_date": "2023-01-10",
            "source_revision_sha256": "ggg",
        },
        # Non-state qualifier & USAF (Ret.) suffix
        {
            "nomination_id": "109-pn-1836", "congress": "109", "number": "1836", "part_number": "00",
            "description": "Major General Todd I. Stewart, USAF, (Ret.), of Ohio, to be a Member of the National Security Education Board.",
            "organization": "Department of Defense", "received_date": "2006-07-01",
            "is_civilian": True, "is_military": False,
            "update_date": "2006-07-01", "detail_update_date": "2006-07-01", "list_update_date": "2006-07-01",
            "source_revision_sha256": "hhh",
        },
    ]
    tbl = pa.table(
        {f.name: pa.array([r[f.name] for r in rows], type=f.type) for f in _NOMINATIONS_SCHEMA},
        schema=_NOMINATIONS_SCHEMA,
    )
    clusters, stats = dedupe_and_cluster_nominations(tbl, org_resolver=lambda o: f"org:{o}" if o else None)
    assert stats["nominations:deduped_rows"] == 7
    assert stats["nominations:civilian_single_named"] == 5
    assert stats["nominations:nominee_clusters"] == 4

    by_anchor = {c.anchor_nomination_id: c for c in clusters}
    assert "108-pn-222" in by_anchor
    assert by_anchor["108-pn-222"].nomination_ids == ("108-pn-222", "112-pn-859")
    assert "110-pn-500" in by_anchor and "111-pn-900" in by_anchor  # homonyms stayed split!
    assert by_anchor["109-pn-1836"].canonical_name == "Todd I. Stewart"

    assert parse_civilian_nomination_description("The following named officers...") is None


# --- End-to-end synthetic bundle builder & Integrator 3 landing tests -----------------------------


def _write_synthetic_raw(raw_dir: Path, *, inject_person_key_collision: bool = False) -> None:
    _write_parquet(
        raw_dir / "meetings.parquet",
        [
            {"event_id": 1001, "meeting_date": dt.date(2016, 5, 10), "congress": 114},
            {"event_id": 1002, "meeting_date": dt.date(2020, 6, 15), "congress": 116},
            {"event_id": 1003, "meeting_date": dt.date(2005, 3, 20), "congress": 109},
            {"event_id": 1004, "meeting_date": dt.date(2035, 3, 20), "congress": 124},
        ],
        _MEETINGS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "people.parquet",
        [
            {"person_key": "aaaaaaaaaaaaaaaa", "name": "Charles E. Schumer", "first_seen_date": dt.date(2016, 5, 10), "last_seen_date": dt.date(2016, 5, 10)},
            {"person_key": "bbbbbbbbbbbbbbbb", "name": "Elena Kagan", "first_seen_date": dt.date(2020, 6, 15), "last_seen_date": dt.date(2020, 6, 15)},
            {"person_key": "cccccccccccccccc", "name": "Michael E. Horowitz", "first_seen_date": dt.date(2016, 5, 10), "last_seen_date": dt.date(2016, 5, 10)},
            {"person_key": "dddddddddddddddd", "name": "Robert S. Mueller III", "first_seen_date": dt.date(2016, 5, 10), "last_seen_date": dt.date(2016, 5, 10)},
            {"person_key": "eeeeeeeeeeeeeeee", "name": "Abner J. Mikva", "first_seen_date": dt.date(2005, 3, 20), "last_seen_date": dt.date(2005, 3, 20)},
            {"person_key": "ffffffffffffffff", "name": "Private Citizen", "first_seen_date": dt.date(2016, 5, 10), "last_seen_date": dt.date(2016, 5, 10)},
        ],
        _PEOPLE_SCHEMA,
    )
    _write_parquet(
        raw_dir / "organizations.parquet",
        [
            {"org_id": "ct-doj", "display_name": "Department of Justice", "kind": "government"},
            {"org_id": "ct-fbi", "display_name": "Federal Bureau of Investigation", "kind": "government"},
            {"org_id": "ct-epa", "display_name": "Environmental Protection Agency", "kind": "government"},
            {"org_id": "ct-scotus", "display_name": "Supreme Court of the United States", "kind": "judicial"},
            {"org_id": "ct-corp", "display_name": "Acme Corp", "kind": "corporation"},
            {"org_id": "ct-local", "display_name": "City of Springfield", "kind": "state_local_government"},
        ],
        _ORGS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "organization_ids.parquet",
        [
            {"org_id": "ct-doj", "scheme": "fr_agency", "value": "268"},
            {"org_id": "ct-fbi", "scheme": "fr_agency", "value": "166"},
            {"org_id": "ct-epa", "scheme": "fr_agency", "value": "145"},
        ],
        _ORG_IDS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "nominations.parquet",
        [
            {
                "nomination_id": "108-pn-222", "congress": "108", "number": "222", "part_number": "00",
                "description": "Michael E. Horowitz, of Maryland, to be a Member of the U.S. Sentencing Commission.",
                "organization": "United States Sentencing Commission", "received_date": "2003-01-16",
                "is_civilian": True, "is_military": False,
                "update_date": "2003-01-16", "detail_update_date": "2003-01-16", "list_update_date": "2003-01-16",
                "source_revision_sha256": "s1",
            },
            {
                "nomination_id": "112-pn-859", "congress": "112", "number": "859", "part_number": "00",
                "description": "Michael E. Horowitz, of Maryland, to be Inspector General, Department of Justice.",
                "organization": "Department of Justice", "received_date": "2011-07-29",
                "is_civilian": True, "is_military": False,
                "update_date": "2012-03-29", "detail_update_date": "2012-03-29", "list_update_date": "2012-03-29",
                "source_revision_sha256": "s2",
            },
            {
                "nomination_id": "112-pn-847", "congress": "112", "number": "847", "part_number": "00",
                "description": "Robert S. Mueller, III, of California, to be Director of the Federal Bureau of Investigation.",
                "organization": "Department of Justice", "received_date": "2011-07-20",
                "is_civilian": True, "is_military": False,
                "update_date": "2011-07-20", "detail_update_date": "2011-07-20", "list_update_date": "2011-07-20",
                "source_revision_sha256": "s3",
            },
            # Two distinct ambiguous "Jane Doe" nominees at EPA
            {
                "nomination_id": "114-pn-101", "congress": "114", "number": "101", "part_number": "00",
                "description": "Jane A. Doe, of Ohio, to be Assistant Administrator of the Environmental Protection Agency.",
                "organization": "Environmental Protection Agency", "received_date": "2015-02-01",
                "is_civilian": True, "is_military": False,
                "update_date": "2015-02-01", "detail_update_date": "2015-02-01", "list_update_date": "2015-02-01",
                "source_revision_sha256": "s4",
            },
            {
                "nomination_id": "114-pn-102", "congress": "114", "number": "102", "part_number": "00",
                "description": "Jane B. Doe, of Texas, to be Assistant Administrator of the Environmental Protection Agency.",
                "organization": "Environmental Protection Agency", "received_date": "2015-03-01",
                "is_civilian": True, "is_military": False,
                "update_date": "2015-03-01", "detail_update_date": "2015-03-01", "list_update_date": "2015-03-01",
                "source_revision_sha256": "s5",
            },
        ],
        _NOMINATIONS_SCHEMA,
    )

    witnesses = [
        # 1. Valid 3C:ct_bio match
        {
            "witness_key": "0000000000000001", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Chuck Schumer", "rank": None, "position": "U.S. Senator", "organization": None,
            "witness_type": "member_appearance", "bioguide_id": "S000148", "superseded_by": None,
            "matched_bioguide_id": "S000148", "match_basis": "publisher_id", "person_key": "aaaaaaaaaaaaaaaa",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # 2. Valid 3C:ct_fjc match (SCOTUS Justice)
        {
            "witness_key": "0000000000000002", "occasion": "meeting:1002", "event_id": 1002, "package_id": None,
            "name": "Elena Kagan", "rank": None, "position": "Associate Justice", "organization": "Supreme Court of the United States",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "bbbbbbbbbbbbbbbb",
            "last_listed_on": dt.date(2020, 6, 15),
        },
        # 3. Valid 3C:ct_fjc match to bioguide-anchored judge (Abner J. Mikva, 2005, age 79)
        {
            "witness_key": "0000000000000003", "occasion": "meeting:1003", "event_id": 1003, "package_id": None,
            "name": "Abner J. Mikva", "rank": None, "position": "Former Chief Judge, U.S. Court of Appeals for the D.C. Circuit",
            "organization": None, "witness_type": None, "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "eeeeeeeeeeeeeeee",
            "last_listed_on": dt.date(2005, 3, 20),
        },
        # 4. Valid 3C:ct_nom exact org match (Michael E. Horowitz -> anchor 108-pn-222, matched 112-pn-859)
        {
            "witness_key": "0000000000000004", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Michael E. Horowitz", "rank": None, "position": "Inspector General", "organization": "Department of Justice",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "cccccccccccccccc",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # 5. Valid 3C:ct_nom parent-child sub-agency match (FBI -> parent DOJ, Robert S. Mueller III)
        {
            "witness_key": "0000000000000005", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Robert S. Mueller III", "rank": None, "position": "Director", "organization": "Federal Bureau of Investigation",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "dddddddddddddddd",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # --- EXCLUSION CASES (MUST ALL BE REJECTED!) ---
        # E1. Superseded witness
        {
            "witness_key": "0000000000000010", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Chuck Schumer", "rank": None, "position": "U.S. Senator", "organization": None,
            "witness_type": "member_appearance", "bioguide_id": "S000148", "superseded_by": "0000000000000001",
            "matched_bioguide_id": "S000148", "match_basis": "publisher_id", "person_key": "aaaaaaaaaaaaaaaa",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E2. Non-testifying record_material & statement_for_record
        {
            "witness_key": "0000000000000011", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Chuck Schumer", "rank": None, "position": None, "organization": None,
            "witness_type": "record_material", "bioguide_id": "S000148", "superseded_by": None,
            "matched_bioguide_id": "S000148", "match_basis": "publisher_id", "person_key": None,
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E3. member_statement with person_key IS NULL
        {
            "witness_key": "0000000000000012", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Jerrold Nadler", "rank": None, "position": "Representative", "organization": None,
            "witness_type": "member_statement", "bioguide_id": "N000002", "superseded_by": None,
            "matched_bioguide_id": "N000002", "match_basis": "name_state", "person_key": None,
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E4. Military rank column & leading military rank prefix
        {
            "witness_key": "0000000000000013", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Michael E. Horowitz", "rank": "General", "position": "Commander", "organization": "Department of Justice",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "cccccccccccccccc",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        {
            "witness_key": "0000000000000014", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "LTG. Michael E. Horowitz", "rank": None, "position": "Commander", "organization": "Department of Justice",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "cccccccccccccccc",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E5. Private corporation & state/local org (even with matching nominee name!)
        {
            "witness_key": "0000000000000015", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Michael E. Horowitz", "rank": None, "position": "CEO", "organization": "Acme Corp",
            "witness_type": "Non-Governmental", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        {
            "witness_key": "0000000000000016", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Michael E. Horowitz", "rank": None, "position": "Mayor", "organization": "City of Springfield",
            "witness_type": "Government - Local", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E6. Already in seed-v32 (0000000000000091) & still-held wit-quarantine (0000000000000092)
        {
            "witness_key": "0000000000000091", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Chuck Schumer", "rank": None, "position": "U.S. Senator", "organization": None,
            "witness_type": "member_appearance", "bioguide_id": "S000148", "superseded_by": None,
            "matched_bioguide_id": "S000148", "match_basis": "publisher_id", "person_key": "aaaaaaaaaaaaaaaa",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        {
            "witness_key": "0000000000000092", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Michael E. Horowitz", "rank": None, "position": "Inspector General", "organization": "Department of Justice",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "cccccccccccccccc",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E7. Dead 1909 FJC judge colliding by name in 2020 (must reject via age/death window!)
        {
            "witness_key": "0000000000000017", "occasion": "meeting:1002", "event_id": 1002, "package_id": None,
            "name": "John Brown", "rank": None, "position": "U.S. District Judge", "organization": "U.S. District Court",
            "witness_type": None, "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2020, 6, 15),
        },
        # E8. Ambiguous 2-candidate FJC judge (Robert Miller -> must abstain!)
        {
            "witness_key": "0000000000000018", "occasion": "meeting:1002", "event_id": 1002, "package_id": None,
            "name": "Robert Miller", "rank": None, "position": "U.S. District Judge", "organization": "U.S. District Court",
            "witness_type": None, "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2020, 6, 15),
        },
        # E9. Uncorroborated name-only nominee match (different agency EPA vs DOJ -> must abstain!)
        {
            "witness_key": "0000000000000019", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Michael E. Horowitz", "rank": None, "position": "Official", "organization": "EPA",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E10. Out-of-window nominee match (2035 - 2011 = +24y > +15y -> must abstain!)
        {
            "witness_key": "0000000000000020", "occasion": "meeting:1004", "event_id": 1004, "package_id": None,
            "name": "Michael E. Horowitz", "rank": None, "position": "Inspector General", "organization": "Department of Justice",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "cccccccccccccccc",
            "last_listed_on": dt.date(2035, 3, 20),
        },
        # E11. Ambiguous 2-cluster nominee match (Jane Doe at EPA -> must abstain!)
        {
            "witness_key": "0000000000000021", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Jane Doe", "rank": None, "position": "Assistant Administrator", "organization": "EPA",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E12. Middle name conflict (Michael X. Horowitz vs Michael E. Horowitz -> must abstain!)
        {
            "witness_key": "0000000000000022", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Michael X. Horowitz", "rank": None, "position": "Official", "organization": "Department of Justice",
            "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2016, 5, 10),
        },
        # E13. Non-person report title
        {
            "witness_key": "0000000000000023", "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Committee on Ways and Means Report", "rank": None, "position": None, "organization": None,
            "witness_type": None, "bioguide_id": None, "superseded_by": None,
            "matched_bioguide_id": None, "match_basis": None, "person_key": "ffffffffffffffff",
            "last_listed_on": dt.date(2016, 5, 10),
        },
    ]

    if inject_person_key_collision:
        witnesses.append({
            "witness_key": "aaaaaaaaaaaaaaaa",  # Collides with CT person_key!
            "occasion": "meeting:1001", "event_id": 1001, "package_id": None,
            "name": "Chuck Schumer", "rank": None, "position": "U.S. Senator", "organization": None,
            "witness_type": "member_appearance", "bioguide_id": "S000148", "superseded_by": None,
            "matched_bioguide_id": "S000148", "match_basis": "publisher_id", "person_key": "aaaaaaaaaaaaaaaa",
            "last_listed_on": dt.date(2016, 5, 10),
        })

    _write_parquet(raw_dir / "witnesses.parquet", witnesses, _WITNESSES_SCHEMA)
    _write_parquet(
        raw_dir / "witness_organizations.parquet",
        [
            {"witness_key": "0000000000000002", "field": "organization", "org_id": "ct-scotus"},
            {"witness_key": "0000000000000004", "field": "organization", "org_id": "ct-doj"},
            {"witness_key": "0000000000000005", "field": "organization", "org_id": "ct-fbi"},
            {"witness_key": "0000000000000013", "field": "organization", "org_id": "ct-doj"},
            {"witness_key": "0000000000000014", "field": "organization", "org_id": "ct-doj"},
            {"witness_key": "0000000000000015", "field": "organization", "org_id": "ct-corp"},
            {"witness_key": "0000000000000016", "field": "organization", "org_id": "ct-local"},
            {"witness_key": "0000000000000092", "field": "organization", "org_id": "ct-doj"},
            {"witness_key": "0000000000000019", "field": "organization", "org_id": "ct-epa"},
            {"witness_key": "0000000000000020", "field": "organization", "org_id": "ct-doj"},
            {"witness_key": "0000000000000021", "field": "organization", "org_id": "ct-epa"},
            {"witness_key": "0000000000000022", "field": "organization", "org_id": "ct-doj"},
        ],
        _WIT_ORGS_SCHEMA,
    )


def test_synthetic_end_to_end_bundle_filtering_and_landing(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out"
    receipts_path = tmp_path / "RECEIPTS.json"
    _write_synthetic_raw(raw_dir)

    summary = build_ct_official_witnesses_bundle(
        raw_dir,
        out_dir,
        catalog_ref=_synthetic_catalog_ref(),
        receipts_path=receipts_path,
        verify_pins=False,
    )
    counts = summary["counts"]
    assert counts["3C:ct_bio:matched"] == 1
    assert counts["3C:ct_fjc:matched"] == 2
    assert counts["3C:ct_nom:matched"] == 2
    assert counts["3C:total_links"] == 5
    assert counts["3C:new_ledger_ids"] == 0
    assert counts["witnesses:excluded_superseded"] == 1
    assert counts["witnesses:excluded_non_testifying"] == 1
    assert counts["witnesses:excluded_member_statement_null_pk"] == 1
    assert counts["witnesses:excluded_military_rank"] == 2
    assert counts["witnesses:excluded_non_federal_org"] == 2
    assert counts["witnesses:excluded_existing_v32"] == 1
    assert counts["witnesses:excluded_quarantine_held"] == 1
    assert counts["3C:ct_fjc:abstained_ambiguous"] == 1
    assert counts["3C:ct_nom:abstained_ambiguous"] == 1
    assert counts["3C:ct_nom:abstained_uncorroborated_org"] == 1

    bundle = load_ct_official_witnesses_bundle(tmp_path, verify_receipts=True)
    assert bundle is not None
    assert bundle.ct_bio_links["witness_key"].to_pylist() == ["0000000000000001"]
    assert bundle.ct_fjc_links["witness_key"].to_pylist() == ["0000000000000002", "0000000000000003"]
    assert bundle.ct_nom_links["witness_key"].to_pylist() == ["0000000000000004", "0000000000000005"]

    nom_rows = {r["witness_key"]: r for r in bundle.ct_nom_links.to_pylist()}
    assert nom_rows["0000000000000004"]["target_identifier"] == "108-pn-222"
    assert nom_rows["0000000000000004"]["matched_nomination_id"] == "112-pn-859"
    assert nom_rows["0000000000000004"]["org_match_kind"] == "exact"
    assert nom_rows["0000000000000005"]["target_identifier"] == "112-pn-847"
    assert nom_rows["0000000000000005"]["org_match_kind"] == "parent_child"

    # Landing API checks: +0 new ledger IDs, canonical pair ordering, audience inheritance, L1 claims.
    landing = build_ct_official_witnesses_landing(
        bundle,
        existing_targets={
            (SYSTEM_BIOGUIDE, "S000148"),
            (SYSTEM_FJC, "1393281"),
            (SYSTEM_FJC, "1388001"),
            (SYSTEM_NOMINATION, "108-pn-222"),
            (SYSTEM_NOMINATION, "112-pn-847"),
        },
        target_audience_by_key={
            (SYSTEM_BIOGUIDE, "S000148"): PUBLIC_AUDIENCE,
            (SYSTEM_FJC, "1393281"): PUBLIC_AUDIENCE,
            (SYSTEM_FJC, "1388001"): INTERNAL_AUDIENCE,  # verify audience inheritance!
            (SYSTEM_NOMINATION, "108-pn-222"): PUBLIC_AUDIENCE,
            # Omit 112-pn-847 intentionally to prove fail-closed INTERNAL_AUDIENCE fallback.
        },
    )
    assert landing.new_person_specs == ()
    assert landing.stats["total:new_ledger_ids"] == 0
    assert len(landing.ct_identifiers) == 5
    assert len(landing.ct_judgements) == 5
    assert len(landing.claims) == 5

    # Verify target_system/target_identifier never assumes ledger anchor & canonical left <= right.
    by_wk_id = {row["source_identifier"]: row for row in landing.ct_identifiers}
    assert by_wk_id["0000000000000003"]["target_system"] == SYSTEM_FJC
    assert by_wk_id["0000000000000003"]["target_identifier"] == "1388001"

    judgements_by_wk = {}
    for j in landing.ct_judgements:
        assert j["left"] <= j["right"]
        assert j["actor"] == ACTOR
        assert j["judgement"] == "positive"
        wk = j["left"][1] if j["left"][0] == SYSTEM_WITNESS else j["right"][1]
        judgements_by_wk[wk] = j

    assert judgements_by_wk["0000000000000001"]["left"] == (SYSTEM_BIOGUIDE, "S000148")
    assert judgements_by_wk["0000000000000001"]["right"] == (SYSTEM_WITNESS, "0000000000000001")
    assert judgements_by_wk["0000000000000001"]["grade"] == GRADE_CT_BIO
    assert judgements_by_wk["0000000000000001"]["audience"] == PUBLIC_AUDIENCE

    assert judgements_by_wk["0000000000000003"]["left"] == (SYSTEM_WITNESS, "0000000000000003")
    assert judgements_by_wk["0000000000000003"]["right"] == (SYSTEM_FJC, "1388001")
    assert judgements_by_wk["0000000000000003"]["grade"] == GRADE_CT_FJC
    assert judgements_by_wk["0000000000000003"]["audience"] == INTERNAL_AUDIENCE

    assert judgements_by_wk["0000000000000005"]["grade"] == GRADE_CT_NOM
    assert judgements_by_wk["0000000000000005"]["audience"] == INTERNAL_AUDIENCE

    # P1-1: When target_audience_by_key is None, landing MUST fail closed to INTERNAL_AUDIENCE.
    landing_no_aud = build_ct_official_witnesses_landing(bundle)
    assert len(landing_no_aud.ct_judgements) == 5
    assert all(j["audience"] == INTERNAL_AUDIENCE for j in landing_no_aud.ct_judgements)

    # Reserved witness_keys at landing time skip cleanly.
    landing_reserved = build_ct_official_witnesses_landing(
        bundle,
        reserved_witness_keys={"0000000000000004"},
    )
    assert len(landing_reserved.ct_identifiers) == 4
    assert landing_reserved.stats["ct_nom_links:skipped_reserved_witness_key"] == 1

    # P1-3: Missing required output key in RECEIPTS.json fails verification cleanly.
    receipts_orig = receipts_path.read_text(encoding="utf-8")
    receipts_bad = json.loads(receipts_orig)
    receipts_bad["outputs"] = [e for e in receipts_bad["outputs"] if e["name"] != "ct_nom_links"]
    receipts_path.write_text(json.dumps(receipts_bad), encoding="utf-8")
    with pytest.raises(ValueError, match="missing required output entries"):
        load_ct_official_witnesses_bundle(tmp_path, verify_receipts=True)
    receipts_path.write_text(receipts_orig, encoding="utf-8")

    # Tampered output file fails receipt verification cleanly.
    (out_dir / "ct_bio_links.parquet").write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="receipt verification failed"):
        load_ct_official_witnesses_bundle(tmp_path, verify_receipts=True)


def test_p0_wrong_person_guards_and_p2_bioguide_fallback(tmp_path: Path) -> None:
    """Regression suite for all 3 Blind Review P0 structural guards + P2 bioguide fallback."""
    # P0-1: External part-time boards & trust funds are excluded from NOM_ORG_SLUG_ALIASES.
    for removed in (
        "social security advisory board",
        "national board for education sciences",
        "national security education board",
        "federal insurance trust funds",
        "federal hospital insurance trust fund",
        "federal supplementary medical insurance trust fund",
        "federal old age and survivors insurance trust fund",
        "federal disability insurance trust fund",
    ):
        assert removed not in NOM_ORG_SLUG_ALIASES

    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out"
    cat = CatalogReference(
        active_publishable_bioguides={
            "K000395": ("person:bio-keller", "Fred Keller"),
        },
        active_fjc_judges=[],
        existing_witness_keys=frozenset(),
        held_quarantine_witness_keys=frozenset(),
        fr_agency_to_se_org={"101": "org:dhs", "102": "org:state", "103": "org:ssa"},
        wikidata_to_se_org={},
        se_org_parent={},
        se_org_name={
            "org:dhs": "Homeland Security Department",
            "org:state": "State Department",
            "org:ssa": "Social Security Administration",
        },
        se_org_kind={"org:dhs": "federal_agency", "org:state": "federal_agency", "org:ssa": "federal_agency"},
        se_org_slug_to_id={
            "homeland-security-department": "org:dhs",
            "state-department": "org:state",
            "social-security-administration": "org:ssa",
        },
        se_org_name_variants={
            "department of homeland security": {"org:dhs"},
            "homeland security department": {"org:dhs"},
            "department of state": {"org:state"},
            "state department": {"org:state"},
            "social security administration": {"org:ssa"},
        },
    )

    _write_parquet(
        raw_dir / "meetings.parquet",
        [
            {"event_id": 2001, "meeting_date": dt.date(2017, 4, 1), "congress": 115},
            {"event_id": 2002, "meeting_date": dt.date(2019, 6, 1), "congress": 116},
            {"event_id": 2003, "meeting_date": dt.date(2024, 5, 1), "congress": 118},
        ],
        _MEETINGS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "people.parquet",
        [
            {"person_key": "1111111111111111", "name": "John Kelly", "first_seen_date": dt.date(2017, 4, 1), "last_seen_date": dt.date(2019, 6, 1)},
            {"person_key": "2222222222222222", "name": "Christopher Smith", "first_seen_date": dt.date(2024, 5, 1), "last_seen_date": dt.date(2024, 5, 1)},
            {"person_key": "3333333333333333", "name": "Jeffrey Brown", "first_seen_date": dt.date(2023, 5, 1), "last_seen_date": dt.date(2023, 5, 1)},
            {"person_key": "4444444444444444", "name": "Fred Keller", "first_seen_date": dt.date(2019, 6, 1), "last_seen_date": dt.date(2019, 6, 1)},
        ],
        _PEOPLE_SCHEMA,
    )
    _write_parquet(
        raw_dir / "organizations.parquet",
        [
            {"org_id": "ct-dhs", "display_name": "Department of Homeland Security", "kind": "government"},
            {"org_id": "ct-state", "display_name": "Department of State", "kind": "government"},
            {"org_id": "ct-ssa", "display_name": "Social Security Administration", "kind": "government"},
        ],
        _ORGS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "organization_ids.parquet",
        [
            {"org_id": "ct-dhs", "scheme": "fr_agency", "value": "101"},
            {"org_id": "ct-state", "scheme": "fr_agency", "value": "102"},
            {"org_id": "ct-ssa", "scheme": "fr_agency", "value": "103"},
        ],
        _ORG_IDS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "nominations.parquet",
        [
            # DHS Secretary John F. Kelly
            {
                "nomination_id": "115-pn-40", "congress": "115", "number": "40", "part_number": "00",
                "description": "John F. Kelly, of Virginia, to be Secretary of Homeland Security.",
                "organization": "Department of Homeland Security", "received_date": "2017-01-20",
                "is_civilian": True, "is_military": False,
                "update_date": "2017-01-20", "detail_update_date": "2017-01-20", "list_update_date": "2017-01-20",
                "source_revision_sha256": "k1",
            },
            # UNGA delegate Rep. Christopher H. Smith
            {
                "nomination_id": "115-pn-916", "congress": "115", "number": "916", "part_number": "00",
                "description": (
                    "Christopher H. Smith, of New Jersey, to be Representative of the United States of America "
                    "to the Seventy-second Session of the General Assembly of the United Nations."
                ),
                "organization": "Department of State", "received_date": "2017-09-05",
                "is_civilian": True, "is_military": False,
                "update_date": "2017-09-05", "detail_update_date": "2017-09-05", "list_update_date": "2017-09-05",
                "source_revision_sha256": "c1",
            },
            # SSA Trust Fund Trustee Jeffrey Robert Brown (unmapped external trust fund org)
            {
                "nomination_id": "110-pn-1319", "congress": "110", "number": "1319", "part_number": "00",
                "description": (
                    "Jeffrey Robert Brown, of Illinois, to be a Member of the Board of Trustees of the "
                    "Federal Old-Age and Survivors Insurance Trust Fund."
                ),
                "organization": "Federal Insurance Trust Funds", "received_date": "2008-01-22",
                "is_civilian": True, "is_military": False,
                "update_date": "2008-01-22", "detail_update_date": "2008-01-22", "list_update_date": "2008-01-22",
                "source_revision_sha256": "j1",
            },
        ],
        _NOMINATIONS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "witnesses.parquet",
        [
            # DHS Secretary John Kelly (bare name, same person_key as John V. Kelly -> MUST KEEP via exact office match!)
            {
                "witness_key": "a000000000000001", "occasion": "meeting:2001", "event_id": 2001, "package_id": None,
                "name": "John Kelly", "rank": None, "position": "Secretary", "organization": "U.S. Department of Homeland Security",
                "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": None, "match_basis": None, "person_key": "1111111111111111",
                "last_listed_on": dt.date(2017, 4, 1),
            },
            # DHS Secretary John F. Kelly (explicit matching middle initial -> MUST KEEP!)
            {
                "witness_key": "a000000000000002", "occasion": "meeting:2001", "event_id": 2001, "package_id": None,
                "name": "John F. Kelly", "rank": None, "position": "Secretary", "organization": "U.S. Department of Homeland Security",
                "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": None, "match_basis": None, "person_key": "1111111111111111",
                "last_listed_on": dt.date(2017, 4, 1),
            },
            # DHS Acting IG John Kelly (bare name -> MUST BLOCK via OIG guard + conflicting middle initial!)
            {
                "witness_key": "a000000000000003", "occasion": "meeting:2002", "event_id": 2002, "package_id": None,
                "name": "John Kelly", "rank": None, "position": "Acting Inspector General", "organization": "U.S. Department of Homeland Security",
                "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": None, "match_basis": None, "person_key": "1111111111111111",
                "last_listed_on": dt.date(2019, 6, 1),
            },
            # DHS Acting IG John V. Kelly (supplies conflicting middle initial 'v' on person_key & DHS)
            {
                "witness_key": "a000000000000004", "occasion": "meeting:2002", "event_id": 2002, "package_id": None,
                "name": "John V. Kelly", "rank": None, "position": "Acting Inspector General", "organization": "U.S. Department of Homeland Security",
                "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": None, "match_basis": None, "person_key": "1111111111111111",
                "last_listed_on": dt.date(2019, 6, 1),
            },
            # Career FSO Christopher Smith (bare name, Deputy Asst Sec -> MUST BLOCK via UNGA guard + conflicting 'w'!)
            {
                "witness_key": "a000000000000005", "occasion": "meeting:2003", "event_id": 2003, "package_id": None,
                "name": "Christopher Smith", "rank": None, "position": "Deputy Assistant Secretary, Bureau of European Affairs",
                "organization": "U.S. Department of State", "witness_type": "Government - Federal",
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": "2222222222222222", "last_listed_on": dt.date(2024, 5, 1),
            },
            # Career FSO Christopher W. Smith (supplies conflicting middle initial 'w')
            {
                "witness_key": "a000000000000006", "occasion": "meeting:2003", "event_id": 2003, "package_id": None,
                "name": "Christopher W. Smith", "rank": None, "position": "Deputy Assistant Secretary, Bureau of European Affairs",
                "organization": "U.S. Department of State", "witness_type": "Government - Federal",
                "bioguide_id": None, "superseded_by": None, "matched_bioguide_id": None, "match_basis": None,
                "person_key": "2222222222222222", "last_listed_on": dt.date(2024, 5, 1),
            },
            # SSA OIG DAIG Jeffrey Brown -> MUST BLOCK via P0-1 unmapped Trust Fund org + OIG guard!
            {
                "witness_key": "a000000000000007", "occasion": "meeting:2002", "event_id": 2002, "package_id": None,
                "name": "Jeffrey Brown", "rank": None, "position": "Deputy Assistant Inspector General",
                "organization": "Office of the Inspector General, Social Security Administration",
                "witness_type": "Government - Federal", "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": None, "match_basis": None, "person_key": "3333333333333333",
                "last_listed_on": dt.date(2019, 6, 1),
            },
            # P2: Fred Keller typo bioguide_id 'KOOO395' falls back cleanly to matched_bioguide_id 'K000395'!
            {
                "witness_key": "a000000000000008", "occasion": "meeting:2002", "event_id": 2002, "package_id": None,
                "name": "Fred Keller", "rank": None, "position": "Member of Congress", "organization": None,
                "witness_type": "member_appearance", "bioguide_id": "KOOO395", "superseded_by": None,
                "matched_bioguide_id": "K000395", "match_basis": "name_chamber", "person_key": "4444444444444444",
                "last_listed_on": dt.date(2019, 6, 1),
            },
        ],
        _WITNESSES_SCHEMA,
    )
    _write_parquet(
        raw_dir / "witness_organizations.parquet",
        [
            {"witness_key": "a000000000000001", "field": "organization", "org_id": "ct-dhs"},
            {"witness_key": "a000000000000002", "field": "organization", "org_id": "ct-dhs"},
            {"witness_key": "a000000000000003", "field": "organization", "org_id": "ct-dhs"},
            {"witness_key": "a000000000000004", "field": "organization", "org_id": "ct-dhs"},
            {"witness_key": "a000000000000005", "field": "organization", "org_id": "ct-state"},
            {"witness_key": "a000000000000006", "field": "organization", "org_id": "ct-state"},
            {"witness_key": "a000000000000007", "field": "organization", "org_id": "ct-ssa"},
        ],
        _WIT_ORGS_SCHEMA,
    )

    build_ct_official_witnesses_bundle(
        raw_dir, out_dir, catalog_ref=cat, receipts_path=tmp_path / "RECEIPTS.json", verify_pins=False
    )
    bundle = load_ct_official_witnesses_bundle(tmp_path, verify_receipts=True)
    assert bundle is not None

    # Only the 2 genuine DHS Secretary John F. Kelly appearances survive in ct_nom_links!
    assert bundle.ct_nom_links["witness_key"].to_pylist() == ["a000000000000001", "a000000000000002"]
    # Fred Keller recovered cleanly via matched_bioguide_id fallback!
    assert bundle.ct_bio_links["witness_key"].to_pylist() == ["a000000000000008"]
    assert bundle.ct_bio_links["target_identifier"].to_pylist() == ["K000395"]


def test_guard_no_person_key_as_witness_key_refuses_collision(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out"
    _write_synthetic_raw(raw_dir, inject_person_key_collision=True)
    with pytest.raises(ValueError, match="guard:no-person-key-as-witness-key"):
        build_ct_official_witnesses_bundle(
            raw_dir,
            out_dir,
            catalog_ref=_synthetic_catalog_ref(),
            verify_pins=False,
        )


def test_nomination_anchor_fallback_and_remap(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out"
    _write_synthetic_raw(raw_dir)
    build_ct_official_witnesses_bundle(
        raw_dir, out_dir, catalog_ref=_synthetic_catalog_ref(), receipts_path=tmp_path / "RECEIPTS.json", verify_pins=False
    )
    bundle = load_ct_official_witnesses_bundle(tmp_path, verify_receipts=True)
    assert bundle is not None

    # Suppose Stream 3A anchored Horowitz on 112-pn-859 instead of 108-pn-222: fallback resolves cleanly!
    landing = build_ct_official_witnesses_landing(
        bundle,
        existing_targets={(SYSTEM_NOMINATION, "112-pn-859")},
        target_audience_by_key={(SYSTEM_NOMINATION, "112-pn-859"): PUBLIC_AUDIENCE},
    )
    assert len(landing.ct_identifiers) == 1
    assert landing.ct_identifiers[0]["target_identifier"] == "112-pn-859"
    assert landing.ct_identifiers[0]["source_identifier"] == "0000000000000004"

    # P2: nomination_anchor_by_id remaps cleanly across all cluster nomination_ids.
    landing_remap = build_ct_official_witnesses_landing(
        bundle,
        existing_targets={(SYSTEM_NOMINATION, "114-pn-999")},
        target_audience_by_key={(SYSTEM_NOMINATION, "114-pn-999"): PUBLIC_AUDIENCE},
        nomination_anchor_by_id={"112-pn-859": "114-pn-999"},
    )
    assert len(landing_remap.ct_identifiers) == 1
    assert landing_remap.ct_identifiers[0]["target_identifier"] == "114-pn-999"


def test_audit_registry_entries_schema_and_validators() -> None:
    entries = audit_registry_entries()
    assert len(entries) == 3
    by_stratum = {e.stratum: e for e in entries}
    assert set(by_stratum) == {STRATUM_CT_BIO, STRATUM_CT_FJC, STRATUM_CT_NOM}
    assert by_stratum[STRATUM_CT_BIO].N_h == AUDIT_CT_BIO_N_H
    assert by_stratum[STRATUM_CT_BIO].n == AUDIT_CT_BIO_N == 63
    assert by_stratum[STRATUM_CT_BIO].successes == AUDIT_CT_BIO_SUCCESSES == 63
    assert by_stratum[STRATUM_CT_FJC].N_h == AUDIT_CT_FJC_N_H
    assert by_stratum[STRATUM_CT_FJC].n == AUDIT_CT_FJC_N == 15
    assert by_stratum[STRATUM_CT_FJC].successes == AUDIT_CT_FJC_SUCCESSES == 15
    assert by_stratum[STRATUM_CT_NOM].N_h == AUDIT_CT_NOM_N_H
    assert by_stratum[STRATUM_CT_NOM].n == AUDIT_CT_NOM_N == 68
    assert by_stratum[STRATUM_CT_NOM].successes == AUDIT_CT_NOM_SUCCESSES == 68
    for e in entries:
        assert e.expected_sha256 is not None and len(e.expected_sha256) == 64
        assert e.validator is not None


# --- Live CT-OFFICIALS bundle & pinned blind-audit verification (when BUNDLES_ROOT is configured) -


def _live_ct_officials_dir() -> Path | None:
    root = os.environ.get(BUNDLES_ROOT_ENV)
    if not root:
        return None
    candidate = Path(root).expanduser().resolve() / "CT-OFFICIALS"
    return candidate if (candidate / "RECEIPTS.json").is_file() else None


def test_live_ct_officials_bundle_receipts_audits_and_invariants() -> None:
    bundle_dir = _live_ct_officials_dir()
    if bundle_dir is None:
        pytest.skip(f"{BUNDLES_ROOT_ENV}/CT-OFFICIALS not present")

    bundle = load_ct_official_witnesses_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None
    assert bundle.ct_bio_links.num_rows == AUDIT_CT_BIO_N_H
    assert bundle.ct_fjc_links.num_rows == AUDIT_CT_FJC_N_H
    assert bundle.ct_nom_links.num_rows == AUDIT_CT_NOM_N_H

    # All 3 strata are strictly disjoint on witness_key.
    bio_wks = set(bundle.ct_bio_links["witness_key"].to_pylist())
    fjc_wks = set(bundle.ct_fjc_links["witness_key"].to_pylist())
    nom_wks = set(bundle.ct_nom_links["witness_key"].to_pylist())
    assert len(bio_wks) == bundle.ct_bio_links.num_rows
    assert len(fjc_wks) == bundle.ct_fjc_links.num_rows
    assert len(nom_wks) == bundle.ct_nom_links.num_rows
    assert not (bio_wks & fjc_wks)
    assert not (bio_wks & nom_wks)
    assert not (fjc_wks & nom_wks)

    # Blind-review P0/P1/P2 live bundle regression assertions:
    # All 8 confirmed wrong-person rows MUST stay excluded from ct_nom_links!
    wrong_person_wks = {
        "04e5bf52343f7275",
        "468acb35f1e4ae4e",
        "719eaa90e8d47cf7",
        "744b4092221532bd",
        "8995547aea9a1dd9",
        "9547213fa74c6a91",
        "d7f340e3500ab7b4",
        "fc1a9a26dad70fac",
    }
    assert not (wrong_person_wks & nom_wks)
    # DHS Secretary Gen. John F. Kelly's 3 genuine Secretary rows MUST stay matched!
    assert {"11eeb0d581787c71", "a037530410e8bb5b", "a84f55715b0d225b"} <= nom_wks
    # Fred Keller recovered via matched_bioguide_id fallback (K000395 despite typo KOOO395);
    # Missouri Supreme Court Ronnie White excluded from ct_fjc_links!
    assert "740d538829a209a8" in bio_wks
    assert "03167254fa22f148" not in fjc_wks

    # Zero person_key collisions against live CT people.parquet.
    people_pks = set(pq.read_table(bundle_dir / "raw" / "people.parquet", columns=["person_key"])["person_key"].to_pylist())
    all_wks = bio_wks | fjc_wks | nom_wks
    assert not (all_wks & people_pks)

    # Landing emits +0 new ledger IDs, fail-closed INTERNAL_AUDIENCE when target_audience_by_key=None, and 1:1 claims.
    landing = build_ct_official_witnesses_landing(bundle)
    assert landing.new_person_specs == ()
    assert len(landing.ct_identifiers) == len(all_wks)
    assert len(landing.ct_judgements) == len(all_wks)
    assert len(landing.claims) == len(all_wks)
    assert all(
        j["left"] <= j["right"] and j["actor"] == ACTOR and j["audience"] == INTERNAL_AUDIENCE
        for j in landing.ct_judgements
    )

    # All 3 pinned blind-audit JSON files match exact digests, validators, and seeded samples.
    entries = audit_registry_entries()
    samples = draw_blind_audit_samples(bundle)
    audit_map = [
        ("ct_bio", AUDIT_FILENAMES["ct_bio_audit"], entries[0]),
        ("ct_fjc", AUDIT_FILENAMES["ct_fjc_audit"], entries[1]),
        ("ct_nom", AUDIT_FILENAMES["ct_nom_audit"], entries[2]),
    ]
    for sample_key, filename, entry in audit_map:
        audit_path = bundle_dir / "audit" / filename
        assert audit_path.is_file()
        raw = audit_path.read_bytes()
        assert sha256_file(audit_path) == entry.expected_sha256
        assert entry.validator is not None
        entry.validator(raw)
        payload = json.loads(raw)
        assert [row["witness_key"] for row in payload["sample"]] == [row["witness_key"] for row in samples[sample_key]]
        assert all(row["verdict"] == "SAME" for row in payload["sample"])
        assert payload["errors"] == 0

    # Receipts manifest records all required keys and link_only=True / new_ledger_ids=0.
    receipts = json.loads((bundle_dir / "RECEIPTS.json").read_text(encoding="utf-8"))
    assert receipts["link_only"] is True
    assert receipts["new_ledger_ids"] == 0
    assert set(CT_OFFICIALS_PIN_KEYS) == {"receipts", "ct_bio_links", "ct_fjc_links", "ct_nom_links"}
    assert {m for m in receipts["methods"].values()} == {METHOD_CT_BIO, METHOD_CT_FJC, METHOD_CT_NOM}


def test_bioguide_check_runs_before_org_kind_and_non_person_filters(tmp_path: Path) -> None:
    """Regression test for the :1431 check-order fix (Wave 2A):

    Sitting Members carrying verified bioguide_id / matched_bioguide_id MUST land on 3C:ct_bio
    even when CT classifies their org as state_local_government (e.g. 'State of Georgia') or
    when a MODS committee prefix trips is_non_person_or_error_name, while non-bioguide rows
    with state_local_government or non-person names remain strictly excluded.
    """
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out"
    cat = CatalogReference(
        active_publishable_bioguides={
            "W000790": ("person:bio-warnock", "Raphael Warnock"),
            "S000244": ("person:bio-sensenbrenner", "F. James Sensenbrenner, Jr."),
        },
        active_fjc_judges=[],
        existing_witness_keys=frozenset(),
        held_quarantine_witness_keys=frozenset(),
        fr_agency_to_se_org={},
        wikidata_to_se_org={},
        se_org_parent={},
        se_org_name={},
        se_org_kind={},
        se_org_slug_to_id={},
        se_org_name_variants={},
    )
    _write_parquet(
        raw_dir / "meetings.parquet",
        [{"event_id": 3001, "meeting_date": dt.date(2022, 5, 10), "congress": 117}],
        _MEETINGS_SCHEMA,
    )
    _write_parquet(
        raw_dir / "people.parquet",
        [
            {"person_key": "1111111111111111", "name": "Raphael Warnock", "first_seen_date": dt.date(2022, 5, 10), "last_seen_date": dt.date(2022, 5, 10)},
            {"person_key": "2222222222222222", "name": "F. James Sensenbrenner", "first_seen_date": dt.date(2022, 5, 10), "last_seen_date": dt.date(2022, 5, 10)},
            {"person_key": "3333333333333333", "name": "Jane State Official", "first_seen_date": dt.date(2022, 5, 10), "last_seen_date": dt.date(2022, 5, 10)},
        ],
        _PEOPLE_SCHEMA,
    )
    _write_parquet(
        raw_dir / "organizations.parquet",
        [
            {"org_id": "ct-ga", "display_name": "State of Georgia", "kind": "state_local_government"},
            {"org_id": "ct-corp", "display_name": "House Rural Caucus", "kind": "corporation"},
        ],
        _ORGS_SCHEMA,
    )
    _write_parquet(raw_dir / "organization_ids.parquet", [], _ORG_IDS_SCHEMA)
    _write_parquet(raw_dir / "nominations.parquet", [], _NOMINATIONS_SCHEMA)
    _write_parquet(
        raw_dir / "witnesses.parquet",
        [
            # Sitting Senator tagged with state_local_government ("State of Georgia") -> MUST MATCH 3C:ct_bio!
            {
                "witness_key": "b000000000000001", "occasion": "meeting:3001", "event_id": 3001, "package_id": None,
                "name": "Raphael Warnock", "rank": None, "position": "U.S. Senator", "organization": "State of Georgia",
                "witness_type": "member_appearance", "bioguide_id": "W000790", "superseded_by": None,
                "matched_bioguide_id": "W000790", "match_basis": "publisher_id", "person_key": "1111111111111111",
                "last_listed_on": dt.date(2022, 5, 10),
            },
            # Sitting Member whose name carries MODS committee prefix tripping is_non_person_or_error_name -> MUST MATCH 3C:ct_bio!
            {
                "witness_key": "b000000000000002", "occasion": "meeting:3001", "event_id": 3001, "package_id": None,
                "name": "Committee on the Judiciary, Hon. F. James Sensenbrenner", "rank": None,
                "position": "Member of Congress", "organization": "House Rural Caucus",
                "witness_type": "member_appearance", "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": "S000244", "match_basis": "name_chamber", "person_key": "2222222222222222",
                "last_listed_on": dt.date(2022, 5, 10),
            },
            # Non-bioguide state official -> MUST STAY EXCLUDED!
            {
                "witness_key": "b000000000000003", "occasion": "meeting:3001", "event_id": 3001, "package_id": None,
                "name": "Jane State Official", "rank": None, "position": "Commissioner", "organization": "State of Georgia",
                "witness_type": "Government - State", "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": None, "match_basis": None, "person_key": "3333333333333333",
                "last_listed_on": dt.date(2022, 5, 10),
            },
            # Non-bioguide committee report string -> MUST STAY EXCLUDED!
            {
                "witness_key": "b000000000000004", "occasion": "meeting:3001", "event_id": 3001, "package_id": None,
                "name": "Committee on the Judiciary Report", "rank": None, "position": None, "organization": None,
                "witness_type": None, "bioguide_id": None, "superseded_by": None,
                "matched_bioguide_id": None, "match_basis": None, "person_key": "3333333333333333",
                "last_listed_on": dt.date(2022, 5, 10),
            },
        ],
        _WITNESSES_SCHEMA,
    )
    _write_parquet(
        raw_dir / "witness_organizations.parquet",
        [
            {"witness_key": "b000000000000001", "field": "organization", "org_id": "ct-ga"},
            {"witness_key": "b000000000000002", "field": "organization", "org_id": "ct-corp"},
            {"witness_key": "b000000000000003", "field": "organization", "org_id": "ct-ga"},
        ],
        _WIT_ORGS_SCHEMA,
    )

    summary = build_ct_official_witnesses_bundle(
        raw_dir,
        out_dir,
        catalog_ref=cat,
        receipts_path=tmp_path / "RECEIPTS.json",
        verify_pins=False,
    )
    counts = summary["counts"]
    assert counts["3C:ct_bio:matched"] == 2
    assert counts["witnesses:excluded_non_federal_org"] == 1
    assert counts["witnesses:excluded_non_person_name"] == 1

    bundle = load_ct_official_witnesses_bundle(tmp_path, verify_receipts=True)
    assert bundle is not None
    got = dict(
        zip(
            bundle.ct_bio_links["witness_key"].to_pylist(),
            bundle.ct_bio_links["target_identifier"].to_pylist(),
            strict=True,
        )
    )
    assert got == {
        "b000000000000001": "W000790",
        "b000000000000002": "S000244",
    }
