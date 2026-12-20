"""Stable keys, source changes, privacy boundaries and local rollback (ss-2s0g)."""

from hashlib import sha256
import json
import os
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from spicyentities import witness_revisions as revisions


def _row(key, slot, name, *, digest="11", profile="same"):
    return {**dict.fromkeys(revisions.CLAIM), "witness_key": key, "source": "congress_gov", "name": name,
            "occasion": "meeting:7", "event_id": 7, "source_locator": f"congress_gov:witness[{slot}]",
            "record_sha": bytes.fromhex(digest * 32), "person_key": profile, "listing_status": "listed",
            "superseded_by": None, "page_url": "meeting-7"}


def _source(db, table, rows):
    types = {"event_id": pa.int64(), "record_sha": pa.binary()}
    schema = pa.schema([(key, types.get(key, pa.string())) for key in rows[0]])
    db.register(table + "_raw", pa.Table.from_pylist(rows, schema=schema))
    db.execute(f"""
        CREATE TABLE {table}_meetings AS SELECT 7 AS event_id, DATE '2026-01-01' AS meeting_date;
        CREATE TABLE {table}_keys (old_key VARCHAR, witness_key VARCHAR, status VARCHAR)
    """)
    revisions._snapshot(db, table)


def _registry(db):
    db.execute("""
        CREATE TABLE entity_identifiers AS
        SELECT witness_key AS source_identifier, 'person:'||witness_key AS person_id,
               'ct_witness_appearance' AS source_system, 'person' AS entity_kind,
               NULL::DATE AS valid_from, NULL::DATE AS valid_through FROM baseline;
        CREATE TABLE entity_resolution AS
        SELECT person_id AS entity_id, person_id AS current_entity_id, 'person' AS entity_kind,
               DATE '2026-11-22' AS as_of, 'publishable' AS audience FROM entity_identifiers
        UNION ALL SELECT 'org:1','org:1','organization',DATE '2026-11-22','publishable';
        CREATE TABLE projected_relationships AS
        SELECT witness_key AS subject_identifier, 'person:'||witness_key AS subject_entity_id,
               'ct_witness_appearance' AS subject_system,'organization' AS object_kind,'person' AS subject_kind,
               'org:1' AS object_entity_id,'publishable' AS audience,'testified_representing' AS relationship_type,
               DATE '2026-11-22' AS as_of, false AS conflict, witness_key||'-rep' AS relationship_key FROM baseline;
        CREATE TABLE review_queue (left_source_identifier VARCHAR, left_source_system VARCHAR, category VARCHAR,
                                   disposition VARCHAR, reason VARCHAR);
        CREATE TABLE attribution AS
        SELECT witness_key, 'verified' AS profile_status, 'verified' AS listing_status,
               'person:'||witness_key AS approved_id FROM latest
    """)


def test_reordered_roster_does_not_transfer_owners_evidence_or_links_by_slot():
    with duckdb.connect() as db:
        _source(db, "baseline", [_row("n", 1, "Neil")])
        _source(db, "latest", [_row("l", 1, "Nick", digest="22", profile="other"),
                               _row("n", 2, "Neil", digest="22")])
        _registry(db)
        db.execute("UPDATE attribution SET profile_status='unmapped', listing_status='unmapped', approved_id=NULL WHERE witness_key='l'")
        revisions._diff(db, "baseline", "latest", "changes")
        revisions._lookups(db)
        assert db.execute("SELECT witness_key,change_kind FROM changes ORDER BY 1").fetchall() == [
            ("l", "added"), ("n", "source")]
        assert db.execute("SELECT witness_key,entity_id,reason FROM appearances ORDER BY 1").fetchall() == [
            ("l", None, "missing_input"), ("n", "person:n", "verified")]
        assert db.execute("SELECT witness_key,record_sha,source_locator FROM relationships").fetchall() == [
            ("n", "22" * 32, "congress_gov:witness[2]")]
        assert revisions._coverage(db)["missingByOrigin"] == {"changed_roster": 1}


def test_same_file_reinterpretation_removal_and_supersession_invalidate_links():
    with duckdb.connect() as db:
        _source(db, "baseline", [_row("a", 1, "A"), _row("b", 2, "B"), _row("c", 3, "C")])
        _source(db, "latest", [_row("a", 1, "A") | {"organization": "Different"},
                               _row("b", 2, "B") | {"superseded_by": "a"}])
        _registry(db)
        db.execute("INSERT INTO latest_keys VALUES ('c', NULL, 'unresolved')")
        revisions._diff(db, "baseline", "latest", "changes")
        revisions._lookups(db)
        assert db.execute("SELECT witness_key,change_kind,replacement_status FROM changes ORDER BY 1").fetchall() == [
            ("a", "interpretation", None), ("b", "supersession", None), ("c", "removed", "unresolved")]
        assert db.execute("SELECT witness_key,reason FROM appearances ORDER BY 1").fetchall() == [
            ("a", "changed_claim"), ("b", "superseded")]
        assert not db.execute("FROM relationships").fetchall()


@pytest.mark.parametrize("mutation", [
    "UPDATE attribution SET profile_status='held'",
    "UPDATE attribution SET approved_id='person:other'",
    "UPDATE entity_resolution SET audience='internal_evidence_only'",
    "UPDATE entity_identifiers SET valid_through='2026-10-31'",
    "UPDATE projected_relationships SET audience='internal_evidence_only'",
    "UPDATE entity_resolution SET audience='internal_evidence_only' WHERE entity_kind='organization'",
])
def test_appearance_relationship_requires_consistent_public_endpoints(mutation):
    with duckdb.connect() as db:
        for table in ("baseline", "latest"):
            _source(db, table, [_row("a", 1, "A")])
        _registry(db)
        db.execute(mutation)
        revisions._lookups(db)
        assert not db.execute("FROM relationships").fetchall()


def test_redirect_cannot_cross_profiles():
    with duckdb.connect() as db, pytest.raises(ValueError, match="broken replacement"):
        _source(db, "latest", [_row("a", 1, "A") | {"superseded_by": "b"}, _row("b", 2, "B", profile="other")])


def test_failed_local_refresh_preserves_selection_and_rejects_corrupt_reuse(tmp_path, monkeypatch):
    path = tmp_path / "inputs.json"
    path.write_text("{}")
    work = tmp_path / "results"

    def run(_db, _inputs, out):
        (out / "sample.parquet").write_bytes(b"sample")
        return {"schema": "witness-coverage/1"}

    monkeypatch.setattr(revisions, "_replay", run)
    revisions.replay(path, work)
    before = (work / "selected.json").read_bytes()
    (work / sha256(before).hexdigest() / "sample.parquet").write_bytes(b"different")
    with pytest.raises(ValueError, match="inconsistent"):
        revisions.replay(path, work)
    assert (work / "selected.json").read_bytes() == before


@pytest.mark.skipif("SPICYENTITIES_WITNESS_REVISION_INPUTS" not in os.environ, reason="needs retained CT and registry receipts")
def test_full_reviewed_replay_unchanged_then_mismatched_and_failed_refresh(tmp_path):
    path = Path(os.environ["SPICYENTITIES_WITNESS_REVISION_INPUTS"])
    work = tmp_path / "replay"
    report = revisions.replay(path, work)
    selected = work / "selected.json"
    before = selected.read_bytes(), selected.stat().st_mtime_ns
    assert revisions.replay(path, work) == report
    assert (selected.read_bytes(), selected.stat().st_mtime_ns) == before
    assert report["coverage"]["missingByOrigin"] == {"new_reference": 123, "changed_roster": 2}
    assert report["coverage"]["newHeldListings"] == 6
    assert report["coverage"]["excludedProfiles"] == 1374
    assert report["coverage"]["missingProfiles"] == 119
    appearances = work / sha256(before[0]).hexdigest() / "appearances.parquet"
    with duckdb.connect() as db:
        assert db.execute("""SELECT witness_key, entity_id, source_locator FROM read_parquet(?)
            WHERE event_id IN (119619,119620) AND source_locator IN ('congress_gov:witness[1]', 'congress_gov:witness[2]')
            ORDER BY event_id,source_locator""", [str(appearances)]).fetchall() == [
                ("34fb276a37d02daf", None, "congress_gov:witness[1]"),
                ("8ca44cb8d18b9e80", "person:e4a4eb13b9cd71c9", "congress_gov:witness[2]"),
                ("dedc2db80a4cdf8e", None, "congress_gov:witness[1]"),
                ("a9d9f05911c0d798", "person:e4a4eb13b9cd71c9", "congress_gov:witness[2]")]
    bad = tmp_path / "different.json"
    for error in ("mismatch", "missing"):
        inputs = json.loads(path.read_bytes())
        if error == "mismatch":
            inputs["archives"][-1]["receipt"] = inputs["archives"][-2]["receipt"]
        else:
            inputs["publication"]["path"] = str(tmp_path / "absent.json")
        bad.write_text(json.dumps(inputs))
        with pytest.raises(ValueError if error == "mismatch" else FileNotFoundError):
            revisions.replay(bad, work)
        assert (selected.read_bytes(), selected.stat().st_mtime_ns) == before
