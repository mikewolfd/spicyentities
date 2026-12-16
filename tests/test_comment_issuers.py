"""Private, replayable evidence for issuer aliases at objection time."""

from datetime import date
import hashlib
import json

import duckdb
import pytest

from spicyentities.comment_issuers import collect
from spicyentities.nonprofit_review import _BRIDGE_MACROS


@pytest.fixture
def db():
    with duckdb.connect(config={"threads": 1}) as con:
        con.execute(_BRIDGE_MACROS)
        con.execute("""
            CREATE TABLE identifiers AS SELECT 'organization' entity_kind, 'sec' source_system,
                '0000000456' source_identifier, 'issuer' org_id, NULL::DATE valid_from, NULL::DATE valid_through;
            CREATE TABLE organizations AS SELECT 'issuer' org_id, 'Bay Metals Corp' canonical_name,
                'active' status, 'publishable' audience;
            CREATE TABLE labels(entity_kind VARCHAR,entity_id VARCHAR,label VARCHAR);
            CREATE TABLE legal AS SELECT 'sec' source_system, '0000000456' source_id, 'SUBMISSION.tsv' AS source,
                'name' kind,'issuer' AS role,'Bay Metals Corp' AS value,DATE '2025-02-10' observed_on,
                repeat('a',64) source_sha256, 'SUBMISSION.tsv#ACCESSION_NUMBER=X' locator;
            CREATE TABLE sam AS SELECT 'sam' source_system,'UEI012345678' source_id,
                'sam:entityData' AS source,'name' kind,'legal' AS role,n AS value,
                repeat('b',64) source_sha256, 'entityData['||i||']' locator
                FROM (VALUES (1,'Bay Metals Corp.'),(2,'Bay Metals Corporation')) t(i,n);
            CREATE TABLE d_lobbying_clients AS SELECT '72' client_id,'85' registrant_id,
                'Bay Metals Corporation' AS name, true client_self_select,
                DATE '2018-02-15' effective_date, NULL::VARCHAR general_description,
                '10000000-0000-0000-0000-000000000001' captured_filing_uuid,repeat('c',64) source_sha256;
            CREATE TABLE d_lobbying_registrants AS SELECT registrant_id,name,
                NULL::VARCHAR description,captured_filing_uuid,source_sha256 FROM d_lobbying_clients;
            CREATE TABLE spicygov_lobbying_filings AS SELECT captured_filing_uuid AS filing_uuid,
                client_id,registrant_id,name AS client_name,name AS registrant_name,
                TIMESTAMPTZ '2018-04-20 12:00:00Z' dt_posted,2018 filing_year,source_sha256
                FROM d_lobbying_clients;
            CREATE VIEW source_names AS
                SELECT 'lda_'||party source_system, IF(party='client',client_id,registrant_id) AS source_id,
                    IF(party='client',client_name,registrant_name) AS name,
                    'lobbying_filings' AS source,party AS role,(dt_posted AT TIME ZONE 'UTC')::DATE observed_on,
                    'filings#1' locator,repeat('d',64) source_sha256,filing_uuid AS record_id
                FROM spicygov_lobbying_filings CROSS JOIN (VALUES ('client'),('registrant')) t(party);
        """)
        yield con


def export(db, tmp_path):
    refs, counts = {}, {}
    report = collect(db, tmp_path, refs, counts)
    target = tmp_path / "trade_issuers.parquet"
    assert target.stat().st_mode & 0o077 == 0
    assert refs == {"trade_issuers": {"path": str(target.resolve()),
                                      "sha256": hashlib.sha256(target.read_bytes()).hexdigest()}}
    result = db.read_parquet(str(target)).order("start_on").fetchall()
    assert counts["trade_issuers"] == report["years_supported"] == len(result)
    return result


def test_original_legal_spellings_support_issuer_only_during_filing_year(db, tmp_path):
    db.execute("UPDATE identifiers SET valid_through=DATE '2018-11-20'")
    row, = export(db, tmp_path)
    assert row[:-1] == ("bay metals corporation", "issuer", date(2018, 2, 15), date(2018, 11, 20))
    data = json.loads(row[-1])
    assert data["cik"] == "0000000456" and data["issuer"]["record"].endswith("=X")
    assert data["sam_pair"]["reported"]["record"] == "entityData[2]"
    assert data["sam_pair"]["issuer"]["record"] == "entityData[1]"
    assert data["observed_on"] == "2018-04-20" and data["history_record"] == "filings#1"
    with pytest.raises(FileExistsError):
        collect(db, tmp_path, {}, {})


@pytest.mark.parametrize("change", [
    "UPDATE sam SET source_id='UEI987654321' WHERE value LIKE '%Corporation'",
    "UPDATE sam SET role='trade' WHERE value LIKE '%Corporation'",
    "UPDATE legal SET source_sha256=NULL",
    "UPDATE d_lobbying_clients SET client_self_select=false",
    "INSERT INTO d_lobbying_clients SELECT * REPLACE(false AS client_self_select) FROM d_lobbying_clients",
    "INSERT INTO spicygov_lobbying_filings SELECT * REPLACE('Other LLC' AS client_name) FROM spicygov_lobbying_filings",
    """CREATE TABLE inconsistent AS FROM source_names;
       INSERT INTO inconsistent SELECT * REPLACE('Other LLC' AS name) FROM source_names WHERE role='client';
       CREATE OR REPLACE VIEW source_names AS FROM inconsistent""",
    "UPDATE d_lobbying_clients SET effective_date=DATE '2019-01-01'",
    "UPDATE d_lobbying_registrants SET source_sha256=repeat('e',64)",
    "UPDATE spicygov_lobbying_filings SET filing_year=2017",
    "UPDATE organizations SET audience='internal_evidence_only'",
    "INSERT INTO identifiers FROM identifiers",
    "INSERT INTO legal SELECT * REPLACE('0000000789' AS source_id) FROM legal",
    """INSERT INTO identifiers SELECT * REPLACE('0000000789' AS source_identifier,'hidden' AS org_id)
       FROM identifiers;
       INSERT INTO labels VALUES ('organization','hidden','Bay Metals Corporation')""",
    """CREATE OR REPLACE VIEW source_names AS
       SELECT 'lda_client' source_system,client_id AS source_id,client_name AS name,
          'lobbying_filings' AS source,'client' AS role,DATE '2018-04-20' observed_on,
          'filings#1' locator,repeat('d',64) source_sha256,filing_uuid AS record_id FROM spicygov_lobbying_filings""",
])
def test_unconfirmed_or_contested_issuer_has_no_output(db, tmp_path, change):
    db.execute(change)
    assert not export(db, tmp_path)


def test_same_site_different_legal_forms_are_not_interchangeable(db, tmp_path):
    db.execute("""
        UPDATE sam SET value='Bay Metals Inc' WHERE value LIKE '%Corporation';
        UPDATE d_lobbying_clients SET name='Bay Metals Inc';
        UPDATE d_lobbying_registrants SET name='Bay Metals Inc';
        UPDATE spicygov_lobbying_filings SET client_name='Bay Metals Inc',registrant_name='Bay Metals Inc';
    """)
    assert not export(db, tmp_path)


def prior_name(db):
    db.execute("""
        DELETE FROM sam;
        UPDATE d_lobbying_clients SET name='Bay Metals Corp formerly known as Metalworks Inc',
            general_description='Metalworks, Inc. separated on 7/1/2018 and this account now belongs to Bay Metals Corp.';
        UPDATE d_lobbying_registrants SET name='Bay Metals Corp., formerly known as Metalworks, Inc.',
            description='Original Company was separated on 2/15/2018 and this account now belongs to Metalworks Inc.';
        UPDATE spicygov_lobbying_filings SET client_name=(SELECT name FROM d_lobbying_clients),
            registrant_name=(SELECT name FROM d_lobbying_registrants);
        INSERT INTO spicygov_lobbying_filings
            SELECT * REPLACE('10000000-0000-0000-0000-000000000002' AS filing_uuid,
                TIMESTAMPTZ '2019-04-20 12:00:00Z' AS dt_posted,2019 AS filing_year)
            FROM spicygov_lobbying_filings;
    """)


def test_prior_name_is_bounded_by_both_recorded_changes(db, tmp_path):
    prior_name(db)
    row, = export(db, tmp_path)
    assert row[:-1] == ("metalworks inc", "issuer", date(2018, 2, 15), date(2018, 6, 30))
    assert json.loads(row[-1])["transition"] == "2018-07-01"


@pytest.mark.parametrize("change", [
    "UPDATE d_lobbying_clients SET general_description=NULL",
    "UPDATE d_lobbying_clients SET effective_date=DATE '2018-02-16'",
    "UPDATE d_lobbying_registrants SET description=replace(description,'Metalworks Inc','Metalworks LLC')",
    "UPDATE d_lobbying_clients SET general_description=replace(general_description,'Bay Metals Corp','Subsidiary Inc')",
    "INSERT INTO legal SELECT * REPLACE('0000000789' AS source_id,'Metalworks Inc' AS value) FROM legal",
])
def test_prior_name_requires_dated_unambiguous_continuity(db, tmp_path, change):
    prior_name(db)
    db.execute(change)
    assert not export(db, tmp_path)
