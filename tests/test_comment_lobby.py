"""Private annual filing evidence preserves spelling, dates and distinct roles."""

from datetime import date
import json

import duckdb
import pytest

from spicyentities.comment_lobby import build
from spicyentities.nonprofit_review import _BRIDGE_MACROS

SHA = "a" * 64
SOURCE = "sha256:" + "b" * 64
ID = "10000000-0000-0000-0000-000000000001"


@pytest.fixture
def db():
    with duckdb.connect(config={"threads": 1}) as con:
        con.execute(_BRIDGE_MACROS)
        con.execute("SET TimeZone='America/New_York'")
        con.execute("""
            CREATE TABLE spicygov_lobbying_filings(
                filing_uuid VARCHAR,client_id VARCHAR,client_name VARCHAR,
                registrant_id VARCHAR,registrant_name VARCHAR,dt_posted TIMESTAMPTZ,
                filing_year INTEGER,file_row_number BIGINT,source_sha256 VARCHAR,file_sha256 VARCHAR);
            CREATE TABLE spicyregs_lobbying_filings AS
                SELECT * EXCLUDE(source_sha256) FROM spicygov_lobbying_filings;
            CREATE TABLE d_lobbying_clients(
                client_id VARCHAR,name VARCHAR,captured_filing_uuid VARCHAR,
                source_sha256 VARCHAR,file_sha256 VARCHAR);
            CREATE TABLE d_lobbying_registrants(
                registrant_id VARCHAR,name VARCHAR,captured_filing_uuid VARCHAR,
                source_sha256 VARCHAR,file_sha256 VARCHAR);
            CREATE TABLE d_lobbying_affiliated_organizations(
                filing_uuid VARCHAR,affiliated_organization_index INTEGER,name VARCHAR,
                source_sha256 VARCHAR,file_sha256 VARCHAR,file_row_number BIGINT);
            CREATE TABLE d_lobbying_foreign_entities(
                filing_uuid VARCHAR,foreign_entity_index INTEGER,name VARCHAR,
                source_sha256 VARCHAR,file_sha256 VARCHAR,file_row_number BIGINT);
            CREATE TABLE g_organizations(
                org_id VARCHAR,display_name VARCHAR,has_conflict BOOLEAN,file_sha256 VARCHAR);
            CREATE TABLE g_witness_organizations(
                org_id VARCHAR,raw_text VARCHAR,field VARCHAR,file_sha256 VARCHAR);
        """)
        yield con


def filing(db, name, number=1, *, client="77", posted="2020-12-31 22:00:00-05", year=2020):
    key = ID[:-3] + f"{number:03}"
    db.execute("INSERT INTO spicygov_lobbying_filings VALUES (?,?,?,?,?,?,?,?,?,?)",
               [key, client, name, "77", "Coastal Energy Alliance Foundation", posted, year,
                number, SOURCE, SHA])


def hearing(db, name):
    db.execute("INSERT INTO g_organizations VALUES ('local1','Different display',false,?)", [SHA])
    db.execute("INSERT INTO g_witness_organizations VALUES ('local1',?,'organization',?)", [name, SHA])


def test_profile_and_hearing_restore_exact_held_spelling_only_in_observed_years(db):
    name = "Pew Environment Group"
    filing(db, name)
    filing(db, name, 2, posted="2021-04-03 01:00:00Z")
    filing(db, "River Ecology Foundation", 3, posted="2024-01-05 00:00:00Z")
    db.execute("INSERT INTO d_lobbying_clients VALUES ('77',?,?,?,?)", [name, ID, SOURCE, SHA])
    hearing(db, name)
    stats = build(db)
    assert stats["tiers"] == {"corroborated": 1, "source": 3}
    results = db.execute("""SELECT system,source_id,name,role,start_on,end_on,org_id,tier,locator
        FROM lobby_evidence WHERE role='client' ORDER BY start_on""").fetchall()
    first, second = results
    assert first[:-1] == ("lda_client", "77", name, "client", date(2021, 1, 1), date(2021, 1, 1),
                          None, "corroborated")
    assert json.loads(first[-1]) == {
        "source_sha256": SHA, "record": ID, "dataset": "spicygov_lobbying_filings", "row": 1,
        "profile_capture": ID, "hearing_spelling": "local1", "warning": None,
    }
    assert second[2] == "River Ecology Foundation" and second[4].year == 2024
    assert json.loads(second[-1])["profile_capture"] is None
    assert db.execute("SELECT DISTINCT system,source_id FROM lobby_evidence WHERE role='registrant'").fetchall() == [
        ("lda_registrant", "77")
    ]


@pytest.mark.parametrize("change", [
    "UPDATE g_organizations SET has_conflict=true",
    "UPDATE g_witness_organizations SET field='on_behalf_of'",
    "UPDATE d_lobbying_clients SET source_sha256='changed'",
    "UPDATE d_lobbying_clients SET client_id='471'",
    "UPDATE d_lobbying_clients SET name='Pew Environmental Group'",
    f"INSERT INTO g_organizations VALUES ('local2','Pew Environment Group',false,'{SHA}')",
])
def test_weak_collective_name_requires_exact_reopenable_corroboration(db, change):
    filing(db, "Pew Environment Group")
    hearing(db, "Pew Environment Group")
    db.execute("INSERT INTO d_lobbying_clients VALUES ('77','Pew Environment Group',?,?,?)", [ID, SOURCE, SHA])
    db.execute(change)
    build(db)
    assert not db.execute("SELECT 1 FROM lobby_evidence WHERE role='client'").fetchall()


def test_same_year_competition_source_disputes_and_bad_posting_dates(db):
    filing(db, "Natural Waters Foundation")
    filing(db, "NATURAL WATERS FOUNDATION.", 2, client="88")
    filing(db, "Natural Waters Foundation", 3, client="88", posted="2023-09-01 12:00:00Z")
    filing(db, "Impossible Date Foundation", 4, posted="1905-03-01 00:00:00Z", year=1999)
    filing(db, "River Ecology Foundation", 5)
    db.execute("""INSERT INTO spicyregs_lobbying_filings
        SELECT * EXCLUDE(source_sha256) REPLACE ('Mountain Ecology Foundation' AS client_name)
        FROM spicygov_lobbying_filings WHERE file_row_number=5""")
    stats = build(db)
    assert stats["held_date_rows"] == 1
    assert stats["client_differences"] == 1 and stats["registrant_differences"] == 0
    assert db.execute("""SELECT year(start_on),tier,locator->>'warning',count(*)
        FROM lobby_evidence WHERE role='client' GROUP BY ALL ORDER BY 1,3""").fetchall() == [
        (2021, "review", "competing_profile", 2),
        (2021, "review", "conflicting_filing", 2),
        (2023, "source", None, 1),
    ]
    assert db.execute("SELECT count(*) FROM lobby_evidence WHERE role='registrant' AND tier='source'").fetchone() == (2,)


def test_private_mixed_and_compound_labels_never_leave_the_reader(db):
    for i, name in enumerate([
        "Jane Taylor", "Dr. Emily Smith", "Private Citizen", "J. Smith, President, Wave Association",
        "North Coast Foundation and East Coast Alliance", "West Advisors O.B.O. Coastal Foundation",
        "North Trust f/k/a Western Shore Foundation", "Coastal Foundation contact@example.com",
        "Livingston Group LLC National Conference of Bankruptcy Judges",
        "Maine Renewable Energy Consortium Inc 525 Main Street South Portland ME",
        "Fuel Cell and Hydrogen Energy Association formally known as US Fuel Cell Council",
        "OSY Technologies and its subsidiary Westbridge Technology, Inc.",
    ], 1):
        filing(db, name, i)
    filing(db, "City of Springfield", 30)
    filing(db, "Open Waters Foundation", 31, client="bad")
    build(db)
    assert db.execute("SELECT name,tier FROM lobby_evidence WHERE role='client'").fetchall() == [
        ("City of Springfield", "review")
    ]


def test_mentions_preserve_their_own_positions_and_require_the_matching_filing(db):
    filing(db, "Clean Energy Foundation")
    db.execute("INSERT INTO d_lobbying_affiliated_organizations VALUES (?,0,'Water Research Foundation',?,?,2)",
               [ID, SOURCE, SHA])
    db.execute("INSERT INTO d_lobbying_affiliated_organizations VALUES (?,1,'Orphaned Waters Foundation','bad',?,3)",
               [ID, SHA])
    db.execute("INSERT INTO d_lobbying_foreign_entities VALUES (?,0,'Sea Floor Association',?,?,4)",
               [ID, SOURCE, SHA])
    build(db)
    assert db.execute("""SELECT system,source_id,name,role,tier,org_id FROM lobby_evidence
                   WHERE role IN ('affiliate','foreign_party') ORDER BY 1""").fetchall() == [
        ("lda_affiliate_mention", ID + "/0", "Water Research Foundation", "affiliate", "source", None),
        ("lda_foreign_mention", ID + "/0", "Sea Floor Association", "foreign_party", "review", None),
    ]


def test_repeated_uuid_and_unpinned_source_refused(db):
    filing(db, "Clean Energy Foundation")
    filing(db, "Different Energy Foundation")
    with pytest.raises(ValueError, match="Ambiguous filing key"):
        build(db)


def test_invalid_file_digest_refused(db):
    filing(db, "Clean Energy Foundation")
    db.execute("UPDATE spicygov_lobbying_filings SET file_sha256=repeat('z',64)")
    with pytest.raises(ValueError, match="Inconsistent source digest"):
        build(db)



def test_upstream_only_report_and_client_number_disagreement(db):
    filing(db, "Gulf Transit Association")
    db.execute("""
        INSERT INTO spicyregs_lobbying_filings
        SELECT * EXCLUDE(source_sha256) REPLACE ('88' AS client_id)
        FROM spicygov_lobbying_filings;
        INSERT INTO spicyregs_lobbying_filings
        SELECT * EXCLUDE(source_sha256) REPLACE
            ('10000000-0000-0000-0000-000000000002' AS filing_uuid,
             'Green Waters Foundation' AS client_name, '95' AS client_id, 9 AS file_row_number)
        FROM spicygov_lobbying_filings;
    """)
    build(db)
    assert db.execute("""SELECT role,source_id,tier,locator->>'dataset'
        FROM lobby_evidence ORDER BY 1,2""").fetchall() == [
        ("client", "77", "review", "spicygov_lobbying_filings"),
        ("client", "88", "review", "spicyregs_lobbying_filings"),
        ("client", "95", "source", "spicyregs_lobbying_filings"),
        ("registrant", "77", "source", "spicygov_lobbying_filings"),
    ]


def test_duplicate_native_mention_key_refuses_build(db):
    filing(db, "Gulf Transit Association")
    db.execute("INSERT INTO d_lobbying_affiliated_organizations VALUES (?,0,'Water Research Foundation',?,?,2)",
               [ID, SOURCE, SHA])
    db.execute("INSERT INTO d_lobbying_affiliated_organizations SELECT * FROM d_lobbying_affiliated_organizations")
    with pytest.raises(ValueError, match="Ambiguous mention key"):
        build(db)
