"""Candidate generation must not turn names, offices or grant rows into decisions."""

import duckdb
import pytest

from spicyentities import comment_filer_patterns as patterns
from spicyentities.nonprofit_review import _BRIDGE_MACROS


@pytest.fixture
def db():
    with duckdb.connect(config={"threads": 1}) as con:
        con.execute(_BRIDGE_MACROS)
        con.execute("""
            CREATE TABLE tax_roster AS SELECT '123450001' AS ein,'River Valley Association' AS organization_name,
                'TOWN' AS city,'NY' AS state,'11211-1000' AS zip_code,'line' AS source_locator;
            CREATE TABLE tax_evidence AS SELECT 'ein' AS system,ein AS source_id,
                NULL::VARCHAR AS org_id,'filer' AS role,'corroborated' AS tier, organization_name AS name,
                DATE '2020-01-01' AS start_on,DATE '2020-12-31' AS end_on,'proof' AS locator FROM tax_roster;
            CREATE TABLE nonprofit_decisions(ein VARCHAR,decision VARCHAR);
            CREATE TABLE organizations AS SELECT 'existing' AS org_id,'sam_registrant' AS org_kind,
                'NY' AS state,'active' AS status,'publishable' AS audience;
            CREATE TABLE labels AS SELECT 'existing' AS entity_id,'River Valley Assoc' AS label,
                'organization' AS entity_kind,'canonical' AS label_kind;
            CREATE TABLE identifiers AS SELECT 'existing' AS org_id,'sam' AS source_system,
                'reg' AS source_identifier,true AS is_primary;
            CREATE TABLE sam AS SELECT 'sam' AS source_system,'reg' AS source_id,'Town' AS city,
                'NY' AS region,'11211' AS postal_code,'legal' AS role,'loc' AS locator,'hash' AS source_sha256,
                'name' AS kind,'sam:registration-snapshot' AS source;
        """)
        yield con


@pytest.mark.parametrize("change,expected", [
    ("", "check_registration"),
    ("UPDATE labels SET label='Another Foundation'", "no_name_match"),
    ("UPDATE labels SET label='River Valley Asso'", "check_short_name"),
    ("UPDATE sam SET region='NJ'", "check_location"),
    ("UPDATE organizations SET org_kind='political_committee'", "restricted"),
    ("UPDATE organizations SET org_kind='fec_noncommittee_filer'", "restricted"),
    ("UPDATE organizations SET audience='internal_evidence_only'", "restricted"),
    ("INSERT INTO nonprofit_decisions VALUES ('123450001','held')", "held"),
    ("INSERT INTO identifiers VALUES ('existing','ein','223450001',false)", "competing"),
])
def test_location_only_never_finds_an_owner_and_a_conflict_stays_visible(db, change, expected):
    if change:
        db.execute(change)
    db.execute(patterns._FIND)
    assert db.execute("SELECT finding,owner FROM filer_patterns").fetchall() == [(expected, None)]


def test_filer_name_and_mailing_address_reopen_independent_records(db, tmp_path):
    db.execute("""
        UPDATE tax_roster SET organization_name='Open Forest Council';
        UPDATE tax_evidence SET name='Open Forest Council';
        INSERT INTO tax_evidence SELECT * REPLACE ('River Valley Association' AS name,
            'review' AS tier,'earlier-return' AS locator,DATE '2018-12-31' AS end_on,
            DATE '2018-01-01' AS start_on) FROM tax_evidence;
        UPDATE sam SET city='OTHER',region='ME',postal_code='04011';
        INSERT INTO sam VALUES ('sam','reg','Town','NY','11211','mailing','other','sha','address','sam:entityData')
    """)
    report = patterns.collect(db, tmp_path, catalog_lock="lock", history_sha256="pin", inputs_sha256="inputs")
    assert report["filers_by_finding"] == {"check_history": 1}
    assert db.execute("SELECT role,filing,locator,locality FROM filer_patterns").fetchall() == [
        ("mailing", "earlier-return", "other", "same_zip")
    ]
    assert not (tmp_path / "nonprofit-patterns.parquet").stat().st_mode & 0o077


def test_grants_and_circular_labels_are_not_registry_evidence(db):
    db.execute("""
        UPDATE tax_evidence SET org_id='existing',tier='catalog';
        UPDATE labels SET label='River Valley Association';
        INSERT INTO tax_evidence SELECT * REPLACE ('recipient' AS role,'Other Organization' AS name)
            FROM tax_evidence;
        INSERT INTO labels VALUES ('existing','Other Organization','organization','alias')
    """)
    db.execute(patterns._FIND)
    assert db.execute("SELECT candidate,finding FROM filer_patterns").fetchall() == [(None, "no_name_match")]


def test_other_number_on_local_registered_name_is_distinct_from_ownership(db):
    db.execute("""
        UPDATE labels SET label='River Valley Association Inc';
        INSERT INTO tax_roster SELECT * REPLACE ('123450002' AS ein, 'line-2' AS source_locator)
            FROM tax_roster;
        INSERT INTO tax_roster SELECT * REPLACE ('123450003' AS ein,'line-3' AS source_locator,
            '99501' AS zip_code) FROM tax_roster LIMIT 1
    """)
    db.execute(patterns._FIND)
    assert db.execute("SELECT finding,owner,other_numbers FROM filer_patterns").fetchall() == [
        ("competing", None, [{"ein": "123450002", "roster": "line-2"}])
    ]


def test_shared_office_requires_two_independent_returns_for_the_reviewed_period(db):
    db.execute("""
        UPDATE tax_roster SET organization_name='River Valley Association';
        UPDATE labels SET label='River Valley Association Council';
        INSERT INTO tax_roster SELECT * REPLACE ('223450001' AS ein,'line-2' AS source_locator,
            'River Valley Association Council' AS organization_name) FROM tax_roster;
        UPDATE tax_evidence SET locator='{"record":"first"}';
        INSERT INTO tax_evidence SELECT * REPLACE ('223450001' AS source_id,'review' AS tier,
            'River Valley Association Council' AS name,
            '{"record":"second","source_sha256":"source","roster":"line-2"}' AS locator)
            FROM tax_evidence;
        INSERT INTO tax_evidence SELECT * REPLACE ('recipient' AS role,'grant' AS locator)
            FROM tax_evidence WHERE source_id='223450001';
        INSERT INTO tax_evidence SELECT * REPLACE (DATE '2021-12-31' AS end_on, 'later' AS locator)
            FROM tax_evidence WHERE source_id='223450001' AND role='filer';
    """)
    db.execute(patterns._FIND)
    row = {"ein": "123450001", "existing": None, "separate_filer": {
        "other_ein": "223450001", "other_roster": {"locator": "line-2"},
        "registration": {"uei": "reg", "org_id": "existing"},
        "matched_periods": [{"start_on": "2020-01-01", "end_on": "2020-12-31", "own": "first",
                             "other": "second", "source_sha256": "source"}]}}
    assert db.execute("SELECT owner,len(concurrent_filings) FROM filer_patterns").fetchall() == [(None, 1)]
    patterns.verify_separate_filings(db, [row])
    row["separate_filer"]["matched_periods"][0]["other"] = "incorrect"
    with pytest.raises(ValueError, match="filings changed"):
        patterns.verify_separate_filings(db, [row])
