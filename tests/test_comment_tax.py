"""Name history never authorizes a tax-number merge or grant-based ownership."""

import duckdb
import pytest

from spicyentities import comment_tax
from spicyentities.nonprofit_review import _BRIDGE_MACROS


@pytest.fixture
def db():
    with duckdb.connect(config={"threads": 1}) as c:
        c.execute(_BRIDGE_MACROS)
        c.execute("""
            CREATE TABLE tax_roster AS SELECT '030422537' AS ein,'River Valley Foundation' AS organization_name,
                'CA' AS state,'01' AS exempt_status, NULL::VARCHAR AS group_exemption_number,
                'line-100' AS source_locator, repeat('a',64) AS source_sha256, DATE '2026-07-30' AS snapshot_date;
            CREATE TABLE organizations AS SELECT 'org:100' AS org_id, 'River Valley Foundation' AS canonical_name,
                'CA' AS state, 'active' AS status, 'publishable' AS audience;
            CREATE TABLE labels AS SELECT 'organization' AS entity_kind, org_id AS entity_id,
                canonical_name AS label FROM organizations;
            CREATE TABLE identifiers AS SELECT 'organization' AS entity_kind, 'ein' AS source_system,
                '030422537' AS source_identifier, 'org:100' AS org_id, DATE '2016-01-01' AS valid_from,
                NULL::DATE AS valid_through;
            CREATE TABLE claims (source_system VARCHAR,source_identifier VARCHAR,
                                 holder_system VARCHAR,holder_identifier VARCHAR);
            CREATE TABLE entity_redirects(superseded_id VARCHAR,current_id VARCHAR,reason VARCHAR,entity_kind VARCHAR);
            CREATE TABLE review_queue (left_source_system VARCHAR,left_source_identifier VARCHAR,
                                       right_source_system VARCHAR,right_source_identifier VARCHAR);
            CREATE TABLE prior_review (own_ein VARCHAR,name_key VARCHAR,review_decision VARCHAR);
            CREATE TABLE irs AS SELECT 'ein' AS source_system, '030422537' AS source_id, 'name' AS kind,
                'filer' AS role, 'own_return' AS scope, 'tax_period' AS date_basis,
                'The River Valley Foundation, Inc.' AS value, DATE '2024-01-01' AS observed_on,
                DATE '2024-12-31' AS observed_through, 'CA' AS region, repeat('b',64) AS source_sha256,
                'current' AS locator, 'current' AS record_id, NULL::VARCHAR AS raw_time, 'name' AS field_path;
            INSERT INTO irs SELECT * REPLACE ('River Valley Foundation FKA Earlier Valley Foundation' AS value,
                 DATE '2022-01-01' AS observed_on, DATE '2022-12-31' AS observed_through,
                 'change' AS locator, 'change' AS record_id) FROM irs;
            INSERT INTO irs SELECT * REPLACE ('Earlier Valley Foundation' AS value, DATE '2019-01-01' AS observed_on,
                DATE '2019-12-31' AS observed_through,'old' AS locator,'old' AS record_id)
                FROM irs WHERE locator='current';
            CREATE TABLE reports(file_sha256 VARCHAR,submission_year INTEGER,filing_id VARCHAR,
                source_xpath VARCHAR,entry_ordinal INTEGER,ein VARCHAR,recipient_ein VARCHAR,
                recipient_name VARCHAR,purpose VARCHAR)
        """)
        for year, table in enumerate(comment_tax.INPUTS, 2019):
            c.execute(f"CREATE VIEW {table} AS SELECT * FROM reports WHERE submission_year={year}")
        yield c


def report(db, number=1, *, purpose="", grantor="756342234", recipient="030422537",
           name="River Valley Foundation", region="CA", kind="name"):
    db.execute("INSERT INTO reports VALUES(repeat('c',64),2022,'grant','//x',?,?,?,?,?)",
               [number, grantor, recipient, name, purpose])
    locator = f"grant://x:{number}"
    db.execute("""INSERT INTO irs VALUES ('ein',? ,?,'reported_recipient','third_party','submission_year',
                    ?,NULL,NULL,?,repeat('c',64),?,?,'2022','RecipientBusinessName')""",
               [recipient, kind, name, region, locator, locator])


def test_own_history_preserves_periods_and_requires_documented_change(db):
    comment_tax.build(db)
    assert db.execute("""
        SELECT year(start_on),year(end_on),org_id,locator->>'record',locator->>'declaration'
        FROM tax_evidence WHERE tier='catalog' ORDER BY start_on""").fetchall() == [
        (2019, 2019, "org:100", "old", "change"), (2024, 2024, "org:100", "current", None)
    ]


@pytest.mark.parametrize("change", [
    "DELETE FROM irs WHERE locator='change'",
    "DELETE FROM irs WHERE locator='current'",
    "UPDATE irs SET value='Earlier Valley Foundation' WHERE locator='change'",
    "UPDATE identifiers SET valid_from='2023-01-01'",
    "UPDATE irs SET observed_on='2017-01-01',observed_through='2017-12-31' WHERE locator='change'",
    "INSERT INTO labels VALUES('organization','org:101','Earlier Valley Foundation')",
])
def test_old_name_must_have_ordered_evidence_and_no_namesake(db, change):
    db.execute(change)
    comment_tax.build(db)
    assert db.execute("SELECT org_id FROM tax_evidence WHERE locator->>'record'='old'").fetchone() == (None,)


@pytest.mark.parametrize("change", [
    "UPDATE organizations SET canonical_name='River Valley Foundation LLC'",
    "UPDATE organizations SET audience='internal_evidence_only'",
    "UPDATE organizations SET state='TX'",
    "UPDATE organizations SET status='inactive'",
    "UPDATE tax_roster SET exempt_status='12'",
    "UPDATE tax_roster SET group_exemption_number='1324'",
    "UPDATE identifiers SET valid_from='2025-01-01'",
    "INSERT INTO labels VALUES ('organization','org:222','River Valley Foundation Inc')",
    "INSERT INTO claims VALUES ('ein','030422537','sam','other')",
    "INSERT INTO review_queue VALUES ('ein','030422537',NULL,NULL)",
    "INSERT INTO prior_review VALUES ('030422537','river valley foundation','hold_conflicting_numbers')",
])
def test_contrary_evidence_holds_ownership(db, change):
    db.execute(change)
    comment_tax.build(db)
    assert db.execute("SELECT count(org_id) FROM tax_evidence").fetchone() == (0,)


def test_grant_excludes_sponsors_people_self_reports_and_placeholder_numbers(db):
    report(db, 1, purpose="Support through a fiscal sponsor")
    report(db, 2, purpose="Direct support")
    report(db, 3, grantor="030422537")
    report(db, 4, recipient="111111111")
    report(db, 5, kind="hold")
    report(db, 6, name="River Valley Foundation Clinic")
    report(db, 7, recipient="123456789")
    report(db, 8)
    receipt = comment_tax.build(db)
    assert receipt["grant_vetoes"] == 2
    assert db.execute("""SELECT tier,org_id,start_on,end_on,locator->>'record',locator->>'reports'
        FROM tax_evidence WHERE role='recipient' ORDER BY tier""").fetchall() == [
        ("review", None, None, None, "grant://x:6", "1"),
        ("source", None, None, None, "grant://x:2", "2")
    ]


def test_grant_disagreement_never_authorizes_a_match(db):
    report(db, recipient="497112856")
    comment_tax.build(db)
    assert db.execute("SELECT DISTINCT tier,org_id FROM tax_evidence").fetchall() == [("review", None)]


def test_unowned_returns_are_searchable_without_issuance(db):
    db.execute("DELETE FROM identifiers; DELETE FROM labels; DELETE FROM organizations")
    comment_tax.build(db)
    assert db.execute("SELECT tier,org_id FROM tax_evidence WHERE locator->>'record'='current'").fetchall() == [
        ("corroborated", None)
    ]


def test_grant_and_retained_history_must_agree(db):
    report(db)
    db.execute("UPDATE reports SET file_sha256=repeat('e',64)")
    with pytest.raises(ValueError, match="Grant files"):
        comment_tax.build(db)


def test_mixed_roster_refused(db):
    db.execute("INSERT INTO tax_roster SELECT * FROM tax_roster")
    with pytest.raises(ValueError, match="roster"):
        comment_tax.build(db)


@pytest.mark.parametrize("pinned,region,expected", [
    (True, None, "org:100"), (False, None, None), (True, "NY", None)
])
def test_missing_foreign_state_requires_reviewed_own_roster_name(db, pinned, region, expected):
    db.execute("""UPDATE tax_roster SET state=NULL;
                  UPDATE organizations SET state=NULL;
                  ALTER TABLE claims ADD COLUMN claim_source VARCHAR""")
    db.execute("UPDATE irs SET region=?", [region])
    if pinned:
        db.execute("INSERT INTO claims VALUES ('ein','030422537',NULL,NULL,'comment-nonprofits@1')")
    comment_tax.build(db)
    assert db.execute("SELECT org_id FROM tax_evidence WHERE locator->>'record'='current'").fetchone() == (expected,)


@pytest.mark.parametrize("change,expected", [
    ("", "org:100"),
    ("DELETE FROM labels", None),
    ("UPDATE identifiers SET org_id='org:other' WHERE source_system='sam'", None),
    ("UPDATE claims SET claim_source='unreviewed'", None),
    ("INSERT INTO labels VALUES ('organization','org:other','River Valley Foundation')", None)
])
def test_only_reviewed_incumbent_with_uncontested_alias_can_use_different_registration(db, change, expected):
    db.execute("""UPDATE organizations SET canonical_name='Prior Regional Name', state='NY';
                  INSERT INTO identifiers VALUES ('organization','sam','registered','org:100',NULL,NULL);
                  ALTER TABLE claims ADD COLUMN claim_source VARCHAR;
                  INSERT INTO claims VALUES ('ein','030422537','sam','registered','comment-nonprofits@1')""")
    if change:
        db.execute(change)
    comment_tax.build(db)
    assert db.execute("SELECT org_id FROM tax_evidence WHERE locator->>'record'='current'").fetchone() == (expected,)


@pytest.mark.parametrize("status,reason,expected", [
    ("duplicate", "duplicate", "org:100"), ("duplicate", "merger", None),
    ("inactive", "duplicate", None), ("active", "duplicate", None),
])
def test_only_an_explicit_duplicate_redirect_can_share_a_tax_label(db, status, reason, expected):
    db.execute("INSERT INTO labels VALUES ('organization','org:old','River Valley Foundation')")
    db.execute("INSERT INTO organizations VALUES ('org:old','River Valley Foundation','CA',?,'publishable')", [status])
    db.execute("INSERT INTO entity_redirects VALUES ('org:old','org:100',?,'organization')", [reason])
    comment_tax.build(db)
    assert db.execute("SELECT org_id FROM tax_evidence WHERE locator->>'record'='current'").fetchone() == (expected,)


def test_prior_reviewed_primary_filer_without_a_us_state(db):
    db.execute("""UPDATE tax_roster SET state=NULL;
                  UPDATE organizations SET state=NULL;
                  UPDATE irs SET region=NULL;
                  ALTER TABLE claims ADD COLUMN claim_source VARCHAR;
                  INSERT INTO claims VALUES ('ein','030422537',NULL,NULL,'comment-organizations@1')""")
    comment_tax.build(db)
    assert db.execute("SELECT org_id FROM tax_evidence WHERE locator->>'record'='current'").fetchone() == ("org:100",)


def test_article_change_keeps_the_documented_declaration_after_issuance(db):
    db.execute("""UPDATE irs SET value='The River Valley Foundation FKA River Valley Foundation'
                  WHERE locator='change';
                  UPDATE irs SET value='River Valley Foundation' WHERE locator='old'""")
    comment_tax.build(db)
    assert db.execute("""SELECT org_id,locator->>'declaration' FROM tax_evidence
                         WHERE locator->>'record'='old'""").fetchone() == ("org:100", "change")
