"""Independent controls for hearing references in the private comment reader."""

import json
from datetime import date

import duckdb
import pytest

from spicyentities import comment_congress
from spicyentities.nonprofit_review import _BRIDGE_MACROS


@pytest.fixture
def con():
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute(_BRIDGE_MACROS)
        db.execute("""
            CREATE TABLE g_organizations AS SELECT 'agency' AS org_id, 'Justice Department' AS display_name,
              'fr_agency:268' AS anchor, false AS has_conflict, 'government' AS kind,
              3 AS file_row_number, repeat('a',64) AS file_sha256;
            CREATE TABLE g_organization_ids AS SELECT 'agency' AS org_id, 'fr_agency' AS scheme, '268' AS value;
            CREATE TABLE identifiers AS SELECT 'organization' AS entity_kind,
              'federal_register_agency' AS source_system,'268' AS source_identifier,
              'org:one' AS org_id, NULL::DATE AS valid_from, NULL::DATE AS valid_through;
            CREATE TABLE organizations AS SELECT 'org:one' AS org_id, 'Justice Department' AS canonical_name,
              'active' AS status, 'publishable' AS audience, 'federal_agency' AS org_kind;
            CREATE TABLE labels AS SELECT 'organization' AS entity_kind,'org:one' AS entity_id,
              'Justice Department' AS label;
            CREATE TABLE review_queue(left_source_system VARCHAR,left_source_identifier VARCHAR,
              right_source_system VARCHAR,right_source_identifier VARCHAR);
            CREATE TABLE g_meetings AS SELECT 55 AS event_id, DATE '2011-04-07' AS meeting_date, false AS not_held;
            CREATE TABLE g_detail(package_id VARCHAR, witness_keys VARCHAR[], document_date DATE,
              document_date_source VARCHAR, document_date_status VARCHAR, hidden BOOLEAN, removed_on DATE);
            CREATE TABLE g_witnesses AS SELECT 'w1' AS witness_key, 'U.S. Department of Justice' AS organization,
              'U.S. Department of Justice, Local Office' AS on_behalf_of, 55 AS event_id, 'CHRG-1' AS package_id,
              'Identity never forwarded' AS name, unhex(repeat('d',64)) AS record_sha, true AS testified,
              NULL::VARCHAR AS retirement_status, NULL::VARCHAR AS superseded_by, 'listed' AS listing_status;
            ALTER TABLE g_witnesses ADD COLUMN source VARCHAR DEFAULT 'mods';
            ALTER TABLE g_witnesses ADD COLUMN source_locator VARCHAR DEFAULT 'mods:witness[1]';
            CREATE TABLE g_ct_appearances AS
              SELECT source,record_sha,package_id,0 AS file_row_number,NULL::VARCHAR[] AS held_dates,
                  [struct_pack(source_locator:=source_locator,organization:=organization,
                               on_behalf_of:=on_behalf_of)] AS appearances FROM g_witnesses;
            CREATE TABLE g_witness_organizations AS
              SELECT 'agency' AS org_id,witness_key,organization AS raw_text,'organization' AS field,
                'registry' AS method,'refspec:fr:268' AS evidence,1 AS file_row_number,repeat('b',64) AS file_sha256
              FROM g_witnesses;
            INSERT INTO g_witness_organizations
              SELECT 'agency',witness_key,on_behalf_of,'on_behalf_of','registry','refspec:fr:268',2,repeat('b',64)
              FROM g_witnesses;
        """)
        yield db


def test_exact_national_alias_preserves_witness_role_and_separates_local_unit(con):
    summary = comment_congress.build(con)
    assert summary["appearances"] == 2 and summary["aliases"] == 1
    actual = con.execute("""SELECT system,source_id,role,start_on,end_on,org_id,tier
                          FROM congress_evidence ORDER BY role""").fetchall()
    day = date(2011, 4, 7)
    assert actual == [
        ("ct_org", "agency", "directory", None, None, "org:one", "catalog"),
        ("ct_org", "agency", "registry_alias", None, None, "org:one", "catalog"),
        ("ct_witness_org", "w1:witness_on_behalf_of", "witness_on_behalf_of", day, day, None, "source"),
        ("ct_org", "agency", "witness_organization", day, day, "org:one", "catalog"),
    ]
    loc, = con.execute("SELECT locator FROM congress_evidence WHERE role='witness_on_behalf_of'").fetchone()
    assert "Identity never forwarded" not in loc
    evidence = json.loads(loc)
    assert evidence["record"] == "g_witness_organizations:2"
    assert evidence["fr_agency"] is None and evidence["anchor"] is None
    assert evidence["source_sha256"] == "b"*64 and evidence["record_sha"] == "d"*64


@pytest.mark.parametrize("mutation", [
    "UPDATE g_organizations SET has_conflict=true",
    "UPDATE organizations SET status='merged'",
    "UPDATE organizations SET audience='internal_evidence_only'",
    "UPDATE identifiers SET valid_from='2022-01-01'",
    "UPDATE identifiers SET valid_through='1999-12-31'",
    "UPDATE organizations SET canonical_name='Justice Department South Office'",
    "INSERT INTO review_queue VALUES ('federal_register_agency','268',NULL,NULL)",
    "INSERT INTO g_organizations SELECT * REPLACE ('other' AS org_id,'bag:other' AS anchor) FROM g_organizations; "
    "INSERT INTO g_organization_ids VALUES ('other','fr_agency','268')",
    "INSERT INTO g_organization_ids VALUES ('agency','wikidata','Q12'); "
    "INSERT INTO identifiers VALUES ('organization','wikidata_org','Q12','org:two',NULL,NULL)",
])
def test_conflicts_namesakes_and_out_of_period_keys_give_no_catalog_id(con, mutation):
    con.execute(mutation)
    comment_congress.build(con)
    assert con.execute("SELECT count(org_id) FROM congress_evidence").fetchone() == (0,)


@pytest.mark.parametrize("mutation", [
    "UPDATE g_witnesses SET superseded_by='w2'",
    "UPDATE g_witnesses SET retirement_status='retired'",
    "UPDATE g_meetings SET not_held=true",
    "UPDATE g_witness_organizations SET method='token_bag'",
    "UPDATE g_witness_organizations SET evidence='refspec:fr:999'",
    "INSERT INTO g_detail VALUES ('CHRG-1',['w1'],'2010-09-04','content','accepted',false,NULL)",
    "INSERT INTO labels VALUES ('organization','org:namesake','U.S. Department of Justice')",
    "UPDATE g_witnesses SET organization='Department of Justice'; "
    "UPDATE g_witness_organizations SET raw_text='Department of Justice' WHERE field='organization'",
])
def test_no_cross_unit_or_unsupported_appearance_alias(con, mutation):
    con.execute(mutation)
    comment_congress.build(con)
    assert con.execute("SELECT role FROM congress_evidence WHERE org_id IS NOT NULL").fetchall() == [("directory",)]


def test_unlinked_qid_keeps_only_observed_package_day(con):
    con.execute("""
        DELETE FROM identifiers;
        UPDATE g_organizations SET anchor='wikidata:Q42';
        UPDATE g_organization_ids SET scheme='wikidata',value='Q42';
        UPDATE g_witnesses SET event_id=NULL;
        INSERT INTO g_detail VALUES ('CHRG-1',['w2'],'2015-06-07','content','accepted',false,NULL),
          ('CHRG-0',['w1'],'2014-06-07','content','accepted',false,NULL),
          ('CHRG-1',['w1'],'2010-06-17','content','accepted',false,NULL);
    """)
    assert comment_congress.build(con)["qids"] == 1
    assert con.execute("""SELECT locator->>'qid',org_id,start_on,end_on FROM congress_evidence
                          WHERE role='directory'""").fetchone() == ("Q42", None, None, None)
    assert con.execute("""SELECT DISTINCT start_on,end_on FROM congress_evidence
                          WHERE role LIKE 'witness_%'""").fetchall() == [(date(2010, 6, 17),)*2]


@pytest.mark.parametrize("mutation", [
    "DELETE FROM g_witnesses",
    "DELETE FROM g_ct_appearances",
    "UPDATE g_witnesses SET on_behalf_of='Edited after grouping'",
    "INSERT INTO g_witnesses SELECT * FROM g_witnesses",
    "INSERT INTO g_organization_ids VALUES ('absent','wikidata','Q123')",
])
def test_changed_or_missing_source_refuses_run(con, mutation):
    con.execute(mutation)
    with pytest.raises(ValueError, match="Inconsistent Congressional"):
        comment_congress.build(con)


def test_contact_fields_never_used_as_names(con):
    con.execute("""
        UPDATE g_witnesses SET organization='private@invalid.example';
        UPDATE g_witness_organizations SET raw_text='private@invalid.example' WHERE field='organization';
    """)
    stats = comment_congress.build(con)
    assert stats["withheld"] == 1
    assert con.execute("SELECT count(*) FROM congress_evidence WHERE contains(name,'@')").fetchone() == (0,)


def test_directory_and_grouped_text_agree_but_original_names_a_local_office(con):
    con.execute("""
        UPDATE g_ct_appearances SET appearances=[struct_pack(
          source_locator:='mods:witness[1]', organization:='Local Office, U.S. Department of Justice',
          on_behalf_of:='U.S. Department of Justice, Local Office')];
    """)
    assert comment_congress.build(con)["aliases"] == 0
    assert con.execute("""SELECT org_id,tier,locator->>'reason' FROM congress_evidence
                          WHERE role='witness_organization'""").fetchone() == (
        None, "review", "changed_source_field",
    )


def test_multiple_hearing_days_do_not_form_a_range(con):
    con.execute("""
        UPDATE g_witnesses SET event_id=NULL;
        UPDATE g_ct_appearances SET held_dates=['2011-04-01','2011-04-07'];
        INSERT INTO g_detail VALUES ('CHRG-1',['w1'],'2011-04-01','content','accepted',false,NULL);
    """)
    assert comment_congress.build(con)["dated"] == 0
