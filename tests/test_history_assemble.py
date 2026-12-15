import json

import pytest

from spicyentities.history.assemble import association_sql, install_alias_guard
from spicyentities.history.catalog import payload
from spicyentities.history.runner import connect, digest


def test_associations_without_backdating(tmp_path):
    with connect(tmp_path / "work") as db:
        install_alias_guard(db)
        db.execute("create temp table reuse(source_id varchar)")
        db.execute("""create table owners (source_system varchar,source_id varchar,org_id varchar,
                   valid_from date, valid_through date)""")
        db.execute("""insert into owners values
             ('sam','A','org1',null,null),('sec','B','org2','2021-01-01','2021-12-31'),
             ('ein','C','org3','2021-01-01','2021-12-31')""")
        db.execute("""create temp view facts as select *,NULL::VARCHAR AS role, NULL::VARCHAR AS value, NULL::VARCHAR AS scope, NULL::VARCHAR AS relationship_type,
            NULL::VARCHAR AS event_id, CASE WHEN kind='creation' THEN date '1980-01-01' END AS valid_from,
            CASE WHEN kind='creation' THEN date '1980-01-01' END AS valid_through from (values
            ('sam','A','held_ambiguous_party',date '2021-03-01',null),
            ('sam','A','name',date '2021-03-01',null),
            ('sec','B','name',date '2021-01-01',date '2021-12-31'),
            ('sec','B','name',date '2021-01-01',date '2022-01-01'),
            ('sec','B','creation', date '2021-05-01', NULL),
            ('ein','C','name',date '2021-01-01',null),
            ('ein','D','name',date '2021-01-01',null),
            ('ein','D','hold',NULL,NULL)
        ) as tab(source_system,source_id,kind,observed_on,observed_through)""")
        assert sorted(row[0] for row in db.execute("select basis from ("+association_sql()+")").fetchall()) == [
            "dated_owner", "held", "held", "identifier_only", "identifier_only", "identifier_only", "source_only", "source_only"]


def test_manifest_refusal_and_coverage(tmp_path):
    assert json.loads(payload(None,None))["coverage"] == "catalog_events_only"
    p = tmp_path / "history.json"
    p.write_text("{}")
    with pytest.raises(ValueError, match="Unknown history"):
        payload(p, digest(p))
    with pytest.raises(ValueError, match="Changed history"):
        payload(p, "a"*64)
    with pytest.raises(ValueError, match="requires both"):
        payload(p,None)


def test_older_catalog_alias_rules(tmp_path):
    with connect(tmp_path / "work") as db:
        install_alias_guard(db)
        db.execute("create temp table reuse(source_id varchar)")
        db.execute('''create table owners as select 'spicyentities' as source_system, 'org:1' as source_id,
            'org:1' as org_id, null::date valid_from, null::date valid_through''')
        db.execute('''create view facts as select *, NULL::VARCHAR AS scope, NULL::VARCHAR AS relationship_type,
            NULL::VARCHAR AS event_id, NULL::date AS observed_on, NULL::date AS observed_through from owners
            cross join (values ('alias','alias','American College'),('alias','short','HD'),
             ('alias','matching_alias','Association of'), ('trade_name','dba','Department of the Interior'), ('alias','alias','North Street College'),
             ('name','canonical','American College')) t(kind,role,value)''')
        assert db.execute("select role,value from ("+association_sql()+") where basis='catalog' order by role").fetchall()==[
            ('alias','North Street College'), ('canonical','American College')]
