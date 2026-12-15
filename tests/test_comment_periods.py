"""Local history evidence can only retrieve a previously reviewed spelling."""

import json
import os
from datetime import date
from types import SimpleNamespace

import duckdb
import pytest

from spicyentities import comment_follow, comment_periods
from spicyentities.history.runner import digest


def test_profile_follows_the_selected_catalog_and_checks_inputs(tmp_path, monkeypatch):
    state = tmp_path / "state"
    run = state / "runs/checked"
    (run / "labels").mkdir(parents=True)
    selected = state / "selection.json"
    selected.write_text(json.dumps({"run": "checked", "pins": "one"}))
    catalog = tmp_path / "generation/catalog"
    catalog.mkdir(parents=True)
    lock = catalog / "catalog.lock.json"
    lock.write_text("release")
    current = tmp_path / "current"
    current.symlink_to(catalog)
    (catalog.parent / "data").mkdir()
    (catalog.parent / "data/release-summary.json").write_text(json.dumps({"catalogDir": str(current)}))
    manifest = run / "labels/manifest.json"
    manifest.write_text(json.dumps({"selected": "v45", "inputs": {
        "v45": {"catalog": str(catalog), "lock_sha256": digest(lock)}}}))
    (run / "pins.json").write_text(json.dumps({"id": "one", "entities": {"manifest_sha256": digest(manifest)}}))
    settings = tmp_path / "config.json"
    history = tmp_path / "history.json"
    inputs = tmp_path / "sources.json"
    inputs.write_text("{}")
    history.write_text(json.dumps({"inputs_sha256": digest(inputs)}))
    settings.write_text(json.dumps({
        "history": str(history), "history_sha256": digest(history), "inputs": str(inputs),
        "registrations": str(inputs), "registrations_sha256": digest(inputs),
        "state": str(state), "python": str(tmp_path), "matcher": str(tmp_path), "spicygov": str(tmp_path),
        "paths": {"SPICYENTITIES_LEDGER_STORE": str(tmp_path), "DDK_DOCSPEC_BINARY": str(tmp_path)},
    }))
    monkeypatch.setenv("SPICYENTITIES_REFRESH_CONFIG", str(settings))
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", str(catalog))
    monkeypatch.delenv("DDK_DOCSPEC_BINARY", raising=False)
    with comment_follow.local_paths():
        assert os.environ["DDK_DOCSPEC_BINARY"] == str(tmp_path)
        assert os.environ["SPICYENTITIES_LEDGER_STORE"] == str(catalog)
    assert "DDK_DOCSPEC_BINARY" not in os.environ
    assert comment_follow.profile(settings)["previous_output"] == current
    lock.write_text("another release")
    with pytest.raises(ValueError, match="generation changed"):
        comment_follow.profile(settings)
    inputs.write_text("changed")
    with pytest.raises(ValueError, match="Changed registrations"):
        comment_follow.profile(settings)


def test_periods_preserve_roles_conflicts_missing_quarters_and_terminations(tmp_path, monkeypatch):
    def sources(config, con):
        con.execute("""
            CREATE TABLE tax(source_id VARCHAR,source_system VARCHAR,role VARCHAR,kind VARCHAR,value VARCHAR);
            INSERT INTO tax VALUES ('777','ein','filer','name','Contested Association');
            CREATE TABLE filings(filing_uuid VARCHAR,client_id VARCHAR,registrant_id VARCHAR,
                client_name VARCHAR,registrant_name VARCHAR,filing_year INT,filing_period VARCHAR,
                termination_date DATE,filing_type VARCHAR);
            INSERT INTO filings VALUES
              ('a','1','11','North League','Firm',2001,'mid_year',NULL,'M'),
              ('b','1','11','North League','Firm',2008,'second_quarter','2008-06-09','2T'),
              ('reg','1','11','North League','Firm',2008,'third_quarter',NULL,'RR'),
              ('c','1','11','Current League (FKA North League)','Firm',2009,'fourth_quarter',NULL,'Q4'),
              ('d','1','11','Contested Association','Firm',2016,'fourth_quarter',NULL,'Q4'),
              ('e','2','12','State Club','Firm',2016,'fourth_quarter',NULL,'Q4'),
              ('f','1','11','Unapproved','Firm',2021,'fourth_quarter',NULL,'Q4'),
              ('g','1','11','North League','Firm',2099,'fourth_quarter',NULL,'Q4');
            CREATE TABLE clients AS FROM (VALUES ('1','11','NC'),('2','12','VA')) t(client_id,registrant_id,state);
            CREATE TABLE cycles AS FROM (VALUES ('C1',2004,'North League'),('C1',2008,'Current League'),
              ('C2',2002,'North League'),('C3',2010,'State Club')) t(committee_id,cycle,connected_organization_name);
            CREATE TABLE owners AS FROM (VALUES ('o1','111','Current League','North League'),
                ('o2','222','Updated Association','Contested Association'),
                ('o3','333','Different Club','State Club'),
                ('o4','444','New Business','Unapproved')) t(org_id,ein,canonical_name,old_name);
        """)
        linked = tmp_path / "tables/linked"
        linked.mkdir(parents=True)
        for name, sql in {
            "organizations": """SELECT org_id,canonical_name,'NC' AS state,'publishable' AS audience,
                                       'organization' AS org_kind,'active' AS status FROM owners""",
            "entity-identifiers": "SELECT org_id,'ein' AS source_system,ein AS source_identifier FROM owners",
            "entity-labels": """SELECT org_id AS entity_id,'organization' AS entity_kind,'former' AS label_kind,
                                old_name AS label, 0 AS tenure, DATE '2018-01-01' AS valid_from,
                                DATE '2018-12-31' AS valid_through FROM owners""",
        }.items():
            con.execute(f"COPY ({sql}) TO ? (FORMAT parquet)", [str(linked / (name + ".parquet"))])
        return {"cycles": "f", "filings": "l", "clients": "c"}

    monkeypatch.setattr(comment_periods, "sources", sources)
    reviewed = [{"ein": ein, "internal": False, "labels": [("former", name, "2018-01-01", "2018-12-31")]}
                for ein, name in [("111", "North League"), ("222", "Contested Association"), ("333", "State Club")]]
    release = SimpleNamespace(data_dir=tmp_path, lock_sha256="lock")
    report = comment_periods.collect({}, release, tmp_path / "out", reviewed)
    assert report["held"] == {"multiple_filers": 1, "unconfirmed_region": 1, "outside_period": 1}
    rows = duckdb.read_parquet(str(tmp_path / "out/reported-periods.parquet"))
    assert rows.project("org_id,locator,period_start,period_end").order("period_start").fetchall() == [
        ("o1", "a", date(2001, 1, 1), date(2001, 6, 30)),
        ("o1", "C1/2004", date(2003, 1, 1), date(2004, 12, 31)),
        ("o1", "b", date(2008, 4, 1), date(2008, 6, 9)),
        ("o1", "c", date(2009, 10, 1), date(2009, 12, 31)),
    ]



def test_private_mailbox_requires_an_own_return_roster_and_reviewed_spelling():
    own = {"name": "Example Transit League PMB # 106", "ein": "001", "filing_id": "filing",
           "member_sha256": "sha256:member", "period_begin": "2024-01-01", "period_end": "2024-12-31"}
    row = {"internal": False, "ein": "001", "roster": {"name": "EXAMPLE TRANSIT LEAGUE"},
           "labels": [("former", "Example Transit League", "2018-01-01", "2018-12-31")], "returns": [own]}
    accepted, = comment_periods.mailbox_returns([row])
    assert accepted["period_start"] == date(2024, 1, 1) and accepted["period_end"] == date(2024, 12, 31)
    assert accepted["raw_name"] == own["name"] and accepted["locator"] == "filing"
    for change in ({"ein": "002"}, {"labels": []}, {"roster": {"name": "Different League"}},
                   {"returns": [{**own, "period_end": None}]},
                   {"returns": [{**own, "name": "Example Transit League PMB # 106 Foundation"}]}):
        assert not list(comment_periods.mailbox_returns([{**row, **change}]))
