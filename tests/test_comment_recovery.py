"""Cross-check private reference evidence with distinct owners, roles and dates."""

import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from spicyentities import comment_follow, comment_recovery as recovery
from spicyentities.history.runner import digest


def _config(tmp_path):
    prior = tmp_path / "review.parquet"
    prior.write_bytes(b"earlier decisions")
    path = tmp_path / "private.json"
    path.write_text(json.dumps({
        "example": "preserved", "prior_tax_review": {"path": str(prior), "sha256": digest(prior)}
    }))
    return {"recovery": str(path), "recovery_sha256": digest(path), "history_sha256": "history"}


def _fixture(con, config, release, prior):
    con.execute("""
        CREATE TABLE identifiers(source_system VARCHAR, source_identifier VARCHAR,
                                 org_id VARCHAR, valid_from DATE, valid_through DATE);
        INSERT INTO identifiers VALUES
            ('ipeds_unitid_previous','101','prior',NULL,'2021-12-31'),
            ('ipeds_unitid','101','successor','2022-01-01',NULL),
            ('ipeds_unitid','102','partial','2021-07-01',NULL),
            ('sam','sam1','austin',NULL,NULL), ('sam','sam2','closed',NULL,'2020-01-01'),
            ('ein','100000007','claimed',NULL,NULL);
        CREATE TABLE organizations AS FROM (VALUES
            ('austin','The City of Austin'), ('closed','Former Registrant')
        ) t(org_id, canonical_name);
        CREATE TABLE labels AS FROM (VALUES ('organization','Prior School Name')) t(entity_kind,label);
        CREATE TABLE claims AS FROM (VALUES ('ein','100000008','sam','sam1'))
            t(source_system,source_identifier,holder_system,holder_identifier);
        CREATE TABLE review_queue AS FROM (VALUES ('sam','sam1','ein','100000012'))
            t(left_source_system,left_source_identifier,right_source_system,right_source_identifier);
        CREATE TABLE prior_review AS FROM (VALUES ('100000009','earlier spelling'),('100000099','held under review'))
            t(own_ein,name_key);
        CREATE TABLE education AS
            SELECT unit AS source_id, yr AS raw_time, school AS value, 'hd' AS source_sha256, 'row' AS locator,
                   'name' AS kind, 'institution' AS role, 'ipeds_unitid' AS source_system, basis AS date_basis,
                   IF(unit='101','CA',NULL) AS region,
                   IF(unit='101' AND yr='2021','01234-0123',NULL) AS postal_code
            FROM (VALUES
                ('101','2021','Mills College','ipeds_directory_year'),
                ('101','2022','Mills College at Northeastern','ipeds_directory_year'),
                ('102','2021','Partial Year','ipeds_directory_year'),
                ('103','2021','Mills College','ipeds_directory_year'),
                ('101',NULL,'Snapshot','scorecard_snapshot')
            ) t(unit,yr,school,basis);
        CREATE TABLE sam AS
            SELECT uei AS source_id, division AS value, 'sam' AS source_sha256, 'entry' AS locator,
                   'name' AS kind, 'division' AS role, 'sam' AS source_system, source,
                   DATE '2023-10-03' AS observed_on, NULL::DATE AS observed_through
            FROM (VALUES
                ('sam1','Transportation Public Works Department','sam:entityData'),
                ('sam1','The CITY of Austin.','sam:entityData'),
                ('sam1','Historical Austin Registrant','sam:entityData'),
                ('sam1','Separate spending unit','recipient'),
                ('sam2','Expired at observation','sam:entityData')
            ) t(uei,division,source);
        -- The source legal name can differ from the catalog's current canonical name.
        INSERT INTO sam SELECT DISTINCT * REPLACE ('legal' AS role,
            'Historical AUSTIN Registrant.' AS value) FROM sam;
        CREATE TABLE irs AS
            SELECT ein AS source_id, 'ein' AS source_system, 'name' AS kind, n AS value, role,
                   CASE WHEN role='filer' THEN 'tax_period' ELSE 'snapshot' END AS date_basis,
                   CASE WHEN role='filer' THEN 'own_return' ELSE 'roster' END AS scope,
                   DATE '2020-01-01' AS observed_on, DATE '2020-12-31' AS observed_through,
                   role AS source_sha256, 'id-' || ein AS locator
            FROM (VALUES
                ('100000001','First & Second Association'), ('100000002','Grant Only Association'),
                ('100000003','Two Competing Filers'), ('100000004','Two Competing Filers'),
                ('100000005','Other Grant Number'), ('100000006','Prior School Name'),
                ('100000007','Known Tax Owner'), ('100000008','Pending Claim Association'),
                ('100000009','Changed Name Holder'), ('100000010','Held Under Review'),
                ('100000011','Missing Return Period'), ('100000012','Outstanding Queue Entry'),
                ('100000013','Own Return Only'), ('100000014','Wrong Return Name'),
                ('100000015','Reversed Date Association'), ('999999999','Fake Tax Number')
            ) t(ein,n) CROSS JOIN (VALUES ('roster_organization'),('filer')) r(role);
        DELETE FROM irs WHERE source_id='100000013' AND role='roster_organization';
        UPDATE irs SET role='reported_recipient' WHERE source_id='100000002' AND role='filer';
        UPDATE irs SET role='reported_recipient', source_id='900000005' WHERE source_id='100000005' AND role='filer';
        INSERT INTO irs SELECT * REPLACE ('filer' AS role,'100000005' AS source_id)
            FROM irs WHERE source_id='900000005';
        UPDATE irs SET observed_through=NULL WHERE source_id='100000011';
        UPDATE irs SET observed_through='2019-12-31' WHERE source_id='100000015';
        UPDATE irs SET value='Another Organization Entirely' WHERE source_id='100000014' AND role='filer';
        UPDATE irs SET value='First AND Second Association' WHERE source_id='100000001' AND role='filer';
        INSERT INTO irs SELECT * REPLACE (DATE '2022-01-01' AS observed_on,DATE '2022-12-31' AS observed_through,
                                         'second-return' AS locator)
            FROM irs WHERE source_id='100000001' AND role='filer';
    """)


def test_writes_only_dated_owners_distinct_units_and_uncontested_returns(tmp_path, monkeypatch):
    monkeypatch.setattr(recovery, "_sources", _fixture)
    out = tmp_path / "out"
    job = recovery.collect(_config(tmp_path), SimpleNamespace(lock_sha256="catalog"), out)
    assert set(job) == {"example", "references"} and job["example"] == "preserved"
    receipt = json.loads((out / "references.json").read_bytes())
    assert receipt["counts"] == {"school_names": 4, "divisions": 1, "nonprofit_names": 2}
    assert receipt["references"] == job["references"]
    for ref in job["references"].values():
        assert digest(ref["path"]) == ref["sha256"]
        assert Path(ref["path"]).stat().st_mode & 0o077 == 0
    assert duckdb.read_parquet(out / "school_names.parquet").project("unit,yr,org_id").order("unit,yr").fetchall() == [
        ("101", 2021, "prior"), ("101", 2022, "successor"), ("102", 2021, None), ("103", 2021, None)]
    locations = duckdb.read_parquet(out / "school_names.parquet")
    assert locations.filter("unit='101'").order("yr").project("region,postal_code").fetchall() == [
        ("CA", "01234-0123"), ("CA", None)]
    assert duckdb.read_parquet(out / "divisions.parquet").fetchall() == [
        ("austin", "sam1", "Transportation Public Works Department", "sam", "entry", date(2023, 10, 3), None)]
    nonprofit = duckdb.read_parquet(out / "nonprofit_names.parquet")
    assert "org_id" not in nonprofit.columns
    assert nonprofit.order("start_on").project("ein,year(start_on),year(end_on),locator,roster_sha256").fetchall() == [
        ("100000001", 2020, 2020, "id-100000001", "roster_organization"),
        ("100000001", 2022, 2022, "second-return", "roster_organization"),
    ]


def test_recovery_pins_settings_and_rejects_prior_changes_or_prebuilt_output(tmp_path):
    config = _config(tmp_path)
    with pytest.raises(ValueError, match="digest"):
        recovery.settings({"recovery": config["recovery"]})
    path = Path(config["recovery"])
    spec = recovery.settings(config)
    Path(spec["prior_tax_review"]["path"]).write_bytes(b"changed")
    with pytest.raises(ValueError, match="prior tax review"):
        recovery.settings(config)
    path.write_text(json.dumps({**spec, "references": {}}))
    with pytest.raises(ValueError, match="Changed history"):
        recovery.settings(config)
    with pytest.raises(ValueError, match="generated references"):
        recovery.settings({**config, "recovery_sha256": digest(path)})


def test_preflight_and_ordinary_follow_send_private_references(tmp_path, monkeypatch):
    config = _config(tmp_path)
    history = tmp_path / "history.json"
    empty = tmp_path / "empty"
    empty.write_text("{}")
    history.write_text(json.dumps({"inputs_sha256": digest(empty)}))
    profile = tmp_path / "profile.json"
    profile.write_text(json.dumps({
        **config, "history": str(history), "history_sha256": digest(history), "inputs": str(empty),
        "registrations": str(empty), "registrations_sha256": digest(empty), "python": sys.executable,
        "spicygov": str(tmp_path), "state": str(tmp_path), "matcher": str(tmp_path),
    }))
    monkeypatch.setattr(comment_follow, "previous_catalog", lambda state: tmp_path)
    monkeypatch.setattr(comment_follow.bundles, "load_pins", lambda: {})
    monkeypatch.setattr(comment_follow.comment_organizations, "decisions", lambda pins: [])
    monkeypatch.setattr(comment_follow, "registrations", lambda *args: {})
    monkeypatch.setattr(recovery, "_sources", _fixture)
    monkeypatch.setattr("spicyentities.comment_periods.collect",
                        lambda *a: (a[2] / "reported-periods.parquet").write_bytes(b"periods"))

    def run(args, **kwargs):
        job = json.loads(Path(args[-1]).read_text())
        payload = job["recovery"]
        assert set(payload) == {"example", "references"}
        assert set(payload["references"]) == {"divisions", "school_names", "nonprofit_names"}
        assert job["lock"] == "catalog" and job["state"] == str(tmp_path)
        return SimpleNamespace(returncode=0, stdout='{"links": 1}')

    monkeypatch.setattr(comment_follow.subprocess, "run", run)
    release = SimpleNamespace(lock_sha256="catalog", catalog_dir=tmp_path)
    response = comment_follow.follow(comment_follow.profile(profile), release, tmp_path)
    assert response["comments"] == {"links": 1}
    Path(config["recovery"]).write_text("{}")
    with pytest.raises(ValueError, match="Changed history"):
        comment_follow.profile(profile)


def test_private_directory_and_selected_history_are_required(tmp_path, monkeypatch):
    config = _config(tmp_path)
    public = tmp_path / "shared"
    public.mkdir()
    public.chmod(0o755)
    with pytest.raises(ValueError, match="private directory"):
        recovery.collect(config, SimpleNamespace(), public)
    info = tmp_path / "history.json"
    info.write_text("{}")
    config.update(history=str(info), history_sha256=digest(info))
    writes = []

    def reject(con, release, sha):
        writes.append(sha)
        raise ValueError("Catalog and comment history disagree")

    monkeypatch.setattr(recovery, "_catalog", reject)
    out = tmp_path / "private"
    with pytest.raises(ValueError, match="disagree"):
        recovery.collect(config, SimpleNamespace(), out)
    assert writes == [digest(info)]
    assert not (out / "references.json").exists()


def test_raw_xml_and_table_periods_stay_visible_but_unrelated_reports_do_not():
    with duckdb.connect() as con:
        _fixture(con, None, None, None)
        con.execute(recovery._BRIDGE_MACROS)
        con.execute("""
            INSERT INTO irs SELECT irs.* REPLACE (variant AS scope, variant AS locator)
            FROM irs CROSS JOIN (VALUES ('own_return_990'), ('own_return_990EZ'),
                ('own_return_990PF'), ('own_return_990T'), ('own_return_unknown'), ('political_organization'),
                ('third_party')) forms(variant)
            WHERE source_id='100000001' AND role='filer' AND locator='second-return';
            INSERT INTO irs SELECT * REPLACE ('irs_insert' AS date_basis, 'registration' AS locator)
            FROM irs WHERE locator='second-return';
            UPDATE irs SET scope='own_return_990EZ', value='WEST MICHIGAN FOOD PROCESSING ASSOCIATION'
              WHERE source_id='100000013';
            INSERT INTO irs SELECT * REPLACE ('roster' AS scope, 'roster_organization' AS role,
                'snapshot' AS date_basis, 'roster-row' AS locator)
            FROM irs WHERE source_id='100000013';
        """)
        output = con.sql(recovery._NONPROFITS).project("ein,locator").fetchall()
        assert sorted(output) == [
            ("100000001", "id-100000001"), ("100000001", "own_return_990"),
            ("100000001", "own_return_990EZ"), ("100000001", "own_return_990PF"),
            ("100000001", "own_return_990T"), ("100000001", "second-return"),
            ("100000013", "id-100000013"),
        ]
