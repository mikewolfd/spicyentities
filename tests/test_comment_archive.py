"""Year and identifier boundaries of the private organization history."""

import json
from types import SimpleNamespace

import duckdb
import pytest

from spicyentities import comment_archive as archive, comment_registries as registry
from spicyentities.history.runner import digest


def test_registry_rows_are_observations_not_shared_party_keys():
    with duckdb.connect() as con:
        con.execute("""
          CREATE TABLE d_cms_medicare_provider AS
          SELECT '1234567890' AS npi,'Family Clinic' AS last_or_organization_name,
             t AS entity_type,f AS first_name,2022 AS benefit_year,'sha' AS file_sha256,11 AS file_row_number,
             '{"Rndrng_NPI":"1234567890","Rndrng_Prvdr_Last_Org_Name":"Family Clinic"}' AS raw_row_json
          FROM (VALUES ('O',NULL),('I',NULL),('O','Personal')) f(t,f);
          CREATE TABLE d_fara_foreign_principals AS SELECT '12' AS registration_number,'record-id' AS source_record_id,
              'Research Institute' AS principal_name,'{"Foreign_principal":"Research Institute"}' AS raw_fields_json,
              NULL AS registration_date,NULL AS termination_date,2 AS file_row_number,'sha' AS file_sha256;
        """)
        assert con.execute("SELECT source_id,year(start_on),year(end_on) FROM (" + registry._health()[0] + ")").fetchall() == [
            ("1234567890", 2022, 2022)]
        assert con.execute("SELECT source_id,tier FROM (" + registry._foreign()[1] + ")").fetchall() == [
            ("record-id", "review")]


def test_complete_pins_empty_changed_and_invalid_evidence(tmp_path, monkeypatch):
    def build(con):
        con.execute("""CREATE TEMP TABLE tax_evidence AS
                   SELECT 'ein' AS system,'123456789' AS source_id,'Example Office' AS name,
                   'filer' AS role,DATE '2018-01-01' AS start_on,DATE '2017-12-31' AS end_on,
                   NULL::VARCHAR AS org_id,'source' AS tier,'{}' AS locator""")

    module = SimpleNamespace(INPUTS=("empty",), build=build)
    monkeypatch.setattr(archive, "modules", lambda: {"tax": module})
    with duckdb.connect() as con:
        p = tmp_path / "data.parquet"
        con.sql("SELECT 1 AS x WHERE false").write_parquet(str(p))
        manifest = tmp_path / "inputs.json"
        job = {"source_names": True}

        def pin(files):
            manifest.write_text(json.dumps({"format": archive.FORMAT, "files": files}))
            job["organization_inputs"] = {"path": str(manifest), "sha256": digest(manifest)}

        pin({})
        with pytest.raises(ValueError, match="Incompatible"):
            archive.inputs(job)
        pin({"empty": {"path": str(p), "rows": 0, "sha256": digest(p)}})
        con.execute("CREATE TABLE organizations(org_id VARCHAR,status VARCHAR,audience VARCHAR)")
        with pytest.raises(ValueError, match="Invalid private tax history"):
            archive.collect(con, job, tmp_path, {}, {})
        assert not (tmp_path / "tax_evidence.parquet").exists()
        sha = digest(p)
        p.rename(tmp_path / "elsewhere.parquet")
        with pytest.raises(ValueError, match="Missing organization input"):
            archive.inputs(job)
        backup = manifest.with_suffix("") / (sha + ".parquet")
        backup.parent.mkdir()
        (tmp_path / "elsewhere.parquet").rename(backup)
        assert archive.inputs(job)["empty"]["path"] == str(backup)
        archive._checked(("empty", archive.inputs(job)["empty"]))
        original = backup.read_bytes()
        backup.write_bytes(b"wrong")
        with pytest.raises(ValueError, match="Changed organization input"):
            archive.collect(con, job, tmp_path, {}, {})
        backup.write_bytes(original)
        p.write_bytes(b"changed")
        assert archive.inputs(job)["empty"]["path"] == str(p)
        with pytest.raises(ValueError, match="Changed organization input"):
            archive.collect(con, job, tmp_path, {}, {})
