from datetime import date

import pytest

from spicyentities.history.query import timeline
from spicyentities.history.runner import connect, history_sql, lit


def live(tmp_path, *, posted=False, **options):
    with connect(tmp_path / "scratch") as con:
        folder = tmp_path / "registry" / "demo"
        folder.mkdir(exist_ok=True,parents=True)
        select = """SELECT 'src' AS source, 'v1' AS source_version,'sam' AS source_system,
             'ABC' AS source_id,'item' AS role, 'doc' AS locator, repeat('a',64) AS source_sha256,"""
        files = []
        for table, records in (
            ("identifiers", """'id' AS record_id, 'identifier' AS kind,'org:1' AS value"""),
            ("labels", """d AS record_id,'name' AS kind,'A Bank' AS value, d AS observed_on
                 FROM (VALUES ('2025-01-01'), ('2025-03-01')) t(d)"""),
        ):
            if posted and table == "labels":
                records = """'episode1' AS record_id,'relationship' AS kind,'filing_period' AS date_basis,
                   date '2025-01-01' AS observed_on, date '2025-03-01' AS observed_through"""
            path = folder / (table+".parquet")
            con.execute(f"COPY ({history_sql(select+records)}) TO {lit(path)} (FORMAT PARQUET)")
            files.append(path)
        first = timeline(con,files,**options)
        assert first == timeline(con,files,**options)
        return first


def test_no_gap_interpolation_or_historic_transfer(tmp_path):
    assert live(tmp_path,native=("sam","ABC"),day=date(2025,2,1))["status"] == "no_matching_evidence"
    answer = live(tmp_path,org="org:1",day=date(2025,1,1))
    row, = answer["records"]
    assert row["value"] == "A Bank" and row["indexed_owner_only"]=="org:1" and row["supported_org_id"] is None
    assert live(tmp_path,name="A BANK",limit=1)["more"]
    assert not live(tmp_path,name="a bank",limit=1,offset=1)["more"]
    assert not live(tmp_path,name="x' OR TRUE --")["records"]
    with pytest.raises(ValueError):
        live(tmp_path,name="A Bank",native=("sam","ABC"))

def test_posted_days_do_not_establish_a_period(tmp_path):
    args=dict(posted=True,native=("sam","ABC"))
    assert live(tmp_path,**args,day=date(2025,1,1))["records"]
    assert live(tmp_path,**args,day=date(2025,3,1))["records"]
    assert live(tmp_path,**args,day=date(2025,2,1))["status"] == "no_matching_evidence"
