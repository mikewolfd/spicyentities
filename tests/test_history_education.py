"""Source history stays scoped to the campus, program or registry entry."""
from datetime import date
from io import StringIO
import json
from zipfile import ZipFile

import duckdb
import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.history import education
from spicyentities.history.model import history_sql
from spicyentities.history.runner import digest


def _item(path, source=None, group="P5"):
    return dict(path=str(path), group=group, role="input", status="ready", source=source or path.name,
                version=path.stem, sha256=digest(path), capture="2026-12-04T19:30:25+00:00")


def _read(*files):
    facts = []
    with duckdb.connect() as con:
        for _, sql, stats in education.partitions(con, education.select_inputs(files)):
            assert stats["input_rows"]
            facts.extend(con.execute(history_sql(sql)).to_arrow_table().to_pylist())
    assert len(set(f["fact_id"] for f in facts)) == len(facts)
    assert all(f["audience"] == "internal_evidence_only" for f in facts)
    return facts


def test_survey_and_membership_have_no_effective_day(tmp_path):
    path = tmp_path / "HD2005.zip"
    with ZipFile(path, "w") as z:
        z.writestr("hd2005.csv", (
            "unitid,instnm,ialias,addr,city,stabbr,zip,act,newid,deathyr,closedat,f1syscod,f1sysnam,CHFNM\n"
            "101,Café,CC,1 Main,Boston,MA,02110,C,102,2005,7/01/200,111,System,Private\n"
            "102,Test,-2,-2,Boston,MA,02110,D,-2,2005,02/29/2004,-2,-2,Private\n"
            "103,Active,,,,,,G,102,-2,-2,-2,-2,Private\n").encode("cp1252"))
    reuse = tmp_path / "ipeds_unitid_reuse_candidates.parquet"
    pq.write_table(pa.table({"unitid": ["101"]}), reuse)
    rows = _read(_item(path, "ipeds_hd"), _item(reuse))
    assert not any("Private" in str(row) for row in rows)
    name, = [r for r in rows if r["kind"] == "name" and r["source_id"] == "101"]
    assert (name["value"], name["address_line1"], name["postal_code"]) == ("Café", "1 Main", "02110")
    assert [r["value"] for r in rows if r["kind"] == "alias"] == ["CC"]
    assert [r["source_id"] for r in rows if r["role"] == "unitid_reuse_candidate"] == ["101"]
    assert [(r["source_system"], r["source_id"]) for r in rows if r["event_type"] == "system_membership"] == [
        ("ipeds_unitid", "101"), ("ipeds_system", "111")]
    assert [r["value"] for r in rows if r["field_path"] == "CLOSEDAT"] == ["7/01/200"]
    for r in rows:
        if r["event_type"] == "deleted_out_of_business":
            assert r["valid_from"] == r["valid_through"] == date(2004, 2, 29)
        else:
            assert r["valid_from"] is r["valid_through"] is None
    assert all(r["raw_time"] == "2005" and r["precision"] == "year" for r in rows if r["kind"] == "name")
    assert education._day("2/29/2005") is None


def test_program_changes_keep_exact_date_and_both_participants(tmp_path):
    path = tmp_path / "lifecycle.parquet"
    change = dict(source_system="scorecard_opeid", source_identifier="00123400", event="merged_absorbed",
                  target_id="00678900", detail="CW2005:COA1", date="20060409", locator="Crosswalk row 43",
                  source_file="CW2005.xlsx", source_sha256="b" * 64, fetched_at="2026-12-04T22:35:17+00:00")
    pq.write_table(pa.Table.from_pylist([change, dict(change, detail="CW2005:COA2", event="closed",
                                                    target_id="")]), path)
    rows = _read(_item(path))
    assert len(rows) == 3
    assert {r["source_id"] for r in rows} == {"00123400", "00678900"}
    assert all(r["source_system"] == "opeid" and r["scope"] == "program" for r in rows)
    assert all(r["valid_from"] == date(2006, 4, 9) for r in rows)
    assert len({r["event_id"] for r in rows}) == 2
    pq.write_table(pa.Table.from_pylist([dict(change, date="20060230")]), path)
    with pytest.raises(ValueError):
        _read(_item(path))


def test_scorecard_names_and_unmatched_campus(tmp_path):
    path = tmp_path / "CW2001.xlsx"
    book = openpyxl.Workbook()
    sheet = book.active
    sheet.title = "Crosswalk"
    sheet.append("OPEID PEPSSchname PEPSLocname IPEDSMatch OPEIDMain PY_OPEID PY_UNITID AddMatch".split())
    sheet.append(["00001122", "School", "Location", "123456", "00001100", "-2", "-2", "-2"])
    other = book.create_sheet("UNITIDs Not matched")
    other.append(["description"])
    other.append("UNITID INSTNM ADDR CITY STABBR".split())
    other.append([123457, "Unmatched", "1 Main", "Town", "MA"])
    book.save(path)
    rows = _read(_item(path, "scorecard"))
    assert [r["value"] for r in rows if r["kind"] == "name"] == ["School", "Location", "Unmatched"]
    assert all(r["raw_time"] == "2001" and not r["valid_from"] for r in rows)


def test_ror_leads_and_localities_are_not_legal_events(tmp_path):
    path = tmp_path / "ror.zip"
    data = dict(id="https://ror.org/abc", status="withdrawn", established=1890,
                admin={"last_modified": {"date": "2026-03-07"}},
                names=[dict(value="School", types=["ror_display", "label"]),
                       dict(value="SCH", types=["acronym"])],
                locations=[dict(geonames_id=123, geonames_details=dict(name="Paris", country_code="FR",
                                                                       country_subdivision_code=None))],
                relationships=[dict(type="successor", id="https://ror.org/def")])
    with ZipFile(path, "w") as archive:
        archive.writestr("ror.json", json.dumps([data]))
    rows = _read(_item(path, "ror"))
    assert [(r["city"], r["country"]) for r in rows if r["kind"] == "address"] == [("Paris", "FR")]
    assert {r["participant_role"] for r in rows if r["event_status"] == "lead"} == {"subject", "successor"}
    assert all(r["valid_from"] is None and r["observed_on"] == date(2026, 3, 7) for r in rows)
    assert list(education._objects(StringIO(json.dumps([data, {"large": "a" * (2**20)}]))))[0] == data
    with pytest.raises(ValueError):
        list(education._objects(StringIO('[{"truncated":')))


def test_permissions_and_source_era(tmp_path):
    path = tmp_path / "committee_labels.parquet"
    row = dict(system_code="test", era_index=1, official_name="Name", loc_name="Name",
               history_update_date=None, source_locator="test:1", start_date="2005-06-29T00:00:00Z", end_date=None)
    pq.write_table(pa.Table.from_pylist([row]), path)
    item = _item(path, group="GOV-B")
    rows = _read(item, dict(item, role="evidence"), dict(item, status="held"))
    assert len(rows) == 2
    assert all(r["valid_from"] == date(2005, 6, 29) and r["valid_through"] is None for r in rows)
    with pytest.raises(ValueError):
        _read(dict(item, role="evidence"))
