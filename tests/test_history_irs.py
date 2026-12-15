from datetime import date
from hashlib import sha256
import json
from zipfile import ZipFile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.history import irs
from spicyentities.history.model import history_sql


def _file(path, source, group="bridge", rows=None):
    return dict(source=source, version="v1", group=group, rows=rows, path=str(path),
                sha256=sha256(path.read_bytes()).hexdigest(), role="input", status="ready")


def _facts(f):
    with duckdb.connect() as con:
        (slug, sql, report), = irs.partitions(con, [f, f])
        assert slug.startswith("irs")
        assert report["input_rows"] == (f["rows"] if f["rows"] is not None else 1)
        facts = con.execute(history_sql(sql)).to_arrow_table().to_pylist()
    assert len({r["fact_id"] for r in facts}) == len(facts)
    for row in facts:
        assert row["source_sha256"] == f["sha256"]
        assert row["audience"] == "internal_evidence_only"
        assert row["relationship_key"] is row["valid_from"] is row["valid_through"] is None
    assert "PRIVATE" not in str(facts)
    return facts


def _read(tmp_path, source, rows, group="bridge"):
    path = tmp_path / "org's returns.parquet"
    if source.startswith("irs990-"):
        rows = [dict(source_locator_json='{"archive":{"observed_at":"2026-11-28T14:39:18Z"}}', **row) for row in rows]
    pq.write_table(pa.Table.from_pylist(rows), path)
    return _facts(_file(path, source, group, len(rows)))


def test_filing_dates_and_amendments(tmp_path):
    common = dict(ein="012345678", organization_name="Old Co", tax_period_begin="2018-02-01",
                  tax_period_end="2019-01-31", amended_status="absent")
    dates = ["2/5/2019 6:34:13 PM", "2/6/2019", None, "2023"]
    rows = [dict(common, filing_id=str(i), index_native_json=json.dumps({"SUB_DATE": d}) if d else None)
            for i, d in enumerate(dates)]
    rows[1].update(organization_name="Revised Co", amended_status="reported")
    facts = _read(tmp_path, "irs990-filings-2019", rows)
    filings = {r["record_id"]: r for r in facts if r["kind"] == "filing"}
    assert filings["0"]["observed_on"] == date(2019, 2, 5)
    assert filings["1"]["observed_on"] == date(2019, 2, 6)
    assert filings["1"]["value"] == "reported"
    assert filings["2"]["precision"] == "unknown"
    assert filings["3"]["precision"] == "year" and filings["3"]["raw_time"] == "2023"
    assert filings["2"]["observed_on"] is filings["3"]["observed_on"] is None
    names = [r for r in facts if r["kind"] == "name"]
    assert len(names) == 4 and {r["value"] for r in names} == {"Old Co", "Revised Co"}
    assert all(r["observed_through"] == date(2019, 1, 31) for r in names)
    rows[0]["index_native_json"] = '{"SUB_DATE":"2/30/2019"}'
    with pytest.raises(duckdb.Error):
        _read(tmp_path, "irs990-filings-2019", rows)


def test_grants_are_third_party_and_only_business_addresses(tmp_path):
    def grant(n, tag, ein):
        address = {"tag": "{irs}ForeignAddress", "children": [
            {"tag": "{irs}AddressLine1Txt", "text": '1 "A" Road'},
            {"tag": "{irs}CountryCd", "text": "CA"}, {"tag": "{irs}ForeignPostalCd", "text": "A1A"}]}
        entry = {"tag": "{irs}RecipientTable", "children": [
            {"tag": tag}, address, {"tag": "CashGrantAmt", "text": "PRIVATE"}]}
        return dict(filing_id="104", ein="111111111", source_xpath="/*[1]", entry_ordinal=n,
                    submission_year="2022", recipient_ein=ein, native_entry_json=json.dumps(entry),
                    recipient_name="Example" if tag == "RecipientBusinessName" else "PRIVATE")
    rows = [grant(1, "RecipientBusinessName", "001234567"), grant(2, "RecipientBusinessName", None),
            grant(3, "RecipientPersonNm", "001234567")]
    facts = sorted(_read(tmp_path, "irs990-grants-2022", rows), key=lambda r: r["record_id"])
    assert all(r["scope"] == "third_party" and r["role"] == "reported_recipient" for r in facts)
    assert facts[0]["source_id"] == "001234567" and facts[0]["postal_code"] == "A1A"
    assert facts[0]["address_line1"] == '1 "A" Road' and facts[0]["country"] == "CA"
    assert facts[1]["source_system"] == "irs990_unlinked_recipient"
    assert facts[1]["source_id"] == "104:/*[1]:2"
    assert facts[2]["kind"] == "hold" and facts[2]["address_line1"] is facts[2]["value"] is None


def test_8871_separate_addresses_and_flags(tmp_path):
    row = dict(form_id_number=8, ein="001234567", organization_name="Committee",
               initial_report_indicator="0", amended_report_indicator="1", final_report_indicator="1",
               established_date=date(2010, 3, 2), established_date_raw="20100302",
               material_change_date=None, material_change_date_raw="",
               insert_datetime_raw="2011-01-01 12:00:00", observed_at="2026-12-01T00:00:00Z",
               contact_person_name="PRIVATE", custodian_address_1="PRIVATE")
    for addr in ("mailing", "business"):
        for key, val in zip(("1", "2", "city", "state", "zip_code", "zip_ext"),
                            (addr, "", "Town", "MA", "01001", "1234")):
            row[f"{addr}_address_{key}"] = val
    facts = _read(tmp_path, "irs527-form8871", [row])
    assert {r["event_type"] for r in facts} == {None, "amended_report", "final_report", "established_date"}
    assert {r["address_line1"] for r in facts if r["postal_code"] == "01001-1234"} == {"business", "mailing"}
    assert next(r["observed_on"] for r in facts if r["event_type"] == "established_date") == date(2010, 3, 2)


def test_roster_is_snapshot_only(tmp_path):
    row = dict(source_region="eo2", source_row_number=52, snapshot_date=date(2026, 12, 8),
               ein="123456789", name="Example", street="Mail", city="City", state="MA", zip_code="00001",
               affiliation_code="3", group_exemption_number="0000", in_care_of_name="PRIVATE")
    facts = _read(tmp_path, "irs_eo_bmf.parquet", [row], "irs-eo-bmf")
    assert {r["kind"] for r in facts} == {"name", "registration"}
    assert all(r["date_basis"] == "snapshot" and r["record_id"] == "eo2:52" for r in facts)


def test_xml_uses_filer_and_only_return_level_changes(tmp_path):
    path = tmp_path / "archive"
    with ZipFile(path, "w") as archive:
        archive.writestr("2023/123_public.xml", """<Return xmlns="urn:irs"><ReturnHeader>
        <TaxPeriodBeginDt>2021-01-01</TaxPeriodBeginDt><TaxPeriodEndDt>2021-12-31</TaxPeriodEndDt>
        <ReturnTypeCd>990EZ</ReturnTypeCd><Filer><EIN>012345678</EIN>
        <BusinessName><BusinessNameLine1Txt>Org</BusinessNameLine1Txt></BusinessName>
        <USAddress><CityNm>Town</CityNm></USAddress><InCareOfNm>PRIVATE</InCareOfNm></Filer>
        <PreparerFirmGrp><USAddress><CityNm>PRIVATE</CityNm></USAddress></PreparerFirmGrp>
        </ReturnHeader><ReturnData><IRS990EZ><FinalReturnInd>X</FinalReturnInd>
        <NameChangeInd>X</NameChangeInd><AmendedReturnInd>false</AmendedReturnInd></IRS990EZ>
        <Schedule><AddressChangeInd>X</AddressChangeInd></Schedule></ReturnData></Return>""")
    facts = _facts(_file(path, "irs-form990", "raw"))
    assert {r["event_type"] for r in facts} == {None, "name_change", "final_return"}
    assert next(r["city"] for r in facts if r["value"] == "Org") == "Town"
    with pytest.raises(ValueError, match="No IRS"):
        irs.select_inputs([dict(_file(path, "irs-form990", "raw"), role="original")])
