"""Registry facts stay on their source keys and away from personal endpoints."""

from hashlib import sha256
from pathlib import Path
import json

import duckdb
import pytest

from spicyentities.history import legal
from spicyentities.history.model import history_sql


def _file(tmp_path, rel, source, group, version, body):
    path = tmp_path / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body if isinstance(body, str) else json.dumps(body))
    return dict(source=source, group=group, family="legal", status="ready", role="input",
                version=version, path=str(path), sha256=sha256(path.read_bytes()).hexdigest(),
                capture="2026-12-04T20:00:00Z")


def _read(files):
    with duckdb.connect() as con:
        parts = legal.partitions(con, files)
        _, sql, stats = next(parts)
        result = con.execute("SELECT * REPLACE (timezone('UTC', captured_at) AS captured_at) "
                             f"FROM ({history_sql(sql)})")
        rows = [dict(zip([col[0] for col in result.description], row)) for row in result.fetchall()]
        assert len(rows) == len({r["fact_id"] for r in rows})
        assert all(r["audience"] == "internal_evidence_only" and r["relationship_key"] is None for r in rows)
        assert list(parts) == []
        return rows, stats


def test_registry_keeps_event_evidence_separate_from_snapshot(tmp_path):
    lei = "A" * 20
    addr = {"addressLines": ["First", "Second", "Third"], "city": "Oxford"}
    event = dict(type="CHANGE_LEGAL_NAME", status="COMPLETED", effectiveDate="2025-08-04T00:00:00Z",
                 recordedDate="2025-08-06T17:59:00Z")
    events = [event, dict(event, status="IN_PROGRESS", affectedFields=[
        dict(xpath="/lei:Entity/lei:LegalName", value="Proposed")]),
        dict(event, type="ABSORPTION", status="WITHDRAWN_CANCELLED", affectedFields=[
            dict(xpath="/lei:SuccessorEntity/lei:SuccessorLEI", value="B" * 20),
            dict(xpath="/lei:SuccessorEntity/lei:SuccessorEntityName", value="Unlinked")])]
    entity = dict(category="GENERAL", status="ACTIVE", registeredAs="S000000123",
                  registeredAt={"id": "RA000665"}, legalName={"name": "Example"},
                  legalAddress=addr, headquartersAddress=addr, otherNames=[
                      dict(type="PREVIOUS_LEGAL_NAME", name="Old Name"),
                      dict(type="TRADING_OR_OPERATING_NAME", name="Example Shop")],
                  eventGroups=[{"groupType": "STANDALONE", "events": events}],
                  successorEntities=[{"name": "Independent reference"}, {"lei": "C" * 20}])
    published = "2026-12-04T08:00:00Z"
    body = {"meta": {"goldenCopy": {"publishDate": published}}, "data": [
        {"id": lei, "attributes": dict(lei=lei, entity=entity, registration={"status": "LAPSED"})},
        {"attributes": {"entity": {"category": "SOLE_PROPRIETOR"}, "registration": {}}}]}
    f = _file(tmp_path, "P4/raw/gleif-RA000665-test/page-0001.json", "gleif-RA000665-test",
              "P4", published + "/page-0001.json", body)
    rows, counts = _read([f])
    assert counts == dict(input_rows=2, held_records=1, excluded_sole_proprietor=1)
    former, = [r for r in rows if r["kind"] == "former_name"]
    assert former["event_id"] is None and former["valid_through"] is None
    assert str(former["observed_on"]) == "2026-12-04" and former["captured_at"].hour == 20
    assert former["scope"] == "held_fund_series"
    assert [r["value"] for r in rows if r["kind"] == "trade_name"] == ["Example Shop"]
    assert {r["address_type"] for r in rows if r["address_line2"] == "Second\nThird"} == {"legal", "headquarters"}
    completed, = [r for r in rows if r["valid_from"]]
    assert str(completed["valid_from"]) == "2025-08-04" and completed["valid_through"] == completed["valid_from"]
    assert str(completed["observed_on"]) == "2025-08-06" and completed["value"] is None
    assert [r["event_status"] for r in rows if r["value"] == "Proposed"] == ["IN_PROGRESS"]
    references = [r for r in rows if r["participant_role"] == "successor_reference"]
    assert {r["source_system"] for r in references} == {"lei", "gleif_mention"}
    assert all(r["event_status"] == "WITHDRAWN_CANCELLED" for r in references)
    assert [r["value"] for r in rows if r["kind"] == "successor_reference" and not r["event_id"]] == [
        "Independent reference", "C" * 20]
    with pytest.raises(ValueError, match="publication"):
        _read([dict(f, version="other")])


def test_sec_submission_preserves_reported_former_name_bounds_only(tmp_path):
    cik = "0000000401"
    f = _file(tmp_path, "object", "sec-edgar-submissions", "raw", "snapshot", dict(
        cik=cik, entityType="operating", name="Example", phone="personal",
        addresses={"mailing": {"street1": "One Ave"}}, formerNames=[
            {"name": "Old", "from": "1999-08-05T00:00:00.000Z", "to": "2005-06-01T00:00:00.000Z"}]))
    f.update(original_url="https://data.sec.gov/submissions/CIK0000000401.json")
    rows, _ = _read([f])
    former, = [r for r in rows if r["valid_from"]]
    assert former["source_id"] == cik and str(former["valid_through"]) == "2005-06-01"
    assert all(r["observed_on"] is None for r in rows)
    assert "personal" not in str(rows)
    with pytest.raises(ValueError):
        legal._day("2026-02-30T00:00:00Z")


def test_filing_copies_conflicts_and_personal_exclusions(tmp_path):
    header = ("ACCESSION_NUMBER\tFILING_DATE\tPERIOD_OF_REPORT\tDATE_OF_ORIG_SUB\t"
              "DOCUMENT_TYPE\tISSUERCIK\tISSUERNAME\tREMARKS\n")
    line = "0000000001-25-000001\t01-JUN-2025\t30-MAY-2025\t\t4/A\t0000000002\tIssuer\tprivate\n"
    f = _file(tmp_path, "ACQ-RL4/extracted/q1/SUBMISSION.tsv", "SUBMISSION.tsv", "ACQ-RL4", "q1",
              header + line * 2)
    assert legal.select_inputs([f, dict(f, role="evidence"), dict(f, status="held"),
                                dict(f, path=f["path"].replace("SUBMISSION", "REPORTINGOWNER")),
                                dict(f, source="spotcheck")]) == [f]
    rows, stats = _read([f])
    assert stats == dict(input_rows=2, issuer_records=1, copies=1)
    assert len(rows) == 1 and rows[0]["source_id"] == "0000000002" and "private" not in str(rows)
    assert str(rows[0]["observed_on"]) == "2025-06-01" and rows[0]["valid_from"] is None
    conflict = _file(tmp_path, "ACQ-RL4/extracted/q2/SUBMISSION.tsv", "SUBMISSION.tsv", "ACQ-RL4",
                     "q2", header + line.replace("Issuer", "Other"))
    with pytest.raises(ValueError, match="conflicting"):
        _read([f, conflict])
    bad = _file(tmp_path, "ACQ-RL4/extracted/q3/SUBMISSION.tsv", "SUBMISSION.tsv", "ACQ-RL4",
                "q3", header + line.replace("01-JUN", "31-JUN"))
    with pytest.raises(duckdb.Error):
        _read([bad])


def test_bridge_observes_only_company_reports(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    f = _file(tmp_path, "sec-filings.parquet", "sec-filings", "bridge", "v2", "")
    pq.write_table(pa.Table.from_pylist([
        dict(cik="0000001234", accession=f"0000001234-25-00000{i}", form=form,
             filing_date="2025-07-14", report_date_raw="2025-06-30", observed_at="2026-11-13T11:00:00Z",
             raw_row_json="private") for i, form in enumerate(("4", "8-K/A", "SC 13G"))
    ]), f["path"])
    f["sha256"] = sha256(Path(f["path"]).read_bytes()).hexdigest()
    rows, counts = _read([f])
    assert counts == dict(input_rows=3, issuer_records=1, excluded_other_forms=2)
    assert rows[0]["scope"] == "8-K/A" and rows[0]["value"] is None
    assert str(rows[0]["observed_on"]) == "2025-07-14" and rows[0]["valid_from"] is None
    assert "private" not in str(rows)
