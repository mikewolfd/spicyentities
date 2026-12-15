import json

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.history import civic, runner
from spicyentities.history.inputs import RIGHTS
from spicyentities.history.model import history_sql

UUID = "00000001-0010-4110-841b-000000000001"
FILING = dict(filing_uuid=UUID, filing_year=2024, filing_period="first_quarter", filing_type="Q1A",
              dt_posted="2024-04-01T18:00:00-04:00", client_id="00065", client_name="ABC University",
              registrant_id="022", registrant_name="Alliance LLC", posted_by_name="private name")
DETAIL = dict(termination_date="2024-03-12", registrant_address_1="Suite B", registrant_address_2=None,
              registrant_city="Boulder", registrant_state="CO", registrant_zip="80000", registrant_country="US")


def _file(root, group, name, rows):
    path = root / group / name
    path.parent.mkdir(parents=True, exist_ok=True)
    if group == "raw":
        path.write_text(json.dumps(dict(results=rows)))
    else:
        pq.write_table(pa.Table.from_pylist(rows), path)
    sha = runner.digest(path)
    return dict(family="civic", source=name, status="ready", group=group,
                path=str(path), sha256=sha, authority=RIGHTS["civic"], expected_sha256=sha,
                version=f"{group}/{sha}", role="input",
                bytes=path.stat().st_size, rows=len(rows), capture="2025-01-01T00:00:00Z",
                original_url=civic._API.get(name))


def _read(files):
    with duckdb.connect() as con:
        result = {}
        for key, sql, stats in civic.partitions(con, files):
            rows = con.execute(history_sql(sql)).to_arrow_table().to_pylist()
            assert len({r["fact_id"] for r in rows}) == len(rows)
            assert all(r["relationship_type"] is None and r["audience"] == "internal_evidence_only"
                       and r["valid_from"] is None and r["valid_through"] is None for r in rows)
            assert "private" not in repr(rows)
            result[key] = rows, stats
        return result


def test_committees_and_revisions(tmp_path):
    history = "fec_committee_history.parquet"
    row = dict(committee_id="C00000001", cycle=2024, name="A committee", street_1="Office",
               street_2="Unit 1", city="Here", state="OH", zip="00221", treasurer_name="private",
               connected_organization_name="Workers Union")
    first = _file(tmp_path, "P4", history, [row, dict(row, committee_id="private")])
    second = _file(tmp_path, "RL0", history, [dict(row, connected_organization_name="N/A", street_2="Unit 2")])
    rows, stats = _read([first, second])[history[:-8]]
    assert stats["invalid_key_holds"] == 1
    committee = [r for r in rows if r["source_system"] == "fec_committee"]
    assert {r["address_line2"] for r in committee} == {"Unit 1", "Unit 2"}
    assert len({r["record_key"] for r in committee}) == 1
    assert all(r["raw_time"] == "2024" and r["observed_on"] is None for r in committee)
    assert [r["value"] for r in rows if r["role"] == "connected_organization"] == ["Workers Union"]


def test_filings_track_all_copies_and_mask_ambiguous_parties(tmp_path):
    table = "lobbying_filings.parquet"
    full = _file(tmp_path, "LDA-LOBBYISTS", table, [dict(FILING, **DETAIL)])
    short = _file(tmp_path, "local", table, [FILING])
    other = _file(tmp_path, "RL0", table, [dict(FILING, **DETAIL, registrant_name="private name")])
    rows, stats = _read([full, other, short])["lda_filings_00"]
    assert stats["distinct_records"] == 2 and stats["copies"] == 1
    assert stats["registrant_party_holds"] == 1
    assert len(rows) == 8
    allowed = next(r for r in rows if r["value"] == "Alliance LLC")
    assert allowed["address_line1"] == "Suite B" and "," in allowed["locator"]
    assert allowed["source_sha256"] == full["sha256"]
    held = next(r for r in rows if r["kind"] == "held_ambiguous_party")
    assert held["address_line1"] is None and held["value"] is None
    ends = [r for r in rows if r["event_type"] == "representation_termination"]
    assert {r["source_id"] for r in ends} == {"022", "00065"}
    assert {str(r["observed_on"]) for r in ends} == {"2024-03-12"}


def test_raw_pages_and_reopenable_receipt(tmp_path):
    report = dict(FILING, **DETAIL, registrant=dict(id="022", name="Alliance LLC", contact_name="private"),
                  client=dict(id="00065", client_id="999", name="ABC University"),
                  affiliated_organizations=[dict(name="Cedar Foundation", address_1="C/O private"),
                                            dict(name="Cedar Foundation", address_1="Suite A")])
    files = [_file(tmp_path, "raw", "lobbying-filings", [report]),
             _file(tmp_path, "raw", "fec-committees", [dict(committee_id="C00000001", name="Vote",
                    affiliated_committee_name="ABC PAC", designated_agent_name="private")]),
             _file(tmp_path, "RL0", "lobbying_filings.parquet", [dict(FILING, **DETAIL)]),
             _file(tmp_path, "RL0", "lobbying_foreign_entities.parquet", [dict(name="private")])]
    manifest = tmp_path / "inputs.json"
    manifest.write_text(json.dumps({"format": "org-history-inputs@1", "files": files}))
    receipt = runner.run("civic", manifest, runner.digest(manifest), tmp_path / "output")
    parts = json.loads(receipt.read_text())["parts"]
    assert len(parts[0]["accounting"]["files"]) == 4
    assert any(p["accounting"].get("copies") == 1 for p in parts)
    rows = [r for p in parts for r in pq.read_table(receipt.parent / p["file"]).to_pylist()]
    assert "private" not in repr(rows)
    assert {r["source_id"] for r in rows if r["role"] == "client"} == {"00065"}
    affiliates = [r for r in rows if r["role"] == "affiliate"]
    assert {r["element_id"] for r in affiliates} == {"0", "1"}
    assert {r["address_line1"] for r in affiliates} == {None, "Suite A"}
    assert all(str(r["observed_on"]) == "2024-04-01" for r in affiliates)


def test_refuse_unapproved_and_bad_dates(tmp_path):
    table = "lobbying_filings.parquet"
    bad = _file(tmp_path, "RL0", table, [dict(FILING, **DETAIL, dt_posted="bad")])
    with pytest.raises(duckdb.Error):
        _read([bad])
    with pytest.raises(ValueError, match="Unapproved"):
        civic.select_inputs([dict(bad, source="fec_contributions.parquet")])
    with pytest.raises(ValueError, match="No civic"):
        _read([])


def test_partial_report_cannot_choose_between_revised_addresses(tmp_path):
    table = "lobbying_filings.parquet"
    short = _file(tmp_path, "local", table, [FILING])
    first = _file(tmp_path, "RL0", table, [dict(FILING, **DETAIL)])
    changed = dict(DETAIL, registrant_address_1="Suite C", termination_date="3014-05-01")
    later = _file(tmp_path, "LDA-LOBBYISTS", table, [dict(FILING, **changed)])
    rows, stats = _read([later, first, short])["lda_filings_00"]
    assert stats["copies"] == 0
    assert stats["termination_date_holds"] == 1
    assert {r["address_line1"] for r in rows if r["role"] == "registrant" and r["kind"] == "name"} == {
        "Suite B", "Suite C", None}
    held = [r for r in rows if r["kind"] == "held_termination_date"]
    assert len(held) == 2 and all(r["observed_on"] is None and r["raw_time"] == "3014-05-01" for r in held)


def test_missing_party_does_not_erase_other_party(tmp_path):
    short = _file(tmp_path, "local", "lobbying_filings.parquet", [dict(FILING, client_id="")])
    rows, stats = _read([short])["lda_filings_00"]
    assert stats["client_id_holds"] == 1
    assert [r["source_id"] for r in rows] == ["022"]


def test_person_markers_and_unverified_streets_are_masked(tmp_path):
    names = ["Jane Doe employed by Alliance LLC", "Jane Doe working for Alliance LLC",
             "Jane Doe affiliated with Alliance LLC", "Jane Doe employee of Alliance LLC",
             "Jane Smith d/b/a Smith Group", "John Bank", "Jane Doe on behalf of Alliance LLC",
             "John Smith, Esq., Alliance LLC", "Dr. Jane Doe Foundation", "Jane Smith D.B.A. Alliance LLC",
             "Jane Smith Group", "Jane Smith Partners", "Jane Smith representing Cedar University",
             "Jane Doe, M.D., PLLC", "John Doe / Alliance LLC", "John Smith LLC",
             "Jane Doe, Alliance LLC", "Jane Doe of Alliance LLC", "Jane Doe - Cedar Foundation"]
    reports = [dict(FILING, **DETAIL, registrant_name=name) for name in names + ["Alliance LLC"]]
    for idx, report in enumerate(reports):
        report.update(filing_uuid=f"{idx:08}-0010-4110-841b-000000000001", registrant_address_1="123 Main St")
    full = _file(tmp_path, "RL0", "lobbying_filings.parquet", reports)
    rows, stats = _read([full])["lda_filings_00"]
    assert stats["registrant_party_holds"] == len(names)
    assert not any(name in repr(rows) for name in names)
    assert all(r["address_line1"] is None and r["city"] is None and r["postal_code"] is None for r in rows)


def test_repeated_path_retains_both_file_ids(tmp_path):
    page = _file(tmp_path, "raw", "fec-committees", [dict(committee_id="C00000001", name="Vote")])
    parts = _read([page, dict(page, version="second")])
    rows, stats = parts["fec_committees"]
    assert stats["input_rows"] == 2 and stats["copies"] == 1
    assert [r["locator"] for r in rows] == ["fec_committees#0:0,1:0"]
    assert set(parts["fec_affiliated_mentions"][1]["files"]) == {0, 1}
