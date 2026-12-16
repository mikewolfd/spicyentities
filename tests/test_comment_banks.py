"""Use the legal history reader on a pinned miniature registry and its receipt."""

from datetime import date
from hashlib import sha256
import json

import duckdb
import pytest

from spicyentities import bundles, comment_banks
from spicyentities.history import legal, runner
from spicyentities.history.model import history_sql
from spicyentities.nonprofit_review import _BRIDGE_MACROS


def _inputs(tmp_path, *, unvalidated=False, duplicate=False, total=None):
    published = "2025-09-10T00:00:00Z"
    address = dict(addressLines=["12 Bay Street"], city="Portland", region="US-ME", country="US", postalCode="04101-9023")
    event = dict(status="COMPLETED", type="MERGERS_AND_ACQUISITIONS", effectiveDate="2017-02-01T00:00:00Z",
                 recordedDate="2021-05-03T00:00:00Z",
                 affectedFields=[dict(xpath="/lei:SuccessorEntity/lei:SuccessorLEI", value="B"*18+"02")])
    entity = dict(category="GENERAL", status="INACTIVE", registeredAt=dict(id="RA000744"), registeredAs="1234",
                  headquartersAddress=address, legalAddress=address, legalName=dict(name="Example Bank"),
                  eventGroups=[dict(groupType="STANDALONE", events=[event])],
                  successorEntities=[dict(lei="B"*18+"02")])
    reg = dict(initialRegistrationDate="2012-01-10T00:00:00Z", status="RETIRED", validatedAs="1234",
               validatedAt=dict(id="RA000744"), corroborationLevel="ENTITY_SUPPLIED_ONLY" if unvalidated
               else "FULLY_CORROBORATED")
    data = [dict(id=lei, attributes=dict(lei=lei, entity=entity, registration=reg))
            for lei in ["A"*18+"01"] + (["C"*18+"03"] if duplicate else [])]
    page = tmp_path/"P4"/"raw"/"gleif-RA000744-test"/"page-0001.json"
    page.parent.mkdir(parents=True)
    page.write_text(json.dumps(dict(meta=dict(goldenCopy=dict(publishDate=published),
                                              pagination=dict(total=total or len(data))), data=data)))
    receipt = page.parent/"receipts.jsonl"
    receipt.write_text(json.dumps(dict(file=page.name, sha256=runner.digest(page), bytes=page.stat().st_size,
                                       records=len(data), golden_copy_publish_date=published))+"\n")
    pin = bundles.BundleFile("p4-receipts-fdic", "P4", receipt, runner.digest(receipt),
                             receipt.stat().st_size, None, published)
    history = dict(source=page.parent.name, group="P4", role="input", family="legal", status="ready",
                   path=str(page), version=published+"/"+page.name, sha256=runner.digest(page), capture=published)
    return {pin.name:pin}, history


def _load(con, pins, source):
    con.execute(_BRIDGE_MACROS)
    con.execute("""CREATE TABLE identifiers AS SELECT 'organization' AS entity_kind,'bank' AS org_id,*
        FROM (VALUES ('fdic_cert','1234'), ('lei',repeat('A',18)||'01')) t(source_system,source_identifier);
        CREATE TABLE organizations AS SELECT 'bank' AS org_id,'Example Bank' AS canonical_name,
        'fdic_insured_institution' AS org_kind,'publishable' AS audience,'inactive' AS status""")
    pin = pins["p4-receipts-fdic"]
    con.execute("""CREATE TABLE originals AS SELECT ? AS sha256,? AS byte_size,
                   'sources/p4-receipts-fdic-01.jsonl' AS storage_locator""", [pin.sha256,pin.byte_size])
    for _, sql, _ in legal.partitions(con,[source]):
        con.execute("CREATE TABLE legal AS "+history_sql(sql))


def test_merger_bounds_are_not_recording_dates_or_name_transfers(tmp_path):
    pins, source = _inputs(tmp_path)
    refs, counts = {}, {}
    with duckdb.connect() as con:
        _load(con,pins,source)
        result = comment_banks.collect(con,pins,tmp_path,refs,counts)
        assert result["registrations"] == result["historical"] == counts["bank_history"] == 1
        out = tmp_path/"bank_history.parquet"
        assert out.stat().st_mode & 0o077 == 0
        assert sha256(out.read_bytes()).hexdigest() == refs["bank_history"]["sha256"]
        row, = con.execute("""SELECT org_id,cert,lei,street,region,zip5,created_on,registered_on,merger_on,
                                     successor_lei,locator FROM read_parquet(?)""",[str(out)]).fetchall()
        assert row[:-1] == ("bank","1234","A"*18+"01","12 Bay Street","ME","04101",None,
                            date(2012,1,10),date(2017,2,1),"B"*18+"02")
        details = json.loads(row[-1])
        assert details["recorded_on"] == "2021-05-03"
        assert details["event"] == "#/data/0/attributes/entity/eventGroups/0/events/0"
        assert details["source_sha256"] == source["sha256"]
        assert details["receipt_sha256"] == pins["p4-receipts-fdic"].sha256
        with pytest.raises(FileExistsError):
            comment_banks.collect(con,pins,tmp_path,{},{})


@pytest.mark.parametrize("mutation", [
    "UPDATE legal SET value='other' WHERE kind='successor_reference'",
    "UPDATE legal SET event_status='IN_PROGRESS' WHERE kind='event'",
    "UPDATE legal SET valid_from=NULL WHERE kind='event'",
    "UPDATE legal SET event_id='other-event' WHERE kind='event_field'",
    "INSERT INTO legal SELECT * FROM legal WHERE kind='event'",
    "UPDATE legal SET country='CA' WHERE role='headquarters'",
    "UPDATE identifiers SET org_id='parent' WHERE source_system='lei'",
    "INSERT INTO identifiers VALUES ('organization','another','fdic_cert','1234')",
    "UPDATE organizations SET status='active'",
    "UPDATE organizations SET audience='internal'",
    "UPDATE organizations SET canonical_name='Example Bank Corporation'",
    "unvalidated", "duplicate",
])
def test_ineligible_is_a_verified_empty_table(tmp_path,mutation):
    pins, source = _inputs(tmp_path, unvalidated=mutation=="unvalidated", duplicate=mutation=="duplicate")
    with duckdb.connect() as con:
        _load(con,pins,source)
        if mutation not in ("unvalidated","duplicate"):
            con.execute(mutation)
        result = comment_banks.collect(con,pins,tmp_path,{},{})
        assert result["historical"] == 0
        assert con.execute("SELECT count(*) FROM read_parquet(?)",[str(tmp_path/"bank_history.parquet")]).fetchone()==(0,)


@pytest.mark.parametrize("change,reason", [("page","Changed history file"),("receipt","differs from its pin"),
                                           ("snapshot","Incomplete"),("catalog","selected catalog"),
                                           ("legal","selected history")])
def test_missing_or_changed_source_is_not_an_empty_result(tmp_path,change,reason):
    pins, source = _inputs(tmp_path,total=10 if change=="snapshot" else None)
    with duckdb.connect() as con:
        _load(con,pins,source)
        if change=="page":
            with open(source["path"],"ab") as output:
                output.write(b" ")
        elif change=="receipt":
            pins["p4-receipts-fdic"].path.write_text("")
        elif change=="catalog":
            con.execute("DELETE FROM originals")
        elif change=="legal":
            con.execute("DELETE FROM legal WHERE kind='name'")
        with pytest.raises(ValueError,match=reason):
            comment_banks.collect(con,pins,tmp_path,{},{})
        assert not (tmp_path/"bank_history.parquet").exists()
