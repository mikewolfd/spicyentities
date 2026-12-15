from datetime import date
from hashlib import sha256
import json
from zipfile import ZipFile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.history.model import history_sql
from spicyentities.history.sam import denied_ueis, partitions

CHILD = "ABC123456789"
PARENT = "XYZ123456789"
PRIVATE = "ABC987654321"


def entry(path, group="ACQ-RL5", source=None, **extra):
    digest = sha256(path.read_bytes()).hexdigest()
    return dict(path=str(path), group=group, source=source or path.name, version=digest,
                sha256=digest, **extra)


def read(*files):
    with duckdb.connect() as con:
        results = []
        for key, sql, stats in partitions(con, files):
            facts = con.execute(history_sql(sql)).to_arrow_table().to_pylist()
            assert len(facts) == len({r['fact_id'] for r in facts})
            assert all(r["valid_from"] is r["valid_through"] is r["relationship_type"] is None for r in facts)
            assert all(r["audience"] == "internal_evidence_only" for r in facts)
            assert "RESTRICTED" not in str((facts, stats))
            results.append((facts, stats))
        return results


def test_original_display_permission_units_and_truncation(tmp_path):
    path = tmp_path / "raw"
    public = dict(ueiSAM=CHILD, publicDisplayFlag="Y", legalBusinessName=" First ", dbaName="Other",
                  registrationDate="2025-01-01", ueiCreationDate="2016-07-31", registrationStatus="Active")
    data = dict(entityRegistration=public,
                coreData=dict(physicalAddress=dict(addressLine1="Street", addressLine2="Unit 3"),
                              mailingAddress=dict(zipCode="00401", zipCodePlus4="0001"),
                              entityInformation=dict(entityDivisionName="Branch", entityDivisionNumber="03")),
                pointsOfContact=dict(name="RESTRICTED"))
    withheld = [dict(entityRegistration=dict(public, legalBusinessName="RESTRICTED", publicDisplayFlag=k))
                for k in (None, "N")]
    path.write_text(json.dumps(dict(totalRecords=5, entityData=[data, *withheld,
        dict(entityRegistration=dict(public, entityEFTIndicator="0001"))]), indent=2))
    file = entry(path, "sam-raw", "sam-entities", capture="2026-10-27T19:14:44+00:00")
    (facts, stats), = read(file)
    assert stats["input_rows"] == 4 and stats["held_display_permission"] == 2
    assert stats["count_status"] == "short-of-declared"
    legal = [r for r in facts if r["role"] == "legal"]
    assert len({r["record_id"] for r in legal}) == 2
    assert all(r["value"] == " First " and r["observed_on"] == date(2026,10,27) for r in legal)
    assert any(r["address_line2"] == "Unit 3" and r["address_type"] == "physical" for r in legal)
    assert any(r["address_type"] == "mailing" and r["postal_code"] == "00401-0001" for r in facts)
    assert {"2016-07-31", "Other", "Branch", "03", "Active"} <= {r["value"] for r in facts}
    path.write_text(path.read_text().rsplit("    }", 1)[0])
    (facts, stats), = read(entry(path, "sam-raw", "sam-entities"))
    assert stats["count_status"] == "truncated-at-eof" and stats["truncated_line"]
    assert all(r["observed_on"] is None for r in facts)


def test_snapshot_undated_and_distinct_records(tmp_path):
    files = []
    for group, extra in [("upstream", {}), ("bridge", {"entity_eft_indicator": "0056"})]:
        path = tmp_path / f"{group}.parquet"
        row = dict(uei=CHILD, entity_structure_desc="Business", legal_business_name="July", dba_name=None, registration_status="Expired",
                   registration_date="2025-04-01", registration_expiration_date="2026-04-01",
                   city="C", state="ND", zip_code="00001", **extra)
        pq.write_table(pa.Table.from_pylist([row, row]), path)
        files.append(entry(path, group, "sam-entities"))
    for facts, stats in read(*files):
        assert stats["input_rows"] == 2 and len(facts) == 8
        assert all(r["observed_on"] is None for r in facts)
        assert {r["locator"] for r in facts} == {"row=0", "row=1"}
        assert {r["raw_time"] for r in facts} == {None, "2025-04-01", "2026-04-01"}


def test_profiles_transactions_and_missing_identifiers(tmp_path):
    path = tmp_path / "child_profiles.jsonl"
    def record(uei, types, label):
        body = dict(recipient_id=uei+"-C", recipient_level="C", uei=uei, name=label, business_types=types,
                    parent_uei=PARENT, parent_name="Parent", parents=[dict(parent_uei=PARENT, parent_name="Also")],
                    alternate_names=["Second", "Second"], total_transaction_amount="RESTRICTED")
        return json.dumps(dict(recipient_id=body["recipient_id"], status=200,
                               body=json.dumps(body), fetched_at="2026-12-05T03:00:00Z"))
    path.write_text("\n".join([record(CHILD, ["category_business"], "First"),
                               record(PRIVATE, ["sole_proprietorship"], "RESTRICTED"),
                               json.dumps(dict(status=502, body="RESTRICTED"))]))
    archive = tmp_path / "All_PrimeTransactions_1.zip"
    with ZipFile(archive, "w") as z:
        z.writestr("file.csv", "recipient_uei,recipient_name,recipient_parent_uei,recipient_parent_name,action_date\n"
            + (f'{CHILD},"Company, Inc",{PARENT},Other,2026-06-16\n' * 2)
            + f"{CHILD},Changed,{PARENT},Other,2026-06-16\n"
            + f"{CHILD},No parent,,,2026-06-17\n"
            + f"{CHILD},RESTRICTED,{PRIVATE},RESTRICTED,2026-06-17\n"
            + f"{CHILD},RESTRICTED,,,2026-02-31\n"
            + f"{PARENT},RESTRICTED,,,2026-04-01\n"
            + ",RESTRICTED,,,2026-05-04\n")
    snap = tmp_path / 'usaspending_recipients.parquet'
    pq.write_table(pa.Table.from_pylist([dict(uei=k, recipient_id=k+"-C", recipient_level="C",
        name=v, total_award_amount="RESTRICTED") for k,v in [(CHILD,"First"), (PRIVATE,"RESTRICTED")]]), snap)
    (tx, t), (snaprows, s), (profiles, p) = read(entry(archive), entry(snap), entry(path))
    assert t["input_rows"] == 8 and t["admitted_rows"] == 4 and t["reports"] == 3
    assert t["held_invalid_day"] == 1 and t["held_unprofiled_recipient"] == 1
    assert len(tx) == 5 and len({r["event_id"] for r in tx}) == 3
    assert any(r["locator"] == "file.csv#record=1&copies=2" and r["value"] == "Company, Inc" for r in tx)
    assert len(snaprows) == 1 and s["excluded_individual"] == 1
    assert p["held_status_502"] == p["excluded_individual"] == 1
    assert len(profiles) == 5 and len({r["event_id"] for r in profiles}) == 1
    assert {r["role"] for r in profiles} == {"recipient","alternate","reported_parent","listed_parent"}


def test_empty_and_unrelated_refuse():
    with duckdb.connect() as con, pytest.raises(ValueError, match="No SAM"):
        list(partitions(con, [dict(group="bridge", source="usaspending-awards")]))


def test_complete_rows_checked_against_retained_inventory(tmp_path):
    path = tmp_path / "original"
    path.write_text(json.dumps(dict(totalRecords=0, entityData=[
        dict(entityRegistration=dict(ueiSAM=CHILD, publicDisplayFlag="Y",
                                     legalBusinessName="Sample", ueiCreationDate="2021-02-29"),
             coreData=dict(entityInformation=dict(entityDivisionNumber=17)))]), indent=2))
    (facts, stats), = read(entry(path, "sam-raw", "sam-entities", records=1))
    assert stats["count_status"] == "exceeds-declared" and stats["invalid_date_fields"] == 1
    assert any(r["raw_time"] == "2021-02-29" and r["observed_on"] is None for r in facts)
    with pytest.raises(ValueError, match="row count disagrees"):
        read(entry(path, "sam-raw", "sam-entities", records=2))


def test_failed_profile_journal_is_accounted_without_facts(tmp_path):
    path = tmp_path / "child_profiles_refetch.jsonl"
    path.write_text(json.dumps({"status": -1, "body": "RESTRICTED"}))
    (facts, stats), = read(entry(path))
    assert facts == [] and stats["held_status_-1"] == stats["input_rows"] == 1
    assert stats["admitted_rows"] == 0


def test_cross_source_individual_exclusions_apply_before_any_output(tmp_path):
    # Only one source identifies each private record. A positive child
    # profile must not override that evidence, even in reverse input order.
    cases = {
        "REV123456780": ("raw", {"entityStructureCode": "2J"}),
        "REV123456781": ("raw", {"entityStructureDesc": "Sole Proprietorship"}),
        "REV123456782": ("raw", {"entityStructureDesc": "Individual"}),
        "REV123456783": ("snapshot", "2J"),
        "REV123456784": ("snapshot", "Sole Proprietorship"),
        "REV123456785": ("snapshot", "Individual"),
        "REV123456786": ("profile", "individuals"),
        "REV123456787": ("profile", "sole_proprietorship"),
    }
    ids = [CHILD, *cases]
    raw, snap, profiles, journal, csv = [], [], [], [], []
    for k in ids:
        origin, flag = cases.get(k, ("public", "Business"))
        label = "RESTRICTED" if k in cases else "Permitted"
        raw.append(dict(entityRegistration=dict(ueiSAM=k, legalBusinessName=label, publicDisplayFlag="Y"),
                        coreData=dict(generalInformation=flag if origin == "raw" else {},
                                      physicalAddress=dict(addressLine1=label))))
        snap.append(dict(uei=k, entity_structure_desc=flag if origin == "snapshot" else "Business",
                         legal_business_name=label, dba_name=label, registration_status="Active",
                         registration_date=None, registration_expiration_date=None, city=label, state=None,
                         zip_code=None))
        stamp = "2026-09-27T18:15:00.123456Z"
        journal.append(dict(uei=k, recipient_id=k+"-C", recipient_level="C", name=label, observed_at=stamp))
        body = dict(uei=k, name=label, recipient_id=k+"-C", recipient_level="C",
                    business_types=[flag] if origin == "profile" else ["category_business"],
                    parents=[dict(parent_uei=private, parent_name="RESTRICTED") for private in cases])
        profiles.append(json.dumps(dict(status=200, recipient_id=k+"-C", fetched_at=stamp, body=json.dumps(body))))
        csv.append(f"{CHILD},Permitted,{k},{label},2026-09-01\n")
    original = tmp_path / "raw"
    original.write_text(json.dumps(dict(totalRecords=len(raw), entityData=raw), indent=2))
    profile = tmp_path / "child_profiles.jsonl"
    profile.write_text("\n".join(profiles))
    snapshot = tmp_path / "sam_entities.parquet"
    recipients = tmp_path / "usaspending_recipients.parquet"
    pq.write_table(pa.Table.from_pylist(snap), snapshot)
    pq.write_table(pa.Table.from_pylist(journal), recipients)
    archive = tmp_path / "All_PrimeTransactions_1.zip"
    with ZipFile(archive, "w") as z:
        z.writestr("file.csv", "recipient_uei,recipient_name,recipient_parent_uei,recipient_parent_name,action_date\n"
                   + "".join(csv))
    files = [entry(archive), entry(profile), entry(recipients, "local"),
             entry(snapshot, "local"), entry(original, "sam-raw", "sam-entities")]
    assert denied_ueis(files) == denied_ueis(files[::-1]) == set(cases)
    results = read(*files)
    assert len(results) == len(files)
    for facts, stats in results:
        assert stats["excluded_individual"] == len(cases)
        assert stats["admitted_rows"] == 1 and {r["source_id"] for r in facts} == {CHILD}
    assert results[2][0][0]["observed_on"] == date(2026, 9, 27)
