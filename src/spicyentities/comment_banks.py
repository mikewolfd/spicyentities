"""Private historical bank names. A merger bounds a mention, never transfers it."""

import json
from pathlib import Path
import re

import pyarrow as pa

from spicyentities import comment_bank_pairs
from spicyentities.history import runner


def _registrations(receipt):
    """Reopen the registration fields missing from the legal history, including LEI issue date."""
    pages = [json.loads(line) for line in receipt.read_bytes().splitlines()]
    rows = []
    versions = set()
    for number, item in enumerate(pages, 1):
        name = item["file"]
        if name != f"page-{number:04}.json":
            raise ValueError("Missing or duplicate bank page")
        source = receipt.path.parent / name
        page = runner.read_pinned(source, item["sha256"])
        published = page["meta"]["goldenCopy"]["publishDate"]
        if (source.stat().st_size != item["bytes"] or published != item["golden_copy_publish_date"]
                or len(page["data"]) != item["records"]):
            raise ValueError(f"Bank receipt disagrees with {name}")
        versions.add((published, page["meta"]["pagination"]["total"]))
        for index, record in enumerate(page["data"]):
            attrs = record["attributes"]
            lei, entity, reg = attrs["lei"], attrs["entity"], attrs["registration"]
            if record["id"] != lei or not re.fullmatch("[A-Z0-9]{20}", lei):
                raise ValueError(f"Invalid LEI in {name}")
            cert = entity.get("registeredAs")
            rows.append(dict(
                source_sha256=item["sha256"], record_id=lei, cert=cert, source_path=name,
                registration_status=reg.get("status"),
                source_version=f"{published}/{name}", record=f"#/data/{index}/attributes",
                registered=reg["initialRegistrationDate"], validated=(
                    entity["registeredAt"]["id"] == "RA000744" and reg.get("validatedAs") == cert
                    and (reg.get("validatedAt") or {}).get("id") == "RA000744"
                    and reg.get("corroborationLevel") == "FULLY_CORROBORATED"),
                receipt_sha256=receipt.sha256,
            ))
    if len(versions) != 1 or not rows or len(rows) != versions.pop()[1]:
        raise ValueError("Incomplete or mixed bank snapshot")
    return pa.Table.from_pylist(rows)


# Keep a separate count of every claim, including duplicates and holds. Match
# both record-level and event-level successor LEIs without resolving either
# to a catalog owner. The effective date alone sets the upper bound.
_FACTS = """
CREATE TEMP TABLE bank_facts AS
WITH claims AS (
    SELECT *, count(*) OVER (PARTITION BY cert) AS certs, count(*) OVER (PARTITION BY record_id) AS leis,
           list(struct_pack(lei:=record_id, status:=registration_status, source_sha256:=source_sha256,
                            file:=source_path, record:=record) ORDER BY source_path,record)
               OVER (PARTITION BY cert) AS claim_locators
    FROM bank_registrations
)
SELECT h.*, b.cert, b.certs AS certificate_claims, b.claim_locators, b.record, b.receipt_sha256,
       try_cast(b.registered[:10] AS DATE) AS registered_on
FROM legal h JOIN claims b USING(source_sha256,source_path,source_version,record_id)
WHERE b.leis=1 AND b.validated AND regexp_full_match(b.cert,'[1-9][0-9]{0,5}')
  AND starts_with(h.locator,b.record||'/') AND h.scope IN ('GENERAL','held_successor_reference')
"""

_HISTORY = """
WITH facts AS (SELECT * FROM bank_facts WHERE certificate_claims=1), banks AS (
    SELECT record_id AS lei, cert, record, source_sha256, source_path, source_version, receipt_sha256, registered_on,
        max(value) FILTER(kind='name' AND role='legal') AS name,
        max(city) FILTER(kind='address' AND role='headquarters') AS city,
        max(region) FILTER(kind='address' AND role='headquarters') AS region,
        max(postal_code) FILTER(kind='address' AND role='headquarters') AS postal,
        max(concat_ws(' ',address_line1,address_line2)) FILTER(kind='address' AND role='headquarters') AS street,
        max(valid_from) FILTER(kind='creation') AS created_on,
        max(value) FILTER(kind='successor_reference' AND role='lei') AS successor_lei
    FROM facts GROUP BY ALL
    HAVING countif(kind='name' AND role='legal')=1
       AND countif(kind='address' AND role='headquarters')=1
       AND countif(kind='address' AND role='headquarters' AND country='US')=1
       AND countif(kind='registration_reference' AND role='RA000744' AND value=cert)=1
       AND countif(kind='registration' AND value='RETIRED')=1
       AND countif(kind='status' AND value='INACTIVE')=1
       AND countif(kind='successor_reference' AND role='lei')=1
       AND countif(kind='event' AND event_type='MERGERS_AND_ACQUISITIONS')=1
), mergers AS (
    SELECT e.record_id AS lei, e.source_sha256, e.locator AS event_path, e.valid_from AS merger_on,
           e.observed_on AS recorded_on, s.value AS successor_lei
    FROM facts e JOIN facts s USING(source_sha256,record_id,event_id)
    WHERE e.kind='event' AND e.event_type='MERGERS_AND_ACQUISITIONS' AND e.event_status='COMPLETED'
      AND e.date_basis='gleif_event_effective_and_recorded' AND e.valid_from=e.valid_through
      AND s.kind='event_field' AND s.participant_role='successor_reference'
      AND ends_with(s.field_path,'/lei:SuccessorLEI') AND s.source_system='lei'
      AND s.value=s.source_id AND s.value<>e.record_id
    QUALIFY count(*) OVER (PARTITION BY e.record_id)=1
), owners AS (
    SELECT org_id,source_system,source_identifier FROM identifiers
    WHERE entity_kind='organization' AND source_system IN ('fdic_cert','lei')
    QUALIFY count(*) OVER (PARTITION BY source_system,source_identifier)=1
)
SELECT o.org_id, cert, lei, name, city, region[4:] AS region, postal[:5] AS zip5, street,
       created_on, registered_on, merger_on, successor_lei, source_sha256,
       to_json(struct_pack(record:=record, file:=source_path, source_sha256:=source_sha256,
           receipt_sha256:=receipt_sha256, source_version:=source_version, event:=event_path,
           recorded_on:=recorded_on, merger_on:=merger_on, created_on:=created_on,
           registered_on:=registered_on, successor_lei:=successor_lei))::VARCHAR AS locator
FROM banks b JOIN mergers USING(lei,source_sha256,successor_lei)
JOIN owners c ON c.source_system='fdic_cert' AND c.source_identifier=b.cert
JOIN owners l ON l.source_system='lei' AND l.source_identifier=b.lei AND l.org_id=c.org_id
JOIN organizations o ON o.org_id=c.org_id
WHERE o.org_kind='fdic_insured_institution' AND o.status='inactive' AND o.audience='publishable'
  AND bridge_key(o.canonical_name)=bridge_key(name) AND coalesce(created_on,registered_on)<merger_on
  AND regexp_full_match(region,'US-[A-Z]{2}') AND regexp_full_match(postal,'[0-9]{5}(-[0-9]{4})?')
  AND trim(street)<>'' AND trim(city)<>''
ORDER BY ALL
"""


def collect(con, pins, out: Path, references, counts, *, comparison=None):
    key = "bank_history"
    target = out / (key + ".parquet")
    if target.exists():
        raise FileExistsError(target)
    receipt = pins["p4-receipts-fdic"]
    if not con.execute("""SELECT 1 FROM originals WHERE sha256=? AND byte_size=?
                          AND starts_with(storage_locator,'sources/p4-receipts-fdic-')""",
                       [receipt.sha256, receipt.byte_size]).fetchone():
        raise ValueError("Bank receipt does not belong to the selected catalog")
    records = _registrations(receipt)
    con.register("bank_registrations", records)
    try:
        missing, = con.execute("""SELECT count(*) FROM bank_registrations b ANTI JOIN legal h
            ON h.record_id=b.record_id AND h.source_sha256=b.source_sha256 AND h.source_path=b.source_path
            AND h.source_version=b.source_version AND h.locator=b.record||'/entity/legalName/name'
            AND h.kind='name' AND h.role='legal'""").fetchone()
        if missing:
            raise ValueError("Bank registrations differ from the selected history")
        con.execute(_FACTS)
        try:
            report = {"receipt_sha256": receipt.sha256, "registrations": len(records)}
            if comparison is not None:
                report["pairs"] = comment_bank_pairs.collect(con, out, **comparison)
            n, = con.execute(f"COPY ({_HISTORY}) TO ? (FORMAT parquet, COMPRESSION zstd)", [str(target)]).fetchone()
        finally:
            con.execute("DROP TABLE temp.bank_facts")
    finally:
        con.unregister("bank_registrations")
    target.chmod(0o600)
    references[key] = {"path": str(target.resolve()), "sha256": runner.digest(target)}
    counts[key] = n
    return {**report, "historical": n}
