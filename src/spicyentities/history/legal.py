"""Retained organization statements, without identity decisions or reporting owners."""

from collections import Counter
from datetime import date, datetime
from itertools import batched
import json
from pathlib import Path
import re

import pyarrow as pa

from .runner import lit


def select_inputs(files):
    selected = []
    for f in files:
        if f["role"] != "input" or f["status"] != "ready" or f["family"] != "legal":
            continue
        p = Path(f["path"])
        group, source = f["group"], f["source"]
        if ((group == "P4" and p.match("P4/raw/gleif-RA*/page-*.json") and source == p.parent.name)
                or (group == "ACQ-RL4" and p.match("ACQ-RL4/extracted/*/SUBMISSION.tsv")
                    and source == p.name)
                or (group == "raw" and source == "sec-edgar-submissions")
                or (group == "bridge" and source == "sec-filings" and p.name == "sec-filings.parquet")):
            selected.append(f)
    return selected


def _day(value):
    if value is None:
        return None
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return date.fromisoformat(value).isoformat()
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?Z", value):
        raise ValueError("Invalid registry date")
    return datetime.fromisoformat(value).date().isoformat()


def _meta(f, system, key):
    return dict(source=f["source"], source_version=f["version"], source_path=Path(f["path"]).name,
                source_sha256=f["sha256"], captured_at=f["capture"], source_system=system,
                source_id=key, record_id=key, precision="day")


def _events(base, entity, root):
    """Only the event's own affectedFields identify its participants and changes."""
    for i, group in enumerate(entity.get("eventGroups", [])):
        for j, event in enumerate(group["events"]):
            path = f"entity/eventGroups/{i}/events/{j}"
            effective = _day(event.get("effectiveDate"))
            recorded = _day(event.get("recordedDate"))
            completed = event["status"] == "COMPLETED"
            day = effective if completed else None
            event_id = f"gleif:{base['source_id']}:{base['source_version']}:{i}:{j}"
            fact = dict(base, event_id=event_id, event_type=event["type"], event_status=event["status"],
                        participant_role="subject", role=group["groupType"], observed_on=recorded,
                        valid_from=day, valid_through=day, date_basis="gleif_event_effective_and_recorded",
                        precision="day" if effective or recorded else "unknown",
                        raw_time=json.dumps({k: event.get(k) for k in ("effectiveDate", "recordedDate")}))
            yield dict(fact, kind="event", field_path=path, locator=root + path)
            for k, change in enumerate(event.get("affectedFields", [])):
                xpath, value = change["xpath"], change["value"]
                pointer = f"{path}/affectedFields/{k}"
                row = dict(fact, kind="event_field", value=value, field_path=xpath,
                           locator=root + pointer, element_id=str(k))
                if xpath.endswith(("/lei:SuccessorLEI", "/lei:SuccessorEntityName")):
                    row.update(participant_role="successor_reference", scope="held_successor_reference")
                    if xpath.endswith("/lei:SuccessorLEI") and re.fullmatch("[A-Z0-9]{20}", value):
                        row.update(source_system="lei", source_id=value)
                    else:
                        row.update(source_system="gleif_mention", source_id=f"{event_id}:{k}")
                yield row


def _gleif(f, stats):
    page = json.loads(Path(f["path"]).read_bytes())
    published = page["meta"]["goldenCopy"]["publishDate"]
    if f["version"] != f"{published}/{Path(f['path']).name}":
        raise ValueError("GLEIF publication version mismatch")
    for n, item in enumerate(page["data"]):
        stats["input_rows"] += 1
        attrs = item["attributes"]
        e, reg = attrs["entity"], attrs["registration"]
        if e["category"] == "SOLE_PROPRIETOR":
            stats["excluded_sole_proprietor"] += 1
            continue
        lei = attrs["lei"]
        if lei != item["id"] or not re.fullmatch("[A-Z0-9]{20}", lei):
            raise ValueError("Invalid GLEIF record identifier")
        registered = e.get("registeredAs")
        holds = []
        if (registered or "").startswith("S"):
            holds.append("fund_series")
        if reg["status"] in ("ANNULLED", "DUPLICATE"):
            holds.append(reg["status"].lower())
        if reg.get("validatedAs") not in (None, registered):
            holds.append("registration_disagreement")
        scope = "held_" + "_".join(holds) if holds else e["category"]
        stats["held_records" if holds else "organization_records"] += 1
        root = f"#/data/{n}/attributes/"
        base = dict(_meta(f, "lei", lei), scope=scope, observed_on=_day(published),
                    raw_time=published, date_basis="golden_copy_publish_date")

        def fact(path, kind, role, value=None, **fields):
            return dict(base, field_path=path, locator=root + path, kind=kind, role=role,
                        value=value, **fields)

        yield fact("entity/legalName/name", "name", "legal", e["legalName"]["name"])
        for field in ("otherNames", "transliteratedOtherNames"):
            for i, name in enumerate(e.get(field, [])):
                role = name["type"]
                kind = {"PREVIOUS_LEGAL_NAME": "former_name",
                        "TRADING_OR_OPERATING_NAME": "trade_name"}.get(role, "other_name")
                yield fact(f"entity/{field}/{i}/name", kind, role, name["name"], element_id=str(i))
        addresses = [("legalAddress", "legal", e["legalAddress"]),
                     ("headquartersAddress", "headquarters", e["headquartersAddress"])]
        addresses.extend((f"otherAddresses/{i}", addr["type"], addr)
                         for i, addr in enumerate(e.get("otherAddresses", [])))
        for path, role, addr in addresses:
            lines = addr["addressLines"]
            yield fact("entity/" + path, "address", role, address_type=role,
                       address_line1=lines[0] if lines else None, address_line2="\n".join(lines[1:]) or None,
                       city=addr.get("city"), region=addr.get("region"), postal_code=addr.get("postalCode"),
                       country=addr.get("country"))
            if addr.get("mailRouting"):
                yield fact("entity/" + path + "/mailRouting", "mail_routing", role, addr["mailRouting"])
        yield fact("entity/status", "status", "legal_entity", e["status"])
        yield fact("registration/status", "registration", "lei_registration", reg["status"])
        if registered:
            yield fact("entity/registeredAs", "registration_reference", e["registeredAt"]["id"], registered)
        if e.get("creationDate"):
            yield dict(fact("entity/creationDate", "creation", "legal_entity"),
                       valid_from=_day(e["creationDate"]), valid_through=_day(e["creationDate"]),
                       raw_time=e["creationDate"], date_basis="gleif_creation_date")
        yield from _events(base, e, root)
        # These are record-level references, including duplicates. An adjacent
        # merger, even one with a matching date, cannot supply their reason.
        for i, successor in enumerate(e.get("successorEntities", [])):
            for field in ("lei", "name"):
                if successor.get(field):
                    yield dict(fact(f"entity/successorEntities/{i}/{field}", "successor_reference",
                                    field, successor[field], element_id=str(i)),
                               scope="held_successor_reference")


def _submissions(f, stats):
    yield from submission_facts(f, stats, json.loads(Path(f["path"]).read_bytes()))


def submission_facts(f, stats, doc):
    """Parse one issuer root, including its original SEC former-name intervals."""
    stats["input_rows"] += 1
    if doc["entityType"] != "operating":
        stats["excluded_nonoperating"] += 1
        return
    cik = doc["cik"]
    if not re.fullmatch("[0-9]{10}", cik) or f["original_url"] != f"https://data.sec.gov/submissions/CIK{cik}.json":
        raise ValueError("SEC submissions identifier mismatch")
    stats["organization_records"] += 1
    base = dict(_meta(f, "sec", cik), scope="operating", role="registrant",
                date_basis="capture_only", precision="unknown")
    yield dict(base, kind="name", value=doc["name"], field_path="name", locator="#/name")
    for i, item in enumerate(doc["formerNames"]):
        path = f"formerNames/{i}"
        start, end = item.get("from"), item.get("to")
        yield dict(base, kind="former_name", value=item["name"], field_path=path, locator="#/" + path,
                   element_id=str(i), valid_from=_day(start), valid_through=_day(end),
                   date_basis="sec_former_name_from_to", precision="day" if start or end else "unknown",
                   end_basis="reported_to" if end else "unknown", raw_time=json.dumps([start, end]))
    for role in ("mailing", "business"):
        addr = doc["addresses"].get(role)
        if addr:
            yield dict(base, kind="address", address_type=role, field_path="addresses/" + role,
                       locator="#/addresses/" + role, address_line1=addr.get("street1"),
                       address_line2=addr.get("street2"), city=addr.get("city"),
                       region=addr.get("stateOrCountry"), postal_code=addr.get("zipCode"),
                       country=addr.get("countryCode") or addr.get("country"))


def _json_batch(con, slug, files, reader):
    stats = Counter()
    rows = [row for f in files for row in reader(f, stats)]
    columns = dict.fromkeys(k for row in rows for k in row)
    schema = pa.schema([(name, pa.string()) for name in columns or
                        ("source", "source_version", "source_system", "source_id", "record_id",
                         "kind", "role", "locator", "source_sha256")])
    con.register("legal_records", pa.Table.from_pylist(rows, schema=schema))
    try:
        yield slug, "SELECT * FROM legal_records", dict(stats)
    finally:
        con.unregister("legal_records")


def _issuer_filings(con, files):
    # SEC accession numbers span quarters. Reject competing statements for an
    # accession instead of letting filename order decide which one is true.
    metadata = ", ".join(f"({lit(f['path'])},{lit(f['version'])},{lit(f['sha256'])})" for f in files)
    paths = ", ".join(lit(f["path"]) for f in files)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE legal_filings AS
        SELECT accession_number AS accession, issuercik AS cik, issuername AS issuer_name,
               filing_date, period_of_report, date_of_orig_sub, document_type, version, sha
        FROM read_csv([{paths}], filename=true, delim='\t', quote='', header=true, all_varchar=true)
        JOIN (VALUES {metadata}) AS meta(path,version,sha) ON filename=path
    """)
    total, distinct, versions, invalid = con.execute("""
        SELECT count(*), count(DISTINCT accession),
               count(DISTINCT (accession,cik,issuer_name,filing_date,period_of_report,date_of_orig_sub,document_type)),
               count(*) FILTER (WHERE NOT coalesce(
                    regexp_full_match(cik, '[0-9]{10}') AND trim(issuer_name) <> ''
                    AND regexp_full_match(accession,'[0-9]{10}-[0-9]{2}-[0-9]{6}')
                    AND regexp_full_match(filing_date,'[0-9]{2}-[A-Z]{3}-[0-9]{4}'), false))
        FROM legal_filings
    """).fetchone()
    if invalid or distinct != versions:
        raise ValueError("Invalid or conflicting SEC issuer accession")
    yield "sec-issuers", """
        SELECT 'SUBMISSION.tsv' AS source, version AS source_version, sha AS source_sha256,
               version || '/SUBMISSION.tsv' AS source_path, 'sec' AS source_system,
               cik AS source_id, accession AS record_id, 'name' AS kind, 'issuer' AS role,
               'ISSUERNAME' AS field_path, issuer_name AS value, document_type AS scope,
               'SUBMISSION.tsv#ACCESSION_NUMBER=' || accession AS locator,
               'filing_date' AS date_basis, 'day' AS precision,
               strptime(filing_date, '%d-%b-%Y')::DATE AS observed_on,
               to_json(struct_pack(filing_date:=filing_date,
                   period_of_report:=strptime(period_of_report,'%d-%b-%Y')::DATE,
                   date_of_orig_sub:=strptime(date_of_orig_sub,'%d-%b-%Y')::DATE))::VARCHAR AS raw_time
        FROM legal_filings
        QUALIFY row_number() OVER (PARTITION BY accession ORDER BY version, sha) = 1
    """, dict(input_rows=total, issuer_records=distinct, copies=total-distinct)


def _bridge(con, f):
    # Forms in an issuer's feed include third-party and individual submissions.
    # Limit observations to the company's annual, quarterly and current reports.
    scan = f"read_parquet({lit(f['path'])})"
    keep = "form IN ('10-K','10-K/A','10-Q','10-Q/A','8-K','8-K/A')"
    total, kept = con.execute(f"SELECT count(*), count(*) FILTER (WHERE {keep}) FROM {scan}").fetchone()
    yield "sec-filings", f"""
        SELECT 'sec-filings' AS source, {lit(f['version'])} AS source_version,
               {lit(f['sha256'])} AS source_sha256, 'sec-filings.parquet' AS source_path,
               'sec' AS source_system, cik AS source_id, accession AS record_id,
               'filing' AS kind, 'issuer' AS role, form AS scope,
               'sec-filings.parquet#accession=' || accession AS locator,
               'filing_date' AS date_basis, 'day' AS precision, filing_date AS observed_on,
               report_date_raw AS raw_time, observed_at AS captured_at
        FROM {scan} WHERE {keep}
    """, dict(input_rows=total, issuer_records=kept, excluded_other_forms=total-kept)


def partitions(con, files):
    selected = select_inputs(files)
    if not selected:
        raise ValueError("No approved organization registry or issuer evidence")
    pages = [f for f in selected if f["group"] == "P4"]
    for i, batch in enumerate(batched(pages, 16)):
        yield from _json_batch(con, f"gleif-{i:03}", batch, _gleif)
    raw = [f for f in selected if f["group"] == "raw"]
    if raw:
        yield from _json_batch(con, "sec-submissions", raw, _submissions)
    filings = [f for f in selected if f["group"] == "ACQ-RL4"]
    if filings:
        yield from _issuer_filings(con, filings)
    for f in selected:
        if f["group"] == "bridge":
            yield from _bridge(con, f)
